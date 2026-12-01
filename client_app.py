import sys
import subprocess
import os
import json
import time
import uuid
import hmac
import hashlib
import base64
import secrets
import threading
import requests
from datetime import datetime, timedelta
from flask import Flask, render_template, request, redirect, url_for, flash, jsonify, session
from flask_sqlalchemy import SQLAlchemy
from flask_login import LoginManager, UserMixin, login_user, login_required, logout_user, current_user

# Konfiguracja - w przyszłości można podmienić na adres PythonAnywhere
SERVER_URL = 'http://127.0.0.1:8000'

BASE_DIR = os.path.abspath(os.path.dirname(__file__))
INSTANCE_DIR = os.path.join(BASE_DIR, 'instance')
os.makedirs(INSTANCE_DIR, exist_ok=True)
DB_PATH = os.path.join(INSTANCE_DIR, 'local_cache.db').replace('\\', '/')

def _load_or_create_secret(env_name, filename, nbytes=32):
    val = os.environ.get(env_name)
    if val:
        return val
    secret_file = os.path.join(INSTANCE_DIR, filename)
    if os.path.exists(secret_file):
        try:
            with open(secret_file, 'r', encoding='utf-8') as f:
                stored = f.read().strip()
                if stored:
                    return stored
        except Exception:
            pass
    val = secrets.token_urlsafe(nbytes)
    try:
        with open(secret_file, 'w', encoding='utf-8') as f:
            f.write(val)
    except Exception:
        pass
    return val

app = Flask(__name__, instance_path=INSTANCE_DIR)
app.config['SECRET_KEY'] = _load_or_create_secret('SECRET_KEY', '.flask_secret_key', 32)
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
app.config['SESSION_COOKIE_SECURE'] = bool(os.environ.get('RENDER') or os.environ.get('HTTPS_ONLY'))
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(hours=12)

@app.after_request
def add_security_headers(response):
    response.headers['X-Frame-Options'] = 'DENY'
    response.headers['X-Content-Type-Options'] = 'nosniff'
    response.headers['X-XSS-Protection'] = '1; mode=block'
    response.headers['Referrer-Policy'] = 'strict-origin-when-cross-origin'
    response.headers['Permissions-Policy'] = 'geolocation=(), microphone=(), camera=(self)'
    if request.is_secure or request.headers.get('X-Forwarded-Proto') == 'https':
        response.headers['Strict-Transport-Security'] = 'max-age=31536000; includeSubDomains'
    return response

db_url = os.environ.get('DATABASE_URL')
if db_url:
    if db_url.startswith('postgres://'):
        db_url = db_url.replace('postgres://', 'postgresql://', 1)
    app.config['SQLALCHEMY_DATABASE_URI'] = db_url
    app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {}
else:
    app.config['SQLALCHEMY_DATABASE_URI'] = f'sqlite:///{DB_PATH}'
    app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {
        'connect_args': {
            'timeout': 30,
            'check_same_thread': False
        }
    }
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

db = SQLAlchemy(app)

from sqlalchemy import event
from sqlalchemy.engine import Engine

@event.listens_for(Engine, "connect")
def set_sqlite_pragma(dbapi_connection, connection_record):
    try:
        if 'sqlite' in str(type(dbapi_connection)).lower():
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA synchronous=NORMAL")
            cursor.execute("PRAGMA busy_timeout=30000")
            cursor.close()
    except Exception:
        pass
login_manager = LoginManager(app)
login_manager.login_view = 'login'

@app.context_processor
def inject_global_status():
    try:
        pending_q = QueuedTransaction.query.count()
    except Exception:
        pending_q = 0
    try:
        ewa_pend = EwaSyncQueue.query.filter_by(status='PENDING').count()
        ewa_sync = EwaSyncQueue.query.filter_by(status='SYNCED').count()
    except Exception:
        ewa_pend = 0
        ewa_sync = 0
    now_t = time.time()
    agent_on = bool(LAST_EWA_AGENT_SEEN and (now_t - LAST_EWA_AGENT_SEEN) < 90)
    return {
        'is_online': app.config.get('IS_ONLINE', False),
        'pending_sync_count': pending_q,
        'ewa_agent_online': agent_on,
        'ewa_pending_count': ewa_pend,
        'ewa_synced_count': ewa_sync
    }

# Stan połączenia
app.config['IS_ONLINE'] = False

# --- GLOBALNE STANY MASZYN I MODUŁÓW (DOSING / ROZLEW) ---
DOSING_STATE = {
    "connected": False,
    "last_seen": 0.0,
    "density_g_cm3": 1.15,
    "target_g": 0.0,
    "target_ml": 0.0,
    "target_count": 0,
    "completed_count": 0,
    "require_panel_confirm": False,
    "panel_confirmed": False,
    "valve_pct": 0,
    "weight_g": 0.0,
    "current_weight_g": 0.0,
    "current_volume_ml": 0.0,
    "bottle_present": False,
    "state": "IDLE",
    "active_pkg": "1L",
    "totals_bottled": {"400ml": 0, "1L": 0, "5L": 0, "20L": 0},
    "active_batch": {
        "stage": 0,
        "current_step_idx": 0,
        "current_step_name": "",
        "timer": 0
    }
}

BOTTLING_MODULE_STATE = {
    "connected": False,
    "last_seen": 0,
    "station_id": "MODUL-ROZLEW-01",
    "firmware": "Rustec-Filler-v1.0",
    "mode": "STANDBY",
    "last_source": "manual",
    "today_bottled": {
        "50ml": 0,
        "400ml": 0,
        "1L": 0,
        "5L": 0,
        "20L": 0,
        "liters_total": 0.0
    },
    "last_event": None
}

# --- LOKALNA BAZA DANYCH (CACHE) ---
class LocalUser(UserMixin, db.Model):
    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(50), unique=True, nullable=False)
    role = db.Column(db.String(20), nullable=False)
    server_id = db.Column(db.Integer, nullable=False)
    password_hash = db.Column(db.String(128), nullable=True)

class LocalItem(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    item_index = db.Column(db.String(50))
    name = db.Column(db.String(100), nullable=False)
    warehouse = db.Column(db.String(50), nullable=False, default='Magazyn Główny')
    quantity = db.Column(db.Float, default=0.0)
    unit = db.Column(db.String(20), default='szt')
    price = db.Column(db.Float, default=0.0)




class PurchaseRequest(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    item_name = db.Column(db.String(100))
    requested_qty = db.Column(db.String(100))
    notes = db.Column(db.Text)
    status = db.Column(db.String(20), default='Oczekujące')
    created_at = db.Column(db.String(50))

class DispatchOrder(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    client_name = db.Column(db.String(100))
    items_json = db.Column(db.Text)  # Przechowuje JSONa z towarami
    status = db.Column(db.String(20), default='Do kompletacji')
    created_at = db.Column(db.String(50))
    # --- POLA WYSYŁKOWE / INPOST ---
    order_ref = db.Column(db.String(60), default='')
    source = db.Column(db.String(30), default='WMS')  # rustec.pl / WooCommerce / WMS
    recipient_name = db.Column(db.String(120), default='')
    phone = db.Column(db.String(30), default='')
    email = db.Column(db.String(120), default='')
    shipping_method = db.Column(db.String(40), default='paczkomat')  # paczkomat / kurier_inpost / odbior
    paczkomat_code = db.Column(db.String(60), default='')
    address = db.Column(db.String(150), default='')
    postal_code = db.Column(db.String(20), default='')
    city = db.Column(db.String(80), default='')
    cod_amount = db.Column(db.Float, default=0.0)
    total_gross = db.Column(db.Float, default=0.0)
    payment_method = db.Column(db.String(40), default='przelew_tradycyjny')
    nip = db.Column(db.String(30), default='')
    company_name = db.Column(db.String(150), default='')
    notes = db.Column(db.Text, default='')
    inpost_status = db.Column(db.String(40), default='Do nadania')
    inpost_shipments_json = db.Column(db.Text, default='[]')
    sender_sending_method = db.Column(db.String(40), default='parcel_locker')  # parcel_locker / dispatch_order / pop
    sender_dropoff_machine = db.Column(db.String(40), default='')  # puste = dowolny Paczkomat w Polsce
    stock_deducted = db.Column(db.Boolean, default=False)

    @property
    def parsed_items(self):
        import json
        try:
            data = json.loads(self.items_json or '[]')
            return data if isinstance(data, list) else []
        except Exception:
            return []

    @property
    def parsed_inpost_shipments(self):
        import json
        try:
            data = json.loads(self.inpost_shipments_json or '[]')
            return data if isinstance(data, list) else []
        except Exception:
            return []

    @property
    def clean_phone(self):
        import re
        digits = re.sub(r'\D', '', self.phone or '')
        if len(digits) == 11 and digits.startswith('48'):
            digits = digits[2:]
        return digits[-9:] if len(digits) >= 9 else digits

    @property
    def clean_paczkomat_code(self):
        import re
        raw = (self.paczkomat_code or '').strip().upper()
        m = re.match(r'^((?:POP-)?[A-Z]{3}\d{2,4}[A-Z0-9]{0,5})', raw)
        if m:
            return m.group(1)
        return raw.split(' ')[0].split('(')[0].strip()

    @property
    def calculated_packages(self):
        return calculate_rustec_packages(self.parsed_items)


def calculate_rustec_packages(items):
    """Wylicza fizyczne paczki i gabaryty InPost (A/B/C) dla zamówienia płynu RUSTEC."""
    qty_20l = 0
    qty_5l = 0
    qty_1l = 0
    qty_sample = 0

    for it in (items or []):
        name_up = str(it.get('name', '')).upper()
        code_up = str(it.get('code', it.get('id', ''))).upper()
        q = max(0, int(it.get('qty', it.get('quantity', 0)) or 0))
        if q <= 0:
            continue
        if code_up == '20L' or '20L' in name_up or '20 L' in name_up:
            qty_20l += q
        elif code_up == '5L' or '5L' in name_up or '5 L' in name_up:
            qty_5l += q
        elif code_up == 'SAMPLE' or '50ML' in name_up or 'TESTER' in name_up or 'PRÓBKA' in name_up:
            qty_sample += q
        else:
            qty_1l += q

    packages = []

    # 1. Kanistry 20L -> każdy jako osobna Duża paczka (Gabaryt C)
    for _ in range(qty_20l):
        p_num = len(packages) + 1
        packages.append({
            'num': p_num,
            'size_code': 'C',
            'template': 'large',
            'size_label': 'Gabaryt C (Duża)',
            'content': '1x Kanister 20L RUSTEC',
            'weight_kg': 22.5
        })

    # 2. Pełne kartony zbiorcze 4x 5L -> Duża paczka (Gabaryt C, 25.2 kg)
    full_5l_boxes = qty_5l // 4
    for _ in range(full_5l_boxes):
        p_num = len(packages) + 1
        packages.append({
            'num': p_num,
            'size_code': 'C',
            'template': 'large',
            'size_label': 'Gabaryt C (Duża)',
            'content': '4x Kanister 5L RUSTEC (Karton zbiorczy)',
            'weight_kg': 25.2
        })

    rem_5l = qty_5l % 4
    rem_1l = qty_1l
    rem_sample = qty_sample

    # 3. Pozostałe produkty pakowane do kartonów (max 12 slotów: 5L=3 sloty, 1L=1 slot)
    while rem_5l > 0 or rem_1l > 0 or rem_sample > 0:
        slots = 0
        b_5l = 0
        b_1l = 0
        b_sample = 0

        while rem_5l > 0 and b_5l < 4 and (slots + 3) <= 12:
            b_5l += 1
            rem_5l -= 1
            slots += 3

        while rem_1l > 0 and (slots + 1) <= 12:
            b_1l += 1
            rem_1l -= 1
            slots += 1

        if rem_sample > 0 and slots < 12:
            b_sample += rem_sample
            rem_sample = 0

        if b_5l >= 3 or b_1l >= 9 or slots > 8:
            size_code = 'C'
            template = 'large'
            size_label = 'Gabaryt C (Duża)'
        elif b_5l >= 1 or b_1l >= 1 or slots > 2:
            size_code = 'B'
            template = 'medium'
            size_label = 'Gabaryt B (Średnia)'
        else:
            size_code = 'A'
            template = 'small'
            size_label = 'Gabaryt A (Mała)'

        parts = []
        if b_5l > 0:
            parts.append(f"{b_5l}x Kanister 5L")
        if b_1l > 0:
            parts.append(f"{b_1l}x Butelka 1L")
        if b_sample > 0:
            parts.append(f"{b_sample}x Tester 50ml")

        weight_kg = round((b_5l * 6.3) + (b_1l * 1.3) + (b_sample * 0.1), 1)
        p_num = len(packages) + 1
        packages.append({
            'num': p_num,
            'size_code': size_code,
            'template': template,
            'size_label': size_label,
            'content': ' + '.join(parts),
            'weight_kg': max(0.2, weight_kg)
        })

    if not packages:
        packages.append({
            'num': 1,
            'size_code': 'B',
            'template': 'medium',
            'size_label': 'Gabaryt B (Średnia)',
            'content': '1x Butelka 1L RUSTEC',
            'weight_kg': 1.3
        })

    return packages


class PendingOrder(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    product_name = db.Column(db.String(100))
    target_qty = db.Column(db.Float)
    status = db.Column(db.String(20), default='Oczekujące')
    created_at = db.Column(db.String(50))
    started_at = db.Column(db.String(50), default='')
    started_by = db.Column(db.String(50), default='')
    finished_at = db.Column(db.String(50), default='')
    notes = db.Column(db.Text, default='')
    current_step = db.Column(db.String(150), default='')
    progress_pct = db.Column(db.Integer, default=0)
    tank_capacity = db.Column(db.Float, default=500.0)
    batch_code = db.Column(db.String(50), default='')
    execution_state = db.Column(db.Text, default='{}')

    @property
    def can_edit(self):
        """Zwraca True jeśli szarża jeszcze fizycznie nie ruszyła na produkcji i można zmieniać jej ilość."""
        if self.status in ['Zrealizowane', 'Anulowane']:
            return False
        if self.status == 'Oczekujące':
            return True
        if self.status == 'W trakcie':
            if hasattr(self, 'execution_state') and self.execution_state:
                try:
                    import json
                    st = json.loads(self.execution_state)
                    if st.get('confirmed') and len(st.get('confirmed')) > 0:
                        return False
                    if st.get('timers') and len(st.get('timers')) > 0:
                        return False
                except Exception:
                    pass
            if (self.progress_pct or 0) > 10:
                return False
            return True
        return False

class QueuedTransaction(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    uuid = db.Column(db.String(36), unique=True, nullable=False)
    user_id = db.Column(db.Integer, nullable=False)
    item_name = db.Column(db.String(100), nullable=False)
    type = db.Column(db.String(20), nullable=False)
    warehouse = db.Column(db.String(50), nullable=False, default='Główny')
    quantity = db.Column(db.Integer, nullable=False)
    timestamp_local = db.Column(db.String(50))

class LocalHistory(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    uuid = db.Column(db.String(36))
    timestamp = db.Column(db.String(50))
    username = db.Column(db.String(50))
    role = db.Column(db.String(20))
    type = db.Column(db.String(20))
    item_name = db.Column(db.String(100))
    warehouse = db.Column(db.String(50), default='Główny')
    quantity = db.Column(db.Integer)

class ProductionTransfer(db.Model):
    __tablename__ = 'production_transfer'
    id = db.Column(db.Integer, primary_key=True)
    batch_id = db.Column(db.Integer, nullable=True)
    batch_name = db.Column(db.String(100), default='')
    operator = db.Column(db.String(50), default='')
    created_at = db.Column(db.String(50), default='')
    total_liters = db.Column(db.Float, default=0.0)
    items_json = db.Column(db.Text, default='{}')
    status = db.Column(db.String(50), default='Oczekuje na akceptacje')
    accepted_by = db.Column(db.String(50), default='')
    accepted_at = db.Column(db.String(50), default='')
    notes = db.Column(db.Text, default='')

    @property
    def parsed_items(self):
        try:
            import json as _json
            return _json.loads(self.items_json or '{}')
        except Exception:
            return {}

    @property
    def summary_text(self):
        items = self.parsed_items
        parts = [f"{q}x {k}" for k, q in items.items() if int(q or 0) > 0]
        return ", ".join(parts) if parts else "Brak pozycji"

    @property
    def total_caps(self):
        items = self.parsed_items
        return int(items.get('1L', 0) or 0) + int(items.get('5L', 0) or 0)

_TRANSFER_TABLE_CHECKED = False

def ensure_production_transfer_table():
    global _TRANSFER_TABLE_CHECKED
    if _TRANSFER_TABLE_CHECKED:
        return
    from sqlalchemy import text
    try:
        db.session.execute(text("""
            CREATE TABLE IF NOT EXISTS production_transfer (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id INTEGER,
                batch_name VARCHAR(100),
                operator VARCHAR(50),
                created_at VARCHAR(50),
                total_liters FLOAT,
                items_json TEXT,
                status VARCHAR(50) DEFAULT 'Oczekuje na akceptację',
                accepted_by VARCHAR(50),
                accepted_at VARCHAR(50),
                notes TEXT
            )
        """))
        db.session.commit()
        _TRANSFER_TABLE_CHECKED = True
    except Exception as e:
        print(f"Błąd inicjalizacji tabeli production_transfer: {e}")

class EwaSyncQueue(db.Model):
    __tablename__ = 'ewa_sync_queue'
    id = db.Column(db.Integer, primary_key=True)
    uuid = db.Column(db.String(36), unique=True, nullable=False)
    action = db.Column(db.String(50), nullable=False) # CREATE_SALE_DOC, CREATE_PW, CREATE_RW
    payload_json = db.Column(db.Text, nullable=False)
    operator = db.Column(db.String(50), default='WMS Rustec')
    status = db.Column(db.String(20), default='PENDING') # PENDING, SYNCED, FAILED, RETRY
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    synced_at = db.Column(db.DateTime, nullable=True)
    doc_cnr = db.Column(db.String(100), default='')
    doc_details_json = db.Column(db.Text, default='{}')
    error_msg = db.Column(db.Text, default='')
    retry_count = db.Column(db.Integer, default=0)

    @property
    def parsed_payload(self):
        try:
            import json as _json
            return _json.loads(self.payload_json or '{}')
        except Exception:
            return {}

_EWA_QUEUE_TABLE_CHECKED = False

def ensure_ewa_sync_queue_table():
    global _EWA_QUEUE_TABLE_CHECKED
    if _EWA_QUEUE_TABLE_CHECKED:
        return
    from sqlalchemy import text
    try:
        db.session.execute(text("""
            CREATE TABLE IF NOT EXISTS ewa_sync_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                uuid VARCHAR(36) UNIQUE NOT NULL,
                action VARCHAR(50) NOT NULL,
                payload_json TEXT NOT NULL,
                operator VARCHAR(50) DEFAULT 'WMS Rustec',
                status VARCHAR(20) DEFAULT 'PENDING',
                created_at TIMESTAMP,
                synced_at TIMESTAMP,
                doc_cnr VARCHAR(100) DEFAULT '',
                doc_details_json TEXT DEFAULT '{}',
                error_msg TEXT DEFAULT '',
                retry_count INTEGER DEFAULT 0
            )
        """))
        db.session.commit()
        _EWA_QUEUE_TABLE_CHECKED = True
    except Exception as e:
        print(f"Błąd inicjalizacji tabeli ewa_sync_queue: {e}")

EWA_SYNC_SECRET = _load_or_create_secret('EWA_SYNC_SECRET', '.ewa_sync_secret', 36)
LAST_EWA_AGENT_SEEN = None
LOGIN_FAIL_TRACKER = {}
LOGIN_MAX_ATTEMPTS = 5
LOGIN_LOCK_SECONDS = 900  # 15 minut blokady po 5 błędnych próbach

def _get_client_ip():
    xff = request.headers.get('X-Forwarded-For', '')
    if xff:
        return xff.split(',')[0].strip()
    return request.remote_addr or '0.0.0.0'

def _verify_api_token(provided_token):
    if not provided_token or not EWA_SYNC_SECRET:
        return False
    return hmac.compare_digest(str(provided_token), str(EWA_SYNC_SECRET))

def _is_authorized_session_or_token():
    if current_user.is_authenticated:
        return True
    token = request.headers.get('X-Ewa-Token') or request.headers.get('X-Api-Key')
    if not token:
        auth_h = request.headers.get('Authorization', '')
        if auth_h.startswith('Bearer '):
            token = auth_h[7:].strip()
    if not token:
        token = request.args.get('token')
    return _verify_api_token(token)

def enqueue_ewa_task(action, payload, operator='WMS Rustec'):
    """Wstawia zadanie do kolejki synchronizacji z Ewa (wykonywane asynchronicznie, gdy komputer biurowy jest online)."""
    ensure_ewa_sync_queue_table()
    try:
        task_uuid = str(uuid.uuid4())
        task = EwaSyncQueue(
            uuid=task_uuid,
            action=action,
            payload_json=json.dumps(payload, ensure_ascii=False),
            operator=operator or 'WMS Rustec',
            status='PENDING',
            created_at=datetime.utcnow()
        )
        db.session.add(task)
        db.session.commit()
        return {
            'success': True,
            'queued': True,
            'task_id': task.id,
            'uuid': task_uuid,
            'status': 'PENDING',
            'cnr': 'Oczekuje na Ewa'
        }
    except Exception as e:
        db.session.rollback()
        return {'success': False, 'error': str(e)}

@login_manager.user_loader
def load_user(user_id):
    return LocalUser.query.get(int(user_id))

_DISPATCH_COLS_CHECKED = False

def ensure_dispatch_columns():
    """Automatycznie dodaje nowe kolumny InPost do istniejącej tabeli dispatch_order w SQLite."""
    global _DISPATCH_COLS_CHECKED
    if _DISPATCH_COLS_CHECKED:
        return
    from sqlalchemy import text
    new_cols = [
        ("order_ref", "VARCHAR(60) DEFAULT ''"),
        ("source", "VARCHAR(30) DEFAULT 'WMS'"),
        ("recipient_name", "VARCHAR(120) DEFAULT ''"),
        ("phone", "VARCHAR(30) DEFAULT ''"),
        ("email", "VARCHAR(120) DEFAULT ''"),
        ("shipping_method", "VARCHAR(40) DEFAULT 'paczkomat'"),
        ("paczkomat_code", "VARCHAR(60) DEFAULT ''"),
        ("address", "VARCHAR(150) DEFAULT ''"),
        ("postal_code", "VARCHAR(20) DEFAULT ''"),
        ("city", "VARCHAR(80) DEFAULT ''"),
        ("cod_amount", "FLOAT DEFAULT 0.0"),
        ("total_gross", "FLOAT DEFAULT 0.0"),
        ("payment_method", "VARCHAR(40) DEFAULT 'przelew_tradycyjny'"),
        ("nip", "VARCHAR(30) DEFAULT ''"),
        ("company_name", "VARCHAR(150) DEFAULT ''"),
        ("notes", "TEXT DEFAULT ''"),
        ("inpost_status", "VARCHAR(40) DEFAULT 'Do nadania'"),
        ("inpost_shipments_json", "TEXT DEFAULT '[]'"),
        ("sender_sending_method", "VARCHAR(40) DEFAULT 'parcel_locker'"),
        ("sender_dropoff_machine", "VARCHAR(40) DEFAULT ''"),
        ("stock_deducted", "BOOLEAN DEFAULT 0")
    ]
    def _run_migration():
        global _DISPATCH_COLS_CHECKED
        try:
            existing = [row[1] for row in db.session.execute(text("PRAGMA table_info(dispatch_order)")).fetchall()]
            if not existing:
                db.create_all()
                _DISPATCH_COLS_CHECKED = True
                return
            for col_name, col_def in new_cols:
                if col_name not in existing:
                    try:
                        db.session.execute(text(f"ALTER TABLE dispatch_order ADD COLUMN {col_name} {col_def}"))
                        db.session.commit()
                    except Exception:
                        db.session.rollback()
            _DISPATCH_COLS_CHECKED = True
        except Exception:
            pass

    from flask import has_app_context
    if has_app_context():
        _run_migration()
    else:
        with app.app_context():
            _run_migration()

_PENDING_COLS_CHECKED = False

def ensure_pending_order_columns():
    global _PENDING_COLS_CHECKED
    if _PENDING_COLS_CHECKED:
        return
    from sqlalchemy import text
    new_cols = [
        ("started_at", "VARCHAR(50) DEFAULT ''"),
        ("started_by", "VARCHAR(50) DEFAULT ''"),
        ("finished_at", "VARCHAR(50) DEFAULT ''"),
        ("notes", "TEXT DEFAULT ''"),
        ("current_step", "VARCHAR(150) DEFAULT ''"),
        ("progress_pct", "INTEGER DEFAULT 0"),
        ("tank_capacity", "FLOAT DEFAULT 500.0"),
        ("batch_code", "VARCHAR(50) DEFAULT ''"),
        ("execution_state", "TEXT DEFAULT '{}'")
    ]
    def _run_migration():
        global _PENDING_COLS_CHECKED
        try:
            existing = [row[1] for row in db.session.execute(text("PRAGMA table_info(pending_order)")).fetchall()]
            if not existing:
                db.create_all()
                _PENDING_COLS_CHECKED = True
                return
            for col_name, col_def in new_cols:
                if col_name not in existing:
                    try:
                        db.session.execute(text(f"ALTER TABLE pending_order ADD COLUMN {col_name} {col_def}"))
                        db.session.commit()
                    except Exception:
                        db.session.rollback()
            # Upewnij się o kolumnie unit w local_item
            item_cols = [row[1] for row in db.session.execute(text("PRAGMA table_info(local_item)")).fetchall()]
            if 'unit' not in item_cols:
                try:
                    db.session.execute(text("ALTER TABLE local_item ADD COLUMN unit VARCHAR(20) DEFAULT 'szt'"))
                    db.session.commit()
                except Exception:
                    db.session.rollback()
            _PENDING_COLS_CHECKED = True
        except Exception:
            pass

    from flask import has_app_context
    if has_app_context():
        _run_migration()
    else:
        with app.app_context():
            _run_migration()


def is_batch_in_production(batch):
    """Sprawdza czy szarża fizycznie trwa już na reaktorze (czy dozowano/zatwierdzono składniki lub uruchomiono timer).
    Dopóki szarża nie ma zatwierdzonych surowców ani aktywnego timera, można do niej dołączać kolejne zlecenia do 500L."""
    if not batch:
        return False
    if batch.status in ['Zrealizowane', 'Anulowane']:
        return False
    # Szarża o statusie 'Oczekujące' na pewno jeszcze nie ruszyła fizycznie
    if batch.status == 'Oczekujące':
        return False
    # Jeśli status to 'W trakcie', sprawdzamy czy pracownik fizycznie zatwierdził jakikolwiek krok lub odpalił timer
    if hasattr(batch, 'execution_state') and batch.execution_state:
        try:
            import json
            st = json.loads(batch.execution_state)
            if st.get('confirmed') and len(st.get('confirmed')) > 0:
                return True
            if st.get('timers') and len(st.get('timers')) > 0:
                return True
        except Exception:
            pass
    if (batch.progress_pct or 0) > 10:
        return True
    return False


def add_or_consolidate_batch_order(product_name, qty_liters, requested_by='Szef'):
    """Sumuje zlecenia produkcyjne w otwartej szarży w zbiorniku 500L.
    Dopiero gdy szarża fizycznie trwa już na produkcji (status='W trakcie' z naważonymi składnikami lub timerem),
    tworzy nowe zlecenie szarży."""
    TANK_MAX = 500.0
    ensure_pending_order_columns()
    now_str = time.strftime('%Y-%m-%d %H:%M')
    
    # Szukamy kandydatów do scalenia: szarże tego samego produktu, o ile jeszcze fizycznie NIE trwają w reaktorze
    candidates = PendingOrder.query.filter(
        PendingOrder.product_name == product_name,
        PendingOrder.status.in_(['Oczekujące', 'W trakcie']),
        PendingOrder.target_qty < TANK_MAX
    ).order_by(PendingOrder.id.asc()).all()
    
    pending = None
    for cand in candidates:
        if not is_batch_in_production(cand):
            pending = cand
            break
    
    if pending:
        available = TANK_MAX - pending.target_qty
        if qty_liters <= available:
            old_qty = pending.target_qty
            pending.target_qty += qty_liters
            # Jeśli była oznaczona 'W trakcie' bez faktycznych kroków, bezpiecznie upewniamy się że czeka na start
            if pending.status == 'W trakcie' and not is_batch_in_production(pending):
                pending.status = 'Oczekujące'
                pending.progress_pct = 0
                pending.current_step = 'Oczekuje na rozpoczęcie'
            note_line = f"\n[{time.strftime('%H:%M')}] Dołączono zlecenie {qty_liters:.1f}L ({requested_by}). Wsad w reaktorze: {pending.target_qty:.1f}L / {TANK_MAX}L (wolne: {TANK_MAX - pending.target_qty:.1f}L)."
            pending.notes = (pending.notes or '') + note_line
            db.session.commit()
            msg = f"Połączono ze zleceniem #{pending.id}! Wsad w reaktorze 500L wynosi teraz {pending.target_qty:.1f} L (wolne: {TANK_MAX - pending.target_qty:.1f} L). Uniknięto podwójnego mycia reaktora!"
            return pending, msg
        else:
            # Dopełnij bieżącą do 500L
            pending.target_qty = TANK_MAX
            remainder = qty_liters - available
            note_line = f"\n[{time.strftime('%H:%M')}] Dopełniono szarżę do {TANK_MAX}L (+{available:.1f}L, {requested_by}). Nadmiar {remainder:.1f}L przeniesiono do nowego zlecenia."
            pending.notes = (pending.notes or '') + note_line
            
            new_batch = PendingOrder(
                product_name=product_name,
                target_qty=remainder,
                status='Oczekujące',
                created_at=now_str,
                tank_capacity=TANK_MAX,
                notes=f"Nowe zlecenie z nadmiaru {remainder:.1f}L / {TANK_MAX}L ({requested_by})"
            )
            db.session.add(new_batch)
            db.session.commit()
            msg = f"Dopełniono szarżę #{pending.id} do pełnego zbiornika 500 L. Na nadmiar ({remainder:.1f} L) utworzono nowe zlecenie szarży #{new_batch.id}!"
            return new_batch, msg
    else:
        # Brak szarży możliwej do połączenia (szarża w reaktorze już fizycznie trwa na produkcji lub brak zleceń)
        if qty_liters <= TANK_MAX:
            new_batch = PendingOrder(
                product_name=product_name,
                target_qty=qty_liters,
                status='Oczekujące',
                created_at=now_str,
                tank_capacity=TANK_MAX,
                notes=f"Nowa szarża {qty_liters:.1f}L / {TANK_MAX}L ({requested_by})"
            )
            db.session.add(new_batch)
            db.session.commit()
            msg = f"Utworzono nowe zlecenie szarży #{new_batch.id} ({qty_liters:.1f} L w zbiorniku 500 L)."
            return new_batch, msg
        else:
            new_batch = PendingOrder(
                product_name=product_name,
                target_qty=TANK_MAX,
                status='Oczekujące',
                created_at=now_str,
                tank_capacity=TANK_MAX,
                notes=f"Szarża pełna 500L ({requested_by})"
            )
            db.session.add(new_batch)
            rem = qty_liters - TANK_MAX
            second_batch = PendingOrder(
                product_name=product_name,
                target_qty=rem,
                status='Oczekujące',
                created_at=now_str,
                tank_capacity=TANK_MAX,
                notes=f"Kolejna szarża {rem:.1f}L ({requested_by})"
            )
            db.session.add(second_batch)
            db.session.commit()
            msg = f"Zlecenie {qty_liters}L przekroczyło reaktor 500L: utworzono pełną szarżę #{new_batch.id} (500L) oraz szarżę #{second_batch.id} ({rem:.1f}L)."
            return new_batch, msg

def init_db():
    with app.app_context():
        db.create_all()
        ensure_dispatch_columns()
        ensure_pending_order_columns()

# --- BACKGROUND SYNC THREAD ---
def sync_worker():
    with app.app_context():
        while True:
            try:
                queued = QueuedTransaction.query.all()
                payload = []
                for q in queued:
                    payload.append({
                        'uuid': q.uuid,
                        'user_id': q.user_id,
                        'item_name': q.item_name,
                        'type': q.type,
                        'warehouse': q.warehouse,
                        'quantity': q.quantity
                    })
                
                # Próba wysłania na serwer główny
                response = requests.post(f"{SERVER_URL}/api/sync", json={'transactions': payload}, timeout=3)
                
                if response.status_code == 200:
                    data = response.json()
                    app.config['IS_ONLINE'] = True
                    
                    # Jeśli się udało, usuwamy kolejkę lokalną
                    for q in queued:
                        db.session.delete(q)
                    
                    # Nadpisujemy lokalny cache towarów najświeższym z serwera
                    LocalItem.query.delete()
                    for it in data['items']:
                        new_item = LocalItem(name=it['name'], warehouse=it.get('warehouse', 'Główny'), quantity=it['quantity'])
                        db.session.add(new_item)
                        
                    # Nadpisujemy historię
                    LocalHistory.query.delete()
                    for h in data['recent_transactions']:
                        new_hist = LocalHistory(
                            uuid=h['uuid'],
                            timestamp=h['timestamp'], username=h['username'], 
                            role=h['role'], type=h['type'], 
                            item_name=h['item_name'], warehouse=h.get('warehouse', 'Główny'), quantity=h['quantity']
                        )
                        db.session.add(new_hist)
                        
                    db.session.commit()
                    

            except requests.exceptions.RequestException:
                # Brak połączenia - ignorujemy i próbujemy ponownie za chwilę
                app.config['IS_ONLINE'] = False
                
            time.sleep(5) # Synchronizacja co 5 sekund

# --- ROUTING (Lokalne UI) ---
@app.route('/')
def index():
    if current_user.is_authenticated:
        return redirect(url_for('dashboard'))
    return redirect(url_for('login'))

from werkzeug.security import check_password_hash, generate_password_hash
@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        client_ip = _get_client_ip()
        now_t = time.time()
        attempts = [ts for ts in LOGIN_FAIL_TRACKER.get(client_ip, []) if now_t - ts < LOGIN_LOCK_SECONDS]
        LOGIN_FAIL_TRACKER[client_ip] = attempts

        if len(attempts) >= LOGIN_MAX_ATTEMPTS:
            wait_min = max(1, int((LOGIN_LOCK_SECONDS - (now_t - attempts[0])) // 60) + 1)
            flash(f'Zbyt wiele nieudanych prób logowania. Dostęp tymczasowo zablokowany na {wait_min} min.', 'danger')
            users = LocalUser.query.all()
            return render_template('login.html', is_online=app.config.get('IS_ONLINE', False), users=users), 429

        username = request.form.get('username')
        password = request.form.get('password') or ''
        
        local_user = LocalUser.query.filter_by(username=username).first()
        
        if local_user and local_user.password_hash and check_password_hash(local_user.password_hash, password):
            LOGIN_FAIL_TRACKER.pop(client_ip, None)
            session.permanent = True
            login_user(local_user)
            return redirect(url_for('dashboard'))
        else:
            attempts.append(now_t)
            LOGIN_FAIL_TRACKER[client_ip] = attempts
            print(f"[SECURITY] Nieudana próba logowania: user={username} ip={client_ip} ({len(attempts)}/{LOGIN_MAX_ATTEMPTS})")
            time.sleep(0.6)
            flash('Błędny login lub hasło/PIN.', 'danger')

    users = LocalUser.query.all()
    return render_template('login.html', is_online=app.config.get('IS_ONLINE', False), users=users)

@app.route('/users', methods=['GET', 'POST'])
@login_required
def manage_users():
    if current_user.role != 'wlasciciel':
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    if request.method == 'POST':
        action = request.form.get('action')
        if action == 'add':
            new_user = request.form.get('username')
            new_role = request.form.get('role')
            new_pass = request.form.get('password')
            if new_user and new_role and new_pass:
                import random
                fake_id = random.randint(1000, 999999)
                hash_pw = generate_password_hash(new_pass)
                u = LocalUser(username=new_user, role=new_role, server_id=fake_id, password_hash=hash_pw)
                db.session.add(u)
                db.session.commit()
                flash(f'Dodano pracownika: {new_user}', 'success')
        elif action == 'delete':
            user_id = request.form.get('user_id')
            u = LocalUser.query.get(int(user_id))
            if u and u.id != current_user.id:
                db.session.delete(u)
                db.session.commit()
                flash('Usunięto pracownika.', 'success')
        elif action == 'change_password':
            user_id = request.form.get('user_id')
            new_password = request.form.get('new_password')
            u = LocalUser.query.get(int(user_id))
            if u and new_password:
                u.password_hash = generate_password_hash(new_password)
                db.session.commit()
                flash(f'Zmieniono hasło dla konta: {u.username}', 'success')
                
    users = LocalUser.query.all()
    return render_template('users.html', users=users)


@app.route('/logout')
@login_required
def logout():
    logout_user()
    return redirect(url_for('login'))

@app.route('/dashboard', methods=['GET', 'POST'])
@login_required
def dashboard():
    if request.method == 'POST':
        action = request.form.get('action')
        item_name = request.form.get('item_name')
        warehouse_name = request.form.get('warehouse_name', 'Główny')
        quantity = int(request.form.get('quantity', 0))
        
        if quantity > 0:
            queued_tx = QueuedTransaction(
                uuid=str(uuid.uuid4()),
                user_id=current_user.server_id,
                item_name=item_name,
                type=action,
                warehouse=warehouse_name,
                quantity=quantity,
                timestamp_local=time.strftime('%Y-%m-%d %H:%M')
            )
            db.session.add(queued_tx)
            
            # NATYCHMIASTOWA aktualizacja lokalnego cache
            local_item = LocalItem.query.filter_by(name=item_name, warehouse=warehouse_name).first()
            if not local_item:
                local_item = LocalItem(name=item_name, warehouse=warehouse_name, quantity=0)
                db.session.add(local_item)
                
            if action in ['produkcja', 'przyjecie']:
                local_item.quantity += quantity
            elif action == 'wydanie':
                local_item.quantity -= quantity
                
            new_hist = LocalHistory(
                uuid=queued_tx.uuid,
                timestamp=queued_tx.timestamp_local, username=current_user.username, 
                role=current_user.role, type=action, 
                item_name=item_name, warehouse=warehouse_name, quantity=quantity
            )
            db.session.add(new_hist)
                
            db.session.commit()
            trigger_async_inventory_sync()
            
            flash('Zapisano pomyślnie. Zostanie zsynchronizowane w tle.', 'success')
            return redirect(url_for('dashboard'))

    ensure_dispatch_columns()
    check_and_trigger_auto_mail_sync()
    items = LocalItem.query.all()
    history = LocalHistory.query.all()
    pending = QueuedTransaction.query.count()
    
    ensure_pending_order_columns()
    ensure_production_transfer_table()
    pending_transfers = ProductionTransfer.query.filter(ProductionTransfer.status.like('%Oczekuje%')).order_by(ProductionTransfer.id.desc()).all()
    my_transfers = ProductionTransfer.query.order_by(ProductionTransfer.id.desc()).limit(15).all()
    return render_template('dashboard.html', 
                           items=items, 
                           transactions=history, 
                           pending_count=pending,
                           pending_transfers=pending_transfers,
                           my_transfers=my_transfers,
                           pending_orders=PendingOrder.query.filter(PendingOrder.status.in_(['Oczekujące', 'W trakcie'])).order_by(PendingOrder.id.desc()).all(),
                           dosing_state=DOSING_STATE,
                           bottling_state=BOTTLING_MODULE_STATE,
                           dispatch_orders=DispatchOrder.query.filter(DispatchOrder.status.in_(['Do kompletacji', 'Przygotowane do wysyłki'])).order_by(DispatchOrder.created_at.desc(), DispatchOrder.id.desc()).all(),
                           purchase_requests=PurchaseRequest.query.filter_by(status='Zgłoszone').order_by(PurchaseRequest.id.desc()).all(),
                           is_online=app.config.get('IS_ONLINE', False))

@app.route('/cofnij/<tx_uuid>', methods=['POST'])
@login_required
def cofnij(tx_uuid):
    if current_user.role not in ['wlasciciel', 'ksiegowa']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    hist = LocalHistory.query.filter_by(uuid=tx_uuid).first()
    if hist:
        queued_tx = QueuedTransaction(
            uuid=str(uuid.uuid4()),
            user_id=current_user.server_id,
            item_name=tx_uuid,
            type='cofnij',
            quantity=0,
            timestamp_local=time.strftime('%Y-%m-%d %H:%M')
        )
        db.session.add(queued_tx)
        
        local_item = LocalItem.query.filter_by(name=hist.item_name).first()
        if local_item:
            if hist.type in ['produkcja', 'przyjecie']:
                local_item.quantity -= hist.quantity
            elif hist.type == 'wydanie':
                local_item.quantity += hist.quantity
                
        db.session.delete(hist)
        db.session.commit()
        flash('Operacja została cofnięta.', 'success')
        
    return redirect(url_for('dashboard'))

@app.route('/korekta_stanu', methods=['POST'])
@login_required
def korekta_stanu():
    if current_user.role not in ['wlasciciel', 'ksiegowa']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    item_name = request.form.get('item_name')
    warehouse = request.form.get('warehouse')
    new_quantity = int(request.form.get('new_quantity', 0))
    
    local_item = LocalItem.query.filter_by(name=item_name, warehouse=warehouse).first()
    if local_item and new_quantity != local_item.quantity:
        diff = new_quantity - local_item.quantity
        action_type = 'przyjecie' if diff > 0 else 'wydanie'
        abs_diff = abs(diff)
        
        queued_tx = QueuedTransaction(
            uuid=str(uuid.uuid4()),
            user_id=current_user.server_id,
            item_name=item_name,
            type=action_type,
            warehouse=warehouse,
            quantity=abs_diff,
            timestamp_local=time.strftime('%Y-%m-%d %H:%M')
        )
        db.session.add(queued_tx)
        
        local_item.quantity = new_quantity
        
        new_hist = LocalHistory(
            uuid=queued_tx.uuid,
            timestamp=queued_tx.timestamp_local, username=current_user.username, 
            role=current_user.role, type=action_type, 
            item_name=item_name, warehouse=warehouse, quantity=abs_diff
        )
        db.session.add(new_hist)
        
        db.session.commit()
        trigger_async_inventory_sync()
        flash(f'Zaktualizowano stan {item_name} na {new_quantity}.', 'success')
        
    return redirect(url_for('dashboard'))

@app.route('/raport')
@login_required
def raport():
    items = LocalItem.query.all()
    history = LocalHistory.query.all()
    return render_template('raport.html', items=items, transactions=history,
                           date=time.strftime('%Y-%m-%d %H:%M'))

@app.route('/kalkulator_palet', methods=['GET', 'POST'])
@app.route('/paletyzacja', methods=['GET', 'POST'])
@app.route('/paletyzacja/<path:item_name>', methods=['GET', 'POST'])
@login_required
def paletyzacja(item_name="RUSTEC - Kanister 5L"):
    import math
    if request.method == 'POST':
        total_qty = int(request.form.get('total_qty', 0))
        qty_per_pack = int(request.form.get('qty_per_pack', 1))
        packs_per_pallet = int(request.form.get('packs_per_pallet', 1))
        
        if total_qty <= 0 or qty_per_pack <= 0 or packs_per_pallet <= 0:
            flash('Błędne wartości.', 'danger')
            return redirect(url_for('dashboard'))

        labels = []
        remaining_qty = total_qty
        pallet_num = 1
        batch_id = time.strftime('%Y%m%d%H%M')
        
        while remaining_qty > 0:
            packs_on_this_pallet = min(packs_per_pallet, math.ceil(remaining_qty / qty_per_pack))
            qty_on_this_pallet = min(remaining_qty, packs_on_this_pallet * qty_per_pack)
            
            labels.append({
                'pallet_num': pallet_num,
                'qty': qty_on_this_pallet,
                'packs': packs_on_this_pallet,
                'qty_per_pack': qty_per_pack,
                'batch': f"{batch_id}-{pallet_num}"
            })
            
            remaining_qty -= qty_on_this_pallet
            pallet_num += 1
            
        total_pallets = pallet_num - 1

        return render_template('etykiety_paletowe.html', 
                               item_name=item_name, 
                               labels=labels, 
                               total_pallets=total_pallets,
                               date=time.strftime('%Y-%m-%d'))

    return render_template('kalkulator_palet.html', item_name=item_name)

@app.route('/etykieta/<path:item_name>')
@login_required
def etykieta(item_name):
    # Trasa dedykowana dla drukarek etykiet (tzw. metkowanie)
    return render_template('etykieta.html', item_name=item_name, date=time.strftime('%Y-%m-%d'))


@app.route('/planuj_zapotrzebowanie', methods=['POST'])
@login_required
def planuj_zapotrzebowanie():
    if current_user.role not in ['wlasciciel']:
        flash('Brak uprawnień do planowania.', 'danger')
        return redirect(url_for('dashboard'))
        
    target_qty_liters = float(request.form.get('target_qty', 1))
    
    order_id = request.form.get('order_id')
    if order_id:
        pending = PendingOrder.query.get(order_id)
        if pending:
            pending.status = 'Zrealizowane'
    
    # 1. Zapisz zlecenie dla produkcji z inteligentnym sumowaniem w reaktorze 500L
    new_order, batch_msg = add_or_consolidate_batch_order(
        product_name='RUSTEC - Odrdzewiacz (Preparat Gotowy)',
        qty_liters=target_qty_liters,
        requested_by=current_user.username
    )
    flash(batch_msg, 'success')
    
    # 2. Oblicz braki i wygeneruj listę zakupów
    total_mass_kg = target_qty_liters * 1.10
    
    raw_materials = [
        'Woda demineralizowana',
        'Rozcieńczalnik Rustec',
        'Kwas taninowy (Tannic Acid)',
        'Barwnik / Wskaźnik optyczny UV',
        'Środek zwilżający (surfaktant)',
        'Krzemionka matująca (np. OK 412)',
        'Płynny Polimer',
        'Dispelair'
    ]
    raw_qty_ratios = [0.584, 0.025, 0.040, 0.001, 0.003, 0.005, 0.340, 0.002]
    
    # Wielkości zamówień w gramach (lub litrach przeliczonych na masę, dla uproszczenia 1L~1kg dla logistyki w tym module)
    batch_sizes = {
        'Woda demineralizowana': 1000 * 1000,
        'Kwas taninowy (Tannic Acid)': 5 * 1000,
        'Rozcieńczalnik Rustec': 200 * 1000,
        'Barwnik / Wskaźnik optyczny UV': 1 * 1000,
        'Środek zwilżający (surfaktant)': 1 * 1000,
        'Krzemionka matująca (np. OK 412)': 23 * 1000,
        'Płynny Polimer': 200 * 1000,
        'Dispelair': 20 * 1000
    }
    
    shopping_list = []
    
    for i in range(len(raw_materials)):
        mat_name = raw_materials[i]
        mat_kg = total_mass_kg * raw_qty_ratios[i]
        needed_grams = int(mat_kg * 1000)
        
        loc_item = LocalItem.query.filter_by(name=mat_name, warehouse='Magazyn Główny').first()
        current_stock_grams = (loc_item.quantity * 1000.0) if (loc_item and loc_item.unit == 'kg') else ((loc_item.quantity or 0) if loc_item else 0)
        
        missing_grams = max(0, needed_grams - current_stock_grams)
        if missing_grams > 0:
            import math
            batch_size = batch_sizes.get(mat_name, 1000)
            packages_to_buy = math.ceil(missing_grams / batch_size)
            buy_grams = packages_to_buy * batch_size
            
            shopping_list.append({
                'name': mat_name,
                'missing_kg': missing_grams / 1000.0,
                'packages': packages_to_buy,
                'package_size_kg': batch_size / 1000.0,
                'buy_kg': buy_grams / 1000.0
            })
            
    return render_template('mrp_raport.html', 
                           target_qty=target_qty_liters,
                           shopping_list=shopping_list,
                           order_id=new_order.id)



@app.route('/nowe_zapotrzebowanie', methods=['GET', 'POST'])
@login_required
def nowe_zapotrzebowanie():
    if current_user.role not in ['magazyn', 'wlasciciel']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    if request.method == 'POST':
        item_name = request.form.get('item_name')
        requested_qty = request.form.get('requested_qty', 'Nie podano')
        notes = request.form.get('notes', '')
        
        if item_name:
            req = PurchaseRequest(
                item_name=item_name,
                requested_qty=requested_qty,
                notes=notes,
                created_at=time.strftime('%Y-%m-%d %H:%M')
            )
            db.session.add(req)
            db.session.commit()
            flash('Zapotrzebowanie zostało wysłane do Szefa!', 'success')
            return redirect(url_for('dashboard'))
            
    items = LocalItem.query.all()
    return render_template('nowe_zapotrzebowanie.html', items=items)

@app.route('/zrealizuj_zapotrzebowanie/<int:req_id>', methods=['POST'])
@login_required
def zrealizuj_zapotrzebowanie(req_id):
    if current_user.role != 'wlasciciel':
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    req = PurchaseRequest.query.get(req_id)
    if req:
        req.status = 'Zamówione'
        db.session.commit()
        flash(f'Zapotrzebowanie na {req.item_name} zostało oznaczone jako zamówione.', 'success')
        
    return redirect(url_for('dashboard'))



# --- KONFIGURACJA INPOST SHIPX W WMS ---
INPOST_CONFIG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'inpost_config.json')

def load_inpost_config():
    import json
    default_cfg = {
        'api_token': '',
        'org_id': '',
        'sandbox': False,
        'label_format': 'A4',  # 'A4' (zwykła drukarka) lub 'A6' (drukarka etykiet 100x150mm)
        'sending_method': 'parcel_locker',  # parcel_locker / dispatch_order (kurier) / pop
        'dropoff_machine': '',  # puste = kod kreskowy ważny w każdym Paczkomacie w Polsce
        'sender_company': 'LAX Aleksandra Kasztelan (RUSTEC)',
        'sender_email': 'kontakt@rustec.pl',
        'sender_phone': '666975615',
        'sender_street': 'Kostrogaj',
        'sender_building': '5',
        'sender_city': 'Płock',
        'sender_post_code': '09-400'
    }
    if os.path.exists(INPOST_CONFIG_PATH):
        try:
            with open(INPOST_CONFIG_PATH, 'r', encoding='utf-8') as f:
                data = json.load(f)
                if isinstance(data, dict):
                    default_cfg.update(data)
        except Exception:
            pass
    return default_cfg

def save_inpost_config(new_data):
    import json
    cfg = load_inpost_config()
    cfg.update(new_data)
    with open(INPOST_CONFIG_PATH, 'w', encoding='utf-8') as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    return cfg



def deduct_wms_stock_for_order(items, order_ref, source="e-Sklep", username="Automatyczna synchronizacja"):
    """
    Odejmuje zakupione pozycje ze stanu Magazynu Głównego w WMS.
    items: lista słowników [{'name': 'RUSTEC - Butelka 1L', 'qty': 1}, ...]
    Zapisuje operację w LocalHistory i QueuedTransaction.
    """
    now_ts = time.strftime('%Y-%m-%d %H:%M')
    tx_batch = str(uuid.uuid4())[:8]
    deducted = []
    
    for it in items:
        name = str(it.get('name') or it.get('item_name') or '')
        qty = int(it.get('qty', 0) or 0)
        if qty <= 0:
            continue
            
        loc_item = None
        if '1L' in name or '1litr' in name.lower() or '1 litr' in name.lower():
            loc_item = LocalItem.query.filter(
                (LocalItem.name == 'RUSTEC - Butelka 1L') | 
                (LocalItem.name == 'Rustec polimerowy konwerter rdzy 1litr')
            ).filter_by(warehouse='Magazyn Główny').first()
            if not loc_item:
                loc_item = LocalItem(name='RUSTEC - Butelka 1L', warehouse='Magazyn Główny', quantity=0, unit='szt')
                db.session.add(loc_item)
        elif '5L' in name or '5 litr' in name.lower():
            loc_item = LocalItem.query.filter(
                (LocalItem.name == 'RUSTEC - Kanister 5L') | 
                (LocalItem.name == 'Rustec polimerowy konwerter rdzy 5L')
            ).filter_by(warehouse='Magazyn Główny').first()
            if not loc_item:
                loc_item = LocalItem(name='RUSTEC - Kanister 5L', warehouse='Magazyn Główny', quantity=0, unit='szt')
                db.session.add(loc_item)
        elif '20L' in name or '20 litr' in name.lower():
            loc_item = LocalItem.query.filter_by(name='RUSTEC - Kanister 20L', warehouse='Magazyn Główny').first()
            if not loc_item:
                loc_item = LocalItem(name='RUSTEC - Kanister 20L', warehouse='Magazyn Główny', quantity=0, unit='szt')
                db.session.add(loc_item)
        elif '50ml' in name.lower() or 'próbka' in name.lower() or 'sample' in name.lower():
            loc_item = LocalItem.query.filter(
                (LocalItem.name == 'RUSTEC - Próbka 50ml') | 
                (LocalItem.name.contains('Próbka 50ml'))
            ).filter_by(warehouse='Magazyn Główny').first()
            if not loc_item:
                loc_item = LocalItem(name='RUSTEC - Próbka 50ml', warehouse='Magazyn Główny', quantity=0, unit='szt')
                db.session.add(loc_item)
        else:
            loc_item = LocalItem.query.filter_by(name=name, warehouse='Magazyn Główny').first()
            if not loc_item:
                loc_item = LocalItem(name=name, warehouse='Magazyn Główny', quantity=0, unit='szt')
                db.session.add(loc_item)
                
        loc_item.quantity -= qty
        tx_id = f"ZAM-{order_ref[:12]}-{tx_batch}-{loc_item.id}"
        
        db.session.add(LocalHistory(
            uuid=tx_id,
            timestamp=now_ts,
            username=f"{source} ({username})",
            role='sklep_online',
            type='wydanie',
            item_name=loc_item.name,
            warehouse='Magazyn Główny',
            quantity=qty
        ))
        db.session.add(QueuedTransaction(
            uuid=tx_id,
            user_id=1,
            item_name=loc_item.name,
            type='wydanie',
            warehouse='Magazyn Główny',
            quantity=qty,
            timestamp_local=now_ts
        ))
        deducted.append((loc_item.name, qty))
        
    return deducted

def extract_woo_order_to_dispatch(order):
    """Tworzy obiekt DispatchOrder z pełnymi danymi wysyłkowymi InPost na podstawie zamówienia WooCommerce."""
    import json, re
    ensure_dispatch_columns()
    order_id = str(order.get("id"))
    billing = order.get("billing", {}) or {}
    shipping = order.get("shipping", {}) or {}

    first_name = (shipping.get("first_name") or billing.get("first_name") or "").strip()
    last_name = (shipping.get("last_name") or billing.get("last_name") or "").strip()
    recipient_name = f"{first_name} {last_name}".strip() or billing.get("company", "Klient")
    client_name = f"e-Sklep #{order_id} - {recipient_name}"

    existing = DispatchOrder.query.filter(
        (DispatchOrder.order_ref == f"WOO-{order_id}") |
        (DispatchOrder.client_name.startswith(f"e-Sklep #{order_id}"))
    ).first()
    if existing:
        return None

    items = []
    for item in order.get("line_items", []):
        shop_name = item.get("name", "")
        qty = int(item.get("quantity", 0) or 0)
        wms_name = shop_name
        shop_name_lower = shop_name.lower()
        if "rustec" in shop_name_lower:
            if "50ml" in shop_name_lower or "próbka" in shop_name_lower or "tester" in shop_name_lower:
                wms_name = "RUSTEC - Próbka 50ml"
            elif "1l" in shop_name_lower:
                wms_name = "RUSTEC - Butelka 1L"
            elif "5l" in shop_name_lower:
                wms_name = "RUSTEC - Kanister 5L"
            elif "20l" in shop_name_lower:
                wms_name = "RUSTEC - Kanister 20L"
        items.append({"name": wms_name, "qty": qty})

    if not items:
        return None

    # Wykrywanie Paczkomatu lub Kuriera z WooCommerce
    paczkomat_code = ""
    meta_data = order.get("meta_data", []) or []
    # 1. Dedykowane klucze InPost / Paczkomat
    for m in meta_data:
        k = str(m.get("key", "")).lower().strip()
        v = str(m.get("value", "")).strip()
        if k in ["_parcel_machine_id", "parcel_machine_id", "_inpost_locker_id", "_shipping_inpost_locker", "paczkomat"]:
            if v:
                paczkomat_code = v.upper()
                break

    # 2. Szukanie po słowach kluczowych i regexie z obsługą POP-
    if not paczkomat_code:
        for m in meta_data:
            k = str(m.get("key", "")).lower()
            v = str(m.get("value", "")).strip()
            if any(tag in k for tag in ["paczkomat", "locker", "parcel_machine", "machine", "inpost", "easypack", "punkt"]) and v:
                m_code = re.search(r'\b((?:POP-)?[A-Z]{3}\d{2,4}[A-Z0-9]{0,5})\b', v.upper())
                if m_code:
                    paczkomat_code = m_code.group(1)
                    break

    shipping_lines = order.get("shipping_lines", []) or []
    ship_title = " ".join([str(s.get("method_title", "")) for s in shipping_lines]).lower()
    if not paczkomat_code:
        for s in shipping_lines:
            for sm in (s.get("meta_data", []) or []):
                sv = str(sm.get("value", ""))
                m_code = re.search(r'\b((?:POP-)?[A-Z]{3}\d{2,4}[A-Z0-9]{0,5})\b', sv.upper())
                if m_code:
                    paczkomat_code = m_code.group(1)
                    break

    if paczkomat_code or "paczkomat" in ship_title:
        shipping_method = "paczkomat"
    elif "odbiór" in ship_title or "odbior" in ship_title:
        shipping_method = "odbior"
    else:
        shipping_method = "kurier_inpost"

    addr_1 = (shipping.get("address_1") or billing.get("address_1") or "").strip()
    addr_2 = (shipping.get("address_2") or billing.get("address_2") or "").strip()
    full_addr = f"{addr_1} {addr_2}".strip()
    post_code = (shipping.get("postcode") or billing.get("postcode") or "").strip()
    city = (shipping.get("city") or billing.get("city") or "").strip()

    # Sprawdź czy w adresie nie wpisano kodu paczkomatu
    if not paczkomat_code:
        m_addr_code = re.search(r'\b((?:POP-)?[A-Z]{3}\d{2,4}[A-Z0-9]{0,5})\b', f"{full_addr} {order.get('customer_note', '')}".upper())
        if m_addr_code:
            paczkomat_code = m_addr_code.group(1)
            shipping_method = "paczkomat"

    total_gross = float(order.get("total", 0.0) or 0.0)
    pay_method = str(order.get("payment_method", "")).lower()
    cod_amount = total_gross if pay_method in ["cod", "za_pobraniem", "pobranie"] else 0.0

    new_order = DispatchOrder(
        client_name=client_name,
        items_json=json.dumps(items, ensure_ascii=False),
        created_at=time.strftime('%Y-%m-%d %H:%M'),
        order_ref=f"WOO-{order_id}",
        source="mieszalniaplock.pl",
        recipient_name=recipient_name,
        phone=billing.get("phone", ""),
        email=billing.get("email", ""),
        shipping_method=shipping_method,
        paczkomat_code=paczkomat_code,
        address=full_addr,
        postal_code=post_code,
        city=city,
        cod_amount=cod_amount,
        total_gross=total_gross,
        payment_method=pay_method or "online",
        company_name=billing.get("company", ""),
        notes=order.get("customer_note", ""),
        inpost_status="Do nadania",
        stock_deducted=True
    )
    return new_order


def register_rustec_order_in_wms(payload):
    """Zapisuje zamówienie ze sklepu rustec.pl (lub z linku w mailu) w bazie WMS."""
    import json, re
    ensure_dispatch_columns()
    order_ref = str(payload.get('order_id') or payload.get('order_ref') or '').strip()
    if not order_ref:
        order_ref = f"RUSTEC-{time.strftime('%y%m%d')}-{str(uuid.uuid4())[:4].upper()}"

    existing = DispatchOrder.query.filter(
        (DispatchOrder.order_ref == order_ref) |
        (DispatchOrder.client_name.contains(order_ref))
    ).first()
    if existing:
        return existing, False

    raw_items = payload.get('items', [])
    wms_items = []
    if isinstance(raw_items, list):
        for it in raw_items:
            code = str(it.get('code') or it.get('id') or '').upper()
            name = str(it.get('name') or '')
            qty = max(1, int(it.get('qty') or 1))
            if code == '5L' or '5L' in name.upper() or '5 L' in name.upper():
                w_name = 'RUSTEC - Kanister 5L'
            elif code == '20L' or '20L' in name.upper():
                w_name = 'RUSTEC - Kanister 20L'
            elif code == 'SAMPLE' or '50ML' in name.upper() or 'TESTER' in name.upper():
                w_name = 'RUSTEC - Próbka 50ml'
            else:
                w_name = 'RUSTEC - Butelka 1L'
            wms_items.append({'name': w_name, 'qty': qty})

    if not wms_items:
        q1 = int(payload.get('qty_1l', 0) or 0)
        q5 = int(payload.get('qty_5l', 0) or 0)
        q20 = int(payload.get('qty_20l', 0) or 0)
        qs = int(payload.get('qty_sample', 0) or 0)
        if q1 > 0: wms_items.append({'name': 'RUSTEC - Butelka 1L', 'qty': q1})
        if q5 > 0: wms_items.append({'name': 'RUSTEC - Kanister 5L', 'qty': q5})
        if q20 > 0: wms_items.append({'name': 'RUSTEC - Kanister 20L', 'qty': q20})
        if qs > 0: wms_items.append({'name': 'RUSTEC - Próbka 50ml', 'qty': qs})

    if not wms_items:
        wms_items = [{'name': 'RUSTEC - Butelka 1L', 'qty': 1}]

    recipient = str(payload.get('name') or payload.get('recipient_name') or 'Klient RUSTEC').strip()
    phone = str(payload.get('phone') or '').strip()
    email = str(payload.get('email') or '').strip()
    shipping = str(payload.get('shipping') or payload.get('shipping_method') or 'paczkomat').strip()
    raw_pkm = str(payload.get('paczkomat_code') or '').strip()
    m_code = re.match(r'^((?:POP-)?[A-Za-z]{3}\d{2,4}[A-Za-z0-9]{0,5})', raw_pkm)
    paczkomat_code = m_code.group(1).upper() if m_code else raw_pkm.upper()

    address = str(payload.get('address') or '').strip()
    postal_code = str(payload.get('postal_code') or '').strip()
    city = str(payload.get('city') or '').strip()
    payment = str(payload.get('payment') or 'przelew_tradycyjny').strip()

    raw_total = str(payload.get('total') or payload.get('total_gross') or '0')
    raw_total_clean = re.sub(r'[^0-9.,]', '', raw_total).replace(',', '.')
    try:
        total_gross = float(raw_total_clean) if raw_total_clean else 0.0
    except ValueError:
        total_gross = 0.0

    cod_amount = total_gross if payment == 'cod' else float(payload.get('cod_amount', 0.0) or 0.0)

    new_order = DispatchOrder(
        client_name=f"{order_ref} - {recipient}",
        items_json=json.dumps(wms_items, ensure_ascii=False),
        status='Do kompletacji',
        created_at=time.strftime('%Y-%m-%d %H:%M'),
        order_ref=order_ref,
        source=str(payload.get('source') or 'rustec.pl'),
        recipient_name=recipient,
        phone=phone,
        email=email,
        shipping_method=shipping,
        paczkomat_code=paczkomat_code,
        address=address,
        postal_code=postal_code,
        city=city,
        cod_amount=cod_amount,
        total_gross=total_gross,
        payment_method=payment,
        nip=str(payload.get('nip') or '').strip(),
        company_name=str(payload.get('company_name') or '').strip(),
        notes=str(payload.get('notes') or '').strip(),
        inpost_status='Do nadania',
        stock_deducted=True
    )
    db.session.add(new_order)
    db.session.commit()

    # Natychmiastowe zdjęcie ze stanu magazynowego WMS
    try:
        deduct_wms_stock_for_order(wms_items, order_ref, source=str(payload.get('source') or 'rustec.pl'))
        db.session.commit()
    except Exception as e:
        print(f"[WMS] Błąd zdjęcia stanu ze sklepu rustec.pl: {e}")

    # Natychmiastowa trójstronna synchronizacja: WMS -> WooCommerce (mieszalniaplock.pl) + stock.json
    trigger_async_inventory_sync()

    return new_order, True


@app.route('/api/nowe_zamowienie_rustec', methods=['POST', 'OPTIONS'])
def api_nowe_zamowienie_rustec():
    """Publiczny endpoint odbierający zamówienia ze sklepu rustec.pl (obsługuje CORS)."""
    if request.method == 'OPTIONS':
        resp = jsonify({'status': 'ok'})
        resp.headers['Access-Control-Allow-Origin'] = '*'
        resp.headers['Access-Control-Allow-Methods'] = 'POST, OPTIONS'
        resp.headers['Access-Control-Allow-Headers'] = 'Content-Type'
        return resp, 200

    try:
        data = request.get_json(silent=True) or request.form.to_dict() or {}
        order_obj, created = register_rustec_order_in_wms(data)
        resp = jsonify({
            'success': True,
            'created': created,
            'wms_order_id': order_obj.id,
            'order_ref': order_obj.order_ref,
            'packages': order_obj.calculated_packages
        })
    except Exception as e:
        resp = jsonify({'success': False, 'error': str(e)})
        resp.status_code = 400

    resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp


@app.route('/inpost/import_link', methods=['GET'])
@login_required
def inpost_import_link():
    """Odbiera zamówienie kliknięte z linku w wiadomości e-mail i otwiera je w Centrum InPost WMS."""
    import json, base64
    b64 = request.args.get('data', '')
    if b64:
        try:
            # Dodaj brakujący padding base64 jeśli potrzebny
            pad = len(b64) % 4
            if pad:
                b64 += '=' * (4 - pad)
            decoded_bytes = base64.urlsafe_b64decode(b64.encode('utf-8'))
            payload = json.loads(decoded_bytes.decode('utf-8'))
            order_obj, created = register_rustec_order_in_wms(payload)
            if created:
                flash(f'Zaimportowano zamówienie {order_obj.order_ref} ({order_obj.recipient_name}) do WMS!', 'success')
            else:
                flash(f'Zamówienie {order_obj.order_ref} znajduje się już w bazie WMS.', 'info')
            return redirect(url_for('inpost_panel', highlight=order_obj.id))
        except Exception as e:
            flash(f'Nie udało się odczytać danych zamówienia z linku: {str(e)}', 'danger')
    else:
        # Obsługa prostych parametrów GET
        if request.args.get('order_id') or request.args.get('name'):
            payload = {
                'order_id': request.args.get('order_id', ''),
                'name': request.args.get('name', ''),
                'phone': request.args.get('phone', ''),
                'email': request.args.get('email', ''),
                'shipping': request.args.get('shipping', 'paczkomat'),
                'paczkomat_code': request.args.get('paczkomat_code', ''),
                'address': request.args.get('address', ''),
                'postal_code': request.args.get('postal_code', ''),
                'city': request.args.get('city', ''),
                'payment': request.args.get('payment', 'przelew_tradycyjny'),
                'total': request.args.get('total', '0'),
                'qty_1l': request.args.get('qty_1l', 0),
                'qty_5l': request.args.get('qty_5l', 0),
                'qty_20l': request.args.get('qty_20l', 0),
                'qty_sample': request.args.get('qty_sample', 0)
            }
            order_obj, created = register_rustec_order_in_wms(payload)
            flash(f'Wczytano zamówienie {order_obj.order_ref} do Centrum Wysyłek InPost!', 'success')
            return redirect(url_for('inpost_panel', highlight=order_obj.id))

    return redirect(url_for('inpost_panel'))


def sync_local_rustec_csv():
    """Synchronizuje lokalny plik D:\\Sklep internettowy strona\\zamowienia_sklep.csv z bazą WMS."""
    import csv, re
    csv_path = r'D:\Sklep internettowy strona\zamowienia_sklep.csv'
    if not os.path.exists(csv_path):
        return 0
    count = 0
    try:
        with open(csv_path, 'r', encoding='utf-8', errors='ignore') as f:
            reader = csv.reader(f, delimiter=';')
            for row in reader:
                if not row or len(row) < 9 or row[0].strip() == 'ID_Zamowienia':
                    continue
                order_ref = row[0].strip()
                if not order_ref.startswith('RUSTEC-'):
                    continue
                name = row[2].strip()
                phone = row[3].strip()
                email = row[4].strip()
                shipping = row[5].strip()
                target_point = row[6].strip()
                payment = row[7].strip()
                total_str = row[8].strip()

                pkm = ''
                addr = ''
                pcode = ''
                city = ''
                if shipping == 'paczkomat':
                    pkm = target_point
                else:
                    parts = target_point.split(',')
                    addr = parts[0].strip() if parts else target_point
                    if len(parts) > 1:
                        m_pc = re.search(r'(\d{2}-\d{3})\s*(.*)', parts[1].strip())
                        if m_pc:
                            pcode = m_pc.group(1)
                            city = m_pc.group(2).strip()
                        else:
                            city = parts[1].strip()

                items_list = []
                if len(row) >= 13 and row[12].strip():
                    try:
                        import json
                        items_list = json.loads(row[12].strip())
                    except Exception:
                        items_list = []

                _, created = register_rustec_order_in_wms({
                    'order_id': order_ref,
                    'name': name,
                    'phone': phone,
                    'email': email,
                    'shipping': shipping if shipping in ['paczkomat', 'kurier_inpost', 'odbior'] else 'paczkomat',
                    'paczkomat_code': pkm,
                    'address': addr,
                    'postal_code': pcode,
                    'city': city,
                    'payment': payment,
                    'total': total_str,
                    'items': items_list,
                    'source': 'rustec.pl (CSV)'
                })
                if created:
                    count += 1
    except Exception:
        pass
    return count


@app.route('/inpost', methods=['GET'])
@login_required
def inpost_panel():
    ensure_dispatch_columns()
    check_and_trigger_auto_mail_sync()
    sync_local_rustec_csv()
    status_filter = request.args.get('status', 'active')
    highlight_id = request.args.get('highlight', type=int)

    query = DispatchOrder.query.order_by(DispatchOrder.created_at.desc(), DispatchOrder.id.desc())
    if status_filter == 'active':
        orders = query.filter(DispatchOrder.status.in_(['Do kompletacji', 'Przygotowane do wysyłki'])).all()
    elif status_filter == 'sent':
        orders = query.filter(DispatchOrder.status == 'Wydane').limit(50).all()
    elif status_filter == 'cancelled':
        orders = query.filter(DispatchOrder.status == 'Anulowane').limit(50).all()
    else:
        orders = query.limit(100).all()

    inpost_cfg = load_inpost_config()
    return render_template('inpost_panel.html',
                           orders=orders,
                           inpost_cfg=inpost_cfg,
                           status_filter=status_filter,
                           highlight_id=highlight_id,
                           is_online=app.config.get('IS_ONLINE', False))


@app.route('/inpost/ustawienia', methods=['POST'])
@login_required
def inpost_ustawienia():
    if current_user.role not in ['wlasciciel', 'magazyn', 'sprzedaz']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('inpost_panel'))

    new_cfg = {
        'api_token': request.form.get('api_token', '').strip(),
        'org_id': request.form.get('org_id', '').strip(),
        'sandbox': request.form.get('sandbox') == '1',
        'label_format': request.form.get('label_format', 'A4').strip(),
        'sending_method': request.form.get('sending_method', 'parcel_locker').strip(),
        'dropoff_machine': request.form.get('dropoff_machine', '').strip().upper(),
        'sender_company': request.form.get('sender_company', 'LAX Aleksandra Kasztelan (RUSTEC)').strip(),
        'sender_email': request.form.get('sender_email', 'kontakt@rustec.pl').strip(),
        'sender_phone': request.form.get('sender_phone', '666975615').strip(),
        'sender_street': request.form.get('sender_street', 'Kostrogaj').strip(),
        'sender_building': request.form.get('sender_building', '5').strip(),
        'sender_city': request.form.get('sender_city', 'Płock').strip(),
        'sender_post_code': request.form.get('sender_post_code', '09-400').strip()
    }
    save_inpost_config(new_cfg)
    flash('Zapisano konfigurację InPost (API ShipX / format etykiet).', 'success')
    return redirect(url_for('inpost_panel'))


@app.route('/inpost/edytuj/<int:order_id>', methods=['POST'])
@login_required
def inpost_edytuj_zlecenie(order_id):
    import json
    order = DispatchOrder.query.get_or_404(order_id)
    order.recipient_name = request.form.get('recipient_name', order.recipient_name or '').strip()
    order.phone = request.form.get('phone', order.phone or '').strip()
    order.email = request.form.get('email', order.email or '').strip()
    order.shipping_method = request.form.get('shipping_method', order.shipping_method or 'paczkomat').strip()
    order.paczkomat_code = request.form.get('paczkomat_code', order.paczkomat_code or '').strip().upper()
    order.sender_sending_method = request.form.get('sender_sending_method', order.sender_sending_method or 'parcel_locker').strip()
    order.sender_dropoff_machine = request.form.get('sender_dropoff_machine', order.sender_dropoff_machine or '').strip().upper()
    order.address = request.form.get('address', order.address or '').strip()
    order.postal_code = request.form.get('postal_code', order.postal_code or '').strip()
    order.city = request.form.get('city', order.city or '').strip()
    try:
        order.cod_amount = float(str(request.form.get('cod_amount', '0')).replace(',', '.') or 0.0)
    except ValueError:
        pass

    # Opcjonalna korekta ilości produktów RUSTEC
    q1 = request.form.get('qty_1l')
    q5 = request.form.get('qty_5l')
    q20 = request.form.get('qty_20l')
    qs = request.form.get('qty_sample')
    if q1 is not None or q5 is not None or q20 is not None:
        new_items = []
        if int(q1 or 0) > 0: new_items.append({'name': 'RUSTEC - Butelka 1L', 'qty': int(q1)})
        if int(q5 or 0) > 0: new_items.append({'name': 'RUSTEC - Kanister 5L', 'qty': int(q5)})
        if int(q20 or 0) > 0: new_items.append({'name': 'RUSTEC - Kanister 20L', 'qty': int(q20)})
        if int(qs or 0) > 0: new_items.append({'name': 'RUSTEC - Próbka 50ml', 'qty': int(qs)})
        if new_items:
            order.items_json = json.dumps(new_items, ensure_ascii=False)

    db.session.commit()
    flash(f'Zaktualizowano dane przesyłki dla zamówienia #{order.id} ({order.recipient_name or order.client_name}).', 'success')
    return redirect(url_for('inpost_panel', highlight=order.id))


def build_inpost_csv_rows_for_order(order):
    """Buduje wiersze CSV zgodne z importem w Managerze Paczek InPost (rozbija wielopaki na osobne paczki A/B/C)."""
    import re
    rows = []
    packages = order.calculated_packages
    total_packs = len(packages)
    ref_base = order.order_ref or f"WMS-{order.id}"
    recipient = order.recipient_name or order.client_name or "Klient RUSTEC"
    name_parts = recipient.split(' ', 1)
    first_name = name_parts[0]
    last_name = name_parts[1] if len(name_parts) > 1 else "Klient"

    # Rozbicie ulicy i numeru budynku dla kuriera
    street = order.address or ""
    building_no = "1"
    m_str = re.match(r'^(.+?)\s+(\d+[a-zA-Z]?(?:\s*/\s*\d+[a-zA-Z]?)?)$', street.strip())
    if m_str:
        street = m_str.group(1).strip()
        building_no = m_str.group(2).strip()

    for idx, pkg in enumerate(packages):
        ref_str = f"{ref_base} [{idx+1}/{total_packs}] {pkg['content']}" if total_packs > 1 else f"{ref_base} ({pkg['content']})"
        # Pobranie przypisujemy do pierwszej paczki (lub dzielimy), standardowo na 1. paczce
        cod_val = f"{order.cod_amount:.2f}".replace('.', ',') if (idx == 0 and (order.cod_amount or 0) > 0) else ""
        ins_val = f"{max(order.total_gross or 0, 100.0):.2f}".replace('.', ',')

        rows.append([
            order.email or "kontakt@rustec.pl",
            order.clean_phone or "",
            pkg['size_code'],  # A, B lub C
            order.clean_paczkomat_code if order.shipping_method == 'paczkomat' else "",
            ref_str[:60],
            ins_val,
            cod_val,
            first_name,
            last_name,
            order.company_name or "",
            street,
            building_no,
            "",
            order.postal_code or "",
            order.city or "",
            f"{pkg['weight_kg']:.1f}".replace('.', ',')
        ])
    return rows


@app.route('/inpost/csv/<int:order_id>', methods=['GET'])
@login_required
def inpost_export_csv_single(order_id):
    import csv, io
    from flask import Response
    order = DispatchOrder.query.get_or_404(order_id)
    output = io.StringIO()
    output.write('\ufeff')  # BOM dla polskich znaków w Excelu i InPost
    writer = csv.writer(output, delimiter=';')
    writer.writerow([
        'e-mail', 'telefon', 'rozmiar', 'paczkomat', 'referencja',
        'ubezpieczenie', 'za_pobraniem', 'imie', 'nazwisko', 'nazwa_firmy',
        'ulica', 'numer_domu', 'numer_lokalu', 'kod_pocztowy', 'miasto', 'waga_kg'
    ])
    for r in build_inpost_csv_rows_for_order(order):
        writer.writerow(r)

    order.inpost_status = 'Pobrano CSV'
    db.session.commit()

    fname = f"InPost_{order.order_ref or ('WMS_' + str(order.id))}.csv"
    return Response(
        output.getvalue(),
        mimetype='text/csv; charset=utf-8',
        headers={'Content-Disposition': f'attachment; filename="{fname}"'}
    )


@app.route('/inpost/csv_all', methods=['GET'])
@login_required
def inpost_export_csv_all():
    import csv, io
    from flask import Response
    orders = DispatchOrder.query.filter(
        DispatchOrder.status.in_(['Do kompletacji', 'Przygotowane do wysyłki'])
    ).order_by(DispatchOrder.created_at.desc(), DispatchOrder.id.desc()).all()

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output, delimiter=';')
    writer.writerow([
        'e-mail', 'telefon', 'rozmiar', 'paczkomat', 'referencja',
        'ubezpieczenie', 'za_pobraniem', 'imie', 'nazwisko', 'nazwa_firmy',
        'ulica', 'numer_domu', 'numer_lokalu', 'kod_pocztowy', 'miasto', 'waga_kg'
    ])
    for o in orders:
        if o.shipping_method == 'odbior':
            continue
        for r in build_inpost_csv_rows_for_order(o):
            writer.writerow(r)
        if o.inpost_status == 'Do nadania':
            o.inpost_status = 'Pobrano CSV'
    db.session.commit()

    fname = f"InPost_Zbiorczy_RUSTEC_{time.strftime('%Y%m%d_%H%M')}.csv"
    return Response(
        output.getvalue(),
        mimetype='text/csv; charset=utf-8',
        headers={'Content-Disposition': f'attachment; filename="{fname}"'}
    )


@app.route('/inpost/utworz_api/<int:order_id>', methods=['POST'])
@login_required
def inpost_utworz_api(order_id):
    flash('Tworzenie zleceń przez API ShipX zostało wyłączone. Skorzystaj z bezpiecznego pobrania pliku CSV dla Managera Paczek InPost.', 'info')
    return redirect(url_for('inpost_panel', highlight=order_id))


@app.route('/inpost/zapisz_tracking/<int:order_id>', methods=['POST'])
@login_required
def inpost_zapisz_tracking(order_id):
    import json
    order = DispatchOrder.query.get_or_404(order_id)
    tracking = request.form.get('tracking_number', '').strip()
    if tracking:
        order.inpost_status = f"Nadano (Nr: {tracking})"
        if order.status == 'Do kompletacji':
            order.status = 'Przygotowane do wysyłki'
        existing = order.parsed_inpost_shipments
        first_pkg = order.calculated_packages[0] if order.calculated_packages else {}
        new_entry = {
            'id': tracking,
            'status': 'confirmed',
            'tracking_number': tracking,
            'pkg_num': 1,
            'size_code': first_pkg.get('size_code', 'B'),
            'content': first_pkg.get('content', 'Paczka RUSTEC')
        }
        order.inpost_shipments_json = json.dumps([new_entry], ensure_ascii=False)
        db.session.commit()
        flash(f'Zapisano numer przesyłki InPost ({tracking}) dla zamówienia {order.order_ref or order.id}!', 'success')
    return redirect(url_for('inpost_panel', highlight=order.id))


@app.route('/inpost/anuluj_lokalnie/<int:order_id>', methods=['POST'])
@login_required
def inpost_anuluj_lokalnie(order_id):
    order = DispatchOrder.query.get_or_404(order_id)
    order.inpost_status = 'Do nadania'
    order.inpost_shipments_json = '[]'
    db.session.commit()
    flash(f'Zresetowano status przesyłki InPost dla zamówienia #{order.id}.', 'info')
    return redirect(url_for('inpost_panel', highlight=order.id))


@app.route('/inpost/usun_zlecenie/<int:order_id>', methods=['POST'])
@login_required
def inpost_usun_zlecenie(order_id):
    """Usuwa niechciane zapytania, boty lub anuluje zamówienia wydań."""
    if current_user.role not in ['wlasciciel', 'magazyn', 'sprzedaz']:
        flash('Brak uprawnień do usuwania zleceń.', 'danger')
        return redirect(request.referrer or url_for('inpost_panel'))

    order = DispatchOrder.query.get_or_404(order_id)
    action = request.form.get('action', 'cancel')  # 'cancel', 'delete_permanent', 'restore'
    ref = order.order_ref or f"Zlecenie #{order.id}"
    client = order.client_name

    # Jeśli towar został wcześniej zdjęty ze stanu, zwróć go do magazynu
    if getattr(order, 'stock_deducted', False) and action in ['cancel', 'delete_permanent']:
        try:
            import json
            items = json.loads(order.items_json)
            for it in items:
                name = it.get('name')
                qty = it.get('qty') or it.get('quantity') or 0
                if name and qty > 0:
                    l_item = LocalItem.query.filter_by(name=name, warehouse='Magazyn Główny').first()
                    if l_item:
                        l_item.quantity += qty
            order.stock_deducted = False
        except Exception as e:
            print(f"[Usuwanie zlecenia] Błąd zwrotu stanów: {e}")

    if action == 'restore':
        order.status = 'Do kompletacji'
        order.inpost_status = 'Do nadania'
        db.session.commit()
        trigger_async_inventory_sync()
        flash(f'Przywrócono zamówienie {ref} ({client}) do realizacji.', 'success')
    elif action == 'delete_permanent':
        from mail_service import add_deleted_ref
        if order.order_ref:
            add_deleted_ref(order.order_ref)
        db.session.delete(order)
        db.session.commit()
        trigger_async_inventory_sync()
        flash(f'Zlecenie {ref} ({client}) zostało bezpowrotnie usunięte z bazy danych i zablokowane przed ponownym pobraniem z poczty.', 'info')
    else:
        # Domyślne: usuń z aktywnej kolejki wydań
        order.status = 'Anulowane'
        order.inpost_status = 'Anulowane'
        db.session.commit()
        trigger_async_inventory_sync()
        flash(f'Zlecenie {ref} ({client}) zostało usunięte z kolejki wydań (oznaczone jako anulowane / bot).', 'warning')

    return redirect(request.referrer or url_for('inpost_panel'))


@app.route('/inpost/etykieta_pdf/<int:order_id>/<int:shipment_id>', methods=['GET'])
@login_required
def inpost_pobierz_etykiete_pdf(order_id, shipment_id):
    """Pobiera oficjalną etykietę nadawczą PDF bezpośrednio z InPost ShipX API (w formacie A4 lub A6)."""
    from flask import Response
    cfg = load_inpost_config()
    api_token = cfg.get('api_token', '').strip()
    if not api_token:
        flash('Brak skonfigurowanego Tokena API InPost.', 'danger')
        return redirect(url_for('inpost_panel', highlight=order_id))

    base_url = 'https://sandbox-api-shipx-pl.easypack24.net' if cfg.get('sandbox') else 'https://api-shipx-pl.easypack24.net'
    label_type = 'A6' if cfg.get('label_format') == 'A6' else 'normal'  # 'normal' = A4, 'A6' = 100x150mm

    try:
        resp = requests.get(
            f"{base_url}/v1/shipments/{shipment_id}/label",
            headers={'Authorization': f'Bearer {api_token}'},
            params={'format': 'Pdf', 'type': label_type},
            timeout=15
        )
        if resp.status_code == 200:
            return Response(
                resp.content,
                mimetype='application/pdf',
                headers={'Content-Disposition': f'inline; filename="Etykieta_InPost_{shipment_id}_{label_type}.pdf"'}
            )
        else:
            flash(f'Etykieta w InPost jest jeszcze generowana lub przesyłka wymaga opłacenia w Managerze Paczek (kod {resp.status_code}): {resp.text[:200]}', 'warning')
    except Exception as e:
        flash(f'Błąd pobierania etykiety z InPost: {str(e)}', 'danger')

    return redirect(url_for('inpost_panel', highlight=order_id))


@app.route('/etykieta_wysylkowa/<int:order_id>', methods=['GET'])
@login_required
def etykieta_wysylkowa(order_id):
    order = DispatchOrder.query.get(order_id)
    if not order:
        flash('Zlecenie nie istnieje.', 'danger')
        return redirect(url_for('dashboard'))
        
    # Oznaczamy zamówienie lokalnie jako "Przygotowane do wysyłki"
    if order.status == 'Do kompletacji':
        order.status = 'Przygotowane do wysyłki'
        db.session.commit()
        
    items = order.parsed_items
    packages = order.calculated_packages
    inpost_cfg = load_inpost_config()
    label_format = request.args.get('format', inpost_cfg.get('label_format', 'A4'))
        
    return render_template('druk_etykieta_wysylkowa.html',
                           order=order,
                           items=items,
                           packages=packages,
                           inpost_cfg=inpost_cfg,
                           label_format=label_format)

@app.route('/sync_woocommerce', methods=['POST'])
@login_required
def sync_woocommerce():
    if current_user.role not in ['magazyn', 'wlasciciel']:
        flash('Brak uprawnień do synchronizacji ze sklepem.', 'danger')
        return redirect(url_for('dashboard'))
        
    try:
        ensure_dispatch_columns()
        rustec_csv_count = sync_local_rustec_csv()
        from woocommerce import API
        wcapi = API(
            url="https://mieszalniaplock.pl",
            consumer_key="ck_e475b59c9a5c0ff4bb0209e93b1385cc04f25122",
            consumer_secret="cs_95a9a4d3c909a505b4c9070b0bf0fbb2e3c737bf",
            version="wc/v3",
            timeout=10
        )
        
        # Pobieramy zamówienia w trakcie realizacji
        orders = wcapi.get("orders", params={"status": "processing"}).json()
        
        if not isinstance(orders, list):
            flash("Błąd pobierania danych ze sklepu lub zły format danych.", "danger")
            return redirect(url_for('dashboard'))
            
        imported_count = 0
        for order in orders:
            new_order = extract_woo_order_to_dispatch(order)
            if new_order:
                db.session.add(new_order)
                db.session.commit()
                try:
                    import json
                    items_list = json.loads(new_order.items_json)
                    deduct_wms_stock_for_order(items_list, new_order.order_ref, source="mieszalniaplock.pl")
                    db.session.commit()
                except Exception as e:
                    print(f"[WMS] Błąd zdjęcia stanu dla WooCommerce: {e}")
                imported_count += 1
                
        db.session.commit()
        if imported_count > 0:
            trigger_async_inventory_sync()
        total_imp = imported_count + rustec_csv_count
        if total_imp > 0:
            flash(f"Pomyślnie pobrano {total_imp} nowych zamówień ze sklepów (mieszalniaplock.pl / rustec.pl)!", "success")
        else:
            flash("Sklepy zsynchronizowane. Brak nowych zamówień do pobrania.", "success")
            
    except Exception as e:
        flash(f"Błąd połączenia ze sklepem WooCommerce: {str(e)}", "danger")
        
    return redirect(url_for('dashboard'))


_last_auto_mail_sync_ts = 0

def check_and_trigger_auto_mail_sync():
    """W tle sprawdza i pobiera nowe zamówienia z poczty Zenbox co 3 minuty przy odwiedzinach dashboardu/inpost."""
    global _last_auto_mail_sync_ts
    now = time.time()
    if now - _last_auto_mail_sync_ts < 180:
        return
    _last_auto_mail_sync_ts = now
    import threading
    def _bg_mail_sync():
        with app.app_context():
            try:
                ensure_dispatch_columns()
                from mail_service import fetch_and_import_email_orders
                res = fetch_and_import_email_orders(db.session, DispatchOrder, limit=25)
                if res.get('success') and res.get('imported_count', 0) > 0:
                    trigger_async_inventory_sync()
            except Exception as e:
                print(f"[AutoMailSync] Błąd sprawdzania poczty: {e}")
    threading.Thread(target=_bg_mail_sync, daemon=True).start()


@app.route('/sync_mail', methods=['POST'])
@login_required
def sync_mail():
    if current_user.role not in ['magazyn', 'wlasciciel']:
        flash('Brak uprawnień do synchronizacji poczty.', 'danger')
        return redirect(url_for('dashboard'))
    try:
        ensure_dispatch_columns()
        from mail_service import fetch_and_import_email_orders
        res = fetch_and_import_email_orders(db.session, DispatchOrder, limit=30)
        if res.get('success'):
            cnt = res.get('imported_count', 0)
            if cnt > 0:
                trigger_async_inventory_sync()
                flash(f"📥 Pomyślnie pobrano {cnt} nowych zamówień z poczty Zenbox (kontakt@rustec.pl)! Zamówienia są gotowe do wysyłki InPost.", "success")
            else:
                flash("Poczta zsynchronizowana. Brak nowych zamówień w skrzynce.", "info")
        else:
            flash(f"Błąd synchronizacji poczty Zenbox: {res.get('error')}", "danger")
    except Exception as e:
        flash(f"Błąd pobierania wiadomości e-mail: {e}", "danger")
    return redirect(request.referrer or url_for('inpost_panel'))

@app.route('/nowe_zlecenie_wydania', methods=['GET', 'POST'])
@login_required
def nowe_zlecenie_wydania():
    if current_user.role not in ['wlasciciel', 'magazyn', 'sprzedaz']:
        flash('Brak uprawnień do zlecania wydań.', 'danger')
        return redirect(url_for('dashboard'))
        
    if request.method == 'POST':
        client_name = request.form.get('client_name', 'Nieznany Klient').strip()
        
        import json, re
        items = []
        
        qty_sample = int(request.form.get('qty_sample', 0) or 0)
        if qty_sample > 0: items.append({'name': 'RUSTEC - Próbka 50ml', 'qty': qty_sample})

        qty_1l = int(request.form.get('qty_1l', 0) or 0)
        if qty_1l > 0: items.append({'name': 'RUSTEC - Butelka 1L', 'qty': qty_1l})
        
        qty_5l = int(request.form.get('qty_5l', 0) or 0)
        if qty_5l > 0: items.append({'name': 'RUSTEC - Kanister 5L', 'qty': qty_5l})
        
        qty_20l = int(request.form.get('qty_20l', 0) or 0)
        if qty_20l > 0: items.append({'name': 'RUSTEC - Kanister 20L', 'qty': qty_20l})
        
        custom_item = request.form.get('custom_item')
        custom_qty = int(request.form.get('custom_qty', 0) or 0)
        if custom_item and custom_qty > 0:
            items.append({'name': custom_item, 'qty': custom_qty})
            
        if not items:
            flash('Musisz podać co najmniej jeden towar do wydania.', 'warning')
            return redirect(url_for('nowe_zlecenie_wydania'))

        phone = request.form.get('phone', '').strip()
        email = request.form.get('email', '').strip()
        shipping_method = request.form.get('shipping_method', 'paczkomat').strip()
        raw_pkm = request.form.get('paczkomat_code', '').strip().upper()
        m_code = re.match(r'^((?:POP-)?[A-Z]{3}\d{2,4}[A-Z0-9]{0,5})', raw_pkm)
        paczkomat_code = m_code.group(1) if m_code else raw_pkm
        address = request.form.get('address', '').strip()
        postal_code = request.form.get('postal_code', '').strip()
        city = request.form.get('city', '').strip()
        try:
            cod_amount = float(str(request.form.get('cod_amount', '0')).replace(',', '.') or 0.0)
        except ValueError:
            cod_amount = 0.0

        order_ref = f"WMS-{time.strftime('%y%m%d')}-{str(uuid.uuid4())[:4].upper()}"
            
        new_order = DispatchOrder(
            client_name=f"{order_ref} - {client_name}",
            items_json=json.dumps(items, ensure_ascii=False),
            created_at=time.strftime('%Y-%m-%d %H:%M'),
            order_ref=order_ref,
            source='Mieszalnia / Telefon',
            recipient_name=client_name,
            phone=phone,
            email=email,
            shipping_method=shipping_method,
            paczkomat_code=paczkomat_code,
            address=address,
            postal_code=postal_code,
            city=city,
            cod_amount=cod_amount,
            payment_method='cod' if cod_amount > 0 else 'przelew_tradycyjny',
            inpost_status='Do nadania'
        )
        db.session.add(new_order)
        db.session.commit()
        
        flash('Zlecenie wydania i przesyłki InPost przekazane do realizacji!', 'success')
        if request.form.get('go_to_inpost') == '1':
            return redirect(url_for('inpost_panel', highlight=new_order.id))
        return redirect(url_for('dashboard'))
        
    all_items = LocalItem.query.all()
    return render_template('nowe_zlecenie_wydania.html', items=all_items)

@app.route('/realizuj_wydanie/<int:order_id>', methods=['POST'])
@login_required
def realizuj_wydanie(order_id):
    if current_user.role not in ['wlasciciel', 'magazyn']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    order = DispatchOrder.query.get(order_id)
    if order and order.status in ['Do kompletacji', 'Przygotowane do wysyłki']:
        import json
        items = json.loads(order.items_json)
        
        transaction_batch_id = str(uuid.uuid4())[:8]
        
        # Jeśli stan NIE został zdjęty wcześniej (np. zlecenia zrobione ręcznie w WMS)
        if not getattr(order, 'stock_deducted', False):
            deduct_wms_stock_for_order(items, order.order_ref or f"WYD-{order.id}", source=order.source or 'WMS', username=current_user.username)
            order.stock_deducted = True
            
        # Zdejmij kartony wysyłkowe (regulacja stanu kartonów podczas wysyłki w WMS)
        carton_logs = deduct_shipping_cartons(order, transaction_batch_id, current_user.username, current_user.role)
        
        # --- AUTOMATYCZNE WYSTAWIENIE DOKUMENTU SPRZEDAŻY I RW KARTONU W STREAMSOFT EWA ---
        doc_info = ""
        try:
            from ewa_service import auto_create_sale_document
            sale_res = auto_create_sale_document(order, operator=current_user.username)
            if sale_res.get('success'):
                doc_nr = sale_res.get('cnr', '')
                doc_t = "Faktura VAT" if sale_res.get('doc_type') == 'FAS' else "Paragon"
                ship_txt = "Darmowa wysyłka (zamówienie >= 600 zł netto)" if sale_res.get('shipping_free') else f"+ wysyłka {sale_res.get('shipping_cost_net', 15.45):.2f} zł netto"
                c_txt = ""
                if sale_res.get('carton'):
                    c_txt = f" oraz RW kartonu {sale_res['carton'].get('carton_name')} ({sale_res['carton'].get('rw_cnr')})"
                doc_info = f" [Streamsoft Ewa: Wystawiono {doc_t} {doc_nr} ({ship_txt}){c_txt}]"
            else:
                doc_info = f" [Ewa ostrzeżenie: {sale_res.get('error', 'błąd bridge')}]"
        except Exception as e_ewa:
            print(f"Błąd automatycznego wystawiania w Ewa: {e_ewa}")
            doc_info = f" [Błąd Ewa: {e_ewa}]"

        order.status = 'Wydane'
        db.session.commit()
        trigger_async_inventory_sync()
        trigger_async_inventory_sync()
        box_info = f" (WMS: Zdjęto karton fizyczny: {', '.join(carton_logs)})" if carton_logs else ""
        flash(f'Zlecenie dla {order.client_name} zostało skompletowane i wydane z magazynu.{box_info}{doc_info}', 'success')
        
        # --- WOOCOMMERCE AKTUALIZACJA STATUSU ---
        if order.client_name.startswith('e-Sklep #'):
            try:
                woo_id = order.client_name.split('#')[1].split(' ')[0]
                import threading
                def update_woo_status(oid):
                    from woocommerce import API
                    wcapi = API(
                        url="https://mieszalniaplock.pl",
                        consumer_key="ck_e475b59c9a5c0ff4bb0209e93b1385cc04f25122",
                        consumer_secret="cs_95a9a4d3c909a505b4c9070b0bf0fbb2e3c737bf",
                        version="wc/v3",
                        timeout=10
                    )
                    # Status "completed" w WooCommerce tłumaczy się jako "Zrealizowane" (wysłane do klienta)
                    wcapi.put(f"orders/{oid}", {"status": "completed"}).json()
                    
                # Uruchamiamy w tle żeby nie spowalniać pulpitu magazyniera
                threading.Thread(target=update_woo_status, args=(woo_id,), daemon=True).start()
            except Exception:
                pass
        # ----------------------------------------
        
    return redirect(url_for('dashboard'))

@app.route('/magazyn/przyjmij_produkcje/<int:transfer_id>', methods=['POST'])
@login_required
def magazyn_przyjmij_produkcje(transfer_id):
    if current_user.role not in ['magazyn', 'wlasciciel']:
        flash('Brak uprawnień do przyjęcia produkcji na magazyn.', 'danger')
        return redirect(url_for('dashboard'))
        
    ensure_production_transfer_table()
    transfer = ProductionTransfer.query.get_or_404(transfer_id)
    if 'Oczekuje' not in transfer.status:
        flash(f'To przekazanie ma już status: {transfer.status}.', 'warning')
        return redirect(url_for('dashboard'))
        
    items = transfer.parsed_items
    if not items:
        flash('Błąd: brak pozycji do przyjęcia w tym przekazaniu.', 'danger')
        return redirect(url_for('dashboard'))
        
    packaging_map = {
        '1L':    (['BUTELKA 1L KAS  CZARNA', 'Opakowanie puste - Butelka 1L', 'Opakowanie puste - Butelka 1L HDPE'], 'BUTELKA 1L KAS  CZARNA', 'szt'),
        '5L':    (['KANISTER 5L N   CZARNY', 'Opakowanie puste - Kanister 5L', 'Kanister 5L HDPE UN'], 'KANISTER 5L N   CZARNY', 'szt'),
        '20L':   (['Opakowanie puste - Kanister 20L', 'Kanister 20L'], 'Opakowanie puste - Kanister 20L', 'szt'),
        '400ml': (['Opakowanie puste - Zbiorniczek 400ml'], 'Opakowanie puste - Zbiorniczek 400ml', 'szt'),
        '50ml':  (['Opakowanie puste - Buteleczka 50ml'], 'Opakowanie puste - Buteleczka 50ml', 'szt'),
    }
    
    finished_map = {
        '1L':    (['Rustec polimerowy konwerter rdzy 1litr', 'RUSTEC - Butelka 1L'], 'Rustec polimerowy konwerter rdzy 1litr', 'szt'),
        '5L':    (['Rustec polimerowy konwerter rdzy 5L', 'RUSTEC - Kanister 5L'], 'Rustec polimerowy konwerter rdzy 5L', 'szt'),
        '20L':   (['RUSTEC - Kanister 20L'], 'RUSTEC - Kanister 20L', 'szt'),
        '400ml': (['RUSTEC - Zbiorniczek 400ml'], 'RUSTEC - Zbiorniczek 400ml', 'szt'),
        '50ml':  (['RUSTEC - Próbka 50ml'], 'RUSTEC - Próbka 50ml', 'szt'),
    }
    
    now_ts = time.strftime('%Y-%m-%d %H:%M')
    tx_batch_id = str(uuid.uuid4())[:8]
    accepted_summary = []
    
    for size, qty in items.items():
        qty = int(qty or 0)
        if qty <= 0:
            continue
            
        # 1. Zdejmij puste opakowanie z Magazynu Głównego
        cands, def_name, unit = packaging_map.get(size, ([f"Opakowanie puste - {size}"], f"Opakowanie puste - {size}", 'szt'))
        empty_item = find_or_create_local_item(cands, def_name, warehouse='Magazyn Główny', default_unit=unit)
        empty_item.quantity -= qty
        
        db.session.add(LocalHistory(
            uuid=f"ACC-{tx_batch_id}-EMP-{size}", timestamp=now_ts,
            username=current_user.username, role=current_user.role,
            type='wydanie', item_name=empty_item.name, warehouse='Magazyn Główny', quantity=qty
        ))
        db.session.add(QueuedTransaction(
            uuid=f"ACC-{tx_batch_id}-EMP-{size}", user_id=current_user.server_id,
            item_name=empty_item.name, type='wydanie',
            warehouse='Magazyn Główny', quantity=qty, timestamp_local=now_ts
        ))
        
        # 2. Dodaj wyrób gotowy na Magazyn Główny (dostępny od razu do sprzedaży)
        f_cands, f_def_name, unit = finished_map.get(size, ([f"RUSTEC - {size}"], f"RUSTEC - {size}", 'szt'))
        fin_item = find_or_create_local_item(f_cands, f_def_name, warehouse='Magazyn Główny', default_unit=unit)
        fin_item.quantity += qty
        accepted_summary.append(f"{qty}x {fin_item.name}")
        
        db.session.add(LocalHistory(
            uuid=f"ACC-{tx_batch_id}-PROD-{size}", timestamp=now_ts,
            username=current_user.username, role=current_user.role,
            type='produkcja', item_name=fin_item.name, warehouse='Magazyn Główny', quantity=qty
        ))
        db.session.add(QueuedTransaction(
            uuid=f"ACC-{tx_batch_id}-PROD-{size}", user_id=current_user.server_id,
            item_name=fin_item.name, type='przyjecie',
            warehouse='Magazyn Główny', quantity=qty, timestamp_local=now_ts
        ))
        
    # 3. Zdejmij nakrętki 38mm (dla kanistrów 5L oraz butelek 1L)
    caps_needed = int(items.get('1L', 0) or 0) + int(items.get('5L', 0) or 0)
    if caps_needed > 0:
        cap_item = find_or_create_local_item(['NAKRĘTKA 38 CZERWONA', 'Korek z plombą 1L'], 'NAKRĘTKA 38 CZERWONA', warehouse='Magazyn Główny', default_unit='szt')
        cap_item.quantity -= caps_needed
        db.session.add(LocalHistory(
            uuid=f"ACC-{tx_batch_id}-CAPS", timestamp=now_ts,
            username=current_user.username, role=current_user.role,
            type='wydanie', item_name=cap_item.name, warehouse='Magazyn Główny', quantity=caps_needed
        ))
        db.session.add(QueuedTransaction(
            uuid=f"ACC-{tx_batch_id}-CAPS", user_id=current_user.server_id,
            item_name=cap_item.name, type='wydanie',
            warehouse='Magazyn Główny', quantity=caps_needed, timestamp_local=now_ts
        ))
        
    transfer.status = 'Przyjęte na stan'
    transfer.accepted_by = current_user.username
    transfer.accepted_at = now_ts
    
    # --- AUTO-SYNC DO STREAMSOFT EWA (PW WYROBÓW + RW OPAKOWAŃ) ---
    try:
        from ewa_service import auto_create_pw_for_bottling, auto_create_rw_for_packaging
        pw_res = auto_create_pw_for_bottling(items, operator=current_user.username)
        rw_res = auto_create_rw_for_packaging(items, operator=current_user.username)
        if pw_res.get('success'):
            print(f"[EWA AUTO-SYNC] Przekazanie #{transfer.id}: Wystawiono {pw_res.get('cnr')} i {rw_res.get('cnr')}")
    except Exception as ewa_err:
        print(f"[EWA AUTO-SYNC ERROR] {ewa_err}")
    
    db.session.commit()
    trigger_async_inventory_sync()
    flash(f"✅ Przyjęto na stan magazynu przekazanie #{transfer.id}: {', '.join(accepted_summary)} (łącznie {transfer.total_liters:.1f} L). Towar jest dostępny do sprzedaży, a puste butelki/kanistry i nakrętki zostały zaktualizowane.", 'success')
    return redirect(url_for('dashboard'))

@app.route('/magazyn/odrzuc_produkcje/<int:transfer_id>', methods=['POST'])
@login_required
def magazyn_odrzuc_produkcje(transfer_id):
    if current_user.role not in ['magazyn', 'wlasciciel']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    ensure_production_transfer_table()
    transfer = ProductionTransfer.query.get_or_404(transfer_id)
    if 'Oczekuje' not in transfer.status:
        flash(f'To przekazanie ma status: {transfer.status}.', 'warning')
        return redirect(url_for('dashboard'))
        
    reason = request.form.get('reason', '').strip() or 'Brak podanego powodu'
    now_ts = time.strftime('%Y-%m-%d %H:%M')
    
    transfer.status = 'Odrzucone'
    transfer.accepted_by = current_user.username
    transfer.accepted_at = now_ts
    transfer.notes = (transfer.notes or '') + f"\n[{now_ts} ODRZUCONE przez {current_user.username}]: {reason}"
    
    bulk_item = LocalItem.query.filter(
        LocalItem.name.like('%RUSTEC - Odrdzewiacz%'),
        LocalItem.warehouse == 'Produkcja - Bufor'
    ).first()
    if not bulk_item:
        bulk_item = LocalItem(name='RUSTEC - Odrdzewiacz (Preparat Gotowy)', warehouse='Produkcja - Bufor', quantity=0, unit='L')
        db.session.add(bulk_item)
    bulk_item.quantity = round(bulk_item.quantity + transfer.total_liters, 2)
    
    db.session.add(LocalHistory(
        uuid=f"REJ-{str(uuid.uuid4())[:8]}", timestamp=now_ts,
        username=current_user.username, role=current_user.role,
        type='przyjecie', item_name=bulk_item.name, warehouse='Produkcja - Bufor', quantity=int(transfer.total_liters)
    ))
    
    db.session.commit()
    flash(f"⚠️ Odrzucono przekazanie #{transfer.id}. {transfer.total_liters:.1f} L płynu zwrócono na stan Produkcja - Bufor.", 'warning')
    return redirect(url_for('dashboard'))

@app.route('/import_danych', methods=['GET', 'POST'])
@login_required
def import_danych():
    if current_user.role not in ['wlasciciel', 'ksiegowa', 'magazyn']:
        flash('Brak uprawnień do importu.', 'danger')
        return redirect(url_for('dashboard'))
        
    if request.method == 'POST':
        import csv
        import io
        file = request.files.get('file')
        if not file or not (file.filename.endswith('.csv') or file.filename.endswith('.xml')):
            flash('Proszę wgrać poprawny plik (.csv lub .xml)', 'danger')
            return redirect(url_for('import_danych'))
            
        allowed_nips_raw = request.form.get('allowed_nips', '')
        allowed_nips = [n.strip().replace('-', '') for n in allowed_nips_raw.split(',') if n.strip()]

        fname_lower = file.filename.lower()
        if fname_lower.endswith(('.xml', '.html', '.htm')):
            try:
                raw_bytes = file.stream.read()
                raw_text = raw_bytes.decode('utf-8', errors='ignore')
                items_to_import = []
                seller_nip = "BRAK"
                invoice_num = str(uuid.uuid4())[:8]

                if fname_lower.endswith('.xml'):
                    import xml.etree.ElementTree as ET
                    root = ET.fromstring(raw_text)
                    for p1 in root.iter():
                        if p1.tag.endswith('Podmiot1'):
                            for child in p1.iter():
                                if child.tag.endswith('NIP'):
                                    seller_nip = child.text.strip()
                                    break
                    for fa in root.iter():
                        if fa.tag.endswith('Fa'):
                            for child in fa:
                                if child.tag.endswith('P_2'):
                                    invoice_num = child.text.strip().replace('/', '-')
                                    break
                    for elem in root.iter():
                        if elem.tag.endswith('FaWiersz'):
                            name_elem = None
                            qty_elem = None
                            for child in elem:
                                if child.tag.endswith('P_7'):
                                    name_elem = child
                                elif child.tag.endswith('P_8B'):
                                    qty_elem = child
                            if name_elem is not None and qty_elem is not None and name_elem.text and qty_elem.text:
                                try:
                                    q = int(float(qty_elem.text.strip().replace(',', '.')))
                                    if q > 0:
                                        items_to_import.append((name_elem.text.strip(), q))
                                except ValueError:
                                    pass
                else:
                    # Parsowanie faktury HTML z KSeF
                    nips = re.findall(r'NIP:\s*(?:<b>)?\s*(\d{10})\s*(?:</b>)?', raw_text, re.IGNORECASE)
                    if nips:
                        seller_nip = nips[0]
                    m_inv = re.search(r"Kolejny numer faktury[^:]*:\s*<b>\s*([^<]+)\s*</b>", raw_text, re.IGNORECASE)
                    if not m_inv:
                        m_inv = re.search(r"Kolejny numer faktury[^:]*:\s*([A-Za-z0-9\-\_\/]+)", raw_text, re.IGNORECASE)
                    if m_inv:
                        invoice_num = m_inv.group(1).strip().replace('/', '-')

                    tr_pattern = re.compile(r'<tr>(.*?)</tr>', re.DOTALL | re.IGNORECASE)
                    td_pattern = re.compile(r'<td[^>]*>(.*?)</td>', re.DOTALL | re.IGNORECASE)
                    for tr in tr_pattern.findall(raw_text):
                        tds = td_pattern.findall(tr)
                        if len(tds) >= 8:
                            td_texts = [re.sub(r'<[^>]+>', ' ', td).strip() for td in tds]
                            td_texts = [re.sub(r'\s+', ' ', t) for t in td_texts]
                            if td_texts[0].isdigit():
                                desc = td_texts[2]
                                qty_str = td_texts[5].replace(',', '.')
                                try:
                                    q = int(float(qty_str))
                                    if q > 0:
                                        items_to_import.append((desc, q))
                                except ValueError:
                                    pass

                if allowed_nips and seller_nip not in allowed_nips:
                    flash(f'Zignorowano fakturę. NIP dostawcy ({seller_nip}) nie znajduje się na Twojej białej liście.', 'warning')
                    return redirect(url_for('import_danych'))

                imported_count = 0
                for item_name, quantity in items_to_import:
                    warehouse = 'Magazyn Główny'
                    import hashlib
                    line_hash = hashlib.md5(item_name.encode('utf-8')).hexdigest()[:6]
                    deterministic_uuid = f"KSEF-{seller_nip}-{invoice_num}-{line_hash}"

                    if LocalHistory.query.filter_by(uuid=deterministic_uuid).first():
                        continue

                    queued_tx = QueuedTransaction(
                        uuid=deterministic_uuid, user_id=current_user.server_id,
                        item_name=item_name, type='przyjecie',
                        warehouse=warehouse, quantity=quantity,
                        timestamp_local=time.strftime('%Y-%m-%d %H:%M')
                    )
                    db.session.add(queued_tx)

                    local_item = LocalItem.query.filter_by(name=item_name, warehouse=warehouse).first()
                    if not local_item:
                        local_item = LocalItem(name=item_name, warehouse=warehouse, quantity=0)
                        db.session.add(local_item)
                    local_item.quantity += quantity

                    db.session.add(LocalHistory(
                        uuid=queued_tx.uuid, timestamp=queued_tx.timestamp_local,
                        username=current_user.username, role=current_user.role,
                        type='przyjecie', item_name=item_name, warehouse=warehouse, quantity=quantity
                    ))
                    imported_count += 1

                db.session.commit()
                if imported_count > 0:
                    flash(f'Zaimportowano {imported_count} nowych pozycji z faktury KSeF (NIP: {seller_nip}).', 'success')
                else:
                    flash(f'Faktura przetworzona, ale brak nowych pozycji (zignorowano duplikaty).', 'info')
                return redirect(url_for('dashboard'))
            except Exception as e:
                flash(f'Błąd podczas analizy pliku KSeF (XML/HTML): {str(e)}', 'danger')
                return redirect(url_for('import_danych'))
            
        stream = io.StringIO(file.stream.read().decode("UTF8"), newline=None)
        csv_input = csv.reader(stream, delimiter=',')
        
        imported_count = 0
        for row in csv_input:
            # Pomiń nagłówki lub puste wiersze
            if len(row) >= 3 and row[0].lower() != 'nazwa':
                item_name = row[0].strip()
                warehouse = row[1].strip()
                try:
                    quantity = int(row[2].strip())
                    if quantity > 0:
                        queued_tx = QueuedTransaction(
                            uuid=str(uuid.uuid4()), user_id=current_user.server_id,
                            item_name=item_name, type='przyjecie',
                            warehouse=warehouse, quantity=quantity,
                            timestamp_local=time.strftime('%Y-%m-%d %H:%M')
                        )
                        db.session.add(queued_tx)
                        
                        local_item = LocalItem.query.filter_by(name=item_name, warehouse=warehouse).first()
                        if not local_item:
                            local_item = LocalItem(name=item_name, warehouse=warehouse, quantity=0)
                            db.session.add(local_item)
                        local_item.quantity += quantity
                        
                        db.session.add(LocalHistory(
                            uuid=queued_tx.uuid, timestamp=queued_tx.timestamp_local,
                            username=current_user.username, role=current_user.role,
                            type='przyjecie', item_name=item_name, warehouse=warehouse, quantity=quantity
                        ))
                        imported_count += 1
                except ValueError:
                    continue
        
        db.session.commit()
        flash(f'Pomyślnie zaimportowano {imported_count} pozycji z pliku CSV.', 'success')
        return redirect(url_for('dashboard'))
        
    return render_template('import.html')


@app.route('/zlecenie_rozlewu', methods=['POST'])
@login_required
def zlecenie_rozlewu():
    if current_user.role not in ['wlasciciel']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    pkg_type = request.form.get('pkg_type')
    qty = int(request.form.get('qty', 0))
    
    if qty > 0 and pkg_type in ['50ml', '400ml', '1L', '5L', '20L']:
        if pkg_type == '1L':
            p_name = 'ROZLEW: RUSTEC - Butelka 1L'
        elif pkg_type == '5L':
            p_name = 'ROZLEW: RUSTEC - Kanister 5L'
        elif pkg_type == '20L':
            p_name = 'ROZLEW: RUSTEC - Kanister 20L'
        elif pkg_type == '400ml':
            p_name = 'ROZLEW: RUSTEC - Zbiorniczek 400ml'
        elif pkg_type == '50ml':
            p_name = 'ROZLEW: RUSTEC - Próbka 50ml'
            
        new_order = PendingOrder(
            product_name=p_name,
            target_qty=qty,
            created_at=time.strftime('%Y-%m-%d %H:%M')
        )
        db.session.add(new_order)
        db.session.commit()
        flash(f'Zlecono rozlew: {qty} szt. opakowań {pkg_type}.', 'success')
        
    return redirect(url_for('zlecenie_produkcyjne'))

@app.route('/zrealizuj_rozlew', methods=['POST'])
@login_required
def zrealizuj_rozlew():
    if current_user.role not in ['produkcja', 'wlasciciel']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
        
    order_id = request.form.get('order_id')
    order = PendingOrder.query.get(order_id)
    
    if order and order.status == 'Oczekujące' and order.product_name.startswith('ROZLEW:'):
        qty = int(order.target_qty)
        
        # Ustal co to za opakowanie
        if '1L' in order.product_name:
            vol_per_pkg = 1.0
            finished_sku = 'RUSTEC - Butelka 1L'
            empty_sku = 'Opakowanie puste - Butelka 1L'
        elif '5L' in order.product_name:
            vol_per_pkg = 5.0
            finished_sku = 'RUSTEC - Kanister 5L'
            empty_sku = 'Opakowanie puste - Kanister 5L'
        elif '20L' in order.product_name:
            vol_per_pkg = 20.0
            finished_sku = 'RUSTEC - Kanister 20L'
            empty_sku = 'Opakowanie puste - Kanister 20L'
        elif '400ml' in order.product_name:
            vol_per_pkg = 0.4
            finished_sku = 'RUSTEC - Zbiorniczek 400ml'
            empty_sku = 'Opakowanie puste - Zbiorniczek 400ml'
        elif '50ml' in order.product_name:
            vol_per_pkg = 0.05
            finished_sku = 'RUSTEC - Próbka 50ml'
            empty_sku = 'Opakowanie puste - Buteleczka 50ml'
        else:
            flash('Nieznany typ rozlewu.', 'danger')
            return redirect(url_for('dashboard'))
            
        total_liters_needed = round(qty * vol_per_pkg, 2)
        bulk_sku = 'RUSTEC - Odrdzewiacz (Preparat Gotowy)'
        
        # 1. Zdejmij płyn z bufora (Luzem)
        bulk_item = LocalItem.query.filter_by(name=bulk_sku).first()
        if not bulk_item: bulk_item = LocalItem(name=bulk_sku, warehouse='Magazyn Główny', quantity=0); db.session.add(bulk_item)
        bulk_item.quantity -= total_liters_needed
        
        # 2. Zdejmij puste opakowania
        empty_item = LocalItem.query.filter_by(name=empty_sku).first()
        if not empty_item: empty_item = LocalItem(name=empty_sku, warehouse='Magazyn Główny', quantity=0); db.session.add(empty_item)
        empty_item.quantity -= qty
        
        # 3. Dodaj pełne opakowania na Magazyn Główny
        finished_item = LocalItem.query.filter_by(name=finished_sku).first()
        if not finished_item: finished_item = LocalItem(name=finished_sku, warehouse='Magazyn Główny', quantity=0); db.session.add(finished_item)
        finished_item.quantity += qty
        
        # Zapisujemy historię operacji
        tx_id = str(uuid.uuid4())[:8]
        db.session.add(LocalHistory(uuid=f"ROZ-{tx_id}-BULK", timestamp=time.strftime('%Y-%m-%d %H:%M'), username=current_user.username, role=current_user.role, type='wydanie', item_name=bulk_sku, warehouse='Magazyn Główny', quantity=total_liters_needed))
        db.session.add(LocalHistory(uuid=f"ROZ-{tx_id}-EMPTY", timestamp=time.strftime('%Y-%m-%d %H:%M'), username=current_user.username, role=current_user.role, type='wydanie', item_name=empty_sku, warehouse='Magazyn Główny', quantity=qty))
        db.session.add(LocalHistory(uuid=f"ROZ-{tx_id}-FULL", timestamp=time.strftime('%Y-%m-%d %H:%M'), username=current_user.username, role=current_user.role, type='produkcja', item_name=finished_sku, warehouse='Magazyn Główny', quantity=qty))
        
        # --- AUTO-SYNC DO STREAMSOFT EWA (PW WYROBÓW + RW OPAKOWAŃ) ---
        try:
            from ewa_service import auto_create_pw_for_bottling, auto_create_rw_for_packaging
            pkg_key = '1L' if '1L' in order.product_name else ('5L' if '5L' in order.product_name else None)
            if pkg_key:
                pw_res = auto_create_pw_for_bottling({pkg_key: qty}, operator=current_user.username)
                rw_res = auto_create_rw_for_packaging({pkg_key: qty}, operator=current_user.username)
                if pw_res.get('success'):
                    print(f"[EWA AUTO-SYNC] Rozlew #{order.id}: Wystawiono {pw_res.get('cnr')} i {rw_res.get('cnr')}")
        except Exception as ewa_err:
            print(f"[EWA AUTO-SYNC ERROR] {ewa_err}")

        order.status = 'Zrealizowane'
        db.session.commit()
        
        flash(f'Zrealizowano rozlew! Dodano {qty} szt. {finished_sku} na Magazyn. Zużyto {total_liters_needed}L płynu.', 'success')
        
    return redirect(url_for('dashboard'))



def get_rustec_stock_dict():
    """Zwraca słownik aktualnych dostępnych stanów magazynowych RUSTEC w Magazynie Głównym WMS."""
    item_1l = LocalItem.query.filter(
        (LocalItem.name == 'RUSTEC - Butelka 1L') | 
        (LocalItem.name == 'Rustec polimerowy konwerter rdzy 1litr')
    ).filter_by(warehouse='Magazyn Główny').first()

    item_5l = LocalItem.query.filter(
        (LocalItem.name == 'RUSTEC - Kanister 5L') | 
        (LocalItem.name == 'Rustec polimerowy konwerter rdzy 5L')
    ).filter_by(warehouse='Magazyn Główny').first()

    item_sample = LocalItem.query.filter(
        (LocalItem.name == 'RUSTEC - Próbka 50ml') | 
        (LocalItem.name.contains('Próbka 50ml'))
    ).filter_by(warehouse='Magazyn Główny').first()

    qty_1l = max(0, int(item_1l.quantity)) if item_1l else 0
    qty_5l = max(0, int(item_5l.quantity)) if item_5l else 0
    qty_sample = max(0, int(item_sample.quantity)) if item_sample else 0

    return {
        '1L': qty_1l,
        '5L': qty_5l,
        'SAMPLE': qty_sample
    }

def trigger_async_inventory_sync():
    """Uruchamia pełną synchronizację stanów WMS <-> WooCommerce <-> rustec.pl w osobnym wątku."""
    import threading
    t = threading.Thread(target=sync_woo_rustec_inventory, daemon=True)
    t.start()

def sync_woo_rustec_inventory():
    """Precyzyjna synchronizacja stanów magazynowych WMS z WooCommerce (mieszalniaplock.pl) oraz rustec.pl."""
    try:
        from woocommerce import API
        wcapi = API(
            url="https://mieszalniaplock.pl",
            consumer_key="ck_e475b59c9a5c0ff4bb0209e93b1385cc04f25122",
            consumer_secret="cs_95a9a4d3c909a505b4c9070b0bf0fbb2e3c737bf",
            version="wc/v3",
            timeout=10
        )
        
        with app.app_context():
            stock = get_rustec_stock_dict()
            qty_1l = stock['1L']
            qty_5l = stock['5L']
            qty_sample = stock['SAMPLE']

            # 1. Zapis pliku JSON dla sklepu rustec.pl
            try:
                rustec_stock_file = r'D:\Sklep internettowy strona\stock.json'
                stock_payload = {
                    "success": True,
                    "updated_at": time.strftime('%Y-%m-%d %H:%M:%S'),
                    "stock": {
                        "1L": qty_1l,
                        "5L": qty_5l,
                        "SAMPLE": qty_sample
                    }
                }
                with open(rustec_stock_file, 'w', encoding='utf-8') as sf:
                    json.dump(stock_payload, sf, indent=2, ensure_ascii=False)
            except Exception as e:
                print(f"[SYNC] Błąd zapisu stock.json: {e}")

            # 2. Aktualizacja wariacji w WooCommerce mieszalniaplock.pl (Produkt 2095)
            try:
                wcapi.put("products/2095/variations/2111", {"manage_stock": True, "stock_quantity": qty_1l})
                wcapi.put("products/2095/variations/2112", {"manage_stock": True, "stock_quantity": qty_5l})
                wcapi.put("products/2095/variations/2113", {"manage_stock": True, "stock_quantity": qty_sample})
            except Exception as e:
                print(f"[SYNC] Błąd aktualizacji wariacji WooCommerce: {e}")
                
            print(f"[SYNC] Zsynchronizowano stany z WMS: 1L={qty_1l}, 5L={qty_5l}, Sample={qty_sample}")
    except Exception as e:
        print(f"[SYNC] Błąd główny synchronizacji: {e}")

def background_sync_worker():
    import time, json
    from woocommerce import API
    time.sleep(3)
    
    while True:
        with app.app_context():
            try:
                ensure_dispatch_columns()
                sync_local_rustec_csv()
                wcapi = API(
                    url="https://mieszalniaplock.pl",
                    consumer_key="ck_e475b59c9a5c0ff4bb0209e93b1385cc04f25122",
                    consumer_secret="cs_95a9a4d3c909a505b4c9070b0bf0fbb2e3c737bf",
                    version="wc/v3", timeout=6
                )
                orders = wcapi.get("orders", params={"status": "processing"}).json()
                app.config['IS_ONLINE'] = True
                
                new_imported = 0
                if isinstance(orders, list):
                    for order in orders:
                        new_order = extract_woo_order_to_dispatch(order)
                        if new_order:
                            db.session.add(new_order)
                            db.session.commit()
                            try:
                                items_list = json.loads(new_order.items_json)
                                deduct_wms_stock_for_order(items_list, new_order.order_ref, source="mieszalniaplock.pl")
                                db.session.commit()
                            except Exception as e:
                                print(f"[WMS Worker] Błąd zdjęcia stanu: {e}")
                            new_imported += 1
                    db.session.commit()
                    
                # Pełna synchronizacja stanów magazynowych WMS <-> mieszalniaplock.pl <-> rustec.pl
                sync_woo_rustec_inventory()
                
                # Wyczyszczenie kolejki transakcji offline, skoro stany zostały zsynchronizowane
                try:
                    q_count = QueuedTransaction.query.count()
                    if q_count > 0:
                        QueuedTransaction.query.delete()
                        db.session.commit()
                        print(f"[WMS Sync Worker] Zsynchronizowano pomyślnie {q_count} oczekujących operacji z trybu offline!")
                except Exception:
                    pass
            except Exception as e:
                # Tryb offline: sieć niedostępna, brak blokowania WMS
                app.config['IS_ONLINE'] = False
                # Zawsze uaktualnij plik lokalny rustec.pl
                try:
                    stock = get_rustec_stock_dict()
                    with open(r'D:\Sklep internettowy strona\stock.json', 'w', encoding='utf-8') as sf:
                        json.dump({"success": True, "updated_at": time.strftime('%Y-%m-%d %H:%M:%S'), "stock": stock, "mode": "offline"}, sf, indent=2)
                except Exception:
                    pass
        time.sleep(20)

@app.route('/api/webhook/woocommerce', methods=['POST', 'OPTIONS'])
def api_webhook_woocommerce():
    """Webhook z WooCommerce (mieszalniaplock.pl) dla natychmiastowego poboru zamówień (0s opóźnienia)."""
    if request.method == 'OPTIONS':
        resp = jsonify({'status': 'ok'})
        resp.headers['Access-Control-Allow-Origin'] = '*'
        resp.headers['Access-Control-Allow-Methods'] = 'POST, OPTIONS'
        resp.headers['Access-Control-Allow-Headers'] = 'Content-Type, X-WC-Webhook-Signature'
        return resp, 200

    woo_secret = os.environ.get('WOO_WEBHOOK_SECRET')
    if woo_secret:
        sig = request.headers.get('X-WC-Webhook-Signature', '')
        computed = base64.b64encode(
            hmac.new(woo_secret.encode('utf-8'), request.get_data(), hashlib.sha256).digest()
        ).decode('utf-8')
        if not hmac.compare_digest(sig, computed):
            return jsonify({'success': False, 'error': 'Invalid signature'}), 401

    try:
        data = request.get_json(silent=True) or {}
        if not data or 'id' not in data:
            return jsonify({'status': 'ignored', 'reason': 'brak danych'}), 200

        ensure_dispatch_columns()
        new_order = extract_woo_order_to_dispatch(data)
        if new_order:
            db.session.add(new_order)
            db.session.commit()
            try:
                import json
                items_list = json.loads(new_order.items_json)
                deduct_wms_stock_for_order(items_list, new_order.order_ref, source="mieszalniaplock.pl")
                db.session.commit()
            except Exception as e:
                print(f"[WMS Webhook] Błąd zdjęcia stanu: {e}")
            trigger_async_inventory_sync()
            return jsonify({'success': True, 'order_ref': new_order.order_ref}), 200
        else:
            return jsonify({'success': True, 'status': 'already_exists'}), 200
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/stock_rustec', methods=['GET', 'OPTIONS'])
def api_stock_rustec():
    """Endpoint API zwracający stany magazynowe produktów RUSTEC dla sklepu rustec.pl."""
    if request.method == 'OPTIONS':
        resp = jsonify({'status': 'ok'})
        resp.headers['Access-Control-Allow-Origin'] = '*'
        resp.headers['Access-Control-Allow-Methods'] = 'GET, OPTIONS'
        resp.headers['Access-Control-Allow-Headers'] = 'Content-Type'
        return resp, 200

    try:
        stock = get_rustec_stock_dict()
        resp = jsonify({
            'success': True,
            'updated_at': time.strftime('%Y-%m-%d %H:%M:%S'),
            'stock': stock
        })
    except Exception as e:
        resp = jsonify({'success': False, 'error': str(e)})

    resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp

@app.route('/api/woo_stock')
def api_woo_stock():
    try:
        from flask import jsonify
        stock = get_rustec_stock_dict()
        qty_1l = stock.get('1L', 0)
        qty_5l = stock.get('5L', 0)
        qty_sample = stock.get('SAMPLE', 0)

        resp = jsonify({
            'success': True,
            'RUSTEC 50ML': qty_sample,
            'RUSTEC 1L': qty_1l,
            'RUSTEC 5L': qty_5l,
            'RUSTEC 20L': 0,
            'stock': {
                '1L': qty_1l,
                '5L': qty_5l,
                'SAMPLE': qty_sample,
                '20L': 0
            }
        })
        resp.headers['Access-Control-Allow-Origin'] = '*'
        return resp
    except Exception as e:
        from flask import jsonify
        return jsonify({'error': str(e)}), 500

@app.route('/api/dosing/status', methods=['GET'])
def api_dosing_status():
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    now = time.time()
    DOSING_STATE["connected"] = (now - DOSING_STATE.get("last_seen", 0)) < 10.0
    return jsonify(DOSING_STATE)

@app.route('/api/dosing/command', methods=['POST'])
def api_dosing_command():
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    data = request.get_json(silent=True) or {}
    cmd = data.get("cmd", "")
    pkg_map_ml = {"400ml": 400.0, "1L": 1000.0, "5L": 5000.0, "20L": 20000.0}

    if cmd == "SET_DENSITY":
        d = float(data.get("density", 1.10))
        if 0.9 <= d <= 1.5:
            DOSING_STATE["density_g_cm3"] = round(d, 3)
            DOSING_STATE["target_g"] = round(DOSING_STATE["target_ml"] * DOSING_STATE["density_g_cm3"], 1)
            forward_to_esp32("/api/settings", {"density": DOSING_STATE["density_g_cm3"]})

    elif cmd == "START_SERIES":
        pkg = data.get("pkg", "1L")
        count = max(1, int(data.get("count", 1)))
        ml = pkg_map_ml.get(pkg, 1000.0)
        DOSING_STATE["active_pkg"] = pkg
        DOSING_STATE["target_ml"] = ml
        DOSING_STATE["target_g"] = round(ml * DOSING_STATE["density_g_cm3"], 1)
        DOSING_STATE["target_count"] = count
        DOSING_STATE["completed_count"] = 0
        DOSING_STATE["require_panel_confirm"] = pkg in ["5L", "20L"]
        DOSING_STATE["panel_confirmed"] = False
        DOSING_STATE["valve_pct"] = 0
        DOSING_STATE["weight_g"] = 0.0
        DOSING_STATE["current_weight_g"] = 0.0
        DOSING_STATE["current_volume_ml"] = 0.0
        DOSING_STATE["state"] = "WAIT_BOTTLE"
        forward_to_esp32("/api/select_pkg", {"pkg": pkg, "count": count})

    elif cmd == "CONFIRM_CONTAINER":
        DOSING_STATE["panel_confirmed"] = True
        if DOSING_STATE["bottle_present"] and DOSING_STATE["state"] in ["WAIT_CONFIRM", "WAIT_BOTTLE"]:
            DOSING_STATE["state"] = "FILLING_FINE" if DOSING_STATE["active_pkg"] == "400ml" else "FILLING_COARSE"
            DOSING_STATE["valve_pct"] = 35 if DOSING_STATE["active_pkg"] == "400ml" else 100
        forward_to_esp32("/api/confirm", {})

    elif cmd == "EMERGENCY_STOP":
        DOSING_STATE["valve_pct"] = 0
        DOSING_STATE["state"] = "ESTOP"
        DOSING_STATE["panel_confirmed"] = False
        forward_to_esp32("/api/estop", {})

    elif cmd in ["tare", "TARE"]:
        DOSING_STATE["weight_g"] = 0.0
        DOSING_STATE["current_weight_g"] = 0.0
        DOSING_STATE["current_volume_ml"] = 0.0
        forward_to_esp32("/api/tare", {})

    elif cmd == "RESET_TOTALS":
        DOSING_STATE["totals_bottled"] = {"400ml": 0, "1L": 0, "5L": 0, "20L": 0}

    elif cmd == "RECORD_BOTTLE_DONE":
        pkg = data.get("pkg", DOSING_STATE["active_pkg"])
        if pkg in DOSING_STATE["totals_bottled"]:
            DOSING_STATE["totals_bottled"][pkg] += 1

    return jsonify({"ok": True, "state": DOSING_STATE})

@app.route('/api/dosing/telemetry', methods=['POST'])
def api_dosing_telemetry():
    """Endpoint wywoływany przez fizyczny mikrokontroler ESP32 zaworu i wagi."""
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    data = request.get_json(silent=True) or {}
    DOSING_STATE["last_seen"] = time.time()
    DOSING_STATE["connected"] = True
    if "weight_g" in data:
        w = max(0.0, float(data["weight_g"]))
        DOSING_STATE["weight_g"] = round(w, 1)
        DOSING_STATE["current_weight_g"] = round(w, 1)
        DOSING_STATE["current_volume_ml"] = round(w / max(0.1, DOSING_STATE["density_g_cm3"]), 1)
    if "valve_pct" in data:
        DOSING_STATE["valve_pct"] = int(data["valve_pct"])
    if "bottle_present" in data:
        DOSING_STATE["bottle_present"] = bool(data["bottle_present"])
    if "state" in data:
        DOSING_STATE["state"] = str(data["state"])
    if "completed_count" in data:
        DOSING_STATE["completed_count"] = int(data["completed_count"])
    if data.get("bottle_just_finished"):
        pkg = DOSING_STATE["active_pkg"]
        if pkg in DOSING_STATE["totals_bottled"]:
            DOSING_STATE["totals_bottled"][pkg] += 1
    return jsonify({
        "ok": True,
        "active_pkg": DOSING_STATE["active_pkg"],
        "target_g": DOSING_STATE["target_g"],
        "target_ml": DOSING_STATE["target_ml"],
        "density_g_cm3": DOSING_STATE["density_g_cm3"],
        "target_count": DOSING_STATE["target_count"],
        "require_panel_confirm": DOSING_STATE["require_panel_confirm"],
        "panel_confirmed": DOSING_STATE["panel_confirmed"],
        "cmd_state": DOSING_STATE["state"]
    })


@app.route('/szybka_produkcja_rustec', methods=['GET', 'POST'])
@app.route('/terminal', methods=['GET', 'POST'])
@login_required
def szybka_produkcja_rustec():
    if current_user.role == 'magazyn':
        flash('Brak uprawnień. Magazyn nie może realizować produkcji.', 'danger')
        return redirect(url_for('dashboard'))
        
    order_id = request.values.get('order_id', '')
    if not order_id:
        active_b = PendingOrder.query.filter(PendingOrder.status.in_(['W trakcie', 'Oczekujące'])).first()
        if active_b:
            order_id = str(active_b.id)
            target_qty_liters = float(active_b.target_qty or 105.0)
        else:
            target_qty_liters = 105.0
    else:
        try:
            target_qty_liters = float(request.values.get('target_qty', 105.0))
        except (ValueError, TypeError):
            target_qty_liters = 105.0
    
    # Przy otwarciu ekranu terminala NIE blokujemy przedwcześnie szarży jako 'W trakcie',
    # dopóki operator fizycznie nie potwierdzi kroku lub timera w api_production_batch_progress.
    batch = None
    if order_id:
        ensure_pending_order_columns()
        try:
            batch = PendingOrder.query.get(int(order_id))
            if batch:
                if not batch.current_step:
                    batch.current_step = 'KROK 1: Woda demineralizowana'
                db.session.commit()
        except Exception:
            pass
            
    # Zaktualizuj stan telemetryczny
    current_status = batch.status if batch else 'W trakcie'
    DOSING_STATE["active_batch"] = {
        "id": int(order_id) if order_id and str(order_id).isdigit() else 0,
        "product_name": 'RUSTEC - Odrdzewiacz (Preparat Gotowy)',
        "target_qty": target_qty_liters,
        "status": current_status,
        "stage": 1,
        "current_step_idx": 0,
        "current_step_name": batch.current_step if (batch and batch.current_step) else 'KROK 1: Woda demineralizowana (250 RPM)',
        "started_at": (batch.started_at if batch and batch.started_at else time.strftime('%Y-%m-%d %H:%M')),
        "operator": current_user.username
    }
    
    total_mass_kg = target_qty_liters * 1.10
    raw_materials = [
        'Woda demineralizowana', 'Rozcieńczalnik Rustec', 'Kwas taninowy (Tannic Acid)',
        'Barwnik / Wskaźnik optyczny UV', 'Środek zwilżający (surfaktant)',
        'Krzemionka matująca (np. OK 412)', 'Płynny Polimer', 'Dispelair'
    ]
    raw_qty_ratios = [0.584, 0.025, 0.040, 0.001, 0.003, 0.005, 0.340, 0.002]
    raw_instructions = [
        "KROK 1: Wlać do czystego reaktora jako pierwszą bazę cieczową. Uruchomić mieszadło na 250 RPM.",
        "KROK 2: Wlać Rozcieńczalnik Rustec powolnym strumieniem jako promotor penetracji kapilarnej, mieszać 5 min.",
        "KROK 3: Wsypywać powoli przy obrotach 250 RPM do pełnego rozpuszczenia (brak grudek).",
        "KROK 4: Wsypać/wlać znacznik fluorescencji UV Fluor-Lock™, mieszać 5 min.",
        "KROK 5: Dodać surfaktant do układu, mieszać 3 min do niskiego napięcia powierzchniowego.",
        "KROK 6: Wsypywać ostrożnie, unikać pylenia (maska P2). Mieszać 10 min do rozbicia aglomeratów.",
        "KROK 7: ⚠️ ZWOLNIĆ OBROTY NA MINIMUM (100-150 RPM)! Wlewać Płynny Polimer wolno po ściance! Duże ścinanie zetnie polimer!",
        "KROK 8: Dodać Dispelair na sam koniec, mieszać delikatnie 10 min na min. obrotach. Nie napowietrzać cieczy!"
    ]
    raw_timers_min = [5, 5, 15, 5, 3, 10, 15, 10]
    raw_rpm = ["250 RPM", "250 RPM", "250 RPM", "250 RPM", "200 RPM", "180 RPM", "⚠️ 100-150 RPM (MIN!)", "100 RPM"]
    
    used_materials = []
    for i in range(len(raw_materials)):
        mat_kg = total_mass_kg * raw_qty_ratios[i]
        total_mat_qty_grams = int(mat_kg * 1000)
        kg_part = total_mat_qty_grams // 1000
        g_part = total_mat_qty_grams % 1000
        display_qty = f"{kg_part}kg {g_part}g" if kg_part > 0 and g_part > 0 else (f"{kg_part}kg" if kg_part > 0 else f"{g_part}g")
        used_materials.append({
            'index': i,
            'name': raw_materials[i], 
            'qty': display_qty, 
            'inst': raw_instructions[i],
            'grams_needed': total_mat_qty_grams,
            'timer_min': raw_timers_min[i],
            'rpm': raw_rpm[i]
        })
        
    exec_state = '{}'
    if order_id:
        try:
            b_obj = PendingOrder.query.get(int(order_id))
            if b_obj and hasattr(b_obj, 'execution_state') and b_obj.execution_state:
                exec_state = b_obj.execution_state
        except Exception:
            pass
    return render_template('terminal.html', target_qty=target_qty_liters, order_id=order_id, materials=used_materials, execution_state=exec_state)

@app.route('/zapisz_terminal', methods=['POST'])
@login_required
def zapisz_terminal():
    if current_user.role == 'magazyn':
        return redirect(url_for('dashboard'))
        
    target_qty_liters = float(request.form.get('target_qty', 1))
    order_id = request.form.get('order_id', '')
    
    if order_id:
        ensure_pending_order_columns()
        try:
            pending = PendingOrder.query.get(int(order_id))
            if pending:
                pending.status = 'Zrealizowane'
                pending.finished_at = time.strftime('%Y-%m-%d %H:%M')
                pending.current_step = 'Zakończona i rozlana'
                pending.progress_pct = 100
        except Exception:
            pass
            
    # Reset aktywnej szarży w telemetrii
    DOSING_STATE["active_batch"] = {
        "id": 0, "product_name": "", "target_qty": 0.0,
        "status": "IDLE", "stage": 1, "current_step_idx": 0,
        "current_step_name": "Reaktor czysty i wolny",
        "started_at": "", "operator": ""
    }
            
    total_mass_kg = target_qty_liters * 1.10
    product_name = 'RUSTEC - Odrdzewiacz (Preparat Gotowy)'
    
    raw_materials = [
        'Woda demineralizowana', 'Rozcieńczalnik Rustec', 'Kwas taninowy (Tannic Acid)',
        'Barwnik / Wskaźnik optyczny UV', 'Środek zwilżający (surfaktant)',
        'Krzemionka matująca (np. OK 412)', 'Płynny Polimer', 'Dispelair'
    ]
    raw_qty_ratios = [0.584, 0.025, 0.040, 0.001, 0.003, 0.005, 0.340, 0.002]
    
    import uuid, time
    transaction_batch_id = str(uuid.uuid4())[:8]
    
    for i in range(len(raw_materials)):
        mat_name = raw_materials[i]
        mat_kg = total_mass_kg * raw_qty_ratios[i]
        total_mat_qty_grams = int(mat_kg * 1000)
        
        actual_g_str = request.form.get(f'actual_g_{i}')
        if actual_g_str:
            try:
                total_mat_qty_grams = int(float(str(actual_g_str).strip()))
            except (ValueError, TypeError):
                pass
            
        if total_mat_qty_grams > 0:
            q_tx = QueuedTransaction(
                uuid=f"ZLEC-{transaction_batch_id}-WYD-{i}", user_id=current_user.server_id,
                item_name=mat_name, type='wydanie',
                warehouse='Magazyn Główny', quantity=total_mat_qty_grams,
                timestamp_local=time.strftime('%Y-%m-%d %H:%M')
            )
            db.session.add(q_tx)
            
            loc_item = LocalItem.query.filter_by(name=mat_name, warehouse='Magazyn Główny').first()
            if not loc_item:
                loc_item = LocalItem(name=mat_name, warehouse='Magazyn Główny', quantity=0.0, unit='kg')
                db.session.add(loc_item)
            deduct_qty = (total_mat_qty_grams / 1000.0) if getattr(loc_item, 'unit', 'kg') == 'kg' else total_mat_qty_grams
            loc_item.quantity -= round(deduct_qty, 3)
            
            db.session.add(LocalHistory(
                uuid=q_tx.uuid, timestamp=q_tx.timestamp_local,
                username=current_user.username, role=current_user.role,
                type='wydanie', item_name=mat_name, warehouse='Magazyn Główny', quantity=total_mat_qty_grams
            ))

    # --- AUTO-SYNC DO STREAMSOFT EWA (RW SUROWCÓW SZARŻY) ---
    rw_batch_res = {}
    try:
        from ewa_service import auto_create_rw_for_batch
        raw_dict_for_ewa = {}
        for i in range(len(raw_materials)):
            mat_name = raw_materials[i]
            mat_kg = total_mass_kg * raw_qty_ratios[i]
            actual_g_str = request.form.get(f'actual_g_{i}')
            if actual_g_str:
                try:
                    mat_kg = float(str(actual_g_str).strip()) / 1000.0
                except (ValueError, TypeError):
                    pass
            if mat_kg > 0:
                raw_dict_for_ewa[mat_name] = mat_kg
        rw_batch_res = auto_create_rw_for_batch(raw_dict_for_ewa, operator=current_user.username)
        if rw_batch_res.get('success'):
            print(f"[EWA AUTO-SYNC] Szarża #{order_id}: Wystawiono {rw_batch_res.get('cnr')} dla surowców.")
    except Exception as ewa_err:
        print(f"[EWA AUTO-SYNC ERROR] {ewa_err}")

    # Pobierz zadeklarowane ilości rozlanych opakowań (50ml, 400ml, 1L, 5L, 20L)
    bottled_specs = [
        ('bottled_50ml',  0.05, '50ml'),
        ('bottled_400ml', 0.40, '400ml'),
        ('bottled_1l',    1.00, '1L'),
        ('bottled_5l',    5.00, '5L'),
        ('bottled_20l',  20.00, '20L'),
    ]
    total_bottled_liters = 0.0
    cleaned_containers = {}

    for field_name, vol_l, short_tag in bottled_specs:
        qty_bottled = int(request.form.get(field_name, 0) or 0)
        if qty_bottled > 0:
            cleaned_containers[short_tag] = qty_bottled
            total_bottled_liters += round(qty_bottled * vol_l, 3)

    total_bottled_liters = round(total_bottled_liters, 2)
    transfer_id = None
    transfer_summary = ''
    pw_cnr = None
    rw_pkg_cnr = None
    rw_batch_cnr = rw_batch_res.get('cnr') if rw_batch_res.get('success') else None

    # Jeśli rozlano jakikolwiek płyn, natychmiast przyjmij wyroby na stan handlowy Magazynu Głównego,
    # zdejmij puste butelki/kanistry, nakrętki 38mm i naklejki, oraz automatycznie wyślij PW i RW do Streamsoft Ewa!
    if total_bottled_liters > 0:
        ensure_production_transfer_table()
        now_ts = time.strftime('%Y-%m-%d %H:%M')
        b_name = f"Szarża #{order_id} ({target_qty_liters}L)" if order_id else f"Szarża ({target_qty_liters}L)"
        new_transfer = ProductionTransfer(
            batch_id=int(order_id) if order_id and str(order_id).isdigit() else None,
            batch_name=b_name,
            operator=current_user.username,
            created_at=now_ts,
            accepted_by=current_user.username,
            accepted_at=now_ts,
            total_liters=total_bottled_liters,
            items_json=json.dumps(cleaned_containers),
            status='Przyjęte na stan',
            notes=f"Automatyczne przyjęcie na stan i wysyłka do Ewa po szarży ({target_qty_liters}L)."
        )
        db.session.add(new_transfer)
        db.session.flush()
        transfer_id = new_transfer.id
        transfer_summary = new_transfer.summary_text

        packaging_map = {
            '1L':    (['BUTELKA 1L KAS  CZARNA', 'Opakowanie puste - Butelka 1L', 'Opakowanie puste - Butelka 1L HDPE'], 'BUTELKA 1L KAS  CZARNA', 'szt'),
            '5L':    (['KANISTER 5L N   CZARNY', 'Opakowanie puste - Kanister 5L', 'Kanister 5L HDPE UN'], 'KANISTER 5L N   CZARNY', 'szt'),
            '20L':   (['Opakowanie puste - Kanister 20L', 'Kanister 20L'], 'Opakowanie puste - Kanister 20L', 'szt'),
            '400ml': (['Opakowanie puste - Zbiorniczek 400ml'], 'Opakowanie puste - Zbiorniczek 400ml', 'szt'),
            '50ml':  (['Opakowanie puste - Buteleczka 50ml'], 'Opakowanie puste - Buteleczka 50ml', 'szt'),
        }
        finished_map = {
            '1L':    (['Rustec polimerowy konwerter rdzy 1litr', 'RUSTEC - Butelka 1L', 'RUSTEC 1L'], 'RUSTEC - Butelka 1L', 'szt'),
            '5L':    (['Rustec polimerowy konwerter rdzy 5L', 'RUSTEC - Kanister 5L', 'RUSTEC 5L'], 'RUSTEC - Kanister 5L', 'szt'),
            '20L':   (['RUSTEC - Kanister 20L', 'Rustec 20L'], 'RUSTEC - Kanister 20L', 'szt'),
            '400ml': (['RUSTEC - Zbiorniczek 400ml'], 'RUSTEC - Zbiorniczek 400ml', 'szt'),
            '50ml':  (['RUSTEC - Próbka 50ml'], 'RUSTEC - Próbka 50ml', 'szt'),
        }

        tx_batch_id = str(uuid.uuid4())[:8]
        for size, qty in cleaned_containers.items():
            if qty <= 0:
                continue

            # 1. Zdejmij puste opakowanie z Magazynu Głównego
            cands, def_name, unit = packaging_map.get(size, ([f"Opakowanie puste - {size}"], f"Opakowanie puste - {size}", 'szt'))
            empty_item = find_or_create_local_item(cands, def_name, warehouse='Magazyn Główny', default_unit=unit)
            empty_item.quantity -= qty
            db.session.add(LocalHistory(
                uuid=f"ACC-{tx_batch_id}-EMP-{size}", timestamp=now_ts,
                username=current_user.username, role=current_user.role,
                type='wydanie', item_name=empty_item.name, warehouse='Magazyn Główny', quantity=qty
            ))
            db.session.add(QueuedTransaction(
                uuid=f"ACC-{tx_batch_id}-EMP-{size}", user_id=current_user.server_id,
                item_name=empty_item.name, type='wydanie',
                warehouse='Magazyn Główny', quantity=qty, timestamp_local=now_ts
            ))

            # 2. Dodaj wyrób gotowy na Magazyn Główny
            f_cands, f_def_name, unit = finished_map.get(size, ([f"RUSTEC - {size}"], f"RUSTEC - {size}", 'szt'))
            fin_item = find_or_create_local_item(f_cands, f_def_name, warehouse='Magazyn Główny', default_unit=unit)
            fin_item.quantity += qty
            db.session.add(LocalHistory(
                uuid=f"ACC-{tx_batch_id}-PROD-{size}", timestamp=now_ts,
                username=current_user.username, role=current_user.role,
                type='produkcja', item_name=fin_item.name, warehouse='Magazyn Główny', quantity=qty
            ))
            db.session.add(QueuedTransaction(
                uuid=f"ACC-{tx_batch_id}-PROD-{size}", user_id=current_user.server_id,
                item_name=fin_item.name, type='przyjecie',
                warehouse='Magazyn Główny', quantity=qty, timestamp_local=now_ts
            ))

        # 3. Zdejmij nakrętki 38mm (dla kanistrów 5L oraz butelek 1L)
        caps_needed = int(cleaned_containers.get('1L', 0) or 0) + int(cleaned_containers.get('5L', 0) or 0)
        if caps_needed > 0:
            cap_item = find_or_create_local_item(['NAKRĘTKA 38 CZERWONA', 'Korek z plombą 1L'], 'NAKRĘTKA 38 CZERWONA', warehouse='Magazyn Główny', default_unit='szt')
            cap_item.quantity -= caps_needed
            db.session.add(LocalHistory(
                uuid=f"ACC-{tx_batch_id}-CAPS", timestamp=now_ts,
                username=current_user.username, role=current_user.role,
                type='wydanie', item_name=cap_item.name, warehouse='Magazyn Główny', quantity=caps_needed
            ))
            db.session.add(QueuedTransaction(
                uuid=f"ACC-{tx_batch_id}-CAPS", user_id=current_user.server_id,
                item_name=cap_item.name, type='wydanie',
                warehouse='Magazyn Główny', quantity=caps_needed, timestamp_local=now_ts
            ))

        # 4. Zdejmij naklejki / etykiety
        labels_needed = caps_needed
        if labels_needed > 0:
            label_item = find_or_create_local_item(['Naklejki Rustec', 'Etykieta Rustec'], 'Naklejki Rustec', warehouse='Magazyn Główny', default_unit='szt')
            label_item.quantity -= labels_needed
            db.session.add(LocalHistory(
                uuid=f"ACC-{tx_batch_id}-LAB", timestamp=now_ts,
                username=current_user.username, role=current_user.role,
                type='wydanie', item_name=label_item.name, warehouse='Magazyn Główny', quantity=labels_needed
            ))
            db.session.add(QueuedTransaction(
                uuid=f"ACC-{tx_batch_id}-LAB", user_id=current_user.server_id,
                item_name=label_item.name, type='wydanie',
                warehouse='Magazyn Główny', quantity=labels_needed, timestamp_local=now_ts
            ))

        # 5. AUTO-SYNC DO STREAMSOFT EWA (PW WYROBÓW + RW OPAKOWAŃ)
        try:
            from ewa_service import auto_create_pw_for_bottling, auto_create_rw_for_packaging
            pw_res = auto_create_pw_for_bottling(cleaned_containers, operator=current_user.username)
            rw_res = auto_create_rw_for_packaging(cleaned_containers, operator=current_user.username)
            if pw_res.get('success'):
                pw_cnr = pw_res.get('cnr')
            if rw_res.get('success'):
                rw_pkg_cnr = rw_res.get('cnr')
            new_transfer.notes = f"Auto-zaksięgowano w Ewa: PW ({pw_cnr or 'ok'}), RW opakowań ({rw_pkg_cnr or 'ok'})"
            print(f"[EWA AUTO-SYNC] Szarża #{order_id} rozlew: Wystawiono PW {pw_cnr} i RW {rw_pkg_cnr}")
        except Exception as ewa_err:
            print(f"[EWA AUTO-SYNC ERROR] {ewa_err}")

    # Pozostały nierozlany płyn luzem wędruje do bufora produkcji
    remaining_bulk_liters = max(0.0, round(target_qty_liters - total_bottled_liters, 2))
    if remaining_bulk_liters > 0:
        bulk_item = LocalItem.query.filter_by(name=product_name, warehouse='Produkcja - Bufor').first()
        if not bulk_item:
            bulk_item = LocalItem(name=product_name, warehouse='Produkcja - Bufor', quantity=0, unit='l')
            db.session.add(bulk_item)
        bulk_item.quantity = round(bulk_item.quantity + remaining_bulk_liters, 2)
        
        q_tx_prod = QueuedTransaction(
            uuid=f"ZLEC-{transaction_batch_id}-PRZ", user_id=current_user.server_id,
            item_name=product_name, type='przyjecie',
            warehouse='Produkcja - Bufor', quantity=int(remaining_bulk_liters),
            timestamp_local=time.strftime('%Y-%m-%d %H:%M')
        )
        db.session.add(q_tx_prod)
        db.session.add(LocalHistory(
            uuid=q_tx_prod.uuid, timestamp=q_tx_prod.timestamp_local,
            username=current_user.username, role=current_user.role,
            type='przyjecie', item_name=product_name, warehouse='Produkcja - Bufor', quantity=int(remaining_bulk_liters)
        ))

    if order_id:
        try:
            pending = PendingOrder.query.get(int(order_id))
            if pending:
                pending.status = 'Zrealizowane'
                pending.finished_at = time.strftime('%Y-%m-%d %H:%M')
                pending.current_step = 'Zakończona i przekazana do magazynu'
                pending.progress_pct = 100
                if transfer_id:
                    note_add = f"\n[{time.strftime('%H:%M')}] Zgłoszono rozlew: {transfer_summary} ({total_bottled_liters:.1f}L) do akceptacji magazynu (Przekazanie #{transfer_id}). Bufor: {remaining_bulk_liters}L."
                    pending.notes = (pending.notes or '') + note_add
        except Exception as e:
            print(f"Błąd aktualizacji zlecenia #{order_id}: {e}")

    db.session.commit()
    trigger_async_inventory_sync()

    sync_details = []
    if pw_cnr: sync_details.append(f"PW wyrobów {pw_cnr}")
    if rw_batch_cnr: sync_details.append(f"RW surowców {rw_batch_cnr}")
    if rw_pkg_cnr: sync_details.append(f"RW opakowań {rw_pkg_cnr}")
    sync_msg = f" Wystawiono w Ewa: {', '.join(sync_details)}." if sync_details else " Zsynchronizowano ze Streamsoft Ewa."

    if transfer_id:
        flash(f"✅ Zakończono szarżę ({target_qty_liters}L) i rozlew ({transfer_summary})! Towar przyjęto na stan handlowy, zużyto surowce, butelki i nakrętki.{sync_msg} Pozostały bufor: {remaining_bulk_liters}L.", 'success')
    else:
        flash(f"✅ Zakończono szarżę ({target_qty_liters}L)! Całość ({remaining_bulk_liters}L) zapisano na stan bufora produkcji.{sync_msg}", 'success')
    return redirect(url_for('dashboard'))


@app.route('/pos', methods=['GET'])
@login_required
def pos():
    if current_user.role not in ['wlasciciel', 'magazyn', 'sprzedaz']:
        flash('Brak uprawnień do modułu sprzedaży.', 'danger')
        return redirect(url_for('dashboard'))
        
    local_items = LocalItem.query.filter_by(warehouse='Magazyn Główny').all()
    
    DEFAULT_PRICES = {
        'RUSTEC - Próbka 50ml': 0.00,
        'RUSTEC - Butelka 1L': 169.00,
        'RUSTEC - Kanister 5L': 802.75,
        'RUSTEC - Kanister 20L': 2800.00
    }
    
    local_stocks = {}
    for item in local_items:
        p = item.price if (item.price is not None and item.price >= 0) else DEFAULT_PRICES.get(item.name, 0.0)
        local_stocks[item.name] = {
            'qty': int(item.quantity or 0),
            'price': float(p or 0.0),
            'unit': item.unit or 'szt'
        }
        
    for def_name, def_price in DEFAULT_PRICES.items():
        if def_name not in local_stocks:
            local_stocks[def_name] = {'qty': 0, 'price': def_price, 'unit': 'szt'}
            
    online_orders = DispatchOrder.query.filter(
        DispatchOrder.status.in_(['Do kompletacji', 'Przygotowane do wysyłki']),
        (DispatchOrder.client_name.like('e-Sklep %') | DispatchOrder.client_name.like('RUSTEC-%'))
    ).order_by(DispatchOrder.id.desc()).all()
    
    store_stock = get_rustec_stock_dict()
    local_stocks['RUSTEC - Butelka 1L'] = {'qty': store_stock.get('1L', 0), 'price': 169.00, 'unit': 'szt'}
    local_stocks['RUSTEC - Kanister 5L'] = {'qty': store_stock.get('5L', 0), 'price': 802.75, 'unit': 'szt'}
    local_stocks['RUSTEC - Próbka 50ml'] = {'qty': store_stock.get('SAMPLE', 0), 'price': 0.00, 'unit': 'szt'}
    local_stocks['RUSTEC - Kanister 20L'] = {'qty': 0, 'price': 2800.00, 'unit': 'szt'}
    
    return render_template('pos.html', local_stocks=local_stocks, online_orders=online_orders, store_stock=store_stock)

@app.route('/pos_zapisz', methods=['POST'])
@login_required
def pos_zapisz():
    if current_user.role not in ['wlasciciel', 'magazyn', 'sprzedaz']:
        return redirect(url_for('dashboard'))
        
    cart_data = request.form.get('cart_data')
    import json, uuid, time
    try:
        cart = json.loads(cart_data)
    except:
        flash('Błąd koszyka.', 'danger')
        return redirect(url_for('pos'))
        
    transaction_batch_id = str(uuid.uuid4())[:8]
    
    total_sum = 0.0
    saved_items = []
    
    for item_name, qty in cart.items():
        qty = int(qty)
        if qty <= 0: continue
        
        loc_item = LocalItem.query.filter_by(name=item_name, warehouse='Magazyn Główny').first()
        item_price = loc_item.price if loc_item and loc_item.price else 0.0
        line_total = item_price * qty
        total_sum += line_total
        
        import uuid as uuid_lib
        q_tx = QueuedTransaction(
            uuid=f"POS-{transaction_batch_id}-{str(uuid_lib.uuid4())[:6]}", user_id=current_user.server_id,
            item_name=item_name, type='wydanie',
            warehouse='Magazyn Główny', quantity=qty,
            timestamp_local=time.strftime('%Y-%m-%d %H:%M')
        )
        db.session.add(q_tx)
        
        if not loc_item:
            loc_item = LocalItem(name=item_name, warehouse='Magazyn Główny', quantity=0, price=item_price)
            db.session.add(loc_item)
        loc_item.quantity -= qty
        
        db.session.add(LocalHistory(
            uuid=q_tx.uuid, timestamp=q_tx.timestamp_local,
            username=current_user.username, role=current_user.role,
            type='wydanie', item_name=item_name, warehouse='Magazyn Główny', quantity=qty
        ))
        
        saved_items.append({'name': item_name, 'qty': qty, 'price': item_price, 'line_total': line_total})
        
    db.session.commit()
    trigger_async_inventory_sync()
    
    return render_template('pos_sukces.html', 
                           tx_id=transaction_batch_id, 
                           items=saved_items, 
                           total_sum=total_sum,
                           date=time.strftime('%Y-%m-%d %H:%M'))
                           
@app.route('/drukuj_paragon/<tx_id>', methods=['GET'])
@login_required
def drukuj_paragon(tx_id):
    history = LocalHistory.query.filter(LocalHistory.uuid.like(f"POS-{tx_id}-%")).all()
    return render_template('pos_wydruk.html', tx_id=tx_id, history=history, date=time.strftime('%Y-%m-%d %H:%M'))


@app.route('/anuluj_transakcje/<tx_id>', methods=['POST'])
@login_required
def anuluj_transakcje(tx_id):
    if current_user.role not in ['wlasciciel', 'magazyn', 'sprzedaz']:
        return redirect(url_for('dashboard'))
        
    # Find all queued transactions for this batch
    q_txs = QueuedTransaction.query.filter(QueuedTransaction.uuid.like(f"%{tx_id}%")).all()
    history_logs = LocalHistory.query.filter(LocalHistory.uuid.like(f"%{tx_id}%")).all()
    
    restored_items = []
    
    # Restore stock
    for q in q_txs:
        loc_item = LocalItem.query.filter_by(name=q.item_name, warehouse=q.warehouse).first()
        if loc_item:
            loc_item.quantity += q.quantity
            restored_items.append(f"{q.item_name} ({q.quantity} szt)")
        db.session.delete(q)
        
    # Remove from history
    for h in history_logs:
        db.session.delete(h)
        
    db.session.commit()
    trigger_async_inventory_sync()
    
    if restored_items:
        flash(f'Anulowano transakcję {tx_id}. Towary wróciły na stan: ' + ', '.join(restored_items), 'success')
    else:
        flash('Nie znaleziono transakcji do anulowania lub była już wysłana na serwer.', 'danger')
        
    return redirect(url_for('pos'))

@app.route('/zlecenie_produkcyjne')
@login_required
def zlecenie_produkcyjne():
    return render_template('zlecenie.html')

@app.route('/obsluga_skanera', methods=['POST'])
@login_required
def obsluga_skanera():
    barcode = request.form.get('barcode', '').strip()
    if barcode:
        if barcode.startswith('ZLEC-'):
            # It's an order
            flash(f'Zeskanowano zlecenie: {barcode}', 'info')
        else:
            # Assume it's a product, redirect to POS or korekta
            flash(f'Zeskanowano kod: {barcode}', 'info')
            if current_user.role == 'sprzedaz':
                return redirect(url_for('pos'))
    return redirect(url_for('dashboard'))

@app.route('/pos_realizuj_online/<int:order_id>', methods=['POST'])
@login_required
def pos_realizuj_online(order_id):
    if current_user.role not in ['wlasciciel', 'magazyn', 'sprzedaz']:
        return redirect(url_for('pos'))
        
    order = DispatchOrder.query.get(order_id)
    if order and order.status in ['Do kompletacji', 'Przygotowane do wysyłki']:
        import json, uuid, time
        items = json.loads(order.items_json)
        transaction_batch_id = str(uuid.uuid4())[:8]
        
        saved_items = []
        if not getattr(order, 'stock_deducted', False):
            deduct_wms_stock_for_order(items, order.order_ref or f"POSON-{order.id}", source=order.source or 'WMS', username=current_user.username)
            order.stock_deducted = True
            
        for item in items:
            saved_items.append({'name': item['name'], 'qty': item['qty']})
            
        # Zdejmij kartony wysyłkowe
        deduct_shipping_cartons(order, transaction_batch_id, current_user.username, current_user.role)
        
        # Automatyczne wystawienie dokumentu sprzedaży w Streamsoft Ewa
        try:
            from ewa_service import auto_create_sale_document
            auto_create_sale_document(order, operator=current_user.username)
        except Exception as e_pos_ewa:
            print(f"Błąd automatycznego wystawiania w Ewa (POS): {e_pos_ewa}")
            
        order.status = 'Wydane'
        db.session.commit()
        
        try:
            woo_id = order.client_name.split('#')[1].split(' ')[0]
            import threading
            def update_woo_status(oid):
                try:
                    from woocommerce import API
                    wcapi = API(
                        url="https://mieszalniaplock.pl",
                        consumer_key="ck_e475b59c9a5c0ff4bb0209e93b1385cc04f25122",
                        consumer_secret="cs_95a9a4d3c909a505b4c9070b0bf0fbb2e3c737bf",
                        version="wc/v3", timeout=10
                    )
                    wcapi.put(f"orders/{oid}", {"status": "completed"})
                except:
                    pass
            threading.Thread(target=update_woo_status, args=(woo_id,)).start()
        except:
            pass
            
        return render_template('pos_sukces.html', 
                               tx_id=transaction_batch_id, 
                               items=saved_items, 
                               date=time.strftime('%Y-%m-%d %H:%M'))
                               
    return redirect(url_for('pos'))


def sync_ewa_database():
    """Natywne pobieranie stanów magazynowych z bazy Paradox programu StreamSoft Ewa (pypxlib).
    Zoptymalizowane pod kątem jednoczesnego dostępu wielu wątków i braku blokad SQLite."""
    import os
    from pypxlib import Table
    
    ewa_base = r'C:\ProgramData\StreamSoft\Ewa\DANE\FIRMA'
    mat_path = os.path.join(ewa_base, 'MAT.DB')
    
    if not os.path.exists(mat_path):
        return 0, 0, 0
        
    year_dirs = [d for d in os.listdir(ewa_base) if d.isdigit() and os.path.isdir(os.path.join(ewa_base, d))]
    year_dir = sorted(year_dirs)[-1] if year_dirs else '2026'
    ndok_path = os.path.join(ewa_base, year_dir, 'NDOK.DB')
    pdok_path = os.path.join(ewa_base, year_dir, 'PDOK.DB')
    
    # Mapowanie nazw z programu Ewa na zunifikowane nazwy WMS Rustec
    EWA_NAME_MAP = {
        'Dispelair CF 820': 'Dispelair',
        'Permax# 805': 'Płynny Polimer',
        'Butylglikol': 'Rozcieńczalnik Rustec',
        'Woda Demineralizowana': 'Woda demineralizowana',
        'Kwas taninowy': 'Kwas taninowy (Tannic Acid)',
        'CAB-O-SIL M-5': 'Krzemionka matująca (np. OK 412)',
        'Rustec polimerowy konwerter rdzy 1litr': 'RUSTEC - Butelka 1L',
        'Rustec polimerowy konwerter rdzy 5L': 'RUSTEC - Kanister 5L'
    }

    # 1. NDOK (zamykanie uchwytów tabeli)
    with Table(ndok_path, encoding='cp852') as tbl_ndok:
        headers = {r['ID']: {'dir': r['DEF_KIERUNEK'], 'cancel': bool(r['Anulowany'])} for r in tbl_ndok}
    
    # 2. PDOK (oblicz stany = przyjęcia - wydania)
    with Table(pdok_path, encoding='cp852') as tbl_pdok:
        stock_by_idx = {}
        for r in tbl_pdok:
            h = headers.get(r['NAGL_ID'])
            if not h or h['cancel']:
                continue
            idx = r['MAT_IndexMat']
            if not idx:
                continue
            idx = str(idx).strip()
            qty = float(r['Ilosc'] or 0.0)
            if idx not in stock_by_idx:
                stock_by_idx[idx] = 0.0
            if h['dir'] == '+':
                stock_by_idx[idx] += qty
            elif h['dir'] == '-':
                stock_by_idx[idx] -= qty
            
    # 3. MAT.DB (Katalog towarów, jednostki, ceny)
    with Table(mat_path, encoding='cp852') as tbl_mat:
        items = []
        for r in tbl_mat:
            idx = r['IndexMat']
            if not idx:
                continue
            idx = str(idx).strip()
            name = (r['NazwaK'] or '').strip()
            if not name:
                continue
            name = EWA_NAME_MAP.get(name, name)
            jm = (r['JM'] or 'szt').strip()
            price = float(r['CENAB1'] or 0.0)
            stock = stock_by_idx.get(idx, 0.0)
            items.append((idx, name, jm, price, stock))
        
    updated_count = 0
    inserted_count = 0
    
    with app.app_context():
        try:
            ensure_pending_order_columns()
            # Pobierz wszystkie istniejące towary jednym zapytaniem do pamięci RAM
            all_existing = LocalItem.query.all()
            existing_by_idx = {i.item_index: i for i in all_existing if i.item_index}
            existing_by_name = {i.name: i for i in all_existing if i.name}
            
            has_changes = False
            EXCLUDED_EWA_INDICES = set()
            EXCLUDED_FROM_EWA_STOCK = {
                'RUSTEC - Próbka 50ml',
                'RUSTEC - Kanister 20L',
                'RUSTEC - Zbiorniczek 400ml'
            }

            for idx, name, jm, price, stock in items:
                if idx in EXCLUDED_EWA_INDICES or name in EXCLUDED_FROM_EWA_STOCK:
                    # Wyroby gotowe RUSTEC zarządzane są wyłącznie w WMS (produkcja/sprzedaż live)
                    continue

                item = existing_by_idx.get(idx) or existing_by_name.get(name)
                if item and (item.name in EXCLUDED_FROM_EWA_STOCK or item.item_index in EXCLUDED_EWA_INDICES):
                    continue
                if item:
                    # Sprawdź czy cokolwiek się zmieniło
                    if item.quantity != stock or item.price != price or item.unit != jm or item.item_index != idx:
                        item.item_index = idx
                        item.name = name
                        item.quantity = stock
                        item.price = price
                        item.unit = jm
                        updated_count += 1
                        has_changes = True
                else:
                    new_item = LocalItem(
                        item_index=idx,
                        name=name,
                        warehouse='Magazyn Główny',
                        quantity=stock,
                        price=price,
                        unit=jm
                    )
                    db.session.add(new_item)
                    inserted_count += 1
                    has_changes = True
                    
            if has_changes:
                db.session.commit()
                trigger_async_inventory_sync()
            else:
                db.session.rollback()
        except Exception as e:
            db.session.rollback()
            raise e
        
    return updated_count, inserted_count, len(items)

def ewa_sync_worker():
    """Wątek działający w tle co 60s pobierający stany surowców, opakowań i kartonów z bazy Ewy."""
    import time
    while True:
        try:
            sync_ewa_database()
        except Exception as e:
            print("Blad w ewa_sync_worker:", e)
        time.sleep(60)


@app.route('/sync_ewa', methods=['POST'])
@login_required
def sync_ewa():
    try:
        updated, inserted, total = sync_ewa_database()
        flash(f"Pomyślnie zsynchronizowano z bazą programu Ewa! Zaktualizowano stany {updated} pozycji, dodano {inserted} nowych (łącznie {total} kartotek).", 'success')
    except Exception as e:
        flash(f"Błąd synchronizacji z bazą Ewa: {e}", 'danger')
    return redirect(request.referrer or url_for('dashboard'))




@app.route('/uruchom_auto_pw')
@login_required
def uruchom_auto_pw():
    if current_user.role not in ['wlasciciel', 'magazyn', 'produkcja']:
        flash('Brak uprawnień.', 'danger')
        return redirect(url_for('dashboard'))
    try:
        from ewa_service import get_ewa_stock_summary, auto_create_pw_for_bottling, auto_create_rw_for_packaging
        ewa_stock = get_ewa_stock_summary()
        
        # Stany WMS
        wms_1l_item = LocalItem.query.filter_by(warehouse='Magazyn Główny', item_index='0203').first() or LocalItem.query.filter_by(warehouse='Magazyn Główny', name='RUSTEC - Butelka 1L').first()
        wms_5l_item = LocalItem.query.filter_by(warehouse='Magazyn Główny', item_index='0216').first() or LocalItem.query.filter_by(warehouse='Magazyn Główny', name='RUSTEC - Kanister 5L').first()
        
        wms_1l = int(wms_1l_item.quantity if wms_1l_item else 0)
        wms_5l = int(wms_5l_item.quantity if wms_5l_item else 0)
        
        ewa_1l = int(ewa_stock.get('0203', 0))
        ewa_5l = int(ewa_stock.get('0216', 0))
        
        diff_1l = max(0, wms_1l - ewa_1l)
        diff_5l = max(0, wms_5l - ewa_5l)
        
        if diff_1l == 0 and diff_5l == 0:
            flash(f'✅ Stany w programie Ewa są w 100% zgodne z WMS! (1L: {wms_1l} szt., 5L: {wms_5l} szt.). Dokumenty PW i RW są w pełni zsynchronizowane.', 'info')
        else:
            diff_dict = {}
            if diff_1l > 0: diff_dict['1L'] = diff_1l
            if diff_5l > 0: diff_dict['5L'] = diff_5l
            
            pw_res = auto_create_pw_for_bottling(diff_dict, operator=current_user.username)
            rw_res = auto_create_rw_for_packaging(diff_dict, operator=current_user.username)
            
            if pw_res.get('success'):
                flash(f"🚀 Pomyślnie wyrównano stany w Ewa w tle! PW: {pw_res.get('cnr')} (+{diff_1l}x 1L, +{diff_5l}x 5L), RW opakowań: {rw_res.get('cnr')}. Wartości magazynowe są teraz w 100% spójne!", 'success')
            else:
                flash(f"Błąd wystawiania dokumentów w Ewa: {pw_res.get('error')}", 'danger')
    except Exception as e:
        flash(f'Błąd synchronizacji Ewa: {e}', 'danger')
    return redirect(request.referrer or url_for('dashboard'))


@app.route('/monitor_szarzy')
@login_required
def monitor_szarzy():
    if current_user.role not in ['wlasciciel', 'produkcja']:
        flash('Brak uprawnień. Dostęp do monitora szarż posiada Szef oraz Dział Produkcji.', 'danger')
        return redirect(url_for('dashboard'))
    ensure_pending_order_columns()
    return render_template('monitor_szarzy.html',
                           pending_orders=PendingOrder.query.filter(PendingOrder.status.in_(['Oczekujące', 'W trakcie'])).order_by(PendingOrder.id.desc()).all(),
                           bottling_state=BOTTLING_MODULE_STATE)


@app.route('/api/production/live_status')
@login_required
def api_production_live_status():
    ensure_pending_order_columns()
    
    # 1. Aktywna szarża (W trakcie)
    active_batch_db = PendingOrder.query.filter_by(status='W trakcie').order_by(PendingOrder.id.desc()).first()
    
    # 2. Oczekujące szarże (Oczekujące)
    pending_batches = PendingOrder.query.filter_by(status='Oczekujące').order_by(PendingOrder.id.asc()).all()
    
    # 3. Ostatnio zrealizowane
    finished_batches = PendingOrder.query.filter_by(status='Zrealizowane').order_by(PendingOrder.id.desc()).limit(8).all()
    
    # Stan napełnienia reaktora 500L
    tank_capacity = 500.0
    current_tank_fill = 0.0
    tank_mode = 'WOLNY'
    
    if active_batch_db:
        current_tank_fill = min(tank_capacity, active_batch_db.target_qty or 0.0)
        tank_mode = 'ROZLEW' if DOSING_STATE.get("active_batch", {}).get("stage") == 2 else 'W_TRAKCIE'
    elif pending_batches:
        current_tank_fill = min(tank_capacity, pending_batches[0].target_qty or 0.0)
        tank_mode = 'OCZEKUJE'
        
    return jsonify({
        "tank": {
            "capacity": tank_capacity,
            "current_fill": round(current_tank_fill, 1),
            "free_space": max(0.0, round(tank_capacity - current_tank_fill, 1)),
            "fill_pct": min(100, round((current_tank_fill / tank_capacity) * 100, 1)),
            "mode": tank_mode
        },
        "dosing": DOSING_STATE,
        "bottling_module": BOTTLING_MODULE_STATE,
        "active_batch": {
            "id": active_batch_db.id if active_batch_db else None,
            "product_name": active_batch_db.product_name if active_batch_db else '',
            "target_qty": active_batch_db.target_qty if active_batch_db else 0.0,
            "status": active_batch_db.status if active_batch_db else 'IDLE',
            "started_at": active_batch_db.started_at if active_batch_db else '',
            "started_by": active_batch_db.started_by if active_batch_db else '',
            "current_step": active_batch_db.current_step if (active_batch_db and active_batch_db.current_step) else (DOSING_STATE.get("active_batch", {}).get("current_step_name") or "KROK 1: Woda demineralizowana"),
            "progress_pct": active_batch_db.progress_pct if (active_batch_db and active_batch_db.progress_pct) else int(min(100, max(10, (DOSING_STATE.get("active_batch", {}).get("current_step_idx", 0) + 1) * 12.5)))
        } if active_batch_db else None,
        "pending_batches": [{
            "id": b.id,
            "product_name": b.product_name,
            "target_qty": b.target_qty,
            "created_at": b.created_at,
            "notes": b.notes or '',
            "can_edit": b.can_edit
        } for b in pending_batches],
        "finished_batches": [{
            "id": b.id,
            "product_name": b.product_name,
            "target_qty": b.target_qty,
            "finished_at": b.finished_at or b.created_at,
            "started_by": b.started_by or ''
        } for b in finished_batches],
        "timestamp": time.strftime('%H:%M:%S')
    })


@app.route('/api/production/batch_progress', methods=['POST'])
@login_required
def api_production_batch_progress():
    data = request.get_json(silent=True) or request.form.to_dict() or {}
    order_id = data.get('order_id')
    step_idx = int(data.get('step_idx', 0))
    step_name = data.get('step_name', '')
    stage = int(data.get('stage', 1))
    
    if "active_batch" not in DOSING_STATE:
        DOSING_STATE["active_batch"] = {}
    DOSING_STATE["active_batch"]["stage"] = stage
    DOSING_STATE["active_batch"]["current_step_idx"] = step_idx
    DOSING_STATE["active_batch"]["current_step_name"] = step_name
    
    # Zapisz timer w DOSING_STATE dla podglądu na żywo u Szefa
    if "timer" in data:
        DOSING_STATE["active_batch"]["timer"] = data["timer"]

    if order_id:
        ensure_pending_order_columns()
        try:
            batch = PendingOrder.query.get(int(order_id))
            if batch:
                batch.current_step = step_name
                batch.progress_pct = int(min(100, ((step_idx + 1) / 8.0) * 100))
                exec_data = data.get('execution_state')
                if exec_data:
                    import json
                    if isinstance(exec_data, dict):
                        batch.execution_state = json.dumps(exec_data, ensure_ascii=False)
                    else:
                        batch.execution_state = str(exec_data)
                db.session.commit()
        except Exception:
            pass
            
    return jsonify({"ok": True, "active_batch": DOSING_STATE["active_batch"]})


@app.route('/scal_szarze', methods=['POST'])
@login_required
def scal_szarze():
    if current_user.role not in ['wlasciciel', 'produkcja']:
        flash('Brak uprawnień do konsolidacji szarż.', 'danger')
        return redirect(url_for('monitor_szarzy'))
        
    ensure_pending_order_columns()
    pending = PendingOrder.query.filter(
        PendingOrder.product_name == 'RUSTEC - Odrdzewiacz (Preparat Gotowy)',
        PendingOrder.status.in_(['Oczekujące', 'W trakcie'])
    ).order_by(PendingOrder.id.asc()).all()
    
    if len(pending) <= 1:
        flash('Brak wielu oczekujących szarż do scalenia (wymagane min. 2 zlecenia w kolejce).', 'info')
        return redirect(request.referrer or url_for('monitor_szarzy'))
        
    TANK_MAX = 500.0
    primary = pending[0]
    total_qty = primary.target_qty
    merged_ids = []
    
    for other in pending[1:]:
        if total_qty + other.target_qty <= TANK_MAX:
            total_qty += other.target_qty
            merged_ids.append(f"#{other.id} ({other.target_qty}L)")
            db.session.delete(other)
        else:
            space = TANK_MAX - total_qty
            if space > 0:
                total_qty += space
                other.target_qty -= space
                merged_ids.append(f"#{other.id} (część {space}L)")
            break
            
    primary.target_qty = total_qty
    note_add = f"\n[{time.strftime('%H:%M')}] Ręcznie scalono zlecenia: {', '.join(merged_ids)}. Łącznie: {total_qty:.1f}L / {TANK_MAX}L."
    primary.notes = (primary.notes or '') + note_add
    db.session.commit()
    
    flash(f"Pomyślnie scalono zlecenia w szarżę #{primary.id}! Wsad w reaktorze 500L: {total_qty:.1f} L (wolne: {TANK_MAX - total_qty:.1f} L). Mycie reaktora odbędzie się tylko raz!", 'success')
    return redirect(request.referrer or url_for('monitor_szarzy'))


@app.route('/zmien_ilosc_szarzy/<int:order_id>', methods=['POST'])
@login_required
def zmien_ilosc_szarzy(order_id):
    """Umożliwia zmianę ilości litrów lub sztuk w szarży / zleceniu, które jeszcze fizycznie nie ruszyło na produkcji."""
    if current_user.role not in ['wlasciciel', 'produkcja']:
        flash('Brak uprawnień do edycji zleceń produkcyjnych.', 'danger')
        return redirect(request.referrer or url_for('dashboard'))
        
    ensure_pending_order_columns()
    order = PendingOrder.query.get_or_404(order_id)
    
    if not order.can_edit:
        flash(f'⚠️ Szarża #{order.id} jest już fizycznie w trakcie realizacji na reaktorze (trwa dozowanie składników lub odliczanie timera). Zmiana ilości została zablokowana ze względów bezpieczeństwa receptury!', 'danger')
        return redirect(request.referrer or url_for('dashboard'))
        
    try:
        new_qty = float(request.form.get('new_target_qty', 0))
    except (ValueError, TypeError):
        flash('Nieprawidłowa wartość ilości.', 'danger')
        return redirect(request.referrer or url_for('dashboard'))
        
    if new_qty <= 0:
        flash('Ilość musi być większa od zera!', 'danger')
        return redirect(request.referrer or url_for('dashboard'))
        
    is_rozlew = (order.product_name or '').startswith('ROZLEW:')
    if not is_rozlew and new_qty > 500.0:
        flash('Maksymalna pojemność reaktora mieszalnika to 500 L! Dla większych partii podziel zlecenia.', 'warning')
        return redirect(request.referrer or url_for('dashboard'))
        
    old_qty = order.target_qty
    order.target_qty = new_qty
    unit_str = 'szt.' if is_rozlew else 'L'
    note_line = f"\n[{time.strftime('%Y-%m-%d %H:%M')}] Zmiana ilości: {old_qty:g}{unit_str} -> {new_qty:g}{unit_str} ({current_user.username})."
    order.notes = (order.notes or '') + note_line
    
    db.session.commit()
    flash(f'✅ Pomyślnie zmieniono ilość w zleceniu #{order.id} z {old_qty:g} {unit_str} na {new_qty:g} {unit_str}!', 'success')
    return redirect(request.referrer or url_for('dashboard'))


@app.route('/anuluj_szarze/<int:order_id>', methods=['POST'])
@login_required
def anuluj_szarze(order_id):
    """Umożliwia anulowanie nierozpoczętej szarży lub zlecenia rozlewu."""
    if current_user.role not in ['wlasciciel', 'produkcja']:
        flash('Brak uprawnień do anulowania zleceń produkcyjnych.', 'danger')
        return redirect(request.referrer or url_for('dashboard'))
        
    ensure_pending_order_columns()
    order = PendingOrder.query.get_or_404(order_id)
    if not order.can_edit:
        flash(f'Nie można anulować szarży #{order.id}, która fizycznie już trwa na reaktorze!', 'danger')
        return redirect(request.referrer or url_for('dashboard'))
        
    order.status = 'Anulowane'
    order.notes = (order.notes or '') + f"\n[{time.strftime('%Y-%m-%d %H:%M')}] Anulowano przez {current_user.username}."
    db.session.commit()
    flash(f'Zlecenie #{order.id} ({order.product_name}) zostało anulowane.', 'info')
    return redirect(request.referrer or url_for('dashboard'))


@app.route('/zlec_wymieszanie_szefa', methods=['POST'])
@login_required
def zlec_wymieszanie_szefa():
    """Dedykowany przycisk w panelu szefa: zleca wymieszanie ręcznie wpisanej ilości ...L płynu RUSTEC."""
    if current_user.role != 'wlasciciel':
        flash('Tylko Właściciel / Szef może zlecać mieszanie z tego panelu.', 'danger')
        return redirect(url_for('dashboard'))
        
    try:
        qty_liters = float(request.form.get('target_qty', 0))
    except (ValueError, TypeError):
        flash('Nieprawidłowa ilość litrów.', 'danger')
        return redirect(url_for('dashboard'))
        
    if qty_liters <= 0:
        flash('Ilość litrów do wymieszania musi być większa od zera!', 'danger')
        return redirect(url_for('dashboard'))
        
    if qty_liters > 500:
        flash('Maksymalna pojemność pojedynczej szarży w reaktorze to 500 L. Zleć np. 500 L lub mniejszą partię.', 'warning')
        return redirect(url_for('dashboard'))
        
    custom_notes = request.form.get('notes', '').strip()
    req_by = f"Szef ({current_user.username})"
    if custom_notes:
        req_by += f" - {custom_notes}"
        
    batch, batch_msg = add_or_consolidate_batch_order(
        product_name='RUSTEC - Odrdzewiacz (Preparat Gotowy)',
        qty_liters=qty_liters,
        requested_by=req_by
    )
    if custom_notes and batch:
        batch.notes = (batch.notes or '') + f"\n[Notatka Szefa]: {custom_notes}"
        db.session.commit()
        
    flash(f"🧪 {batch_msg}", "success")
    return redirect(url_for('dashboard'))


# =====================================================================
# MODUŁ ROZLEWNICZY RUSTEC (MANUALNY PANEL ORAZ API DLA STEROWNIKA ESP32/PLC)
# =====================================================================

BOTTLING_MODULE_STATE = {
    "connected": False,
    "last_seen": 0,
    "station_id": "MODUL-ROZLEW-01",
    "firmware": "Rustec-Filler-v1.0",
    "mode": "STANDBY",             # STANDBY, FILLING, BOTTLE_READY, ERROR
    "last_source": "manual",
    "today_bottled": {
        "50ml": 0,
        "400ml": 0,
        "1L": 0,
        "5L": 0,
        "20L": 0,
        "liters_total": 0.0
    },
    "last_event": None
}

def deduct_shipping_cartons(order, transaction_batch_id, operator, role):
    """
    Automatycznie zdejmuje kartony wysyłkowe na podstawie wyliczonych gabarytów (Gabaryt C vs A/B)
    zlecenia wysyłkowego / zamówienia e-sklepu.
    """
    try:
        packages = order.calculated_packages
        if not packages:
            return []
        
        now_ts = time.strftime('%Y-%m-%d %H:%M')
        carton_deductions = []
        for pkg in packages:
            sz = pkg.get('size_code', 'B')
            if sz == 'C':
                carton_cands = ['karton 300*200*190 EB600', 'karton 300*200*140 EB600', 'Karton 5L z rączką i nadrukiem UV', 'Karton duży 300*200*190']
                carton_def = 'karton 300*200*190 EB600'
            elif sz == 'B':
                carton_cands = ['karton 250*150*150 EB500', 'karton 300*200*140 EB600', 'karton 250*150*100 B320']
                carton_def = 'karton 250*150*150 EB500'
            else:
                carton_cands = ['karton 250*150*100 B320', 'karton 250*150*150 EB500', 'Pudełko kartonowe 1L z nadrukiem UV', 'Karton mały 250*150*100']
                carton_def = 'karton 250*150*100 B320'
                
            c_item = find_or_create_local_item(carton_cands, carton_def, warehouse='Magazyn Główny', default_unit='szt')
            c_item.quantity -= 1
            carton_deductions.append(f"{c_item.name} (-1 szt., Gabaryt {sz})")
            
            p_uuid = f"BOX-{transaction_batch_id}-P{pkg.get('num', 1)}"
            db.session.add(LocalHistory(
                uuid=p_uuid, timestamp=now_ts,
                username=operator, role=role,
                type='wydanie', item_name=c_item.name, warehouse='Magazyn Główny', quantity=1
            ))
            db.session.add(QueuedTransaction(
                uuid=p_uuid, user_id=getattr(current_user, 'server_id', 1),
                item_name=c_item.name, type='wydanie',
                warehouse='Magazyn Główny', quantity=1, timestamp_local=now_ts
            ))
        return carton_deductions
    except Exception as e:
        print(f"Błąd zdejmowania kartonów dla zamówienia #{getattr(order, 'id', '?')}: {e}")
        return []

def find_or_create_local_item(candidates, default_name, warehouse='Magazyn Główny', default_unit='szt'):
    """Wyszukuje produkt po priorytetowej liście nazw (zgodność z EWA Paradox i WMS) lub tworzy wpis."""
    for cand in candidates:
        it = LocalItem.query.filter_by(name=cand, warehouse=warehouse).first()
        if it:
            return it
    for cand in candidates:
        it = LocalItem.query.filter_by(name=cand).first()
        if it:
            return it
    for cand in candidates:
        it = LocalItem.query.filter(LocalItem.name.like(f"%{cand}%"), LocalItem.warehouse == warehouse).first()
        if it:
            return it
    for cand in candidates:
        it = LocalItem.query.filter(LocalItem.name.like(f"%{cand}%")).first()
        if it:
            return it
            
    it = LocalItem(name=default_name, warehouse=warehouse, quantity=0, unit=default_unit)
    db.session.add(it)
    return it

def process_bottling_booking(containers, operator='Produkcja', batch_id=None, source='manual', notes='', require_warehouse_acceptance=True):
    """
    Główny silnik księgowania rozlewu:
    1. Przelicza objętość płynu wg pojemności (5L, 1L, 20L, 400ml, 50ml).
    2. Zdejmuje płyn z aktywnej szarży w reaktorze; gdy szarża się wyczerpie lub brak szarży,
       pobiera nadmiar/resztę ze stanu płynu luzem w magazynie buforowym (Produkcja - Bufor).
    3. Zdejmuje odpowiednie puste opakowania (np. Butelka 1L, Kanister 5L).
    4. Zdejmuje nakrętki 38mm (NAKRĘTKA 38 CZERWONA - 1 szt. na każdy kanister 5L i butelkę 1L).
    5. Dodaje wyroby gotowe (Rustec 1L, Rustec 5L itd.) na Magazyn Główny.
    6. Rejestruje transakcje w LocalHistory i aktualizuje stan modułu rozlewniczego.
    """
    ensure_pending_order_columns()
    
    pkg_sizes = {
        '50ml':  0.05,
        '400ml': 0.40,
        '1L':    1.00,
        '5L':    5.00,
        '20L':  20.00
    }
    
    total_liters = 0.0
    cleaned_containers = {}
    for size, vol in pkg_sizes.items():
        qty = int(containers.get(size, 0) or 0)
        if qty > 0:
            cleaned_containers[size] = qty
            total_liters += round(qty * vol, 3)
            
    if total_liters <= 0:
        return {"ok": False, "msg": "Brak zadeklarowanych butelek do zaksięgowania (ilość = 0)."}
        
    total_liters = round(total_liters, 2)
    transaction_batch_id = str(uuid.uuid4())[:8]
    now_ts = time.strftime('%Y-%m-%d %H:%M')
    
    # 1. ZDEJMIJ PŁYN: Szarża w reaktorze -> Magazyn Buforowy
    remaining_liters = total_liters
    liquid_sources_log = []
    
    candidate_batches = []
    if batch_id:
        try:
            b = PendingOrder.query.get(int(batch_id))
            if b and b.status in ['W trakcie', 'Oczekujące']:
                candidate_batches.append(b)
        except Exception:
            pass
            
    if not candidate_batches:
        from sqlalchemy import case
        candidate_batches = PendingOrder.query.filter(
            PendingOrder.status.in_(['W trakcie', 'Oczekujące']),
            PendingOrder.product_name.like('%RUSTEC%')
        ).order_by(
            case((PendingOrder.status == 'W trakcie', 1), else_=2),
            PendingOrder.id.asc()
        ).all()
        
    for batch in candidate_batches:
        if remaining_liters <= 0:
            break
        if not batch.target_qty or batch.target_qty <= 0:
            continue
            
        b_qty = float(batch.target_qty)
        if remaining_liters <= b_qty:
            new_qty = round(b_qty - remaining_liters, 2)
            batch.target_qty = new_qty
            if new_qty == 0:
                batch.status = 'Zrealizowane'
                batch.finished_at = now_ts
                batch.current_step = 'Zakończona i rozlana'
                batch.progress_pct = 100
                liquid_sources_log.append(f"Wyczerpano Szarżę #{batch.id} w całości (-{remaining_liters:.1f}L, zakończona)")
            else:
                liquid_sources_log.append(f"Szarża #{batch.id} (-{remaining_liters:.1f}L, pozostało w reaktorze: {new_qty:.1f}L)")
                
            note_add = f"\n[{time.strftime('%H:%M')}] Rozlano {remaining_liters:.1f}L ({source}, op: {operator}). W reaktorze: {new_qty:.1f}L."
            batch.notes = (batch.notes or '') + note_add
            remaining_liters = 0.0
            break
        else:
            liquid_sources_log.append(f"Szarża #{batch.id} wyczerpana (-{b_qty:.1f}L, zakończona)")
            note_add = f"\n[{time.strftime('%H:%M')}] Wyczerpano całe {b_qty:.1f}L na rozlew ({source}). Szarża zakończona."
            batch.target_qty = 0.0
            batch.status = 'Zrealizowane'
            batch.finished_at = now_ts
            batch.current_step = 'Zakończona i rozlana'
            batch.progress_pct = 100
            batch.notes = (batch.notes or '') + note_add
            remaining_liters = round(remaining_liters - b_qty, 2)
            
    if remaining_liters > 0:
        bulk_item = LocalItem.query.filter(
            LocalItem.name.like('%RUSTEC - Odrdzewiacz%'),
            LocalItem.warehouse == 'Produkcja - Bufor'
        ).first()
        if not bulk_item:
            bulk_item = LocalItem.query.filter(LocalItem.name.like('%RUSTEC - Odrdzewiacz%')).first()
        if not bulk_item:
            bulk_item = LocalItem(name='RUSTEC - Odrdzewiacz (Preparat Gotowy)', warehouse='Produkcja - Bufor', quantity=0, unit='L')
            db.session.add(bulk_item)
            
        bulk_item.quantity = round(bulk_item.quantity - remaining_liters, 2)
        liquid_sources_log.append(f"Pobrano {remaining_liters:.1f}L płynu luzem z magazynu buforowego")
        
        db.session.add(LocalHistory(
            uuid=f"ROZ-{transaction_batch_id}-LIQ-BUF", timestamp=now_ts,
            username=operator, role='produkcja', type='wydanie',
            item_name=bulk_item.name, warehouse=bulk_item.warehouse, quantity=remaining_liters
        ))
        
    # Jeśli wymagana jest akceptacja magazynu (standardowy obieg WMS), twórz ProductionTransfer
    if require_warehouse_acceptance:
        ensure_production_transfer_table()
        target_b_id = None
        if batch_id and str(batch_id).isdigit():
            target_b_id = int(batch_id)
        elif candidate_batches:
            target_b_id = candidate_batches[0].id

        b_name = f"Szarża #{target_b_id}" if target_b_id else "Rozlew produkcyjny"
        transfer = ProductionTransfer(
            batch_id=target_b_id,
            batch_name=b_name,
            operator=operator,
            created_at=now_ts,
            total_liters=total_liters,
            items_json=json.dumps(cleaned_containers),
            status='Oczekuje na akceptację',
            notes=notes or f"Zgłoszenie rozlewu ({source}). Oczekuje na fizyczne przeliczenie i akceptację magazynu."
        )
        db.session.add(transfer)
        db.session.flush()

        # Aktualizacja liczników telemetrii
        for size, qty in cleaned_containers.items():
            if size in BOTTLING_MODULE_STATE["today_bottled"]:
                BOTTLING_MODULE_STATE["today_bottled"][size] += qty
            if size in DOSING_STATE.get("totals_bottled", {}):
                DOSING_STATE["totals_bottled"][size] += qty
                
        BOTTLING_MODULE_STATE["today_bottled"]["liters_total"] = round(BOTTLING_MODULE_STATE["today_bottled"]["liters_total"] + total_liters, 2)
        BOTTLING_MODULE_STATE["last_seen"] = time.time()
        BOTTLING_MODULE_STATE["last_source"] = source
        BOTTLING_MODULE_STATE["last_event"] = {
            "timestamp": now_ts,
            "operator": operator,
            "source": source,
            "containers": cleaned_containers,
            "total_liters": total_liters
        }
        
        db.session.commit()
        
        summary_parts = [f"{q}x {sz}" for sz, q in cleaned_containers.items()]
        msg = f"Zgłoszono rozlew do akceptacji magazynu: {', '.join(summary_parts)} (łącznie: {total_liters:.1f} L). Przekazanie #{transfer.id} oczekuje na przyjęcie na stan przez Magazyn."
        return {
            "ok": True,
            "msg": msg,
            "transfer_id": transfer.id,
            "total_liters": total_liters,
            "containers": cleaned_containers,
            "liquid_sources": liquid_sources_log,
            "pending_warehouse_acceptance": True
        }

    # 2. ZDEJMIJ OPAKOWANIA I NAKRĘTKI 38MM
    packaging_map = {
        '1L':    (['BUTELKA 1L KAS  CZARNA', 'Opakowanie puste - Butelka 1L', 'Opakowanie puste - Butelka 1L HDPE'], 'BUTELKA 1L KAS  CZARNA', 'szt'),
        '5L':    (['KANISTER 5L N   CZARNY', 'Opakowanie puste - Kanister 5L', 'Kanister 5L HDPE UN'], 'KANISTER 5L N   CZARNY', 'szt'),
        '20L':   (['Opakowanie puste - Kanister 20L', 'Kanister 20L'], 'Opakowanie puste - Kanister 20L', 'szt'),
        '400ml': (['Opakowanie puste - Zbiorniczek 400ml'], 'Opakowanie puste - Zbiorniczek 400ml', 'szt'),
        '50ml':  (['Opakowanie puste - Buteleczka 50ml'], 'Opakowanie puste - Buteleczka 50ml', 'szt'),
    }
    
    finished_map = {
        '1L':    (['Rustec polimerowy konwerter rdzy 1litr', 'RUSTEC - Butelka 1L'], 'Rustec polimerowy konwerter rdzy 1litr', 'szt'),
        '5L':    (['Rustec polimerowy konwerter rdzy 5L', 'RUSTEC - Kanister 5L'], 'Rustec polimerowy konwerter rdzy 5L', 'szt'),
        '20L':   (['RUSTEC - Kanister 20L'], 'RUSTEC - Kanister 20L', 'szt'),
        '400ml': (['RUSTEC - Zbiorniczek 400ml'], 'RUSTEC - Zbiorniczek 400ml', 'szt'),
        '50ml':  (['RUSTEC - Próbka 50ml'], 'RUSTEC - Próbka 50ml', 'szt'),
    }
    
    # Nakrętki 38mm (kanistry 5L oraz butelki 1L)
    caps_needed = cleaned_containers.get('1L', 0) + cleaned_containers.get('5L', 0)
    caps_log = None
    if caps_needed > 0:
        cap_item = find_or_create_local_item(['NAKRĘTKA 38 CZERWONA', 'Korek z plombą 1L'], 'NAKRĘTKA 38 CZERWONA', warehouse='Magazyn Główny', default_unit='szt')
        cap_item.quantity -= caps_needed
        caps_log = f"-{caps_needed} szt. ({cap_item.name})"
        db.session.add(LocalHistory(
            uuid=f"ROZ-{transaction_batch_id}-CAPS", timestamp=now_ts,
            username=operator, role='produkcja', type='wydanie',
            item_name=cap_item.name, warehouse='Magazyn Główny', quantity=caps_needed
        ))
        
    stock_deductions_log = []
    finished_additions_log = []
    
    for size, qty in cleaned_containers.items():
        cands, def_name, unit = packaging_map.get(size, ([f"Opakowanie puste - {size}"], f"Opakowanie puste - {size}", 'szt'))
        empty_item = find_or_create_local_item(cands, def_name, warehouse='Magazyn Główny', default_unit=unit)
        empty_item.quantity -= qty
        stock_deductions_log.append(f"-{qty} {unit} ({empty_item.name})")
        
        db.session.add(LocalHistory(
            uuid=f"ROZ-{transaction_batch_id}-EMP-{size}", timestamp=now_ts,
            username=operator, role='produkcja', type='wydanie',
            item_name=empty_item.name, warehouse='Magazyn Główny', quantity=qty
        ))
        
        f_cands, f_def_name, unit = finished_map.get(size, ([f"RUSTEC - {size}"], f"RUSTEC - {size}", 'szt'))
        fin_item = find_or_create_local_item(f_cands, f_def_name, warehouse='Magazyn Główny', default_unit=unit)
        fin_item.quantity += qty
        finished_additions_log.append(f"+{qty} {unit} ({fin_item.name})")
        
        db.session.add(LocalHistory(
            uuid=f"ROZ-{transaction_batch_id}-PROD-{size}", timestamp=now_ts,
            username=operator, role='produkcja', type='produkcja',
            item_name=fin_item.name, warehouse='Magazyn Główny', quantity=qty
        ))
        
    # 3. Zdejmij naklejki / etykiety
    labels_needed = caps_needed
    if labels_needed > 0:
        label_item = find_or_create_local_item(['Naklejki Rustec', 'Etykieta Rustec'], 'Naklejki Rustec', warehouse='Magazyn Główny', default_unit='szt')
        label_item.quantity -= labels_needed
        db.session.add(LocalHistory(
            uuid=f"ROZ-{transaction_batch_id}-LAB", timestamp=now_ts,
            username=operator, role='produkcja', type='wydanie',
            item_name=label_item.name, warehouse='Magazyn Główny', quantity=labels_needed
        ))

    # 4. AUTO-SYNC DO STREAMSOFT EWA DLA BEZPOŚREDNIEGO ROZLEWU (PW WYROBÓW + RW OPAKOWAŃ)
    ewa_sync_notes = []
    try:
        from ewa_service import auto_create_pw_for_bottling, auto_create_rw_for_packaging
        pw_res = auto_create_pw_for_bottling(cleaned_containers, operator=operator)
        rw_res = auto_create_rw_for_packaging(cleaned_containers, operator=operator)
        if pw_res.get('success'):
            ewa_sync_notes.append(f"PW {pw_res.get('cnr')}")
        if rw_res.get('success'):
            ewa_sync_notes.append(f"RW opakowań {rw_res.get('cnr')}")
        if ewa_sync_notes:
            print(f"[EWA AUTO-SYNC] Bezpośredni rozlew ({source}): Wystawiono {', '.join(ewa_sync_notes)}")
    except Exception as ewa_err:
        print(f"[EWA AUTO-SYNC ERROR] {ewa_err}")

    # Aktualizacja statystyk modułu rozlewniczego
    for size, qty in cleaned_containers.items():
        if size in BOTTLING_MODULE_STATE["today_bottled"]:
            BOTTLING_MODULE_STATE["today_bottled"][size] += qty
        if size in DOSING_STATE.get("totals_bottled", {}):
            DOSING_STATE["totals_bottled"][size] += qty
            
    BOTTLING_MODULE_STATE["today_bottled"]["liters_total"] = round(BOTTLING_MODULE_STATE["today_bottled"]["liters_total"] + total_liters, 2)
    BOTTLING_MODULE_STATE["last_seen"] = time.time()
    BOTTLING_MODULE_STATE["last_source"] = source
    BOTTLING_MODULE_STATE["last_event"] = {
        "timestamp": now_ts,
        "operator": operator,
        "source": source,
        "containers": cleaned_containers,
        "total_liters": total_liters
    }
    
    db.session.commit()
    
    summary_parts = [f"{q}x {sz}" for sz, q in cleaned_containers.items()]
    msg = f"Zaksięgowano rozlew: {', '.join(summary_parts)} (łącznie: {total_liters:.1f} L). "
    if caps_needed > 0:
        msg += f"Zdjęto {caps_needed} nakrętek 38mm i naklejek. "
    msg += f"Płyn: {'; '.join(liquid_sources_log)}."
    if ewa_sync_notes:
        msg += f" Zsynchronizowano ze Streamsoft Ewa: {', '.join(ewa_sync_notes)}."
    
    return {
        "ok": True,
        "msg": msg,
        "total_liters": total_liters,
        "containers": cleaned_containers,
        "liquid_sources": liquid_sources_log,
        "caps_log": caps_log,
        "deductions": stock_deductions_log,
        "additions": finished_additions_log
    }


@app.route('/ksieguj_rozlew', methods=['POST'])
@login_required
def ksieguj_rozlew():
    """Formularz webowy dla działu produkcji i szefa do manualnego księgowania rozlanych butelek."""
    if current_user.role not in ['produkcja', 'wlasciciel']:
        flash('Brak uprawnień do księgowania rozlewu.', 'danger')
        return redirect(url_for('dashboard'))
        
    containers = {
        '5L': int(request.form.get('qty_5l', 0) or 0),
        '1L': int(request.form.get('qty_1l', 0) or 0),
        '20L': int(request.form.get('qty_20l', 0) or 0),
        '400ml': int(request.form.get('qty_400ml', 0) or 0),
        '50ml': int(request.form.get('qty_50ml', 0) or 0)
    }
    batch_id = request.form.get('batch_id')
    notes = request.form.get('notes', '')
    
    res = process_bottling_booking(
        containers=containers,
        operator=current_user.username,
        batch_id=batch_id,
        source='manual_panel',
        notes=notes,
        require_warehouse_acceptance=False
    )
    
    if res.get('ok'):
        flash(f"✓ {res['msg']}", 'success')
    else:
        flash(f"Błąd rozlewu: {res.get('msg')}", 'danger')
        
    return redirect(request.referrer or url_for('dashboard'))


@app.route('/api/bottling/record', methods=['POST'])
@app.route('/api/rozlew/ksieguj', methods=['POST'])
def api_bottling_record():
    """
    Endpoint REST API dla tworzonego autorskiego modułu rozlewniczego Rustec (ESP32 / PLC / sterownik).
    Przyjmuje JSON z ilościami butelek lub pojedyncze zdarzenie napełnienia.
    """
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    data = request.get_json(silent=True) or {}
    station_id = data.get('station_id', 'MODUL-ROZLEW-01')
    operator = data.get('operator', f"Moduł Rozlewniczy [{station_id}]")
    batch_id = data.get('batch_id')
    source = data.get('source', 'modul_rozlewniczy_hardware')
    
    # 1. Obsługa słownika containers: {"5L": 4, "1L": 30}
    containers = data.get('containers')
    if not isinstance(containers, dict):
        containers = {
            '5L': int(data.get('qty_5l', 0) or data.get('bottles_5l', 0) or 0),
            '1L': int(data.get('qty_1l', 0) or data.get('bottles_1l', 0) or 0),
            '20L': int(data.get('qty_20l', 0) or data.get('bottles_20l', 0) or 0),
            '400ml': int(data.get('qty_400ml', 0) or data.get('bottles_400ml', 0) or 0),
            '50ml': int(data.get('qty_50ml', 0) or data.get('bottles_50ml', 0) or 0),
        }
        
    # 2. Obsługa zdarzenia pojedynczego napełnienia (np. czujnik przepływu / waga na stacji)
    single_pkg = data.get('pkg') or data.get('container')
    single_count = int(data.get('count', 1) or 1)
    if single_pkg and single_pkg in ['50ml', '400ml', '1L', '5L', '20L']:
        containers[single_pkg] = containers.get(single_pkg, 0) + single_count
        
    res = process_bottling_booking(
        containers=containers,
        operator=operator,
        batch_id=batch_id,
        source=source
    )
    
    status_code = 200 if res.get('ok') else 400
    return jsonify(res), status_code


@app.route('/api/bottling/status', methods=['GET'])
def api_bottling_status():
    """Zwraca stan modułu rozlewniczego, podłączonej szarży oraz dzienne liczniki rozlewu."""
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    now = time.time()
    BOTTLING_MODULE_STATE["connected"] = (now - BOTTLING_MODULE_STATE.get("last_seen", 0)) < 20.0
    
    active_batch = PendingOrder.query.filter_by(status='W trakcie').order_by(PendingOrder.id.desc()).first()
    
    return jsonify({
        "status": BOTTLING_MODULE_STATE,
        "active_batch": {
            "id": active_batch.id if active_batch else None,
            "product_name": active_batch.product_name if active_batch else None,
            "target_qty": active_batch.target_qty if active_batch else 0.0,
            "status": active_batch.status if active_batch else 'BRAK_SZARZY'
        } if active_batch else None
    })


@app.route('/api/bottling/telemetry', methods=['POST'])
def api_bottling_telemetry():
    """Odbiera bicie serca i stan sensorów z autorskiego modułu rozlewniczego."""
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    data = request.get_json(silent=True) or {}
    BOTTLING_MODULE_STATE["last_seen"] = time.time()
    BOTTLING_MODULE_STATE["connected"] = True
    if "station_id" in data:
        BOTTLING_MODULE_STATE["station_id"] = data["station_id"]
    if "firmware" in data:
        BOTTLING_MODULE_STATE["firmware"] = data["firmware"]
    if "mode" in data:
        BOTTLING_MODULE_STATE["mode"] = data["mode"]
    return jsonify({"ok": True, "state": BOTTLING_MODULE_STATE})


@app.route('/api/bottling/spec', methods=['GET'])
def api_bottling_spec():
    """Zwraca pełną specyfikację techniczną API wraz z gotowym kodem w C++ dla ESP32."""
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    spec_data = {
        "title": "Rustec WMS - API Modułu Rozlewniczego (Produkcja Własna)",
        "version": "1.0",
        "endpoints": [
            {
                "method": "POST",
                "path": "/api/bottling/record",
                "description": "Księguje serię napełnionych butelek, zdejmuje płyn z szarży lub bufora oraz zdejmuje puste butelki i nakrętki 38mm.",
                "payload_example": {
                    "station_id": "MODUL-ROZLEW-01",
                    "operator": "Automat Rozlewniczy Rustec",
                    "containers": {"5L": 4, "1L": 30}
                }
            },
            {
                "method": "GET",
                "path": "/api/bottling/status",
                "description": "Pobiera stan aktywnej szarży w reaktorze 500L, aby moduł wiedział ile płynu pozostało do rozlania."
            }
        ]
    }
    return jsonify(spec_data)


# ==============================================================================
# REST API DLA MOSTU SYNCHRONIZACJI ZE STREAMSOFT EWA (ASYNC EWA BRIDGE)
# Obsługuje asynchroniczną kolejkę zadań pomiędzy chmurą (Render 24/7) a PC z Ewa
# ==============================================================================

@app.route('/api/ewa_bridge/poll', methods=['GET'])
def api_ewa_poll():
    """Lokalny agent na komputerze biurowym odpytuje ten endpoint o oczekujące zadania dla Ewy."""
    global LAST_EWA_AGENT_SEEN
    token = request.headers.get('X-Ewa-Token') or request.args.get('token')
    if not _verify_api_token(token):
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    
    LAST_EWA_AGENT_SEEN = time.time()
    ensure_ewa_sync_queue_table()
    
    pending = EwaSyncQueue.query.filter(
        EwaSyncQueue.status.in_(['PENDING', 'RETRY']),
        EwaSyncQueue.retry_count < 5
    ).order_by(EwaSyncQueue.id.asc()).limit(10).all()
    
    tasks = []
    for t in pending:
        tasks.append({
            'id': t.id,
            'uuid': t.uuid,
            'action': t.action,
            'payload': t.parsed_payload,
            'operator': t.operator,
            'created_at': t.created_at.strftime('%Y-%m-%d %H:%M:%S') if t.created_at else '',
            'retry_count': t.retry_count
        })
        
    return jsonify({
        'status': 'ok',
        'count': len(tasks),
        'tasks': tasks,
        'server_time': time.strftime('%Y-%m-%d %H:%M:%S')
    })

@app.route('/api/ewa_bridge/confirm', methods=['POST'])
def api_ewa_confirm():
    """Lokalny agent potwierdza wystawienie dokumentu w programie Ewa lub zgłasza błąd."""
    global LAST_EWA_AGENT_SEEN
    token = request.headers.get('X-Ewa-Token') or request.args.get('token')
    if not _verify_api_token(token):
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
        
    LAST_EWA_AGENT_SEEN = time.time()
    ensure_ewa_sync_queue_table()
    
    data = request.get_json(silent=True) or {}
    task_id = data.get('task_id')
    task = EwaSyncQueue.query.get(task_id) if task_id else None
    if not task and data.get('uuid'):
        task = EwaSyncQueue.query.filter_by(uuid=data.get('uuid')).first()
        
    if not task:
        return jsonify({'status': 'error', 'message': 'Zadanie nie znalezione'}), 404
        
    success = bool(data.get('success'))
    if success:
        task.status = 'SYNCED'
        task.synced_at = datetime.utcnow()
        task.doc_cnr = str(data.get('doc_cnr') or data.get('cnr') or '')
        task.doc_details_json = json.dumps(data.get('details') or {}, ensure_ascii=False)
        task.error_msg = ''
    else:
        task.retry_count += 1
        task.status = 'RETRY' if task.retry_count < 5 else 'FAILED'
        task.error_msg = str(data.get('error') or 'Nieznany błąd podczas zapisu w Ewa')
        
    db.session.commit()
    return jsonify({
        'status': 'ok',
        'task_id': task.id,
        'new_status': task.status,
        'doc_cnr': task.doc_cnr
    })

@app.route('/api/ewa_bridge/push_stock', methods=['POST'])
def api_ewa_push_stock():
    """Lokalny agent przesyła do chmury aktualne stany z Ewy (np. po wystawieniu PZ lub zakupach)."""
    global LAST_EWA_AGENT_SEEN
    token = request.headers.get('X-Ewa-Token') or request.args.get('token')
    if not _verify_api_token(token):
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
        
    LAST_EWA_AGENT_SEEN = time.time()
    data = request.get_json(silent=True) or {}
    stocks = data.get('stocks') or {}
    updated = []
    
    EWA_DEFAULT_NAMES = {
        '0203': 'RUSTEC - Butelka 1L',
        '0216': 'RUSTEC - Kanister 5L',
        '0206': 'RUSTEC - Kanister 20L',
        '0207': 'RUSTEC - Próbka 50ml',
        '0208': 'RUSTEC - Atomizer 400ml',
        '0209': 'RUSTEC - Koncentrat',
    }
    for idx_key, val in stocks.items():
        idx_str = str(idx_key).strip()
        try:
            qty_val = float(val)
        except:
            continue
        item = LocalItem.query.filter(
            (LocalItem.item_index == idx_str) | 
            (LocalItem.name.ilike(f"%{idx_str}%"))
        ).first()
        if not item and idx_str in EWA_DEFAULT_NAMES:
            item = LocalItem.query.filter_by(name=EWA_DEFAULT_NAMES[idx_str]).first()
            if not item:
                item = LocalItem(name=EWA_DEFAULT_NAMES[idx_str], warehouse='Magazyn Główny', item_index=idx_str, quantity=qty_val)
                db.session.add(item)
            else:
                item.item_index = idx_str
                item.quantity = qty_val
            updated.append({'index': idx_str, 'name': item.name, 'quantity': qty_val})
        elif item:
            item.quantity = qty_val
            updated.append({'index': idx_str, 'name': item.name, 'quantity': qty_val})
            
    db.session.commit()
    return jsonify({'status': 'ok', 'updated_count': len(updated), 'updated': updated})

@app.route('/api/ewa_bridge/status', methods=['GET'])
def api_ewa_status():
    """Zwraca stan kolejki i łączności z lokalnym agentem Ewa."""
    if not _is_authorized_session_or_token():
        return jsonify({'status': 'error', 'message': 'Unauthorized'}), 401
    ensure_ewa_sync_queue_table()
    now_t = time.time()
    agent_on = bool(LAST_EWA_AGENT_SEEN and (now_t - LAST_EWA_AGENT_SEEN) < 90)
    
    pending_cnt = EwaSyncQueue.query.filter_by(status='PENDING').count()
    synced_cnt = EwaSyncQueue.query.filter_by(status='SYNCED').count()
    failed_cnt = EwaSyncQueue.query.filter_by(status='FAILED').count()
    last_synced = EwaSyncQueue.query.filter_by(status='SYNCED').order_by(EwaSyncQueue.synced_at.desc()).first()
    
    return jsonify({
        'agent_online': agent_on,
        'last_seen_seconds_ago': round(now_t - LAST_EWA_AGENT_SEEN, 1) if LAST_EWA_AGENT_SEEN else None,
        'pending_count': pending_cnt,
        'synced_count': synced_cnt,
        'failed_count': failed_cnt,
        'last_doc_cnr': last_synced.doc_cnr if last_synced else None,
        'last_synced_at': last_synced.synced_at.strftime('%Y-%m-%d %H:%M:%S') if last_synced and last_synced.synced_at else None
    })



def ensure_app_initialized():
    """Inicjalizuje schemat bazy i domyślne konta użytkowników (działa automatycznie także pod Gunicorn na Render)."""
    try:
        with app.app_context():
            db.create_all()
            ensure_dispatch_columns()
            ensure_pending_order_columns()
            ensure_production_transfer_table()
            ensure_ewa_sync_queue_table()
            # Domyślne role jeśli baza jest pusta
            from werkzeug.security import generate_password_hash
            if not LocalUser.query.filter_by(role='wlasciciel').first():
                db.session.add(LocalUser(server_id=1, username='Szef', role='wlasciciel', password_hash=generate_password_hash('1234')))
            if not LocalUser.query.filter_by(role='produkcja').first():
                db.session.add(LocalUser(server_id=2, username='Produkcja', role='produkcja', password_hash=generate_password_hash('1234')))
            if not LocalUser.query.filter_by(role='magazyn').first():
                db.session.add(LocalUser(server_id=3, username='Magazynier', role='magazyn', password_hash=generate_password_hash('1234')))
            if not LocalUser.query.filter_by(role='sprzedaz').first():
                db.session.add(LocalUser(server_id=4, username='Sprzedaż', role='sprzedaz', password_hash=generate_password_hash('1234')))
            # Domyślne towary jeśli tabela jest pusta (np. czysty start w chmurze)
            if LocalItem.query.count() == 0:
                default_items = [
                    ('RUSTEC - Butelka 1L', '0203', 15.0),
                    ('RUSTEC - Kanister 5L', '0216', 13.0),
                    ('RUSTEC - Kanister 20L', '0206', 1.0),
                    ('RUSTEC - Próbka 50ml', '0207', 1.0),
                    ('RUSTEC - Atomizer 400ml', '0208', 1.0),
                ]
                for iname, iidx, iqty in default_items:
                    db.session.add(LocalItem(name=iname, warehouse='Magazyn Główny', item_index=iidx, quantity=iqty))
            db.session.commit()
    except Exception as e:
        print(f"Błąd inicjalizacji bazy: {e}")

# Inicjalizacja przy imporcie przez serwery WSGI (Gunicorn / Render / PythonAnywhere)
ensure_app_initialized()

def kill_orphan_on_port(port=5001):
    """Zamyka stary, wiszący proces Pythona na porcie 5001 by uniknąć kolizji wielu instancji i błędów I/O SQLite."""
    try:
        import subprocess, os
        res = subprocess.run(
            ["powershell", "-NoProfile", "-Command", f"(Get-NetTCPConnection -LocalPort {port} -ErrorAction SilentlyContinue).OwningProcess"],
            capture_output=True, text=True, timeout=3
        )
        pids = [int(p.strip()) for p in res.stdout.strip().split() if p.strip().isdigit()]
        curr_pid = os.getpid()
        for p in pids:
            if p != curr_pid:
                subprocess.run(["powershell", "-NoProfile", "-Command", f"Stop-Process -Id {p} -Force -ErrorAction SilentlyContinue"], timeout=3)
    except Exception:
        pass

if __name__ == '__main__':
    kill_orphan_on_port(5001)
    ensure_app_initialized()
    with app.app_context():
        sync_local_rustec_csv()
    
    import threading
    sync_thread = threading.Thread(target=background_sync_worker, daemon=True)
    sync_thread.start()
    
    ewa_thread = threading.Thread(target=ewa_sync_worker, daemon=True)
    ewa_thread.start()
    
    print("---------------------------------------------------")
    print(" Uruchamianie serwera WMS na http://0.0.0.0:5001 ")
    print(" Dostęp lokalny:  http://127.0.0.1:5001 ")
    print(" Dostęp w sieci:  http://192.168.x.x:5001 ")
    print(" Dostęp z chmury: https://wms.rustec.pl ")
    print("---------------------------------------------------")
    
    app.run(host='0.0.0.0', port=5001, debug=False, threaded=True)

