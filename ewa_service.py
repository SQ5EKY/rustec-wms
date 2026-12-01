"""
RUSTEC WMS -> STREAMSOFT EWA AUTOMATION SERVICE
Pelna automatyzacja dokumentow magazynowych (PW, RW, FAS, PARN) i synchronizacji stanow.
Obsluguje:
  1. Automatyczne wystawianie PW w Ewa dla wyrobow gotowych (1L, 5L) po rozlewie.
  2. Automatyczne wystawianie RW w Ewa dla opakowan (kanistry, butelki, nakretki, etykiety).
  3. Automatyczne wystawianie RW w Ewa dla surowcow (woda, kwas, butylglikol, polimer, krzemionka, dispelair) po wykonaniu szarzy.
  4. Automatyczne wystawianie dokumentu sprzedazy (Faktura FAS / Paragon PARN) przy wydaniu zamowienia z WMS:
     - sprawdzanie NIP kontrahenta (Faktura vs Paragon),
     - regula 600 zl netto dla darmowej wysylki (powyzej 600 zl wysylka po naszej stronie, ponizej doliczana),
     - automatyczne zdjecie kartonu ze stanu z uwzglednieniem pakietow (1 szt. na fakturze zakupu = pakiet 20 sztuk).
  5. Odczyt i synchronizacja stanow magazynowych w Ewa na biezaco.
"""

import os
import re
import json
import tempfile
import subprocess
import logging

logger = logging.getLogger("ewa_service")

BASE_DIR = r"D:\Rustec firmware\RustecWMS_Cloud"
PS1_BRIDGE = os.path.join(BASE_DIR, "scripts", "ewa_bridge.ps1")
POWERSHELL_32 = r"C:\Windows\SysWOW64\WindowsPowerShell\v1.0\powershell.exe"
EWA_BASE_DIR = r"C:\ProgramData\StreamSoft\Ewa\DANE\FIRMA"

# Slownik kartotek w StreamSoft Ewa
EWA_CATALOG = {
    # Surowce
    '0201': {'name': 'Dispelair CF 820', 'mat_id': 201, 'unit': 'kg', 'cost': 49.40},
    '0202': {'name': 'CAB-O-SIL M-5', 'mat_id': 202, 'unit': 'kg', 'cost': 116.00},
    '0203': {'name': 'Rustec polimerowy konwerter rdzy 1litr', 'mat_id': 203, 'unit': 'l', 'cost': 25.56, 'price_net': 137.40, 'price_gross': 169.00},
    '0204': {'name': 'Butylglikol', 'mat_id': 204, 'unit': 'kg', 'cost': 12.30},
    '0205': {'name': 'Kwas taninowy', 'mat_id': 205, 'unit': 'kg', 'cost': 84.42},
    # Opakowania rozlewu
    '0211': {'name': 'NAKRĘTKA 38 CZERWONA', 'mat_id': 211, 'unit': 'szt', 'cost': 0.10},
    '0212': {'name': 'KANISTER 5L N   CZARNY', 'mat_id': 212, 'unit': 'szt', 'cost': 3.40},
    '0213': {'name': 'BUTELKA 1L KAS  CZARNA', 'mat_id': 213, 'unit': 'szt', 'cost': 2.26},
    '0214': {'name': 'Permax# 805', 'mat_id': 214, 'unit': 'kg', 'cost': 35.95},
    '0215': {'name': 'Woda Demineralizowana', 'mat_id': 215, 'unit': 'kg', 'cost': 1.00},
    '0216': {'name': 'Rustec polimerowy konwerter rdzy 5L', 'mat_id': 216, 'unit': 'szt', 'cost': 117.92, 'price_net': 652.64, 'price_gross': 802.75},
    '0217': {'name': 'Naklejki Rustec', 'mat_id': 217, 'unit': 'szt', 'cost': 0.50},
    # Usluga transportowa (Wysylka)
    '0145': {'name': 'Wysyłka', 'mat_id': 145, 'unit': 'szt', 'cost': 15.45, 'price_net': 15.45, 'price_gross': 19.00},
    # Kartony wysylkowe (karton kupiony w pakietach po 20 szt.)
    '0206': {'name': 'karton 250*150*100 B320', 'mat_id': 206, 'unit': 'szt', 'cost': 16.00, 'pack_ratio': 20.0},
    '0207': {'name': 'karton 300*200*140 EB600', 'mat_id': 207, 'unit': 'szt', 'cost': 38.60, 'pack_ratio': 20.0},
    '0208': {'name': 'karton 250*150*150 EB500', 'mat_id': 208, 'unit': 'szt', 'cost': 25.00, 'pack_ratio': 20.0},
    '0209': {'name': 'karton 300*200*190 EB600', 'mat_id': 209, 'unit': 'szt', 'cost': 42.20, 'pack_ratio': 20.0},
}

# Mapowanie nazw uzywanych w WMS na indeksy Ewa
WMS_TO_EWA_MAP = {
    # Surowce
    'Woda demineralizowana': '0215',
    'Kwas taninowy (Tannic Acid)': '0205',
    'Rozcieńczalnik Rustec': '0204',
    'Krzemionka matująca (np. OK 412)': '0202',
    'Płynny Polimer': '0214',
    'Dispelair': '0201',
    # Opakowania
    'Opakowanie puste - Butelka 1L': '0213',
    'BUTELKA 1L KAS  CZARNA': '0213',
    'Opakowanie puste - Kanister 5L': '0212',
    'KANISTER 5L N   CZARNY': '0212',
    'NAKRĘTKA 38 CZERWONA': '0211',
    'Korek z plombą 1L': '0211',
    'Naklejki Rustec': '0217',
    # Wyroby gotowe
    'RUSTEC - Butelka 1L': '0203',
    'Rustec polimerowy konwerter rdzy 1litr': '0203',
    'RUSTEC - Kanister 5L': '0216',
    'Rustec polimerowy konwerter rdzy 5L': '0216',
    # Kartony
    'karton 250*150*100 B320': '0206',
    'karton 300*200*140 EB600': '0207',
    'karton 250*150*150 EB500': '0208',
    'karton 300*200*190 EB600': '0209',
    'Wysyłka': '0145',
}

def is_cloud_mode():
    """Zwraca True jesli srodowisko dziala w chmurze (brak lokalnego Paradox 7.X na tej maszynie)."""
    return (os.name != 'nt') or (not os.path.exists(PS1_BRIDGE)) or (not os.path.exists(POWERSHELL_32)) or (not os.path.exists(EWA_BASE_DIR))

def get_ewa_year_dir():
    """Zwraca sciezke do katalogu biezacego roku w Ewa."""
    if not os.path.exists(EWA_BASE_DIR):
        return None
    year_dirs = [d for d in os.listdir(EWA_BASE_DIR) if d.isdigit() and os.path.isdir(os.path.join(EWA_BASE_DIR, d))]
    year_dir = sorted(year_dirs)[-1] if year_dirs else '2026'
    return os.path.join(EWA_BASE_DIR, year_dir)

def execute_bridge(action, items, operator='WMS Rustec', db_path=None):
    """
    Wywoluje natywny most PowerShell ADODB w celu zapisu dokumentu w Ewa (gdy dziala lokalnie na PC z Ewa)
    lub dodaje zadanie do bezpiecznej kolejki EwaSyncQueue (gdy dziala w chmurze 24/7 na Render/VPS).
    """
    if not items:
        return {'success': False, 'error': 'Brak pozycji do wprowadzenia.'}

    # Jesli jestesmy w chmurze lub brak srodowiska Paradox 7.X na tej maszynie:
    if is_cloud_mode():
        try:
            from client_app import enqueue_ewa_task
            q_res = enqueue_ewa_task(action, items, operator=operator)
            if q_res.get('success'):
                logger.info(f"[EWA CLOUD QUEUE] Zadanie {action} zakolejkowane dla Ewy (UUID: {q_res.get('uuid')})")
                return {
                    'success': True,
                    'queued': True,
                    'status': 'PENDING',
                    'cnr': 'Oczekuje na Ewa (komputer biurowy)',
                    'id': q_res.get('task_id'),
                    'uuid': q_res.get('uuid'),
                    'message': 'Zadanie dodane do kolejki synchronizacji z programem Ewa.'
                }
            else:
                return q_res
        except Exception as e_queue:
            logger.error(f"Blad dodawania do kolejki Ewa: {e_queue}")
            return {'success': False, 'error': f"Blad kolejkowania Ewa: {e_queue}"}

    # Dzialanie lokalne na komputerze z zainstalowanym Streamsoft Ewa:
    if not db_path:
        db_path = get_ewa_year_dir()

    if not items:
        return {'success': False, 'error': 'Brak pozycji do wprowadzenia.'}

    # Przygotowanie pliku tymczasowego JSON
    tmp_fd, tmp_path = tempfile.mkstemp(prefix='ewa_tx_', suffix='.json')
    try:
        with os.fdopen(tmp_fd, 'w', encoding='utf-8') as f:
            json.dump(items, f, ensure_ascii=False)

        cmd = [
            POWERSHELL_32,
            "-NoProfile",
            "-ExecutionPolicy", "Bypass",
            "-File", PS1_BRIDGE,
            "-Action", action,
            "-DbPath", db_path,
            "-ItemsFile", tmp_path,
            "-Operator", operator
        ]

        res = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        stdout = res.stdout.strip()

        # Znajdz fragment JSON w stdout (od pierwszego '{' do ostatniego '}')
        s_idx = stdout.find('{')
        e_idx = stdout.rfind('}')
        if s_idx != -1 and e_idx != -1:
            json_str = stdout[s_idx:e_idx+1]
            data = json.loads(json_str)
            return data
        else:
            return {'success': False, 'error': f'Nieoczekiwana odpowiedz mostu: {stdout}', 'stderr': res.stderr}

    except Exception as e:
        logger.error(f"Blad wykonania ewa_bridge: {e}")
        return {'success': False, 'error': str(e)}
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except:
                pass


def auto_create_pw_for_bottling(bottled_dict, operator='WMS Rustec'):
    """
    Tworzy dokument PW w Ewa dla rozlanych wyrobow gotowych (1L, 5L).
    bottled_dict: np. {'1L': 10, '5L': 5}
    """
    items = []

    # 1L
    qty_1l = int(bottled_dict.get('1L', 0) or bottled_dict.get('0203', 0) or 0)
    if qty_1l > 0:
        c = EWA_CATALOG['0203']
        items.append({
            'index': '0203',
            'name': c['name'],
            'mat_id': c['mat_id'],
            'qty': float(qty_1l),
            'cost': c['cost'],
            'unit': c['unit']
        })

    # 5L
    qty_5l = int(bottled_dict.get('5L', 0) or bottled_dict.get('0216', 0) or 0)
    if qty_5l > 0:
        c = EWA_CATALOG['0216']
        items.append({
            'index': '0216',
            'name': c['name'],
            'mat_id': c['mat_id'],
            'qty': float(qty_5l),
            'cost': c['cost'],
            'unit': c['unit']
        })

    if not items:
        return {'success': True, 'msg': 'Brak pozycji rozlewu podlegajacych PW w Ewa.'}

    return execute_bridge('CREATE_PW', items, operator=operator)


def auto_create_rw_for_packaging(bottled_dict, operator='WMS Rustec'):
    """
    Tworzy dokument RW w Ewa dla zuzytych opakowan (butelki, kanistry, nakretki, naklejki).
    bottled_dict: np. {'1L': 10, '5L': 5}
    """
    qty_1l = int(bottled_dict.get('1L', 0) or bottled_dict.get('0203', 0) or 0)
    qty_5l = int(bottled_dict.get('5L', 0) or bottled_dict.get('0216', 0) or 0)

    items = []

    # Butelki 1L (0213)
    if qty_1l > 0:
        c = EWA_CATALOG['0213']
        items.append({
            'index': '0213',
            'name': c['name'],
            'mat_id': c['mat_id'],
            'qty': float(qty_1l),
            'cost': c['cost'],
            'unit': c['unit']
        })

    # Kanistry 5L (0212)
    if qty_5l > 0:
        c = EWA_CATALOG['0212']
        items.append({
            'index': '0212',
            'name': c['name'],
            'mat_id': c['mat_id'],
            'qty': float(qty_5l),
            'cost': c['cost'],
            'unit': c['unit']
        })

    # Nakretki (0211) - 1 szt na kazda butelke 1L oraz kazdy kanister 5L
    total_caps = qty_1l + qty_5l
    if total_caps > 0:
        c = EWA_CATALOG['0211']
        items.append({
            'index': '0211',
            'name': c['name'],
            'mat_id': c['mat_id'],
            'qty': float(total_caps),
            'cost': c['cost'],
            'unit': c['unit']
        })

    # Naklejki (0217) - 1 szt na kazde opakowanie
    total_labels = qty_1l + qty_5l
    if total_labels > 0:
        c = EWA_CATALOG['0217']
        items.append({
            'index': '0217',
            'name': c['name'],
            'mat_id': c['mat_id'],
            'qty': float(total_labels),
            'cost': c['cost'],
            'unit': c['unit']
        })

    if not items:
        return {'success': True, 'msg': 'Brak opakowan do rozchodu.'}

    return execute_bridge('CREATE_RW', items, operator=operator)


def auto_create_rw_for_batch(raw_materials_dict, operator='WMS Rustec'):
    """
    Tworzy dokument RW w Ewa zdejmujacy surowce uzyte podczas nowej szarzy.
    raw_materials_dict: slownik { 'Nazwa surowca': ilosc_kg } lub { '0215': 54.0, ... }
    """
    items = []
    for mat_name, qty_kg in raw_materials_dict.items():
        qty_kg = float(qty_kg or 0.0)
        if qty_kg <= 0:
            continue

        idx = WMS_TO_EWA_MAP.get(mat_name, mat_name)
        if idx in EWA_CATALOG:
            c = EWA_CATALOG[idx]
            items.append({
                'index': idx,
                'name': c['name'],
                'mat_id': c['mat_id'],
                'qty': round(qty_kg, 3),
                'cost': c['cost'],
                'unit': c['unit']
            })

    if not items:
        return {'success': True, 'msg': 'Brak surowcow do rozchodu w Ewa.'}

    return execute_bridge('CREATE_RW', items, operator=operator)


def auto_create_sale_document(order, operator='WMS Rustec', selected_carton_idx=None, custom_shipping_cost=None):
    """
    Tworzy dokument sprzedazy w Ewa (FAS jesli firma z NIP, PARN jesli osoba prywatna)
    oraz powiazany RW na uzyty karton wysylkowy z uwzglednieniem wielkosci pakietu.

    Regula 600 zl netto:
    - jesli suma netto zamawianych towarow >= 600.00 zl -> wysylka jest darmowa (na nasz koszt, 0 zl).
    - jesli suma netto zamawianych towarow < 600.00 zl -> do dokumentu dopisywana jest usluga 0145 (Wysylka).
    """
    # 1. Odczytaj pozycje zamowienia
    order_items = getattr(order, 'parsed_items', [])
    if not order_items:
        return {'success': False, 'error': 'Brak pozycji w zamówieniu.'}

    # 2. Mapuj towary na indeksy Ewa i oblicz sume netto towarow
    sale_items = []
    goods_netto_total = 0.0

    for it in order_items:
        name = str(it.get('name', '')).strip()
        qty = float(it.get('qty', it.get('quantity', 1)) or 1)
        if qty <= 0:
            continue

        idx = WMS_TO_EWA_MAP.get(name)
        if not idx:
            # Fallback po slowach kluczowych
            name_low = name.lower()
            if '5l' in name_low or '5 l' in name_low:
                idx = '0216'
            elif '1l' in name_low or '1 l' in name_low or 'butelka' in name_low:
                idx = '0203'

        if idx and idx in EWA_CATALOG:
            c = EWA_CATALOG[idx]
            price_net = float(it.get('price_net', it.get('price', c.get('price_net', 100.0))) or c.get('price_net', 100.0))
            line_net = round(qty * price_net, 2)
            goods_netto_total += line_net

            sale_items.append({
                'index': idx,
                'name': c['name'],
                'mat_id': c['mat_id'],
                'unit': c.get('unit', 'szt'),
                'qty': qty,
                'price_net': price_net,
                'cost': c.get('cost', price_net)
            })

    if not sale_items:
        return {'success': False, 'error': 'Żaden z towarów w zamówieniu nie pasuje do kartoteki Ewy.'}

    # 3. Sprawdz dane klienta i NIP (FAS vs PARN)
    clean_nip = re.sub(r'\D', '', getattr(order, 'nip', '') or '')
    doc_type = 'FAS' if len(clean_nip) >= 10 else 'PARN'

    recipient = getattr(order, 'recipient_name', '') or getattr(order, 'client_name', '') or 'Klient'
    company = getattr(order, 'company_name', '') or ''
    cust_name = company if company else recipient

    customer_info = {
        'nip': clean_nip,
        'name': cust_name,
        'street': getattr(order, 'address', '') or '',
        'city': getattr(order, 'city', '') or 'Płock',
        'postal_code': getattr(order, 'postal_code', '') or ''
    }

    # 4. Regula 600 zl netto dla wysylki
    # >= 600 zl netto: wysylka po naszej stronie (darmowa)
    # < 600 zl netto: wysylka doliczana
    is_shipping_free = (goods_netto_total >= 600.00)
    shipping_cost = float(custom_shipping_cost if custom_shipping_cost is not None else 15.45)

    # 5. Wybor kartonu wysylkowego (InPost gabaryt A/B/C)
    carton_obj = None
    if not selected_carton_idx:
        try:
            packages = getattr(order, 'calculated_packages', [])
            if packages:
                sz = packages[0].get('size_code', 'B')
                if sz == 'C':
                    selected_carton_idx = '0209'  # karton 300*200*190 EB600
                elif sz == 'B':
                    selected_carton_idx = '0208'  # karton 250*150*150 EB500
                else:
                    selected_carton_idx = '0206'  # karton 250*150*100 B320
            else:
                selected_carton_idx = '0206'
        except:
            selected_carton_idx = '0206'

    if selected_carton_idx and selected_carton_idx in EWA_CATALOG:
        c_info = EWA_CATALOG[selected_carton_idx]
        pack_ratio = float(c_info.get('pack_ratio', 20.0))
        phys_qty = 1.0  # standardowo 1 karton na paczke
        carton_obj = {
            'index': selected_carton_idx,
            'name': c_info['name'],
            'mat_id': c_info['mat_id'],
            'cost': c_info['cost'],
            'physical_qty': phys_qty,
            'pack_ratio': pack_ratio,
            'ewa_qty': round(phys_qty / pack_ratio, 4)
        }

    # 6. Przygotuj pelny ladunek transakcyjny
    payload = {
        'doc_type': doc_type,
        'customer': customer_info,
        'items': sale_items,
        'net_goods_total': round(goods_netto_total, 2),
        'include_shipping': (not is_shipping_free),
        'shipping_cost_net': shipping_cost,
        'carton': carton_obj
    }

    # 7. Wywolaj ewa_bridge
    return execute_bridge('CREATE_SALE_DOC', payload, operator=operator)


def get_ewa_stock_summary():
    """
    Odczytuje aktualne stany ze wszystkich dokumentow w programie Ewa.
    Zwraca slownik { '0216': 13.0, '0203': 15.0, ... }
    W trybie chmurowym zwraca pusty slownik (stan pobierany jest z bazy WMS zsynchronizowanej przez agenta).
    """
    if is_cloud_mode():
        return {}

    try:
        from pypxlib import Table
    except ImportError:
        return {}

    year_dir = get_ewa_year_dir()
    if not year_dir:
        return {}
    ndok_path = os.path.join(year_dir, 'NDOK.DB')
    pdok_path = os.path.join(year_dir, 'PDOK.DB')

    if not os.path.exists(ndok_path) or not os.path.exists(pdok_path):
        return {}

    with Table(ndok_path, encoding='cp852') as tbl_ndok:
        headers = {r['ID']: {'dir': r['DEF_KIERUNEK'], 'cancel': bool(r['Anulowany'])} for r in tbl_ndok}

    stock = {}
    with Table(pdok_path, encoding='cp852') as tbl_pdok:
        for r in tbl_pdok:
            h = headers.get(r['NAGL_ID'])
            if not h or h['cancel']:
                continue
            idx = str(r['MAT_IndexMat'] or '').strip()
            if not idx:
                continue
            qty = float(r['Ilosc'] or 0.0)
            if idx not in stock:
                stock[idx] = 0.0
            if h['dir'] == '+':
                stock[idx] += qty
            elif h['dir'] == '-':
                stock[idx] -= qty

    return stock
