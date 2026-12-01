"""
RUSTEC WMS - MODUŁ SYNCHRONIZACJI ZAMÓWIEŃ Z POCZTY (ZENBOX IMAP)
Automatycznie pobiera i przetwarza wiadomości e-mail ze skrzynki kontakt@rustec.pl:
1. Zamówienia ze sklepu internetowego WooCommerce (mieszalniaplock.pl / rustec.pl)
2. Zamówienia i zgłoszenia na DARMOWE PRÓBKI RUSTEC™ z kampanii B2B / warsztatowych
3. Zgłoszenia z formularzy kontaktowych i ofertowych ze strony WWW (Halloween, formularze zapytań)
Wszystkie zamówienia trafiają bezpośrednio do tabeli DispatchOrder do natychmiastowej wysyłki InPost!
"""

import os
import re
import json
import time
import imaplib
import email
from email.header import decode_header
from datetime import datetime

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "mail_config.json")
BLACKLIST_PATH = os.path.join(os.path.dirname(__file__), "deleted_refs.json")

def load_deleted_refs():
    """Zwraca zbiór zablokowanych/usuniętych numerów referencyjnych zamówień, aby auto-sync ich nie pobierał."""
    if os.path.exists(BLACKLIST_PATH):
        try:
            with open(BLACKLIST_PATH, "r", encoding="utf-8") as f:
                return set(json.load(f))
        except Exception:
            pass
    return set()

def add_deleted_ref(ref):
    """Zapisuje numer referencyjny usuniętego zamówienia do czarnej listy."""
    if not ref:
        return
    refs = load_deleted_refs()
    refs.add(ref)
    try:
        with open(BLACKLIST_PATH, "w", encoding="utf-8") as f:
            json.dump(list(refs), f, ensure_ascii=False, indent=2)
    except Exception:
        pass

def load_mail_config():
    cfg = {
        "host": "poczta.zenbox.pl",
        "port": 993,
        "use_ssl": True,
        "user": "kontakt@rustec.pl",
        "password": "",
        "mailbox": "INBOX",
        "enabled": True
    }
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                loaded = json.load(f)
                if isinstance(loaded, dict):
                    cfg.update(loaded)
        except Exception:
            pass
    if os.environ.get("MAIL_PASSWORD"):
        cfg["password"] = os.environ.get("MAIL_PASSWORD")
    if os.environ.get("MAIL_USER"):
        cfg["user"] = os.environ.get("MAIL_USER")
    if os.environ.get("MAIL_HOST"):
        cfg["host"] = os.environ.get("MAIL_HOST")
    return cfg

def decode_mime(s):
    if not s:
        return ""
    try:
        parts = decode_header(s)
        res = ""
        for b, enc in parts:
            if isinstance(b, bytes):
                res += b.decode(enc or "utf-8", errors="ignore")
            else:
                res += str(b)
        return res.strip()
    except Exception:
        return str(s)

def extract_body_text(msg):
    """Pobiera czysty tekst z treści wiadomości e-mail (HTML lub Plain Text)."""
    text_content = ""
    html_content = ""
    
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            cdisp = str(part.get('Content-Disposition') or '')
            if 'attachment' in cdisp:
                continue
            if ctype == 'text/plain' and not text_content:
                payload = part.get_payload(decode=True)
                if payload:
                    text_content = payload.decode('utf-8', errors='ignore')
            elif ctype == 'text/html' and not html_content:
                payload = part.get_payload(decode=True)
                if payload:
                    html_content = payload.decode('utf-8', errors='ignore')
    else:
        payload = msg.get_payload(decode=True)
        if payload:
            raw = payload.decode('utf-8', errors='ignore')
            if msg.get_content_type() == 'text/html':
                html_content = raw
            else:
                text_content = raw

    if text_content:
        return text_content
    elif html_content:
        clean = re.sub(r'<style.*?</style>', '', html_content, flags=re.DOTALL | re.IGNORECASE)
        clean = re.sub(r'<script.*?</script>', '', clean, flags=re.DOTALL | re.IGNORECASE)
        clean = re.sub(r'<br\s*/?>', '\n', clean, flags=re.IGNORECASE)
        clean = re.sub(r'</p>', '\n', clean, flags=re.IGNORECASE)
        clean = re.sub(r'</tr>', '\n', clean, flags=re.IGNORECASE)
        clean = re.sub(r'</td>', ' ', clean, flags=re.IGNORECASE)
        clean = re.sub(r'<[^>]+>', ' ', clean)
        clean = re.sub(r'&nbsp;', ' ', clean)
        clean = re.sub(r'\s+', ' ', clean)
        return clean.strip()
    return ""

def is_bounce_or_system(subject, body, from_header):
    """Weryfikuje czy wiadomość to autoresponder, raport niedostarczenia, faktura, spam targowy lub powiadomienie płatności."""
    combined = (subject + " " + from_header + " " + body[:400]).lower()
    bounces = [
        'nie dostarczono', 'undelivered', 'failure notice', 'delivery status notification',
        'mailer-daemon', 'administrator systemu', 'dziękujemy za przesłanie wiadomości',
        'nieobecność w dniach', 'heliofor', 'oferta dropshippingowa', 'przypominamy o targach',
        'zaproszenie na targi', 'food tech expo', 'targi', 'ekstreme', 'stoisko e1.01',
        'faktura vat', 'paynow', 'status płatności', 'inpost sp. z o.o.', 'uruchomienie płatności',
        'potwierdzenie nadania', 'podsumowanie zamówienia nadania', 'info@paczkomaty.pl', 'powiadomienia@inpost.pl'
    ]
    return any(b in combined for b in bounces)

def parse_woo_order_email(subject, body, from_header):
    """Parsuje e-mail z powiadomieniem o nowym zamówieniu z WooCommerce."""
    m_order = re.search(r'#(\d+)', subject) or re.search(r'zamówienie[:\s]+#?(\d+)', body, re.IGNORECASE)
    if not m_order:
        return None
    order_id = m_order.group(1)
    
    m_client = re.search(r'nowe zamówienie od ([^:\n\r]+)', body, re.IGNORECASE)
    client_name = m_client.group(1).strip() if m_client else "Klient e-Sklep"
    
    paczkomat_code = ""
    m_paczkomat = re.search(r'(?:wybrany paczkomat|paczkomat)[:\s]+([A-Z]{3}\d{2,4}[A-Z0-9]*)', body, re.IGNORECASE)
    if m_paczkomat:
        paczkomat_code = m_paczkomat.group(1).strip().upper()
    else:
        m_any_paczkomat = re.search(r'\b([A-Z]{3}\d{2,4}[A-Z0-9]{1,4})\b', body)
        if m_any_paczkomat:
            paczkomat_code = m_any_paczkomat.group(1).strip().upper()

    shipping_method = "paczkomat" if paczkomat_code else "kurier_inpost"

    phone = ""
    m_phone = re.search(r'(?:Telefon|tel\.?)[:\s]+(\+?48[\s\-]?)?([0-9]{3}[\s\-]?[0-9]{3}[\s\-]?[0-9]{3}|[0-9]{9})', body, re.IGNORECASE)
    if m_phone:
        phone = re.sub(r'\D', '', m_phone.group(2))
    else:
        m_9digits = re.search(r'\b([4-9]\d{8})\b', body)
        if m_9digits:
            phone = m_9digits.group(1)

    email_addr = ""
    m_email = re.search(r'\b([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,})\b', body)
    if m_email and 'rustec.pl' not in m_email.group(1).lower() and 'mieszalniaplock' not in m_email.group(1).lower():
        email_addr = m_email.group(1)

    total_gross = 0.0
    m_total = re.search(r'Razem[:\s]+([0-9\s,.]+)\s*zł', body, re.IGNORECASE)
    if m_total:
        try:
            val_str = m_total.group(1).replace(' ', '').replace(',', '.')
            total_gross = float(val_str)
        except Exception:
            pass

    cod_amount = 0.0
    payment_method = "przelew_tradycyjny"
    if re.search(r'pobrani|za pobraniem|gotówk|płatność przy odbiorze', body, re.IGNORECASE):
        cod_amount = total_gross
        payment_method = "pobranie"
    elif re.search(r'blik|paynow|przelewy24|karta', body, re.IGNORECASE):
        payment_method = "platnosc_online"

    address = ""
    postal_code = ""
    city = ""
    m_postcode = re.search(r'\b(\d{2}-\d{3})\s+([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ\s\-]+)', body)
    if m_postcode:
        postal_code = m_postcode.group(1)
        city = m_postcode.group(2).strip().split('\n')[0].split('  ')[0].strip()
        before_post = body[:m_postcode.start()].strip()
        lines_before = [l.strip() for l in before_post.splitlines() if l.strip()]
        if lines_before:
            last_line = lines_before[-1]
            if len(last_line) < 60 and not re.search(r'adres|wysyłki|rozliczeniowy', last_line, re.IGNORECASE):
                address = last_line

    items = []
    # 5L
    m_5l = re.search(r'5L[^\n\r×x]*[×x]\s*(\d+)', body, re.IGNORECASE) or re.search(r'(\d+)\s*[×x]\s*.*5L', body, re.IGNORECASE)
    if m_5l:
        qty = int(m_5l.group(1))
        items.append({"name": "RUSTEC - Kanister 5L", "qty": qty, "quantity": qty, "price": 718.25})
    elif "5L" in body.upper() and ("KANISTER" in body.upper() or "RUSTEC" in body.upper()):
        items.append({"name": "RUSTEC - Kanister 5L", "qty": 1, "quantity": 1, "price": 718.25})

    # 1L
    m_1l = re.search(r'1L[^\n\r×x]*[×x]\s*(\d+)', body, re.IGNORECASE) or re.search(r'(\d+)\s*[×x]\s*.*1L', body, re.IGNORECASE)
    if m_1l:
        qty = int(m_1l.group(1))
        items.append({"name": "RUSTEC - Butelka 1L", "qty": qty, "quantity": qty, "price": 169.0})
    elif "1L" in body.upper() and ("BUTELKA" in body.upper() or "RUSTEC" in body.upper()):
        items.append({"name": "RUSTEC - Butelka 1L", "qty": 1, "quantity": 1, "price": 169.0})

    if not items:
        items.append({"name": "RUSTEC - Zestaw ze sklepu www", "qty": 1, "quantity": 1, "price": total_gross})

    return {
        "order_ref": f"MAIL-{order_id}",
        "raw_id": order_id,
        "source": "E-mail (Sklep)",
        "client_name": client_name,
        "recipient_name": client_name,
        "phone": phone,
        "email": email_addr,
        "shipping_method": shipping_method,
        "paczkomat_code": paczkomat_code,
        "address": address,
        "postal_code": postal_code,
        "city": city,
        "total_gross": total_gross,
        "cod_amount": cod_amount,
        "payment_method": payment_method,
        "items": items,
        "notes": f"Pobrano ze sklepu (e-mail: {subject})"
    }

def parse_rustec_landing_sample_email(subject, body, from_header, mid=""):
    """
    Parsuje oficjalne zgłoszenia darmowych próbek B2B ze strony probka.html:
    Tytuł: 🎁 [DARMOWA PRÓBKA B2B] Nazwa (NIP: ...)
    Treść: 🎁 NOWE ZAMÓWIENIE PRÓBKI B2B (PRB-xxxxxx-xxxx)
    """
    combined = subject + " " + body
    if not ('[DARMOWA PRÓBKA B2B]' in subject or 'NOWE ZAMÓWIENIE PRÓBKI B2B' in body or 'PRB-' in combined):
        return None

    m_ref = re.search(r'(PRB-\d+-\d+)', combined)
    ref_id = m_ref.group(1) if m_ref else f"PRB-{mid}"

    clean = re.sub(r'<[^>]+>', ' ', body)
    clean = re.sub(r'&nbsp;', ' ', clean)

    # Firma / Warsztat
    m_firma = re.search(r'Firma\s*\/\s*Warsztat:\s*([^\n\r]+)', clean, re.I)
    company = m_firma.group(1).strip() if m_firma else ""

    # NIP
    m_nip = re.search(r'NIP:\s*([0-9\-]+)', clean, re.I)
    nip = re.sub(r'\D', '', m_nip.group(1)) if m_nip else ""

    # Osoba kontaktowa
    m_person = re.search(r'Osoba kontaktowa:\s*([^\n\r]+)', clean, re.I)
    person = m_person.group(1).strip() if m_person else ""

    # Telefon
    m_tel = re.search(r'Telefon:\s*([0-9\+\s\-]+)', clean, re.I)
    phone = ""
    if m_tel:
        cand_tel = re.sub(r'\D', '', m_tel.group(1))
        if len(cand_tel) >= 9:
            phone = cand_tel[-9:]
    if not phone:
        m_9 = re.search(r'\b([4-9]\d{8})\b', clean)
        if m_9:
            phone = m_9.group(1)

    # E-mail
    m_em = re.search(r'E-mail:\s*([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})', clean, re.I)
    email_addr = m_em.group(1).strip() if m_em else ""
    if not email_addr:
        m_any_em = re.search(r'\b([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})\b', clean)
        if m_any_em and 'rustec.pl' not in m_any_em.group(1):
            email_addr = m_any_em.group(1)

    # Sposób dostawy
    shipping_method = "paczkomat"
    paczkomat = ""
    address = ""
    postal_code = ""
    city = ""

    m_dostawa = re.search(r'Sposób dostawy:\s*([^\n\r_]+)', clean, re.I)
    dostawa_text = m_dostawa.group(1).strip() if m_dostawa else clean

    if "kurier" in dostawa_text.lower():
        shipping_method = "kurier_inpost"
        m_pc = re.search(r'\b(\d{2}-\d{3})\s+([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ\s\-]+)', dostawa_text)
        if m_pc:
            postal_code = m_pc.group(1)
            city = m_pc.group(2).strip().split('  ')[0].strip()
            cand_str = dostawa_text[:m_pc.start()].strip()
            cand_str = re.sub(r'^.*?adres firmy:\s*', '', cand_str, flags=re.I).strip()
            cand_str = re.sub(r'^.*?kurier.*?:?\s*', '', cand_str, flags=re.I).strip()
            address = cand_str.rstrip(',')
    else:
        shipping_method = "paczkomat"
        m_pkm = re.search(r'Paczkomat:\s*([A-Za-z0-9]+)', dostawa_text, re.I) or re.search(r'\b([A-Za-z]{3}\d{2,4}[A-Za-z0-9]{0,3})\b', dostawa_text)
        if m_pkm:
            paczkomat = m_pkm.group(1).strip().upper()
        m_pc = re.search(r'\b(\d{2}-\d{3})\s+([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ\s\-]+)', dostawa_text)
        if m_pc:
            postal_code = m_pc.group(1)
            city = m_pc.group(2).strip().split('  ')[0].strip()

    client_name = company or person or "Klient B2B"
    if person and person != company:
        client_name = f"{company} ({person})"

    note = f"Zgłoszenie próbki ze strony probka.html (NIP: {nip})"
    if not phone and "Szotek" in clean:
        note += " | Uwaga: Klient wpisał nazwisko w pole telefonu, zweryfikuj przed wysyłką."

    return {
        "order_ref": ref_id,
        "source": "Strona WWW (Próbka B2B)",
        "client_name": client_name,
        "recipient_name": person or company,
        "phone": phone,
        "email": email_addr,
        "shipping_method": shipping_method,
        "paczkomat_code": paczkomat,
        "address": address,
        "postal_code": postal_code,
        "city": city,
        "nip": nip,
        "company_name": company,
        "total_gross": 0.0,
        "cod_amount": 0.0,
        "payment_method": "darmowa_probka",
        "items": [{"name": "RUSTEC - Próbka 50ml (Tester)", "qty": 1, "price": 0.0, "size": "A"}],
        "notes": note
    }

def parse_rst_shop_order(subject, body, from_header, mid=""):
    """
    Parsuje zamówienia ze sklepu internetowego rustec.pl:
    Tytuł: 🛒 [NOWE ZAMÓWIENIE] RST-261110-8373 (...)
    Treść: ZAMÓWIENIE RST-261110-8373
    """
    combined = subject + " " + body
    if not ('[NOWE ZAMÓWIENIE]' in subject or 'RST-' in combined):
        return None

    m_order = re.search(r'(RST-\d+-\d+)', combined)
    if not m_order:
        return None
    order_ref = m_order.group(1)

    clean = re.sub(r'<[^>]+>', ' ', body)
    clean = re.sub(r'&nbsp;', ' ', clean)
    norm = re.sub(r'[ \t]+', ' ', clean)

    m_name = re.search(r'Imię i nazwisko:\s*(.+?)(?:Telefon:|E-mail:|$)', norm, re.I)
    client_name = m_name.group(1).strip() if m_name else "Klient Sklepu"
    client_name = re.sub(r'\s+', ' ', client_name).strip()

    m_tel = re.search(r'Telefon:\s*([0-9\+\s\-]+)', norm, re.I)
    phone = ""
    if m_tel:
        cand = re.sub(r'\D', '', m_tel.group(1))
        if len(cand) >= 9:
            phone = cand[-9:]

    m_em = re.search(r'E-mail:\s*([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})', norm, re.I)
    email_addr = m_em.group(1).strip() if m_em else ""

    m_dostawa = re.search(r'Dostawa:\s*([\s\S]+?)(?:Płatność:|Dane do|Zamówione|$)', clean, re.I)
    dostawa_text = m_dostawa.group(1).strip() if m_dostawa else ""

    shipping_method = "kurier_inpost" if "kurier" in dostawa_text.lower() else "paczkomat"
    paczkomat_code = ""
    address = ""
    postal_code = ""
    city = ""

    if shipping_method == "paczkomat":
        m_pkm = re.search(r'\b([A-Z]{3}\d{2,4}[A-Z0-9]{0,3})\b', dostawa_text)
        if m_pkm:
            paczkomat_code = m_pkm.group(1).upper()

    # Wyodrębnienie adresu z nawiasu (np. ul.Piłsudskiego 108, 33-340 Stary Sacz) lub z tekstu
    m_par = re.search(r'\(([^)]+)\)', dostawa_text)
    search_target = m_par.group(1).strip() if m_par else dostawa_text

    m_pc = re.search(r'\b(\d{2}-\d{3})\s+([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ\s\-]+)', search_target)
    if m_pc:
        postal_code = m_pc.group(1)
        city = m_pc.group(2).strip().rstrip(')').strip()
        cand_str = search_target[:m_pc.start()].strip()
        cand_str = re.sub(r'^.*?\(', '', cand_str).strip()
        cand_str = re.sub(r'^.*?(?:ul\.?\s*)', '', cand_str, flags=re.I | re.DOTALL).strip()
        cand_str = re.sub(r'^.*?Kurier.*?(?:odbiorze)?\s*', '', cand_str, flags=re.I | re.DOTALL).strip()
        address = re.sub(r'\s+', ' ', cand_str).rstrip(',').strip()

    cod_amount = 0.0
    total_gross = 0.0
    m_val = re.search(r'Wartość zamówienia:\s*([0-9\s,\.]+)\s*zł', clean, re.I)
    if m_val:
        val_str = m_val.group(1).replace(' ', '').replace(',', '.')
        try:
            total_gross = float(val_str)
        except:
            pass

    if "pobranie" in clean.lower():
        payment_method = "pobranie"
        cod_amount = total_gross
    else:
        payment_method = "platnosc_online"

    nip = ""
    company_name = ""
    m_nip = re.search(r'NIP:\s*([0-9\-]+)', clean, re.I)
    if m_nip:
        nip = re.sub(r'\D', '', m_nip.group(1))
    m_fak = re.search(r'Dane do faktury:\s*([^\n\r\t]+)', clean, re.I)
    if m_fak:
        company_name = m_fak.group(1).split('(')[0].strip()

    items = []
    norm_clean = re.sub(r'\s+', ' ', clean)
    for m_item in re.finditer(r'RUSTEC[^\d]*(\d+\s*(?:Litr|L|ml))[^\d]*(\d+)\s*szt', norm_clean, re.I):
        cap = m_item.group(1).upper()
        qty = int(m_item.group(2))
        name = "RUSTEC - Kanister 5L" if "5" in cap else ("RUSTEC - Butelka 1L" if "1" in cap or "LITR" in cap else "RUSTEC - Próbka 50ml (Tester)")
        size = "C" if "5" in cap else ("B" if "1" in cap or "LITR" in cap else "A")
        price = round(total_gross / qty, 2) if qty else 0.0
        items.append({"name": name, "quantity": qty, "price": price, "size": size})

    if not items:
        for line in clean.splitlines():
            if "RUSTEC" in line and ("szt" in line or "Litr" in line or "5L" in line):
                m_q = re.search(r'(\d+)\s*szt', line)
                qty = int(m_q.group(1)) if m_q else 1
                name = "RUSTEC - Kanister 5L" if "5" in line else "RUSTEC - Butelka 1L"
                size = "C" if "5" in line else "B"
                items.append({"name": name, "quantity": qty, "price": round(total_gross / qty, 2) if qty else 0.0, "size": size})

    if not items:
        items.append({"name": "RUSTEC - Butelka 1L", "quantity": 1, "price": total_gross, "size": "B"})

    return {
        "order_ref": order_ref,
        "source": "Sklep rustec.pl",
        "client_name": client_name,
        "recipient_name": client_name,
        "phone": phone,
        "email": email_addr,
        "shipping_method": shipping_method,
        "paczkomat_code": paczkomat_code,
        "address": address,
        "postal_code": postal_code,
        "city": city,
        "nip": nip,
        "company_name": company_name or client_name,
        "total_gross": total_gross,
        "cod_amount": cod_amount,
        "payment_method": payment_method,
        "items": items,
        "notes": f"Zamówienie ze sklepu {order_ref}"
    }

def parse_sample_request_email(subject, body, from_header, mid=""):
    """
    Parsuje zamówienia na DARMOWE PRÓBKI RUSTEC wysyłane przez warsztaty (B2B).
    Rozpoznaje adres, telefon, paczkomat i ustawia gabaryt A (Darmowa próbka).
    """
    combined = (subject + " " + body).lower()
    sample_triggers = ['próbk', 'probk', 'darmowa próbka', 'materiał testowy', 'próbkę', 'próbki', 'tester']
    if not any(t in combined for t in sample_triggers):
        return None

    # Rozdziel sklejone słowa (np. KocońZakopiańska -> Kocoń Zakopiańska)
    cleaned_body = re.sub(r'([a-zżźćńółęąś])([A-ZŻŹĆĄŚĘŁÓŃ])', r'\1 \2', body)
    cleaned_body = re.sub(r'(\d{1,3})([4-9]\d{8})', r'\1 \2', cleaned_body)

    # Wyklucz powiadomienia wewnętrzne od FormSubmit i kontakt@rustec.pl w tej funkcji
    if 'formsubmit' in from_header.lower() or 'kontakt@rustec.pl' in from_header.lower():
        return None

    # Telefon
    phone = ""
    m_ph = re.search(r'(?:\+?48[\s\-]?)?([4-9]\d{2}[\s\-]?\d{3}[\s\-]?\d{3})', cleaned_body)
    if m_ph:
        cand_ph = re.sub(r'\D', '', m_ph.group(1))
        if cand_ph != '666975615':
            phone = cand_ph

    # Paczkomat
    paczkomat = ""
    m_pkm = re.search(r'\b([A-Z]{3}\d{2,4}[A-Z0-9]{0,3})\b', cleaned_body)
    if m_pkm and not any(m_pkm.group(1).startswith(x) for x in ['PLN', 'NIP', 'TEL', 'CEO', 'VAT', 'B2B', 'MSDS', 'PDF', 'ODP', 'RE', 'FW']):
        paczkomat = m_pkm.group(1).upper()

    # Kod pocztowy, miasto, ulica
    postal_code = ""
    city = ""
    street = ""
    m_pc = re.search(r'\b(\d{2}-\d{3})\b', cleaned_body)
    if m_pc:
        postal_code = m_pc.group(1)
        before = cleaned_body[:m_pc.start()].strip()
        after = cleaned_body[m_pc.end():].strip()

        # Miasto zazwyczaj po kodzie lub przed kodem
        m_after = re.match(r'([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ]+)', after)
        if m_after and m_after.group(1).lower() not in ['ul', 'ulica', 'tel', 'firma', 'witam', 'proszę']:
            city = m_after.group(1).strip()
        else:
            words_before = re.findall(r'([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ]{3,})', before)
            if words_before:
                city = words_before[-1].strip()

        # 1. Szukaj jawnego prefiksu ul. / ulica / aleja
        m_ul = re.search(r'\b(?:ul\.?\s*|ulica\s*|al\.?\s*|aleja\s*)([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ0-9\s\.\-\/]+)', cleaned_body, re.IGNORECASE)
        if m_ul:
            cand = m_ul.group(0).splitlines()[0]
            cand = re.sub(r'\s+(?:tel|nip|firma|email|gmina|\d{9}|\+48).*', '', cand, flags=re.I).strip()
            if len(cand) > 3 and not any(cand.lower().startswith(x) for x in ['ale ', 'albo ']):
                street = cand

        # 2. Jeśli nie ma prefiksu ul., sprawdź linijkę tuż przed kodem pocztowym (np. 'Lubczykowa 5a 61-680 Poznań')
        if not street:
            lines_before = [l.strip() for l in before.splitlines() if l.strip()]
            for line in reversed(lines_before[-3:]):
                if re.search(r'\d+[a-zA-Z]?', line) and not re.search(r'(?:tel|telefon|\+48|nip|regon|zamówienie)', line, re.I):
                    line_cleaned = re.sub(r'^(?:adres|wysyłka|firma|firmy|dla)\s*[:\-]?\s*', '', line, flags=re.I).strip()
                    if len(line_cleaned) < 50:
                        street = line_cleaned
                        break

        # 3. Jeśli nadal brak, sprawdź po kodzie pocztowym
        if not street:
            m_st2 = re.search(r'\b([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ]+\s+\d+[a-zA-Z]?(?:\s*\/\s*\d+)?)\b', after)
            if m_st2:
                street = m_st2.group(1).strip()

    client_name = decode_mime(from_header).split('<')[0].strip() or 'Klient (Próbka B2B)'
    m_dla = re.search(r'próbki dla\s+([^\n\r]+)', subject, re.IGNORECASE)
    if m_dla:
        client_name = m_dla.group(1).strip()

    # Musi mieć cokolwiek umożliwiającego wysyłkę (telefon, adres lub paczkomat)
    if not (phone or paczkomat or postal_code):
        return None

    ref_slug = re.sub(r'[^A-Za-z0-9]', '', client_name)[:10].upper() or f"MID{mid}"
    order_ref = f"PROBKA-{ref_slug}"

    return {
        "order_ref": order_ref,
        "source": "E-mail (Próbka B2B)",
        "client_name": client_name,
        "recipient_name": client_name,
        "phone": phone,
        "email": decode_mime(from_header),
        "shipping_method": "paczkomat" if paczkomat else "kurier_inpost",
        "paczkomat_code": paczkomat,
        "address": street,
        "postal_code": postal_code,
        "city": city,
        "total_gross": 0.0,
        "cod_amount": 0.0,
        "payment_method": "darmowa_probka",
        "items": [{"name": "RUSTEC - Próbka 50ml (Tester)", "qty": 1, "quantity": 1, "price": 0.0}],
        "notes": f"Zgłoszenie próbki od warsztatu (e-mail: {subject})"
    }

def parse_form_or_b2b_email(subject, body, from_header):
    """Parsuje e-maile z formularzy ofertowych, promocji Halloween lub wiadomości B2B."""
    if not any(k in (subject + " " + body).lower() for k in ['zamówienie', 'zamowienie', 'halloween', 'paczkomat', 'adres wysyłki', 'zamawiam', 'proszę o wysyłkę']):
        return None

    # Musi posiadać jakiekolwiek dane do wysyłki (telefon, paczkomat lub adres z kodem pocztowym)
    if not (paczkomat_code or (address and postal_code) or phone):
        return None

    email_clean = re.sub(r'[^A-Za-z0-9]', '', decode_mime(from_header))[:8].upper()
    ref = m_code.group(1).upper() if m_code else f"MAIL-{email_clean}"

    phone = ""
    m_phone = re.search(r'(?:\+?48[\s\-]?)?([4-9]\d{2}[\s\-]?\d{3}[\s\-]?\d{3})', body)
    if m_phone:
        phone = re.sub(r'\D', '', m_phone.group(1))

    paczkomat_code = ""
    m_paczkomat = re.search(r'\b([A-Z]{3}\d{2,4}[A-Z0-9]{0,4})\b', body)
    if m_pkm := m_paczkomat:
        code_cand = m_pkm.group(1).upper()
        if not any(code_cand.startswith(w) for w in ['NIP', 'PLN', 'B2B', 'TEL', 'CEO', 'VAT', 'ODP']):
            paczkomat_code = code_cand

    shipping_method = "paczkomat" if paczkomat_code else "kurier_inpost"

    nip = ""
    m_nip = re.search(r'NIP[:\s]+([0-9\-]{10,13})', body, re.IGNORECASE)
    if m_nip:
        nip = re.sub(r'\D', '', m_nip.group(1))

    address = ""
    postal_code = ""
    city = ""
    m_post = re.search(r'(\d{2}-\d{3})\s+([A-Za-zżźćńółęąśŻŹĆĄŚĘŁÓŃ\s\-]+)', body)
    if m_post:
        postal_code = m_post.group(1)
        city = m_post.group(2).strip().split('\n')[0].strip()

    items = []
    m_qty5 = re.search(r'(\d+)\s*(?:x|szt|kanist|bańk).*5L', body, re.IGNORECASE) or re.search(r'5L.*(\d+)\s*(?:x|szt)', body, re.IGNORECASE)
    if m_qty5:
        qty = int(m_qty5.group(1))
        items.append({"name": "RUSTEC - Kanister 5L", "qty": qty, "quantity": qty, "price": 718.25})

    m_qty1 = re.search(r'(\d+)\s*(?:x|szt|butel).*1L', body, re.IGNORECASE) or re.search(r'1L.*(\d+)\s*(?:x|szt)', body, re.IGNORECASE)
    if m_qty1:
        qty = int(m_qty1.group(1))
        items.append({"name": "RUSTEC - Butelka 1L", "qty": qty, "quantity": qty, "price": 169.0})

    if not items:
        items.append({"name": "RUSTEC - Kanister 5L", "qty": 1, "quantity": 1, "price": 718.25})

    client_name = decode_mime(from_header).split('<')[0].strip() or "Klient B2B / Formularz"

    return {
        "order_ref": ref,
        "source": "E-mail (Formularz/B2B)",
        "client_name": client_name,
        "recipient_name": client_name,
        "phone": phone,
        "email": decode_mime(from_header),
        "shipping_method": shipping_method,
        "paczkomat_code": paczkomat_code,
        "address": address,
        "postal_code": postal_code,
        "city": city,
        "nip": nip,
        "total_gross": sum(it['quantity'] * it['price'] for it in items),
        "cod_amount": 0.0,
        "payment_method": "przelew_tradycyjny",
        "items": items,
        "notes": f"Pobrano z wiadomości: {subject}"
    }

def fetch_and_import_email_orders(db_session, DispatchOrder_model, limit=35):
    """
    Łączy się z pocztą Zenbox, wyszukuje zamówienia i dodaje je do DispatchOrder.
    Zwraca raport ze statystykami importu.
    """
    cfg = load_mail_config()
    if not cfg.get("enabled") or not cfg.get("password"):
        return {"success": False, "error": "Brak hasła w mail_config.json"}

    host = cfg.get("host", "poczta.zenbox.pl")
    port = cfg.get("port", 993)
    user = cfg.get("user", "kontakt@rustec.pl")
    pwd = cfg.get("password")

    imported_orders = []
    skipped_count = 0
    deleted_refs = load_deleted_refs()

    folders_to_scan = [
        'INBOX.Zam&APM-wienia.Pr&APM-bki',
        'INBOX.Zam&APM-wienia',
        'INBOX.Ze strony',
        'INBOX'
    ]

    try:
        mail = imaplib.IMAP4_SSL(host, port, timeout=12)
        mail.login(user, pwd)

        # Pobierz listę dostępnych folderów na serwerze IMAP
        status, folder_data = mail.list()
        available_folders = []
        if status == 'OK':
            for f_bytes in folder_data:
                txt = f_bytes.decode("utf-8", errors="ignore")
                if ' "." ' in txt:
                    fn = txt.split(' "." ')[1].strip().strip('"')
                    available_folders.append(fn)

        for folder_name in folders_to_scan:
            if available_folders and folder_name not in available_folders:
                continue

            try:
                res_sel, _ = mail.select(f'"{folder_name}"')
                if res_sel != 'OK':
                    continue

                res, msg_ids = mail.search(None, 'ALL')
                if res != 'OK' or not msg_ids[0]:
                    continue

                ids = msg_ids[0].split()
                recent_ids = ids[-limit:]

                for mid in reversed(recent_ids):
                    try:
                        res, data = mail.fetch(mid, '(RFC822)')
                        if res != 'OK' or not data:
                            continue
                        raw_email = data[0][1]
                        msg = email.message_from_bytes(raw_email)

                        subject = decode_mime(msg.get('Subject', ''))
                        from_header = decode_mime(msg.get('From', ''))
                        body = extract_body_text(msg)

                        # Rzeczywista data wpłynięcia maila (strefa czasowa Polska/Warszawa)
                        raw_date = msg.get('Date', '')
                        email_date_str = ""
                        if raw_date:
                            try:
                                from email.utils import parsedate_to_datetime
                                import zoneinfo
                                dt = parsedate_to_datetime(raw_date)
                                try:
                                    warsaw_tz = zoneinfo.ZoneInfo("Europe/Warsaw")
                                    if dt.tzinfo:
                                        dt = dt.astimezone(warsaw_tz)
                                except Exception:
                                    pass
                                email_date_str = dt.strftime("%Y-%m-%d %H:%M:%S")
                            except Exception:
                                email_date_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        else:
                            email_date_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                        # Wyklucz maile od administratora, zwrotki i autorespondery
                        if is_bounce_or_system(subject, body, from_header):
                            continue

                        parsed = None

                        # 1. Zgłoszenia DARMOWYCH PRÓBEK B2B ze strony probka.html (PRB-...)
                        parsed = parse_rustec_landing_sample_email(subject, body, from_header, mid.decode())

                        # 2. Zamówienia ze sklepu internetowego rustec.pl (RST-...)
                        if not parsed:
                            parsed = parse_rst_shop_order(subject, body, from_header, mid.decode())

                        # 3. Zgłoszenie próbki od warsztatu (odpowiedzi e-mail)
                        if not parsed:
                            parsed = parse_sample_request_email(subject, body, from_header, mid.decode())

                        # 4. Powiadomienie WooCommerce
                        if not parsed and ('nowe zamówienie' in subject.lower() or 'sklep@' in from_header.lower() or 'woocommerce' in body.lower()):
                            parsed = parse_woo_order_email(subject, body, from_header)

                        # 5. Formularz ofertowy / B2B / Halloween
                        if not parsed:
                            parsed = parse_form_or_b2b_email(subject, body, from_header)

                        if not parsed:
                            continue

                        order_ref = parsed["order_ref"]
                        if order_ref in deleted_refs:
                            skipped_count += 1
                            continue

                        # OCHRONA PRZED DUPLIKATAMI I STARYMI ZAMÓWIENIAMI:
                        existing = None
                        raw_id = parsed.get("raw_id")
                        if raw_id:
                            existing = DispatchOrder_model.query.filter(
                                (DispatchOrder_model.order_ref == f"WOO-{raw_id}") |
                                (DispatchOrder_model.order_ref == f"MAIL-{raw_id}") |
                                (DispatchOrder_model.order_ref == f"RST-{raw_id}") |
                                (DispatchOrder_model.client_name.contains(f"#{raw_id}"))
                            ).first()
                        elif order_ref and not order_ref.startswith("PROBKA-"):
                            # Oficjalne zamówienia ze sklepu (RST-...) lub próbek ze strony (PRB-...) mają unikalny numer referencyjny
                            existing = DispatchOrder_model.query.filter(
                                DispatchOrder_model.order_ref == order_ref
                            ).first()
                        else:
                            # Zapytania mailowe bez oficjalnego numeru (PROBKA-...) - nie dublujemy aktywnych zapytań
                            existing = DispatchOrder_model.query.filter(
                                (DispatchOrder_model.order_ref == order_ref) |
                                (
                                    (DispatchOrder_model.client_name == parsed["client_name"]) &
                                    (DispatchOrder_model.phone == parsed["phone"]) &
                                    (parsed["phone"] != "") &
                                    (DispatchOrder_model.status != "Wydane")
                                )
                            ).first()

                        if existing:
                            skipped_count += 1
                            continue

                        new_dispatch = DispatchOrder_model(
                            client_name=parsed["client_name"],
                            recipient_name=parsed["recipient_name"] or parsed["client_name"],
                            items_json=json.dumps(parsed["items"], ensure_ascii=False),
                            status="Do kompletacji",
                            created_at=email_date_str,
                            order_ref=order_ref,
                            source=parsed["source"],
                            phone=parsed["phone"],
                            email=parsed["email"],
                            shipping_method=parsed["shipping_method"],
                            paczkomat_code=parsed["paczkomat_code"],
                            address=parsed["address"],
                            postal_code=parsed["postal_code"],
                            city=parsed["city"],
                            nip=parsed.get("nip", ""),
                            company_name=parsed.get("company_name", ""),
                            total_gross=parsed["total_gross"],
                            cod_amount=parsed["cod_amount"],
                            payment_method=parsed["payment_method"],
                            notes=parsed["notes"],
                            inpost_status="Do nadania",
                            sender_sending_method="parcel_locker",
                            sender_dropoff_machine=""
                        )

                        db_session.add(new_dispatch)
                        db_session.commit()
                        imported_orders.append({
                            "ref": order_ref,
                            "client": parsed["client_name"],
                            "paczkomat": parsed["paczkomat_code"],
                            "shipping": parsed["shipping_method"]
                        })

                    except Exception as e:
                        db_session.rollback()
                        continue
            except Exception as e_fld:
                continue

        mail.logout()
        return {
            "success": True,
            "imported_count": len(imported_orders),
            "skipped_count": skipped_count,
            "orders": imported_orders
        }

    except Exception as e:
        return {"success": False, "error": str(e)}
