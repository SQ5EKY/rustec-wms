# RUSTEC WMS Cloud Server

System zarządzania magazynem RUSTEC WMS uruchomiony w chmurze 24/7/365 na platformie Render.com.

## Kluczowe funkcje:
- **Dostęp 24/7 z całego świata:** komputer biurowy nie musi być włączony.
- **Asynchroniczny most do Streamsoft Ewa:** operacje magazynowe i sprzedażowe (FAS/PARN, PW/RW) są automatycznie kolejkowane w `ewa_sync_queue`. Gdy lokalny komputer biurowy jest online, agent w tle wykonuje dokumenty w lokalnej bazie Paradox 7.X.
- **Centrum InPost:** automatyczne generowanie przesyłek i pobieranie etykiet (Paczkomaty i Kurier).
- **Kasa POS & WooCommerce:** realizacja wydań z regułą darmowej wysyłki od 600 zł netto oraz rozliczaniem kartonów pakietowych.
- **Monitor Szarży 500L Live:** wsparcie dla modułów rozlewniczych.
