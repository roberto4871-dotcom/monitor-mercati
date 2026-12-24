"""Orari di chiusura dei mercati: date di riferimento per il controllo freschezza
e momento dopo il quale i segnali vanno ricalcolati."""
import datetime
from zoneinfo import ZoneInfo

# indice di riferimento -> (fuso della borsa, ora di chiusura)
INDICI = {
    '^GSPC':      ('America/New_York', 16, 0),
    'FTSEMIB.MI': ('Europe/Rome', 17, 35),
    '^GDAXI':     ('Europe/Berlin', 17, 35),
    '^FCHI':      ('Europe/Paris', 17, 35),
    '^FTSE':      ('Europe/London', 16, 35),
    '^SSMI':      ('Europe/Zurich', 17, 30),
    '^IBEX':      ('Europe/Madrid', 17, 35),
    '^STOXX50E':  ('Europe/Berlin', 17, 35),
    '^N225':      ('Asia/Tokyo', 15, 30),
    '^HSI':       ('Asia/Hong_Kong', 16, 10),
}


def ultima_seduta_chiusa(date_barre, sym, ora_utc):
    """Ultima data tra le barre giornaliere di una seduta GIA' chiusa: la barra di oggi
    con la Borsa ancora aperta non e' una chiusura."""
    fuso, h, m = INDICI[sym]
    locale = ora_utc.astimezone(ZoneInfo(fuso))
    for d in sorted(date_barre, reverse=True):
        if d < locale.date() or (d == locale.date() and (locale.hour, locale.minute) >= (h, m)):
            return d.isoformat()
    return None


def ultima_chiusura_prevista(ora_utc):
    """Istante (UTC) dell'ultima chiusura feriale di Europa (17:36 Roma) o Wall Street (16:05 NY).
    Segnali generati prima di questo istante non hanno le ultime chiusure."""
    out = []
    for fuso, h, m in (('Europe/Rome', 17, 36), ('America/New_York', 16, 5)):
        locale = ora_utc.astimezone(ZoneInfo(fuso))
        t = locale.replace(hour=h, minute=m, second=0, microsecond=0)
        while t > locale or t.weekday() >= 5:
            t -= datetime.timedelta(days=1)
        out.append(t.astimezone(datetime.timezone.utc))
    return max(out)
