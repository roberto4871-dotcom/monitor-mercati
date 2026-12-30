"""BTP e Bund 10 anni per movimenti e storico: la chiusura delle 17:30 usata dallo Specchio
(CNBC), datata al giorno di Borsa. Niente curva dei titoli: restava ferma per giorni."""
import datetime

BTP, BUND = 'IT10Y-IT', 'DE10Y-DE'


def _pasqua(anno):
    a, b, c = anno % 19, anno // 100, anno % 100
    h = (19 * a + b - b // 4 - (b - (b + 8) // 25 + 1) // 3 + 15) % 30
    l = (32 + 2 * (b % 4) + 2 * (c // 4) - h - c % 4) % 7
    m = (a + 11 * h + 22 * l) // 451
    mese, giorno = divmod(h + l - 7 * m + 114, 31)
    return datetime.date(anno, mese, giorno + 1)


def giorno_di_borsa(d):
    """Giorno di apertura del mercato obbligazionario italiano (calendario Borsa Italiana)."""
    fissi = {(1, 1), (5, 1), (8, 15), (12, 24), (12, 25), (12, 26), (12, 31)}
    p = _pasqua(d.year)
    mobili = {p - datetime.timedelta(days=2), p + datetime.timedelta(days=1)}
    return d.weekday() < 5 and (d.month, d.day) not in fissi and d not in mobili


def _coppia(dati):
    b = (dati or {}).get(BTP, {}).get('yield')
    t = (dati or {}).get(BUND, {}).get('yield')
    return (b, t) if b is not None and t is not None else None


def riferimento(snap, correnti, roma):
    """(btp10, bund10, data_iso, chiusura_ufficiale) oppure None se la fonte non risponde.
    snap: chiusura salvata alle 17:30; correnti: ultime quotazioni; roma: ora italiana."""
    oggi = roma.date()
    ora = (roma.hour, roma.minute)
    salvata = _coppia((snap or {}).get('cnbc'))
    data_snap = (snap or {}).get('date')
    if salvata and data_snap:
        d = datetime.date.fromisoformat(data_snap)
        di_oggi = d == oggi and ora >= (17, 30)
        di_ieri_notte = d < oggi and ora < (9, 0)      # giro in ritardo, dopo mezzanotte
        if giorno_di_borsa(d) and (di_oggi or di_ieri_notte):
            return salvata[0], salvata[1], data_snap, True
    vive = _coppia(correnti)
    if not vive:
        return None
    ufficiale = giorno_di_borsa(oggi) and (17, 35) <= ora <= (18, 0)
    return vive[0], vive[1], oggi.isoformat(), ufficiale


def precedente(storico, data_iso):
    """Ultima voce dello storico prima di data_iso, o None."""
    prima = [e for e in storico or [] if str(e.get('data', '')) < data_iso]
    return max(prima, key=lambda e: str(e['data'])) if prima else None
