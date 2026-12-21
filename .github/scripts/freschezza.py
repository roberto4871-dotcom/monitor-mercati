import json, sys, urllib.request

AREE = {'US': ['^GSPC'], 'EU': ['FTSEMIB.MI', '^STOXX50E'], 'JP': ['^N225'], 'HK': ['^HSI'], 'ASIA': ['^N225', '^HSI']}
_EU = ('.MI', '.PA', '.DE', '.AS', '.SW', '.L', '.MC', '.BR', '.HE', '.CO', '.ST', '.OL', '.LS', '.VI', '.IR')
_ASIA = ('.T', '.HK', '.KS', '.SS', '.SZ', '.TW', '.AX', '.NS', '.BO', '.SI')


def area(sym):
    if sym.startswith('^') or sym.endswith(('=F', '=X')) or '-USD' in sym:
        return None
    if sym.endswith(_EU):
        return 'EU'
    if sym.endswith('.T'):
        return 'JP'
    if sym.endswith('.HK'):
        return 'HK'
    if sym.endswith(_ASIA):
        return 'ASIA'
    return 'US' if '.' not in sym else None


def attesi(ultime_chiusure):
    """Giorno atteso per area = ultima chiusura valida piu' recente tra gli indici dell'area."""
    out = {}
    for a, idxs in AREE.items():
        d = [ultime_chiusure.get(i) for i in idxs if ultime_chiusure.get(i)]
        out[a] = max(d) if d else None
    return out


def valuta(segnali, att, soglia=0.20):
    tot = vecchi = illiquidi = 0
    per_area = {}
    for s in segnali:
        a = area(s.get('simbolo', ''))
        if not a or not att.get(a):
            continue
        # Titoli poco scambiati: anche su Yahoo l'ultimo scambio e' anteriore all'ultima chiusura di
        # mercato, quindi un prezzo "vecchio" e' il dato vero e non un guasto: esclusi dal conteggio.
        ult = s.get('data_ultimo_scambio')
        if ult and ult < att[a]:
            illiquidi += 1
            continue
        stale = (s.get('data_prezzo') or '') < att[a]
        tot += 1
        vecchi += stale
        p = per_area.setdefault(a, [0, 0])
        p[0] += 1
        p[1] += stale
    ok = tot > 0 and vecchi <= soglia * tot
    return {'valutati': tot, 'vecchi': vecchi, 'illiquidi_esclusi': illiquidi, 'ok': ok, 'attesi': att, 'per_area': per_area}


if __name__ == '__main__':
    path, url = sys.argv[1], sys.argv[2]
    segnali = json.load(open(path)).get('segnali', [])
    try:
        with urllib.request.urlopen(url, timeout=120) as r:
            ult = json.load(r)['ultime_chiusure']
    except Exception as e:
        print(f'ERRORE: date di riferimento dei mercati non disponibili ({e}) — file rifiutati.')
        sys.exit(1)
    res = valuta(segnali, attesi(ult))
    print(f'Freschezza: attesi={res["attesi"]} valutati={res["valutati"]} vecchi={res["vecchi"]} illiquidi_esclusi={res["illiquidi_esclusi"]} per_area={res["per_area"]}')
    if not res['ok']:
        print("ERRORE: piu' del 20% dei prezzi e' anteriore all'ultima chiusura di mercato — file rifiutati, restano quelli precedenti.")
        sys.exit(1)
