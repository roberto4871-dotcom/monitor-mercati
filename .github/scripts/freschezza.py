import json, sys, time, urllib.request

# un riferimento per mercato: nei festivi le Borse europee non chiudono tutte lo stesso giorno
AREE = {'US': ['^GSPC'], 'IT': ['FTSEMIB.MI'], 'DE': ['^GDAXI'], 'FR': ['^FCHI'], 'UK': ['^FTSE'],
        'CH': ['^SSMI'], 'ES': ['^IBEX'], 'EU': ['^STOXX50E'], 'JP': ['^N225'], 'HK': ['^HSI'],
        'ASIA': ['^N225', '^HSI']}
_EUROPA = ('IT', 'DE', 'FR', 'UK', 'CH', 'ES', 'EU')
_SUFFISSI = {'.MI': 'IT', '.DE': 'DE', '.PA': 'FR', '.AS': 'FR', '.BR': 'FR', '.LS': 'FR',
             '.L': 'UK', '.IR': 'UK', '.SW': 'CH', '.MC': 'ES',
             '.HE': 'EU', '.CO': 'EU', '.ST': 'EU', '.OL': 'EU', '.VI': 'EU'}
_ASIA = ('.T', '.HK', '.KS', '.SS', '.SZ', '.TW', '.AX', '.NS', '.BO', '.SI')


def area(sym):
    if sym.startswith('^') or sym.endswith(('=F', '=X')) or '-USD' in sym:
        return None
    for suffisso, mercato in _SUFFISSI.items():
        if sym.endswith(suffisso):
            return mercato
    if sym.endswith('.T'):
        return 'JP'
    if sym.endswith('.HK'):
        return 'HK'
    if sym.endswith(_ASIA):
        return 'ASIA'
    return 'US' if '.' not in sym else None


def attesi(ultime_chiusure):
    """Giorno atteso per mercato = ultima chiusura del suo indice. Se manca quello di un mercato
    europeo vale il piu' vecchio degli altri europei (il piu' prudente a non rifiutare)."""
    out = {}
    for a, idxs in AREE.items():
        d = [ultime_chiusure.get(i) for i in idxs if ultime_chiusure.get(i)]
        out[a] = max(d) if d else None
    europee = [out[a] for a in _EUROPA if out[a]]
    for a in _EUROPA:
        if not out[a] and europee:
            out[a] = min(europee)
    return out


def riferimenti_completi(att):
    """Senza Wall Street o senza nessun indice europeo il controllo non si puo' fare."""
    return bool(att.get('US') and att.get('IT'))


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


def scarica_riferimenti(url, tentativi=3, pausa=90):
    """Se Yahoo non risponde al server, aspetta e richiede di nuovo."""
    att = {}
    for giro in range(tentativi + 1):
        try:
            with urllib.request.urlopen(url, timeout=300) as r:
                risposta = json.load(r)
            att = attesi(risposta['ultime_chiusure'])
            if riferimenti_completi(att):
                return att
            print(f'date di riferimento incomplete: {risposta.get("errori")}')
        except Exception as e:
            print(f'date di riferimento non scaricate: {e}')
        if giro < tentativi:
            print(f'riprovo tra {pausa} s ({giro + 1}/{tentativi})', flush=True)
            time.sleep(pausa)
    return att


if __name__ == '__main__':
    path, url = sys.argv[1], sys.argv[2]
    segnali = json.load(open(path)).get('segnali', [])
    att = scarica_riferimenti(url)
    if not riferimenti_completi(att):
        print('ERRORE: date di riferimento dei mercati non disponibili (Yahoo non risponde) — file rifiutati, restano quelli precedenti.')
        sys.exit(1)
    res = valuta(segnali, att)
    print(f'Freschezza: attesi={res["attesi"]} valutati={res["valutati"]} vecchi={res["vecchi"]} illiquidi_esclusi={res["illiquidi_esclusi"]} per_area={res["per_area"]}')
    if not res['ok']:
        print("ERRORE: piu' del 20% dei prezzi e' anteriore all'ultima chiusura di mercato — file rifiutati, restano quelli precedenti.")
        sys.exit(1)
