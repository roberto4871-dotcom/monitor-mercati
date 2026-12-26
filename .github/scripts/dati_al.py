#!/usr/bin/env python3
"""Data dei dati («dati_al») dei file del monitor: sempre un giorno di Borsa, mai sabato/domenica.

Regole, in ordine:
  1. se il file ha gia' dati_al, vale quella (corretta se cade nel weekend);
  2. altrimenti la data piu' frequente dei dati contenuti (ultima seduta di quasi tutti i simboli);
  3. altrimenti il giorno di generazione, portato all'ultimo giorno di Borsa
     (weekend -> venerdi'; prima delle 07:00 UTC -> giorno di Borsa precedente).
Uso: dati_al.py inietta DIR   -> scrive dati_al nei file che non lo hanno (e corregge mercato.json/data).
"""
import datetime
import json
import os
import sys
from collections import Counter


def ultimo_giorno_borsa(d):
    while d.weekday() >= 5:
        d -= datetime.timedelta(days=1)
    return d


def _data(s):
    try:
        return datetime.date.fromisoformat(str(s)[:10])
    except (TypeError, ValueError):
        return None


# Giorni feriali in cui la Borsa tedesca (Xetra) e' chiusa. Da allungare ogni anno.
CHIUSURE_XETRA = {
    '2026-01-01', '2026-04-03', '2026-04-06', '2026-05-01', '2026-12-24', '2026-12-25', '2026-12-31',
    '2027-01-01', '2027-03-26', '2027-03-29', '2027-12-24', '2027-12-31',
}


def atteso_xetra(adesso):
    """Ultima seduta Xetra di cui ci si aspetta la chiusura (adesso: ora di Roma).
    La seduta del giorno si pretende solo dalle 22: prima Yahoo puo' non averla ancora."""
    d = adesso.date()
    if adesso.hour < 22:
        d -= datetime.timedelta(days=1)
    while d.weekday() >= 5 or d.isoformat() in CHIUSURE_XETRA:
        d -= datetime.timedelta(days=1)
    return d


def _piu_frequente(date):
    """Data piu' comune tra quelle feriali; a parita' la piu' recente."""
    ok = [d for d in (_data(x) for x in date) if d and d.weekday() < 5]
    if not ok:
        return None
    c = Counter(ok)
    top = max(c.values())
    return max(d for d, n in c.items() if n == top)


def _da_generazione(s):
    try:
        t = datetime.datetime.fromisoformat(str(s).replace('Z', '+00:00'))
        if t.tzinfo is not None:
            t = t.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    except (TypeError, ValueError):
        return None
    d = t.date()
    if t.hour < 7 and d.weekday() < 5:     # prima dell'apertura: i dati sono della seduta precedente
        d -= datetime.timedelta(days=1)
    return ultimo_giorno_borsa(d)


def dati_al(nome, d):
    """nome: percorso relativo del file (es. 'segnali/snapshot.json'); d: contenuto JSON. -> 'AAAA-MM-GG' o None."""
    if isinstance(d, list):
        return None
    esplicita = _data(d.get('dati_al'))
    if esplicita:
        return ultimo_giorno_borsa(esplicita).isoformat()
    date = []
    if nome.endswith('snapshot.json'):
        date = [x.get('data') for x in d.get('simboli', [])]
    elif nome.endswith('trend.json'):
        date = [x.get('data_prezzo') for x in d.get('simboli', [])]
    elif nome.endswith('6mesi.json'):
        date = [(x.get('punti') or [[None]])[-1][0] for x in d.get('simboli', [])]
    elif nome.endswith('rendimenti.json'):
        date = [x.get('d') for x in d.get('dati', [])]
    elif nome.endswith('bond/titoli.json'):
        date = [x.get('data_prezzo') for x in d.get('titoli', [])]
    elif nome.endswith('mercato.json'):
        date = [(d.get('vix') or {}).get('data')]
    freq = _piu_frequente(date)
    if freq:
        return freq.isoformat()
    gen = _da_generazione(d.get('generato_il') or d.get('aggiornato_al') or d.get('data'))
    return gen.isoformat() if gen else None


FILE_DA_COMPLETARE = [
    'segnali/snapshot.json', 'segnali/trend.json', 'segnali/mercato.json',
    'portafogli/rendimenti.json', 'serie/6mesi.json', 'serie/nomi.json', 'bond/titoli.json',
]


def inietta(repo):
    for nome in FILE_DA_COMPLETARE:
        path = os.path.join(repo, nome)
        if not os.path.exists(path):
            continue
        with open(path) as f:
            d = json.load(f)
        if not isinstance(d, dict):
            continue
        nuova = dati_al(nome, d)
        if not nuova:
            print(f'dati_al: {nome}: data non determinabile')
            continue
        d['dati_al'] = nuova
        if nome.endswith('mercato.json'):
            d['data'] = nuova          # prima era la data di oggi, anche di domenica
        with open(path, 'w') as f:
            json.dump(d, f, ensure_ascii=False)
        print(f'dati_al: {nome} = {nuova}')


if __name__ == '__main__':
    if len(sys.argv) >= 3 and sys.argv[1] == 'inietta':
        inietta(sys.argv[2])
    else:
        print(__doc__)
        sys.exit(2)
