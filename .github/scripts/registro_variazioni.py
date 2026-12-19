#!/usr/bin/env python3
"""Registro delle variazioni dei segnali, run dopo run.

Uso: registro_variazioni.py precedente.json nuovo.json registro.json [giorni=120]
Confronta due segnali/ultimo.json consecutivi e aggiunge al registro gli eventi:
  - cambio   BUY<->SELL, o da/verso NEUTRO
  - entrato  simbolo nuovo tra i segnali
  - uscito   simbolo non piu' tra i segnali (motivo: neutro / mancante / non_trovato)
Il registro e' {"aggiornato_il", "eventi":[...]} ordinato dal piu' recente; un evento
identico (stessi dati_al, simbolo, da, a) non viene duplicato quando il job gira piu' volte
nello stesso giorno. Si tengono solo gli ultimi N giorni di dati_al.
"""
import datetime
import json
import os
import sys


def stato_simboli(d):
    segn = {x['simbolo']: x for x in d.get('segnali', [])}
    neutri = set(d.get('simboli_neutro') or [])
    return segn, neutri


def eventi(prec, nuovo):
    sp, np_ = stato_simboli(prec)
    sn, nn = stato_simboli(nuovo)
    falliti = set(nuovo.get('mancanti') or [])
    usciti_neutro = {c['simbolo'] for c in nuovo.get('cambi_venerdi') or [] if c.get('a') == 'NEUTRO'}
    out = []
    for sim, x in sn.items():
        if sim in sp:
            if sp[sim].get('segnale') != x.get('segnale'):
                out.append({'simbolo': sim, 'nome': x.get('nome'), 'da': sp[sim].get('segnale'),
                            'a': x.get('segnale'), 'tipo': 'cambio', 'forza': x.get('forza')})
        else:
            out.append({'simbolo': sim, 'nome': x.get('nome'), 'da': 'NEUTRO' if sim in np_ else 'n.d.',
                        'a': x.get('segnale'), 'tipo': 'entrato', 'forza': x.get('forza')})
    for sim, x in sp.items():
        if sim in sn:
            continue
        if sim in falliti:
            motivo, a = 'mancante', 'MANCANTE'
        elif sim in nn or sim in usciti_neutro:
            motivo, a = 'neutro', 'NEUTRO'
        else:
            motivo, a = 'non_trovato', 'MANCANTE'
        out.append({'simbolo': sim, 'nome': x.get('nome'), 'da': x.get('segnale'), 'a': a,
                    'tipo': 'uscito', 'motivo': motivo, 'forza': x.get('forza')})
    return sorted(out, key=lambda e: e['simbolo'])


def aggiorna(registro, prec, nuovo, adesso=None, giorni=120):
    adesso = adesso or datetime.datetime.utcnow().isoformat(timespec='seconds') + 'Z'
    dati_al = nuovo.get('dati_al') or nuovo.get('aggiornato_al') or ''
    chiavi = {(e.get('dati_al'), e['simbolo'], e['da'], e['a']) for e in registro.get('eventi', [])}
    nuovi = []
    for e in eventi(prec, nuovo):
        if (dati_al, e['simbolo'], e['da'], e['a']) in chiavi:
            continue
        nuovi.append(dict(e, dati_al=dati_al, registrato_il=adesso))
    tutti = nuovi + registro.get('eventi', [])
    try:
        limite = (datetime.date.fromisoformat(dati_al) - datetime.timedelta(days=giorni)).isoformat()
        tutti = [e for e in tutti if (e.get('dati_al') or '9') >= limite]
    except ValueError:
        pass
    return {'aggiornato_il': adesso, 'eventi': tutti}, len(nuovi)


if __name__ == '__main__':
    prec = json.load(open(sys.argv[1]))
    nuovo = json.load(open(sys.argv[2]))
    percorso = sys.argv[3]
    giorni = int(sys.argv[4]) if len(sys.argv) > 4 else 120
    reg = json.load(open(percorso)) if os.path.exists(percorso) else {'eventi': []}
    reg, n = aggiorna(reg, prec, nuovo, giorni=giorni)
    os.makedirs(os.path.dirname(percorso) or '.', exist_ok=True)
    with open(percorso, 'w') as f:
        json.dump(reg, f, ensure_ascii=False, indent=1)
    print(f'registro variazioni: +{n} eventi, totale {len(reg["eventi"])}')
