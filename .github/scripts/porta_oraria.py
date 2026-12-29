#!/usr/bin/env python3
"""Porta oraria per i cron in UTC: scrive vai=true/false su $GITHUB_OUTPUT.

Uso: porta_oraria.py "<cron dell'evento>" "<cron>=<offset>" ...
Ogni cron e' associato all'offset UTC di Roma per cui e' stato scritto
(+1 inverno, +2 estate). Il run parte solo se l'offset attuale di Roma e'
quello del cron che l'ha avviato: cosi' ogni job gira una volta sola
all'ora giusta, tutto l'anno, anche se GitHub ritarda l'avvio di ore.
Se l'evento non e' uno schedule (manuale), parte sempre.
"""
import os
import sys
import datetime


def offset_roma(ora_utc=None):
    from zoneinfo import ZoneInfo
    ora_utc = ora_utc or datetime.datetime.now(datetime.timezone.utc)
    return int(ora_utc.astimezone(ZoneInfo('Europe/Rome')).utcoffset().total_seconds() // 3600)


def decidi(evento, tabella, offset_attuale):
    """evento: stringa cron (vuota se non schedule); tabella: lista 'cron=+N'."""
    if not evento:
        return True, 'avvio manuale'
    mappa = {}
    for voce in tabella:
        cron, _, off = voce.rpartition('=')
        mappa[cron.strip()] = int(off)
    if evento not in mappa:
        return True, f'cron {evento!r} non in tabella: parto comunque'
    atteso = mappa[evento]
    if atteso == offset_attuale:
        return True, f'offset Roma UTC{offset_attuale:+d} = quello del cron: parto'
    return False, f'cron pensato per UTC{atteso:+d}, ora Roma e\' UTC{offset_attuale:+d}: salto'


def gia_salvato(workflow):
    """True se il salvataggio dell'ultimo orario e' gia' riuscito (avvio da Railway)."""
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))
    import orario_salvataggi as o
    workflow = o.WORKFLOW if workflow == '1' else workflow
    slot = o.ultimo_orario(datetime.datetime.now(datetime.timezone.utc), workflow)
    return o.salvato_dopo(slot, os.environ.get('GH_TOKEN'), workflow), slot


def main(argv):
    evento = argv[1] if len(argv) > 1 else ''
    vai, motivo = decidi(evento, argv[2:], offset_roma())
    if vai and evento and os.environ.get('SALTA_SE_SALVATO'):
        try:
            fatto, slot = gia_salvato(os.environ['SALTA_SE_SALVATO'])
            if fatto:
                vai, motivo = False, f'salvataggio delle {slot:%H:%M} del {slot:%d/%m} gia\' riuscito'
        except Exception as e:      # nel dubbio si salva
            print(f'controllo del salvataggio gia\' fatto non riuscito: {e}')
    print(('VAI: ' if vai else 'SALTO: ') + motivo)
    out = os.environ.get('GITHUB_OUTPUT')
    if out:
        with open(out, 'a') as f:
            f.write(f'vai={"true" if vai else "false"}\n')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
