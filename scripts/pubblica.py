#!/usr/bin/env python3
"""L'unico modo di pubblicare: solo negli orari consentiti (vedi README) e solo dopo
una prova generale superata sullo stesso codice. Uso: python3 scripts/pubblica.py
(il commit va fatto prima)."""
import datetime, json, os, subprocess, sys
from zoneinfo import ZoneInfo

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROMA = ZoneInfo('Europe/Rome')
# Fasce in cui si puo' pubblicare (ora di Roma), uguali tutti i giorni
CONSENTITE = (((1, 30), (5, 30)), ((10, 30), (16, 40)), ((19, 40), (22, 0)))


def consentito(adesso):
    ora = adesso.astimezone(ROMA)
    hm = (ora.hour, ora.minute)
    return any(da <= hm < a for da, a in CONSENTITE)


def main():
    os.chdir(ROOT)
    sys.path.insert(0, os.path.join(ROOT, 'scripts'))
    from prova_generale import ESITO, impronta
    adesso = datetime.datetime.now(ROMA)
    if not consentito(adesso):
        print(f'NON si pubblica: sono le {adesso:%H:%M}, troppo vicino a un giro di salvataggio (vedi README).')
        return 1
    try:
        esito = json.load(open(ESITO))
    except (OSError, ValueError):
        print('NON si pubblica: manca una prova generale superata (python3 scripts/prova_generale.py).')
        return 1
    if esito.get('impronta') != impronta():
        print('NON si pubblica: il codice e\' cambiato dopo la prova generale. Rifarla.')
        return 1
    if subprocess.run(['git', 'status', '--porcelain', '--untracked-files=no'],
                      capture_output=True, text=True).stdout.strip():
        print('NON si pubblica: ci sono modifiche senza commit.')
        return 1
    return subprocess.run(['git', 'push', 'origin', 'HEAD:main']).returncode


if __name__ == '__main__':
    sys.exit(main())
