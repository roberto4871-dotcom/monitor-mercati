"""Orari di Roma dei salvataggi (Salva Segnali, movimenti, storico ETF).

Usato da due parti:
- server.py (Railway): avvia il workflow su GitHub all'ora giusta (serve la variabile
  GITHUB_AVVIO_TOKEN, permesso "Actions: read and write" sul solo repository);
- .github/scripts/porta_oraria.py: un cron di GitHub (riserva) salta se il salvataggio
  di quell'orario e' gia' riuscito.
Un salvataggio riuscito = un commit "Segnali ..." su dati-segnali.
"""
import datetime
import functools
import json
import os
import threading
import time
import urllib.request
from zoneinfo import ZoneInfo

ROMA = ZoneInfo('Europe/Rome')
REPO = 'roberto4871-dotcom/monitor-mercati'
WORKFLOW = 'salva-segnali.yml'
# (ora, minuto, giorni: lunedi'=0)
ORARI = ((17, 40, range(0, 5)), (23, 30, range(0, 7)), (7, 0, range(1, 6)))
# Stesso orologio per gli altri file a orario fisso: i cron di GitHub partono con ore di ritardo.
# workflow -> (orari, inizio del messaggio di commit che prova il salvataggio riuscito)
LAVORI = {
    WORKFLOW: (ORARI, 'Segnali '),
    'movimenti.yml': (((17, 40, range(0, 5)),), 'aggiorna movimenti'),     # l'allerta lo legge alle 18:13
    'salva-storico.yml': (((23, 0, range(0, 5)), (9, 30, range(5, 6))), 'Storico ETF '),
}
RECUPERO = datetime.timedelta(hours=2)    # dopo un riavvio si recupera entro 2 ore
RIPROVA = datetime.timedelta(minutes=8)   # un solo secondo tentativo


def ultimo_orario(adesso, workflow=WORKFLOW):
    """Ultimo orario di salvataggio non successivo ad `adesso` (con fuso)."""
    adesso = adesso.astimezone(ROMA)
    trovati = []
    for indietro in range(8):
        g = adesso.date() - datetime.timedelta(days=indietro)
        for ora, minuto, giorni in LAVORI[workflow][0]:
            t = datetime.datetime(g.year, g.month, g.day, ora, minuto, tzinfo=ROMA)
            if g.weekday() in giorni and t <= adesso:
                trovati.append(t)
    return max(trovati)


def _github(percorso, token=None, dati=None):
    req = urllib.request.Request(f'https://api.github.com/repos/{REPO}/{percorso}',
                                 data=json.dumps(dati).encode() if dati else None,
                                 headers={'Accept': 'application/vnd.github+json',
                                          'User-Agent': 'monitor-mercati'})
    if token:
        req.add_header('Authorization', f'Bearer {token}')
    with urllib.request.urlopen(req, timeout=30) as r:
        corpo = r.read()
    return json.loads(corpo) if corpo else None


def salvato_dopo(quando, token=None, workflow=WORKFLOW):
    da = quando.astimezone(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    commit = _github(f'commits?sha=dati-segnali&since={da}&per_page=100', token)
    return any(c['commit']['message'].startswith(LAVORI[workflow][1]) for c in commit)


def in_corso(token, workflow=WORKFLOW):
    runs = _github(f'actions/workflows/{workflow}/runs?per_page=10', token)['workflow_runs']
    return any(r['status'] != 'completed' for r in runs)


def avvia(token, workflow=WORKFLOW):
    _github(f'actions/workflows/{workflow}/dispatches', token, {'ref': 'main'})


class Orologio:
    def __init__(self, token, salvato=None, occupato=None, lancia=None, workflow=WORKFLOW):
        self.token, self.workflow = token, workflow
        self.salvato = salvato or functools.partial(salvato_dopo, workflow=workflow)
        self.occupato = occupato or functools.partial(in_corso, workflow=workflow)
        self.lancia = lancia or functools.partial(avvia, workflow=workflow)
        self.slot, self.tentativi, self.ultimo_tentativo, self.fatto = None, 0, None, False
        self.stato = {'attivo': True, 'orario': None, 'avviato_il': None, 'esito': 'in attesa'}

    def giro(self, adesso):
        slot = ultimo_orario(adesso, self.workflow)
        if slot != self.slot:
            self.slot, self.tentativi, self.ultimo_tentativo, self.fatto = slot, 0, None, False
        if self.fatto or adesso - slot > RECUPERO:
            return
        if self.tentativi and adesso - self.ultimo_tentativo < RIPROVA:
            return
        try:
            if self.salvato(slot, self.token):
                self.fatto = True
                self.stato.update(orario=slot.isoformat(), esito='salvato')
                return
            if self.occupato(self.token):
                return
        except Exception as e:           # GitHub non risponde: meglio avviare che saltare
            print(f'[avvio] controllo fallito: {e}', flush=True)
        if self.tentativi >= 2:
            self.fatto = True
            self.stato.update(esito='non riuscito dopo 2 avvii')
            return
        self.tentativi += 1
        self.ultimo_tentativo = adesso
        self.stato.update(orario=slot.isoformat(), avviato_il=adesso.astimezone(ROMA).isoformat())
        try:
            self.lancia(self.token)
            self.stato['esito'] = f'avviato (tentativo {self.tentativi})'
        except Exception as e:           # es. token scaduto: resta il cron di GitHub
            self.stato['esito'] = f'errore di avvio: {str(e)[:120]}'
        print(f'[avvio] {self.workflow} {slot:%d/%m %H:%M}: {self.stato["esito"]}', flush=True)


def parti():
    """Avvia l'orologio in un thread. Senza token non fa nulla. Ritorna lo stato (per /api/diag)."""
    token = os.environ.get('GITHUB_AVVIO_TOKEN', '').strip()
    if not token:
        return {'attivo': False, 'esito': 'manca la variabile GITHUB_AVVIO_TOKEN'}
    orologi = [Orologio(token, workflow=w) for w in LAVORI]
    stato = orologi[0].stato                      # Salva Segnali, come prima
    stato['altri'] = {o.workflow: o.stato for o in orologi[1:]}

    def _ciclo():
        time.sleep(600)   # dopo un riavvio Yahoo e' sotto carico: un salvataggio subito fallirebbe
        while True:
            for orologio in orologi:
                try:
                    orologio.giro(datetime.datetime.now(ROMA))
                except Exception as e:
                    print(f'[avvio] {orologio.workflow} errore: {e}', flush=True)
            time.sleep(30)

    threading.Thread(target=_ciclo, daemon=True, name='avvio-salvataggi').start()
    return stato
