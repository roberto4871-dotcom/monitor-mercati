"""Fonte di riserva: FRED (Federal Reserve di St. Louis), solo chiusure giornaliere.
Si usa soltanto quando Yahoo rifiuta anche dopo i tentativi. La chiave sta nella variabile
FRED_API_KEY e non va mai scritta nei file ne' nei messaggi (compare nell'indirizzo)."""
import datetime
import os

import requests

SERIE = {'^GSPC': ('SP500', 'America/New_York'), '^NDX': ('NASDAQ100', 'America/New_York'),
         '^VIX': ('VIXCLS', 'America/Chicago'), '^N225': ('NIKKEI225', 'Asia/Tokyo'),
         'EURUSD=X': ('DEXUSEU', 'Europe/London')}
_GIORNI = {'1d': 7, '5d': 10, '1mo': 31, '3mo': 93, '6mo': 186, '1y': 366, '2y': 731, '3y': 1096,
           '5y': 1827, '10y': 3653, 'max': 20000}


def chiave():
    return os.environ.get('FRED_API_KEY', '').strip()


def _inizio(kw, oggi):
    if kw.get('start'):
        return str(kw['start'])[:10]
    periodo = kw.get('period') or '1mo'
    if periodo == 'ytd':
        return f'{oggi.year - 1}-12-20'
    return (oggi - datetime.timedelta(days=_GIORNI.get(periodo, 366))).isoformat()


def storico(simbolo, kw, prendi=requests.get):
    """DataFrame come quello di Ticker.history, o None se FRED non puo' servire la richiesta."""
    if simbolo not in SERIE or not chiave() or kw.get('interval', '1d') != '1d':
        return None
    import pandas as pd
    serie, fuso = SERIE[simbolo]
    parametri = {'series_id': serie, 'api_key': chiave(), 'file_type': 'json',
                 'observation_start': _inizio(kw, datetime.date.today())}
    if kw.get('end'):
        parametri['observation_end'] = str(kw['end'])[:10]
    try:
        r = prendi('https://api.stlouisfed.org/fred/series/observations', params=parametri, timeout=10)
        if r.status_code != 200:
            print(f'  [riserva] FRED {serie}: risposta {r.status_code}', flush=True)
            return None
        punti = [(o['date'], float(o['value'])) for o in r.json()['observations'] if o['value'] != '.']
    except Exception as e:                  # solo il tipo: il testo conterrebbe la chiave
        print(f'  [riserva] FRED {serie}: {type(e).__name__}', flush=True)
        return None
    if not punti:
        return None
    indice = pd.DatetimeIndex([d for d, _ in punti]).tz_localize(fuso)
    valori = [v for _, v in punti]
    df = pd.DataFrame({'Open': valori, 'High': valori, 'Low': valori, 'Close': valori,
                       'Adj Close': valori, 'Volume': 0}, index=indice)
    df.attrs['fonte'] = 'FRED'
    return df
