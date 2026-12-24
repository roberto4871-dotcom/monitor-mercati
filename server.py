"""
Monitor Mercati - Server locale con yfinance
Avvia con: python3 server.py
Apri nel browser: http://localhost:8080/monitor-mercati.html
"""
import http.server
import urllib.parse
import urllib.request
import json
import math
import os
import time
import threading
import datetime
import concurrent.futures
from concurrent.futures import ThreadPoolExecutor, as_completed

# 22/12/2026: il server arrivava a 5 GB di RAM (Railway fa pagare la memoria). Su Linux
# l'allocatore crea molte "arene" per i thread e non restituisce lo spazio libero:
# se ne tengono al massimo 2 e ogni 5 minuti si rende la memoria al sistema.
# Va fatto qui, prima che partano i thread. Fuori da Linux non fa nulla.
try:
    import ctypes as _ctypes
    import gc as _gc
    _libc = _ctypes.CDLL('libc.so.6')
    _libc.mallopt(-8, 2)   # M_ARENA_MAX

    def _libera_memoria():
        while True:
            time.sleep(300)
            _gc.collect()
            _libc.malloc_trim(0)
    threading.Thread(target=_libera_memoria, daemon=True, name='memoria').start()
except (OSError, AttributeError):
    pass

try:
    import yfinance as yf
except ImportError:
    print("Installa yfinance: pip3 install yfinance")
    raise

# ── Timeout globale su TUTTE le richieste HTTP (incluse quelle di yfinance) ──
# Previene blocchi infiniti quando Yahoo Finance è lento o fa rate-limit
import requests as _req
_orig_session_request = _req.Session.request
def _session_request_timeout(self, method, url, **kwargs):
    kwargs.setdefault('timeout', 20)   # max 20s per qualsiasi richiesta HTTP
    return _orig_session_request(self, method, url, **kwargs)
_req.Session.request = _session_request_timeout

PORT = int(os.environ.get('PORT', 8080))

# ── Semaforo globale: max 2 richieste Yahoo Finance in parallelo ──────────
_yf_semaphore = threading.Semaphore(2)

# ── Tetto globale alle chiamate Yahoo (storico e download) ──────────────────
# Molti job pesanti in parallelo facevano scattare il rate-limit di Yahoo e
# davano file vuoti o parziali. Qui il limite vale per OGNI chiamata a
# Ticker.history() e yf.download(), ovunque sia scritta nel codice: chi supera
# il tetto aspetta il suo turno (e rispetta il cooldown dopo un 429).
_YF_MAX_PARALLEL = int(os.environ.get('YF_MAX_PARALLEL', '6'))
_YF_MAX_DOWNLOAD = int(os.environ.get('YF_MAX_DOWNLOAD', '2'))
_yf_stats = {'hist_attive': 0, 'hist_in_attesa': 0, 'hist_totali': 0,
             'dl_attivi': 0, 'dl_in_attesa': 0, 'dl_totali': 0}
_yf_stats_lock = threading.Lock()


# Indici che Yahoo pubblica anche con una barra nel weekend (copia della chiusura del venerdi'):
# le barre di sabato/domenica vanno scartate, altrimenti il dato risulta "di domenica".
_SIMBOLI_SENZA_WEEKEND = ('^768692-',)


def _senza_weekend(df, simboli=None):
    """Toglie le barre di sabato/domenica da uno storico (o, in un download multiplo, le azzera per i
    soli simboli elencati in _SIMBOLI_SENZA_WEEKEND). Non tocca cripto, cambi e altri strumenti."""
    try:
        if df is None or len(df) == 0 or not hasattr(df, 'index'):
            return df
        we = [d.weekday() >= 5 for d in df.index]
        if not any(we):
            return df
        if simboli is not None:           # download multiplo: colonne MultiIndex
            import pandas as _pd
            if not isinstance(df.columns, _pd.MultiIndex):
                return df
            df = df.copy()
            for ci, col in enumerate(df.columns):
                if any(str(x).startswith(_SIMBOLI_SENZA_WEEKEND) for x in col):
                    df.iloc[[i for i, w in enumerate(we) if w], ci] = float('nan')
            return df
        return df[[not w for w in we]]
    except Exception:
        return df


# ── Future: contratto di riferimento (front month) calcolato dal server ───────────────
# Il continuo di Yahoo (BZ=F, CL=F, HG=F ...) puo' puntare, anche solo sull'ultima barra, a un contratto
# diverso dal front month di riferimento (es. 18/12/2026: BZ=F sul marzo 87,80 invece del febbraio 90,01;
# HG=F sul marzo 5,45 invece del dicembre 5,38; CL=F su CLG27 80,69 invece di CLF27 81,25).
# Per i simboli di _FRONT_CFG: il server calcola quale contratto e' il front month a ogni data (con le
# regole di scadenza ufficiali), sostituisce le barre del contratto corrente e del precedente con quelle
# del contratto specifico e, per le date note, usa il settlement ufficiale (con la precedenza su Yahoo).
# GC=F e' escluso: il suo continuo segue il febbraio dal 30/11 con basis gia' misurato in _ROLL_BASIS_TABLE.
_FRONT_CFG = {
    #            radice, borsa, mesi di consegna,          regola di scadenza
    'BZ=F': dict(base='BZ', suf='NYM', mesi=list(range(1, 13)),    regola='brent'),
    'CL=F': dict(base='CL', suf='NYM', mesi=list(range(1, 13)),    regola='wti'),
    'NG=F': dict(base='NG', suf='NYM', mesi=list(range(1, 13)),    regola='ng'),
    'HG=F': dict(base='HG', suf='CMX', mesi=[3, 5, 7, 9, 12],      regola='terzultimo'),
    'SI=F': dict(base='SI', suf='CMX', mesi=[3, 5, 7, 9, 12],      regola='terzultimo'),
    'PL=F': dict(base='PL', suf='NYM', mesi=[1, 4, 7, 10],         regola='terzultimo'),
    'PA=F': dict(base='PA', suf='NYM', mesi=[3, 6, 9, 12],         regola='terzultimo'),
    'ZC=F': dict(base='ZC', suf='CBT', mesi=[3, 5, 7, 9, 12],      regola='giorno_prima_15'),
    'ZW=F': dict(base='ZW', suf='CBT', mesi=[3, 5, 7, 9, 12],      regola='giorno_prima_15'),
    'ZS=F': dict(base='ZS', suf='CBT', mesi=[1, 3, 5, 7, 8, 9, 11], regola='giorno_prima_15'),
}
_FRONT_UFFICIALE = set(_FRONT_CFG)
# simboli le cui letture storiche vengono corrette: contratto di riferimento e/o settlement ufficiale
_SIMBOLI_CORRETTI = set(_FRONT_CFG)
# Settlement ufficiali (ICE/CME, fonte Reuters o comunicati di Borsa), con la precedenza su Yahoo.
# Si aggiunge una riga per ogni venerdi' quando il settlement ufficiale differisce dal dato Yahoo.
_SETTLEMENT_UFFICIALI = {
    'BZ=F': {'2026-12-11': 84.77, '2026-12-18': 90.01},     # ICE Brent febbraio 2027 (BZG27)
    'CL=F': {'2026-12-18': 81.25},                          # NYMEX WTI gennaio 2027 (CLF27)
    'GC=F': {'2026-12-18': 3677.90},                        # COMEX oro febbraio 2027 (GCG27)
    'PL=F': {'2026-12-18': 1320.60},                        # NYMEX platino gennaio 2027 (PLF27)
    'NG=F': {'2026-12-18': 3.571},                          # NYMEX gas naturale gennaio 2027 (NGF27)
    'ZC=F': {'2026-12-18': 441.25},                         # CBOT mais marzo 2027 (ZCH27)
    'ZW=F': {'2026-12-18': 550.50},                         # CBOT frumento marzo 2027 (ZWH27)
    'ZS=F': {'2026-12-18': 1271.25},                        # CBOT soia gennaio 2027 (ZSF27)
    # HG=F (HGZ26), SI=F (SIZ26), PA=F (PAZ26): settlement ufficiale del dicembre non trovato:
    # vale la barra Yahoo del contratto di riferimento (rif.: marzo SIH27 43,139, PAH27 918,30).
}
_SIMBOLI_CORRETTI |= set(_SETTLEMENT_UFFICIALI)   # es. GC=F: solo settlement ufficiale (il suo continuo e' coerente)
# Giorni di chiusura CME/ICE usati dalle regole di scadenza (solo 2026-12 .. 2027-12)
_FESTIVI_FUTURES = {
    '2026-12-25', '2027-01-01', '2027-01-18', '2027-02-15', '2027-03-26', '2027-05-31', '2027-06-18',
    '2027-07-05', '2027-09-06', '2027-11-25', '2027-12-24',
}
_MESE_FUTURES = {1: 'F', 2: 'G', 3: 'H', 4: 'J', 5: 'K', 6: 'M', 7: 'N', 8: 'Q', 9: 'U', 10: 'V', 11: 'X', 12: 'Z'}
_BRENT_COD_MESE = _MESE_FUTURES
_front_cache = {}


def _giorno_lavorativo(d):
    return d.weekday() < 5 and d.isoformat() not in _FESTIVI_FUTURES


def _lavorativi_indietro(d, n):
    """Il giorno lavorativo che precede d (escluso) di n giorni lavorativi."""
    while n > 0:
        d -= datetime.timedelta(days=1)
        if _giorno_lavorativo(d):
            n -= 1
    return d


def _ultimo_lavorativo(anno, mese):
    import calendar as _c
    d = datetime.date(anno, mese, _c.monthrange(anno, mese)[1])
    while not _giorno_lavorativo(d):
        d -= datetime.timedelta(days=1)
    return d


def _scadenza_future(regola, anno, mese):
    """Ultimo giorno di negoziazione del contratto con consegna nel mese (anno, mese)."""
    pm, pa = (mese - 1, anno) if mese > 1 else (12, anno - 1)           # mese precedente
    if regola == 'brent':          # ICE Brent: ultimo giorno lavorativo del mese M-2
        sm, sa = (mese - 2, anno) if mese > 2 else (mese + 10, anno - 1)
        return _ultimo_lavorativo(sa, sm)
    if regola == 'wti':            # NYMEX WTI: 3 giorni lavorativi prima del 25 del mese M-1
        d = datetime.date(pa, pm, 25)
        while not _giorno_lavorativo(d):
            d -= datetime.timedelta(days=1)
        return _lavorativi_indietro(d, 3)
    if regola == 'ng':             # NYMEX Henry Hub: 3 giorni lavorativi prima del 1 del mese di consegna
        return _lavorativi_indietro(datetime.date(anno, mese, 1), 3)
    if regola == 'terzultimo':     # COMEX/NYMEX metalli: terzultimo giorno lavorativo del mese di consegna
        d = _ultimo_lavorativo(anno, mese)
        return _lavorativi_indietro(d + datetime.timedelta(days=1), 3)
    if regola == 'giorno_prima_15':    # CBOT cereali: giorno lavorativo prima del 15 del mese di consegna
        d = datetime.date(anno, mese, 15)
        return _lavorativi_indietro(d, 1)
    raise ValueError(regola)


def _segmenti_front(sym, oggi, n=2):
    """Ultimi n contratti di riferimento (cronologici): [(ticker Yahoo, primo giorno, ultimo giorno)].
    L'ultimo e' il front month a oggi (primo contratto non ancora scaduto)."""
    cfg = _FRONT_CFG.get(sym)
    if not cfg:
        return []
    contratti = []
    for a in range(oggi.year - 1, oggi.year + 3):
        for m in cfg['mesi']:
            contratti.append((_scadenza_future(cfg['regola'], a, m), a, m))
    contratti.sort()
    fi = next((i for i, c in enumerate(contratti) if c[0] >= oggi), None)
    if fi is None or fi == 0:
        return []
    out = []
    for i in range(max(1, fi - (n - 1)), fi + 1):
        scad, a, m = contratti[i]
        inizio = contratti[i - 1][0] + datetime.timedelta(days=1)
        out.append((f"{cfg['base']}{_MESE_FUTURES[m]}{str(a)[2:]}.{cfg['suf']}", inizio, scad))
    return out


def _brent_front(oggi):
    s = _segmenti_front('BZ=F', oggi, 1)
    return (s[0][0], s[0][1]) if s else (None, None)


def _applica_front(hist, contratto, inizio, ufficiali, contratto_hist, fine=None):
    """Pura (testabile): sostituisce Close dalle date inizio..fine con quelle del contratto e poi con i
    settlement ufficiali; aggiunge le barre mancanti. Ritorna un nuovo DataFrame."""
    import pandas as pd
    if hist is None or len(hist) == 0:
        return hist
    out = hist.copy()
    tz = out.index.tz
    giorni = {d.date().isoformat(): i for i, d in enumerate(out.index)}
    nuove = []
    if contratto_hist is not None and len(contratto_hist):
        ch = contratto_hist.dropna(subset=['Close'])
        for d, riga in ch.iterrows():
            ds = d.date().isoformat()
            if ds < inizio.isoformat() or (fine is not None and ds > fine.isoformat()) or d.weekday() >= 5:
                continue
            if ds in giorni:
                i = giorni[ds]
                out.iloc[i, out.columns.get_loc('Close')] = float(riga['Close'])
                if 'Adj Close' in out.columns:
                    out.iloc[i, out.columns.get_loc('Adj Close')] = float(riga['Close'])
            elif ds > max(giorni):
                nuove.append((ds, riga))
    for ds, riga in nuove:
        idx = pd.Timestamp(ds)
        idx = idx.tz_localize(tz) if tz is not None else idx
        r = {c: (float(riga[c]) if c in riga.index else float('nan')) for c in out.columns}
        out.loc[idx] = pd.Series(r)
    giorni = {d.date().isoformat(): i for i, d in enumerate(out.index)}
    for ds, px in (ufficiali or {}).items():
        if ds in giorni:
            i = giorni[ds]
            vecchio = float(out.iloc[i, out.columns.get_loc('Close')])
            if vecchio and abs(px / vecchio - 1) < 0.03:      # tolleranza anti-errore di battitura
                out.iloc[i, out.columns.get_loc('Close')] = px
                if 'Adj Close' in out.columns:
                    out.iloc[i, out.columns.get_loc('Adj Close')] = px
    return out.sort_index()


def _storico_contratto(ticker):
    ent = _front_cache.get(ticker)
    if ent is None or time.time() - ent[0] > 300:
        try:
            ch = yf.Ticker(ticker).history(period='4mo', auto_adjust=False)
        except Exception:
            ch = None
        if ch is not None and len(ch):
            _front_cache[ticker] = (time.time(), ch)
            ent = _front_cache[ticker]
        elif ent is None:
            return None            # contratto scaduto o non disponibile su Yahoo
    return ent[1]


def _correggi_front_ufficiale(sym, hist):
    """Corregge lo storico di sym con i contratti di riferimento (corrente e precedente) e i
    settlement ufficiali; in caso di problemi restituisce lo storico originale."""
    try:
        if hist is None or len(hist) == 0 or sym not in _SIMBOLI_CORRETTI:
            return hist
        out = hist
        for contratto, inizio, fine in _segmenti_front(sym, datetime.date.today(), 2):
            ch = _storico_contratto(contratto)
            if ch is not None:
                out = _applica_front(out, contratto, inizio, None, ch, fine)
        return _applica_front(out, None, datetime.date(2000, 1, 1), _SETTLEMENT_UFFICIALI.get(sym), None)
    except Exception as e:
        print(f'  [front] correzione {sym} non applicata: {e}', flush=True)
        return hist


def _correggi_download_front(df):
    """Download multiplo: applica la correzione ai simboli di _FRONT_CFG presenti (best effort)."""
    try:
        import pandas as pd
        if df is None or len(df) == 0 or not isinstance(df.columns, pd.MultiIndex):
            return df
        df = df.copy()
        for sym in _SIMBOLI_CORRETTI:
            for lv in (0, 1):
                if sym not in set(df.columns.get_level_values(lv)):
                    continue
                campi = [c for c in df.columns if c[lv] == sym]
                sub = pd.DataFrame({c[1 - lv]: df[c] for c in campi})
                if 'Close' not in sub.columns:
                    continue
                sub = sub.dropna(subset=['Close'])
                fix = _correggi_front_ufficiale(sym, sub)
                for c in campi:
                    if c[1 - lv] in ('Close', 'Adj Close'):
                        for d in fix.index:
                            if d in df.index:
                                df.loc[d, c] = fix.loc[d, 'Close']
        return df
    except Exception:
        return df


def _yf_limita(fn, sem, att, wait, tot):
    """Avvolge fn con un semaforo e le statistiche; riusabile nei test."""
    def _w(*a, **k):
        with _yf_stats_lock:
            _yf_stats[wait] += 1
        sem.acquire()
        with _yf_stats_lock:
            _yf_stats[wait] -= 1
            _yf_stats[att] += 1
            _yf_stats[tot] += 1
        try:
            try:
                _yf_wait_cooldown()
            except NameError:
                pass
            res = fn(*a, **k)
        finally:
            with _yf_stats_lock:
                _yf_stats[att] -= 1
            sem.release()
        # Correzioni dei dati: FUORI dal semaforo (possono fare altre chiamate a Yahoo)
        try:
            if att == 'hist_attive' and a:
                _sym_h = str(getattr(a[0], 'ticker', ''))
                if _sym_h.startswith(_SIMBOLI_SENZA_WEEKEND):
                    res = _senza_weekend(res)
                elif _sym_h in _SIMBOLI_CORRETTI:
                    res = _correggi_front_ufficiale(_sym_h, res)
            elif att == 'dl_attivi':
                _lista = (a[0].replace(',', ' ').split() if a and isinstance(a[0], str) else (list(a[0]) if a and isinstance(a[0], (list, tuple)) else []))
                if any(str(s).startswith(_SIMBOLI_SENZA_WEEKEND) for s in _lista):
                    res = _senza_weekend(res, simboli=True)
                if any(str(s) in _SIMBOLI_CORRETTI for s in _lista):
                    res = _correggi_download_front(res)
        except Exception:
            pass
        return res
    _w._yf_limitata = True
    return _w


try:
    if not getattr(yf.Ticker.history, '_yf_limitata', False):
        yf.Ticker.history = _yf_limita(yf.Ticker.history, threading.BoundedSemaphore(_YF_MAX_PARALLEL),
                                       'hist_attive', 'hist_in_attesa', 'hist_totali')
    if not getattr(yf.download, '_yf_limitata', False):
        yf.download = _yf_limita(yf.download, threading.BoundedSemaphore(_YF_MAX_DOWNLOAD),
                                 'dl_attivi', 'dl_in_attesa', 'dl_totali')
except Exception as _e:
    print(f'  [yf] tetto chiamate non attivato: {_e}')

def _yf_call(fn, timeout=10, default=None):
    """Esegue fn() in un thread daemon con timeout — non blocca mai il thread chiamante."""
    result = [default]
    exc    = [None]
    def _run():
        try:    result[0] = fn()
        except Exception as e: exc[0] = e
    t = threading.Thread(target=_run, daemon=True)
    t.start()
    t.join(timeout=timeout)
    if t.is_alive():
        print(f'  [yf_call] timeout {timeout}s — thread lasciato girare in background')
        return default
    if exc[0] and not isinstance(exc[0], Exception):
        pass  # ignora eccezioni non critiche
    return result[0]

def _yf_history(ticker, timeout=15, **kwargs):
    """Wrapper sicuro per ticker.history() con timeout."""
    import pandas as pd
    r = _yf_call(lambda: ticker.history(**kwargs), timeout=timeout, default=None)
    return r if r is not None else pd.DataFrame()

def _yf_download(*args, timeout=30, **kwargs):
    """Wrapper sicuro per yf.download() con timeout."""
    import pandas as pd
    r = _yf_call(lambda: yf.download(*args, **kwargs), timeout=timeout, default=None)
    return r if r is not None else pd.DataFrame()

_yf_cooldown_until = 0.0   # timestamp: se > now, aspetta prima di fare richieste YF
_yf_cooldown_lock  = threading.Lock()

# ── Reset automatico crumb Yahoo Finance ogni 2 ore ───────────────────────────
# Il crumb (token di sessione) scade periodicamente → 401 "Invalid Crumb" su tutte
# le richieste. Il reset forza yfinance a ottenerne uno nuovo senza riavviare il server.
def _yf_reset_crumb():
    try:
        import requests
        session = requests.Session()
        session.headers.update({'User-Agent': 'Mozilla/5.0'})
        # Endpoint pubblico Yahoo Finance: richiesta di handshake che rigenera il crumb
        session.get('https://finance.yahoo.com', timeout=10)
        # Resetta la sessione interna di yfinance
        if hasattr(yf, 'shared') and hasattr(yf.shared, '_session'):
            yf.shared._session = None
        print(f'  [crumb] reset sessione Yahoo Finance — {time.strftime("%H:%M:%S")}')
    except Exception as e:
        print(f'  [crumb] reset fallito (non critico): {e}')

def _schedule_crumb_reset():
    """Avvia un thread daemon che resetta il crumb ogni 2 ore."""
    def _loop():
        while True:
            time.sleep(7200)   # 2 ore
            _yf_reset_crumb()
    t = threading.Thread(target=_loop, daemon=True, name='crumb-reset')
    t.start()

_schedule_crumb_reset()

def _yf_wait_cooldown():
    """Aspetta se siamo in cooldown da rate limit."""
    with _yf_cooldown_lock:
        wait = _yf_cooldown_until - time.time()
    if wait > 0:
        time.sleep(wait)

def _yf_set_cooldown(seconds=15):
    """Imposta un cooldown globale dopo un rate limit 429."""
    with _yf_cooldown_lock:
        global _yf_cooldown_until
        _yf_cooldown_until = max(_yf_cooldown_until, time.time() + seconds)

def is_rate_limit_error(e):
    s = str(e).lower()
    return '429' in s or 'too many' in s or 'rate limit' in s or 'rate-limit' in s

def _is_market_hours():
    """Restituisce True solo se almeno un mercato rilevante potrebbe essere aperto.
    Weekend e notte → False: i dati storici di ieri sono già quelli definitivi,
    inutile fare fast_info per ogni simbolo rallentando il caricamento."""
    now_utc = datetime.datetime.utcnow()
    if now_utc.weekday() >= 5:   # sabato=5, domenica=6
        return False
    h = now_utc.hour
    # Europa apre ~7 UTC, USA chiude ~21 UTC
    return 7 <= h <= 21

# Helper resample mensile — compatibile pandas <2.2 ('M') e >=2.2 ('ME')
def _resample_month_end(series):
    try:
        return series.resample('ME').last().dropna()   # pandas >= 2.2
    except Exception:
        return series.resample('M').last().dropna()    # pandas < 2.2 fallback

# Cache: chiave = "symbol|period|interval"
_cache = {}
_cache_lock = threading.Lock()
CACHE_TTL = 900   # 15 minuti (era 5 — riduce carico CPU/Railway)
CACHE_TTL_LONG = 3600  # 1 ora per 2Y/3Y/5Y/max

# Cache per fondamentali, news, calendario, AI
_fund_cache    = {}; _fund_lock    = threading.Lock(); FUND_TTL    = 7200   # 2h (era 1h)
_news_cache    = {}; _news_lock    = threading.Lock(); NEWS_TTL    = 1800   # 30min (era 15)
_cal_cache     = {}; _cal_lock     = threading.Lock(); CAL_TTL     = 3600   # 1h (era 30min)
_monthly_cache = {}; _monthly_lock = threading.Lock(); MONTHLY_TTL = 7200   # 2h (era 1h)
_weekly_cache  = {}; _weekly_lock  = threading.Lock(); WEEKLY_TTL  = 7200   # 2h (era 1h)

# ── Liste preferiti condivise (sync multi-PC) ──────────────────────────────
# LISTS_PATH può essere impostato come variabile d'ambiente Railway (es. /data/lists.json)
# per usare un Volume persistente che sopravvive ai deploy.
# Se non impostato, usa il file locale (non persiste su Railway tra deploy).
_LISTS_PATH_ENV = os.environ.get('LISTS_PATH', '')
LISTS_FILE = _LISTS_PATH_ENV if _LISTS_PATH_ENV else os.path.join(os.path.dirname(__file__), 'lists.json')

_lists_lock = threading.Lock()
_LISTS_DEFAULT = {
    'mm_fav': [], 'mm_fav2': [], 'mm_fav3': [], 'mm_fav4': [], 'mm_fav5': [],
    'mm_fav_name': 'Lista 1', 'mm_fav2_name': 'Lista 2',
    'mm_fav3_name': 'Lista 3', 'mm_fav4_name': 'Lista 4', 'mm_fav5_name': 'Lista 5',
}

def _load_lists():
    try:
        if os.path.exists(LISTS_FILE):
            with open(LISTS_FILE, 'r') as f:
                data = json.load(f)
                return {**_LISTS_DEFAULT, **data}
    except Exception:
        pass
    return dict(_LISTS_DEFAULT)

def _save_lists(data):
    try:
        # Crea la cartella padre se non esiste (es. /data su Railway)
        os.makedirs(os.path.dirname(LISTS_FILE) or '.', exist_ok=True)
        with open(LISTS_FILE, 'w') as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        print(f'  [lists] errore salvataggio: {e}')

_lists_data = _load_lists()
print(f'  [lists] file={LISTS_FILE} | fav:{len(_lists_data["mm_fav"])} fav2:{len(_lists_data["mm_fav2"])} fav3:{len(_lists_data["mm_fav3"])} fav4:{len(_lists_data["mm_fav4"])} fav5:{len(_lists_data["mm_fav5"])}')
# ───────────────────────────────────────────────────────────────────────────
_ma_cache      = {}; _ma_lock      = threading.Lock(); MA_TTL      = 900    # 15min (era 5)
_seasonal_cache= {}; _seasonal_lock= threading.Lock(); SEASONAL_TTL= 43200  # 12h (era 6h)
_corr_cache  = {}; _corr_lock  = threading.Lock(); CORR_TTL  = 7200    # 2h (era 30min)
_rss_cache   = {}; _rss_lock   = threading.Lock(); RSS_TTL   = 1800    # 30min (era 10)
_macro_cache     = {}; _macro_lock     = threading.Lock(); MACRO_TTL     = 7200   # 2h (era 15min)
_sovereign_cache = {}; _sovereign_lock = threading.Lock(); SOVEREIGN_TTL = 7200   # 2h (era 30min)
_global_yields_cache = None; _global_yields_ts = 0.0; GLOBAL_YIELDS_TTL = 3600   # 1h (era 15min)
_ecb_irs_cache = {}; _ecb_irs_ts = 0.0; ECB_IRS_TTL = 86400  # 24h (dati mensili ECB)
_macro_live_cache = None; _macro_live_ts = 0.0; MACRO_LIVE_TTL = 7200   # 2h (era 30min)
# ISIN cache — permanente (ISIN non cambia mai)


def fetch_symbol(symbol, period='3mo', interval='1d'):
    cache_key = f'{symbol}|{period}|{interval}'
    ttl = CACHE_TTL if period in ('3mo', '6mo', '1mo') else CACHE_TTL_LONG

    with _cache_lock:
        cached = _cache.get(cache_key)
        if cached and (time.time() - cached['ts']) < ttl:
            return cached['data']

    # Mappa periodi lunghi → anni (il parametro period= di yfinance è inaffidabile per periodi >3mo)
    LONG_PERIODS = {'1y': 1, '2y': 2, '3y': 3, '5y': 5, '10y': 10}

    try:
        ticker = yf.Ticker(symbol)
        today  = datetime.date.today()
        if period in LONG_PERIODS:
            start = today.replace(year=today.year - LONG_PERIODS[period])
            hist  = _yf_history(ticker, timeout=20, start=start, end=today, interval=interval, auto_adjust=False)
        elif period == 'max':
            hist  = _yf_history(ticker, timeout=25, start='1970-01-01', end=today, interval=interval, auto_adjust=False)
        else:
            hist  = _yf_history(ticker, timeout=15, period=period, interval=interval, auto_adjust=False)
        if hist is None or hist.empty:
            return {'error': f'Nessun dato per {symbol} (timeout o dati mancanti)'}
        info   = ticker.fast_info

        closes     = hist['Close'].tolist()
        opens      = hist['Open'].tolist()
        highs      = hist['High'].tolist()
        lows       = hist['Low'].tolist()
        volumes    = [int(v) if v == v else 0 for v in hist['Volume'].tolist()]
        timestamps = [int(dt.timestamp()) for dt in hist.index]
        cur_price  = float(info.last_price) if hasattr(info, 'last_price') and info.last_price else closes[-1]
        prev_close = float(info.previous_close) if hasattr(info, 'previous_close') and info.previous_close else (closes[-2] if len(closes) > 1 else None)
        cur_time   = int(hist.index[-1].timestamp())
        tz         = str(hist.index.tz) if hist.index.tz else 'UTC'

        # Rendimento (yield) — solo per fetch principale (non per periodi lunghi del grafico)
        yield_pct = None
        if period in ('3mo', '6mo'):
            try:
                full_info = _yf_call(lambda: ticker.info, timeout=10, default={}) or {}
                raw = (full_info.get('yield') or full_info.get('dividendYield')
                       or full_info.get('trailingAnnualDividendYield'))
                if raw and raw > 0:
                    yield_pct = round(raw * 100, 3)
            except Exception:
                pass
            # Fallback: calcola yield da dividendi degli ultimi 12 mesi
            if yield_pct is None:
                try:
                    divs = _yf_call(lambda: ticker.dividends, timeout=8, default=None)
                    if divs is not None and not divs.empty:
                        annual_div = float(divs.last('365D').sum())
                        if annual_div > 0 and cur_price > 0:
                            yield_pct = round(annual_div / cur_price * 100, 2)
                except Exception:
                    pass

        data = {
            'meta': {
                'regularMarketPrice': cur_price,
                'chartPreviousClose': prev_close,
                'regularMarketTime':  cur_time,
                'exchangeTimezoneName': tz,
                'currency': getattr(info, 'currency', 'N/A'),
            },
            'timestamp': timestamps,
            'closes':    closes,
            'opens':     opens,
            'highs':     highs,
            'lows':      lows,
            'volumes':   volumes,
            'yield_pct': yield_pct,
        }

        with _cache_lock:
            _cache[cache_key] = {'data': data, 'ts': time.time()}
        return data

    except Exception as e:
        return {'error': str(e)}


def fetch_batch_bulk(symbols, period='3mo', interval='1d'):
    """Scarica tutti i simboli con una sola chiamata yf.download() — molto più veloce."""
    results = {}
    to_fetch = []
    ttl = CACHE_TTL if period in ('3mo', '6mo', '1mo') else CACHE_TTL_LONG

    with _cache_lock:
        for sym in symbols:
            key = f'{sym}|{period}|{interval}'
            c = _cache.get(key)
            if c and (time.time() - c['ts']) < ttl:
                results[sym] = c['data']
            else:
                to_fetch.append(sym)

    if not to_fetch:
        return results

    LONG_PERIODS = {'1y': 1, '2y': 2, '3y': 3, '5y': 5, '10y': 10}
    today = datetime.date.today()

    def safe_float(v):
        try:
            f = float(v)
            return None if f != f else f  # NaN → None
        except Exception:
            return None

    try:
        if period in LONG_PERIODS:
            start = today.replace(year=today.year - LONG_PERIODS[period])
            raw = _yf_download(to_fetch, start=str(start), end=str(today),
                              interval=interval, auto_adjust=False,
                              group_by='ticker', progress=False, threads=True)
        elif period == 'max':
            raw = _yf_download(to_fetch, start='1970-01-01', end=str(today),
                              interval=interval, auto_adjust=False,
                              group_by='ticker', progress=False, threads=True)
        else:
            # 400 giorni garantisce: priceAtDec31 (fine anno prec.) + p180 (118 barre) + p365 (240 barre)
            start = today - datetime.timedelta(days=400)
            end   = today + datetime.timedelta(days=1)
            raw = _yf_download(to_fetch, start=str(start), end=str(end),
                              interval=interval, auto_adjust=False,
                              group_by='ticker', progress=False, threads=True)
        if raw is None or raw.empty:
            raise Exception('timeout o dati vuoti da yf.download')
    except Exception as e:
        print(f'  [batch] yf.download fallito ({e}), uso fetch individuale a chunk')
        if is_rate_limit_error(e):
            _yf_set_cooldown(20)
        # Suddividi in chunk da 15 con pausa tra chunk per evitare rate limit
        CHUNK = 15
        for i in range(0, len(to_fetch), CHUNK):
            chunk = to_fetch[i:i + CHUNK]
            _yf_wait_cooldown()
            with ThreadPoolExecutor(max_workers=3) as ex:
                futures = {ex.submit(fetch_symbol, sym, period, interval): sym for sym in chunk}
                for future in as_completed(futures):
                    sym = futures[future]
                    try:
                        results[sym] = future.result()
                    except Exception as e2:
                        if is_rate_limit_error(e2):
                            _yf_set_cooldown(20)
                        results[sym] = {'error': str(e2)}
            if i + CHUNK < len(to_fetch):
                time.sleep(1)   # pausa 1s tra chunk
        return results

    import pandas as pd
    is_multi = isinstance(raw.columns, pd.MultiIndex)

    for sym in to_fetch:
        try:
            if is_multi:
                try:
                    hist = raw[sym].copy()
                except KeyError:
                    results[sym] = {'error': f'Nessun dato per {sym}'}
                    continue
            else:
                hist = raw.copy()

            hist = hist.dropna(subset=['Close'])
            if hist.empty:
                results[sym] = {'error': f'Nessun dato per {sym}'}
                continue

            closes     = [safe_float(v) for v in hist['Close'].tolist()]
            opens      = [safe_float(v) for v in hist['Open'].tolist()]
            highs      = [safe_float(v) for v in hist['High'].tolist()]
            lows       = [safe_float(v) for v in hist['Low'].tolist()]
            volumes    = [int(v) if v == v else 0 for v in hist['Volume'].tolist()]
            timestamps = [int(dt.timestamp()) for dt in hist.index]

            # prev_close = ultimo close storico (sempre il giorno prima dell'ultimo bar)
            # cur_price  = last close dal download — potrebbe essere ieri se borsa aperta oggi
            cur_price  = closes[-1]
            prev_close = closes[-2] if len(closes) > 1 else None
            cur_time   = timestamps[-1]
            tz         = str(hist.index.tz) if hist.index.tz else 'UTC'

            data = {
                'meta': {
                    'regularMarketPrice':   cur_price,
                    'chartPreviousClose':   prev_close,
                    'regularMarketTime':    cur_time,
                    'exchangeTimezoneName': tz,
                    'currency': 'N/A',
                    '_stale': False,  # verrà marcato True se i dati sono di ieri
                },
                'timestamp': timestamps,
                'closes':    closes,
                'opens':     opens,
                'highs':     highs,
                'lows':      lows,
                'volumes':   volumes,
                'yield_pct': None,
            }

            # Marca come stale se l'ultimo bar non è di oggi
            today_midnight = int(datetime.datetime.combine(today, datetime.time.min).timestamp())
            if cur_time < today_midnight:
                data['meta']['_stale'] = True

            results[sym] = data
            with _cache_lock:
                _cache[f'{sym}|{period}|{interval}'] = {'data': data, 'ts': time.time()}

        except Exception as e:
            results[sym] = {'error': str(e)}

    # ── Aggiornamento prezzi real-time per simboli con dati stantii ────────
    # Se l'ultimo bar storico è di ieri (borsa ancora aperta oggi), prova a
    # ottenere il prezzo live tramite fast_info (quota real-time / 15min delay).
    stale_syms = [s for s in to_fetch
                  if isinstance(results.get(s), dict) and results[s].get('meta', {}).get('_stale')]
    # Salta fast_info fuori orario di mercato (weekend/notte): i dati di ieri
    # sono già quelli definitivi — inutile fare 400 chiamate individuali e rallentare il load.
    if stale_syms and not _is_market_hours():
        print(f'  [batch] {len(stale_syms)} simboli stale ma mercati chiusi — skip fast_info')
        stale_syms = []
    if stale_syms:
        print(f'  [batch] {len(stale_syms)} simboli con dati di ieri → fetch real-time prices')

        def _rt_price(sym):
            try:
                with _yf_semaphore:
                    _yf_wait_cooldown()
                    fi = yf.Ticker(sym).fast_info
                    price = getattr(fi, 'last_price', None)
                    prev  = getattr(fi, 'previous_close', None)
                    ts    = getattr(fi, 'last_fetch_time', None) or time.time()
                    if price and float(price) > 0:
                        return sym, float(price), float(prev) if prev else None, int(ts)
            except Exception as e:
                if is_rate_limit_error(e):
                    _yf_set_cooldown(15)
            return sym, None, None, None

        with ThreadPoolExecutor(max_workers=min(len(stale_syms), 4)) as pool:
            rt_res = list(pool.map(_rt_price, stale_syms))

        for sym, rt_price, rt_prev, rt_ts in rt_res:
            if rt_price and sym in results and isinstance(results[sym], dict):
                m = results[sym]['meta']
                # prev_close corretto = storico close di ieri (già in chartPreviousClose)
                # cur_price aggiornato = real-time
                m['regularMarketPrice'] = rt_price
                m['regularMarketTime']  = rt_ts or int(time.time())
                m['_stale'] = False
                print(f'  [rt] {sym}: {rt_price:.4f}')
                # Aggiorna cache con prezzo live
                key = f'{sym}|{period}|{interval}'
                with _cache_lock:
                    if key in _cache:
                        _cache[key]['data']['meta']['regularMarketPrice'] = rt_price
                        _cache[key]['data']['meta']['regularMarketTime']  = m['regularMarketTime']

    return results


def fetch_ma_batch(symbols):
    """Calcola MA50/MA200 per una lista di simboli — cache 5 min.
    Scarica 365 giorni di dati per avere ≥200 barre di borsa.
    Restituisce {sym: {above50: bool|null, above200: bool|null, ma50: float|null, ma200: float|null}}
    """
    results = {}
    to_fetch = []

    with _ma_lock:
        for sym in symbols:
            c = _ma_cache.get(sym)
            if c and (time.time() - c['ts']) < MA_TTL:
                results[sym] = c['data']
            else:
                to_fetch.append(sym)

    if not to_fetch:
        return results

    today = datetime.date.today()
    start = today - datetime.timedelta(days=365)

    def safe_float(v):
        try:
            f = float(v)
            return None if f != f else f  # NaN → None
        except Exception:
            return None

    def calc_ma(sym, closes):
        n = len(closes)
        if n == 0:
            return {'above50': None, 'above200': None, 'ma50': None, 'ma200': None}
        cur   = closes[-1]
        ma50  = round(sum(closes[-50:])  / 50,  6) if n >= 50  else None
        ma200 = round(sum(closes[-200:]) / 200, 6) if n >= 200 else None
        return {
            'above50':  (cur > ma50)  if ma50  is not None else None,
            'above200': (cur > ma200) if ma200 is not None else None,
            'ma50':     ma50,
            'ma200':    ma200,
            'cur':      round(cur, 6),
        }

    try:
        import pandas as pd
        raw = _yf_download(
            to_fetch,
            start=str(start),
            end=str(today + datetime.timedelta(days=1)),
            interval='1d',
            auto_adjust=False,
            group_by='ticker',
            progress=False,
            threads=True,
        )
        if raw is None or raw.empty:
            raise Exception('timeout o dati vuoti da yf.download per MA')

        is_multi = isinstance(raw.columns, pd.MultiIndex)

        for sym in to_fetch:
            try:
                if is_multi:
                    try:
                        hist = raw[sym].copy()
                    except KeyError:
                        data = {'above50': None, 'above200': None, 'ma50': None, 'ma200': None}
                        results[sym] = data
                        with _ma_lock:
                            _ma_cache[sym] = {'data': data, 'ts': time.time()}
                        continue
                else:
                    hist = raw.copy()

                hist   = hist.dropna(subset=['Close'])
                closes = [safe_float(v) for v in hist['Close'].tolist()]
                closes = [c for c in closes if c is not None]

                data = calc_ma(sym, closes)
                results[sym] = data
                with _ma_lock:
                    _ma_cache[sym] = {'data': data, 'ts': time.time()}

            except Exception as e:
                data = {'above50': None, 'above200': None, 'ma50': None, 'ma200': None}
                results[sym] = data

    except Exception as e:
        print(f'  [ma] yf.download fallito ({e}), uso fetch individuale')

        def _fetch_one(sym):
            try:
                today_l = datetime.date.today()
                start_l = today_l - datetime.timedelta(days=365)
                _tk = yf.Ticker(sym)
                hist = _yf_history(_tk, timeout=12, start=str(start_l), end=str(today_l),
                    interval='1d', auto_adjust=False)
                if hist.empty:
                    return sym, {'above50': None, 'above200': None, 'ma50': None, 'ma200': None}
                closes = [float(v) for v in hist['Close'].tolist() if v == v]
                return sym, calc_ma(sym, closes)
            except Exception:
                return sym, {'above50': None, 'above200': None, 'ma50': None, 'ma200': None}

        with ThreadPoolExecutor(max_workers=4) as ex:
            for sym, data in ex.map(_fetch_one, to_fetch):
                results[sym] = data
                with _ma_lock:
                    _ma_cache[sym] = {'data': data, 'ts': time.time()}

    return results


def fetch_fundamentals(symbol):
    """Dati fondamentali via yfinance — cache 1h."""
    with _fund_lock:
        c = _fund_cache.get(symbol)
        if c and (time.time() - c['ts']) < FUND_TTL:
            return c['data']
    import math
    info = None
    t = yf.Ticker(symbol)
    for attempt in range(3):
        _yf_wait_cooldown()
        try:
            with _yf_semaphore:
                info = _yf_call(lambda: t.info, timeout=25)
            if info is None:
                wait = 3 * (attempt + 1)
                print(f'  [fundamentals] timeout t.info per {symbol}, retry {attempt+1} fra {wait}s')
                time.sleep(wait)
                continue
            # yfinance a volte restituisce una stringa di errore come valore
            if not info or (isinstance(list(info.values())[0] if info else None, str) and 'Too Many' in str(list(info.values())[0])):
                raise Exception('Too Many Requests')
            break   # successo
        except Exception as e:
            if is_rate_limit_error(e):
                wait = 2 ** (attempt + 1)  # 2s, 4s, 8s
                print(f'  [fundamentals] rate limit {symbol}, retry {attempt+1} fra {wait}s')
                _yf_set_cooldown(wait)
                time.sleep(wait)
                continue
            # Errore non-rate-limit: esci subito
            return {'error': str(e)}
    else:
        return {'error': 'Timeout dati fondamentali. Riprova.'}
    if info is None:
        return {'error': 'Nessun dato disponibile.'}
    try:
        dy   = info.get('dividendYield')
        tady = info.get('trailingAnnualDividendYield')
        # dividendYield da Yahoo Finance è GIÀ in formato percentuale (0.38=0.38%, 4.71=4.71%)
        # NON moltiplicare per 100!
        # trailingAnnualDividendYield è in decimale (0.003767=0.377%) → usato come validazione
        # Fonte primaria: trailingAnnualDividendYield (affidabile, 12 mesi reali)
        # Fallback: dividendYield diretto se trailing è zero (es. dividendi speciali)
        dy_norm = None
        if tady and tady > 0:
            candidate = round(tady * 100, 2)
            if candidate <= 25:
                dy_norm = candidate
        elif dy and 0 < dy <= 25:
            dy_norm = round(dy, 2)
        data = {
            'trailingPE':        info.get('trailingPE'),
            'forwardPE':         info.get('forwardPE'),
            'priceToBook':       info.get('priceToBook'),
            'dividendYield':     dy_norm,
            'marketCap':         info.get('marketCap'),
            'beta':              info.get('beta'),
            'fiftyTwoWeekHigh':  info.get('fiftyTwoWeekHigh'),
            'fiftyTwoWeekLow':   info.get('fiftyTwoWeekLow'),
            'volume':            info.get('volume'),
            'avgVolume':         info.get('averageVolume'),
            'totalExpenseRatio': info.get('annualReportExpenseRatio'),
            'currency':          info.get('currency'),
            'description':       _translate_it((info.get('longBusinessSummary') or '')[:800]),
            'sector':            info.get('sector'),
            'industry':          info.get('industry'),
            'country':           info.get('country'),
            'website':           info.get('website'),
            'profitMargins':     info.get('profitMargins'),
            'revenueGrowth':     info.get('revenueGrowth'),
            'earningsGrowth':    info.get('earningsGrowth'),
        }

        # ── Ultimi 4 trimestri (conto economico) ──────────────────
        try:
            qi = _yf_call(lambda: t.quarterly_income_stmt, timeout=10)
            quarters = []
            if qi is not None and not qi.empty and len(qi.columns) > 0:
                for col in list(qi.columns[:4]):
                    def _safe(row_name, _col=col):
                        try:
                            v = qi.loc[row_name, _col]
                            return None if (v is None or (isinstance(v, float) and math.isnan(v))) else float(v)
                        except Exception:
                            return None
                    eps = _safe('Diluted EPS') or _safe('Basic EPS')
                    quarters.append({
                        'date':      col.strftime('%Y-%m-%d') if hasattr(col, 'strftime') else str(col)[:10],
                        'revenue':   _safe('Total Revenue'),
                        'netIncome': _safe('Net Income'),
                        'opIncome':  _safe('Operating Income'),
                        'eps':       eps,
                    })
            data['quarters'] = quarters
        except Exception:
            data['quarters'] = []

        # ── Prossima trimestrale (calendar) ───────────────────────
        try:
            import datetime
            today  = datetime.date.today()
            cal    = _yf_call(lambda: t.calendar, timeout=8) or {}
            dates  = cal.get('Earnings Date', [])
            # Prendi solo date FUTURE (ignora quelle già passate)
            future = [d for d in dates if hasattr(d, 'strftime') and d >= today]
            next_d = future[0] if future else None
            if next_d:
                data['nextEarnings'] = {
                    'date':    next_d.strftime('%Y-%m-%d'),
                    'epsAvg':  cal.get('Earnings Average'),
                    'epsHigh': cal.get('Earnings High'),
                    'epsLow':  cal.get('Earnings Low'),
                    'revAvg':  cal.get('Revenue Average'),
                    'revHigh': cal.get('Revenue High'),
                    'revLow':  cal.get('Revenue Low'),
                }
            else:
                data['nextEarnings'] = {}
        except Exception:
            data['nextEarnings'] = {}

        # ── Storico dividendi ultimi 3 anni ──────────────────
        try:
            import datetime as _dt
            three_yrs_ago = _dt.date.today() - _dt.timedelta(days=3*366)
            div_series = _yf_call(lambda: t.dividends, timeout=10)
            div_history = []
            if div_series is not None and not div_series.empty:
                for dt_idx, amount in div_series.items():
                    try:
                        d_date = dt_idx.date() if hasattr(dt_idx, 'date') else _dt.date.fromisoformat(str(dt_idx)[:10])
                        if d_date >= three_yrs_ago:
                            div_history.append({'date': d_date.strftime('%Y-%m-%d'), 'amount': round(float(amount), 4)})
                    except Exception:
                        pass
            div_history.sort(key=lambda x: x['date'], reverse=True)
            data['dividendsHistory'] = div_history
        except Exception:
            data['dividendsHistory'] = []

        # Ex-dividend date, dividend rate, last dividend
        try:
            import datetime as _dt
            ex_ts = info.get('exDividendDate')
            data['exDividendDate']   = _dt.datetime.utcfromtimestamp(ex_ts).strftime('%Y-%m-%d') if ex_ts else None
            last_ts = info.get('lastDividendDate')
            data['lastDividendDate'] = _dt.datetime.utcfromtimestamp(last_ts).strftime('%Y-%m-%d') if last_ts else None
            data['dividendRate']     = info.get('dividendRate')
            data['lastDivValue']     = info.get('lastDividendValue')
        except Exception:
            data['exDividendDate'] = None
            data['lastDividendDate'] = None
            data['dividendRate'] = None
            data['lastDivValue'] = None

        # ── Consensus analisti ────────────────────────────────
        # Fonte primaria: info (può essere vuota su alcuni ambienti)
        data['analystConsensus'] = info.get('recommendationKey')
        data['analystCount']     = info.get('numberOfAnalystOpinions')
        data['analystScore']     = info.get('recommendationMean')
        data['targetMean']       = info.get('targetMeanPrice')
        data['targetHigh']       = info.get('targetHighPrice')
        data['targetLow']        = info.get('targetLowPrice')
        data['targetMedian']     = info.get('targetMedianPrice')

        # Fallback prezzi target: t.analyst_price_targets (yfinance 1.x, più affidabile)
        try:
            apt = t.analyst_price_targets
            if isinstance(apt, dict) and apt:
                if not data['targetMean']:  data['targetMean']   = apt.get('mean')
                if not data['targetHigh']:  data['targetHigh']   = apt.get('high')
                if not data['targetLow']:   data['targetLow']    = apt.get('low')
                if not data['targetMedian']:data['targetMedian'] = apt.get('median')
        except Exception:
            pass

        # Trend mensile (ultimi 4 mesi) + breakdown corrente
        try:
            rec = t.recommendations_summary
            if rec is not None and not rec.empty and 'period' in rec.columns:
                def _ri(r, col):
                    try: return int(r.get(col, 0) or 0)
                    except: return 0
                trend = []
                for _, r in rec.iterrows():
                    trend.append({
                        'period':    str(r.get('period', '')),
                        'strongBuy': _ri(r,'strongBuy'),
                        'buy':       _ri(r,'buy'),
                        'hold':      _ri(r,'hold'),
                        'sell':      _ri(r,'sell'),
                        'strongSell':_ri(r,'strongSell'),
                    })
                data['analystTrend'] = trend
                # Breakdown corrente = periodo 0m (o primo disponibile)
                curr_rows = rec[rec['period'] == '0m']
                if curr_rows.empty: curr_rows = rec.iloc[:1]
                curr = curr_rows.iloc[0]
                bd = {
                    'strongBuy':  _ri(curr,'strongBuy'),
                    'buy':        _ri(curr,'buy'),
                    'hold':       _ri(curr,'hold'),
                    'sell':       _ri(curr,'sell'),
                    'strongSell': _ri(curr,'strongSell'),
                }
                data['analystBreakdown'] = bd
                # Fallback consensus da breakdown se info non lo ha
                if not data['analystConsensus']:
                    total = sum(bd.values())
                    if total > 0:
                        if not data['analystCount']: data['analystCount'] = total
                        sb = bd['strongBuy']; b = bd['buy']; h = bd['hold']
                        s = bd['sell'];      ss = bd['strongSell']
                        bulls = sb + b; bears = s + ss
                        if bulls / total >= 0.6:   data['analystConsensus'] = 'buy'
                        elif bears / total >= 0.5: data['analystConsensus'] = 'sell'
                        else:                      data['analystConsensus'] = 'hold'
                        # Score sintetico 1-5
                        if not data['analystScore']:
                            data['analystScore'] = round(
                                (1*sb + 2*b + 3*h + 4*s + 5*ss) / total, 2)
            else:
                data['analystTrend']     = []
                data['analystBreakdown'] = {}
        except Exception:
            data['analystTrend']     = []
            data['analystBreakdown'] = {}

        # Azioni recenti firma per firma (upgrades / downgrades)
        try:
            ud = t.upgrades_downgrades
            if ud is not None and not ud.empty:
                actions = []
                for dt, row in ud.head(25).iterrows():
                    actions.append({
                        'date':      dt.strftime('%Y-%m-%d') if hasattr(dt,'strftime') else str(dt)[:10],
                        'firm':      str(row.get('Firm','') or ''),
                        'toGrade':   str(row.get('ToGrade','') or ''),
                        'fromGrade': str(row.get('FromGrade','') or ''),
                        'action':    str(row.get('Action','') or '').lower(),
                    })
                data['analystActions'] = actions
            else:
                data['analystActions'] = []
        except Exception:
            data['analystActions'] = []

    except Exception as e:
        data = {'error': str(e)}
    with _fund_lock:
        _fund_cache[symbol] = {'data': data, 'ts': time.time()}
    return data




def _translate_it(text):
    """Traduce in italiano via Google Translate (API pubblica, nessuna chiave)."""
    if not text or len(text.strip()) < 4:
        return text
    try:
        import requests as req
        r = req.get(
            'https://translate.googleapis.com/translate_a/single',
            params={'client': 'gtx', 'sl': 'auto', 'tl': 'it', 'dt': 't', 'q': text[:800]},
            timeout=5, headers={'User-Agent': 'Mozilla/5.0'}
        )
        data = r.json()
        return ''.join(seg[0] for seg in data[0] if seg[0])
    except Exception:
        return text


def _symbol_to_query(symbol):
    """Converte ticker in keyword di ricerca per indici/valute/ETF."""
    import re
    s = symbol.upper()
    s = re.sub(r'^\^', '', s)             # ^GSPC → GSPC
    s = re.sub(r'=X$', '', s)             # EURUSD=X → EURUSD
    s = re.sub(r'=F$', '', s)             # GC=F → GC
    s = re.sub(r'-[A-Z]{3}$', '', s)      # BTC-USD → BTC
    s = re.sub(r'\.[A-Z0-9]+$', '', s)    # FTSEMIB.MI → FTSEMIB, AEEM.PA → AEEM
    s = re.sub(r'-[A-Z]$', '', s)         # DX-Y → DX
    return s.strip()


def _parse_news_item(n):
    """Estrae titolo/url/publisher da un news item (formato vecchio o nuovo)."""
    cnt       = n.get('content', {}) or {}
    title     = cnt.get('title')    or n.get('title', '')
    summary   = (cnt.get('summary') or n.get('summary', ''))[:250]
    # URL: canonicalUrl (formato nuovo) → link (formato vecchio) → stringa vuota
    canon     = cnt.get('canonicalUrl') or {}
    url       = (canon.get('url') if canon else None) or n.get('link', '') or ''
    publisher = (cnt.get('provider') or {}).get('displayName') \
                if cnt.get('provider') else n.get('publisher', '')
    pub_time  = cnt.get('pubDate') or n.get('providerPublishTime', '')
    return title, summary, url, publisher or '', pub_time


def fetch_correlation(symbols, days=252):
    """Matrice di correlazione rendimenti giornalieri — cache 30 min.
    Usa yf.download() per allineare correttamente le date cross-exchange."""
    import pandas as pd
    import warnings
    symbols = [s for s in symbols if s][:40]
    if len(symbols) < 2:
        return {'error': 'Servono almeno 2 strumenti'}
    cache_key = f"{','.join(sorted(symbols))}|{days}"
    with _corr_lock:
        c = _corr_cache.get(cache_key)
        if c and (time.time() - c['ts']) < CORR_TTL:
            return c['data']
    try:
        today    = datetime.date.today()
        start    = today - datetime.timedelta(days=days + 60)
        end_date = today + datetime.timedelta(days=1)

        # yf.download allinea automaticamente tutte le serie per data di calendario,
        # evitando il problema di timestamp con fusi orari diversi per borsa.
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            raw = _yf_download(
                symbols, start=str(start), end=str(end_date),
                interval='1d', auto_adjust=False,
                group_by='ticker', progress=False, threads=True,
                timeout=35
            )
        if raw is None or raw.empty:
            return {'error': 'Timeout download dati correlazione'}

        is_multi = isinstance(raw.columns, pd.MultiIndex)
        prices = {}
        for sym in symbols:
            try:
                col = raw[sym]['Close'] if is_multi else raw['Close']
                col = col.dropna()
                if len(col) > 20:
                    prices[sym] = col
            except Exception:
                pass

        if len(prices) < 2:
            result = {'error': 'Dati storici insufficienti'}
        else:
            df      = pd.DataFrame(prices).dropna(how='all')
            returns = df.pct_change().dropna(how='all')
            corr    = returns.corr()
            valid   = [s for s in symbols if s in corr.columns
                       and not corr[s].isna().all()]
            matrix  = []
            for s1 in valid:
                row = []
                for s2 in valid:
                    try:
                        v = corr.loc[s1, s2]
                        row.append(None if pd.isna(v) else round(float(v), 2))
                    except Exception:
                        row.append(None)
                matrix.append(row)
            result = {'symbols': valid, 'matrix': matrix, 'days': days}
    except Exception as e:
        result = {'error': str(e)}
    with _corr_lock:
        _corr_cache[cache_key] = {'data': result, 'ts': time.time()}
    return result


RSS_SOURCES = [
    # ── Italiane ─────────────────────────────────────────────────────────────
    # Sole 24 Ore e Milano Finanza hanno rimosso i feed diretti → via Google News
    {'url':'https://news.google.com/rss/search?q=sole+24+ore+finanza+mercati+borsa&hl=it&gl=IT&ceid=IT:it',     'src':'Il Sole 24 Ore',  'lang':'it'},
    {'url':'https://news.google.com/rss/search?q=milano+finanza+borsa+azioni+mercati&hl=it&gl=IT&ceid=IT:it',   'src':'Milano Finanza',  'lang':'it'},
    {'url':'https://www.ansa.it/sito/notizie/economia/economia_rss.xml',                                         'src':'ANSA',            'lang':'it'},
    {'url':'https://www.corriere.it/rss/economia.xml',                                                           'src':'Corriere Eco.',   'lang':'it'},
    {'url':'https://www.repubblica.it/rss/economia/rss2.0.xml',                                                  'src':'Repubblica Eco.', 'lang':'it'},
    {'url':'https://news.google.com/rss/search?q=borsa+italiana+ftse+mib+azioni+titoli&hl=it&gl=IT&ceid=IT:it', 'src':'Borsa IT News',   'lang':'it'},
    # ── Reuters (feed RSS diretto dismesso 2020 — via Google News Search) ──────
    {'url':'https://news.google.com/rss/search?q=reuters+finance+markets+stocks&hl=en&gl=US&ceid=US:en',       'src':'Reuters Mkts',    'lang':'en'},
    {'url':'https://news.google.com/rss/search?q=reuters+economy+central+bank+inflation&hl=en&gl=US&ceid=US:en','src':'Reuters Macro',   'lang':'en'},
    # ── Internazionali (dirette) ──────────────────────────────────────────────
    {'url':'https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114','src':'CNBC',              'lang':'en'},
    {'url':'https://feeds.content.dowjones.io/public/rss/mw_topstories',                         'src':'MarketWatch',       'lang':'en'},
    {'url':'https://feeds.content.dowjones.io/public/rss/mw_marketpulse',                        'src':'MarketWatch Mkt',  'lang':'en'},
    {'url':'https://feeds.bloomberg.com/markets/news.rss',                                        'src':'Bloomberg',         'lang':'en'},
    {'url':'https://feeds.bbci.co.uk/news/business/rss.xml',                                     'src':'BBC Business',      'lang':'en'},
    {'url':'https://www.ft.com/rss/home',                                                         'src':'Financial Times',   'lang':'en'},
    {'url':'https://www.economist.com/finance-and-economics/rss.xml',                             'src':'The Economist',     'lang':'en'},
    {'url':'https://seekingalpha.com/feed.xml',                                                   'src':'Seeking Alpha',     'lang':'en'},
    {'url':'https://www.euronews.com/rss?format=mrss&level=theme&name=business',                  'src':'Euronews Business', 'lang':'en'},
    {'url':'https://finance.yahoo.com/news/rssindex',                                              'src':'Yahoo Finance',     'lang':'en'},
    # ── Investing.com (per asset class) ──────────────────────────────────────
    {'url':'https://www.investing.com/rss/news_25.rss',                                           'src':'Inv. Azioni',       'lang':'en'},
    {'url':'https://www.investing.com/rss/news_14.rss',                                           'src':'Inv. Forex',        'lang':'en'},
    {'url':'https://www.investing.com/rss/news_301.rss',                                          'src':'Inv. Commodities',  'lang':'en'},
    {'url':'https://www.investing.com/rss/news_95.rss',                                           'src':'Inv. Bonds',        'lang':'en'},
    # ── WSJ, Barron's, Handelsblatt, Les Echos (via Google News — RSS diretto bloccato) ──
    {'url':'https://news.google.com/rss/search?q=wall+street+journal+markets+stocks&hl=en&gl=US&ceid=US:en', 'src':'WSJ',           'lang':'en'},
    {'url':'https://news.google.com/rss/search?q=barrons+markets+investing&hl=en&gl=US&ceid=US:en',          'src':"Barron's",      'lang':'en'},
    {'url':'https://news.google.com/rss/search?q=handelsblatt+finanzen+maerkte&hl=de&gl=DE&ceid=DE:de',      'src':'Handelsblatt',  'lang':'de'},
    {'url':'https://news.google.com/rss/search?q=les+echos+finance+marches&hl=fr&gl=FR&ceid=FR:fr',          'src':'Les Echos',     'lang':'fr'},
    # ── Crypto ───────────────────────────────────────────────────────────────
    {'url':'https://cointelegraph.com/rss',                                                       'src':'CoinTelegraph',     'lang':'en'},
    # ── Banche Centrali ──────────────────────────────────────────────────────
    {'url':'https://www.ecb.europa.eu/rss/press.html',                                            'src':'BCE',               'lang':'en'},
    {'url':'https://www.federalreserve.gov/feeds/press_all.xml',                                  'src':'Federal Reserve',   'lang':'en'},
    # ── Yahoo Finance (simboli chiave) ───────────────────────────────────────
    {'url':'https://feeds.finance.yahoo.com/rss/2.0/headline?s=%5EGSPC&region=US&lang=en-US',    'src':'YF S&P 500',        'lang':'en'},
    {'url':'https://feeds.finance.yahoo.com/rss/2.0/headline?s=GC%3DF&region=US&lang=en-US',     'src':'YF Gold',           'lang':'en'},
    {'url':'https://feeds.finance.yahoo.com/rss/2.0/headline?s=CL%3DF&region=US&lang=en-US',     'src':'YF Oil',            'lang':'en'},
    {'url':'https://feeds.finance.yahoo.com/rss/2.0/headline?s=EURUSD%3DX&region=US&lang=en-US', 'src':'YF EUR/USD',        'lang':'en'},
    {'url':'https://feeds.finance.yahoo.com/rss/2.0/headline?s=BTC-USD&region=US&lang=en-US',    'src':'YF Bitcoin',        'lang':'en'},
]


def _parse_rss_source(src):
    """Scarica e parsa un singolo feed RSS/Atom. Restituisce lista di item."""
    import xml.etree.ElementTree as ET
    import re as _re
    try:
        import requests as req
        r = req.get(src['url'], timeout=9,
                    headers={'User-Agent': 'Mozilla/5.0 (compatible; MonitorMercati/1.0)'})
        if r.status_code != 200:
            return []
        raw = r.content
        # Rimuovi caratteri di controllo che rompono il parser XML
        raw = _re.sub(b'[\x00-\x08\x0b\x0c\x0e-\x1f]', b'', raw)
        try:
            root = ET.fromstring(raw)
        except ET.ParseError:
            return []

        # RSS 2.0 → //item ; Atom → //entry
        items = root.findall('.//item')
        if not items:
            items = root.findall('.//{http://www.w3.org/2005/Atom}entry')

        results = []
        for item in items[:20]:
            def _t(tag, alt=None):
                v = item.findtext(tag)
                if v is None and alt:
                    v = item.findtext(alt) or item.findtext('{http://www.w3.org/2005/Atom}' + alt)
                return (v or '').strip()

            title   = _t('title')
            link    = _t('link') or _t('guid')
            summary = _t('description') or _t('summary')
            pubdate = _t('pubDate') or _t('updated') or _t('dc:date')

            # Pulisci HTML dal sommario
            summary = _re.sub(r'<[^>]+>', '', summary)[:280].strip()

            # Timestamp
            ts = 0
            if pubdate:
                try:
                    from email.utils import parsedate_to_datetime
                    ts = int(parsedate_to_datetime(pubdate).timestamp())
                except Exception:
                    try:
                        import datetime as _dt
                        dt = _dt.datetime.fromisoformat(pubdate.replace('Z', '+00:00'))
                        ts = int(dt.timestamp())
                    except Exception:
                        ts = int(time.time())

            if title:
                # Rimuovi suffissi " - NomeFonte" / " | NomeFonte" aggiunti da Google News
                src_name = src['src']
                title = _re.sub(r'\s*[\-\|]\s*' + _re.escape(src_name) + r'\s*$', '', title).strip()
                results.append({'title': title, 'link': link, 'summary': summary,
                                'ts': ts or int(time.time()), 'src': src_name, 'lang': src['lang']})
        return results
    except Exception:
        return []


def _stooq_fetch(sym):
    """Scarica CSV da Stooq — usa requests (più robusto di urllib su Railway)."""
    try:
        import requests as req
        HDRS = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept': 'text/html,application/xhtml+xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.5',
            'Referer': 'https://stooq.com/',
        }
        def parse_row(row):
            parts = row.split(',')
            return parts[0], float(parts[4])

        for domain in ['stooq.com', 'stooq.pl']:
            try:
                url = f'https://{domain}/q/d/l/?s={sym}&i=d'
                r = req.get(url, headers=HDRS, timeout=12)
                if r.status_code != 200:
                    continue
                text = r.text
                lines = [l for l in text.strip().split('\n')
                         if l.strip() and not l.lower().startswith('date')
                         and not l.lower().startswith('no data') and ',' in l]
                if len(lines) < 1:
                    continue
                date, last = parse_row(lines[-1])
                _, prev    = parse_row(lines[-2]) if len(lines) >= 2 else (date, last)
                return {'yield': round(last, 3), 'prev': round(prev, 3),
                        'chg': round(last - prev, 3), 'date': date}
            except Exception:
                continue
    except Exception:
        pass
    return None


def _fred_parse_csv(text):
    """Parsa CSV FRED: filtra header e valori mancanti ('.' = no data)."""
    valid = []
    for line in text.strip().split('\n'):
        parts = line.split(',')
        if len(parts) < 2 or parts[0].strip() == 'DATE':
            continue
        val_str = parts[1].strip()
        if val_str in ('', '.', 'ND', 'NA'):
            continue
        try:
            valid.append((parts[0].strip(), float(val_str)))
        except ValueError:
            continue
    return valid


def _fred_fetch_yield(series_id):
    """Fetch ultimo valore yield da FRED via requests — dati mensili o daily.
    Gestisce robusto i valori mancanti ('.' = no data in FRED)."""
    try:
        import requests as req
        url = f'https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}'
        r = req.get(url, timeout=14, headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            return None
        valid = _fred_parse_csv(r.text)
        if len(valid) < 2:
            return None
        date, last = valid[-1]
        _, prev    = valid[-2]
        return {'yield': round(last, 3), 'prev': round(prev, 3),
                'chg': round(last - prev, 3), 'date': f'{date} (FRED)'}
    except Exception as e:
        print(f'  [FRED] errore {series_id}: {e}')
        return None


# ─── Global Yields: rendimenti governativi internazionali ─────────────────────

# Valori statici di riferimento (Aprile 2025)
GLOBAL_YIELDS_STATIC = {
    'US': {'name':'USA',      'flag':'🇺🇸','yields':{'3M':4.35,'2Y':3.88,'5Y':3.92,'10Y':4.31,'30Y':4.92}},
    'DE': {'name':'Germania', 'flag':'🇩🇪','yields':{'3M':2.35,'2Y':2.10,'5Y':2.30,'10Y':2.53,'30Y':2.72}},
    'IT': {'name':'Italia',   'flag':'🇮🇹','yields':{'3M':3.15,'2Y':2.85,'5Y':3.15,'10Y':3.65,'30Y':4.08}},
    'FR': {'name':'Francia',  'flag':'🇫🇷','yields':{'3M':2.75,'2Y':2.45,'5Y':2.65,'10Y':3.18,'30Y':3.55}},
    'ES': {'name':'Spagna',   'flag':'🇪🇸','yields':{'3M':2.88,'2Y':2.55,'5Y':2.80,'10Y':3.30,'30Y':3.78}},
    'GB': {'name':'UK',       'flag':'🇬🇧','yields':{'3M':4.55,'2Y':4.10,'5Y':4.22,'10Y':4.62,'30Y':5.20}},
    'JP': {'name':'Giappone', 'flag':'🇯🇵','yields':{'3M':0.47,'2Y':0.68,'5Y':1.02,'10Y':1.50,'30Y':2.38}},
}

def _ecb_yc_fetch(mat_key):
    """Scarica la curva AAA dell'area euro da ECB per una scadenza (3M,2Y,5Y,10Y,30Y)."""
    try:
        import requests as req
        url = (f'https://data-api.ecb.europa.eu/service/data/YC/'
               f'B.U2.EUR.4F.G_N_A.SV_C_YM.SR_{mat_key}'
               f'?lastNObservations=2&format=csvdata')
        r = req.get(url, timeout=10, headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            return None
        lines = r.text.strip().split('\n')
        if len(lines) < 2:
            return None
        headers = [h.strip().strip('"') for h in lines[0].split(',')]
        obs_idx = next((i for i, h in enumerate(headers) if 'OBS_VALUE' in h.upper()), -1)
        if obs_idx < 0:
            return None
        for line in reversed(lines[1:]):
            parts = line.split(',')
            if len(parts) > obs_idx:
                val_str = parts[obs_idx].strip().strip('"')
                if val_str not in ('', '.', 'NaN', 'NA'):
                    try:
                        return round(float(val_str), 3)
                    except ValueError:
                        continue
        return None
    except Exception as e:
        print(f'  [ECB YC] {mat_key}: {e}')
        return None


def _boe_fetch():
    """Fetch UK Gilt par yields from Bank of England Statistics DB."""
    try:
        import requests as req
        # BOE UK Government Liability Nominal Par Yield Curve
        # Series: IUDAMLPY2Y / 5Y / 10Y / 30Y  (daily)
        today_str  = datetime.datetime.now().strftime('%d/%m/%Y')
        start_str  = (datetime.datetime.now() - datetime.timedelta(days=14)).strftime('%d/%m/%Y')
        codes = 'IUDAMLPY2Y,IUDAMLPY5Y,IUDAMLPY10Y,IUDAMLPY30Y'
        url = (f'https://www.bankofengland.co.uk/boeapps/database/_iadb-FromShowColumns.asp'
               f'?csv.x=yes&Datefrom={start_str}&Dateto={today_str}'
               f'&SeriesCodes={codes}&CSVF=TT&UsingCodes=Y&VPD=Y&VFD=N')
        r = req.get(url, timeout=12, headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            print(f'  [BOE] HTTP {r.status_code}')
            return None
        lines = [l.strip() for l in r.text.strip().split('\n') if l.strip()]
        if len(lines) < 2:
            return None
        headers = [h.strip().strip('"') for h in lines[0].split(',')]
        mat_map = {
            'IUDAMLPY2Y':'2Y', 'IUDAMLPY5Y':'5Y',
            'IUDAMLPY10Y':'10Y', 'IUDAMLPY30Y':'30Y'
        }
        for line in reversed(lines[1:]):
            parts = [p.strip().strip('"') for p in line.split(',')]
            yields = {}
            for i, h in enumerate(headers):
                if h in mat_map and i < len(parts):
                    try:
                        v = float(parts[i])
                        yields[mat_map[h]] = round(v, 3)
                    except (ValueError, IndexError):
                        pass
            if yields:
                print(f'  [BOE] OK: {yields}')
                return yields
        return None
    except Exception as e:
        print(f'  [BOE] {e}')
        return None


def _mof_japan_fetch():
    """Fetch Japan JGB benchmark yields from MOF (Ministry of Finance) CSV."""
    try:
        import requests as req
        url = 'https://www.mof.go.jp/jgbs/reference/interest_rate/jgbcm.csv'
        r = req.get(url, timeout=12, headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            print(f'  [MOF JP] HTTP {r.status_code}')
            return None
        # Prova UTF-8, poi Shift-JIS
        for enc in ('utf-8', 'shift_jis', 'cp932'):
            try:
                text = r.content.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        else:
            return None
        lines = [l.strip() for l in text.strip().split('\n') if l.strip()]
        if len(lines) < 2:
            return None
        # MOF CSV columns: 基準日,1年,2年,3年,4年,5年,6年,7年,8年,9年,10年,15年,20年,25年,30年,40年
        # Indices:          0    1   2   3   4   5   6   7   8   9   10   11   12   13   14   15
        last = [p.strip() for p in lines[-1].split(',')]
        mat_idx = {'2Y': 2, '5Y': 5, '10Y': 10, '30Y': 14}
        yields = {}
        for mat, idx in mat_idx.items():
            if idx < len(last) and last[idx] not in ('', '-', 'ND'):
                try:
                    yields[mat] = round(float(last[idx]), 3)
                except ValueError:
                    pass
        if yields:
            print(f'  [MOF JP] OK: {yields}')
        return yields if yields else None
    except Exception as e:
        print(f'  [MOF JP] {e}')
        return None


def _boc_fetch():
    """Fetch Canada Government Bond yields from Bank of Canada Valet API."""
    try:
        import requests as req
        # BOC Valet: Government of Canada benchmark bond yields
        series = ('BD.CDN.2YR.DQ.YLD,BD.CDN.5YR.DQ.YLD,'
                  'BD.CDN.10YR.DQ.YLD,BD.CDN.LONGBND.DQ.YLD')
        url = f'https://www.bankofcanada.ca/valet/observations/{series}/json?recent=5'
        r = req.get(url, timeout=12, headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            print(f'  [BOC] HTTP {r.status_code}')
            return None
        data = r.json()
        obs  = data.get('observations', [])
        if not obs:
            return None
        mat_keys = {
            'BD.CDN.2YR.DQ.YLD':   '2Y',
            'BD.CDN.5YR.DQ.YLD':   '5Y',
            'BD.CDN.10YR.DQ.YLD':  '10Y',
            'BD.CDN.LONGBND.DQ.YLD':'30Y',
        }
        for o in reversed(obs):
            yields = {}
            for sid, mat in mat_keys.items():
                val = o.get(sid, {}).get('v')
                if val and val not in ('', 'null', None):
                    try:
                        yields[mat] = round(float(val), 3)
                    except ValueError:
                        pass
            if yields:
                print(f'  [BOC] OK: {yields}')
                return yields
        return None
    except Exception as e:
        print(f'  [BOC] {e}')
        return None


def _ecb_irs_10y_all():
    """Rendimento 10A governativo ufficiale (IRS convergence) per paesi eurozona.
    Fonte: ECB Data API — mensile, nessuna API key.
    Cache 24h (i dati ECB si aggiornano ogni mese).
    """
    global _ecb_irs_cache, _ecb_irs_ts
    if _ecb_irs_cache and (time.time() - _ecb_irs_ts) < ECB_IRS_TTL:
        return _ecb_irs_cache

    import requests as req
    IRS_CCS = ['DE', 'IT', 'ES', 'FR', 'NL', 'BE', 'AT', 'PT', 'GR']
    hdrs = {'User-Agent': 'Mozilla/5.0'}

    def _one(cc):
        try:
            url = (f'https://data-api.ecb.europa.eu/service/data/'
                   f'IRS/M.{cc}.L.L40.CI.0000.EUR.N.Z'
                   f'?lastNObservations=1&format=csvdata')
            r = req.get(url, timeout=10, headers=hdrs)
            if r.status_code != 200:
                return cc, None
            for line in reversed(r.text.splitlines()):
                if not line or line.startswith('KEY') or not line.strip():
                    continue
                parts = line.split(',')
                # IRS CSV: TIME_PERIOD(col10), OBS_VALUE(col11)
                if len(parts) >= 12:
                    try:
                        return cc, {'v': float(parts[11]), 'date': parts[10][:7]}
                    except (ValueError, IndexError):
                        pass
        except Exception as e:
            print(f'  [global-yields] ECB IRS {cc}: {e}')
        return cc, None

    result = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        futures = [ex.submit(_one, cc) for cc in IRS_CCS]
        for fut in as_completed(futures, timeout=20):
            try:
                cc, data = fut.result()
                if data:
                    result[cc] = data
            except Exception:
                pass

    if result:
        _ecb_irs_cache = result
        _ecb_irs_ts    = time.time()
        irs_summary = ', '.join(f'{c}={d["v"]:.3f}%' for c, d in sorted(result.items()))
        print(f'  [global-yields] ECB IRS 10A: {irs_summary}')
    return result


def fetch_global_yields():
    """Rendimenti governativi internazionali: USA/EU live, UK/JP/CA se API raggiungibili."""
    global _global_yields_cache, _global_yields_ts
    now = time.time()
    if _global_yields_cache and now - _global_yields_ts < GLOBAL_YIELDS_TTL:
        return _global_yields_cache

    out = {}

    # --- USA: Yahoo Finance (confermato funzionante su Railway) ---
    YF_US = [('3M', '^IRX'), ('5Y', '^FVX'), ('10Y', '^TNX'), ('30Y', '^TYX')]
    us_yields = {}
    for mat, sym in YF_US:
        try:
            _yf_wait_cooldown()
            with _yf_semaphore:
                _tk = yf.Ticker(sym)
                hist = _yf_history(_tk, timeout=10, period='5d', interval='1d')
            if not hist.empty:
                closes = hist['Close'].dropna()
                if len(closes) >= 1:
                    us_yields[mat] = round(float(closes.iloc[-1]), 3)
        except Exception as e:
            if is_rate_limit_error(e): _yf_set_cooldown(10)
            print(f'  [global] US {sym}: {e}')
    if '2Y' not in us_yields and '3M' in us_yields and '5Y' in us_yields:
        us_yields['2Y'] = round(us_yields['3M'] * 0.45 + us_yields['5Y'] * 0.55, 3)
    if us_yields:
        out['US'] = {'name':'USA','flag':'🇺🇸','yields':us_yields,'source':'Yahoo Finance','live':True}
    # Se YF fallisce US → non mostrare (nessun fallback statico)

    # --- Canada: Bank of Canada Valet API ---
    ca_yields = _boc_fetch()
    if ca_yields:
        out['CA'] = {'name':'Canada','flag':'🇨🇦','yields':ca_yields,'source':'BOC','live':True}

    # --- UK: Bank of England Stats API ---
    gb_yields = _boe_fetch()
    if gb_yields:
        out['GB'] = {'name':'UK (Gilt)','flag':'🇬🇧','yields':gb_yields,'source':'BOE','live':True}

    # --- EU: ECB AAA Yield Curve → Germania + spread per altri paesi ---
    ECB_MATS = [('3M','3M'), ('2Y','2Y'), ('5Y','5Y'), ('10Y','10Y'), ('30Y','30Y')]
    ecb_yields = {}
    for mat, ecb_key in ECB_MATS:
        v = _ecb_yc_fetch(ecb_key)
        if v is not None:
            ecb_yields[mat] = v

    if ecb_yields:
        out['DE'] = {'name':'Germania','flag':'🇩🇪','yields':ecb_yields,'source':'ECB YC','live':True}

        # Spread di riferimento (fallback aggiornati al giu-2026, calibrati su ECB IRS)
        # Struttura: 10Y è il riferimento; 3M/2Y/5Y/30Y calcolati proporzionalmente
        EU_OFFSETS = {
            'NL': {'name':'Olanda',     'flag':'🇳🇱','off':{'3M':0.16,'2Y':0.16,'5Y':0.22,'10Y':0.25,'30Y':0.31}},
            'AT': {'name':'Austria',    'flag':'🇦🇹','off':{'3M':0.26,'2Y':0.23,'5Y':0.29,'10Y':0.38,'30Y':0.49}},
            'BE': {'name':'Belgio',     'flag':'🇧🇪','off':{'3M':0.43,'2Y':0.43,'5Y':0.61,'10Y':0.68,'30Y':0.90}},
            'FR': {'name':'Francia',    'flag':'🇫🇷','off':{'3M':0.50,'2Y':0.44,'5Y':0.48,'10Y':0.82,'30Y':1.07}},
            'ES': {'name':'Spagna',     'flag':'🇪🇸','off':{'3M':0.38,'2Y':0.35,'5Y':0.38,'10Y':0.57,'30Y':0.80}},
            'PT': {'name':'Portogallo', 'flag':'🇵🇹','off':{'3M':0.42,'2Y':0.38,'5Y':0.45,'10Y':0.50,'30Y':0.64}},
            'IT': {'name':'Italia',     'flag':'🇮🇹','off':{'3M':0.60,'2Y':0.55,'5Y':0.65,'10Y':0.92,'30Y':1.16}},
            'GR': {'name':'Grecia',     'flag':'🇬🇷','off':{'3M':0.63,'2Y':0.59,'5Y':0.72,'10Y':0.83,'30Y':1.01}},
        }

        # ECB IRS 10A: rendimento governativo ufficiale mensile per ciascun paese
        # Quando disponibile, usa IRS direttamente per 10A e scala le altre scadenze
        irs_10y    = _ecb_irs_10y_all()
        ecb_10y_base = ecb_yields.get('10Y')

        for cc, info in EU_OFFSETS.items():
            irs   = irs_10y.get(cc) if ecb_10y_base else None
            if irs and ecb_10y_base:
                actual_10y        = irs['v']
                implied_spread_10y = actual_10y - ecb_10y_base
                hardcoded_10y_off  = info['off']['10Y']
                # Scala tutti gli offset proporzionalmente allo spread 10A osservato
                scale = implied_spread_10y / hardcoded_10y_off if hardcoded_10y_off else 1.0
                yields = {}
                for m, base_v in ecb_yields.items():
                    if m == '10Y':
                        yields[m] = round(actual_10y, 3)
                    else:
                        yields[m] = round(base_v + info['off'].get(m, 0) * scale, 3)
                src = f'ECB IRS {irs["date"]}'
            else:
                yields = {m: round(ecb_yields[m] + info['off'].get(m, 0), 3) for m in ecb_yields}
                src = 'ECB+spread'
            out[cc] = {'name':info['name'],'flag':info['flag'],'yields':yields,
                       'source':src,'live':True}
    # Se ECB fallisce → nessun dato EU (nessun fallback statico)

    # --- Giappone: MOF Japan CSV ---
    jp_yields = _mof_japan_fetch()
    if jp_yields:
        out['JP'] = {'name':'Giappone','flag':'🇯🇵','yields':jp_yields,'source':'MOF','live':True}

    result = {'countries': out, 'ts': int(now)}
    _global_yields_cache = result
    _global_yields_ts = now
    print(f'  [global-yields] paesi disponibili: {list(out.keys())}')
    return result


def _bls_fetch():
    """CPI USA e Core CPI da BLS (Bureau of Labor Statistics). Nessuna API key."""
    try:
        import requests as req
        year_now = datetime.datetime.now().year
        payload = {
            'seriesid': ['CUUR0000SA0', 'CUUR0000SA0L1E'],
            'startyear': str(year_now - 1),
            'endyear':   str(year_now),
        }
        r = req.post('https://api.bls.gov/publicAPI/v1/timeseries/data/',
                     json=payload, timeout=15,
                     headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            return {}
        result = {}
        for series in r.json().get('Results', {}).get('series', []):
            sid  = series['seriesID']
            data = series['data']
            if len(data) >= 13:
                latest   = float(data[0]['value'])
                prev_yr  = float(data[12]['value'])
                pct      = round((latest - prev_yr) / prev_yr * 100, 1)
                date_lbl = f"{data[0]['periodName'][:3]} {data[0]['year']}"
                if sid == 'CUUR0000SA0':
                    result['cpi']      = {'v': pct, 'date': date_lbl}
                elif sid == 'CUUR0000SA0L1E':
                    result['cpi_core'] = {'v': pct, 'date': date_lbl}
        return result
    except Exception as e:
        print(f'  [macro-live] BLS: {e}')
        return {}


def _ecb_hicp(country_code):
    """HICP variazione annua (%) per paese.
    Fonte primaria: BIS WS_LONG_CPI (aggiornato mensile, dati 2026).
    Fallback: ECB ICP (serie discontinued, ultima obs dic-2025).
    country_code: codice ECB (U2=eurozona, DE, IT, FR, ES).
    """
    import requests as req
    # Mappa codici ECB → BIS (U2=eurozona in ECB, XM=eurozona in BIS)
    BIS_MAP = {'U2': 'XM', 'DE': 'DE', 'IT': 'IT', 'FR': 'FR', 'ES': 'ES',
               'GB': 'GB', 'US': 'US', 'JP': 'JP'}
    bis_cc = BIS_MAP.get(country_code, country_code)
    hdrs = {'User-Agent': 'Mozilla/5.0'}

    # 1) Prova BIS WS_LONG_CPI — dati mensili aggiornati
    try:
        url = (f'https://stats.bis.org/api/v1/data/BIS,WS_LONG_CPI,1.0/'
               f'M.{bis_cc}.771?lastNObservations=3&format=csvdata')
        r = req.get(url, timeout=10, headers=hdrs)
        if r.status_code == 200:
            best = None
            for line in r.text.splitlines():
                if not line or line.startswith('FREQ'):
                    continue
                parts = line.split(',')
                # Cols: FREQ(0) REF_AREA(1) UNIT_MEASURE(2) ... TIME_PERIOD(9) OBS_VALUE(10)
                if len(parts) >= 11:
                    try:
                        period = parts[9]  # YYYY-MM
                        val    = float(parts[10])
                        if best is None or period > best['date']:
                            best = {'v': round(val, 2), 'date': period, 'src': 'BIS'}
                    except (ValueError, IndexError):
                        pass
            if best:
                return best
    except Exception as e:
        print(f'  [macro-live] BIS HICP {bis_cc}: {e}')

    # 2) Fallback ECB ICP (discontinuato feb-2026, ultima obs dic-2025)
    try:
        url = (f'https://data-api.ecb.europa.eu/service/data/'
               f'ICP/M.{country_code}.N.000000.4.ANR'
               f'?lastNObservations=2&format=csvdata')
        r = req.get(url, timeout=10, headers=hdrs)
        if r.status_code == 200:
            for line in reversed(r.text.splitlines()):
                if not line or line.startswith('KEY') or line.startswith('#') or line.startswith('{'):
                    continue
                parts = line.split(',')
                if len(parts) >= 9:
                    try:
                        return {'v': float(parts[8]), 'date': parts[7][:7], 'src': 'ECB'}
                    except ValueError:
                        continue
    except Exception as e:
        print(f'  [macro-live] ECB HICP {country_code}: {e}')
    return None


def _nyfed_effr():
    """Tasso Fed dalla NY Fed EFFR API (ufficiale, no API key, affidabile su Railway)."""
    try:
        import requests as req
        url = 'https://markets.newyorkfed.org/api/rates/effr/last/1.json'
        r = req.get(url, timeout=10, headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            return None
        data = r.json()
        entry = data.get('refRates', [{}])[0]
        v = entry.get('percentRate')
        d = entry.get('effectiveDate', '')
        if v is None:
            return None
        return {'v': float(v), 'date': d, '_src': 'NYFED'}
    except Exception as e:
        print(f'  [macro-live] NYFED EFFR: {e}')
        return None


def _fred_rate(series_id):
    """Ultimo valore da una serie FRED (es. DFEDTARU, IRSTJPRESLN, IRSTCHRESLN)."""
    import requests as req
    urls = [
        f'https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}',
        f'https://fred.stlouisfed.org/data/{series_id}.txt',
    ]
    for url in urls:
        try:
            r = req.get(url, timeout=12, headers={'User-Agent': 'Mozilla/5.0 (compatible; MarketMonitor/1.0)'})
            if r.status_code != 200:
                continue
            lines = [l for l in r.text.splitlines() if l and not l.startswith('DATE') and not l.startswith('Title') and not l.startswith('Series') and not l.startswith('Source') and not l.startswith('Release') and not l.startswith('Units') and not l.startswith('Multiplier') and not l.startswith('Currency') and not l.startswith('Unique') and not l.startswith('Seasonal') and not l.startswith('Last') and not l.startswith('Notes')]
            for line in reversed(lines):
                parts = line.split(',') if ',' in line else line.split()
                if len(parts) < 2:
                    continue
                val_str = parts[1].strip()
                if val_str in ('.', 'Value', '') or not val_str:
                    continue
                try:
                    return {'v': float(val_str), 'date': parts[0].strip()}
                except ValueError:
                    continue
        except Exception as e:
            print(f'  [macro-live] FRED {series_id} {url}: {e}')
    return None


def _ecb_policy_rates():
    """Tasso BCE depositi (DFR) e rifinanziamento principale (MRR). Restituisce dict."""
    import requests as req

    def _parse_ecb_csv(text):
        """Estrae (value, date) dall'ultima riga dati CSV ECB."""
        for line in reversed(text.splitlines()):
            if not line or line.startswith('KEY') or line.startswith('#') or line.startswith('{'):
                continue
            parts = line.split(',')
            # CSV: KEY(0)…DATA_TYPE_FM(7),TIME_PERIOD(8),OBS_VALUE(9)
            if len(parts) >= 10:
                try:
                    return float(parts[9]), parts[8][:10]
                except (ValueError, IndexError):
                    continue
        return None, None

    result = {}
    hdrs = {'User-Agent': 'Mozilla/5.0 (compatible; MarketMonitor/1.0)'}

    for key, series_id in [('dfr', 'B.U2.EUR.4F.KR.DFR.LEV'),
                            ('mrr', 'B.U2.EUR.4F.KR.MRR_FR.LEV')]:
        v, date = None, None

        # Tentativo 1: ECB Data API principale (CSV)
        try:
            url = f'https://data-api.ecb.europa.eu/service/data/FM/{series_id}?lastNObservations=1&format=csvdata'
            r = req.get(url, timeout=12, headers=hdrs)
            if r.status_code == 200:
                v, date = _parse_ecb_csv(r.text)
        except Exception as e:
            print(f'  [macro-live] ECB CSV {key}: {e}')

        # Tentativo 2: ECB Data API — formato JSON (stesso server, path diverso)
        if v is None:
            try:
                url = f'https://data-api.ecb.europa.eu/service/data/FM/{series_id}?lastNObservations=1&format=jsondata&detail=dataonly'
                r = req.get(url, timeout=12, headers={**hdrs, 'Accept': 'application/json'})
                if r.status_code == 200:
                    d = r.json()
                    datasets = d.get('dataSets', [{}])
                    series = datasets[0].get('series', {}) if datasets else {}
                    for sv in series.values():
                        obs = sv.get('observations', {})
                        if obs:
                            last_key = max(obs.keys(), key=int)
                            v = float(obs[last_key][0])
                            # data dalla struttura structure
                            try:
                                struct = d['structure']['dimensions']['observation']
                                times  = next(dim for dim in struct if dim['id'] == 'TIME_PERIOD')
                                date   = times['values'][int(last_key)]['id'][:10]
                            except Exception:
                                date = str(datetime.date.today())
                            break
            except Exception as e:
                print(f'  [macro-live] ECB JSON {key}: {e}')

        if v is not None:
            result[key] = {'v': v, 'date': date or str(datetime.date.today())}
        else:
            print(f'  [macro-live] ECB {key}: tutti i tentativi falliti')

    return result


def _boe_base_rate():
    """Tasso ufficiale BOE (IUDBEDR) via CSV API."""
    try:
        import requests as req
        today = datetime.date.today()
        start = (today - datetime.timedelta(days=180)).strftime('%d/%b/%Y')
        end   = today.strftime('%d/%b/%Y')
        url   = (f'https://www.bankofengland.co.uk/boeapps/database/_iadb-FromShowColumns.asp'
                 f'?csv.x=yes&Datefrom={start}&Dateto={end}'
                 f'&SeriesCodes=IUDBEDR&CSVF=TT&UsingCodes=Y&VPD=Y&VFD=N')
        r = req.get(url, timeout=10, headers={'User-Agent': 'Mozilla/5.0'})
        if r.status_code != 200:
            return None
        for line in reversed(r.text.splitlines()):
            if not line or line.startswith('DATE') or line.startswith('"'):
                continue
            parts = line.split(',')
            if len(parts) >= 2:
                try:
                    return {'v': float(parts[1].strip()), 'date': parts[0].strip()}
                except ValueError:
                    continue
        return None
    except Exception as e:
        print(f'  [macro-live] BOE rate: {e}')
        return None


def fetch_macro_live():
    """Inflazione live (BLS + ECB) + tassi ufficiali live (ECB + BOE). Cache 30 min."""
    global _macro_live_cache, _macro_live_ts
    now = time.time()
    if _macro_live_cache and (now - _macro_live_ts) < MACRO_LIVE_TTL:
        return _macro_live_cache

    print('[macro-live] Fetching inflazione e tassi...')

    # ── Inflazione ─────────────────────────────────────────────
    infl = {}
    us = _bls_fetch()
    if us.get('cpi'):
        infl['US']      = {'name':'USA',      'flag':'🇺🇸', 'label':'CPI',      **us['cpi']}
    if us.get('cpi_core'):
        infl['US_core'] = {'name':'USA Core', 'flag':'🇺🇸', 'label':'CPI Core', **us['cpi_core']}

    for code, name, flag in [('U2','Eurozona','🇪🇺'),('DE','Germania','🇩🇪'),
                               ('IT','Italia','🇮🇹'),('FR','Francia','🇫🇷'),('ES','Spagna','🇪🇸')]:
        d = _ecb_hicp(code)
        if d:
            infl[code] = {'name': name, 'flag': flag, 'label': 'HICP', **d}

    # ── Tassi ufficiali ────────────────────────────────────────
    rates = {}
    ecb = _ecb_policy_rates()
    if ecb.get('dfr'):
        rates['ECB_DFR'] = {'name':'BCE — Depositi', 'flag':'🇪🇺', 'src':'ECB', **ecb['dfr']}
    if ecb.get('mrr'):
        rates['ECB_MRR'] = {'name':'BCE — Rif. Princ.', 'flag':'🇪🇺', 'src':'ECB', **ecb['mrr']}
    boe = _boe_base_rate()
    if boe:
        rates['BOE'] = {'name':'Bank of England', 'flag':'🇬🇧', 'src':'BOE', **boe}

    # Fed funds — fonte primaria: NY Fed EFFR API (ufficiale, no key)
    #             fallback: FRED CSV / .txt
    fed = _nyfed_effr() or _fred_rate('DFEDTARU')
    if fed:
        rates['FED'] = {'name':'Federal Reserve', 'flag':'🇺🇸', 'src': fed.pop('_src', 'NYFED'), **fed}

    # BOJ policy rate
    boj = _fred_rate('IRSTJPRESLN')
    if boj:
        rates['BOJ'] = {'name':'Banca del Giappone', 'flag':'🇯🇵', 'src':'FRED', **boj}

    # SNB policy rate
    snb = _fred_rate('IRSTCHRESLN')
    if snb:
        rates['SNB'] = {'name':'SNB Svizzera', 'flag':'🇨🇭', 'src':'FRED', **snb}

    print(f'  [macro-live] inflazione={list(infl.keys())} tassi={list(rates.keys())}')
    result = {'inflation': infl, 'rates': rates, 'ts': int(now)}
    _macro_live_cache = result
    _macro_live_ts = now
    return result


def fetch_sovereign_yields():
    """
    Rendimenti sovrani 10A per DE/IT/ES/FR/PT/PL + Bund curve (2A/5A/10A/30A).
    Fonte: Stooq (dati giornalieri, cache 30 min).
    """
    with _sovereign_lock:
        c = _sovereign_cache.get('sov')
        if c and (time.time() - c['ts']) < SOVEREIGN_TTL:
            return c['data']

    # Simboli 10A per calcolo spread
    SPREAD_BONDS = {
        'DE': {'sym': '10de.b', 'name': 'Germania (Bund)',  'flag': '🇩🇪'},
        'IT': {'sym': '10it.b', 'name': 'Italia (BTP)',     'flag': '🇮🇹'},
        'ES': {'sym': '10es.b', 'name': 'Spagna (Bonos)',   'flag': '🇪🇸'},
        'FR': {'sym': '10fr.b', 'name': 'Francia (OAT)',    'flag': '🇫🇷'},
        'PT': {'sym': '10pt.b', 'name': 'Portogallo (OT)',  'flag': '🇵🇹'},
        'PL': {'sym': '10pl.b', 'name': 'Polonia',          'flag': '🇵🇱'},
    }
    # Simboli Bund per la curva europea
    BUND_CURVE = {
        '2A':  '2de.b',
        '5A':  '5de.b',
        '10A': '10de.b',
        '30A': '30de.b',
    }

    # FRED series IDs per fallback (dati mensili, nessun API key)
    FRED_SERIES = {
        'DE': 'IRLTLT01DEM156N',
        'IT': 'IRLTLT01ITM156N',
        'ES': 'IRLTLT01ESM156N',
        'FR': 'IRLTLT01FRM156N',
        'PT': 'IRLTLT01PTM156N',
        'PL': 'IRLTLT01PLM156N',
    }

    all_tasks = {}
    for country, info in SPREAD_BONDS.items():
        all_tasks[f'sov_{country}'] = info['sym']
    for mat, sym in BUND_CURVE.items():
        all_tasks[f'bund_{mat}'] = sym

    raw = {}
    def _fetch(key, sym):
        return key, _stooq_fetch(sym)

    with ThreadPoolExecutor(max_workers=4) as ex:
        futures = {ex.submit(_fetch, k, v): k for k, v in all_tasks.items()}
        for fut in as_completed(futures, timeout=20):
            try:
                k, v = fut.result()
                if v:
                    raw[k] = v
            except Exception:
                pass

    # Fallback 1: FRED per i paesi sovrani che Stooq non ha restituito
    missing_countries = [cc for cc in SPREAD_BONDS if f'sov_{cc}' not in raw]
    if missing_countries:
        print(f'  [sovereign] Stooq mancante per {missing_countries}, tentativo FRED…')
        def _fred_fallback(cc):
            series = FRED_SERIES.get(cc)
            if not series:
                return cc, None
            return cc, _fred_fetch_yield(series)
        with ThreadPoolExecutor(max_workers=3) as ex:
            for cc, d in ex.map(_fred_fallback, missing_countries):
                if d:
                    raw[f'sov_{cc}'] = d
                    print(f'  [sovereign] FRED OK per {cc}: {d["yield"]}%')

    # Fallback 2: ECB Data API per paesi Eurozona (Stooq e FRED entrambi bloccati)
    # ECB API: https://data-api.ecb.europa.eu — server BCE, diverso da FRED/Stooq
    ECB_COUNTRIES = {'DE', 'IT', 'ES', 'FR', 'PT'}  # Paesi eurozona con dati ECB IRS
    missing_ecb = [cc for cc in SPREAD_BONDS if f'sov_{cc}' not in raw and cc in ECB_COUNTRIES]
    if missing_ecb:
        print(f'  [sovereign] FRED mancante per {missing_ecb}, tentativo ECB API…')
        def _ecb_fetch(cc):
            try:
                import requests as req
                # ECB Interest Rate Statistics (IRS): rendimenti titoli di stato 10A
                url = (f'https://data-api.ecb.europa.eu/service/data/IRS/'
                       f'M.{cc}.L.L40.CI.0.EUR.N.Z'
                       f'?lastNObservations=3&format=csvdata')
                r = req.get(url, timeout=10,
                            headers={'Accept': 'text/csv', 'User-Agent': 'Mozilla/5.0'})
                if r.status_code != 200:
                    return cc, None
                lines = [l for l in r.text.strip().split('\n') if l.strip()]
                # CSV: KEY,FREQ,...,TIME_PERIOD,OBS_VALUE,...
                # Header nella prima riga, dati nelle successive
                data_lines = [l for l in lines[1:] if l.strip()]
                if len(data_lines) < 1:
                    return cc, None
                # Parse: TIME_PERIOD = col 10, OBS_VALUE = col 11 (0-indexed)
                vals = []
                for line in data_lines:
                    parts = line.split(',')
                    if len(parts) < 12:
                        continue
                    try:
                        period = parts[10].strip()  # e.g. "2025-03"
                        val    = float(parts[11].strip())
                        vals.append((period, val))
                    except (ValueError, IndexError):
                        continue
                if len(vals) < 1:
                    return cc, None
                date, last = vals[-1]
                _, prev    = vals[-2] if len(vals) >= 2 else (date, last)
                return cc, {'yield': round(last,3), 'prev': round(prev,3),
                            'chg': round(last-prev,3), 'date': f'{date} (ECB)'}
            except Exception as e:
                print(f'  [sovereign] ECB {cc}: {e}')
                return cc, None

        with ThreadPoolExecutor(max_workers=3) as ex:
            for cc, d in ex.map(_ecb_fetch, missing_ecb):
                if d:
                    raw[f'sov_{cc}'] = d
                    print(f'  [sovereign] ECB OK per {cc}: {d["yield"]}%')

    # Fallback finale: valori statici etichettati (quando tutte le fonti sono bloccate)
    STATIC_FALLBACK = {
        'DE': 2.92, 'IT': 3.84, 'ES': 3.69,
        'FR': 3.57, 'PT': 3.64, 'PL': 5.25,
    }
    still_missing = [cc for cc in SPREAD_BONDS if f'sov_{cc}' not in raw]
    if still_missing:
        print(f'  [sovereign] tutte le fonti bloccate per {still_missing}, uso statico')
        for cc in still_missing:
            v = STATIC_FALLBACK.get(cc)
            if v:
                raw[f'sov_{cc}'] = {
                    'yield': v, 'prev': v, 'chg': 0.0,
                    'date': '⚠ statico Apr 2025',
                }

    # Spread vs Bund
    de_data = raw.get('sov_DE')
    de_yield = de_data['yield'] if de_data else None
    spreads = {}
    for country, info in SPREAD_BONDS.items():
        d = raw.get(f'sov_{country}')
        if not d:
            continue
        spread_bp = round((d['yield'] - de_yield) * 100, 1) if de_yield is not None and country != 'DE' else 0
        spreads[country] = {
            'yield': d['yield'], 'prev': d['prev'],
            'chg': d['chg'], 'date': d['date'],
            'spread_bp': spread_bp,
            'name': info['name'], 'flag': info['flag'],
        }

    # Curva Bund
    bund_curve = {}
    for mat in BUND_CURVE:
        d = raw.get(f'bund_{mat}')
        if d:
            bund_curve[mat] = d

    result = {
        'spreads':    spreads,
        'bund_curve': bund_curve,
        'de_yield':   de_yield,
        'ts':         int(time.time()),
    }
    with _sovereign_lock:
        _sovereign_cache['sov'] = {'data': result, 'ts': time.time()}
    return result


def fetch_macro_data():
    """Yield curve USA + VIX/DXY tramite Yahoo Finance Ticker.history() sequenziale.
    Confermato funzionante su Railway. Cache 15 min."""
    with _macro_lock:
        c = _macro_cache.get('macro')
        if c and (time.time() - c['ts']) < MACRO_TTL:
            return c['data']

    # Fetch sequenziale: un Ticker.history() alla volta, protetto da semaforo + cooldown.
    # ^TNX confermato funzionante da /debug-sources. FRED/Stooq timeout su Railway.
    YF_YIELD_SYMS = [
        ('y3m',  '^IRX'),     # 13-week T-bill ≈ 3 mesi
        ('y5y',  '^FVX'),     # 5-year T-note
        ('y10y', '^TNX'),     # 10-year T-note
        ('y30y', '^TYX'),     # 30-year T-bond
        ('vix',  '^VIX'),
        ('dxy',  'DX-Y.NYB'),
    ]
    out = {}
    for key, sym in YF_YIELD_SYMS:
        try:
            _yf_wait_cooldown()
            with _yf_semaphore:
                _tk = yf.Ticker(sym)
                hist = _yf_history(_tk, timeout=10, period='5d', interval='1d')
            if hist.empty:
                continue
            closes = hist['Close'].dropna()
            if len(closes) < 1:
                continue
            last = float(closes.iloc[-1])
            prev = float(closes.iloc[-2]) if len(closes) >= 2 else last
            out[key] = {
                'v':   round(last, 4),
                'p':   round(prev, 4),
                'chg': round(last - prev, 4),
                'pct': round((last / prev - 1) * 100, 2) if prev else 0,
            }
        except Exception as e:
            if is_rate_limit_error(e):
                _yf_set_cooldown(10)
            print(f'  [macro] YF {sym}: {e}')

    # 2Y: interpola tra 3M e 5Y (Yahoo Finance non ha ^IRX2Y)
    if 'y2y' not in out and 'y3m' in out and 'y5y' in out:
        est = round(out['y3m']['v'] * 0.45 + out['y5y']['v'] * 0.55, 4)
        out['y2y'] = {'v': est, 'p': est, 'chg': 0, 'pct': 0, 'estimated': True}

    print(f'  [macro] yields ottenuti: {list(out.keys())}')
    result = {'yields': out, 'ts': int(time.time())}
    with _macro_lock:
        _macro_cache['macro'] = {'data': result, 'ts': time.time()}
    return result


def fetch_aggregated_news():
    """Flusso aggregato da più fonti RSS — cache 10 min."""
    with _rss_lock:
        c = _rss_cache.get('feed')
        if c and (time.time() - c['ts']) < RSS_TTL:
            return c['data']

    all_items = []
    with ThreadPoolExecutor(max_workers=4) as ex:
        futures = {ex.submit(_parse_rss_source, src): src for src in RSS_SOURCES}
        for fut in as_completed(futures, timeout=18):
            try:
                all_items.extend(fut.result())
            except Exception:
                pass

    # Ordina per data, deduplicazione per titolo (primi 55 caratteri)
    all_items.sort(key=lambda x: x['ts'], reverse=True)
    seen, unique = set(), []
    for it in all_items:
        key = it['title'][:55].lower().strip()
        if key not in seen and it['title']:
            seen.add(key)
            unique.append(it)

    # Traduzione in italiano — solo le prime 150 (già deduplicate) e non italiane
    # Limita a 150 PRIMA di tradurre per evitare rate-limit Google Translate
    to_show = unique[:150]
    to_tr = [it for it in to_show if it.get('lang') != 'it']
    if to_tr:
        def _tr(item):
            item['title'] = _translate_it(item['title'])
            if item['summary']:
                item['summary'] = _translate_it(item['summary'][:300])
            return item
        with ThreadPoolExecutor(max_workers=2) as ex:
            list(ex.map(_tr, to_tr))

    result = to_show
    with _rss_lock:
        _rss_cache['feed'] = {'data': result, 'ts': time.time()}
    return result


def fetch_news(symbol):
    """Ultime news via yfinance — cache 15 min.
    Prova prima con il ticker diretto; se vuoto (indici/valute/ETF) usa
    yf.Search() con la keyword derivata dal simbolo."""
    with _news_lock:
        c = _news_cache.get(symbol)
        if c and (time.time() - c['ts']) < NEWS_TTL:
            return c['data']
    data = []
    try:
        # ── Tentativo 1: news diretta per ticker (funziona per azioni) ──
        _tk_news = yf.Ticker(symbol)
        news = _yf_call(lambda: _tk_news.news, timeout=10, default=[]) or []

        # ── Tentativo 2: ricerca per keyword da simbolo (indici/valute) ──
        if not news:
            query = _symbol_to_query(symbol)
            try:
                sr   = _yf_call(lambda: yf.Search(query, news_count=8, enable_fuzzy_query=False), timeout=8, default=None)
                news = getattr(sr, 'news', []) or [] if sr else []
            except Exception:
                pass

        # ── Tentativo 3: nome completo da info (ETF europei) ─────────────
        if not news:
            try:
                info       = _yf_call(lambda: yf.Ticker(symbol).info, timeout=10, default={}) or {}
                short_name = info.get('shortName') or info.get('longName', '')
                if short_name:
                    sr   = yf.Search(short_name, news_count=8, enable_fuzzy_query=False)
                    news = getattr(sr, 'news', []) or []
            except Exception:
                pass

        for n in news[:8]:
            title, summary, url, publisher, pub_time = _parse_news_item(n)
            if not title:
                continue
            data.append({'title': title, 'summary': summary, 'url': url,
                         'publisher': publisher, 'time': pub_time})
    except Exception:
        pass

    # Traduci titoli e sommari in italiano (parallelo)
    if data:
        def translate_item(item):
            item['title']   = _translate_it(item['title'])
            item['summary'] = _translate_it(item['summary'])
            return item
        with ThreadPoolExecutor(max_workers=4) as ex:
            data = list(ex.map(translate_item, data))
    with _news_lock:
        _news_cache[symbol] = {'data': data, 'ts': time.time()}
    return data


def fetch_monthly(symbol):
    """Rendimenti mensili per matrice anno×mese — cache 1h.

    USA DATI GIORNALIERI + resample pandas per evitare il bug di yfinance
    con interval='1mo' (etichettatura barre ambigua tra versioni).
    auto_adjust=False: prezzi raw (coerente col resto del dashboard).
    """
    with _monthly_lock:
        c = _monthly_cache.get(symbol)
        if c and (time.time() - c['ts']) < MONTHLY_TTL:
            return c['data']
    try:
        import pandas as pd
        today    = datetime.date.today()
        # Partiamo da dicembre 5 anni fa → serve per calcolare gennaio dell'anno successivo
        start    = datetime.date(today.year - 6, 12, 1)
        end_date = today + datetime.timedelta(days=1)

        _tk_m = yf.Ticker(symbol)
        # Dati giornalieri auto-adjusted (dividendi + split già incorporati)
        hist = _yf_history(_tk_m, timeout=25, start=str(start), end=str(end_date),
                           interval='1d', auto_adjust=False)
        if hist is None or hist.empty:
            return {'error': 'Nessun dato disponibile'}

        # Ultimo close di ogni mese (Month End) — attributo inequivocabile
        closes_daily = hist['Close'].dropna()
        if len(closes_daily) < 2:
            return {'error': 'Dati insufficienti'}

        monthly_closes = _resample_month_end(closes_daily)
        if len(monthly_closes) < 2:
            return {'error': 'Dati mensili insufficienti'}

        monthly = {}
        prev_price = None
        for dt, price in monthly_closes.items():
            price = float(price)
            if math.isnan(price) or price <= 0:
                prev_price = price
                continue
            if prev_price is None or math.isnan(prev_price) or prev_price <= 0:
                prev_price = price
                continue

            # Il ritorno appartiene al MESE della barra corrente (dt = fine mese)
            year  = str(dt.year)
            month = str(dt.month)
            ret   = round((price / prev_price - 1) * 100, 2)
            if not math.isnan(ret):
                if year not in monthly:
                    monthly[year] = {}
                monthly[year][month] = ret
            prev_price = price

        # Filtra solo anni richiesti (ultimi 6)
        min_year = str(today.year - 5)
        monthly = {y: m for y, m in monthly.items() if y >= min_year}

        # YTD composto per ogni anno
        ytd = {}
        for year, months in monthly.items():
            c = 1.0
            for m in sorted(months.keys(), key=int):
                v = months[m]
                if not math.isnan(v):
                    c *= 1 + v / 100
            ytd[year] = round((c - 1) * 100, 2)

        result = {'data': monthly, 'years': sorted(monthly.keys()), 'ytd': ytd}
    except Exception as e:
        result = {'error': str(e)}

    # Gli errori (Yahoo momentaneamente lento o vuoto) restano in cache solo 20 secondi
    _ts = time.time() - (MONTHLY_TTL - 20 if 'error' in result else 0)
    with _monthly_lock:
        _monthly_cache[symbol] = {'data': result, 'ts': _ts}
    return result


def fetch_weekly(symbol):
    """Rendimenti settimanali da inizio anno corrente (ISO) — cache 1h."""
    with _weekly_lock:
        c = _weekly_cache.get(symbol)
        if c and (time.time() - c['ts']) < WEEKLY_TTL:
            return c['data']
    try:
        today    = datetime.date.today()
        cur_year = today.year
        # Partiamo da dicembre dell'anno precedente per avere il close di chiusura
        # dell'ultima settimana dell'anno scorso (necessario per calcolare il rendimento
        # della settimana 1 dell'anno corrente, che spesso inizia a fine dicembre ISO)
        # Usa dati giornalieri + resample settimanale (W-FRI = settimana chiusa venerdì)
        # per evitare bug di yfinance con interval='1wk'
        start    = datetime.date(cur_year - 1, 12, 1)
        end_date = today + datetime.timedelta(days=1)
        _tk_w = yf.Ticker(symbol)
        hist  = _yf_history(_tk_w, timeout=20, start=str(start), end=str(end_date),
                            interval='1d', auto_adjust=False)
        if hist is None or hist.empty:
            return {'error': 'Nessun dato settimanale'}

        import pandas as pd
        closes_daily = hist['Close'].dropna()
        # Resample a settimane (venerdì come fine settimana ISO)
        weekly_closes = closes_daily.resample('W').last().dropna()

        weekly = {}
        prev_price = None
        for dt, price in weekly_closes.items():
            price = float(price)
            if math.isnan(price) or price <= 0:
                prev_price = price
                continue
            if prev_price is None or math.isnan(prev_price) or prev_price <= 0:
                prev_price = price
                continue
            iso      = dt.isocalendar()
            iso_year = str(iso[0])
            iso_week = str(iso[1])
            if iso_year != str(cur_year):
                prev_price = price
                continue
            ret = round((price / prev_price - 1) * 100, 2)
            if not math.isnan(ret):
                if iso_year not in weekly:
                    weekly[iso_year] = {}
                weekly[iso_year][iso_week] = ret
            prev_price = price

        years = sorted(weekly.keys())
        result = {'data': weekly, 'years': years}
    except Exception as e:
        result = {'error': str(e)}

    # Gli errori (Yahoo momentaneamente lento o vuoto) restano in cache solo 20 secondi
    _ts = time.time() - (WEEKLY_TTL - 20 if 'error' in result else 0)
    with _weekly_lock:
        _weekly_cache[symbol] = {'data': result, 'ts': _ts}
    return result


def fetch_seasonal(symbol):
    """Stagionalità: rendimento medio mensile su 10 anni — cache 6h.

    Usa dati giornalieri + resample pandas per evitare il bug di yfinance
    con interval='1mo' (attribuzione errata del mese).
    """
    with _seasonal_lock:
        c = _seasonal_cache.get(symbol)
        if c and (time.time() - c['ts']) < SEASONAL_TTL:
            return c['data']
    try:
        import pandas as pd
        today = datetime.date.today()
        # Inizia da novembre dell'anno -10 per avere dicembre come riferimento per gennaio
        start    = datetime.date(today.year - 11, 12, 1)
        end_date = today + datetime.timedelta(days=1)
        _tk_s = yf.Ticker(symbol)
        hist  = _yf_history(_tk_s, timeout=25, start=str(start), end=str(end_date),
                            interval='1d', auto_adjust=False)
        if hist is None or hist.empty:
            result = {'error': 'Nessun dato stagionale disponibile'}
        else:
            closes_daily = hist['Close'].dropna()
            # Ultimo close di ogni mese — etichetta = fine mese (es. 2023-04-30)
            monthly_closes = _resample_month_end(closes_daily)

            MONTHS_IT = ['Gen','Feb','Mar','Apr','Mag','Giu',
                         'Lug','Ago','Set','Ott','Nov','Dic']
            by_month = {m: [] for m in range(1, 13)}
            yearly   = {}

            prev_price = None
            for dt, price in monthly_closes.items():
                price = float(price)
                if math.isnan(price) or price <= 0:
                    prev_price = price
                    continue
                if prev_price is None or math.isnan(prev_price) or prev_price <= 0:
                    prev_price = price
                    continue

                # dt = fine mese → dt.month è il mese corretto del ritorno
                ret  = round((price / prev_price - 1) * 100, 2)
                year = str(dt.year)
                mon  = dt.month

                # Includi solo gli ultimi 10 anni completi
                if dt.year < today.year - 10:
                    prev_price = price
                    continue

                if not math.isnan(ret):
                    by_month[mon].append(ret)
                    if year not in yearly:
                        yearly[year] = {}
                    yearly[year][str(mon)] = ret
                prev_price = price

            avg_by_month = {}
            pos_rate     = {}
            for m in range(1, 13):
                vals = by_month[m]
                avg_by_month[str(m)] = round(sum(vals) / len(vals), 2) if vals else None
                pos_rate[str(m)]     = round(sum(1 for v in vals if v > 0) / len(vals) * 100, 0) if vals else None

            result = {
                'avg':     avg_by_month,
                'posRate': pos_rate,
                'months':  MONTHS_IT,
                'yearly':  yearly,
                'years':   sorted(yearly.keys()),
            }
    except Exception as e:
        result = {'error': str(e)}

    with _seasonal_lock:
        _seasonal_cache[symbol] = {'data': result, 'ts': time.time()}
    return result


def fetch_calendar():
    """Calendario macro alto impatto da ForexFactory — cache 30 min."""
    with _cal_lock:
        c = _cal_cache.get('cal')
        if c and (time.time() - c['ts']) < CAL_TTL:
            return c['data']
    data = []
    try:
        import requests as req
        headers = {'User-Agent': 'Mozilla/5.0'}
        events = []
        for url in ['https://nfs.faireconomy.media/ff_calendar_thisweek.json',
                    'https://nfs.faireconomy.media/ff_calendar_nextweek.json']:
            try:
                r = req.get(url, timeout=8, headers=headers)
                events.extend(r.json())
            except Exception:
                pass
        high = [e for e in events if e.get('impact') == 'High']
        high.sort(key=lambda e: e.get('date', ''))
        data = high[:40]
    except Exception:
        pass
    with _cal_lock:
        _cal_cache['cal'] = {'data': data, 'ts': time.time()}
    return data



# Giorni calendario di lookback extra per calcolare MA50/MA200 correttamente dal primo giorno
# Giornaliero: 200 gg trading ≈ 290 gg calendario + buffer → 320
# Settimanale:  200 settimane = 1400 gg calendario + buffer → 1450
import threading as _threading
import bisect   as _bisect

_signals_store      = {}
_signals_lock       = _threading.Lock()
_start_dates        = {}   # {symbol: {signal, data_segnale, nuovo}}
_start_dates_lock   = _threading.Lock()

# ── market history cache (VIX + S&P500, one download per day) ─────────────────
_mkt_hist        = {}   # {'vix': {date_str: float}, 'sp500': {date_str: float}}
_mkt_hist_lock   = _threading.Lock()
_mkt_hist_date   = None

def _ultimo_giorno_borsa(d=None):
    """Ultimo giorno di Borsa (lun-ven) fino a d (default oggi): nel weekend e' il venerdi'.
    Serve per i campi «dati al»: i dati non sono mai «di sabato o domenica»."""
    d = d or datetime.date.today()
    while d.weekday() >= 5:
        d -= datetime.timedelta(days=1)
    return d


def _venerdi_riferimento(data_ref):
    """Venerdi' di riferimento per le variazioni della settimana: il venerdi' PRECEDENTE alla
    settimana dell'ultima seduta. Se data_ref cade nel weekend si parte dal venerdi' che ha
    chiuso la settimana (es. domenica 20/12 -> ultima seduta ven 18/12 -> riferimento ven 11/12),
    cosi' la variazione e' venerdi' contro venerdi' anche con il file generato nel fine settimana."""
    d = data_ref
    while d.weekday() >= 5:
        d -= datetime.timedelta(days=1)
    return d - datetime.timedelta(days=((d.weekday() - 4) % 7) or 7)


def _prev_friday_str():
    """ISO date of the Friday ending the PREVIOUS calendar week."""
    today = datetime.date.today()
    dow   = today.weekday()  # 0=Mon, 6=Sun
    monday_cw = today - datetime.timedelta(days=dow if dow <= 5 else 6)
    return (monday_cw - datetime.timedelta(days=3)).isoformat()


def _ensure_market_history():
    """Downloads VIX and S&P500 history once per calendar day."""
    global _mkt_hist_date
    today_str = datetime.date.today().isoformat()
    with _mkt_hist_lock:
        if _mkt_hist_date == today_str:
            return
    try:
        import yfinance as yf
        end   = (datetime.date.today() + datetime.timedelta(days=1)).isoformat()
        start = (datetime.date.today() - datetime.timedelta(days=420)).isoformat()
        def _fetch(sym):
            h = yf.Ticker(sym).history(start=start, end=end, auto_adjust=False)
            if h is None or h.empty:
                return {}
            return {d.date().isoformat(): float(v)
                    for d, v in zip(h.index, h['Close'])}
        vix_d   = _fetch('^VIX')
        sp500_d = _fetch('^GSPC')
        with _mkt_hist_lock:
            _mkt_hist.update({'vix': vix_d, 'sp500': sp500_d})
            _mkt_hist_date = today_str
        print(f'[history] VIX {len(vix_d)} days, SP500 {len(sp500_d)} days')
    except Exception as e:
        print(f'[history] load error: {e}')

# ── signal formula constants — mirror JS computeAssetSignal exactly ───────────
_STOCK_CATS  = frozenset(['TITOLI USA','TITOLI EUROPA','TITOLI IT BIG CAP','SVIZZERA','ULTRABIG'])
_BOND_CATS   = frozenset(['INDICE OBBLIGAZIONARIO','ETF OBB. MASTER'])
_COMM_CATS   = frozenset(['MATERIE PRIME','ETF COMM. MASTER'])
_EQUITY_CATS = frozenset([
    'TITOLI USA','TITOLI EUROPA','TITOLI IT BIG CAP','SVIZZERA','ULTRABIG',
    'INDICI USA','INDICI EUROPA','INDICI MONDO','SETTORI ETF','ETF AZ. MASTER','ETF MEGATREND',
])
# CB_RATES: ECB hike + BOJ hike = 2 hikes, 0 cuts → hikes > cuts → bond adj = -15
_BOND_ADJ = -15
_COMMODITY_SEASONAL = {
    'GC=F': [4,4,-2,-3,-3,1,2,6,8,5,3,4],
    'SI=F': [3,3,4,2,-2,-2,-1,5,6,4,2,3],
    'CL=F': [-3,-2,4,6,5,3,2,-1,-2,-1,-2,-3],
    'NG=F': [5,2,-3,-5,-4,-4,-3,-1,1,3,5,6],
    'HG=F': [-1,1,3,3,2,-1,-2,-2,1,2,2,1],
    'ZW=F': [2,3,5,4,6,-2,-3,-2,-1,1,2,2],
    'ZC=F': [-1,1,2,4,5,6,3,-2,-3,-1,-1,-1],
}

def _momentum_score_py(p7, p30, p60, p90):
    """Exact replica of JS momentumScore() base score (without RS blend)."""
    def _n(v, maxp):
        if v is None: return None
        return max(0.0, min(100.0, (v / maxp) * 50.0 + 50.0))
    ws, wt = 0.0, 0.0
    for v, w in [(_n(p7,10), 0.15), (_n(p30,15), 0.25), (_n(p60,20), 0.30), (_n(p90,25), 0.30)]:
        if v is not None:
            ws += v * w
            wt += w
    return ws / wt if wt > 0 else None


def _compute_start_date(sg):
    """Downloads ~420 days; uses full momentumScore formula + VIX/MA/RS/bond/seasonal."""
    sym   = sg.get('simbolo', '')
    sig   = sg.get('segnale', '')
    cat   = sg.get('categoria', '')
    today = datetime.date.today()
    fallback = (sg.get('data_prezzo') or today.isoformat(), 'NEUTRO', 1, True)
    try:
        import yfinance as yf

        with _mkt_hist_lock:
            vix_hist   = dict(_mkt_hist.get('vix',   {}))
            sp500_hist = dict(_mkt_hist.get('sp500', {}))

        # Download symbol prices (420 days covers MA200 + 220 day lookback)
        start_dl = (today - datetime.timedelta(days=420)).isoformat()
        end_dl   = (today + datetime.timedelta(days=1)).isoformat()
        hist     = yf.Ticker(sym).history(start=start_dl, end=end_dl, auto_adjust=False)
        if hist is None or hist.empty or len(hist) < 15:
            return fallback
        closes = hist['Close'].tolist()
        dates  = [d.date().isoformat() for d in hist.index]
        n      = len(closes)

        is_stock  = cat in _STOCK_CATS
        is_equity = is_stock or cat in _EQUITY_CATS
        is_bond   = cat in _BOND_CATS
        is_comm   = cat in _COMM_CATS

        # Precompute MA50/MA200 arrays for stocks
        ma50_arr  = [None] * n
        ma200_arr = [None] * n
        if is_stock:
            for i in range(49, n):
                ma50_arr[i]  = sum(closes[i-49:i+1]) / 50
            for i in range(199, n):
                ma200_arr[i] = sum(closes[i-199:i+1]) / 200

        # Sorted arrays for binary-search lookups
        sp_items = sorted(sp500_hist.items())
        sp_dates = [d for d, _ in sp_items]
        sp_cls   = [v for _, v in sp_items]

        vx_items = sorted(vix_hist.items())
        vx_dates = [d for d, _ in vx_items]
        vx_cls   = [v for _, v in vx_items]

        def _sp500_p21(date_str):
            """SP500 return over 21 bars — matches browser's p30 period (priceNAgo 21)."""
            idx = _bisect.bisect_right(sp_dates, date_str) - 1
            if idx < 21: return None
            j21 = idx - 21
            return (sp_cls[idx] / sp_cls[j21] - 1) * 100 if sp_cls[j21] > 0 else None

        def _vix_at(date_str):
            """Single daily VIX close — matches browser's getVixLevel() (unsmoothed)."""
            idx = _bisect.bisect_right(vx_dates, date_str) - 1
            return vx_cls[idx] if idx >= 0 else None

        def _week_start_p_sd(i):
            """Last close BEFORE Monday of the week containing dates[i].
            Mirrors browser's priceAtWeekStart()."""
            d = datetime.date.fromisoformat(dates[i])
            monday_str = (d - datetime.timedelta(days=d.weekday())).isoformat()
            j = _bisect.bisect_left(dates, monday_str) - 1
            return closes[j] if j >= 0 else None

        def _classify_full(i):
            if i < 65: return None  # need 63 bars for p90
            c = closes[i]
            if c <= 0: return None
            # p7: price at week start (last Friday before current Monday)
            ws = _week_start_p_sd(i)
            p7  = (c / ws - 1) * 100 if ws and ws > 0 else None
            # p30=21bars, p60=42bars, p90=63bars — mirrors browser priceNAgo(21/42/63)
            def pct(j): return (c / closes[j] - 1) * 100 if closes[j] > 0 else None
            p30 = pct(i-21) if i >= 21 else None
            p60 = pct(i-42) if i >= 42 else None
            p90 = pct(i-63) if i >= 63 else None

            score = _momentum_score_py(p7, p30, p60, p90)
            if score is None: return None

            # RS blend for stocks: use 21-bar SP500 (matches browser's p30 period)
            if is_stock and p30 is not None:
                bench = _sp500_p21(dates[i])
                if bench is not None:
                    rs = ((1 + p30/100) / (1 + bench/100) - 1) * 100
                    rs_score = max(0.0, min(100.0, (rs / 20) * 50 + 50))
                    score = score * 0.70 + rs_score * 0.30

            # VIX adjustment for equity categories
            if is_equity:
                vix = _vix_at(dates[i])
                if vix is not None:
                    if   vix >= 35: score = max(0.0, score - 15)
                    elif vix >= 25: score = max(0.0, score - 10)
                    elif vix >= 20: score = max(0.0, score -  5)
                    elif vix <  15: score = min(100.0, score + 5)

            # MA adjustment for stocks
            if is_stock and ma50_arr[i] is not None and ma200_arr[i] is not None:
                above50, above200 = c > ma50_arr[i], c > ma200_arr[i]
                if   not above50 and not above200: score = max(0.0, score - 10)
                elif above50     and above200:     score = min(100.0, score + 5)
                elif not above50 and above200:     score = max(0.0, score -  5)

            # Bond adjustment (static from CB_RATES config)
            if is_bond:
                score = max(0.0, min(100.0, score + _BOND_ADJ))

            # Commodity seasonality
            if is_comm and sym in _COMMODITY_SEASONAL:
                try:
                    m = datetime.date.fromisoformat(dates[i]).month - 1
                    score = max(0.0, min(100.0, score + _COMMODITY_SEASONAL[sym][m]))
                except Exception:
                    pass

            if score >= 70: return 'BUY'
            if score < 30:  return 'SELL'  # mirrors browser: score < 30 (not <= 29)
            return 'HOLD'

        # Walk backwards: find start of streak, segnale_prec, and sedute count
        start_date   = dates[-1]
        start_i      = n - 1
        segnale_prec = 'NEUTRO'
        for i in range(n - 2, max(-1, n - 181), -1):
            if _classify_full(i) != sig:
                prv = _classify_full(i)
                segnale_prec = prv if prv in ('BUY', 'SELL') else 'NEUTRO'
                break
            start_date = dates[i]
            start_i    = i
        sedute = n - start_i
        nuovo  = (today - datetime.date.fromisoformat(start_date)).days <= 7
        return start_date, segnale_prec, sedute, nuovo

    except Exception as e:
        print(f'[signals] {sym}: {e}')
        return fallback[0], fallback[1], fallback[2], fallback[3]


def _compute_all_start_dates(segnali):
    """Background thread: loads market history once, then computes start dates for changed signals."""
    _ensure_market_history()   # VIX + SP500 downloaded once here, before threads spawn
    to_compute = []
    with _start_dates_lock:
        for sg in segnali:
            sym = sg.get('simbolo', '')
            existing = _start_dates.get(sym, {})
            if existing.get('signal') != sg.get('segnale') or not existing.get('data_segnale'):
                to_compute.append(sg)
    if not to_compute:
        return
    print(f'[signals] calcolo date su {len(to_compute)} simboli…')
    with ThreadPoolExecutor(max_workers=10) as ex:
        futures = {ex.submit(_compute_start_date, sg): sg.get('simbolo', '') for sg in to_compute}
        for f in as_completed(futures):
            sym = futures[f]
            try:
                start_date, segnale_prec, sedute, nuovo = f.result()
                sg_sig = next((s.get('segnale') for s in to_compute if s.get('simbolo') == sym), '')
                with _start_dates_lock:
                    _start_dates[sym] = {
                        'signal': sg_sig, 'data_segnale': start_date,
                        'segnale_prec': segnale_prec, 'sedute': sedute, 'nuovo': nuovo,
                    }
            except Exception as e:
                print(f'[signals] {sym} result error: {e}')
    print('[signals] calcolo completato')

# ═══════════════════════════════════════════════════════
#  AUTO-COMPUTE: simboli letti dinamicamente da monitor-mercati.html
#  Così ogni titolo aggiunto alla dashboard viene automaticamente incluso.
# ═══════════════════════════════════════════════════════
def _load_instruments_from_html():
    """Parse the INSTRUMENTS array from monitor-mercati.html.
    Returns list of (sym, cat, name) in dashboard order."""
    import re as _re_inst
    html_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'monitor-mercati.html')
    try:
        with open(html_path, encoding='utf-8') as f:
            html = f.read()
    except Exception as e:
        print(f'[auto] WARNING: could not read HTML for symbols: {e}')
        return []
    m = _re_inst.search(r'const INSTRUMENTS\s*=\s*\[(.*?)\n\];', html, _re_inst.DOTALL)
    if not m:
        print('[auto] WARNING: INSTRUMENTS array not found in HTML')
        return []
    block = m.group(1)
    # Match: {s:'SYM', ..., a:'CAT', ..., i:'NAME' or "NAME", ...}
    # i field can use single or double quotes (e.g. i:"L'Oréal")
    pat = _re_inst.compile(
        r"\{s:'([^']+)'[^}]*a:'([^']+)'[^}]*i:(?:'([^']*)'|\"([^\"]*)\")",
    )
    result, seen = [], set()
    for mo in pat.finditer(block):
        sym  = mo.group(1)
        cat  = mo.group(2)
        name = mo.group(3) if mo.group(3) is not None else mo.group(4)
        if sym not in seen:
            seen.add(sym)
            result.append((sym, cat, name))
    print(f'[auto] Caricati {len(result)} simboli da INSTRUMENTS (monitor-mercati.html)')
    return result

# _INSTRUMENTS_LOOKUP: sym -> (cat, name) for /api/trend and other endpoints
def _build_instruments_lookup(syms_list):
    return {sym: (cat, name) for sym, cat, name in syms_list}

_AUTO_SYMBOLS_PLACEHOLDER = [
    ('IWRD.AS','INDICE AZIONARIO','MSCI World (ETF)'),
    ('FTSEMIB.MI','INDICE AZIONARIO','FTSE MIB'),
    ('^STOXX50E','INDICE AZIONARIO','Euro Stoxx 50'),
    ('^STOXX','INDICE AZIONARIO','STOXX Europe 600'),
    ('^FTSE','INDICE AZIONARIO','FTSE 100'),
    ('^GDAXI','INDICE AZIONARIO','DAX'),
    ('^FCHI','INDICE AZIONARIO','CAC 40'),
    ('^SSMI','INDICE AZIONARIO','SMI'),
    ('^IBEX','INDICE AZIONARIO','IBEX 35'),
    ('^DJI','INDICE AZIONARIO','Dow Jones'),
    ('^IXIC','INDICE AZIONARIO','Nasdaq Composite'),
    ('^NDX','INDICE AZIONARIO','Nasdaq 100'),
    ('^GSPC','INDICE AZIONARIO','S&P 500'),
    ('^BVSP','INDICE AZIONARIO','BOVESPA'),
    ('^MXX','INDICE AZIONARIO','S&P/BMV IPC'),
    ('^N225','INDICE AZIONARIO','Nikkei 225'),
    ('^HSI','INDICE AZIONARIO','Hang Seng'),
    ('000001.SS','INDICE AZIONARIO','Shanghai Composite'),
    ('399001.SZ','INDICE AZIONARIO','SZSE Component'),
    ('^BSESN','INDICE AZIONARIO','BSE Sensex'),
    ('^NSEI','INDICE AZIONARIO','Nifty 50'),
    ('^AXJO','INDICE AZIONARIO','S&P/ASX 200'),
    ('IBTS.AS','INDICE OBBLIGAZIONARIO','EUR Govt Bond 1-3Y (ETF)'),
    ('IBGL.AS','INDICE OBBLIGAZIONARIO','EUR Govt Bond Broad (ETF)'),
    ('IEAC.AS','INDICE OBBLIGAZIONARIO','EUR Corp Bond IG (ETF)'),
    ('HYLE.DE','INDICE OBBLIGAZIONARIO','EUR High Yield (ETF)'),
    ('TLT','INDICE OBBLIGAZIONARIO','US Treasury 20+Y (ETF)'),
    ('IEF','INDICE OBBLIGAZIONARIO','US Treasury 7-10Y (ETF)'),
    ('AGG','INDICE OBBLIGAZIONARIO','US Aggregate Bond (ETF)'),
    ('HYG','INDICE OBBLIGAZIONARIO','US High Yield (ETF)'),
    ('EMB','INDICE OBBLIGAZIONARIO','EM Bond USD (ETF)'),
    ('GC=F','MATERIA PRIMA','Oro (Gold)'),
    ('SI=F','MATERIA PRIMA','Argento (Silver)'),
    ('PL=F','MATERIA PRIMA','Platino'),
    ('HG=F','MATERIA PRIMA','Rame (Copper)'),
    ('CL=F','MATERIA PRIMA','Petrolio WTI'),
    ('BZ=F','MATERIA PRIMA','Petrolio Brent'),
    ('NG=F','MATERIA PRIMA','Gas Naturale'),
    ('ZW=F','MATERIA PRIMA','Grano (Wheat)'),
    ('ZC=F','MATERIA PRIMA','Mais (Corn)'),
    ('NOKIA.HE','TITOLI EUROPA','Nokia'),
    ('IBE.MC','TITOLI EUROPA','Iberdrola'),
    ('ENGI.PA','TITOLI EUROPA','Engie'),
    ('TTE.PA','TITOLI EUROPA','TotalEnergies'),
    ('AD.AS','TITOLI EUROPA','Ahold Delhaize'),
    ('BAS.DE','TITOLI EUROPA','BASF'),
    ('DTE.DE','TITOLI EUROPA','Deutsche Telekom'),
    ('DG.PA','TITOLI EUROPA','Vinci'),
    ('LIN.DE','TITOLI EUROPA','Linde'),
    ('ABI.BR','TITOLI EUROPA','Anheuser-Busch InBev'),
    ('DB1.DE','TITOLI EUROPA','Deutsche Börse'),
    ('AI.PA','TITOLI EUROPA','Air Liquide'),
    ('BNP.PA','TITOLI EUROPA','BNP Paribas'),
    ('MUV2.DE','TITOLI EUROPA','Munich Re'),
    ('SU.PA','TITOLI EUROPA','Schneider Electric'),
    ('UNA.AS','TITOLI EUROPA','Unilever'),
    ('CS.PA','TITOLI EUROPA','AXA'),
    ('BAYN.DE','TITOLI EUROPA','Bayer'),
    ('DHL.DE','TITOLI EUROPA','DHL Group'),
    ('INGA.AS','TITOLI EUROPA','ING Groep'),
    ('SAN.MC','TITOLI EUROPA','Banco Santander'),
    ('PHIA.AS','TITOLI EUROPA','Philips'),
    ('ALV.DE','TITOLI EUROPA','Allianz'),
    ('BN.PA','TITOLI EUROPA','Danone'),
    ('SAF.PA','TITOLI EUROPA','Safran'),
    ('ITX.MC','TITOLI EUROPA','Inditex'),
    ('SAN.PA','TITOLI EUROPA','Sanofi'),
    ('KNEBV.HE','TITOLI EUROPA','KONE'),
    ('VNA.DE','TITOLI EUROPA','Vonovia'),
    ('KER.PA','TITOLI EUROPA','Kering'),
    ('LHA.DE','TITOLI EUROPA','Lufthansa'),
    ('BMW.DE','TITOLI EUROPA','BMW'),
    ('SIE.DE','TITOLI EUROPA','Siemens'),
    ('MBG.DE','TITOLI EUROPA','Mercedes-Benz'),
    ('VOW3.DE','TITOLI EUROPA','Volkswagen'),
    ('ADS.DE','TITOLI EUROPA','Adidas'),
    ('MC.PA','TITOLI EUROPA','LVMH'),
    ('AMS.MC','TITOLI EUROPA','Amadeus IT'),
    ('TUI1.DE','TITOLI EUROPA','TUI'),
    ('AF.PA','TITOLI EUROPA','Air France-KLM'),
    ('AIR.PA','TITOLI EUROPA','Airbus'),
    ('PRX.AS','TITOLI EUROPA','Prosus'),
    ('SAP.DE','TITOLI EUROPA','SAP'),
    ('RI.PA','TITOLI EUROPA','Pernod-Ricard'),
    ('ADYEN.AS','TITOLI EUROPA','Adyen'),
    ('VIV.PA','TITOLI EUROPA','Vivendi'),
    ('DHER.DE','TITOLI EUROPA','Delivery Hero'),
    ('EL.PA','TITOLI EUROPA','EssilorLuxottica'),
    ('OR.PA','TITOLI EUROPA',"L'Oréal"),
    ('A2A.MI','TITOLI IT BIG CAP','A2A'),
    ('AMP.MI','TITOLI IT BIG CAP','Amplifon'),
    ('AZM.MI','TITOLI IT BIG CAP','Azimut'),
    ('BMED.MI','TITOLI IT BIG CAP','Banca Mediolanum'),
    ('BMPS.MI','TITOLI IT BIG CAP','Monte Paschi Siena'),
    ('BAMI.MI','TITOLI IT BIG CAP','Banco BPM'),
    ('BPE.MI','TITOLI IT BIG CAP','BPER Banca'),
    ('BC.MI','TITOLI IT BIG CAP','Brunello Cucinelli'),
    ('BZU.MI','TITOLI IT BIG CAP','Buzzi'),
    ('CPR.MI','TITOLI IT BIG CAP','Campari'),
    ('DIA.MI','TITOLI IT BIG CAP','DiaSorin'),
    ('ENEL.MI','TITOLI IT BIG CAP','Enel'),
    ('ENI.MI','TITOLI IT BIG CAP','Eni'),
    ('RACE.MI','TITOLI IT BIG CAP','Ferrari'),
    ('FBK.MI','TITOLI IT BIG CAP','FinecoBank'),
    ('G.MI','TITOLI IT BIG CAP','Generali Ass.'),
    ('HER.MI','TITOLI IT BIG CAP','Hera'),
    ('IP.MI','TITOLI IT BIG CAP','Interpump Group'),
    ('ISP.MI','TITOLI IT BIG CAP','Intesa Sanpaolo'),
    ('INW.MI','TITOLI IT BIG CAP','INWIT'),
    ('IG.MI','TITOLI IT BIG CAP','Italgas'),
    ('IVG.MI','TITOLI IT BIG CAP','Iveco Group'),
    ('LDO.MI','TITOLI IT BIG CAP','Leonardo'),
    ('MB.MI','TITOLI IT BIG CAP','Mediobanca'),
    ('MONC.MI','TITOLI IT BIG CAP','Moncler'),
    ('NEXI.MI','TITOLI IT BIG CAP','Nexi'),
    ('PIRC.MI','TITOLI IT BIG CAP','Pirelli & C.'),
    ('PST.MI','TITOLI IT BIG CAP','Poste Italiane'),
    ('PRY.MI','TITOLI IT BIG CAP','Prysmian'),
    ('SPM.MI','TITOLI IT BIG CAP','Saipem'),
    ('SRG.MI','TITOLI IT BIG CAP','Snam'),
    ('STLAM.MI','TITOLI IT BIG CAP','Stellantis'),
    ('STM','TITOLI IT BIG CAP','STMicroelectronics'),
    ('TIT.MI','TITOLI IT BIG CAP','Telecom Italia'),
    ('TEN.MI','TITOLI IT BIG CAP','Tenaris'),
    ('TRN.MI','TITOLI IT BIG CAP','Terna'),
    ('UCG.MI','TITOLI IT BIG CAP','UniCredit'),
    ('UNI.MI','TITOLI IT BIG CAP','Unipol'),
    ('MMM','TITOLI USA','3M Company'),
    ('ADBE','TITOLI USA','Adobe Systems'),
    ('BABA','TITOLI USA','Alibaba Group'),
    ('GOOGL','TITOLI USA','Alphabet'),
    ('AMZN','TITOLI USA','Amazon'),
    ('AMD','TITOLI USA','AMD'),
    ('AMGN','TITOLI USA','Amgen'),
    ('AAPL','TITOLI USA','Apple'),
    ('ASML','TITOLI USA','ASML Holding'),
    ('T','TITOLI USA','AT&T'),
    ('BAC','TITOLI USA','Bank of America'),
    ('BRK-B','TITOLI USA','Berkshire Hath. B'),
    ('BA','TITOLI USA','Boeing'),
    ('AVGO','TITOLI USA','Broadcom'),
    ('CVX','TITOLI USA','Chevron'),
    ('C','TITOLI USA','Citigroup'),
    ('KO','TITOLI USA','Coca Cola'),
    ('CMCSA','TITOLI USA','Comcast'),
    ('COST','TITOLI USA','Costco'),
    ('LLY','TITOLI USA','Eli Lilly'),
    ('XOM','TITOLI USA','Exxon Mobil'),
    ('GS','TITOLI USA','Goldman Sachs'),
    ('HD','TITOLI USA','Home Depot'),
    ('INTC','TITOLI USA','Intel'),
    ('QQQ','TITOLI USA','Invesco QQQ Trust'),
    ('JNJ','TITOLI USA','Johnson & Johnson'),
    ('JPM','TITOLI USA','JP Morgan'),
    ('MA','TITOLI USA','Mastercard'),
    ('MRK','TITOLI USA','Merck & Co.'),
    ('META','TITOLI USA','Meta Platforms'),
    ('MU','TITOLI USA','Micron Technology'),
    ('MSFT','TITOLI USA','Microsoft'),
    ('MS','TITOLI USA','Morgan Stanley'),
    ('NFLX','TITOLI USA','Netflix'),
    ('NVDA','TITOLI USA','Nvidia'),
    ('OXY','TITOLI USA','Occidental'),
    ('PYPL','TITOLI USA','PayPal'),
    ('PEP','TITOLI USA','PepsiCo'),
    ('PFE','TITOLI USA','Pfizer'),
    ('PDD','TITOLI USA','PDD Holdings'),
    ('PG','TITOLI USA','Procter & Gamble'),
    ('QCOM','TITOLI USA','Qualcomm'),
    ('CRM','TITOLI USA','Salesforce'),
    ('SHOP','TITOLI USA','Shopify'),
    ('GLD','TITOLI USA','SPDR Gold Shares'),
    ('TSM','TITOLI USA','Taiwan Semiconductor'),
    ('TSLA','TITOLI USA','Tesla'),
    ('TXN','TITOLI USA','Texas Instruments'),
    ('UNH','TITOLI USA','UnitedHealth Group'),
    ('VZ','TITOLI USA','Verizon'),
    ('V','TITOLI USA','Visa'),
    ('WMT','TITOLI USA','Walmart'),
    ('DIS','TITOLI USA','Walt Disney'),
    ('WFC','TITOLI USA','Wells Fargo'),
    ('MCD','TITOLI USA',"McDonald's"),
    ('EXSA.DE','ETF AZ. MASTER','iSh. Euro Stoxx'),
    ('DJMC.AS','ETF AZ. MASTER','iSh. Euro Stoxx Mid'),
    ('DJSC.AS','ETF AZ. MASTER','iSh. Euro Stoxx Small'),
    ('CN1.PA','ETF AZ. MASTER','Amundi MSCI Nordic'),
    ('SXR8.DE','ETF AZ. MASTER','iSh. Core S&P500'),
    ('IUSE.L','ETF AZ. MASTER','iSh. S&P500 EUR Hedged'),
    ('NDXH.PA','ETF AZ. MASTER','Amundi Nasdaq-100 Hed.'),
    ('CNDX.AS','ETF AZ. MASTER','iSh. Nasdaq 100'),
    ('IJPE.AS','ETF AZ. MASTER','iSh. MSCI Japan EUR Hdg'),
    ('IWDE.AS','ETF AZ. MASTER','iSh. MSCI World EUR Hdg'),
    ('AEEM.PA','ETF AZ. MASTER','Amundi MSCI Emerging'),
    ('XCS6.DE','ETF AZ. MASTER','Xtrackers MSCI China'),
    ('ALAT.PA','ETF AZ. MASTER','Amundi MSCI Latin America'),
    ('EGOV.PA','ETF OBB. MASTER','Amundi Euro Govt Bond'),
    ('IHYG.L','ETF OBB. MASTER','iSh. High Yield Corp'),
    ('ITPS.L','ETF OBB. MASTER','iSh. $ TIPS'),
    ('IBTM.L','ETF OBB. MASTER','iSh. Treasury 7-10yr'),
    ('LQDE.L','ETF OBB. MASTER','iSh. $ Corp Bond'),
    ('IHYU.L','ETF OBB. MASTER','iSh. $ High Yield'),
    ('XEMB.DE','ETF OBB. MASTER','Xtrackers EM Bond EUR H'),
    ('XGIN.DE','ETF OBB. MASTER','Xtrackers Gl Inf-Link'),
    ('PHAU.AS','ETF COMM. MASTER','WisdomTree Phys. Gold'),
    ('PHAG.AS','ETF COMM. MASTER','WisdomTree Phys. Silver'),
    ('COMO.PA','ETF COMM. MASTER','Amundi Bloom. Cmd Ex Agr'),
    ('BRNT.L','ETF COMM. MASTER','WisdomTree Brent Crude'),
    ('INFL.PA','ETF OBB. MASTER','Lyxor EUR 2-10y Inflat.'),
    ('INFU.PA','ETF OBB. MASTER','Lyxor USD 10Y Inflation'),
    ('GLUX.PA','ETF MEGATREND','Amundi S&P Global Luxury'),
    ('GOAI.PA','ETF MEGATREND','Amundi Stx Glob AI'),
    ('FSKY.L','ETF MEGATREND','First Trust Cloud Computing'),
    ('BLOK.L','ETF MEGATREND','First Trust Blockchain'),
    ('URNU.L','ETF MEGATREND','Global X Uranium'),
    ('BCHN.L','ETF MEGATREND','Invesco Global Blockchain'),
    ('SBIO.AS','ETF MEGATREND','Invesco Nasdaq Biotech'),
    ('AGED.AS','ETF MEGATREND','iSh. Ageing Population'),
    ('RBOT.L','ETF MEGATREND','iSh. Automation & Robotics'),
    ('DGTL.AS','ETF MEGATREND','iSh. Digitalisation'),
    ('ECAR.AS','ETF MEGATREND','iSh. Electric Vehicles'),
    ('INRG.L','ETF MEGATREND','iSh. Global Clean Energy'),
    ('INFR.AS','ETF MEGATREND','iSh. Global Infrastr.'),
    ('IH2O.L','ETF MEGATREND','iSh. Global Water'),
    ('HEAL.AS','ETF MEGATREND','iSh. Healthcare Innov.'),
    ('KWBE.L','ETF MEGATREND','KraneShares CSI China Int.'),
    ('AIAI.L','ETF MEGATREND','L&G Artificial Intelligence'),
    ('BATT.AS','ETF MEGATREND','L&G Battery Value Chain'),
    ('ISPY.AS','ETF MEGATREND','L&G Cyber Security'),
    ('ROBO.AS','ETF MEGATREND','L&G Global Robo & Auto'),
    ('HTWO.L','ETF MEGATREND','L&G Hydrogen Economy'),
    ('ELCR.PA','ETF MEGATREND','Lyxor MSCI Future Mobility'),
    ('WAT.PA','ETF MEGATREND','Lyxor World Water'),
    ('DFNS.L','ETF MEGATREND','VanEck Defense'),
    ('GDX.MI','ETF MEGATREND','VanEck Gold Miners'),
    ('SMH.MI','ETF MEGATREND','VanEck Semiconductor'),
    ('NUCL.L','ETF MEGATREND','VanEck Uranium & Nuclear'),
    ('ESPO.L','ETF MEGATREND','VanEck Video Gaming Esports'),
    ('WTAI.MI','ETF MEGATREND','WisdomTree Artif. Intel.'),
    ('XAIX.DE','ETF MEGATREND','Xtrackers AI & Big Data'),
    ('XLPE.L','ETF MEGATREND','Xtrackers LPX Private Eq.'),
    ('XDWT.DE','ETF MEGATREND','Xtrackers MSCI World IT'),
    ('XSGI.L','ETF MEGATREND','Xtrackers S&P Glob Infrastr'),
    ('SAUS.L','ETF SINGLE COUNTRY','iSh. MSCI Australia'),
    ('TUR.PA','ETF SINGLE COUNTRY','Amundi MSCI Turkey'),
    ('ITWN.MI','ETF SINGLE COUNTRY','iShares MSCI Taiwan'),
    ('XMBR.DE','ETF SINGLE COUNTRY','Xtrackers MSCI Brazil'),
    ('CSMIB.MI','ETF SINGLE COUNTRY','iSh. FTSE MIB'),
    ('XMEX.L','ETF SINGLE COUNTRY','Xtrackers MSCI Mexico'),
    ('EWY','ETF SINGLE COUNTRY','iSh. MSCI Korea'),
    ('GRE.PA','ETF SINGLE COUNTRY','Amundi MSCI Greece'),
    ('CSCA.L','ETF SINGLE COUNTRY','iSh. MSCI Canada'),
    ('XMJP.L','ETF SINGLE COUNTRY','Xtrackers MSCI Japan'),
    ('L100.PA','ETF SINGLE COUNTRY','Lyxor FTSE 100'),
    ('IWDE.L','ETF SINGLE COUNTRY','iSh. MSCI World EUR H'),
    ('IRSA.L','ETF SINGLE COUNTRY','iSh. MSCI South Africa'),
    ('SW2CHB.SW','ETF SINGLE COUNTRY','UBS MSCI Switzerland 20/35'),
    ('CSSPX.SW','ETF SINGLE COUNTRY','iSh. Core S&P500 (CHF)'),
    ('C40.PA','ETF SINGLE COUNTRY','Amundi CAC 40'),
    ('XFVT.DE','ETF SINGLE COUNTRY','Xtrackers FTSE Vietnam'),
    ('FXC.L','ETF SINGLE COUNTRY','iSh. China A Shares'),
    ('NDIA.L','ETF SINGLE COUNTRY','WisdomTree MSCI India'),
    ('EXS1.DE','ETF SINGLE COUNTRY','iSh. Core DAX'),
    ('HMCH.L','ETF SINGLE COUNTRY','HSBC MSCI Hong Kong'),
    ('XAIN.DE','ETF SINGLE COUNTRY','Xtrackers MSCI Indonesia'),
    ('VONN.SW','SVIZZERA','Vontobel'),
    ('AVOL.SW','SVIZZERA','Avolta'),
    ('BCVN.SW','SVIZZERA','BC Vaudoise'),
    ('EMSN.SW','SVIZZERA','EMS-Chemie'),
    ('VACN.SW','SVIZZERA','VAT Group'),
    ('HBAN.SW','SVIZZERA','Helvetia Baloise'),
    ('SUN.SW','SVIZZERA','Sulzer'),
    ('BANB.SW','SVIZZERA','Bachem'),
    ('SLHN.SW','SVIZZERA','Swiss Life'),
    ('CMBN.SW','SVIZZERA','Cembra Money Bank'),
    ('AMS.SW','SVIZZERA','AMS-Osram'),
    ('KNIN.SW','SVIZZERA','Kuehne & Nagel'),
    ('CLN.SW','SVIZZERA','Clariant'),
    ('ABBN.SW','SVIZZERA','ABB'),
    ('SCMN.SW','SVIZZERA','Swisscom'),
    ('UHRN.SW','SVIZZERA','Swatch Group'),
    ('SPSN.SW','SVIZZERA','Swiss Prime Site'),
    ('ARYN.SW','SVIZZERA','Aryzta'),
    ('PSPN.SW','SVIZZERA','PSP Swiss Property'),
    ('KUD.SW','SVIZZERA','Kudelski'),
    ('OERL.SW','SVIZZERA','OC Oerlikon'),
    ('DKSH.SW','SVIZZERA','DKSH Holding'),
    ('SIGN.SW','SVIZZERA','SIG Group'),
    ('NOVN.SW','SVIZZERA','Novartis'),
    ('ALLN.SW','SVIZZERA','Allreal Holding'),
    ('SREN.SW','SVIZZERA','Swiss Re'),
    ('TECN.SW','SVIZZERA','Tecan Group'),
    ('NESN.SW','SVIZZERA','Nestlé'),
    ('FHZN.SW','SVIZZERA','Flughafen Zürich'),
    ('UBSG.SW','SVIZZERA','UBS Group'),
    ('BAER.SW','SVIZZERA','Julius Baer'),
    ('HOLN.SW','SVIZZERA','Holcim'),
    ('BION.SW','SVIZZERA','BB Biotech'),
    ('ROP.SW','SVIZZERA','Roche Holding PS'),
    ('SFZN.SW','SVIZZERA','Siegfried Holding'),
    ('BARN.SW','SVIZZERA','Barry Callebaut'),
    ('TEMN.SW','SVIZZERA','Temenos'),
    ('GALE.SW','SVIZZERA','Galenica'),
    ('LOGN.SW','SVIZZERA','Logitech'),
    ('LONN.SW','SVIZZERA','Lonza'),
    ('PGHN.SW','SVIZZERA','Partners Group'),
    ('LISP.SW','SVIZZERA','Lindt & Sprüngli PS'),
    ('ALC.SW','SVIZZERA','Alcon'),
    ('DOKA.SW','SVIZZERA','Dormakaba'),
    ('CFR.SW','SVIZZERA','Richemont'),
    ('FORN.SW','SVIZZERA','Forbo Holding'),
    ('GIVN.SW','SVIZZERA','Givaudan'),
    ('SIKA.SW','SVIZZERA','Sika'),
    ('SGSN.SW','SVIZZERA','SGS'),
    ('GEBN.SW','SVIZZERA','Geberit'),
    ('SCHP.SW','SVIZZERA','Schindler PS'),
    ('ZURN.SW','SVIZZERA','Zurich Insurance'),
    ('GF.SW','SVIZZERA','Georg Fischer'),
    ('ADEN.SW','SVIZZERA','Adecco'),
    ('SOON.SW','SVIZZERA','Sonova'),
    ('STMN.SW','SVIZZERA','Straumann'),
    ('ITWN.L','ETF INDICI','iSh. MSCI Taiwan'),
    ('CPXJ.L','ETF INDICI','iSh. MSCI Pacific ex Japan'),
    ('IBZL.L','ETF INDICI','iSh. MSCI Brazil'),
    ('ETFMIB.MI','ETF INDICI','Amundi FTSE MIB'),
    ('MMS.PA','ETF INDICI','Amundi MSCI EMU Small Cap'),
    ('AEJ.PA','ETF INDICI','Amundi MSCI Asia Pac ex Jap'),
    ('IJPE.L','ETF INDICI','iSh. MSCI Japan EUR H'),
    ('WNRG.L','ETF INDICI','SPDR MSCI World Energy'),
    ('XCHA.DE','ETF INDICI','Xtrackers CSI300'),
    ('XMAS.L','ETF INDICI','Xtrackers MSCI EM Asia'),
    ('PAEEM.PA','ETF INDICI','Amundi PEA MSCI Emerging'),
    ('IEEM.L','ETF INDICI','iSh. MSCI Emerging Markets'),
    ('XSFR.L','ETF INDICI','Xtrackers S&P Frontier'),
    ('SSAC.L','ETF INDICI','iSh. MSCI ACWI'),
    ('XDWD.DE','ETF INDICI','Xtrackers MSCI World'),
    ('XSPS.L','ETF INDICI','Xtrackers S&P500 Inv Short'),
    ('ISF.L','ETF INDICI','iSh. Core FTSE 100'),
    ('MEU.PA','ETF INDICI','Amundi MSCI Europe'),
    ('EXSI.DE','ETF INDICI','iSh. Euro Stoxx'),
    ('UST.PA','ETF INDICI','Amundi Nasdaq 100'),
    ('IWRD.L','ETF INDICI','iSh. MSCI World'),
    ('SP5.PA','ETF INDICI','Amundi S&P 500'),
    ('EUE.L','ETF INDICI','iSh. Core Euro Stoxx 50'),
    ('PAEM.L','ETF INDICI','VanEck Pan Africa'),
    ('EUN.L','ETF INDICI','iSh. Stoxx Europe 50'),
    ('AUCO.L','ETF INDICI','L&G Gold Mining'),
    ('WLD.PA','ETF INDICI','Amundi MSCI World'),
    ('DJSC.L','ETF INDICI','iSh. Euro Stoxx Small Cap'),
    ('INAA.L','ETF INDICI','iSh. MSCI North America'),
    ('IUSA.L','ETF INDICI','iSh. Core S&P500 (GBP)'),
    ('XDEW.L','ETF INDICI','Xtrackers S&P500 Equal Weight'),
    ('XSSX.L','ETF INDICI','Xtrackers Euro Stoxx 50 Short'),
    ('SBIO.L','ETF INDICI','Invesco Nasdaq Biotech'),
    ('ITAMID.MI','ETF INDICI','Amundi FTSE Italia PIR'),
    ('MUSA.PA','ETF INDICI','iSh. MSCI USA'),
    ('BERMIB.MI','ETF INDICI','Amundi FTSE MIB -1x Short'),
    ('DJE.PA','ETF INDICI','Amundi DJ Industrial'),
    ('EXSD.DE','ETF INDICI','iSh. Core DAX'),
    ('ZN=F','INDICE OBBLIGAZIONARIO','T-Note 10Y (fut)'),
    ('^TWII','INDICE AZIONARIO','Taiwan Weighted'),
    ('^RUT','INDICE AZIONARIO','Russell 2000'),
    ('^KS11','INDICE AZIONARIO','KOSPI (Corea)'),
    ('^AEX','INDICE AZIONARIO','AEX Amsterdam'),
    ('^768692-ARS-STRD','INDICE AZIONARIO','MSCI Merval (Argentina)'),
    ('^STI','INDICE AZIONARIO','Straits Times (Singap.)'),
    ('^GSPTSE','INDICE AZIONARIO','TSX Composite (Canada)'),
    ('^JKSE','INDICE AZIONARIO','Jakarta Composite'),
    ('ENRG.PA','ETF SETTORIALE','AMU STOXX 600 Oil & Gas'),
    ('UTI.PA','ETF SETTORIALE','AMU STOXX 600 Utilities'),
    ('TELE.PA','ETF SETTORIALE','AMU STOXX 600 Telecom'),
    ('BRES.PA','ETF SETTORIALE','AMU STOXX 600 Basic Resources'),
    ('CHM.PA','ETF SETTORIALE','AMU STOXX 600 Chemicals'),
    ('BNK.PA','ETF SETTORIALE','AMU STOXX 600 Banks'),
    ('INS.PA','ETF SETTORIALE','AMU STOXX 600 Insurance'),
    ('MEUD.PA','ETF SETTORIALE','AMU Core STOXX 600'),
    ('IND.PA','ETF SETTORIALE','AMU STOXX 600 Ind. Goods & Serv.'),
    ('TNO.PA','ETF SETTORIALE','AMU STOXX 600 Technology'),
    ('FOO.PA','ETF SETTORIALE','AMU STOXX 600 Food & Beverage'),
    ('HLT.PA','ETF SETTORIALE','AMU STOXX 600 Healthcare'),
    ('REEU.MI','ETF SETTORIALE','AMU STOXX 600 Real Estate'),
    ('TRVL.MI','ETF SETTORIALE','AMU STOXX 600 Travel & Leisure'),
    ('XLUS.L','ETF SETTORIALE','Invesco US Utilities Sector'),
    ('XRES.L','ETF SETTORIALE','Invesco Real Estate S&P US'),
    ('XLES.L','ETF SETTORIALE','Invesco US Energy Sector'),
    ('XLIS.L','ETF SETTORIALE','Invesco US Industrials Sector'),
    ('XLBS.L','ETF SETTORIALE','Invesco US Materials Sector'),
    ('XLPS.L','ETF SETTORIALE','Invesco US Cons. Staples Sector'),
    ('XLKS.L','ETF SETTORIALE','Invesco US Technology Sector'),
    ('CSSPX.MI','ETF SETTORIALE','iShares Core S&P500'),
    ('XLCS.L','ETF SETTORIALE','Invesco Communic. S&P US Sector'),
    ('XLVS.L','ETF SETTORIALE','Invesco US Health Care Sector'),
    ('XLYS.L','ETF SETTORIALE','Invesco US Cons. Disc. Sector'),
    ('XLFS.L','ETF SETTORIALE','Invesco US Financials Sector'),
    ('COPX.MI','INFRASTRUTTURA ENERGETICA AI','Gl.X Copper Miners UCITS'),
    ('ICOP.MI','INFRASTRUTTURA ENERGETICA AI','iSh. Copper Miners UCITS'),
    ('INRG.MI','INFRASTRUTTURA ENERGETICA AI','iSh. Global Clean Energy Trans.'),
    ('INFR.MI','INFRASTRUTTURA ENERGETICA AI','iSh. Global Infrastructure'),
    ('PAVE.MI','INFRASTRUTTURA ENERGETICA AI','Gl.X U.S. Infrastructure Dev.'),
    ('NUCL.MI','INFRASTRUTTURA ENERGETICA AI','VanEck Uranium & Nuclear Tech.'),
    ('GEV','INFRASTRUTTURA ENERGETICA AI','GE Vernova'),
    ('ENR.DE','INFRASTRUTTURA ENERGETICA AI','Siemens Energy'),
    ('ETN','INFRASTRUTTURA ENERGETICA AI','Eaton Corporation'),
    ('PWR','INFRASTRUTTURA ENERGETICA AI','Quanta Services'),
    ('XGLE.MI','ETF OBB. MIL','Xtrackers Eurozone Govt Bond (Acc)'),
    ('EGOV.MI','ETF OBB. MIL','Amundi Core Euro Govt Bond (Acc)'),
    ('XGSH.MI','ETF OBB. MIL','Xtrackers II Global Govt Bond EUR Hdg'),
    ('IB01.L','ETF OBB. MIL','iSh. USD Treasury Bond 0-1yr (Acc)'),
    ('DBXG.DE','ETF OBB. MIL','Xtrackers US Treasuries 10+ EUR Hdg'),
    ('AGGH.MI','ETF OBB. MIL','iSh. Core Global Aggregate EUR Hdg (Acc)'),
    ('VAGF.MI','ETF OBB. MIL','Vanguard Global Aggregate EUR Hdg (Acc)'),
    ('IUAA.L','ETF OBB. MIL','iSh. US Aggregate Bond (Acc)'),
    ('XBLC.MI','ETF OBB. MIL','Xtrackers EUR Corporate Bond (Acc)'),
    ('CRPE.MI','ETF OBB. MIL','Amundi EUR Corp SRI 0-3Y (Acc)'),
    ('AHYE.PA','ETF OBB. MIL','Amundi EUR HY Liq Bond iBoxx (Acc)'),
    ('IBCI.MI','ETF OBB. MIL','iSh. EUR Inflation Linked Govt Bond (Acc)'),
    ('XINF.L','ETF OBB. MIL','Xtrackers II Global Infl-Linked EUR Hdg'),
    ('XEMB.MI','ETF OBB. MIL','Xtrackers USD EM Bond EUR Hdg (Acc)'),
    ('AT1.MI','ETF OBB. MIL','Invesco AT1 Capital Bond (Acc)'),
    ('IB27.MI','ETF OBB. MIL','iSh. iBonds Dec 2027 Corp EUR (Acc)'),
    ('CSH2.L','ETF OBB. MIL','Amundi EUR Overnight Return (Acc)'),
    ('XEON.MI','ETF OBB. MIL','Xtrackers EUR Overnight Rate Swap (Acc)'),
    ('BTC-USD','VALUTA','Bitcoin (USD)'),
]

# Try to load dynamically; fall back to the placeholder list above if HTML is unavailable
_AUTO_SYMBOLS_DYN = _load_instruments_from_html()
_AUTO_SYMBOLS     = _AUTO_SYMBOLS_DYN if _AUTO_SYMBOLS_DYN else _AUTO_SYMBOLS_PLACEHOLDER
_INSTRUMENTS_LOOKUP = _build_instruments_lookup(_AUTO_SYMBOLS)

# Currency from HTML INSTRUMENTS (c: field) — same source as dashboard
def _load_instruments_currency_from_html():
    import re as _re_cur
    html_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'monitor-mercati.html')
    try:
        with open(html_path, encoding='utf-8') as f:
            html = f.read()
    except Exception:
        return {}
    m = _re_cur.search(r'const INSTRUMENTS\s*=\s*\[(.*?)\n\];', html, _re_cur.DOTALL)
    if not m:
        return {}
    result = {}
    for mo in _re_cur.finditer(r"\{s:'([^']+)'[^}]*c:'([A-Z][A-Za-z]+)'", m.group(1)):
        sym, cur = mo.group(1), mo.group(2)
        if sym not in result:
            result[sym] = cur
    return result

_INSTRUMENTS_CURRENCY = _load_instruments_currency_from_html()

# Canonical names overriding yfinance (which uses contract months for futures)
_SYM_NAME_OVERRIDE = {
    'GC=F': 'Oro',
    'SI=F': 'Argento',
    'CL=F': 'Petrolio WTI',
    'BZ=F': 'Petrolio Brent',
    'NG=F': 'Gas Naturale',
    'HG=F': 'Rame',
    'PL=F': 'Platino',
    'PA=F': 'Palladio',
    'ZC=F': 'Mais',
    'ZW=F': 'Frumento',
    'ZS=F': 'Soia',
}

_AUTO_SYM_ORDER = {sym: i for i, (sym, _, _) in enumerate(_AUTO_SYMBOLS)}

# Configurazione back-adjustment future continui (calendar-based).
# exch: suffisso Yahoo per contratti specifici (None = non disponibile, solo gap-in-window).
# dlv:  mesi di consegna (1=gen, ..., 12=dic).
# roll: lista di (mth_offset, day_start, day_end) che definiscono la finestra di rollover.
#       mth_offset=-1 → mese PRIMA della consegna; 0 → mese di consegna stesso.
_FUTURES_ROLL_CFG = {
    # max_basis_abs: limite assoluto per fallback gap-in-window (dollari)
    # max_basis_pct: limite percentuale (frazione, es. 0.05 = 5%)
    # Se il gap supera il limite: NON si applica (quasi certamente movimento reale)
    'ZC=F': dict(exch='CBT', dlv=[3,5,7,9,12],      roll=[(-1,20,31),(0,1,15)], max_basis_pct=0.05),
    'ZW=F': dict(exch='CBT', dlv=[3,5,7,9,12],      roll=[(-1,20,31),(0,1,15)], max_basis_pct=0.05),
    'ZS=F': dict(exch='CBT', dlv=[1,3,5,7,8,9,11],  roll=[(-1,20,31),(0,1,10)], max_basis_pct=0.05),
    'GC=F': dict(exch='CMX', dlv=[2,4,6,8,10,12],   roll=[(-1,20,31)],           max_basis_pct=0.01),
    'SI=F': dict(exch='CMX', dlv=[3,5,7,9,12],      roll=[(-1,20,31)],           max_basis_pct=0.05),
    'HG=F': dict(exch='CMX', dlv=[3,5,7,9,12],      roll=[(-1,20,31)],           max_basis_pct=0.05),
    'CL=F': dict(exch='NYM', dlv=list(range(1,13)), roll=[(-1,12,25)],            max_basis_abs=1.5),
    'NG=F': dict(exch='NYM', dlv=list(range(1,13)), roll=[(-1,12,25)],            max_basis_pct=0.10),
    # ICE Brent: LTD = ultimo gg lavorativo del mese M-2; il passaggio avviene il 1° gg lavorativo di M-1
    # roll_pick='first': si prende la prima candela nella finestra (non la più grande)
    'BZ=F': dict(exch=None,  dlv=list(range(1,13)), roll=[(-1,1,10)],             max_basis_abs=1.5, roll_pick='first'),
    'PL=F': dict(exch=None,  dlv=[1,4,7,10],        roll=[(-1,20,31)],            max_basis_pct=0.05),
    'PA=F': dict(exch=None,  dlv=[3,6,9,12],        roll=[(-1,20,31)],            max_basis_pct=0.05),
    'ZN=F': dict(exch=None,  dlv=[3,6,9,12],        roll=[(-1,15,31)],            max_basis_pct=0.01),
}
_FUTURES_MTH_CODE = {1:'F',2:'G',3:'H',4:'J',5:'K',6:'M',7:'N',8:'Q',9:'U',10:'V',11:'X',12:'Z'}

# Tabella fissa riallineamenti futures per lo Specchio.
# basis = prezzo_nuovo − prezzo_vecchio misurati nella STESSA seduta (inter-contract spread).
# switch_date = prima seduta in cui la serie continua Yahoo mostra il nuovo contratto.
# Aggiungere una riga per ogni rollover via via che avviene.
_ROLL_BASIS_TABLE = {
    # sym: [(switch_date, basis), ...]  ordinare dalla più vecchia alla più recente
    # switch_date = prima seduta in cui Yahoo mostra il contratto nuovo
    # basis = prezzo_nuovo − prezzo_vecchio misurati nella STESSA seduta (il giorno prima)
    'BZ=F': [
        ('2026-12-01', -5.22),    # 30/11: BZF27=95,66, BZG27=90,44 → diff −5,22
    ],
    'GC=F': [
        ('2026-11-30', 28.10),    # 29/11: Yahoo GC=F già su GCG27 dal 30/11; spread +28,10
    ],
    'ZC=F': [
        ('2026-12-14', 20.25),    # 13/12: Yahoo ZC=F già su ZCH27 dal 14/12 (445,75); spread +20,25
    ],
    # CL=F: LTD 21/12/2026, switch attesa 22/12. Basis PROVVISORIO dai settlement del 18/12
    # (CLF27=81,25, CLG27=80,69 → −0,56): e' elencato in _ROLL_PROVVISORI, quindi dal 22/12 il
    # rilevamento automatico lo sostituisce con la misura sul settlement del 21/12 (roll_basis.json).
    # Finche' lo switch e' nel futuro la voce non viene applicata (vedi _get_effective_roll_entries).
    'CL=F': [
        ('2026-12-22', -0.56),
    ],
}

# Voci della tabella fissa che sono stime: il rilevamento automatico le sostituisce con la misura vera.
_ROLL_PROVVISORI = {('CL=F', '2026-12-22')}

# Calendario prossime scadenze futures (aggiornare man mano che si aggiungono righe a _ROLL_BASIS_TABLE)
# switch_date = prima seduta Yahoo con il contratto nuovo; label = LTD nel formato «SYM GG/MM/AAAA»
_ROLL_EXPIRY_CAL = {
    'BZ=F': [('2027-01-02', 'BZ=F 31/12/2026')],   # Brent Feb→Mar, LTD=31/12/2026
    'CL=F': [('2026-12-22', 'CL=F 21/12/2026')],   # WTI Jan→Feb, LTD≈21/12/2026
    'GC=F': [('2027-01-27', 'GC=F 29/01/2027')],   # Gold Feb→Apr, LTD≈29/01/2027
    'ZC=F': [('2027-03-14', 'ZC=F 14/03/2027')],   # Corn Mar→May, LTD≈14/03/2027
    'SI=F': [('2027-02-25', 'SI=F 25/02/2027')],   # Silver Mar, LTD≈25/02/2027
    'HG=F': [('2027-02-25', 'HG=F 25/02/2027')],   # Copper Mar, LTD≈25/02/2027
    'NG=F': [('2026-12-30', 'NG=F 29/12/2026')],   # Nat Gas Jan→Feb, LTD≈29/12/2026
}


# URL del file bond/roll_basis.json su dati-segnali (auto-rilevamento rollover)
_ROLL_BASIS_FILE_URL = (
    'https://raw.githubusercontent.com/roberto4871-dotcom/monitor-mercati/'
    'dati-segnali/bond/roll_basis.json'
)
_roll_basis_file: dict = {}   # popolato da _load_roll_basis_file() all'avvio


def _load_roll_basis_file():
    """Carica bond/roll_basis.json dal ramo dati-segnali (basis auto-rilevato)."""
    global _roll_basis_file
    try:
        import urllib.request as _urq
        with _urq.urlopen(_ROLL_BASIS_FILE_URL, timeout=10) as _r:
            _data = json.loads(_r.read().decode())
        _roll_basis_file = {
            _sym: [(_e[0], float(_e[1])) for _e in _entries]
            for _sym, _entries in _data.items()
        }
    except Exception:
        _roll_basis_file = {}


_load_roll_basis_file()


def _get_effective_roll_entries(sym, oggi=None):
    """Voci di rollover combinate: tabella fissa + file dinamico (dati-segnali).
    - una voce con switch_date nel futuro NON si applica (Yahoo mostra ancora il contratto vecchio:
      correggere lo storico prima dello switch sfalserebbe i prezzi di oggi);
    - a parita' di switch_date la misura del file dinamico vince sulla tabella fissa."""
    oggi_s = (oggi or datetime.date.today()).isoformat()
    per_data = {}
    for _sw, _bas in _ROLL_BASIS_TABLE.get(sym, []):
        per_data[_sw] = _bas
    for _sw, _bas in _roll_basis_file.get(sym, []):
        per_data[_sw] = _bas
    return [(_sw, per_data[_sw]) for _sw in sorted(per_data) if _sw <= oggi_s]


def _roll_registrato(sym, switch_date_str, definitivo=False):
    """True se lo switch ha una voce (tabella fissa o file dinamico, anche se nel futuro).
    definitivo=True: solo voci misurate (file) o fisse non provvisorie."""
    if any(d == switch_date_str for d, _ in _roll_basis_file.get(sym, [])):
        return True
    in_tab = any(d == switch_date_str for d, _ in _ROLL_BASIS_TABLE.get(sym, []))
    if definitivo:
        return in_tab and (sym, switch_date_str) not in _ROLL_PROVVISORI
    return in_tab


def _auto_detect_roll_basis(sym, switch_date_str, label):
    """Scarica contratti specifici (es. CLF27.NYM + CLG27.NYM) e calcola il basis.
    Usa period='5d' + filtro per data, così si legge sempre il settlement ufficiale
    e non un prezzo intraday.
    Ritorna (basis, meta_dict, None) se riuscito, (None, None, errore_str) altrimenti.
    meta_dict = {'old_tk', 'old_close', 'old_data', 'new_tk', 'new_close', 'new_data'}
    """
    try:
        import yfinance as _yf
        _fcfg = _FUTURES_ROLL_CFG.get(sym)
        if not _fcfg:
            return None, None, f'no cfg for {sym}'

        switch_date = datetime.date.fromisoformat(switch_date_str)
        # LTD = giorno prima del switch, salta weekend
        ltd_date = switch_date - datetime.timedelta(days=1)
        while ltd_date.weekday() >= 5:
            ltd_date -= datetime.timedelta(days=1)

        # Delivery month del vecchio contratto.
        # roll=[(-1, ds, de)] → finestra nel mese prima della consegna → delivery = ltd.month + 1
        mth_off = _fcfg['roll'][0][0]           # solitamente -1
        old_dlv_month = ltd_date.month - mth_off  # +1 per mth_off=-1
        old_dlv_year  = ltd_date.year
        if old_dlv_month > 12:
            old_dlv_month -= 12; old_dlv_year += 1
        elif old_dlv_month < 1:
            old_dlv_month += 12; old_dlv_year -= 1

        dlv_months = _fcfg['dlv']
        if old_dlv_month not in dlv_months:
            old_dlv_month = min(dlv_months,
                                key=lambda m: min(abs(m - old_dlv_month),
                                                  abs(m - old_dlv_month + 12),
                                                  abs(m - old_dlv_month - 12)))
        old_idx = dlv_months.index(old_dlv_month)
        new_dlv_month = dlv_months[(old_idx + 1) % len(dlv_months)]
        new_dlv_year  = old_dlv_year if new_dlv_month > old_dlv_month else old_dlv_year + 1

        base = sym.replace('=F', '')
        exch = _fcfg.get('exch')
        mc_old = _FUTURES_MTH_CODE[old_dlv_month]
        mc_new = _FUTURES_MTH_CODE[new_dlv_month]
        yr2_old = str(old_dlv_year)[2:]
        yr2_new = str(new_dlv_year)[2:]

        def _fetch_contract(mc, yr2):
            sfxs = [exch] if exch else ['NYB', 'NYM', 'CMX', 'CBT']
            for sfx in sfxs:
                tk = f'{base}{mc}{yr2}.{sfx}'
                try:
                    # period='5d': restituisce barre storiche consolidate (settlement ufficiale),
                    # non prezzi intraday come start/end con data corrente.
                    h = _yf.Ticker(tk).history(period='5d', auto_adjust=False)
                    if h is not None and not h.empty:
                        h = h.dropna(subset=['Close'])
                        # Filtra a date ≤ LTD: vuoi il settlement di LTD, non barre successive
                        h_ltd = h[[_d.date() <= ltd_date for _d in h.index]]
                        if not h_ltd.empty:
                            row = h_ltd.iloc[-1]
                            bar_date = h_ltd.index[-1].date().isoformat()
                            return float(row['Close']), tk, bar_date
                except Exception:
                    pass
            return None, None, None

        old_close, old_tk, old_data = _fetch_contract(mc_old, yr2_old)
        new_close, new_tk, new_data = _fetch_contract(mc_new, yr2_new)

        if old_close is None:
            return None, None, f'no data for {base}{mc_old}{yr2_old} (exch={exch})'
        if new_close is None:
            return None, None, f'no data for {base}{mc_new}{yr2_new} (exch={exch})'

        basis = round(new_close - old_close, 4)
        meta  = {
            'old_tk': old_tk, 'old_close': round(old_close, 4), 'old_data': old_data,
            'new_tk': new_tk, 'new_close': round(new_close, 4), 'new_data': new_data,
        }
        return basis, meta, None
    except Exception as _ex:
        return None, None, str(_ex)


def _handle_roll_detect():
    """Auto-rileva rollover basis per tutti i futures in scadenza recente.
    Chiamato dal workflow per auto-popolare bond/roll_basis.json su dati-segnali.
    detected[sym] = [switch_date, basis, meta] dove meta include i prezzi per verifica."""
    today = datetime.date.today()
    detected: dict = {}
    errors: dict   = {}

    for sym, entries in _ROLL_EXPIRY_CAL.items():
        for switch_date_str, label in entries:
            switch_date = datetime.date.fromisoformat(switch_date_str)
            days_since  = (today - switch_date).days
            # Rileva solo se il switch è avvenuto negli ultimi 3 giorni di calendario
            if 0 <= days_since <= 3:
                in_eff = _roll_registrato(sym, switch_date_str, definitivo=True)
                if not in_eff:
                    basis, meta, err = _auto_detect_roll_basis(sym, switch_date_str, label)
                    if basis is not None:
                        # [switch_date, basis, meta]: _get_effective_roll_entries usa solo [0],[1]
                        detected[sym] = [switch_date_str, basis, meta or {}]
                    else:
                        errors[sym] = err or 'errore sconosciuto'

    # Usa subito la misura appena fatta (il file su dati-segnali viene riletto solo al riavvio)
    for _sym, _e in detected.items():
        _lst = [x for x in _roll_basis_file.get(_sym, []) if x[0] != _e[0]]
        _lst.append((_e[0], float(_e[1])))
        _roll_basis_file[_sym] = sorted(_lst)

    return {'detected': detected, 'errors': errors}


def _roll_warnings():
    """Ritorna lista label dei rollover in scadenza entro 5 gg senza riga nella tabella effettiva."""
    today = datetime.date.today()
    missing = []
    for sym, entries in _ROLL_EXPIRY_CAL.items():
        for switch_date_str, label in entries:
            switch_date = datetime.date.fromisoformat(switch_date_str)
            if abs((switch_date - today).days) <= 5:
                in_eff = _roll_registrato(sym, switch_date_str)
                if not in_eff:
                    missing.append(label)
    return missing


def _apply_specchio_roll(sym, dates, closes):
    """Riallineamento futures per lo Specchio: max-gap nella finestra nota.
    Modifica closes[] in-place. Stesso algoritmo di _compute_full_signal_py
    (branch fallback, senza download contratti specifici)."""
    import calendar as _cal
    _fcfg = _FUTURES_ROLL_CFG.get(sym)
    if not _fcfg:
        return
    today2 = datetime.date.today()
    n = len(closes)
    _mba = _fcfg.get('max_basis_abs')
    _mbp = _fcfg.get('max_basis_pct')

    _win = set()
    for _yr in range(today2.year - 1, today2.year + 2):
        for _dm in _fcfg['dlv']:
            for _mo, _ds, _de in _fcfg['roll']:
                _wm, _wy = _dm + _mo, _yr
                if _wm <= 0:   _wm += 12; _wy -= 1
                elif _wm > 12: _wm -= 12; _wy += 1
                try:
                    _ld = _cal.monthrange(_wy, _wm)[1]
                    for _d in range(_ds, min(_de, _ld) + 1):
                        _win.add(datetime.date(_wy, _wm, _d).isoformat())
                except Exception:
                    pass

    from collections import defaultdict as _dd2
    _cands = _dd2(list)
    for _rb in range(n - 1, max(n - 92, 1), -1):
        if dates[_rb] not in _win:
            continue
        if closes[_rb - 1] <= 0:
            continue
        if abs(closes[_rb] - closes[_rb - 1]) / closes[_rb - 1] < 0.003:
            continue
        _dtr = datetime.date.fromisoformat(dates[_rb])
        _pk = None
        for _yr2 in range(_dtr.year - 1, _dtr.year + 2):
            for _dm2 in _fcfg['dlv']:
                for _mo2, _ds2, _de2 in _fcfg['roll']:
                    _wm2, _wy2 = _dm2 + _mo2, _yr2
                    if _wm2 <= 0:   _wm2 += 12; _wy2 -= 1
                    elif _wm2 > 12: _wm2 -= 12; _wy2 += 1
                    try:
                        _ld2 = _cal.monthrange(_wy2, _wm2)[1]
                        if (datetime.date(_wy2, _wm2, max(_ds2, 1))
                                <= _dtr <=
                                datetime.date(_wy2, _wm2, min(_de2, _ld2))):
                            _pk = _yr2 * 100 + _dm2
                            break
                    except Exception:
                        pass
                if _pk:
                    break
        if _pk:
            _cands[_pk].append((_rb, closes[_rb] - closes[_rb - 1]))

    if not _cands:
        return
    _pick = _fcfg.get('roll_pick', 'max')
    for _pk in sorted(_cands.keys(), reverse=True):
        if _pick == 'first':
            # Prima barra nella finestra (il rollover avviene sempre il 1° gg lavorativo)
            _bi, _bg = min(_cands[_pk], key=lambda x: x[0])
        else:
            _bi, _bg = max(_cands[_pk], key=lambda x: abs(x[1]))
        _ok = True
        if _mbp is not None and abs(_bg) > abs(closes[_bi]) * _mbp:
            _ok = False
        if _mba is not None and abs(_bg) > _mba:
            _ok = False
        if _ok and _bg != 0:
            for _j in range(_bi):
                closes[_j] += _bg
        break  # solo il rollover più recente


_AUTO_COMPUTING      = False
_AUTO_COMPUTING_LOCK = _threading.Lock()
_AUTO_COMPUTE_EVENT  = _threading.Event()
_AUTO_COMPUTE_EVENT.set()   # SET = nessun calcolo in corso
_last_regime_score   = 0    # updated by _auto_compute_signals; used by /api/trend
_last_breadthPt      = 0    # updated by _auto_compute_signals; used by /api/trend for fresh reg_score

def _fill_nan_close_from_quote(tk, hist, now_ts=None):
    """Se l'ultima barra giornaliera ha Close NaN, oppure manca del tutto, usa
    regularMarketPrice dalla quote del grafico (meta). Solo se: mercato chiuso
    (ora >= fine sessione regolare), ultimo scambio dentro la sessione regolare del giorno e giorno di regularMarketTime (fuso della borsa) piu' recente dell'ultima
    chiusura valida. Adj Close = prezzo * (Adj/Close dell'ultima barra valida).
    Ritorna (hist, fonte) con fonte 'barra_giornaliera' o 'quote_yahoo'."""
    fonte = 'barra_giornaliera'
    try:
        if hist is None or hist.empty:
            return hist, fonte
        meta = getattr(tk, 'history_metadata', None) or {}
        px, rmt = meta.get('regularMarketPrice'), meta.get('regularMarketTime')
        reg = (meta.get('currentTradingPeriod') or {}).get('regular', {})
        fine, inizio = reg.get('end'), reg.get('start')
        tzn = meta.get('exchangeTimezoneName')
        if not px or not rmt or not fine or not tzn or px != px:
            return hist, fonte
        import pandas as _pd
        _now = now_ts if now_ts is not None else time.time()
        giorno = _pd.Timestamp(rmt, unit='s', tz='UTC').tz_convert(tzn).date()
        oggi_borsa = _pd.Timestamp(_now, unit='s', tz='UTC').tz_convert(tzn).date()
        if giorno >= oggi_borsa:
            # ultimo scambio di oggi: la sessione deve essere finita e lo scambio dentro la sessione regolare
            # (gli ETF poco liquidi possono avere l'ultimo scambio ben prima della fine sessione)
            if _now < fine or rmt < (inizio or fine - 86400 * 0.5):
                return hist, fonte
        else:
            # ultimo scambio di un giorno passato (weekend, festivi, prima dell'apertura): la sessione di quel
            # giorno e' chiusa. currentTradingPeriod indica la PROSSIMA sessione, quindi si confronta solo
            # l'orario: lo scambio non deve essere precedente all'apertura regolare.
            _tod = lambda ts: (_pd.Timestamp(ts, unit='s', tz='UTC').tz_convert(tzn).time())
            if inizio and _tod(rmt) < _tod(inizio):
                return hist, fonte
        valide = hist['Close'].dropna()
        if not valide.empty and valide.index[-1].date() >= giorno:
            return hist, fonte  # chiusura gia' presente
        if hist.index[-1].date() > giorno:
            return hist, fonte
        hist = hist.copy()
        if hist.index[-1].date() != giorno:  # candela mancante: la aggiungo
            nuovo = hist.index[-1] + (_pd.Timestamp(giorno, tz=hist.index.tz) - _pd.Timestamp(hist.index[-1].date(), tz=hist.index.tz))
            hist.loc[nuovo] = float('nan')
            hist = hist.sort_index()
        hist.iloc[-1, hist.columns.get_loc('Close')] = float(px)
        if 'Adj Close' in hist.columns:
            fattore = 1.0
            if not valide.empty:
                a_prec = hist['Adj Close'].reindex(valide.index).iloc[-1]
                if a_prec == a_prec and valide.iloc[-1]:
                    fattore = float(a_prec) / float(valide.iloc[-1])
            hist.iloc[-1, hist.columns.get_loc('Adj Close')] = float(px) * fattore
        return hist, 'quote_yahoo'
    except Exception:
        return hist, fonte


# Strumenti con storico Yahoo troppo corto per il segnale (servono 65+ barre, 200 per la MM200):
# lo storico mancante viene preso da uno strumento "proxy" e riportato al livello dello strumento
# vero con il rapporto dei prezzi nel punto di giunzione. E' un'approssimazione, per questo il
# segnale porta il campo fonte_storico (es. "proxy GC=F"). Si disattiva da solo quando lo
# storico vero supera _PROXY_BARRE_MIN barre.
# (MERV.BA su Yahoo e' un titolo, Galicia Asset Management, NON l'indice; ^MERV e' fermo al 16/10/2026)
_PROXY_STORICO = {'PHAU.AS': 'GC=F'}
_PROXY_BARRE_MIN = 260


def _estendi_storico_proxy(sym, hist, proxy_hist):
    """Antepone a hist (storico breve) le barre di proxy_hist precedenti alla prima di hist,
    scalate sul rapporto Close(hist)/Close(proxy) alla giunzione. Ritorna (hist, usato: bool)."""
    import pandas as pd
    if hist is None or hist.empty or proxy_hist is None or proxy_hist.empty:
        return hist, False
    if len(hist) >= _PROXY_BARRE_MIN:
        return hist, False
    tz = hist.index.tz
    px = proxy_hist.dropna(subset=['Close']).copy()
    if px.empty:
        return hist, False
    px.index = pd.DatetimeIndex([d.date() for d in px.index])      # solo la data di calendario
    primo = pd.Timestamp(hist.index[0].date())
    try:
        base = px['Close'][px.index <= primo]
        if base.empty:
            return hist, False
        ratio = float(hist['Close'].dropna().iloc[0]) / float(base.iloc[-1])
    except Exception:
        return hist, False
    if not (ratio > 0) or ratio != ratio:
        return hist, False
    prima = px[px.index < primo]
    if prima.empty:
        return hist, False
    cols = [c for c in ('Open', 'High', 'Low', 'Close', 'Adj Close') if c in prima.columns and c in hist.columns]
    ext = prima[cols].astype(float) * ratio
    for c in hist.columns:
        if c not in ext.columns:
            ext[c] = 0.0 if c in ('Volume', 'Dividends', 'Stock Splits') else float('nan')
    ext = ext[list(hist.columns)]
    ext.index = ext.index.tz_localize(tz) if tz is not None else ext.index
    out = pd.concat([ext, hist])
    out = out[~out.index.duplicated(keep='last')].sort_index()
    return out, True


def _data_ultimo_scambio(tk):
    """Data (fuso della borsa) dell'ultimo scambio secondo Yahoo (meta regularMarketTime), o None."""
    try:
        meta = getattr(tk, 'history_metadata', None) or {}
        rmt, tzn = meta.get('regularMarketTime'), meta.get('exchangeTimezoneName')
        if not rmt or not tzn:
            return None
        import pandas as _pd
        return _pd.Timestamp(rmt, unit='s', tz='UTC').tz_convert(tzn).date().isoformat()
    except Exception:
        return None


def _compute_full_signal_py(sym, cat, name, sp500_hist, vix_hist, prev_friday_str=None):
    """Scarica 420gg di prezzi e calcola il segnale completo.
    Usa le stesse formule della dashboard: priceAtWeekStart per p7,
    21/42/63 barre per p30/p60/p90, RS a 21 barre, soglia SELL < 30."""
    try:
        import yfinance as yf
        today    = datetime.date.today()
        start_dl = (today - datetime.timedelta(days=420)).isoformat()
        end_dl   = (today + datetime.timedelta(days=1)).isoformat()
        _tk = yf.Ticker(sym)
        hist = _tk.history(start=start_dl, end=end_dl, auto_adjust=False)
        if hist is None or hist.empty:
            return None
        data_ultimo_scambio = _data_ultimo_scambio(_tk)
        hist, fonte_prezzo = _fill_nan_close_from_quote(_tk, hist)
        hist = hist.dropna(subset=['Close'])  # barra odierna NaN delle borse EU prima dell'apertura
        fonte_storico = None
        if sym in _PROXY_STORICO and len(hist) < _PROXY_BARRE_MIN:
            _psym = _PROXY_STORICO[sym]
            try:
                _ph = yf.Ticker(_psym).history(start=start_dl, end=end_dl, auto_adjust=False)
                hist, _usato = _estendi_storico_proxy(sym, hist, _ph)
                if _usato:
                    fonte_storico = f'proxy {_psym}'
                    print(f'  [signals] {sym}: storico breve, esteso con {_psym} ({len(hist)} barre)', flush=True)
            except Exception as _e:
                print(f'  [signals] {sym}: estensione proxy fallita: {_e}', flush=True)
        if hist.empty or len(hist) < 15:
            return None
        closes = hist['Close'].tolist()
        dates  = [d.date().isoformat() for d in hist.index]
        n      = len(closes)
        if n < 65:  # need 63 bars for p90
            return None

        # Back-adjustment per future continui (calendar-based):
        # solo nei giorni di effettivo cambio contratto (finestra di rollover nota),
        # mai sulla sola ampiezza del movimento di mercato.
        # Verifica con contratti specifici (ZCZ26.CBT / ZCH27.CBT ecc.) dove disponibili.
        if sym.endswith('=F'):
            import calendar as _cal
            _fcfg = _FUTURES_ROLL_CFG.get(sym)
            if _fcfg:
                # 1. Costruisci set di date nella finestra di rollover (ultimi 90 giorni)
                _win = set()
                for _yr in range(today.year - 1, today.year + 2):
                    for _dm in _fcfg['dlv']:
                        for _mo, _ds, _de in _fcfg['roll']:
                            _wm, _wy = _dm + _mo, _yr
                            if _wm <= 0:   _wm += 12; _wy -= 1
                            elif _wm > 12: _wm -= 12; _wy += 1
                            try:
                                _ld = _cal.monthrange(_wy, _wm)[1]
                                for _d in range(_ds, min(_de, _ld) + 1):
                                    _win.add(datetime.date(_wy, _wm, _d).isoformat())
                            except: pass

                # 2. Raggruppa candidati (ultimi 65 bar) per finestra di consegna
                from collections import defaultdict as _dd
                _cands = _dd(list)   # {dlv_period_key: [(i, gap), ...]}
                for _rb in range(n - 1, max(n - 66, 1), -1):
                    if dates[_rb] not in _win: continue
                    if closes[_rb - 1] <= 0: continue
                    _gp = abs(closes[_rb] - closes[_rb - 1]) / closes[_rb - 1]
                    if _gp < 0.003: continue
                    _dtr = datetime.date.fromisoformat(dates[_rb])
                    _pk  = None
                    for _yr2 in range(_dtr.year - 1, _dtr.year + 2):
                        for _dm2 in _fcfg['dlv']:
                            for _mo2, _ds2, _de2 in _fcfg['roll']:
                                _wm2, _wy2 = _dm2 + _mo2, _yr2
                                if _wm2 <= 0:   _wm2 += 12; _wy2 -= 1
                                elif _wm2 > 12: _wm2 -= 12; _wy2 += 1
                                try:
                                    _ld2 = _cal.monthrange(_wy2, _wm2)[1]
                                    if (datetime.date(_wy2, _wm2, max(_ds2, 1))
                                            <= _dtr <=
                                            datetime.date(_wy2, _wm2, min(_de2, _ld2))):
                                        _pk = _yr2 * 100 + _dm2; break
                                except: pass
                            if _pk: break
                    if _pk:
                        _cands[_pk].append((_rb, closes[_rb] - closes[_rb - 1]))

                # 3. Per ciascuna finestra (piu' recente prima): trova il giorno di cambio
                # Regola: prima barra in cui il continuo corrisponde al contratto nuovo
                # (|prezzo_nuovo - continuo| / continuo < 0.5%).
                # Scarica i due contratti una volta sola e scansiona in ordine cronologico.
                # Fallback: max-gap nella finestra con tetto (cap) per evitare movimenti reali.
                _exch = _fcfg.get('exch')
                _base = sym.replace('=F', '')
                _dlvs = sorted(_fcfg['dlv'])
                _mbp  = _fcfg.get('max_basis_pct')
                _mba  = _fcfg.get('max_basis_abs')
                for _pk in sorted(_cands.keys(), reverse=True):
                    _dlv_yr, _dlv_m = _pk // 100, _pk % 100
                    _idx = _dlvs.index(_dlv_m) if _dlv_m in _dlvs else -1
                    _basis  = None
                    _best_i = None

                    if _exch and _idx >= 0:
                        _new_m  = _dlvs[_idx + 1] if _idx < len(_dlvs) - 1 else _dlvs[0]
                        _new_yr = _dlv_yr if _idx < len(_dlvs) - 1 else _dlv_yr + 1
                        _mc     = _FUTURES_MTH_CODE
                        _os     = f'{_base}{_mc[_dlv_m]}{str(_dlv_yr)[-2:]}.{_exch}'
                        _ns     = f'{_base}{_mc[_new_m]}{str(_new_yr)[-2:]}.{_exch}'
                        _rds2   = (today - datetime.timedelta(days=65)).isoformat()
                        _rde2   = (today + datetime.timedelta(days=1)).isoformat()
                        try:
                            _ho = yf.Ticker(_os).history(start=_rds2, end=_rde2, auto_adjust=False)
                            _hn = yf.Ticker(_ns).history(start=_rds2, end=_rde2, auto_adjust=False)
                            if not _ho.empty and not _hn.empty:
                                _op_m = {_d2.date().isoformat(): _r['Close']
                                         for _d2, _r in _ho.iterrows()}
                                _np_m = {_d2.date().isoformat(): _r['Close']
                                         for _d2, _r in _hn.iterrows()}
                                # Prima barra (cronologica) nella finestra _pk dove continuo ≈ nuovo
                                for _ri in range(n):
                                    if dates[_ri] not in _win: continue
                                    _dtr3 = datetime.date.fromisoformat(dates[_ri])
                                    _in_p = False
                                    for _mo3, _ds3, _de3 in _fcfg['roll']:
                                        _wm3, _wy3 = _dlv_m + _mo3, _dlv_yr
                                        if _wm3 <= 0:   _wm3 += 12; _wy3 -= 1
                                        elif _wm3 > 12: _wm3 -= 12; _wy3 += 1
                                        try:
                                            _ld3 = _cal.monthrange(_wy3, _wm3)[1]
                                            if (datetime.date(_wy3, _wm3, max(_ds3, 1))
                                                    <= _dtr3 <=
                                                    datetime.date(_wy3, _wm3, min(_de3, _ld3))):
                                                _in_p = True; break
                                        except: pass
                                    if not _in_p: continue
                                    _op  = _op_m.get(dates[_ri])
                                    _np2 = _np_m.get(dates[_ri])
                                    if _op is None or _np2 is None: continue
                                    if abs(_np2 - closes[_ri]) / closes[_ri] < 0.005:
                                        _basis  = _np2 - _op
                                        _best_i = _ri
                                        break
                        except: pass

                    if _basis is None:
                        # Fallback: max-gap nella finestra con tetto
                        _bi, _bg = max(_cands[_pk], key=lambda x: abs(x[1]))
                        _ok = True
                        if _mbp is not None and abs(_bg) > abs(closes[_bi]) * _mbp: _ok = False
                        if _mba is not None and abs(_bg) > _mba:                    _ok = False
                        if _ok:
                            _basis  = _bg
                            _best_i = _bi

                    if _basis is not None and _best_i is not None and _basis != 0:
                        for _j in range(_best_i):
                            closes[_j] += _basis
                    break  # solo il rollover piu' recente (finestra piu' recente)

        is_stock  = cat in _STOCK_CATS
        is_equity = is_stock or cat in _EQUITY_CATS
        is_bond   = cat in _BOND_CATS
        is_comm   = cat in _COMM_CATS

        # MA200 for ALL symbols (breadth counting needs it)
        # MA50 only for stocks (score adjustment)
        ma50_arr  = [None] * n
        ma200_arr = [None] * n
        for i in range(199, n):
            ma200_arr[i] = sum(closes[i-199:i+1]) / 200
        if is_stock:
            for i in range(49, n):
                ma50_arr[i] = sum(closes[i-49:i+1]) / 50

        sp_items = sorted(sp500_hist.items())
        sp_dates = [d for d, _ in sp_items]
        sp_cls   = [v for _, v in sp_items]

        vx_items = sorted(vix_hist.items())
        vx_dates = [d for d, _ in vx_items]
        vx_cls   = [v for _, v in vx_items]

        def _sp500_p21(ds):
            """SP500 return over 21 bars — matches browser's p30 period."""
            idx = _bisect.bisect_right(sp_dates, ds) - 1
            if idx < 21: return None
            j21 = idx - 21
            return (sp_cls[idx] / sp_cls[j21] - 1) * 100 if sp_cls[j21] > 0 else None

        def _vix_latest(ds):
            """Single daily VIX close — mirrors browser's getVixLevel() (unsmoothed)."""
            idx = _bisect.bisect_right(vx_dates, ds) - 1
            return vx_cls[idx] if idx >= 0 else None

        def _week_start_p(i):
            """Last close BEFORE Monday of week containing dates[i].
            Mirrors browser's priceAtWeekStart()."""
            d = datetime.date.fromisoformat(dates[i])
            monday_str = (d - datetime.timedelta(days=d.weekday())).isoformat()
            j = _bisect.bisect_left(dates, monday_str) - 1
            return closes[j] if j >= 0 else None

        def _action_at(i):
            if i < 65: return None  # need 63 bars for p90
            c = closes[i]
            if c <= 0: return None
            # p7: week start (mirrors browser priceAtWeekStart)
            ws = _week_start_p(i)
            p7_ = (c / ws - 1) * 100 if ws and ws > 0 else None
            # p30=21bars, p60=42bars, p90=63bars (mirrors browser priceNAgo 21/42/63)
            def pn(d): return (c / closes[i-d] - 1) * 100 if i >= d and closes[i-d] > 0 else None
            p30_ = pn(21); p60_ = pn(42); p90_ = pn(63)
            s = _momentum_score_py(p7_, p30_, p60_, p90_)
            if s is None: return None
            # RS for stocks: 21-bar SP500 (same period as p30)
            if is_stock and p30_ is not None:
                b = _sp500_p21(dates[i])
                if b is not None:
                    rs_ = ((1 + p30_/100) / (1 + b/100) - 1) * 100
                    s = s * 0.70 + max(0.0, min(100.0, (rs_/20)*50+50)) * 0.30
            # VIX: unsmoothed daily value (mirrors browser's current VIX)
            if is_equity:
                vix_i = _vix_latest(dates[i])
                if vix_i is not None:
                    if   vix_i >= 35: s = max(0.0, s - 15)
                    elif vix_i >= 25: s = max(0.0, s - 10)
                    elif vix_i >= 20: s = max(0.0, s -  5)
                    elif vix_i <  15: s = min(100.0, s + 5)
            if is_stock and ma50_arr[i] is not None and ma200_arr[i] is not None:
                above50, above200 = c > ma50_arr[i], c > ma200_arr[i]
                if   not above50 and not above200: s = max(0.0, s - 10)
                elif above50     and above200:     s = min(100.0, s + 5)
                elif not above50 and above200:     s = max(0.0, s -  5)
            if is_bond:
                s = max(0.0, min(100.0, s + _BOND_ADJ))
            if is_comm and sym in _COMMODITY_SEASONAL:
                try:
                    m_ = datetime.date.fromisoformat(dates[i]).month - 1
                    s = max(0.0, min(100.0, s + _COMMODITY_SEASONAL[sym][m_]))
                except Exception:
                    pass
            if s >= 70: return 'BUY'
            if s < 30:  return 'SELL'  # mirrors browser: score < 30 (not <= 29)
            return 'HOLD'

        segnale = _action_at(n - 1)

        # segnale_venerdi_prec: segnale alla chiusura del venerdi' precedente
        # calcolato con _action_at che usa gia' dati storici (VIX, RS, MA)
        segnale_ven_prec = 'NEUTRO'
        if prev_friday_str:
            pf_idx = None
            for j in range(n - 1, max(n - 20, -1), -1):
                if dates[j] <= prev_friday_str:
                    pf_idx = j
                    break
            if pf_idx is not None:
                prec = _action_at(pf_idx)
                segnale_ven_prec = prec if prec in ('BUY', 'SELL') else 'NEUTRO'

        if segnale not in ('BUY', 'SELL'):
            if segnale_ven_prec != 'NEUTRO':
                return {'simbolo': sym, 'nome': name, 'segnale': 'NEUTRO',
                        'segnale_venerdi_prec': segnale_ven_prec, '_uscito': True}
            # NEUTRO oggi (e anche venerdi'): restituisce record leggero per tracciare
            # i calcolati vs i falliti nel download — NON compare nei segnali
            return {'simbolo': sym, 'nome': name, 'segnale': 'NEUTRO', '_neutro': True}

        price      = closes[-1]
        price_date = dates[-1]

        # Current bar: p7 via week start, p30/p60/p90 at 21/42/63 bars
        ws_now = _week_start_p(n - 1)
        p7_v   = (price / ws_now - 1) * 100 if ws_now and ws_now > 0 else None
        def pct(d):
            idx = n - 1 - d
            return (price / closes[idx] - 1) * 100 if idx >= 0 and closes[idx] > 0 else None
        p30_v = pct(21)
        p60_v = pct(42)
        p90_v = pct(63)

        # _momentum (= forza_punti): base + RS for stocks, NO other adjustments
        base = _momentum_score_py(p7_v, p30_v, p60_v, p90_v)
        if base is None:
            return None
        momentum = base
        if is_stock and p30_v is not None:
            b_now = _sp500_p21(price_date)
            if b_now is not None:
                rs_v = ((1 + p30_v/100) / (1 + b_now/100) - 1) * 100
                momentum = base * 0.70 + max(0.0, min(100.0, (rs_v/20)*50+50)) * 0.30

        # data_segnale + segnale_prec + sedute: walk back the streak
        start_date   = dates[-1]
        start_i      = n - 1
        segnale_prec = 'NEUTRO'
        for i in range(n - 2, max(-1, n - 181), -1):
            if _action_at(i) != segnale:
                prv = _action_at(i)
                segnale_prec = prv if prv in ('BUY', 'SELL') else 'NEUTRO'
                break
            start_date = dates[i]
            start_i    = i
        sedute = n - start_i
        nuovo  = (today - datetime.date.fromisoformat(start_date)).days <= 7

        # MA200 distance (stocks only)
        ma200_now  = ma200_arr[-1]
        dist_mm200 = round((price / ma200_now - 1) * 100, 1) if ma200_now and ma200_now > 0 else None

        # VIX avviso: unsmoothed latest (mirrors browser's getVixLevel())
        cur_vix = _vix_latest(price_date)
        avviso  = ''
        if cur_vix is not None and is_equity:
            if   cur_vix >= 35: avviso = 'VIX Crisis'
            elif cur_vix >= 25: avviso = 'VIX Alto'
            elif cur_vix >= 20: avviso = 'VIX Elevato'
            elif cur_vix <  15: avviso = 'VIX Basso'

        # Trend: exact replica of browser's computeTrendConsistency()
        # (with acceleration detection: p7*4 vs p30 for all-up/all-down)
        def _trend_consistency():
            vals = [v for v in [p7_v, p30_v, p60_v, p90_v] if v is not None]
            if len(vals) < 3: return None
            pos = sum(1 for v in vals if v > 0)
            neg = sum(1 for v in vals if v < 0)
            if pos == len(vals):
                accel = (p7_v * 4 > p30_v) if (p7_v is not None and p30_v is not None) else True
                return 'Rialzo su tutti i periodi' if accel else 'Rialzo in rallentamento'
            if neg == len(vals):
                accel = (p7_v * 4 < p30_v) if (p7_v is not None and p30_v is not None) else True
                return 'Ribasso su tutti i periodi' if accel else 'Ribasso in rallentamento'
            if pos > neg: return '↗ Recupero in corso'
            if neg > pos: return '↘ Pressione ribassista'
            return '→ Laterale'
        trend = _trend_consistency()

        # forza components: computed locally (trendOk, momentumOk)
        # macroOk needs global breadth — computed later in _auto_compute_signals
        tc_label   = trend or ''
        is_buy_sig = segnale == 'BUY'
        # mirrors browser: tc.label.includes('↑') for BUY, tc.label.includes('↓') for SELL
        # server labels use 'Rialzo'/'Ribasso' instead of '↑↑'/'↓↓' prefix
        trendOk    = (is_buy_sig and 'Rialzo' in tc_label) or (not is_buy_sig and 'Ribasso' in tc_label)
        # momentumOk: final adjusted score threshold + MA200 alignment
        fs = _momentum_score_py(p7_v, p30_v, p60_v, p90_v) or 50.0
        if is_stock and p30_v is not None:
            b_fs = _sp500_p21(price_date)
            if b_fs is not None:
                rs_fs = ((1 + p30_v/100) / (1 + b_fs/100) - 1) * 100
                fs = fs * 0.70 + max(0.0, min(100.0, (rs_fs/20)*50+50)) * 0.30
        if is_equity and cur_vix is not None:
            if   cur_vix >= 35: fs = max(0.0, fs - 15)
            elif cur_vix >= 25: fs = max(0.0, fs - 10)
            elif cur_vix >= 20: fs = max(0.0, fs -  5)
            elif cur_vix <  15: fs = min(100.0, fs + 5)
        if is_stock and ma50_arr[-1] is not None and ma200_arr[-1] is not None:
            a50, a200 = price > ma50_arr[-1], price > ma200_arr[-1]
            if   not a50 and not a200: fs = max(0.0, fs - 10)
            elif a50     and a200:     fs = min(100.0, fs + 5)
            elif not a50 and a200:     fs = max(0.0, fs -  5)
        if is_bond: fs = max(0.0, min(100.0, fs + _BOND_ADJ))
        if is_comm and sym in _COMMODITY_SEASONAL:
            try:
                m_fs = datetime.date.fromisoformat(price_date).month - 1
                fs = max(0.0, min(100.0, fs + _COMMODITY_SEASONAL[sym][m_fs]))
            except Exception: pass
        ma200_flag = (price > ma200_arr[-1]) if ma200_arr[-1] is not None else None
        if is_buy_sig:  momentumOk = fs >= 65 and ma200_flag is not False
        else:           momentumOk = fs <= 35 and ma200_flag is not True

        azione = 'Accumula' if segnale == 'BUY' else 'Riduci'

        return {
            'simbolo':     sym,
            'nome':        name,
            'segnale':     segnale,
            'prezzo':      round(price, 4),
            'data_prezzo': price_date,
            'fonte_prezzo': fonte_prezzo,
            'data_ultimo_scambio': data_ultimo_scambio,
            'fonte_storico': fonte_storico,
            'categoria':   cat,
            'link':        f'https://monitor-mercati-production.up.railway.app/monitor-mercati.html#{sym}',
            'var_1s':      round(p7_v,  2) if p7_v  is not None else None,
            'var_1m':      round(p30_v, 2) if p30_v is not None else None,
            'var_3m':      round(p90_v, 2) if p90_v is not None else None,
            'dist_mm200':  dist_mm200,
            'trend':       trend,
            'azione':      azione,
            'forza':       None,  # finalized in _auto_compute_signals after breadth
            'forza_punti': round(momentum),
            'avviso':      avviso,
            'data_segnale':       start_date,
            'segnale_dal':        start_date,
            'segnale_prec':       segnale_prec,
            'sedute':             sedute,
            'nuovo':              nuovo,
            'segnale_venerdi_prec': segnale_ven_prec,
            # helper fields removed before final storage
            '_trendOk':    trendOk,
            '_momentumOk': momentumOk,
            '_ma200_above':ma200_flag,
            '_cur_vix':    cur_vix,
            '_is_buy_sig': is_buy_sig,
            '_is_equity':  is_equity,
        }
    except Exception as e:
        print(f'[auto] {sym}: {e}')
        return None


def _compute_trend_data_py(sym, cat, name, sp500_hist, vix_hist, reg_score=0):
    """Compute trend/MA/crossover data for /api/trend.
    Returns for ALL signals (5 levels), plus mm50, mm200, incrocio, max_12m, dist_max.
    reg_score: fresh regime score (0-3) passed by _handle_trend_api."""
    try:
        import yfinance as yf
        today    = datetime.date.today()
        # 3 years + 200 for MA200 → ~1300 calendar days; ensures real crossover found
        start_dl = (today - datetime.timedelta(days=1300)).isoformat()
        end_dl   = (today + datetime.timedelta(days=1)).isoformat()
        hist = yf.Ticker(sym).history(start=start_dl, end=end_dl, auto_adjust=False)
        if hist is None or hist.empty or len(hist) < 15:
            return None
        closes = hist['Close'].tolist()
        dates  = [d.date().isoformat() for d in hist.index]
        # Rimuovi bar finali con Close NaN (mercato non ancora aperto nella sessione corrente)
        import math as _math
        while closes and (closes[-1] is None or (isinstance(closes[-1], float) and _math.isnan(closes[-1]))):
            closes.pop(); dates.pop()
        n      = len(closes)
        if n < 65:
            return None

        is_stock  = cat in _STOCK_CATS
        is_equity = is_stock or cat in _EQUITY_CATS
        is_bond   = cat in _BOND_CATS
        is_comm   = cat in _COMM_CATS

        # MA50 and MA200 for all symbols (trend uses both)
        ma50_arr  = [None] * n
        ma200_arr = [None] * n
        for i in range(199, n):
            ma200_arr[i] = sum(closes[i-199:i+1]) / 200
        for i in range(49, n):
            ma50_arr[i] = sum(closes[i-49:i+1]) / 50

        sp_items = sorted(sp500_hist.items())
        sp_dates = [d for d, _ in sp_items]
        sp_cls   = [v for _, v in sp_items]
        vx_items = sorted(vix_hist.items())
        vx_dates = [d for d, _ in vx_items]
        vx_cls   = [v for _, v in vx_items]

        def _sp500_p21(ds):
            idx = _bisect.bisect_right(sp_dates, ds) - 1
            if idx < 21: return None
            j21 = idx - 21
            return (sp_cls[idx] / sp_cls[j21] - 1) * 100 if sp_cls[j21] > 0 else None

        def _vix_latest(ds):
            idx = _bisect.bisect_right(vx_dates, ds) - 1
            return vx_cls[idx] if idx >= 0 else None

        def _week_start_p(i):
            d = datetime.date.fromisoformat(dates[i])
            monday_str = (d - datetime.timedelta(days=d.weekday())).isoformat()
            j = _bisect.bisect_left(dates, monday_str) - 1
            return closes[j] if j >= 0 else None

        def _full_score_at(i):
            if i < 65: return None
            c = closes[i]
            if c <= 0: return None
            ws = _week_start_p(i)
            p7_ = (c / ws - 1) * 100 if ws and ws > 0 else None
            def pn(d): return (c / closes[i-d] - 1) * 100 if i >= d and closes[i-d] > 0 else None
            p30_ = pn(21); p60_ = pn(42); p90_ = pn(63)
            s = _momentum_score_py(p7_, p30_, p60_, p90_)
            if s is None: return None
            if is_stock and p30_ is not None:
                b = _sp500_p21(dates[i])
                if b is not None:
                    rs_ = ((1 + p30_/100) / (1 + b/100) - 1) * 100
                    s = s * 0.70 + max(0.0, min(100.0, (rs_/20)*50+50)) * 0.30
            if is_equity:
                vix_i = _vix_latest(dates[i])
                if vix_i is not None:
                    if   vix_i >= 35: s = max(0.0, s - 15)
                    elif vix_i >= 25: s = max(0.0, s - 10)
                    elif vix_i >= 20: s = max(0.0, s -  5)
                    elif vix_i <  15: s = min(100.0, s + 5)
            if is_stock and ma50_arr[i] is not None and ma200_arr[i] is not None:
                above50, above200 = c > ma50_arr[i], c > ma200_arr[i]
                if   not above50 and not above200: s = max(0.0, s - 10)
                elif above50     and above200:     s = min(100.0, s + 5)
                elif not above50 and above200:     s = max(0.0, s -  5)
            if is_bond: s = max(0.0, min(100.0, s + _BOND_ADJ))
            if is_comm and sym in _COMMODITY_SEASONAL:
                try:
                    m_ = datetime.date.fromisoformat(dates[i]).month - 1
                    s = max(0.0, min(100.0, s + _COMMODITY_SEASONAL[sym][m_]))
                except Exception: pass
            return s

        price      = closes[-1]
        price_date = dates[-1]
        final_score = _full_score_at(n - 1)

        # 5-level signal key — mirrors computeAssetSignal() thresholds
        if final_score is None or (42 <= final_score < 58):
            key, azione_label = 'neutral', 'Neutro'
        elif final_score >= 70:
            key, azione_label = 'buy',     'Accumula'
        elif final_score >= 58:
            key, azione_label = 'hold',    'Mantieni'
        elif final_score >= 30:
            key, azione_label = 'caution', 'Cautela'
        else:
            key, azione_label = 'reduce',  'Riduci'

        # Period returns
        ws_now = _week_start_p(n - 1)
        p7_v   = (price / ws_now - 1) * 100 if ws_now and ws_now > 0 else None
        def pct(d):
            idx = n - 1 - d
            return (price / closes[idx] - 1) * 100 if idx >= 0 and closes[idx] > 0 else None
        p30_v = pct(21); p60_v = pct(42); p90_v = pct(63)

        # forza_punti: base + RS only
        base = _momentum_score_py(p7_v, p30_v, p60_v, p90_v)
        momentum = base or 50.0
        if is_stock and p30_v is not None:
            b_now = _sp500_p21(price_date)
            if b_now is not None:
                rs_v = ((1 + p30_v/100) / (1 + b_now/100) - 1) * 100
                momentum = momentum * 0.70 + max(0.0, min(100.0, (rs_v/20)*50+50)) * 0.30

        # Trend consistency
        def _trend_consistency():
            vals = [v for v in [p7_v, p30_v, p60_v, p90_v] if v is not None]
            if len(vals) < 3: return None
            pos = sum(1 for v in vals if v > 0)
            neg = sum(1 for v in vals if v < 0)
            if pos == len(vals):
                accel = (p7_v * 4 > p30_v) if (p7_v is not None and p30_v is not None) else True
                return 'Rialzo su tutti i periodi' if accel else 'Rialzo in rallentamento'
            if neg == len(vals):
                accel = (p7_v * 4 < p30_v) if (p7_v is not None and p30_v is not None) else True
                return 'Ribasso su tutti i periodi' if accel else 'Ribasso in rallentamento'
            if pos > neg: return '↗ Recupero in corso'
            if neg > pos: return '↘ Pressione ribassista'
            return '→ Laterale'
        trend = _trend_consistency()

        # VIX and avviso
        cur_vix = _vix_latest(price_date)
        avviso  = ''
        if cur_vix is not None and is_equity:
            if   cur_vix >= 35: avviso = 'VIX Crisis'
            elif cur_vix >= 25: avviso = 'VIX Alto'
            elif cur_vix >= 20: avviso = 'VIX Elevato'
            elif cur_vix <  15: avviso = 'VIX Basso'

        # MAs
        ma50_now  = ma50_arr[-1]
        ma200_now = ma200_arr[-1]
        dist_mm200 = round((price / ma200_now - 1) * 100, 1) if ma200_now and ma200_now > 0 else None

        # Last MA50/MA200 crossover
        crossover_date, crossover_type = None, None
        for i in range(n - 1, 0, -1):
            if ma50_arr[i] is None or ma200_arr[i] is None: continue
            if ma50_arr[i-1] is None or ma200_arr[i-1] is None: continue
            above_now  = ma50_arr[i]   > ma200_arr[i]
            above_prev = ma50_arr[i-1] > ma200_arr[i-1]
            if above_now != above_prev:
                crossover_date = dates[i]
                crossover_type = '50 sopra 200' if above_now else '50 sotto 200'
                break
        if crossover_date is None and ma50_now is not None and ma200_now is not None:
            crossover_type = '50 sopra 200' if ma50_now > ma200_now else '50 sotto 200'
            # Crossover is older than available history — report earliest comparable date
            first_both = None
            for j in range(n):
                if ma50_arr[j] is not None and ma200_arr[j] is not None:
                    first_both = dates[j]
                    break
            crossover_date = f'prima del {first_both}' if first_both else None

        # 12-month high (last 252 trading bars)
        lb12 = min(252, n)
        cls12 = closes[n - lb12:]
        dt12  = dates[n - lb12:]
        max_12m     = max(cls12)
        max_12m_idx = cls12.index(max_12m)
        data_max_12m = dt12[max_12m_idx]
        dist_max = round((price / max_12m - 1) * 100, 1) if max_12m > 0 else None

        # forza — mirrors computeSignal3Conditions() with key-based bullSig/bearSig
        tc_label = trend or ''
        bullSig  = key in ('buy', 'hold')
        bearSig  = key in ('reduce', 'caution')
        trendOk  = (bullSig and 'Rialzo' in tc_label) or (bearSig and 'Ribasso' in tc_label)
        ma200_flag = (price > ma200_now) if ma200_now is not None else None
        if bullSig:
            momentumOk_f = final_score is not None and final_score >= 65 and ma200_flag is not False
        elif bearSig:
            momentumOk_f = final_score is not None and final_score <= 35 and ma200_flag is not True
        else:
            momentumOk_f = False   # neutral: no momentum signal
        # macroOk: _cachedRegimeScore always null in browser → only VIX matters
        if bullSig:
            macroOk = cur_vix is not None and cur_vix < 20
        elif bearSig:
            macroOk = cur_vix is not None and cur_vix > 25
        else:
            macroOk = False
        cond_count = sum([trendOk, momentumOk_f, macroOk]) if key != 'neutral' else 0
        forza = 'Forte' if cond_count >= 3 else ('Medio' if cond_count >= 2 else 'Debole')

        return {
            'simbolo':     sym,
            'nome':        name,
            'prezzo':      round(price, 4),
            'data_prezzo': price_date,
            'mm50':        round(ma50_now, 4) if ma50_now is not None else None,
            'mm200':       round(ma200_now, 4) if ma200_now is not None else None,
            'dist_mm200':  dist_mm200,
            'incrocio':    {'tipo': crossover_type, 'dal': crossover_date} if crossover_type else None,
            'var_3m':      round(p90_v, 2) if p90_v is not None else None,
            'max_12m':     round(max_12m, 4),
            'data_max_12m': data_max_12m,
            'dist_max':    dist_max,
            'trend':       trend,
            'azione':      azione_label,
            'forza':       forza,
            'forza_punti': round(momentum),
            'avviso':      avviso,
        }
    except Exception as e:
        print(f'[trend] {sym}: {e}')
        return None


_TREND_DEFAULT_SYMS = ['^GSPC','^STOXX','FTSEMIB.MI','^NDX','^GDAXI','^N225','EEM']


def _handle_trend_api(syms_param):
    """Compute /api/trend for the requested symbols."""
    _ensure_market_history()
    with _mkt_hist_lock:
        vix_hist   = dict(_mkt_hist.get('vix',   {}))
        sp500_hist = dict(_mkt_hist.get('sp500', {}))
    if not vix_hist or not sp500_hist:
        return {'errore': 'Dati storici non disponibili'}

    # Compute reg_score fresh: vixPt + stored breadthPt + spPt
    # mirrors computeRegimeScore(); breadthPt from last auto-compute
    vx_sorted  = sorted(vix_hist.items())
    vix_latest = vx_sorted[-1][1] if vx_sorted else None
    vixPt_t    = 1 if (vix_latest is not None and vix_latest < 18) else 0
    sp_cls_t   = [v for _, v in sorted(sp500_hist.items())]
    spPt_t     = (1 if len(sp_cls_t) >= 200 and sp_cls_t[-1] > sum(sp_cls_t[-200:]) / 200 else 0)
    reg_score_t = vixPt_t + _last_breadthPt + spPt_t  # 0-3

    syms_raw = [s.strip() for s in syms_param.split(',') if s.strip()] if syms_param else []
    syms = syms_raw if syms_raw else _TREND_DEFAULT_SYMS

    results = []
    for sym in syms:
        cat, name = _INSTRUMENTS_LOOKUP.get(sym, ('', sym))
        r = _compute_trend_data_py(sym, cat, name, sp500_hist, vix_hist, reg_score=reg_score_t)
        if r:
            results.append(r)

    return {
        'generato_il': datetime.datetime.utcnow().isoformat() + '+00:00',
        'simboli':     results,
    }


# ===========================================================================
# SNAPSHOT API  –  /api/snapshot
# ===========================================================================

_SNAPSHOT_DEFAULT_SYMS = [
    '^GSPC', '^NDX', '^DJI', '^STOXX', '^STOXX50E', '^GDAXI', '^FCHI',
    'FTSEMIB.MI', '^FTSE', '^SSMI', '^N225', 'EEM', 'GC=F', 'EURUSD=X',
    'BZ=F', '^VIX',
]

_SNAPSHOT_META = {
    '^GSPC':      ('S&P 500',                            'USD'),
    '^NDX':       ('Nasdaq 100',                         'USD'),
    '^DJI':       ('Dow Jones Industrial Average',       'USD'),
    '^STOXX':     ('STOXX Europe 600',                   'EUR'),
    '^STOXX50E':  ('Euro Stoxx 50',                      'EUR'),
    '^GDAXI':     ('DAX',                                'EUR'),
    '^FCHI':      ('CAC 40',                             'EUR'),
    'FTSEMIB.MI': ('FTSE MIB',                           'EUR'),
    '^FTSE':      ('FTSE 100',                           'GBP'),
    '^SSMI':      ('SMI',                                'CHF'),
    '^N225':      ('Nikkei 225',                         'JPY'),
    'EEM':        ('iShares MSCI Emerging Markets ETF',  'USD'),
    'GC=F':       ('Oro',                                'USD'),
    'EURUSD=X':   ('Euro / Dollaro USA',                 'rate'),
    'BZ=F':       ('Petrolio Brent (futures)',           'USD'),
    '^VIX':       ('VIX – Volatilità implicita S&P 500', 'idx'),
}

_SNAP_NO_YTD_EUR     = {'EURUSD=X', '^VIX'}
_snapshot_cache      = None
_snapshot_cache_ts   = 0.0
_snapshot_cache_lock = threading.Lock()
_SNAPSHOT_TTL        = 3600


def _snap_pct(a, b):
    if a is None or b is None or b == 0:
        return None
    return round((a - b) / b * 100, 2)


def _snap_find_close(dates_sorted, prices_sorted, ref_date):
    """Last close on or before ref_date (binary search)."""
    i = _bisect.bisect_right(dates_sorted, ref_date) - 1
    return prices_sorted[i] if i >= 0 else None


def _snap_last_correction(prices, dates, threshold=0.10):
    """Most recent peak-to-trough drawdown >= threshold."""
    n = len(prices)
    if n < 20:
        return None
    running_max = prices[0]
    running_max_i = 0
    corrections = []
    in_corr = False
    pk_i = tr_i = None
    for i in range(n):
        if prices[i] > running_max:
            running_max = prices[i]
            running_max_i = i
            if in_corr:
                corrections.append((pk_i, tr_i))
                in_corr = False
        dd = (prices[i] - running_max) / running_max if running_max > 0 else 0
        if not in_corr:
            if dd <= -threshold:
                in_corr = True
                pk_i = running_max_i
                tr_i = i
        else:
            if prices[i] < prices[tr_i]:
                tr_i = i
    if in_corr:
        corrections.append((pk_i, tr_i))
    if not corrections:
        return None
    pk, tr = corrections[-1]
    calo   = (prices[tr] - prices[pk]) / prices[pk] * 100
    da_min = (prices[-1] - prices[tr]) / prices[tr] * 100
    return {
        'max_data':      dates[pk].isoformat() if hasattr(dates[pk], 'isoformat') else str(dates[pk])[:10],
        'max_livello':   round(prices[pk], 4),
        'min_data':      dates[tr].isoformat() if hasattr(dates[tr], 'isoformat') else str(dates[tr])[:10],
        'min_livello':   round(prices[tr], 4),
        'calo':          round(calo, 2),
        'da_min_a_oggi': round(da_min, 2),
    }


def _snap_ytd_drawdown(prices, dates):
    """Largest peak-to-trough drawdown in the YTD window."""
    n = len(prices)
    if n < 2:
        return None
    cur_max = prices[0]
    cur_max_i = 0
    max_dd = 0.0
    dd_pk_i = dd_tr_i = 0
    for i in range(1, n):
        if prices[i] > cur_max:
            cur_max = prices[i]
            cur_max_i = i
        else:
            dd = (prices[i] - cur_max) / cur_max if cur_max > 0 else 0
            if dd < max_dd:
                max_dd = dd
                dd_pk_i = cur_max_i
                dd_tr_i = i
    return {
        'calo': round(max_dd * 100, 2),
        'dal':  dates[dd_pk_i].isoformat() if hasattr(dates[dd_pk_i], 'isoformat') else str(dates[dd_pk_i])[:10],
        'al':   dates[dd_tr_i].isoformat() if hasattr(dates[dd_tr_i], 'isoformat') else str(dates[dd_tr_i])[:10],
    }


def _snap_download_hist(sym):
    """Download max history for one symbol, auto_adjust=False. Returns (dates[], prices[]).
    For futures (sym.endswith('=F')), only returns bars from before today (settlement-only
    rule: never an intraday tick — if today's settlement isn't posted yet, use yesterday's)."""
    import yfinance as yf
    try:
        hist = yf.Ticker(sym).history(period='max', auto_adjust=False)
        if hist is None or hist.empty:
            return [], []
        closes = hist['Close'].tolist()
        dates  = [d.date() if hasattr(d, 'date') else d for d in hist.index]
        pairs  = [(d, c) for d, c in zip(dates, closes) if c is not None and c == c and c > 0]
        pairs.sort(key=lambda x: x[0])
        # Futures: use only settled bars (d < today); intraday ticks in the last bar
        # can differ from the official exchange settlement by several percent.
        if sym.endswith('=F') and pairs:
            today = datetime.date.today()
            settled = [(d, c) for d, c in pairs if d < today]
            if settled:
                pairs = settled
        if not pairs:
            return [], []
        return [p[0] for p in pairs], [p[1] for p in pairs]
    except Exception as e:
        print(f'[snapshot] download error {sym}: {e}', flush=True)
        return [], []


def _compute_one_snapshot(sym, dates, prices, fx_hists):
    """Compute snapshot dict for one symbol."""
    meta   = _SNAPSHOT_META.get(sym, (sym, 'USD'))
    nome, valuta = meta
    if not dates:
        return None

    last_date  = dates[-1]
    last_close = prices[-1]

    # --- var_1s: previous Friday's close ---
    wd      = last_date.weekday()   # Mon=0 … Fri=4
    days_bk = (wd - 4) % 7 or 7    # 0→7 (Friday→prev Friday), else days since Fri
    prev_fri = last_date - datetime.timedelta(days=days_bk)
    var_1s   = _snap_pct(last_close, _snap_find_close(dates, prices, prev_fri))

    # --- var_1m: last close of previous calendar month ---
    import calendar as _cal
    if last_date.month == 1:
        pm_last = datetime.date(last_date.year - 1, 12, 31)
    else:
        pm_last = datetime.date(last_date.year, last_date.month - 1,
                                _cal.monthrange(last_date.year, last_date.month - 1)[1])
    var_1m = _snap_pct(last_close, _snap_find_close(dates, prices, pm_last))

    # --- var_ytd: last close of previous year ---
    py_last = datetime.date(last_date.year - 1, 12, 31)
    ytd_ref = _snap_find_close(dates, prices, py_last)
    var_ytd = _snap_pct(last_close, ytd_ref)

    # --- var_12m ---
    d_12m   = last_date - datetime.timedelta(days=365)
    var_12m = _snap_pct(last_close, _snap_find_close(dates, prices, d_12m))

    # --- var_ytd_eur ---
    var_ytd_eur = None
    if sym not in _SNAP_NO_YTD_EUR and valuta not in (None, 'rate', 'idx'):
        if valuta == 'EUR':
            var_ytd_eur = var_ytd
        else:
            fx_key = {'USD': 'EURUSD=X', 'GBP': 'GBPEUR=X',
                      'CHF': 'CHFEUR=X', 'JPY': 'JPYEUR=X'}.get(valuta)
            if fx_key and fx_key in fx_hists:
                fx_d, fx_p = fx_hists[fx_key]
                fx_now = _snap_find_close(fx_d, fx_p, last_date)
                fx_ytd = _snap_find_close(fx_d, fx_p, py_last)
                if fx_now and fx_ytd and ytd_ref and fx_now > 0 and fx_ytd > 0 and ytd_ref > 0:
                    if valuta == 'USD':   # EURUSD: 1 EUR = X USD → 1 USD = 1/X EUR
                        p_now = last_close / fx_now
                        p_ref = ytd_ref    / fx_ytd
                    else:                 # GBPEUR/CHFEUR/JPYEUR: 1 unit = X EUR
                        p_now = last_close * fx_now
                        p_ref = ytd_ref    * fx_ytd
                    var_ytd_eur = _snap_pct(p_now, p_ref)

    # --- record: all-time high close ---
    max_close = max(prices)
    max_i     = prices.index(max_close)
    record    = {
        'data':    dates[max_i].isoformat() if hasattr(dates[max_i], 'isoformat') else str(dates[max_i])[:10],
        'livello': round(max_close, 4),
    }
    dist_record = _snap_pct(last_close, max_close)

    # --- ultima_correzione: last -10%+ drawdown ---
    ultima_correzione = _snap_last_correction(prices, dates)

    # --- calo_anno: largest YTD drawdown ---
    year_start = datetime.date(last_date.year, 1, 1)
    i_ytd      = _bisect.bisect_left(dates, year_start)
    yt_dates   = dates[i_ytd:]
    yt_prices  = prices[i_ytd:]
    calo_anno  = _snap_ytd_drawdown(yt_prices, yt_dates) if len(yt_prices) >= 2 else None

    display_valuta = valuta if valuta not in (None, 'rate', 'idx') else None
    return {
        'simbolo':           sym,
        'nome':              nome,
        'valuta':            display_valuta,
        'chiusura':          round(last_close, 4),
        'data':              last_date.isoformat() if hasattr(last_date, 'isoformat') else str(last_date)[:10],
        'var_1s':            var_1s,
        'var_1m':            var_1m,
        'var_ytd':           var_ytd,
        'var_ytd_eur':       var_ytd_eur,
        'var_12m':           var_12m,
        'record':            record,
        'dist_record':       dist_record,
        'ultima_correzione': ultima_correzione,
        'calo_anno':         calo_anno,
    }


def _build_snapshot(syms):
    """Download histories in parallel and compute snapshot."""
    needed_fx = set()
    for sym in syms:
        valuta = _SNAPSHOT_META.get(sym, (sym, 'USD'))[1]
        if sym in _SNAP_NO_YTD_EUR or valuta in (None, 'rate', 'idx', 'EUR'):
            continue
        fx = {'USD': 'EURUSD=X', 'GBP': 'GBPEUR=X',
              'CHF': 'CHFEUR=X', 'JPY': 'JPYEUR=X'}.get(valuta)
        if fx and fx not in syms:
            needed_fx.add(fx)

    all_syms = list(syms) + list(needed_fx)
    hists    = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(_snap_download_hist, s): s for s in all_syms}
        for f in as_completed(futs):
            s = futs[f]
            try:
                hists[s] = f.result()
            except Exception as e:
                hists[s] = ([], [])
                print(f'[snapshot] {s}: {e}', flush=True)

    fx_hists = {s: hists[s] for s in ['EURUSD=X', 'GBPEUR=X', 'CHFEUR=X', 'JPYEUR=X'] if s in hists}

    result = []
    for sym in syms:
        if sym not in hists:
            continue
        d, p = hists[sym]
        entry = _compute_one_snapshot(sym, d, p, fx_hists)
        if entry:
            result.append(entry)
    return result


def _handle_snapshot_api(syms_param):
    global _snapshot_cache, _snapshot_cache_ts
    syms = ([s.strip() for s in syms_param.split(',') if s.strip()]
            if syms_param else list(_SNAPSHOT_DEFAULT_SYMS))
    is_default = (syms == list(_SNAPSHOT_DEFAULT_SYMS))

    if is_default:
        with _snapshot_cache_lock:
            if _snapshot_cache is not None and (time.time() - _snapshot_cache_ts) < _SNAPSHOT_TTL:
                return {'simboli': _snapshot_cache,
                        'generato_il': datetime.datetime.utcnow().isoformat() + '+00:00',
                        'cached': True}

    data = _build_snapshot(syms)

    if is_default:
        with _snapshot_cache_lock:
            _snapshot_cache    = data
            _snapshot_cache_ts = time.time()

    return {'simboli': data,
            'generato_il': datetime.datetime.utcnow().isoformat() + '+00:00'}


# ===========================================================================
# HISTORY API  –  /api/history
# ===========================================================================

# Default: all ETFs + indices from the dashboard (excludes stocks/bonds/volatility)
_HISTORY_CATS = {
    'ETF AZ. MASTER', 'ETF OBB. MASTER', 'ETF COMM. MASTER', 'ETF INDICI',
    'ETF SETTORIALE', 'ETF OBB. MIL', 'ETF MEGATREND', 'ETF SINGLE COUNTRY',
    'INDICE AZIONARIO', 'INDICE OBBLIGAZIONARIO',
}

# Extra symbols not in _HISTORY_CATS but useful for portfolio simulations
_HISTORY_EXTRA_SYMS = [
    'IWDA.AS', 'SWDA.MI', 'GC=F', 'SGLD.MI', 'IUSQ.DE', 'EUNH.DE',
    'EUN5.DE', '4GLD.DE', 'XAD1.DE', 'IBCH.DE', 'EUNL.DE', 'CSSPX.MI',
    'MEUD.PA', 'XEON.DE', 'IBGS.AS', 'VAGF.DE',
]


def _history_default_syms():
    seen = set()
    result = []
    # ETF and index categories from the dashboard
    for sym, cat, name in _AUTO_SYMBOLS:
        if cat in _HISTORY_CATS and sym not in seen:
            seen.add(sym)
            result.append(sym)
    # All remaining ETF symbols from /api/signals (any ETF* category)
    for sym, cat, name in _AUTO_SYMBOLS:
        if cat.startswith('ETF') and sym not in seen:
            seen.add(sym)
            result.append(sym)
    # Explicit extras
    for sym in _HISTORY_EXTRA_SYMS:
        if sym not in seen:
            seen.add(sym)
            result.append(sym)
    return result

# FX ticker and conversion direction for each currency
_HIST_FX = {
    'USD': ('EURUSD=X', 'inv'),   # 1 EUR = X USD → cambio_eur = 1/rate
    'GBP': ('GBPEUR=X', 'dir'),   # 1 GBP = X EUR → cambio_eur = rate
    'GBp': ('GBPEUR=X', 'pence'), # pence → GBP → EUR: rate/100
    'CHF': ('CHFEUR=X', 'dir'),
    'JPY': ('JPYEUR=X', 'dir'),
    'CNY': ('EURCNY=X', 'inv'),
    'CNH': ('EURCNH=X', 'inv'),
    'KRW': ('EURKRW=X', 'inv'),
    'HKD': ('EURHKD=X', 'inv'),
    'SGD': ('EURSGD=X', 'inv'),
    'SEK': ('EURSEK=X', 'inv'),
    'NOK': ('EURNOK=X', 'inv'),
    'DKK': ('EURDKK=X', 'inv'),
    'CAD': ('EURCAD=X', 'inv'),
    'AUD': ('EURAUD=X', 'inv'),
    'BRL': ('EURBRL=X', 'inv'),
    'MXN': ('EURMXN=X', 'inv'),
    'INR': ('EURINR=X', 'inv'),
    'TWD': ('EURTWD=X', 'inv'),
    'PHP': ('EURPHP=X', 'inv'),
    'IDR': ('EURIDR=X', 'inv'),
    'ZAR': ('EURZAR=X', 'inv'),
    'THB': ('EURTHB=X', 'inv'),
}

_history_cache      = {}           # key → (ts, data)
_history_cache_lock = threading.Lock()
_HISTORY_TTL        = 3600


def _hist_download(sym):
    """Download max history (Close + Adj Close), auto_adjust=False.
    Returns (dates[], closes[], adj_closes[], currency_str, long_name_str)."""
    import yfinance as yf
    try:
        tk   = yf.Ticker(sym)
        hist = tk.history(period='max', auto_adjust=False)
        if hist is None or hist.empty:
            return [], [], [], 'USD', sym
        hist, _fonte = _fill_nan_close_from_quote(tk, hist)  # ultima candela con Close null
        close_col = 'Close'
        adj_col   = 'Adj Close' if 'Adj Close' in hist.columns else 'Close'
        dates     = [d.date() if hasattr(d, 'date') else d for d in hist.index]
        closes    = hist[close_col].tolist()
        adj_cls   = hist[adj_col].tolist()

        # Robust currency + official name: use ticker.info (most reliable)
        currency  = None
        long_name = None
        try:
            info      = tk.info
            currency  = info.get('currency') or info.get('financialCurrency')
            long_name = info.get('longName') or info.get('shortName')
        except Exception:
            pass
        # Fallback: fast_info (attribute access, not dict .get())
        if not currency:
            try:
                currency = getattr(tk.fast_info, 'currency', None)
            except Exception:
                pass
        # Last resort: heuristics from symbol suffix
        if not currency:
            if sym.endswith('.L'):
                currency = 'GBp'
            elif sym.endswith(('.MI', '.PA', '.AS', '.DE', '.F', '.AT', '.BR', '.LS', '.MC', '.ST')):
                currency = 'EUR'
            elif sym.endswith('.SW'):
                currency = 'CHF'
            elif sym.endswith('.T'):
                currency = 'JPY'
            else:
                currency = 'USD'
        currency = (currency or 'USD').strip()

        # Remove NaN / zero rows
        rows = [(d, c, a) for d, c, a in zip(dates, closes, adj_cls)
                if c == c and c is not None and c > 0
                and a == a and a is not None and a > 0]
        rows.sort(key=lambda x: x[0])
        if not rows:
            return [], [], [], currency, long_name or sym
        ds, cs, as_ = zip(*rows)
        return list(ds), list(cs), list(as_), currency, long_name or sym
    except Exception as e:
        print(f'[history] download error {sym}: {e}', flush=True)
        return [], [], [], 'USD', sym


def _hist_fx_monthly(fx_ticker):
    """Download FX history and return a dict: (year, month) → rate."""
    import yfinance as yf
    try:
        hist = yf.Ticker(fx_ticker).history(period='max', auto_adjust=False)
        if hist is None or hist.empty:
            return {}
        dates  = [d.date() if hasattr(d, 'date') else d for d in hist.index]
        closes = hist['Close'].tolist()
        monthly = {}
        for d, c in zip(dates, closes):
            if c == c and c is not None and c > 0:
                ym = (d.year, d.month)
                monthly[ym] = c   # keep last in month
        return monthly
    except Exception as e:
        print(f'[history] FX download error {fx_ticker}: {e}', flush=True)
        return {}


def _compute_history_one(sym, anni, fx_monthly_cache):
    """Compute history entry for one symbol."""
    dates, closes, adj_closes, currency, long_name = _hist_download(sym)
    if not dates:
        return None

    # Official name: override > INSTRUMENTS > yfinance longName
    name_meta = (_SYM_NAME_OVERRIDE.get(sym)
                 or _INSTRUMENTS_LOOKUP.get(sym, ('', ''))[1]
                 or long_name
                 or sym)

    # Cutoff: last anni years
    cutoff = datetime.date(dates[-1].year - anni, dates[-1].month, 1)
    # Keep everything from cutoff onwards (don't slice too early; keep last daily too)
    idx0 = _bisect.bisect_left(dates, cutoff)
    if idx0 >= len(dates):
        idx0 = 0
    dates   = dates[idx0:]
    closes  = closes[idx0:]
    adj_closes = adj_closes[idx0:]

    if not dates:
        return None

    # Determine FX pair
    fx_key   = None
    fx_dir   = None
    if currency not in ('EUR',):
        fx_info = _HIST_FX.get(currency)
        if fx_info:
            fx_key, fx_dir = fx_info

    # Get or download FX monthly data
    fx_monthly = {}
    if fx_key:
        if fx_key not in fx_monthly_cache:
            fx_monthly_cache[fx_key] = _hist_fx_monthly(fx_key)
        fx_monthly = fx_monthly_cache[fx_key]

    def _fx_rate(ym):
        if not fx_key or not fx_monthly:
            return None
        rate = fx_monthly.get(ym)
        if rate is None:
            # Fallback: nearest prior month
            for m in range(ym[1]-1, 0, -1):
                rate = fx_monthly.get((ym[0], m))
                if rate: break
            if rate is None:
                for y in range(ym[0]-1, ym[0]-3, -1):
                    for m in range(12, 0, -1):
                        rate = fx_monthly.get((y, m))
                        if rate: break
                    if rate: break
        if rate is None or rate <= 0:
            return None
        if fx_dir == 'inv':     return round(1.0 / rate, 6)
        if fx_dir == 'pence':   return round(rate / 100.0, 6)
        return round(rate, 6)

    # Build monthly last-close dict
    monthly = {}
    for d, c, a in zip(dates, closes, adj_closes):
        ym = (d.year, d.month)
        monthly[ym] = (d, c, a)

    mesi = []
    for (y, m), (_, c, a) in sorted(monthly.items()):
        ym   = (y, m)
        cer  = _fx_rate(ym) if currency != 'EUR' else None
        mesi.append({
            'mese':              f'{y:04d}-{m:02d}',
            'chiusura':          round(c, 4),
            'rendimento_totale': round(a, 4),
            'cambio_eur':        cer,
        })

    if not mesi:
        return None

    # Last daily value
    last_d, last_c, last_a = dates[-1], closes[-1], adj_closes[-1]
    ym_last  = (last_d.year, last_d.month)
    cer_last = _fx_rate(ym_last) if currency != 'EUR' else None
    ultimo   = {
        'data':              last_d.isoformat(),
        'chiusura':          round(last_c, 4),
        'rendimento_totale': round(last_a, 4),
        'cambio_eur':        cer_last,
    }

    return {
        'simbolo': sym,
        'nome':    name_meta if name_meta else sym,
        'valuta':  currency,  # always set; cambio_eur is null for EUR instruments
        'inizio':  mesi[0]['mese'],
        'mesi':    mesi,
        'ultimo':  ultimo,
    }


def _handle_history_api(syms_param, anni=10):
    anni = max(1, min(10, anni))
    syms = ([s.strip() for s in syms_param.split(',') if s.strip()]
            if syms_param else _history_default_syms())

    cache_key = (tuple(syms), anni)
    with _history_cache_lock:
        if cache_key in _history_cache:
            ts, cached = _history_cache[cache_key]
            if time.time() - ts < _HISTORY_TTL:
                return {'simboli': cached,
                        'generato_il': datetime.datetime.utcnow().isoformat() + '+00:00',
                        'cached': True}

    fx_monthly_cache = {}   # shared across symbols to avoid re-downloading FX

    def _work(sym):
        return _compute_history_one(sym, anni, fx_monthly_cache)

    # Download in parallel; FX downloads are serialised via shared dict (lock not needed
    # since dict key assignment is GIL-atomic and worst case re-downloads once)
    results = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(_work, s): s for s in syms}
        for f in as_completed(futs):
            r = f.result()
            if r:
                results.append(r)

    # Simboli senza risultato (Yahoo ha limitato/scartato la richiesta): 2 giri di ripetizione
    for _giro in range(2):
        got = {r['simbolo'] for r in results}
        mancanti_h = [s for s in syms if s not in got]
        if not mancanti_h:
            break
        print(f'[history] riprovo {len(mancanti_h)} simboli mancanti (giro {_giro + 1}): {mancanti_h[:10]}', flush=True)
        time.sleep(5)
        with ThreadPoolExecutor(max_workers=2) as ex:
            for r in ex.map(_work, mancanti_h):
                if r:
                    results.append(r)
    got = {r['simbolo'] for r in results}
    mancanti_h = [s for s in syms if s not in got]
    if mancanti_h:
        print(f'[history] ATTENZIONE: {len(mancanti_h)} simboli senza dati: {mancanti_h}', flush=True)

    # Restore original order
    order = {s: i for i, s in enumerate(syms)}
    results.sort(key=lambda r: order.get(r['simbolo'], 9999))

    if not mancanti_h:  # un risultato incompleto non va in cache
        with _history_cache_lock:
            _history_cache[cache_key] = (time.time(), results)

    return {'simboli': results,
            'generato_il': datetime.datetime.utcnow().isoformat() + '+00:00'}


# ---------------------------------------------------------------------------
# /api/serie/6mesi  — chiusure giornaliere 6 mesi per tutti i simboli della dashboard
# /api/serie/nomi   — mappa simbolo → nome + alias giornalistici
# ---------------------------------------------------------------------------

_serie_6mesi_cache = {'ts': 0, 'data': None}

def _serie_6m_name(sym, instruments_name):
    return (_SYM_NAME_OVERRIDE.get(sym)
            or (instruments_name if instruments_name else None)
            or sym)

def _serie_6m_currency(sym):
    return _INSTRUMENTS_CURRENCY.get(sym) or 'EUR'

def _riempi_chiusure_vuote(tk, hist, punti, oggi_iso):
    """Riempie con l'ultima chiusura oraria i giorni recenti che Yahoo da' con chiusura vuota
    (ETF europei il 18 e 21/12/2026). hist va chiesto con keepna=True, altrimenti yfinance
    toglie le righe vuote e il buco non si vede. Il buco puo' essere anche in mezzo alla serie.
    Yahoo si chiama una seconda volta solo se ci sono giorni vuoti negli ultimi 10."""
    da = (datetime.date.fromisoformat(oggi_iso) - datetime.timedelta(days=10)).isoformat()
    presenti = {p[0] for p in punti}
    vuoti = {d.date().isoformat() for d in hist.index} - presenti
    vuoti = {d for d in vuoti if da <= d < oggi_iso}
    if not vuoti:
        return punti
    hh = tk.history(period='10d', interval='1h', auto_adjust=False)
    extra = {}
    if hh is not None and not hh.empty and 'Close' in hh.columns:
        for d, row in hh.iterrows():
            ds = d.date().isoformat()
            c = row['Close']
            if ds in vuoti and c == c and c is not None and c > 0:
                extra[ds] = round(float(c), 4)   # resta l'ultima ora del giorno
    return sorted(punti + [[ds, c] for ds, c in extra.items()])


def _handle_serie_6mesi_api():
    import time as _time
    now = _time.time()
    if _serie_6mesi_cache['data'] and now - _serie_6mesi_cache['ts'] < 3600:
        return _serie_6mesi_cache['data']
    # risultato incompleto di meno di 15 minuti fa: si richiedono a Yahoo solo i mancanti
    gia, inizio = {}, now
    if _serie_6mesi_cache.get('parziale') and now - _serie_6mesi_cache['parziale'] < 900:
        inizio = _serie_6mesi_cache['parziale']
        gia = {x['simbolo']: x for x in _serie_6mesi_cache['data']['simboli']}

    import concurrent.futures
    import yfinance as yf

    # Deduplicate preserving dashboard order
    seen = set()
    unique_syms = []
    for sym, cat, name in _AUTO_SYMBOLS:
        if sym not in seen:
            seen.add(sym)
            unique_syms.append((sym, cat, name))

    def _dl(sym_cat_name):
        sym, cat, iname = sym_cat_name
        try:
            tk = yf.Ticker(sym)
            hist = tk.history(period='6mo', auto_adjust=False, keepna=not sym.endswith('=F'))
            if hist is None or hist.empty:
                return None
            close_col = 'Close'
            if close_col not in hist.columns:
                return None
            if not sym.endswith('=F'):
                # ultimo giorno vuoto ma Borsa chiusa: prezzo ufficiale dalla quotazione
                hist, _fonte = _fill_nan_close_from_quote(tk, hist)
            today_iso = datetime.date.today().isoformat()
            punti = []
            for d, row in hist.iterrows():
                date_s = d.date().isoformat() if hasattr(d, 'date') else str(d)[:10]
                c = row[close_col]
                # Futures: skip today's bar (may be intraday, not official settlement)
                if sym.endswith('=F') and date_s >= today_iso:
                    continue
                if c == c and c is not None and c > 0:
                    punti.append([date_s, round(float(c), 4)])
            if not sym.endswith('=F'):
                try:
                    punti = _riempi_chiusure_vuote(tk, hist, punti, today_iso)
                except Exception as e:
                    print(f'[serie/6mesi] {sym} orarie: {e}', flush=True)
            if len(punti) < 5:
                return None
            var_6m = round((punti[-1][1] / punti[0][1] - 1) * 100, 2) if punti[0][1] > 0 else None
            var_1m = round((punti[-1][1] / punti[-22][1] - 1) * 100, 2) if len(punti) >= 22 else var_6m
            return {
                'simbolo': sym,
                'nome':    _serie_6m_name(sym, iname),
                'valuta':  _serie_6m_currency(sym),
                'punti':   punti,
                'var_6m':  var_6m,
                'var_1m':  var_1m,
            }
        except Exception as e:
            print(f'[serie/6mesi] {sym}: {e}', flush=True)
            return None

    results_map = dict(gia)
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        futs = {ex.submit(_dl, t): t[0] for t in unique_syms if t[0] not in results_map}
        for f in concurrent.futures.as_completed(futs):
            r = f.result()
            if r:
                results_map[r['simbolo']] = r

    # Simboli senza risultato (Yahoo ha limitato la richiesta): un giro di ripetizione, piu' piano
    mancano = [t for t in unique_syms if t[0] not in results_map]
    if mancano:
        print(f'[serie/6mesi] riprovo {len(mancano)} simboli mancanti', flush=True)
        time.sleep(5)
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
            for r in ex.map(_dl, mancano):
                if r:
                    results_map[r['simbolo']] = r

    # Restore dashboard order
    ordered = [results_map[s] for s, _, _ in unique_syms if s in results_map]

    out = {
        'generato_il': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'simboli':     ordered,
    }
    # risultato incompleto (>5% mancante): cache di soli 60 secondi
    incompleto = len(ordered) < 0.95 * len(unique_syms)
    _serie_6mesi_cache['ts']   = time.time() - 3540 if incompleto else now
    _serie_6mesi_cache['parziale'] = inizio if incompleto else None
    _serie_6mesi_cache['data'] = out
    return out


_SERIE_NOMI_ALIASES = {
    'FTSEMIB.MI': ['Piazza Affari', 'Ftse Mib', 'borsa italiana', 'MIB', 'borsa di Milano', 'mercato italiano'],
    '^STOXX50E':  ['Euro Stoxx 50', 'Eurostoxx 50', 'eurozona', 'borsa europea', 'azionario europeo'],
    '^STOXX':     ['STOXX 600', 'STOXX Europe 600', 'mercato europeo', 'pan-europeo'],
    '^GDAXI':     ['DAX', 'borsa di Francoforte', 'mercato tedesco', 'Germania'],
    '^FCHI':      ['CAC 40', 'CAC', 'borsa di Parigi', 'mercato francese', 'Francia'],
    '^SSMI':      ['SMI', 'Swiss Market Index', 'borsa svizzera', 'Zurigo'],
    '^FTSE':      ['FTSE 100', 'FTSE', 'borsa di Londra', 'City', 'mercato britannico', 'Gran Bretagna'],
    '^IBEX':      ['IBEX 35', 'IBEX', 'borsa di Madrid', 'mercato spagnolo', 'Spagna'],
    '^BFX':       ['BEL 20', 'borsa di Bruxelles'],
    '^AEX':       ['AEX', 'borsa di Amsterdam', 'Olanda'],
    '^ATX':       ['ATX', 'borsa di Vienna', 'Austria'],
    '^PSI20':     ['PSI 20', 'borsa di Lisbona', 'Portogallo'],
    '^OMXS30':    ['OMX Stockholm', 'borsa svedese', 'Svezia'],
    '^OBX':       ['OBX', 'borsa norvegese', 'Oslo'],
    '^OMXC25':    ['OMX Copenhagen', 'borsa danese'],
    '^GSPC':      ['Wall Street', 'S&P', 'S&P 500', 'Standard & Poor', 'SP500', 'SPX', 'borsa americana', 'mercato americano', 'mercato USA'],
    '^NDX':       ['Nasdaq 100', 'Nasdaq', 'tech americano', 'tecnologici', 'Silicon Valley'],
    '^IXIC':      ['Nasdaq Composite', 'Nasdaq', 'tech americano', 'mercato tecnologico'],
    '^DJI':       ['Dow Jones', 'DJIA', 'Dow Jones Industrial Average', 'trentini', 'Dow'],
    '^RUT':       ['Russell 2000', 'small cap americane', 'piccole capitalizzazioni USA'],
    '^N225':      ['Nikkei', 'Nikkei 225', 'borsa di Tokyo', 'borsa giapponese', 'mercato giapponese', 'Giappone', 'TSE'],
    '^HSI':       ['Hang Seng', 'borsa di Hong Kong', 'Hong Kong'],
    '000001.SS':  ['Shanghai Composite', 'Shanghai', 'borsa di Shanghai', 'mercato cinese', 'Cina'],
    '399001.SZ':  ['Shenzhen', 'borsa di Shenzhen', 'mercato cinese'],
    '^BSESN':     ['Sensex', 'BSE Sensex', 'borsa di Mumbai', 'mercato indiano', 'India'],
    '^NSEI':      ['Nifty 50', 'borsa indiana', 'NSE'],
    '^AXJO':      ['ASX 200', 'borsa australiana', 'Australia'],
    '^TWII':      ['TAIEX', 'borsa di Taiwan', 'Taiwan'],
    '^JKSE':      ['IDX Composite', 'borsa di Jakarta', 'Indonesia'],
    '^BVSP':      ['Ibovespa', 'borsa del Brasile', 'mercato brasiliano', 'Brasile'],
    '^MXX':       ['IPC', 'borsa del Messico', 'mercato messicano', 'Messico'],
    'EEM':        ['mercati emergenti', 'EM', 'emerging markets'],
    '^VIX':       ['VIX', 'paura', 'volatilità', 'indice di paura', 'fear index', 'nervosismo dei mercati'],
    'GC=F':       ['oro', 'gold', 'metallo giallo', 'XAU'],
    'PHAU.AS':    ['oro fisico', 'gold ETC', 'WisdomTree Gold'],
    'SGLD.MI':    ['oro fisico', 'iShares Physical Gold', 'gold ETC'],
    '4GLD.DE':    ['oro fisico', 'Xetra Gold', 'gold ETC'],
    'SI=F':       ['argento', 'silver', 'XAG'],
    'CL=F':       ['petrolio', 'WTI', 'West Texas Intermediate', 'greggio'],
    'BZ=F':       ['petrolio', 'Brent', 'petrolio Brent', 'greggio Brent'],
    'NG=F':       ['gas naturale', 'gas', 'metano', 'gas americano'],
    'HG=F':       ['rame', 'copper', 'metallo rosso'],
    'PL=F':       ['platino', 'platinum'],
    'EURUSD=X':   ['EUR/USD', 'euro dollaro', 'cambio euro', 'euro', 'dollaro'],
    'GBPUSD=X':   ['GBP/USD', 'sterlina dollaro', 'sterlina'],
    'USDJPY=X':   ['USD/JPY', 'dollaro yen', 'yen'],
    'USDCHF=X':   ['USD/CHF', 'dollaro franco', 'franco svizzero'],
    'EURGBP=X':   ['EUR/GBP', 'euro sterlina'],
    'EURCHF=X':   ['EUR/CHF', 'euro franco'],
    '^TNX':       ['Treasury 10 anni', 'T-Note 10', 'rendimento americano', 'tasso USA 10 anni'],
    '^IRX':       ['Treasury 3 mesi', 'tasso a breve USA', 'T-Bill'],
    '^TYX':       ['Treasury 30 anni', 'T-Bond 30', 'tasso lungo USA'],
    '^FVX':       ['Treasury 5 anni', 'T-Note 5'],
    'ENI.MI':     ['Eni', 'ENI', 'Ente Nazionale Idrocarburi', 'cane a sei zampe'],
    'ENEL.MI':    ['Enel', 'ENEL'],
    'ISP.MI':     ['Intesa Sanpaolo', 'Intesa', 'Sanpaolo', 'Ca de Sass'],
    'UCG.MI':     ['UniCredit', 'Unicredit', 'Piazza Cordusio'],
    'STM.MI':     ['STMicroelectronics', 'STM', 'ST Micro', 'STMicro'],
    'RACE.MI':    ['Ferrari', 'RACE', 'Maranello'],
    'TIT.MI':     ['Telecom Italia', 'TIM', 'Tim'],
    'TRN.MI':     ['Terna', 'rete elettrica'],
    'SRG.MI':     ['Snam', 'rete gas'],
    'MB.MI':      ['Mediobanca'],
    'G.MI':       ['Generali', 'Assicurazioni Generali', 'Leone di Trieste'],
    'AMP.MI':     ['Amplifon'],
    'REC.MI':     ['Recordati'],
    'PRY.MI':     ['Prysmian'],
    'STLAM.MI':   ['Stellantis', 'Fiat', 'FCA'],
    'IWDA.AS':    ['MSCI World', 'azionario globale', 'mercato mondiale', 'iShares World'],
    'SWDA.MI':    ['MSCI World', 'azionario globale', 'iShares World'],
    'EUNL.DE':    ['MSCI World', 'azionario globale', 'iShares World'],
    'CSSPX.MI':   ['S&P 500 ETF', 'iShares S&P 500', 'ETF S&P 500'],
    'IUSQ.DE':    ['MSCI ACWI', 'azionario globale'],
    'MEUD.PA':    ['Euro Stoxx 50 ETF', 'Lyxor Euro Stoxx 50'],
    'XEON.DE':    ['EONIA', 'monetario euro'],
    'IBGS.AS':    ['Eurozone Govies', 'obbligazioni governative eurozona'],
    'VAGF.DE':    ['Global Bonds', 'obbligazioni globali Vanguard'],
    'EUNH.DE':    ['Euro Govies', 'obbligazioni europee iShares'],
    'EUN5.DE':    ['EM Bonds', 'obbligazioni mercati emergenti'],
    'IBCH.DE':    ['China Bonds', 'obbligazioni cinesi'],
    'IBTS.AS':    ['Treasury 1-3 anni', 'obbligazioni USA breve'],
    'AGGH.MI':    ['Global Bonds hedged', 'obbligazioni globali hedgiate'],
}

def _handle_serie_nomi_api():
    out = []
    seen = set()
    for sym, cat, iname in _AUTO_SYMBOLS:
        if sym in seen:
            continue
        seen.add(sym)
        nome = _SYM_NAME_OVERRIDE.get(sym) or iname or sym
        aliases = _SERIE_NOMI_ALIASES.get(sym, [])
        out.append({
            'simbolo': sym,
            'nome':    nome,
            'alias':   aliases,
        })
    return {
        'generato_il': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'simboli':     out,
    }


# ── /api/mercato ─────────────────────────────────────────────────────────────
# Exact categories matching dashboard filter buttons — do NOT add SVIZZERA to Europa
_MERCATO_AREA_CATS = {
    'USA':    frozenset({'TITOLI USA'}),
    'Europa': frozenset({'TITOLI EUROPA'}),
    'Italia': frozenset({'TITOLI IT BIG CAP'}),
}
# Total = union of equity-only categories (matches dashboard stock universe)
_MERCATO_TOTAL_CATS = frozenset({'TITOLI USA', 'TITOLI EUROPA', 'TITOLI IT BIG CAP'})

_mercato_cache     = {'data': None, 'ts': 0}
_mercato_cache_lock = threading.Lock()
MERCATO_TTL = 3600  # 1 hour

def _mercato_breadth(sym_metrics_pairs):
    """Aggregate breadth stats from list of (sym, metrics_dict) pairs.
    Denominator is always n (total symbols in group), matching dashboard panel
    which counts symbols without enough history as 'not above', not excluded.
    """
    n = len(sym_metrics_pairs)
    if not n: return None
    # above200/above50: None → treat as False (not above), same as dashboard
    ab200  = sum(1 for _, m in sym_metrics_pairs if m.get('above200') is True)
    ab50   = sum(1 for _, m in sym_metrics_pairs if m.get('above50')  is True)
    abBoth = sum(1 for _, m in sym_metrics_pairs if m.get('above200') is True and m.get('above50') is True)
    rise   = sum(1 for _, m in sym_metrics_pairs if m.get('in_rialzo_week') is True)
    n_wk   = sum(1 for _, m in sym_metrics_pairs if m.get('in_rialzo_week') is not None)
    rise1d = sum(1 for _, m in sym_metrics_pairs if m.get('in_rialzo_1d')   is True)
    n_1d   = sum(1 for _, m in sym_metrics_pairs if m.get('in_rialzo_1d')   is not None)
    nm     = sum(1 for _, m in sym_metrics_pairs if m.get('new_52w_high') is True)
    nm_min = sum(1 for _, m in sym_metrics_pairs if m.get('new_52w_low')  is True)
    pct200  = round(ab200  / n * 100, 1)
    pct50   = round(ab50   / n * 100, 1)
    pctBoth = round(abBoth / n * 100, 1)
    # giudizio mirrors dashboard sentiment (based on pctBoth, same thresholds)
    giudizio = 'trend rialzista' if pctBoth >= 65 else ('fase neutro/mista' if pctBoth >= 45 else 'pressione ribassista')
    # esclusi_per_storia: symbols with no MA history (above200 is None)
    esclusi = [s for s, m in sym_metrics_pairs if m.get('above200') is None or m.get('above50') is None]
    return {
        'n':                       n,
        'titoli_sopra_mm200_pct':  pct200,
        'titoli_sopra_mm50_pct':   pct50,
        'sopra_mm50_e_mm200_pct':  pctBoth,
        'in_rialzo_settimana_pct': round(rise   / n_wk * 100, 1) if n_wk else None,
        'in_rialzo_1d_pct':        round(rise1d / n_1d  * 100, 1) if n_1d else None,
        'nuovi_massimi_52s':       nm,
        'nuovi_minimi_52s':        nm_min,
        'giudizio':                giudizio,
        'esclusi_per_storia':      esclusi,
    }

def _handle_mercato_api():
    with _mercato_cache_lock:
        if _mercato_cache['data'] and (time.time() - _mercato_cache['ts']) < MERCATO_TTL:
            return _mercato_cache['data']

    today = datetime.date.today()
    start = today - datetime.timedelta(days=420)  # ~200 trading days + buffer

    def _safe_float(v):
        try:
            f = float(v)
            return None if f != f else f
        except Exception:
            return None

    # Deduplicate symbols; track category per symbol for area grouping
    sym_cat = {}
    for sym, cat, _name in _AUTO_SYMBOLS:
        if sym not in sym_cat:
            sym_cat[sym] = cat
    all_syms    = list(sym_cat.keys())
    equity_syms = [s for s, c in sym_cat.items() if c in _MERCATO_TOTAL_CATS]

    # Step 1: use existing fetch_ma_batch for above50/above200 (already cached, proven working)
    print(f'[mercato] fetch_ma_batch for {len(all_syms)} symbols…', flush=True)
    ma_data = fetch_ma_batch(all_syms)   # {sym: {above50, above200, cur, ma50, ma200}}

    # Step 2: download only equity symbols (144) for 52w high/low + weekly change
    print(f'[mercato] downloading {len(equity_syms)} equity symbols for 52w/weekly…', flush=True)
    try:
        import pandas as pd
        raw_eq = _yf_download(
            equity_syms, start=str(start),
            end=str(today + datetime.timedelta(days=1)),
            interval='1d', auto_adjust=False,
            group_by='ticker', progress=False, threads=True,
        )
    except Exception as e:
        print(f'[mercato] equity download failed: {e}', flush=True)
        raw_eq = None

    # 52w/weekly extra metrics per equity symbol
    extra = {}
    is_multi_eq = (raw_eq is not None and not raw_eq.empty and
                   isinstance(raw_eq.columns, pd.MultiIndex)) if raw_eq is not None else False
    if raw_eq is not None and not raw_eq.empty:
        for sym in equity_syms:
            try:
                hist = (raw_eq[sym] if is_multi_eq else raw_eq).dropna(subset=['Close'])
                closes = [_safe_float(v) for v in hist['Close'].tolist()]
                closes = [c for c in closes if c is not None]
                if len(closes) < 5:
                    extra[sym] = {}; continue
                cur = closes[-1]
                prev_wk = closes[-6] if len(closes) >= 6 else closes[0]
                yr = closes[-252:] if len(closes) >= 252 else closes
                extra[sym] = {
                    'in_rialzo_week': cur > prev_wk,
                    'in_rialzo_1d':   cur > closes[-2] if len(closes) >= 2 else None,
                    'new_52w_high':   cur >= max(yr),
                    'new_52w_low':    cur <= min(yr),
                }
            except Exception:
                extra[sym] = {}

    # Merge MA data + extra into sym_metrics_map
    sym_metrics_map = {}
    for sym in all_syms:
        ma  = ma_data.get(sym, {})
        ext = extra.get(sym, {})
        sym_metrics_map[sym] = {
            'above200':       ma.get('above200'),
            'above50':        ma.get('above50'),
            'in_rialzo_week': ext.get('in_rialzo_week'),
            'in_rialzo_1d':   ext.get('in_rialzo_1d'),
            'new_52w_high':   ext.get('new_52w_high'),
            'new_52w_low':    ext.get('new_52w_low'),
        }

    # VIX (last 10 trading days for 1-week change)
    vix_level = None; vix_date = None; vix_var1s_punti = None; vix_var1s_pct = None
    try:
        tk_vix = yf.Ticker('^VIX')
        vh = _yf_history(tk_vix, timeout=15, period='10d', interval='1d', auto_adjust=False)
        if not vh.empty:
            vh = vh.dropna(subset=['Close'])
            vix_closes = [(_safe_float(v), str(d.date())) for d, v in zip(vh.index, vh['Close']) if _safe_float(v) is not None]
            if vix_closes:
                vix_level, vix_date = vix_closes[-1]
                vix_prev = vix_closes[-6][0] if len(vix_closes) >= 6 else vix_closes[0][0]
                if vix_prev:
                    vix_var1s_punti = round(vix_level - vix_prev, 2)
                    vix_var1s_pct   = round((vix_level - vix_prev) / vix_prev * 100, 2)
                vix_level = round(vix_level, 2)
    except Exception as e:
        print(f'[mercato] VIX fetch error: {e}', flush=True)

    # Aggregate: total = equity-only (union of USA+Europa+Italia), then per area
    total_pairs = [(s, m) for s, m in sym_metrics_map.items() if sym_cat.get(s) in _MERCATO_TOTAL_CATS]
    breadth_total = _mercato_breadth(total_pairs)
    area_breadth  = {}
    for area, cats in _MERCATO_AREA_CATS.items():
        area_pairs = [(s, m) for s, m in sym_metrics_map.items() if sym_cat.get(s) in cats]
        area_breadth[area] = _mercato_breadth(area_pairs)
    if breadth_total:
        breadth_total['per_area'] = area_breadth

    # Regime (mirrors computeRegimeScore in dashboard — raw score, no localStorage smoothing)
    # Uses all-instruments breadth (not equity-only) to match dashboard global bias
    all_pairs   = list(sym_metrics_map.items())
    breadth_all   = _mercato_breadth(all_pairs)
    pct200_all    = breadth_all.get('titoli_sopra_mm200_pct') if breadth_all else None
    sp_m   = sym_metrics_map.get('^GSPC', {})
    vixPt     = int(vix_level < 18)      if vix_level  is not None else None
    breadthPt = int(pct200_all > 55)     if pct200_all is not None else None
    spPt      = int(sp_m.get('above200') is True) if sp_m.get('above200') is not None else None
    pts = [p for p in [vixPt, breadthPt, spPt] if p is not None]
    score = sum(pts) if pts else None
    _REG_LABELS = ['Avverso', 'Cauto ▼', 'Cauto ▲', 'Favorevole']
    if score is not None:
        regime_txt = (f'{_REG_LABELS[score]} ({score}/3) '
                      f'[VIX {"✓" if vixPt else "✗"} '
                      f'Amp. {"✓" if breadthPt else "✗"} '
                      f'SP500 {"✓" if spPt else "✗"}]')
    else:
        regime_txt = '—'

    result = {
        'data': (vix_date or _ultimo_giorno_borsa(today).isoformat()),   # ultimo giorno di Borsa, mai sabato/domenica
        'vix': {
            'livello':       vix_level,
            'data':          vix_date,
            'var_1s_punti':  vix_var1s_punti,
            'var_1s_pct':    vix_var1s_pct,
        },
        'ampiezza': breadth_total or {},
        'regime':   regime_txt,
    }
    with _mercato_cache_lock:
        _mercato_cache['data'] = result
        _mercato_cache['ts']   = time.time()
    print(f'[mercato] ok — regime={regime_txt}', flush=True)
    return result


# ── /api/titoli/azioni ────────────────────────────────────────────────────────
# Dati completi per le 144 azioni dell'universo (USA/Europa/Italia)
# Metriche: prezzi, variazioni, 52s, MA, rischio, segnali, fondamentali

_AZIONI_SECTOR_MAP = {
    'Technology':              'Tecnologia',
    'Energy':                  'Energia',
    'Financial Services':      'Servizi finanziari',
    'Healthcare':              'Salute',
    'Industrials':             'Industria',
    'Consumer Cyclical':       'Beni voluttuari',
    'Consumer Defensive':      'Beni di prima necessità',
    'Communication Services':  'Comunicazione',
    'Utilities':               'Utility',
    'Real Estate':             'Immobiliare',
    'Basic Materials':         'Materiali',
    'Materials':               'Materiali',
    'Financial':               'Finanza',
    'Diversified':             'Finanza',
}

_AZIONI_INDUSTRY_MAP = {
    'Banks—Diversified': 'Banche', 'Banks—Regional': 'Banche',
    'Insurance—Diversified': 'Assicurazioni', 'Insurance—Life': 'Assicurazioni',
    'Insurance—Property & Casualty': 'Assicurazioni', 'Reinsurance': 'Assicurazioni',
    'Telecom Services': 'Telecomunicazioni', 'Telecommunications Services': 'Telecomunicazioni',
    'Auto Manufacturers': 'Auto', 'Auto Parts': 'Auto',
    'Specialty Chemicals': 'Chimica', 'Chemicals': 'Chimica', 'Agricultural Chemicals': 'Chimica',
    'Beverages—Non-Alcoholic': 'Alimentari e bevande', 'Beverages—Alcoholic': 'Alimentari e bevande',
    'Food Distribution': 'Distribuzione', 'Grocery Stores': 'Distribuzione',
    'Media—Diversified': 'Media', 'Entertainment': 'Media',
    'Residential Construction': 'Costruzioni', 'Engineering & Construction': 'Costruzioni',
    'Personal Products & Services': 'Beni per la persona e la casa',
    'Luxury Goods': 'Beni voluttuari',
    'Travel Services': 'Viaggi e tempo libero', 'Airlines': 'Viaggi e tempo libero',
    'Mining': 'Materie prime',
    'Oil & Gas E&P': 'Energia', 'Oil & Gas Integrated': 'Energia',
    'Medical Devices': 'Salute', 'Diagnostics & Research': 'Salute',
    'Drug Manufacturers—General': 'Salute', 'Biotechnology': 'Salute',
    'Health Care Plans': 'Salute',
    'Capital Markets': 'Servizi finanziari',
    'Investment Banking & Investment Services': 'Servizi finanziari',
    'Asset Management': 'Servizi finanziari', 'Credit Services': 'Servizi finanziari',
    'Software—Application': 'Tecnologia', 'Software—Infrastructure': 'Tecnologia',
    'Semiconductors': 'Tecnologia', 'Semiconductor Equipment & Materials': 'Tecnologia',
    'Information Technology Services': 'Tecnologia',
    'Internet Content & Information': 'Comunicazione',
    'Internet Retail': 'Beni voluttuari',
    'Department Stores': 'Distribuzione', 'Specialty Retail': 'Distribuzione',
    'Discount Stores': 'Distribuzione',
    'Food Processing': 'Alimentari e bevande', 'Packaged Foods': 'Alimentari e bevande',
    'Aerospace & Defense': 'Industria', 'Machinery': 'Industria',
    'Electrical Equipment & Parts': 'Industria',
    'Waste Management': 'Utility',
    'Utilities—Regulated Electric': 'Utility', 'Utilities—Regulated Gas': 'Utility',
    'Utilities—Diversified': 'Utility',
    'Household & Personal Products': 'Beni per la persona e la casa',
}

_AZIONI_BORSA_MAP = {
    '.MI': 'Borsa Italiana', '.PA': 'Euronext Paris', '.DE': 'XETRA',
    '.AS': 'Euronext Amsterdam', '.MC': 'BME Madrid', '.HE': 'Helsinki',
    '.BR': 'Euronext Brussels', '.L': 'London SE',
}

# ISIN statici (fonte: Borsa Italiana, Euronext, Xetra, NYSE/Nasdaq)
_AZIONI_ISIN_MAP = {
    'MMM': 'US88579Y1010', 'ADBE': 'US00724F1012', 'BABA': 'US01609W1027',
    'GOOGL': 'US02079K3059', 'AMZN': 'US0231351067', 'AMD': 'US0079031078',
    'AMGN': 'US0311621009', 'AAPL': 'US0378331005', 'ASML': 'NL0010273215',
    'T': 'US00206R1023', 'BAC': 'US0605051046', 'BRK-B': 'US0846707026',
    'BA': 'US0970231058', 'AVGO': 'US11135F1012', 'CVX': 'US1667641005',
    'C': 'US1729674242', 'KO': 'US1912161007', 'CMCSA': 'US20030N1019',
    'COST': 'US22160K1051', 'LLY': 'US5324571083', 'XOM': 'US30231G1022',
    'GS': 'US38141G1040', 'HD': 'US4370761029', 'INTC': 'US4581401001',
    'QQQ': 'US46090E1038', 'JNJ': 'US4592001014', 'JPM': 'US46625H1005',
    'MA': 'US57636Q1040', 'MCD': 'US5801351017', 'MRK': 'US58933Y1055',
    'META': 'US30303M1027', 'MU': 'US5951121038', 'MSFT': 'US5949181045',
    'MS': 'US6174464486', 'NFLX': 'US64110L1061', 'NVDA': 'US67066G1040',
    'OXY': 'US6745991058', 'PYPL': 'US70450Y1038', 'PEP': 'US7134481081',
    'PFE': 'US7170811035', 'PDD': 'US7223041028', 'PG': 'US7427181091',
    'QCOM': 'US7475251036', 'CRM': 'US79466L3024', 'SHOP': 'CA82509L1076',
    'GLD': 'US78463V1070', 'TSM': 'US8740391003', 'TSLA': 'US88160R1014',
    'TXN': 'US8825081040', 'UNH': 'US91324P1021', 'VZ': 'US92343V1044',
    'V': 'US92826C8394', 'WMT': 'US9311421039', 'DIS': 'US2546871060',
    'WFC': 'US9497461015',
    'NOKIA.HE': 'FI0009000681', 'IBE.MC': 'ES0144580Y14', 'ENGI.PA': 'FR0010208488',
    'TTE.PA': 'FR0000120271', 'AD.AS': 'NL0011794037', 'BAS.DE': 'DE000BASF111',
    'DTE.DE': 'DE0005557508', 'DG.PA': 'FR0000125486', 'LIN.DE': 'IE000S9YS762',
    'ABI.BR': 'BE0974293251', 'DB1.DE': 'DE0005810055', 'AI.PA': 'FR0000120073',
    'BNP.PA': 'FR0000131104', 'MUV2.DE': 'DE0008430026', 'SU.PA': 'FR0000121972',
    'UNA.AS': 'GB00B10RZP78', 'CS.PA': 'FR0000120628', 'BAYN.DE': 'DE000BAY0017',
    'DHL.DE': 'DE0005552004', 'INGA.AS': 'NL0011821202', 'SAN.MC': 'ES0113900J37',
    'PHIA.AS': 'NL0000009538', 'ALV.DE': 'DE0008404005', 'BN.PA': 'FR0000120644',
    'SAF.PA': 'FR0000073272', 'ITX.MC': 'ES0148396007', 'SAN.PA': 'FR0000120578',
    'KNEBV.HE': 'FI0009013403', 'OR.PA': 'FR0000120321', 'VNA.DE': 'DE000A1ML7J1',
    'KER.PA': 'FR0000121485', 'LHA.DE': 'DE0008232125', 'BMW.DE': 'DE0005190003',
    'SIE.DE': 'DE0007236101', 'MBG.DE': 'DE0007100000', 'VOW3.DE': 'DE0007664039',
    'ADS.DE': 'DE000A1EWWW0', 'MC.PA': 'FR0000121014', 'AMS.MC': 'ES0109067019',
    'TUI1.DE': 'DE000TUAG505', 'AF.PA': 'FR0000031122', 'AIR.PA': 'NL0000235190',
    'PRX.AS': 'NL0013654783', 'SAP.DE': 'DE0007164600', 'RI.PA': 'FR0000120693',
    'ADYEN.AS': 'NL0012969182', 'VIV.PA': 'FR0000127771', 'DHER.DE': 'DE000A2E4K43',
    'EL.PA': 'FR0000121667',
    'ASML': 'USN070592100',
    'A2A.MI': 'IT0001233417', 'AMP.MI': 'IT0004056880', 'AZM.MI': 'IT0003261697',
    'BAMI.MI': 'IT0005218380', 'BMED.MI': 'IT0004776628', 'BMPS.MI': 'IT0005508921',
    'BPE.MI': 'IT0000066123', 'BC.MI': 'IT0004764699', 'BZU.MI': 'IT0001347308',
    'CPR.MI': 'NL0015435975', 'DIA.MI': 'IT0003492391', 'ENEL.MI': 'IT0003128367',
    'ENI.MI': 'IT0003132476', 'RACE.MI': 'NL0011585146', 'FBK.MI': 'IT0000072170',
    'G.MI': 'IT0000062072', 'HER.MI': 'IT0001250932', 'IP.MI': 'IT0001078911',
    'ISP.MI': 'IT0000072618', 'INW.MI': 'IT0005090300', 'IG.MI': 'IT0005211237',
    'IVG.MI': 'NL0015000LU4', 'LDO.MI': 'IT0003856405', 'MB.MI': 'IT0000062957',
    'MONC.MI': 'IT0004965148', 'NEXI.MI': 'IT0005366767', 'PIRC.MI': 'IT0005278236',
    'PST.MI': 'IT0003796171', 'PRY.MI': 'IT0004176001', 'REC.MI': 'IT0003828271',
    'SPM.MI': 'IT0005495657', 'SRG.MI': 'IT0003153415', 'STLAM.MI': 'NL00150001Q9',
    'STM': 'NL0000226223', 'TIT.MI': 'IT0003497168', 'TEN.MI': 'LU0156801721',
    'TRN.MI': 'IT0003242622', 'UCG.MI': 'IT0005239360', 'UNI.MI': 'IT0004810054',
}

_AZIONI_ETF_SYMS = {'QQQ', 'GLD'}

_AZIONI_SECTOR_OVERRIDES = {
    'LIN.DE': 'Materiali',
    'QQQ': 'ETF Nasdaq 100',
    'GLD': 'ETF oro',
}


def _azioni_isin_valid(isin: str) -> bool:
    """Verifica la cifra di controllo ISIN con l'algoritmo Luhn standard."""
    if not isin or len(isin) != 12:
        return False
    digits = ''
    for c in isin.upper():
        if c.isdigit():
            digits += c
        elif c.isalpha():
            digits += str(ord(c) - ord('A') + 10)
        else:
            return False
    total, parity = 0, len(digits) % 2
    for i, d in enumerate(digits):
        n = int(d)
        if i % 2 == parity:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return total % 10 == 0


_AZIONI_FX_SYM = {
    'USD': 'EURUSD=X', 'GBP': 'EURGBP=X', 'CHF': 'EURCHF=X',
    'SEK': 'EURSEK=X', 'NOK': 'EURNOK=X', 'DKK': 'EURDKK=X',
}

_azioni_cache      = {'data': None, 'ts': 0}
_azioni_cache_lock = threading.Lock()
AZIONI_TTL         = 4 * 3600   # 4 hours


def _azioni_map_sector(sector, industry):
    if industry and industry in _AZIONI_INDUSTRY_MAP:
        return _AZIONI_INDUSTRY_MAP[industry]
    if sector and sector in _AZIONI_SECTOR_MAP:
        return _AZIONI_SECTOR_MAP[sector]
    if sector:
        for k, v in _AZIONI_SECTOR_MAP.items():
            if k.lower() in sector.lower():
                return v
    return sector


def _azioni_safe(v, digits=2):
    if v is None:
        return None
    try:
        f = float(v)
        return None if (math.isnan(f) or math.isinf(f)) else round(f, digits)
    except Exception:
        return None


def _compute_titoli_azioni():
    with _azioni_cache_lock:
        if _azioni_cache['data'] and (time.time() - _azioni_cache['ts']) < AZIONI_TTL:
            return _azioni_cache['data']

    import pandas as pd
    import concurrent.futures

    today   = datetime.date.today()
    area_map = {
        'TITOLI USA': 'USA', 'TITOLI EUROPA': 'Europa', 'TITOLI IT BIG CAP': 'Italia',
    }
    stock_cats = frozenset(area_map.keys())

    # Stocks: (sym, cat, name) filtered to 3 stock categories
    stocks = [(s, c, n) for s, c, n in _AUTO_SYMBOLS if c in stock_cats]
    all_syms = [s for s, c, n in stocks]

    # ── Segnali from in-memory store ──
    with _signals_lock:
        segnali_list = _signals_store.get('segnali', [])
        ref_date_str = _signals_store.get('aggiornato_al', '')
    if ref_date_str:
        try:
            today = datetime.date.fromisoformat(ref_date_str[:10])
        except Exception:
            pass
    segnali_map = {s['simbolo']: s for s in segnali_list}

    # Key dates
    def _last_friday(d):
        while d.weekday() != 4:
            d -= datetime.timedelta(days=1)
        return d

    def _months_ago(d, n):
        y, m = d.year, d.month - n
        while m <= 0:
            m += 12; y -= 1
        day = min(d.day, [31,28+(y%4==0),31,30,31,30,31,31,30,31,30,31][m-1])
        return datetime.date(y, m, day)

    last_fri_prev  = _last_friday(today - datetime.timedelta(days=1))
    prev_month_end = (today.replace(day=1) - datetime.timedelta(days=1))
    three_m_ago    = _months_ago(today, 3)
    ytd_start      = datetime.date(today.year - 1, 12, 31)
    twelve_m_ago   = _months_ago(today, 12)

    # ── Download price history ──
    start_hist = str(twelve_m_ago - datetime.timedelta(days=300))
    end_hist   = str(today + datetime.timedelta(days=1))
    print(f'[titoli/azioni] download {len(all_syms)} simboli {start_hist}→{end_hist}…', flush=True)

    hist_data = None
    for attempt in range(3):
        try:
            raw = _yf_download(
                all_syms, start=start_hist, end=end_hist,
                interval='1d', auto_adjust=False,
                group_by='ticker', threads=True, progress=False,
            )
            if raw is not None and not raw.empty:
                hist_data = raw; break
        except Exception as e:
            print(f'  [titoli/azioni] attempt {attempt+1}: {e}', flush=True)
            time.sleep(5)
    if hist_data is None:
        return {'error': 'Download prezzi fallito'}

    is_multi = isinstance(hist_data.columns, pd.MultiIndex)
    print(f'  [titoli/azioni] prezzi OK {hist_data.shape}', flush=True)

    def _get_close(sym):
        try:
            if is_multi:
                col = (sym, 'Close')
                if col in hist_data.columns:
                    return hist_data[col].dropna()
                col2 = ('Close', sym)
                if col2 in hist_data.columns:
                    return hist_data[col2].dropna()
            elif 'Close' in hist_data.columns:
                return hist_data['Close'].dropna()
        except Exception:
            pass
        return None

    def _pop(series, date_obj, is_gbp=False):
        if series is None or series.empty:
            return None, None
        idx  = series.index.normalize()
        mask = idx <= pd.Timestamp(date_obj)
        if not mask.any():
            return None, None
        sub = series[mask]
        p   = float(sub.iloc[-1])
        if is_gbp:
            p /= 100
        return p, sub.index[-1].date()

    # ── FX rates (batch) ──
    fx_series = {}
    try:
        fx_raw = _yf_download(
            list(_AZIONI_FX_SYM.values()),
            start=str(ytd_start), end=end_hist,
            interval='1d', auto_adjust=False, progress=False,
        )
        if fx_raw is not None and not fx_raw.empty:
            is_fx_multi = isinstance(fx_raw.columns, pd.MultiIndex)
            for fsym in _AZIONI_FX_SYM.values():
                try:
                    if is_fx_multi:
                        col = (fsym, 'Close') if (fsym, 'Close') in fx_raw.columns else ('Close', fsym)
                        s = fx_raw[col].dropna()
                    else:
                        s = fx_raw['Close'].dropna()
                    fx_series[fsym] = s
                except Exception:
                    pass
    except Exception as e:
        print(f'  [titoli/azioni] FX error: {e}', flush=True)

    def _fx(fsym, date_obj):
        s = fx_series.get(fsym)
        if s is None or s.empty:
            return None
        mask = s.index.normalize() <= pd.Timestamp(date_obj)
        return float(s[mask].iloc[-1]) if mask.any() else None

    # ── Fundamentals (parallel) ──
    print(f'  [titoli/azioni] fondamentali {len(all_syms)} simboli…', flush=True)
    fund_data = {}

    def _one_info(sym):
        # fetch_fundamentals ha già la sua cache
        return sym, fetch_fundamentals(sym)

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for sym, info in ex.map(_one_info, all_syms):
            fund_data[sym] = info if isinstance(info, dict) and 'error' not in info else {}

    print(f'  [titoli/azioni] fondamentali OK', flush=True)

    # ── Pre-identify NaN closes (Yahoo Finance EU lag) → fast_info fallback ──
    nan_close_svr = {}
    for sym, cat, name_it in stocks:
        col = (sym, 'Close') if is_multi else 'Close'
        if is_multi and col not in hist_data.columns:
            col = ('Close', sym)
        try:
            if col in hist_data.columns:
                s = hist_data[col]
                if not s.empty:
                    last_dt = s.index[-1].date()
                    if pd.isna(s.iloc[-1]):
                        nan_close_svr[sym] = last_dt
        except Exception:
            pass

    fi_cache_svr = {}
    if nan_close_svr:
        def _fi_svr(sym):
            try:
                return sym, float(yf.Ticker(sym).fast_info.last_price)
            except Exception:
                return sym, None
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            for sym, price in ex.map(_fi_svr, nan_close_svr.keys()):
                if price and not math.isnan(price) and price > 0:
                    fi_cache_svr[sym] = price
        print(f'  [titoli/azioni] fast_info EU: {len(fi_cache_svr)}/{len(nan_close_svr)}', flush=True)

    _SRV_PRICE_FIELDS = [
        'chiusura', 'data', 'var_1g', 'var_1s', 'var_1m', 'var_3m', 'var_ytd', 'var_12m',
        'var_ytd_eur', 'max_52s', 'data_max_52s', 'min_52s', 'data_min_52s', 'dist_max_52s',
        'mm50', 'mm200', 'dist_mm50', 'dist_mm200', 'incrocio', 'data_incrocio',
        'volatilita_3m', 'calo_max_12m', 'data_inizio_calo', 'data_fine_calo',
    ]

    # ── Build output ──
    titoli_out = []
    mancanti_out = []

    for sym, cat, name_it in stocks:
        area = area_map[cat]
        info = fund_data.get(sym) or {}
        seg  = segnali_map.get(sym, {})

        # Borsa & currency
        suffix = next((s for s in _AZIONI_BORSA_MAP if sym.endswith(s)), '')
        borsa_name = _AZIONI_BORSA_MAP.get(suffix, 'NYSE/NASDAQ' if area == 'USA' else 'Borsa Europea')

        currency = info.get('currency') or info.get('financialCurrency')
        if not currency:
            if suffix in ('.MI', '.PA', '.DE', '.AS', '.MC', '.BR', '.HE'):
                currency = 'EUR'
            elif suffix == '.L':
                currency = 'GBp'
            elif area == 'USA':
                currency = 'USD'
            else:
                currency = 'EUR'
        is_gbp_p = (currency == 'GBp')
        if is_gbp_p:
            currency = 'GBP'

        cs = _get_close(sym)
        p_now, d_now = _pop(cs, today, is_gbp_p)

        # fast_info fallback: NaN close (Yahoo Finance EU lag)
        if sym in fi_cache_svr:
            fi_price = fi_cache_svr[sym]
            fi_date  = nan_close_svr[sym]
            if fi_date > (d_now or datetime.date.min):
                p_now = round(fi_price / 100.0, 4) if is_gbp_p else fi_price
                d_now = fi_date

        if p_now is None and seg.get('prezzo'):
            p_now = float(seg['prezzo'])
            d_now = datetime.date.fromisoformat(seg.get('data_prezzo','')[:10]) if seg.get('data_prezzo') else today

        if p_now is None:
            mancanti_out.append({'simbolo': sym, 'motivo': 'nessun dato prezzi'})
            continue

        # Previous trading day
        p_prev = None
        if cs is not None and not cs.empty:
            cs_b = cs[cs.index.normalize() < pd.Timestamp(d_now)]
            if not cs_b.empty:
                p_prev = float(cs_b.iloc[-1])
                if is_gbp_p:
                    p_prev /= 100

        p_1s, _  = _pop(cs, last_fri_prev, is_gbp_p)
        p_1m, _  = _pop(cs, prev_month_end, is_gbp_p)
        p_3m, _  = _pop(cs, three_m_ago, is_gbp_p)
        p_ytd, _ = _pop(cs, ytd_start, is_gbp_p)
        p_12m, _ = _pop(cs, twelve_m_ago, is_gbp_p)

        def _pct(a, b):
            if a is None or b is None or b == 0:
                return None
            return round((a / b - 1) * 100, 2)

        var_1g   = _pct(p_now, p_prev)
        var_1s   = _pct(p_now, p_1s)   or seg.get('var_1s')
        var_1m   = _pct(p_now, p_1m)   or seg.get('var_1m')
        var_3m   = _pct(p_now, p_3m)   or seg.get('var_3m')
        var_ytd  = _pct(p_now, p_ytd)
        var_12m  = _pct(p_now, p_12m)

        # var_ytd_eur
        var_ytd_eur = None
        if currency != 'EUR' and p_ytd is not None:
            fsym = _AZIONI_FX_SYM.get(currency)
            if fsym:
                fx_now = _fx(fsym, today)
                fx_ytd = _fx(fsym, ytd_start)
                if fx_now and fx_ytd and fx_ytd != 0 and fx_now != 0:
                    p_eur_now = p_now  / fx_now
                    p_eur_ytd = p_ytd  / fx_ytd
                    if p_eur_ytd != 0:
                        var_ytd_eur = round((p_eur_now / p_eur_ytd - 1) * 100, 2)

        # 52-week high/low
        max_52v = min_52v = max_52d = min_52d = dist_max_52 = None
        if cs is not None and not cs.empty:
            w52 = cs[(cs.index.normalize() >= pd.Timestamp(today - datetime.timedelta(days=365))) &
                     (cs.index.normalize() <= pd.Timestamp(today))]
            if is_gbp_p:
                w52 = w52 / 100
            if not w52.empty:
                max_52v = float(w52.max()); min_52v = float(w52.min())
                max_52d = w52.idxmax().date(); min_52d = w52.idxmin().date()
                if max_52v:
                    dist_max_52 = round((p_now / max_52v - 1) * 100, 2)
            if max_52v is None:
                max_52v = info.get('fiftyTwoWeekHigh')
                min_52v = info.get('fiftyTwoWeekLow')

        # Moving averages
        mm50 = mm200 = dist_mm50 = dist_mm200v = None
        incrocio = incrocio_data = None
        if cs is not None and not cs.empty:
            cs_to = cs[cs.index.normalize() <= pd.Timestamp(today)]
            if is_gbp_p:
                cs_to = cs_to / 100
            if len(cs_to) >= 50:
                mm50 = round(float(cs_to.iloc[-50:].mean()), 4)
                dist_mm50 = round((p_now / mm50 - 1) * 100, 2) if mm50 else None
            if len(cs_to) >= 200:
                mm200 = round(float(cs_to.iloc[-200:].mean()), 4)
                dist_mm200v = round((p_now / mm200 - 1) * 100, 2) if mm200 else None
                # Crossover detection
                ma50s  = cs_to.rolling(50).mean()
                ma200s = cs_to.rolling(200).mean()
                diff   = ma50s - ma200s
                for j in range(len(diff) - 1, 0, -1):
                    dj = float(diff.iloc[j]); dj1 = float(diff.iloc[j - 1])
                    if not (math.isnan(dj) or math.isnan(dj1)) and dj1 * dj < 0:
                        incrocio      = 'rialzista' if dj > 0 else 'ribassista'
                        incrocio_data = str(diff.index[j].date())
                        break
                # Fallback: se non trovato incrocio nella storia ma entrambe le MA esistono
                if incrocio is None and mm50 is not None and mm200 is not None:
                    valid = diff.dropna()
                    if not valid.empty:
                        last_d = float(valid.iloc[-1])
                        incrocio      = 'rialzista' if last_d > 0 else 'ribassista'
                        first_date    = str(cs_to.index[0].date())
                        incrocio_data = f'prima del {first_date}'
        if dist_mm200v is None and seg.get('dist_mm200') is not None:
            dist_mm200v = seg['dist_mm200']

        # Volatility 3m
        vol_3m = None
        if cs is not None and not cs.empty:
            cs_v = cs[cs.index.normalize() <= pd.Timestamp(today)]
            if len(cs_v) >= 64:
                rets = cs_v.iloc[-64:].pct_change().dropna()
                if len(rets) >= 10:
                    vol_3m = round(float(rets.std()) * math.sqrt(252) * 100, 2)

        # Max drawdown 12m
        calo_max = data_ini = data_fin = None
        if cs is not None and not cs.empty:
            cs_12 = cs[(cs.index.normalize() >= pd.Timestamp(twelve_m_ago)) &
                       (cs.index.normalize() <= pd.Timestamp(today))]
            if is_gbp_p:
                cs_12 = cs_12 / 100
            if len(cs_12) > 1:
                roll_mx = cs_12.cummax()
                dd = (cs_12 - roll_mx) / roll_mx
                min_dd = float(dd.min())
                if min_dd < -0.001:
                    calo_max = round(min_dd * 100, 2)
                    trough   = dd.idxmin()
                    peak     = cs_12[:trough].idxmax()
                    data_ini = str(peak.date()); data_fin = str(trough.date())

        # Segnale
        segnale     = seg.get('segnale', 'NEUTRO')
        segnale_dal = seg.get('segnale_dal') or seg.get('data_segnale')
        trend_txt   = seg.get('trend')
        forza       = seg.get('forza')

        # Fundamentals
        cap_mld = pe_st = pe_fw = div_yield = beta_v = isin = sector_it = None
        if info:
            mc = info.get('marketCap')
            if mc:
                cap_mld = round(mc / 1e9, 2)
            pe_v = info.get('trailingPE')
            pe_st = None if (pe_v is None or pe_v < 0) else _azioni_safe(pe_v, 1)
            pf_v = info.get('forwardPE')
            pe_fw = None if (pf_v is None or pf_v < 0) else _azioni_safe(pf_v, 1)
            dy = info.get('dividendYield')  # already in % (e.g. 4.77 = 4.77%)
            if dy is None or dy == 0:
                dy_raw = info.get('trailingAnnualDividendYield')  # decimal
                div_yield = round(dy_raw * 100, 2) if dy_raw else None
            elif dy > 15:
                div_yield = None
            else:
                div_yield = round(float(dy), 2)
            beta_raw = info.get('beta')
            if beta_raw is not None:
                beta_v = _azioni_safe(beta_raw, 2)
            sector_it = _azioni_map_sector(info.get('sector'), info.get('industry'))
            isin = info.get('isin')

        isin      = _AZIONI_ISIN_MAP.get(sym, isin)
        if isin and not _azioni_isin_valid(isin):
            print(f'[azioni] WARN ISIN check digit errato {sym}: {isin}', flush=True)
            isin = None
        sector_it = _AZIONI_SECTOR_OVERRIDES.get(sym, sector_it)
        tipo      = 'ETF' if sym in _AZIONI_ETF_SYMS else 'azione'

        titoli_out.append({
            'simbolo': sym, 'nome': name_it, 'isin': isin,
            'area': area, 'borsa': borsa_name, 'valuta': currency,
            'tipo': tipo, 'settore': sector_it,
            'chiusura': _azioni_safe(p_now, 4), 'data': str(d_now) if d_now else None,
            'var_1g': _azioni_safe(var_1g), 'var_1s': _azioni_safe(var_1s),
            'var_1m': _azioni_safe(var_1m), 'var_3m': _azioni_safe(var_3m),
            'var_ytd': _azioni_safe(var_ytd), 'var_12m': _azioni_safe(var_12m),
            'var_ytd_eur': _azioni_safe(var_ytd_eur) if currency != 'EUR' else None,
            'max_52s': _azioni_safe(max_52v, 4), 'data_max_52s': str(max_52d) if max_52d else None,
            'min_52s': _azioni_safe(min_52v, 4), 'data_min_52s': str(min_52d) if min_52d else None,
            'dist_max_52s': _azioni_safe(dist_max_52),
            'mm50': mm50, 'mm200': mm200,
            'dist_mm50': _azioni_safe(dist_mm50), 'dist_mm200': _azioni_safe(dist_mm200v),
            'incrocio': incrocio, 'data_incrocio': incrocio_data,
            'volatilita_3m': _azioni_safe(vol_3m),
            'calo_max_12m': _azioni_safe(calo_max),
            'data_inizio_calo': data_ini, 'data_fine_calo': data_fin,
            'segnale': segnale, 'segnale_dal': segnale_dal,
            'trend': trend_txt, 'forza': forza,
            'data_fondamentali': str(today),
            'capitalizzazione': cap_mld,
            'pe_storico': pe_st, 'pe_atteso': pe_fw,
            'rendimento_dividendo': div_yield, 'beta': beta_v,
        })

    # Never go back: passed via cached data from previous successful run
    # (the workflow salva-azioni.yml checks dati_al doesn't regress)

    # Build result
    now = datetime.datetime.utcnow()
    off_h = 2 if 3 < now.month < 10 else 1
    now_local = now + datetime.timedelta(hours=off_h)
    generato_il = now_local.strftime('%Y-%m-%dT%H:%M:%S') + f'+0{off_h}:00'
    dates_al = [t['data'] for t in titoli_out if t.get('data')]
    dati_al  = max(dates_al) if dates_al else str(today)

    result = {
        'generato_il': generato_il,
        'dati_al':     dati_al,
        'n':           len(titoli_out),
        'mancanti':    mancanti_out,
        'titoli':      titoli_out,
    }
    with _azioni_cache_lock:
        _azioni_cache['data'] = result
        _azioni_cache['ts']   = time.time()
    print(f'[titoli/azioni] ok — {len(titoli_out)} titoli, {len(mancanti_out)} mancanti', flush=True)
    return result


# ── /api/titoli/dividendi ────────────────────────────────────────────────────
import math as _math

_dividendi_cache      = {'data': None, 'ts': 0}
_dividendi_cache_lock = threading.Lock()
DIVIDENDI_TTL = 3600

def _safe_div(v, digits=4):
    try:
        return round(float(v), digits) if v is not None and not (isinstance(v, float) and _math.isnan(v)) else None
    except Exception:
        return None

_DIV_EU_IT = {'MI','PA','DE','AS','BR','HE','MC','CO','OL','ST','LS','LN'}

# Force biannual frequency for tickers where yfinance shows 3 payments
# but the main cycle is saldo/acconto biannual
_DIV_FREQ_OVERRIDES = {
    'INGA.AS': 2,
}

# Officially announced next dividends not yet reflected in yfinance
_DIV_ANNOUNCED = {
    'ENI.MI': {
        'stacco': '2027-03-22', 'pagamento': '2027-04-19',
        'lordo': 0.28, 'tipo': 'ordinario',
        'stato': 'annunciato', 'importo_da_deliberare': False,
        'fonte': 'eni-calendar',
    },
}

def _div_suffix(sym):
    return sym.rsplit('.', 1)[-1] if '.' in sym else ''

def _div_is_eu_it(sym):
    return _div_suffix(sym) in _DIV_EU_IT

def _div_tipo_by_month(month, freq, sym):
    if _div_is_eu_it(sym) and abs(round(freq) - 2) == 0:
        # months 4-7: saldo (covers May/Jun banks AND July utilities)
        # months 1-3, 8-12: acconto
        return 'saldo' if 4 <= month <= 7 else 'acconto'
    return 'ordinario'

def _div_classify(hist, freq, sym):
    # Timing-based straordinario using last-8 median + 60-day hard cap
    tipos = []
    if not hist:
        return tipos
    recent8 = hist[-min(len(hist), 8):]
    if len(recent8) >= 2:
        rg = [(recent8[i][0] - recent8[i-1][0]).days for i in range(1, len(recent8))]
        normal = [g for g in rg if g <= 400]
        med_gap = sorted(normal)[len(normal)//2] if normal else sorted(rg)[len(rg)//2]
    else:
        med_gap = max(1, round(365 / freq))
    for i, (d, v) in enumerate(hist):
        if i == 0:
            tipos.append(_div_tipo_by_month(d.month, freq, sym))
        else:
            gap = (d - hist[i-1][0]).days
            if med_gap > 20 and gap < med_gap * 0.5 and gap < 60:
                tipos.append('straordinario')
            else:
                tipos.append(_div_tipo_by_month(d.month, freq, sym))
    return tipos

def _div_project_yoy(hist_nonextr, today, sym, freq):
    """
    Hybrid YoY projection:
    A. Backward ref (target = last_d + cycle - 365): project ref_d + 365.
       If in the future → use it (correct for LVMH, ISP, UCG etc.)
    B. Forward iteration if A lands in the past (MB.MI: last=saldo Apr,
       next acconto Oct already past → skip to next saldo Apr 2027).
    C. Quarterly payers: use last paid amount, not year-ago reference.
    """
    if not hist_nonextr:
        return None
    cycle_days = max(14, round(365 / max(1, freq)))
    last_d = hist_nonextr[-1][0]

    def _find_ref(target):
        best, best_diff = None, 56
        for d, v in hist_nonextr:
            diff = abs((d - target).days)
            if diff < best_diff:
                best_diff, best = diff, (d, v)
        return best

    def _adj_dow(d, ref_d):
        delta = (ref_d.weekday() - d.weekday()) % 7
        if delta > 3:
            delta -= 7
        return d + datetime.timedelta(days=delta)

    # Branch A: backward ref
    ref_a = _find_ref(last_d + datetime.timedelta(days=cycle_days - 365)) or hist_nonextr[-1]
    ref_d_a, ref_v = ref_a
    next_d = _adj_dow(ref_d_a + datetime.timedelta(days=365), ref_d_a)

    # Branch B: forward iteration if A is in the past
    if next_d <= today:
        candidate = last_d + datetime.timedelta(days=cycle_days)
        for _ in range(4):
            if candidate > today:
                break
            candidate += datetime.timedelta(days=cycle_days)
        if candidate <= today:
            return None
        ref_b = _find_ref(candidate - datetime.timedelta(days=365)) or hist_nonextr[-1]
        ref_d_b, ref_v = ref_b
        next_d = _adj_dow(candidate, ref_d_b)
        if next_d <= today:
            next_d += datetime.timedelta(days=cycle_days)

    if next_d <= today:
        return None

    # Quarterly: importo = last paid (increases carry forward, not year-ago)
    if round(freq) >= 4:
        ref_v = hist_nonextr[-1][1]

    suffix = _div_suffix(sym)
    pay_offset = 28 if suffix in ('MI','PA','DE','AS','MC','L','BR','HE') else 14
    tipo = _div_tipo_by_month(next_d.month, freq, sym)
    return {
        'stacco': str(next_d),
        'pagamento': str(next_d + datetime.timedelta(days=pay_offset)),
        'lordo': ref_v,
        'tipo': tipo,
        'stato': 'stimato',
        'importo_da_deliberare': True,
        'fonte': 'proiezione-yoy',
    }

def _fetch_one_dividend(sym, nome, isin, valuta, chiusura_eur):
    today = datetime.date.today()
    cutoff = today - datetime.timedelta(days=365)
    today_str = str(today)
    try:
        tk  = yf.Ticker(sym)
        inf = tk.info or {}
        raw = tk.dividends
        pence = sym.endswith('.L') and valuta in ('GBp', 'GBP')
        scale = 0.01 if pence else 1.0

        hist = []
        if raw is not None and not raw.empty:
            for ts, v in raw.items():
                d = ts.date() if hasattr(ts, 'date') else datetime.date.fromisoformat(str(ts)[:10])
                a = _safe_div(v * scale)
                if a and a >= 0.01:  # filter scrip/stock-alternative micro-dividends
                    hist.append((d, a))
        hist.sort(key=lambda x: x[0])

        # Frequency from recent gaps (20-300 days), excluding old-history bias
        if sym in _DIV_FREQ_OVERRIDES:
            freq = _DIV_FREQ_OVERRIDES[sym]
        else:
            recent9 = hist[-min(len(hist), 9):]
            if len(recent9) >= 3:
                rg = [(recent9[i][0]-recent9[i-1][0]).days for i in range(1, len(recent9))]
                normal_rg = [g for g in rg if 20 < g <= 300]
                if not normal_rg:
                    normal_rg = [g for g in rg if g > 10] or rg
                avg_gap = sum(normal_rg) / len(normal_rg)
            elif len(recent9) >= 2:
                avg_gap = (recent9[-1][0] - recent9[0][0]).days / (len(recent9)-1)
            else:
                avg_gap = 365
            freq = max(1, round(365/avg_gap)) if avg_gap > 0 else 1

        # Classify tipos (timing-based)
        tipos = _div_classify(hist, freq, sym)
        hist_typed = list(zip([t for _, t in [(d,v) for d,v in hist]], tipos)) if tipos else []
        hist_typed = [(d, v, t) for (d, v), t in zip(hist, tipos)]

        last_12m = [(d, v, t) for d, v, t in hist_typed if d >= cutoff]
        total_12m = _safe_div(sum(v for _, v, _ in last_12m))
        ord_12m   = _safe_div(sum(v for _, v, t in last_12m if t != 'straordinario'))
        rend_12m  = _safe_div(total_12m / chiusura_eur * 100, 2) if chiusura_eur and total_12m else None
        rend_ord  = _safe_div(ord_12m / chiusura_eur * 100, 2) if chiusura_eur and ord_12m else rend_12m

        ultimi = [{'data': str(d), 'lordo': v, 'tipo': t} for d, v, t in last_12m]

        # prossimo: use yfinance exDividendDate if future
        ex_ts = inf.get('exDividendDate')
        ex_date = None
        if ex_ts:
            try:
                ex_date = datetime.date.fromtimestamp(ex_ts)
            except Exception:
                pass

        prossimo = None
        suffix = _div_suffix(sym)
        pay_offset = 28 if suffix in ('MI','PA','DE','AS','MC','L','BR','HE') else 14

        # Check for officially announced next dividend (overrides yfinance)
        if sym in _DIV_ANNOUNCED:
            ann = _DIV_ANNOUNCED[sym]
            if ann['stacco'] > today_str:
                prossimo = dict(ann)

        if prossimo is None and ex_date and ex_date > today:
            last_div_v = inf.get('lastDividendValue')
            next_a = _safe_div(float(last_div_v) * scale) if last_div_v else (hist[-1][1] if hist else None)
            days_ahead = (ex_date - today).days
            stato = 'annunciato' if days_ahead <= 90 else 'stimato'
            tipo_p = _div_tipo_by_month(ex_date.month, freq, sym)
            prossimo = {
                'stacco': str(ex_date),
                'pagamento': str(ex_date + datetime.timedelta(days=pay_offset)),
                'lordo': next_a, 'tipo': tipo_p,
                'stato': stato, 'importo_da_deliberare': False, 'fonte': 'yfinance',
            }
        elif prossimo is None and hist:
            hist_nonextr = [(d, v) for d, v, t in hist_typed if t != 'straordinario']
            prossimo = _div_project_yoy(hist_nonextr, today, sym, freq)

        if prossimo and prossimo.get('stacco') and prossimo['stacco'] <= today_str:
            prossimo = None

        return {'simbolo': sym, 'nome': nome, 'isin': isin, 'valuta': valuta,
                'prossimo': prossimo, 'ultimi': ultimi,
                'totale_12m': total_12m, 'rendimento_12m': rend_12m,
                'rendimento_ordinario_12m': rend_ord}
    except Exception as e:
        print(f'[dividendi] ERRORE {sym}: {e}', flush=True)
        return {'simbolo': sym, 'nome': nome, 'isin': isin, 'valuta': valuta,
                'prossimo': None, 'ultimi': [], 'totale_12m': None,
                'rendimento_12m': None, 'rendimento_ordinario_12m': None}

def _compute_titoli_dividendi():
    with _dividendi_cache_lock:
        if _dividendi_cache['data'] and (time.time() - _dividendi_cache['ts']) < DIVIDENDI_TTL:
            return _dividendi_cache['data']

    az = _compute_titoli_azioni()
    stocks = [(t['simbolo'], t['nome'], t.get('isin',''), t.get('valuta','EUR'), t.get('chiusura', 1))
              for t in az.get('titoli', [])]

    titoli_out = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(_fetch_one_dividend, *s): s[0] for s in stocks}
        for f in concurrent.futures.as_completed(futs):
            try:
                titoli_out.append(f.result())
            except Exception as e:
                print(f'[dividendi] skip: {e}', flush=True)
    titoli_out.sort(key=lambda t: t.get('simbolo', ''))

    today = datetime.date.today()
    now   = datetime.datetime.utcnow()
    off_h = 2 if 3 < now.month < 10 else 1
    gen_il = (now + datetime.timedelta(hours=off_h)).strftime('%Y-%m-%dT%H:%M:%S') + f'+0{off_h}:00'

    az_map = {t['simbolo']: t for t in az.get('titoli', [])}
    avvisi = []
    for t in titoli_out:
        rend_az  = az_map.get(t['simbolo'], {}).get('rendimento_dividendo')
        rend_div = t.get('rendimento_ordinario_12m') or t.get('rendimento_12m')
        if rend_az and rend_div and abs(rend_az - rend_div) > 1.0:
            avvisi.append(f"{t['simbolo']}: azioni.json={rend_az}% vs div_ord={rend_div}% (diff {abs(rend_az-rend_div):.1f}pt)")

    result = {
        'generato_il': gen_il,
        'dati_al':     str(_ultimo_giorno_borsa(today)),
        'n':           len(titoli_out),
        'avvisi':      avvisi if avvisi else None,
        'titoli':      titoli_out,
    }
    with _dividendi_cache_lock:
        _dividendi_cache['data'] = result
        _dividendi_cache['ts']   = time.time()
    print(f'[titoli/dividendi] ok — {len(titoli_out)} titoli', flush=True)
    return result



# ── Calcoli pesanti in sottofondo (azioni/dividendi) + diagnostica ───────────
import traceback as _traceback

_heavy_jobs      = {}
_heavy_jobs_lock = threading.Lock()

def _heavy_run(name, fn):
    st = _heavy_jobs[name]
    st.update(running=True, started=time.time())
    try:
        res = fn()
        if isinstance(res, dict) and res.get('error') and not res.get('titoli'):
            raise RuntimeError(str(res.get('error')))
        st.update(last_ok=time.time(), last_error=None, last_trace=None, result=res)
    except BaseException as e:
        st.update(last_error=f'{type(e).__name__}: {e}', last_error_ts=time.time(),
                  last_trace=_traceback.format_exc()[-3000:])
        print(f'[heavy:{name}] ERRORE {type(e).__name__}: {e}', flush=True)
    finally:
        st.update(running=False, duration=round(time.time() - st['started'], 1))
        st['event'].set()

def _heavy_get(name, fn, cache, lock, ttl, wait=280):
    """Ritorna (dati, errore). Serve la cache anche se scaduta e ricalcola in sottofondo."""
    with lock:
        data, ts = cache.get('data'), cache.get('ts', 0)
    fresh = bool(data) and (time.time() - ts) < ttl
    if fresh:
        return data, None
    with _heavy_jobs_lock:
        st = _heavy_jobs.setdefault(name, {'running': False, 'event': threading.Event(),
                                           'last_ok': None, 'last_error': None, 'last_trace': None})
        if not st['running']:
            st['event'] = threading.Event()
            st['running'] = True
            threading.Thread(target=_heavy_run, args=(name, fn), daemon=True,
                             name=f'heavy-{name}').start()
    if data:
        return data, None
    st['event'].wait(wait)
    with lock:
        data = cache.get('data')
    if data:
        return data, None
    return None, st.get('last_error') or 'calcolo ancora in corso, riprovare'


_ricalcolo_ultimo = {'ts': 0.0}
_EU_SUFFIX = ('.MI', '.PA', '.DE', '.AS', '.SW', '.L', '.MC', '.BR', '.HE', '.CO', '.ST', '.OL', '.LS', '.VI', '.IR')

def _is_eu_us_sym(sym):
    if sym.startswith('^') or sym.endswith(('=F', '=X')) or '-USD' in sym:
        return False
    return sym.endswith(_EU_SUFFIX) or '.' not in sym

def _handle_signals_ricalcola(atteso):
    """Ricalcolo forzato dei segnali (max 1 ogni 30 min) con riepilogo della freschezza dei prezzi."""
    now = time.time()
    if now - _ricalcolo_ultimo['ts'] < 1800:
        return {'error': 'ricalcolo gia eseguito meno di 30 minuti fa', 'ok': False}
    _ricalcolo_ultimo['ts'] = now
    _trigger_auto_compute_and_wait(timeout=280)
    with _signals_lock:
        sg = list(_signals_store.get('segnali', []))
        gen = _signals_store.get('generato_il')
    eu_us = [x for x in sg if _is_eu_us_sym(x.get('simbolo', ''))]
    ok_eu_us = [x for x in eu_us if (x.get('data_prezzo') or '') >= atteso and x.get('prezzo') is not None]
    pct = round(100 * len(ok_eu_us) / len(eu_us), 1) if eu_us else 0.0
    from collections import Counter as _C
    return {'ok': True, 'generato_il': gen, 'atteso': atteso, 'n_segnali': len(sg),
            'n_eu_us': len(eu_us), 'eu_us_con_data_attesa': len(ok_eu_us), 'pct_eu_us': pct,
            'prezzi_nulli': sum(1 for x in sg if x.get('prezzo') is None),
            'date_prezzo': dict(_C(x.get('data_prezzo') for x in sg))}


_attesi_cache = {'ts': 0.0, 'data': None}

def _handle_signals_attesi():
    """Ultima chiusura valida degli indici di riferimento (data reale dei mercati, non calendario feriale)."""
    if _attesi_cache['data'] and time.time() - _attesi_cache['ts'] < 1800:
        return _attesi_cache['data']
    import yfinance as _yfa
    import chiusure_mercati as _cm
    out, errori = {}, {}
    for sym in _cm.INDICI:
        try:
            h = _yfa.Ticker(sym).history(period='15d', auto_adjust=False)['Close'].dropna()
            out[sym] = _cm.ultima_seduta_chiusa([d.date() for d in h.index], sym,
                                                datetime.datetime.now(datetime.timezone.utc))
            if not out[sym]:
                errori[sym] = 'nessuna barra'
        except Exception as e:
            out[sym] = None
            errori[sym] = f'{type(e).__name__}: {e}'[:120]
    res = {'ultime_chiusure': out, 'errori': errori,
           'generato_il': datetime.datetime.utcnow().isoformat() + '+00:00'}
    if errori:
        print(f'[attesi] {errori}', flush=True)
    else:                       # un risultato con buchi non si tiene in cache
        _attesi_cache.update(ts=time.time(), data=res)
    return res

def _handle_diag():
    mem = {}
    try:
        with open('/proc/self/status') as f:
            for line in f:
                if line.startswith(('VmRSS', 'VmHWM', 'VmSize')):
                    k, v = line.split(':'); mem[k] = v.strip()
    except Exception:
        try:
            import resource
            mem['maxrss_kb'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        except Exception:
            pass
    try:
        with open('/sys/fs/cgroup/memory.max') as f: mem['cgroup_max'] = f.read().strip()
        with open('/sys/fs/cgroup/memory.current') as f: mem['cgroup_current'] = f.read().strip()
    except Exception:
        pass
    jobs = {}
    for n, st in list(_heavy_jobs.items()):
        jobs[n] = {k: st.get(k) for k in ('running', 'last_ok', 'last_error', 'last_error_ts',
                                          'last_trace', 'duration', 'started')}
    return {
        'ora_utc': datetime.datetime.utcnow().isoformat(),
        'avvio_utc': _SERVER_START_UTC,
        'avvio_salvataggi': _AVVIO_STATO,
        'memoria': mem,
        'thread_attivi': threading.active_count(),
        'thread_nomi': sorted({t.name.split('_')[0].split('-')[0] + ('-' + t.name.split('-')[1] if t.name.startswith('heavy-') else '') for t in threading.enumerate()})[:40],
        'job_pesanti': jobs,
        'yahoo_cooldown_sec': max(0, round(_yf_cooldown_until - time.time(), 1)),
        'yahoo_chiamate': dict(_yf_stats),
        'segnali_calcolo_in_corso': bool(globals().get('_AUTO_COMPUTING')),
        'segnali_generato_il': _signals_store.get('generato_il'),
        'segnali_prezzi_nulli': sum(1 for x in _signals_store.get('segnali', []) if x.get('prezzo') is None),
        'cache': {'azioni': bool(_azioni_cache.get('data')), 'dividendi': bool(_dividendi_cache.get('data'))},
    }

_SERVER_START_UTC = datetime.datetime.utcnow().isoformat()


def _handle_titoli_azioni_api():
    d, err = _heavy_get('azioni', _compute_titoli_azioni, _azioni_cache, _azioni_cache_lock, AZIONI_TTL)
    return d if d else {'error': err}

def _handle_titoli_dividendi_api():
    d, err = _heavy_get('dividendi', _compute_titoli_dividendi, _dividendi_cache, _dividendi_cache_lock, DIVIDENDI_TTL)
    return d if d else {'error': err}

# ── /api/portafogli/rendimenti ───────────────────────────────────────────────
_PORTAFOGLI_SYMS = [
    'IUSQ.DE','EUNH.DE','EUN5.DE','4GLD.DE','SXR8.DE','SXRV.DE',
    'EXSA.DE','EUN2.DE','IS3N.DE','IITB.MI','SXRQ.DE','IBCI.DE',
    'EUNW.DE','IUSM.DE','IS3C.DE','EUNA.DE','XEON.DE','EUNL.DE',
    'IBCH.DE','XAD1.DE',
]

_portafogli_cache      = {'data': None, 'ts': 0}
_portafogli_cache_lock = threading.Lock()
PORTAFOGLI_TTL = 3600

def _handle_portafogli_rendimenti():
    with _portafogli_cache_lock:
        if _portafogli_cache['data'] and (time.time() - _portafogli_cache['ts']) < PORTAFOGLI_TTL:
            return _portafogli_cache['data']

    today = datetime.date.today()
    start = today - datetime.timedelta(days=800)  # 2+ years

    print(f'[portafogli] downloading {len(_PORTAFOGLI_SYMS)} ETFs…', flush=True)
    try:
        import pandas as pd
        raw = _yf_download(
            _PORTAFOGLI_SYMS,
            start=str(start),
            end=str(today + datetime.timedelta(days=1)),
            interval='1d', auto_adjust=False,
            group_by='ticker', progress=False, threads=True,
        )
    except Exception as e:
        print(f'[portafogli] download error: {e}', flush=True)
        raw = None

    def _safe(v):
        try:
            f = float(v)
            return None if f != f else f
        except Exception:
            return None

    def _ref_date(last_dt, days=None, ytd=False):
        """Return reference date for period start."""
        if ytd:
            return datetime.date(last_dt.year, 1, 1) - datetime.timedelta(days=1)
        return last_dt - datetime.timedelta(days=days)

    def _last_on_or_before(dates_sorted, ref_date):
        """Find last date string <= ref_date (binary-search style)."""
        result = None
        for d in dates_sorted:
            if d <= ref_date.isoformat():
                result = d
            else:
                break
        return result

    def _compute_etf(sym, hist):
        """Return ETF row dict from history DataFrame."""
        hist = hist.dropna(subset=['Close'])
        if hist.empty:
            return None, sym  # ritardo

        # Build date-indexed dicts for Close and Adj Close
        dates  = [str(d.date()) for d in hist.index]
        closes = {d: _safe(v) for d, v in zip(dates, hist['Close'])}
        # Adj Close column name varies
        adj_col = 'Adj Close' if 'Adj Close' in hist.columns else 'Close'
        adjs    = {d: _safe(v) for d, v in zip(dates, hist[adj_col])}

        # Remove None values
        dates  = [d for d in dates if closes.get(d) is not None]
        dates_sorted = sorted(dates)
        if not dates_sorted:
            return None, sym

        last_date = dates_sorted[-1]
        last_dt   = datetime.date.fromisoformat(last_date)
        px        = closes.get(last_date)
        adj_last  = adjs.get(last_date)

        # Fetch long name from yfinance if not in _SYM_NAME_OVERRIDE
        nome = _SYM_NAME_OVERRIDE.get(sym) or _INSTRUMENTS_LOOKUP.get(sym, ('',''))[1] or sym

        def _ret(ref_dt):
            d_ref = _last_on_or_before(dates_sorted, ref_dt)
            if d_ref is None or d_ref == last_date:
                return None, None
            adj_ref = adjs.get(d_ref)
            if adj_ref and adj_last:
                return round((adj_last / adj_ref - 1) * 100, 2), d_ref
            return None, d_ref

        w,  wd  = _ret(_ref_date(last_dt, days=7))
        m,  md  = _ret(_ref_date(last_dt, days=31))
        ytd_r, yd = _ret(_ref_date(last_dt, ytd=True))
        a12, ad = _ret(_ref_date(last_dt, days=365))

        return {
            's':    sym,
            'nome': nome,
            'px':   round(px, 4) if px else None,
            'd':    last_date,
            'w':    w,   'wd': wd,
            'm':    m,   'md': md,
            'ytd':  ytd_r, 'yd': yd,
            'a12':  a12, 'ad': ad,
        }, None  # None = no ritardo

    dati    = []
    ritardi = []
    is_multi = (raw is not None and not raw.empty and
                isinstance(raw.columns, pd.MultiIndex)) if raw is not None else False

    for sym in _PORTAFOGLI_SYMS:
        try:
            hist = None
            if raw is not None and not raw.empty:
                try:
                    hist = (raw[sym] if is_multi else raw).copy()
                    if hist.dropna(subset=['Close']).empty:
                        hist = None
                except Exception:
                    hist = None
            if hist is None:  # download batch fallito/vuoto per questo simbolo: scarico da solo (2 tentativi)
                for _try in range(2):
                    try:
                        hist = yf.Ticker(sym).history(start=str(start), end=str(today + datetime.timedelta(days=1)),
                                                      auto_adjust=False)
                    except Exception:
                        hist = None
                    if hist is not None and not hist.empty:
                        break
                    time.sleep(3)
            if hist is None or hist.empty:
                ritardi.append(sym)
                dati.append({'s': sym, 'nome': sym, 'px': None, 'd': None, 'w': None, 'wd': None,
                             'm': None, 'md': None, 'ytd': None, 'yd': None, 'a12': None, 'ad': None})
                continue
            try:  # candela del giorno con close null o assente: usa meta.regularMarketPrice
                _tk = yf.Ticker(sym)
                _h5 = _tk.history(period='10d', auto_adjust=False)
                _h5, _fonte = _fill_nan_close_from_quote(_tk, _h5)
                if _fonte == 'quote_yahoo':
                    _ult = _h5.index[-1]
                    _ult_d = _ult.date()
                    _ok = hist.dropna(subset=['Close'])
                    if _ok.empty or _ok.index[-1].date() < _ult_d:
                        _riga = _h5.iloc[-1]
                        _idx = _ult.tz_localize(None) if (hist.index.tz is None and _ult.tzinfo) else _ult
                        hist = hist.copy()
                        hist.loc[_idx] = float('nan')
                        for _c in ('Close', 'Adj Close'):
                            if _c in hist.columns and _c in _h5.columns:
                                hist.loc[_idx, _c] = _riga[_c]
                        hist = hist.sort_index()
                        print(f'[portafogli] {sym}: chiusura {_ult_d} da quote Yahoo', flush=True)
            except Exception as _e:
                print(f'[portafogli] {sym} fallback quote: {_e}', flush=True)
            row, ritardo = _compute_etf(sym, hist)
            if ritardo:
                # Try fetching name separately
                try:
                    tk = yf.Ticker(sym)
                    info = tk.info
                    nome = info.get('longName') or info.get('shortName') or sym
                except Exception:
                    nome = sym
                dati.append({'s': sym, 'nome': nome, 'px': None, 'd': None,
                             'w': None, 'wd': None, 'm': None, 'md': None,
                             'ytd': None, 'yd': None, 'a12': None, 'ad': None})
                ritardi.append(sym)
            else:
                dati.append(row)
        except Exception as e:
            print(f'[portafogli] {sym} error: {e}', flush=True)
            dati.append({'s': sym, 'nome': sym, 'px': None, 'd': None,
                         'w': None, 'wd': None, 'm': None, 'md': None,
                         'ytd': None, 'yd': None, 'a12': None, 'ad': None})
            ritardi.append(sym)

    # Enrich names from yfinance for symbols without a good name
    syms_no_name = [row['s'] for row in dati if not row.get('nome') or row['nome'] == row['s']]
    if syms_no_name:
        try:
            tks = yf.Tickers(' '.join(syms_no_name))
            for sym in syms_no_name:
                try:
                    info = tks.tickers[sym].info
                    n = info.get('longName') or info.get('shortName')
                    if n:
                        for row in dati:
                            if row['s'] == sym:
                                row['nome'] = n
                except Exception:
                    pass
        except Exception:
            pass

    result = {
        'aggiornato_al': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'dati':    dati,
        'ritardi': ritardi,
    }
    with _portafogli_cache_lock:
        _portafogli_cache['data'] = result
        # risultato incompleto: cache di soli 5 minuti (non 1 ora), cosi' si riprova presto
        _portafogli_cache['ts']   = time.time() - (PORTAFOGLI_TTL - 300 if ritardi else 0)
    print(f'[portafogli] ok — {len(dati)} ETF, ritardi={ritardi}', flush=True)
    return result


# ── /api/settori ─────────────────────────────────────────────────────────────
_USA_SECTORS = [
    # ETF first → always used; index kept as fallback only
    ('Energia',                  'XLE',   '^SP500-10'),
    ('Materiali',                'XLB',   '^SP500-15'),
    ('Industria',                'XLI',   '^SP500-20'),
    ('Beni voluttuari',          'XLY',   '^SP500-25'),
    ('Beni di prima necessità',  'XLP',   '^SP500-30'),
    ('Salute',                   'XLV',   '^SP500-35'),
    ('Finanza',                  'XLF',   '^SP500-40'),
    ('Tecnologia',               'XLK',   '^SP500-45'),
    ('Comunicazione',            'XLC',   '^SP500-50'),
    ('Utility',                  'XLU',   '^SP500-55'),
    ('Immobiliare',              'XLRE',  '^SP500-60'),
]
_EUR_SECTORS = [
    ('Banche',                        '^SX7P',  'EXV1.DE'),
    ('Assicurazioni',                 '^SXIP',  'EXH5.DE'),
    ('Servizi finanziari',            '^SXFP',  'EXH2.DE'),
    ('Tecnologia',                    '^SX8P',  'EXV3.DE'),
    ('Salute',                        '^SXDP',  'EXV4.DE'),
    ('Energia',                       '^SXEP',  'EXH1.DE'),
    ('Utility',                       '^SX6P',  'EXH9.DE'),
    ('Industria',                     '^SXNP',  'EXH4.DE'),
    ('Auto',                          '^SXAP',  'EXV5.DE'),
    ('Alimentari e bevande',          '^SX3P',  'EXH3.DE'),
    ('Beni per la persona e la casa', '^SXQP',  'EXH7.DE'),
    ('Distribuzione',                 '^SXRP',  'EXH8.DE'),
    ('Viaggi e tempo libero',         '^SXTP',  'EXV9.DE'),
    ('Media',                         '^SXMP',  'EXH6.DE'),
    ('Telecomunicazioni',             '^SXKP',  'EXV2.DE'),
    ('Materie prime',                 '^SXPP',  'EXV6.DE'),
    ('Chimica',                       '^SX4P',  'EXV7.DE'),
    ('Costruzioni',                   '^SXOP',  'EXV8.DE'),
    ('Immobiliare',                   '^SX86P', 'EXI5.DE'),
]

_settori_cache      = {'data': None, 'ts': 0}
_settori_cache_lock = threading.Lock()
SETTORI_TTL = 3600


def _prev_friday(close_date):
    """Most recent Friday strictly before close_date."""
    days_back = (close_date.weekday() - 4) % 7
    if days_back == 0:
        days_back = 7
    return close_date - datetime.timedelta(days=days_back)


def _handle_settori_api():
    with _settori_cache_lock:
        if _settori_cache['data'] and (time.time() - _settori_cache['ts']) < SETTORI_TTL:
            return _settori_cache['data']

    today  = datetime.date.today()
    start  = today - datetime.timedelta(days=420)  # cover ytd from prior year

    # Collect all sector symbols (primary indices + ETF fallbacks)
    all_sec_syms = []
    for _, pri, fb in _USA_SECTORS + _EUR_SECTORS:
        for s in (pri, fb):
            if s not in all_sec_syms:
                all_sec_syms.append(s)

    print(f'[settori] downloading {len(all_sec_syms)} sector symbols…', flush=True)
    try:
        import pandas as pd
        sec_raw = _yf_download(
            all_sec_syms,
            start=str(start),
            end=str(today + datetime.timedelta(days=1)),
            interval='1d', auto_adjust=False,
            group_by='ticker', progress=False, threads=True,
            timeout=300,
        )
    except Exception as e:
        print(f'[settori] sector download error: {e}', flush=True)
        sec_raw = None

    # Equity stocks for best/worst
    eq_syms = [s for s, (cat, _) in _INSTRUMENTS_LOOKUP.items()
               if cat in _MERCATO_TOTAL_CATS]
    eq_start = today - datetime.timedelta(days=20)
    print(f'[settori] downloading {len(eq_syms)} equity stocks…', flush=True)
    try:
        eq_raw = _yf_download(
            eq_syms,
            start=str(eq_start),
            end=str(today + datetime.timedelta(days=1)),
            interval='1d', auto_adjust=False,
            group_by='ticker', progress=False, threads=True,
            timeout=120,
        )
    except Exception as e:
        print(f'[settori] equity download error: {e}', flush=True)
        eq_raw = None

    sec_is_multi = (sec_raw is not None and not sec_raw.empty and
                    isinstance(sec_raw.columns, pd.MultiIndex))
    eq_is_multi  = (eq_raw  is not None and not eq_raw.empty  and
                    isinstance(eq_raw.columns,  pd.MultiIndex))

    def _get_hist(raw, is_multi, sym):
        """Return sorted list of (date_str, close) for symbol."""
        try:
            df = (raw[sym] if is_multi else raw) if raw is not None and not raw.empty else None
            if df is None or df.empty:
                return []
            rows = []
            for idx, row in df.iterrows():
                v = row.get('Close')
                if v is not None and float(v) == float(v) and float(v) > 0:
                    rows.append((str(idx.date()), float(v)))
            return sorted(rows)
        except Exception:
            return []

    def _last_on_or_before(hist, ref_str):
        result = None
        for d, c in hist:
            if d <= ref_str:
                result = (d, c)
            else:
                break
        return result

    def _compute_vars(hist):
        if len(hist) < 2:
            return None
        last_date_str, last_close = hist[-1]
        prev_close = hist[-2][1]
        var_oggi = round((last_close / prev_close - 1) * 100, 2) if prev_close else None
        last_dt = datetime.date.fromisoformat(last_date_str)
        ref_w   = _prev_friday(last_dt)
        ref_1m  = last_dt - datetime.timedelta(days=31)
        ref_ytd = datetime.date(last_dt.year, 1, 1) - datetime.timedelta(days=1)

        def _ret(ref_dt):
            r = _last_on_or_before(hist, ref_dt.isoformat())
            if r is None or r[0] == last_date_str:
                return None
            return round((last_close / r[1] - 1) * 100, 2)

        return {
            'data':     last_date_str,
            'chiusura': round(last_close, 4),
            'var_oggi': var_oggi,
            'var_sett': _ret(ref_w),
            'var_1m':   _ret(ref_1m),
            'var_ytd':  _ret(ref_ytd),
        }

    def _sector_row(settore, pri, fb):
        for sym in (pri, fb):
            h = _get_hist(sec_raw, sec_is_multi, sym)
            v = _compute_vars(h)
            if v and v.get('var_sett') is not None:
                fonte = 'indice' if sym.startswith('^') else 'ETF'
                return {'settore': settore, 'simbolo': sym, 'fonte': fonte, **v}, None
        return None, {'settore': settore, 'simbolo_pri': pri, 'simbolo_fb': fb,
                      'motivo': 'nessun dato disponibile'}

    usa_rows, eur_rows, mancanti = [], [], []

    for settore, pri, fb in _USA_SECTORS:
        row, miss = _sector_row(settore, pri, fb)
        (usa_rows if row else mancanti).append(row or miss)

    for settore, pri, fb in _EUR_SECTORS:
        row, miss = _sector_row(settore, pri, fb)
        (eur_rows if row else mancanti).append(row or miss)

    usa_rows.sort(key=lambda x: x.get('var_sett') or -999, reverse=True)
    eur_rows.sort(key=lambda x: x.get('var_sett') or -999, reverse=True)

    all_dates = [r['data'] for r in usa_rows + eur_rows if r.get('data')]
    last_data = max(all_dates) if all_dates else None

    # Build area_map
    area_map = {}
    for area, cats in _MERCATO_AREA_CATS.items():
        for sym, (cat, _) in _INSTRUMENTS_LOOKUP.items():
            if cat in cats:
                area_map[sym] = area

    # Best/worst 5 stocks
    stock_rows = []
    for sym in eq_syms:
        h = _get_hist(eq_raw, eq_is_multi, sym)
        if not h:
            continue
        last_date_str, last_close = h[-1]
        last_dt = datetime.date.fromisoformat(last_date_str)
        ref_w = _prev_friday(last_dt)
        ref = _last_on_or_before(h, ref_w.isoformat())
        if ref is None or ref[0] == last_date_str:
            continue
        var_sett = round((last_close / ref[1] - 1) * 100, 2)
        name = (_INSTRUMENTS_LOOKUP.get(sym) or ('', sym))[1] or sym
        stock_rows.append({
            'nome':     name,
            'simbolo':  sym,
            'area':     area_map.get(sym, ''),
            'var_sett': var_sett,
            'chiusura': round(last_close, 4),
        })

    stock_rows.sort(key=lambda x: x['var_sett'], reverse=True)

    result = {
        'aggiornato_al': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'data':          last_data,
        'usa':           usa_rows,
        'europa':        eur_rows,
        'titoli': {
            'migliori': stock_rows[:5],
            'peggiori': list(reversed(stock_rows[-5:])),
        },
        'mancanti': mancanti,
    }
    with _settori_cache_lock:
        _settori_cache['data'] = result
        # risultato incompleto (Yahoo sta ricalcolando dopo la chiusura USA): cache di soli 60 s,
        # cosi' il salvataggio che riprova dopo 90 s ottiene un ricalcolo
        completo = (sum(r.get('var_sett') is not None for r in usa_rows) >= 8
                    and sum(r.get('var_sett') is not None for r in eur_rows) >= 10)
        _settori_cache['ts']   = time.time() - (0 if completo else SETTORI_TTL - 60)
    print(f'[settori] ok — usa={len(usa_rows)}, eur={len(eur_rows)}, '
          f'mancanti={len(mancanti)}, stocks={len(stock_rows)}', flush=True)
    return result


# ── /api/movimenti ────────────────────────────────────────────────────────────
_MOVIMENTI_CFG = [
    # (nome, simbolo_primario, simbolo_fallback|None, unita, soglia, exchange)
    # exchange: 'eu'=European (closed ~17:30 Rome), 'us'=US (closed ~21:30), '24h'=continuous
    ('S&P 500',          '^GSPC',      None,       '%',  2.0,  'us'),
    ('Nasdaq 100',       '^NDX',       None,       '%',  2.0,  'us'),
    ('STOXX Europe 600', '^STOXX',     'EXSA.DE',  '%',  2.0,  'eu'),
    ('FTSE MIB',         'FTSEMIB.MI', '^FTSEMIB', '%',  2.0,  'eu'),
    ('EUR/USD',          'EURUSD=X',   None,       '%',  1.0,  '24h'),
    ('Oro',              'GC=F',       None,       '%',  2.5,  '24h'),
    ('Brent',            'BZ=F',       None,       '%',  4.0,  '24h'),
]

_movimenti_cache      = {'data': None, 'ts': 0}
_movimenti_cache_lock = threading.Lock()
MOVIMENTI_TTL = 600  # 10 min

_prev_yields_cache      = {'btp10': None, 'bund10': None, 'data': None, 'ts': 0}
_prev_yields_cache_lock = threading.Lock()

_ecb_eurusd_cache      = {'data': None, 'ts': 0}
_ecb_eurusd_cache_lock = threading.Lock()


def _get_ecb_eurusd():
    """Return sorted list of (date_str, usd_per_eur) from ECB reference rates API."""
    with _ecb_eurusd_cache_lock:
        if _ecb_eurusd_cache['data'] and time.time() - _ecb_eurusd_cache['ts'] < 3600:
            return _ecb_eurusd_cache['data']
    try:
        import urllib.request
        url = ('https://data-api.ecb.europa.eu/service/data/EXR/'
               'D.USD.EUR.SP00.A?lastNObservations=5&format=jsondata')
        with urllib.request.urlopen(url, timeout=15) as r:
            d = json.loads(r.read())
        obs_dims = d['structure']['dimensions']['observation']
        dates    = [v['id'] for v in obs_dims[0]['values']]
        series   = d['dataSets'][0]['series']
        sk       = list(series.keys())[0]
        rates = []
        for idx_str, vals in series[sk]['observations'].items():
            idx = int(idx_str)
            if idx < len(dates) and vals[0] is not None:
                rates.append((dates[idx], round(float(vals[0]), 4)))
        rates.sort(key=lambda x: x[0])
        with _ecb_eurusd_cache_lock:
            _ecb_eurusd_cache.update({'data': rates, 'ts': time.time()})
        print(f'[movimenti] ECB EUR/USD last={rates[-1] if rates else None}', flush=True)
        return rates
    except Exception as e:
        print(f'[movimenti] ECB fetch error: {e}', flush=True)
        return None


def _get_prev_yields():
    """Return (btp10, bund10, data_str) from bond/storico_10a.json (GitHub dati-segnali)."""
    with _prev_yields_cache_lock:
        if (_prev_yields_cache['ts'] and
                time.time() - _prev_yields_cache['ts'] < 23 * 3600):
            return (_prev_yields_cache['btp10'], _prev_yields_cache['bund10'],
                    _prev_yields_cache.get('data'))
    try:
        import urllib.request
        url = ('https://raw.githubusercontent.com/roberto4871-dotcom/'
               'monitor-mercati/dati-segnali/bond/storico_10a.json')
        with urllib.request.urlopen(url, timeout=10) as r:
            storico = json.loads(r.read())
        today_str = str(datetime.date.today())
        prev_entries = [e for e in storico if str(e.get('data', '')) < today_str]
        if not prev_entries:
            return None, None, None
        last = max(prev_entries, key=lambda e: str(e['data']))
        btp10 = last.get('btp10')
        bund10 = last.get('bund10')
        data  = last.get('data')
        with _prev_yields_cache_lock:
            _prev_yields_cache.update({'btp10': btp10, 'bund10': bund10,
                                       'data': data, 'ts': time.time()})
        return btp10, bund10, data
    except Exception as e:
        print(f'[movimenti] prev yields fetch error: {e}', flush=True)
        return None, None, None


def _rome_time():
    """Return (rome_datetime, rome_hour_float) for now."""
    utc_now = datetime.datetime.utcnow()
    # CET = UTC+1 (Nov–Mar), CEST = UTC+2 (Mar–Oct last Sun)
    offset = 2 if 3 <= utc_now.month <= 10 else 1
    rome_dt = utc_now + datetime.timedelta(hours=offset)
    return rome_dt, rome_dt.hour + rome_dt.minute / 60.0


def _handle_movimenti_api():
    try:
        return _movimenti_impl()
    except Exception as _e:
        import traceback as _tb
        print(f'[movimenti] CRASH: {_e}\n{_tb.format_exc()}', flush=True)
        tz_r = datetime.timezone(datetime.timedelta(hours=1))
        return {'aggiornato_al': datetime.datetime.now(tz_r).isoformat(),
                'strumenti': [], 'superate': [], 'errore': str(_e)}


def _movimenti_impl():
    with _movimenti_cache_lock:
        if _movimenti_cache['data'] and (time.time() - _movimenti_cache['ts']) < MOVIMENTI_TTL:
            return _movimenti_cache['data']

    today = datetime.date.today()
    rome_dt, rome_hour = _rome_time()
    is_weekend = today.weekday() >= 5  # Sat=5, Sun=6

    eu_closed  = is_weekend or rome_hour >= 17.5
    us_closed  = is_weekend or rome_hour >= 21.5

    # Collect symbols to download — EUR/USD handled via ECB, skip yfinance for it
    all_mkt_syms = []
    for _, pri, fb, *_ in _MOVIMENTI_CFG:
        if pri == 'EURUSD=X':
            continue
        for s in ([pri] + ([fb] if fb else [])):
            if s not in all_mkt_syms:
                all_mkt_syms.append(s)

    mkt_start = str(today - datetime.timedelta(days=5))
    print(f'[movimenti] downloading {len(all_mkt_syms)} syms from {mkt_start}…', flush=True)
    import pandas as pd

    # Fetch ECB EUR/USD, prev yields in background while downloading market data
    _yields_result = [None, None, None]
    _ecb_result    = [None]
    def _fetch_yields_bg():
        _yields_result[0], _yields_result[1], _yields_result[2] = _get_prev_yields()
    def _fetch_ecb_bg():
        _ecb_result[0] = _get_ecb_eurusd()
    _yt = threading.Thread(target=_fetch_yields_bg, daemon=True)
    _et = threading.Thread(target=_fetch_ecb_bg,    daemon=True)
    _yt.start(); _et.start()

    try:
        mkt_raw = _yf_download(
            all_mkt_syms,
            start=mkt_start,
            end=str(today + datetime.timedelta(days=1)),
            interval='1d', auto_adjust=False,
            group_by='ticker', progress=False, threads=True,
            timeout=50,
        )
        print(f'[movimenti] download ok shape={getattr(mkt_raw,"shape",None)} '
              f'empty={getattr(mkt_raw,"empty",True)}', flush=True)
    except Exception as e:
        print(f'[movimenti] download error: {e}', flush=True)
        mkt_raw = None

    _yt.join(timeout=12); _et.join(timeout=15)
    btp10_prev, bund10_prev, btp_prev_data = _yields_result
    ecb_rates = _ecb_result[0]   # list[(date_str, rate)] sorted asc, or None
    print(f'[movimenti] btp10_prev={btp10_prev} bund10_prev={bund10_prev}', flush=True)

    is_multi = (mkt_raw is not None and not mkt_raw.empty and
                isinstance(mkt_raw.columns, pd.MultiIndex))

    _today_str = str(today)

    def _two_rows(sym, settlement_only=False):
        """Return (current, prev_close, last_date, prev_date) or (None,)*4.
        settlement_only=True (used for futures): exclude today's intraday bar."""
        try:
            df = (mkt_raw[sym] if is_multi else mkt_raw) if mkt_raw is not None and not mkt_raw.empty else None
            if df is None or df.empty:
                return None, None, None, None
            df = df.dropna(subset=['Close'])
            rows = sorted((str(r.name.date()), float(r['Close']))
                          for _, r in df.iterrows()
                          if float(r['Close']) == float(r['Close']) and float(r['Close']) > 0)
            if settlement_only:
                rows = [(d, c) for d, c in rows if d < _today_str]
            if len(rows) < 2:
                return None, None, None, None
            return rows[-1][1], rows[-2][1], rows[-1][0], rows[-2][0]
        except Exception:
            return None, None, None, None

    # Build strumenti list
    strumenti = []

    for nome, pri, fb, unita, soglia, exchange in _MOVIMENTI_CFG:

        # EUR/USD: use ECB reference rate, not yfinance
        if pri == 'EURUSD=X':
            if ecb_rates and len(ecb_rates) >= 2:
                dt, level    = ecb_rates[-1]
                prev_dt, prev = ecb_rates[-2]
                var  = round((level / prev - 1) * 100, 2)
                strumenti.append({
                    'nome':      nome,
                    'simbolo':   'ECB_EURUSD',
                    'fonte':     'BCE',
                    'livello':   level,
                    'prec':      prev,
                    'data_prec': prev_dt,
                    'var':       var,
                    'unita':     unita,
                    'ora_dato':  dt,
                    'chiuso':    False,
                    'soglia':    soglia,
                    'superata':  abs(var) >= soglia,
                })
            continue

        # All other instruments: yfinance series
        level, prev, dt, prev_dt = None, None, None, None
        used = None
        for sym in ([pri] + ([fb] if fb else [])):
            level, prev, dt, prev_dt = _two_rows(sym, settlement_only=sym.endswith('=F'))
            if level is not None:
                used = sym
                break
        if level is None or prev is None:
            continue

        var = round((level / prev - 1) * 100, 2)
        chiuso = eu_closed if exchange == 'eu' else (us_closed if exchange == 'us' else False)
        strumenti.append({
            'nome':      nome,
            'simbolo':   used,
            'livello':   round(level, 4),
            'prec':      round(prev, 4),
            'data_prec': prev_dt,
            'var':       var,
            'unita':     unita,
            'ora_dato':  dt,
            'chiuso':    chiuso,
            'soglia':    soglia,
            'superata':  abs(var) >= soglia,
        })

    # BTP/Bund yields from bond state (bonds is a list, populated by background thread)
    bonds_snap = _bond_state.get('bonds') or []
    cur_curve  = _bond_yield_curve(bonds_snap) if bonds_snap else {}
    # btp10_prev / bund10_prev already fetched concurrently above

    def _find_10yr(pts):
        if not pts:
            return None
        best = min(pts, key=lambda x: abs(x[0] - 10))
        return round(best[1], 3) if abs(best[0] - 10) <= 4 else None

    btp10_cur  = _find_10yr(cur_curve.get('BTP',  []))
    bund10_cur = _find_10yr(cur_curve.get('Bund', []))

    if btp10_cur is not None:
        var_btp = round((btp10_cur - btp10_prev) * 100, 1) if btp10_prev is not None else None
        strumenti.append({
            'nome':      'BTP 10 anni',
            'simbolo':   'BTP_10Y',
            'livello':   btp10_cur,
            'prec':      btp10_prev,
            'data_prec': btp_prev_data,
            'var':       var_btp,
            'unita':     '%',
            'ora_dato':  str(today),
            'chiuso':    eu_closed,
            'soglia':    15,
            'superata':  abs(var_btp) >= 15 if var_btp is not None else False,
        })

    if btp10_cur is not None and bund10_cur is not None:
        spread_cur_pb  = round((btp10_cur  - bund10_cur)  * 100, 1)
        spread_prev_pb = (round((btp10_prev - bund10_prev) * 100, 1)
                          if btp10_prev is not None and bund10_prev is not None else None)
        var_spread = round(spread_cur_pb - spread_prev_pb, 1) if spread_prev_pb is not None else None
        strumenti.append({
            'nome':      'Spread BTP-Bund 10 anni',
            'simbolo':   'BTP_BUND_SPREAD',
            'fonte':     'curva',
            'livello':   spread_cur_pb,   # punti base (es. 93, non 0.93)
            'prec':      spread_prev_pb,
            'data_prec': btp_prev_data,
            'var':       var_spread,
            'unita':     'pb',
            'ora_dato':  str(today),
            'chiuso':    eu_closed,
            'soglia':    15,
            'superata':  abs(var_spread) >= 15 if var_spread is not None else False,
        })

    # aggiornato_al in Rome time
    tz_rome = datetime.timezone(datetime.timedelta(hours=(2 if 3 <= today.month <= 10 else 1)))
    result = {
        'aggiornato_al': datetime.datetime.now(tz_rome).isoformat(),
        'strumenti':     strumenti,
        'superate':      [r['nome'] for r in strumenti if r.get('superata')],
    }
    mkt_count = sum(1 for s in strumenti if s.get('simbolo','') not in
                    ('BTP_10Y', 'BTP_BUND_SPREAD', 'ECB_EURUSD'))
    print(f'[movimenti] ok — {len(strumenti)} strumenti (mkt={mkt_count}), '
          f'superate={result["superate"]}', flush=True)
    if mkt_count >= 3:  # cache only when at least 3 market instruments succeeded
        with _movimenti_cache_lock:
            _movimenti_cache['data'] = result
            _movimenti_cache['ts']   = time.time()
    return result


def _auto_compute_signals():
    """Calcola autonomamente tutti i segnali senza browser. Aggiorna _signals_store."""
    global _AUTO_COMPUTING
    try:
        print('[auto] Avvio calcolo autonomo segnali...')
        _ensure_market_history()

        with _mkt_hist_lock:
            vix_hist   = dict(_mkt_hist.get('vix',   {}))
            sp500_hist = dict(_mkt_hist.get('sp500', {}))

        if not vix_hist or not sp500_hist:
            print('[auto] Dati storici non disponibili, interruzione.')
            return

        prev_friday = _prev_friday_str()

        all_active  = {sym for sym, cat, _ in _AUTO_SYMBOLS if cat != 'VOLATILITA'}

        results     = []
        usciti      = []   # erano BUY/SELL venerdi' scorso, oggi NEUTRO
        neutri_syms = []   # calcolati come NEUTRO oggi (segnale valido, non errore)
        with ThreadPoolExecutor(max_workers=10) as ex:
            futures = {
                ex.submit(_compute_full_signal_py, sym, cat, name, sp500_hist, vix_hist, prev_friday): sym
                for sym, cat, name in _AUTO_SYMBOLS
                if cat != 'VOLATILITA'  # mirrors dashboard: no signals for volatility indices
            }
            for f in as_completed(futures):
                r = f.result()
                if r is None:
                    pass  # download/calcolo fallito: finira' in mancanti
                elif r.pop('_uscito', False):
                    usciti.append(r)
                elif r.pop('_neutro', False):
                    neutri_syms.append(r['simbolo'])
                else:
                    results.append(r)

        # Deduplica mantenendo l'ordine di _AUTO_SYMBOLS (come pushSignalsToServer)
        results.sort(key=lambda r: _AUTO_SYM_ORDER.get(r['simbolo'], 9999))
        seen     = set()
        deduped  = []
        for r in results:
            if r['simbolo'] not in seen:
                seen.add(r['simbolo'])
                deduped.append(r)

        # ── Calcolo breadth globale (% simboli sopra MA200) ─────────────────
        # mirrors browser's computeRegimeScore() breadthPt
        ma200_flags = [r['_ma200_above'] for r in deduped if r.get('_ma200_above') is not None]
        breadth = (sum(1 for f in ma200_flags if f) / len(ma200_flags) * 100) if ma200_flags else None

        # regScore: vixPt (VIX < 18) + breadthPt (breadth > 55%) + spPt (SP500 > MA200)
        # mirrors computeRegimeScore() with VIX threshold < 18 (not <= 20)
        vx_items = sorted(vix_hist.items())
        vix_latest_val = vx_items[-1][1] if vx_items else None
        vixPt_g = 1 if (vix_latest_val is not None and vix_latest_val < 18) else 0
        breadthPt_g = 1 if (breadth is not None and breadth > 55) else 0
        sp_items_g = sorted(sp500_hist.items())
        sp_cls_g   = [v for _, v in sp_items_g]
        spPt_g = 0
        if len(sp_cls_g) >= 200:
            sp_ma200_g = sum(sp_cls_g[-200:]) / 200
            spPt_g = 1 if sp_cls_g[-1] > sp_ma200_g else 0
        reg_score_g = vixPt_g + breadthPt_g + spPt_g  # 0-3
        global _last_regime_score, _last_breadthPt
        _last_regime_score = reg_score_g
        _last_breadthPt    = breadthPt_g
        print(f'[auto] regScore={reg_score_g} (vix={vixPt_g} breadth={breadthPt_g} sp500={spPt_g})'
              f' vix={vix_latest_val:.1f} breadth={breadth:.1f}%' if vix_latest_val and breadth else '')

        # ── Finalizza forza per ogni segnale usando il regScore globale ──────
        for r in deduped:
            trendOk    = r.get('_trendOk', False)
            momentumOk = r.get('_momentumOk', False)
            cur_vix_r  = r.get('_cur_vix')
            is_buy_r   = r.get('_is_buy_sig', r['segnale'] == 'BUY')
            is_eq_r    = r.get('_is_equity', False)
            # macroOk: mirrors computeSignal3Conditions exactly.
            # _cachedRegimeScore is always null in the browser (badge element absent from DOM),
            # so only VIX determines macroOk — regScore branch is always False.
            if is_buy_r:
                macroOk = cur_vix_r is not None and cur_vix_r < 20
            else:
                macroOk = cur_vix_r is not None and cur_vix_r > 25
            cond_count = sum([trendOk, momentumOk, macroOk])
            r['forza'] = 'Forte' if cond_count >= 3 else ('Medio' if cond_count >= 2 else 'Debole')
            # remove helper fields before storage
            for k in ('_trendOk','_momentumOk','_ma200_above','_cur_vix','_is_buy_sig','_is_equity'):
                r.pop(k, None)

        buy  = sorted([r for r in deduped if r['segnale'] == 'BUY'],  key=lambda x: -x['forza_punti'])
        sell = sorted([r for r in deduped if r['segnale'] == 'SELL'], key=lambda x: -x['forza_punti'])
        all_signals = buy + sell

        # cambi_venerdi: differenze rispetto al venerdi' precedente
        seen_cv = set()
        cambi_venerdi = []
        for sig in deduped:  # forza gia' finalizzata
            ven = sig.get('segnale_venerdi_prec', 'NEUTRO')
            if sig['segnale'] != ven:
                seen_cv.add(sig['simbolo'])
                cambi_venerdi.append({
                    'simbolo': sig['simbolo'],
                    'nome':    sig.get('nome', sig['simbolo']),
                    'da':      ven,
                    'a':       sig['segnale'],
                    'forza':   sig.get('forza'),
                })
        for u in usciti:  # erano BUY/SELL venerdi', ora NEUTRO
            if u['simbolo'] not in seen_cv:
                seen_cv.add(u['simbolo'])
                cambi_venerdi.append({
                    'simbolo': u['simbolo'],
                    'nome':    u.get('nome', u['simbolo']),
                    'da':      u['segnale_venerdi_prec'],
                    'a':       'NEUTRO',
                    'forza':   None,
                })
        cambi_venerdi.sort(key=lambda x: x.get('a', ''))

        today   = datetime.date.today().isoformat()

        # dati_al: data dell'ultima chiusura nel set (moda dei data_prezzo tra i segnali)
        from collections import Counter as _Counter
        price_dates = [sg.get('data_prezzo') for sg in all_signals if sg.get('data_prezzo')]
        dati_al = _Counter(price_dates).most_common(1)[0][0] if price_dates else today

        # mancanti: strumenti per cui il download/calcolo e' fallito completamente
        # (esclusi i NEUTRO calcolati, che hanno dati validi)
        found_syms = ({r['simbolo'] for r in deduped} | {u['simbolo'] for u in usciti}
                      | set(neutri_syms))
        mancanti   = sorted(all_active - found_syms)

        payload = {
            'aggiornato_al':     today,
            'dati_al':           dati_al,
            'generato_il':       datetime.datetime.utcnow().isoformat() + '+00:00',
            'conteggio':         {'BUY': len(buy), 'SELL': len(sell)},
            'cambi_venerdi':     cambi_venerdi,
            'venerdi_prec_data': prev_friday,
            'simboli_neutro':    sorted(neutri_syms),  # informativo: calcolati NEUTRO oggi
            'mancanti':          mancanti,              # download/calcolo falliti
            'segnali':           all_signals,
        }

        with _signals_lock:
            _signals_store.clear()
            _signals_store.update(payload)

        with _start_dates_lock:
            for r in all_signals:
                _start_dates[r['simbolo']] = {
                    'signal':       r['segnale'],
                    'data_segnale': r['data_segnale'],
                    'segnale_prec': r.get('segnale_prec', 'NEUTRO'),
                    'sedute':       r.get('sedute', 1),
                    'nuovo':        r['nuovo'],
                }

        print(f'[auto] Completato: {len(buy)} BUY, {len(sell)} SELL, totale {len(all_signals)}')

    except Exception as e:
        print(f'[auto] Errore: {e}')
    finally:
        with _AUTO_COMPUTING_LOCK:
            _AUTO_COMPUTING = False
        _AUTO_COMPUTE_EVENT.set()


def _needs_auto_compute():
    """True se i segnali sono vuoti o più vecchi di 12 ore."""
    with _signals_lock:
        s = dict(_signals_store)
    if not s or not s.get('segnali'):
        return True
    ts = s.get('generato_il', '')
    if not ts:
        return True
    try:
        gen_dt = datetime.datetime.fromisoformat(ts.replace('+00:00', '').replace('Z', ''))
        age_h  = (datetime.datetime.utcnow() - gen_dt).total_seconds() / 3600
        if age_h > 12:
            return True
        # calcolati prima dell'ultima chiusura di Borsa: rifarli (al massimo ogni 30 minuti)
        import chiusure_mercati as _cm
        chiusura = _cm.ultima_chiusura_prevista(datetime.datetime.now(datetime.timezone.utc))
        if age_h > 0.5 and gen_dt < chiusura.replace(tzinfo=None):
            return True
        sg_l = s.get('segnali', [])
        n_null = sum(1 for x in sg_l if x.get('prezzo') is None)
        return n_null > 0.1 * len(sg_l) and age_h > 10 / 60
    except Exception:
        return True


def _trigger_auto_compute_and_wait(timeout=180):
    """Avvia il calcolo autonomo se non è già in corso; aspetta fino a timeout secondi."""
    global _AUTO_COMPUTING
    with _AUTO_COMPUTING_LOCK:
        if not _AUTO_COMPUTING:
            _AUTO_COMPUTING = True
            _AUTO_COMPUTE_EVENT.clear()
            _threading.Thread(target=_auto_compute_signals, daemon=True).start()
    _AUTO_COMPUTE_EVENT.wait(timeout=timeout)


def _enrich_segnale(sg):
    sym   = sg.get('simbolo', '')
    today = datetime.date.today().isoformat()
    with _start_dates_lock:
        h = dict(_start_dates.get(sym, {}))
    return {**sg,
            'data_segnale': h.get('data_segnale', today),
            'segnale_dal':  h.get('data_segnale', today),
            'segnale_prec': h.get('segnale_prec', sg.get('segnale_prec', 'NEUTRO')),
            'sedute':       h.get('sedute',       sg.get('sedute', 1)),
            'nuovo':        h.get('nuovo', True)}

def _signals_json():
    # Avvia auto-compute se i dati sono vuoti o più vecchi di 12 ore
    if _needs_auto_compute():
        _trigger_auto_compute_and_wait(timeout=180)

    with _signals_lock:
        s = dict(_signals_store)
    if not s:
        return {'error': 'nessun dato — calcolo autonomo fallito, riprovare'}
    aggiornato = s.get('aggiornato_al', '')
    fermo = False
    if aggiornato:
        try:
            days_old = (datetime.date.today() - datetime.date.fromisoformat(aggiornato)).days
            fermo = days_old > 8
        except Exception:
            pass
    segnali = [_enrich_segnale(sg) for sg in s.get('segnali', [])]
    out = {
        'aggiornato_al':     aggiornato,
        'dati_al':           s.get('dati_al', ''),
        'generato_il':       s.get('generato_il', ''),
        'conteggio':         s.get('conteggio', {}),
        'cambi_venerdi':     s.get('cambi_venerdi', []),
        'venerdi_prec_data': s.get('venerdi_prec_data', ''),
        'simboli_neutro':    s.get('simboli_neutro', []),
        'mancanti':          s.get('mancanti', []),
        'segnali':           segnali,
    }
    if fermo:
        out['fermo'] = True
    return out

_TXT_HDR = ('simbolo | nome | segnale | data_segnale | nuovo | prezzo | data_prezzo | categoria'
            ' | var_1s | var_1m | var_3m | dist_mm200 | trend | azione | forza | forza_punti | avviso')

def _signals_txt():
    data = _signals_json()
    if 'error' in data:
        return data['error']
    def _f(v, dec=2): return f'{float(v):.{dec}f}' if v is not None else ''
    lines = []
    if data.get('fermo'):
        lines.append('FERMO')
    lines.append(f"aggiornato_al: {data['aggiornato_al']}")
    cnt = data.get('conteggio', {})
    lines.append(f"conteggio: BUY {cnt.get('BUY',0)}, SELL {cnt.get('SELL',0)}")
    lines.append(_TXT_HDR)
    for sg in data.get('segnali', []):
        nuovo_str = 'SI' if sg.get('nuovo') else 'NO'
        lines.append(
            f"{sg.get('simbolo','')} | {sg.get('nome','')} | {sg.get('segnale','')} | "
            f"{sg.get('data_segnale','')} | {nuovo_str} | {_f(sg.get('prezzo'),4)} | "
            f"{sg.get('data_prezzo','')} | {sg.get('categoria','')} | "
            f"{_f(sg.get('var_1s'))} | {_f(sg.get('var_1m'))} | {_f(sg.get('var_3m'))} | "
            f"{_f(sg.get('dist_mm200'),1)} | {sg.get('trend','')} | {sg.get('azione','')} | "
            f"{sg.get('forza','')} | {_f(sg.get('forza_punti'),0)} | {sg.get('avviso','')}"
        )
    return '\n'.join(lines)

_SERIES_INTERVALS = {'3m': '1d', '6m': '1d', '1y': '1d', '5y': '1wk'}
_SERIES_DAYS      = {'3m': 92,  '6m': 183,  '1y': 366,  '5y': 1827}
_SERIES_EXTRA     = {'3m': 320, '6m': 320,  '1y': 320,  '5y': 1450}

def _fetch_series(path):
    """
    GET /api/series/{symbol}?range=1y   (range: 3m | 6m | 1y | 5y)
    Ritorna: { symbol, name, currency, range, interval, series }
    series: [{ date, close, ma50, ma200 }]
    ma50/ma200 = null dove i dati storici non bastano (mai media parziale).
    """
    try:
        import urllib.parse as _up
        import datetime, math as _math, pandas as _pd

        parsed = _up.urlparse(path)
        sym    = parsed.path.split('/api/series/')[-1].strip('/')
        rng    = _up.parse_qs(parsed.query).get('range', ['1y'])[0]
        if rng not in _SERIES_INTERVALS:
            rng = '1y'

        interval = _SERIES_INTERVALS[rng]
        today    = datetime.date.today()
        rng_start    = today - datetime.timedelta(days=_SERIES_DAYS[rng])
        fetch_start  = rng_start - datetime.timedelta(days=_SERIES_EXTRA[rng])
        fetch_end    = today + datetime.timedelta(days=1)

        tk   = yf.Ticker(sym)
        hist = tk.history(
            start=fetch_start.strftime('%Y-%m-%d'),
            end=fetch_end.strftime('%Y-%m-%d'),
            interval=interval, auto_adjust=True
        )
        if hist.empty:
            return {'error': f'No data for {sym}'}

        # Nome completo dallo strumento
        name     = sym
        currency = ''
        try:
            info     = tk.info or {}
            name     = info.get('longName') or info.get('shortName') or sym
            currency = info.get('currency', '')
        except Exception:
            try:
                fi       = tk.fast_info
                currency = getattr(fi, 'currency', '') or ''
            except Exception:
                pass

        closes = hist['Close'].dropna()
        if len(closes) == 0:
            return {'error': 'No closes'}

        # MA con min_periods stretti: null dove non ci sono abbastanza giorni
        ma50  = closes.rolling(50,  min_periods=50).mean()
        ma200 = closes.rolling(200, min_periods=200).mean()

        # Ritorna solo il periodo richiesto
        cutoff = _pd.Timestamp(rng_start)
        series = []
        for ts, c in closes.items():
            if ts.date() < rng_start:
                continue
            m50  = ma50.get(ts)
            m200 = ma200.get(ts)

            def _r(v):
                if v is None:
                    return None
                try:
                    f = float(v)
                    return None if (_math.isnan(f) or _math.isinf(f)) else round(f, 4)
                except Exception:
                    return None

            series.append({
                'date':  ts.strftime('%Y-%m-%d'),
                'close': _r(c),
                'ma50':  _r(m50),
                'ma200': _r(m200),
            })

        return {'symbol': sym, 'name': name, 'currency': currency,
                'range': rng, 'interval': interval, 'series': series}
    except Exception as e:
        return {'error': str(e)}


# ===========================================================================
# SPECCHIO DEI MERCATI  –  /api/specchio
# ===========================================================================

_SPECCHIO_SYMS = [
    # (blocco, sym, nome, valuta, exchange)
    # exchange: eu=Europa, us=USA, jp=Giappone, cn=Cina/HK, kr=Corea,
    #           fx=cambio, comm_eu=commodity EU hours, comm_us=commodity US, crypto, rate_us
    ('italia',       'FTSEMIB.MI',  'FTSE MIB',              'EUR', 'eu'),
    ('europa',       '^STOXX',      'Stoxx 600',              'EUR', 'eu'),
    ('europa',       '^STOXX50E',   'Euro Stoxx 50',          'EUR', 'eu'),
    ('europa',       '^GDAXI',      'DAX',                    'EUR', 'eu'),
    ('europa',       '^FCHI',       'CAC 40',                 'EUR', 'eu'),
    ('europa',       '^FTSE',       'FTSE 100',               'GBP', 'eu'),
    ('europa',       '^SSMI',       'SMI',                    'CHF', 'eu'),
    ('europa',       '^IBEX',       'IBEX 35',                'EUR', 'eu'),
    ('usa',          '^GSPC',       'S&P 500',                'USD', 'us'),
    ('usa',          '^NDX',        'Nasdaq 100',             'USD', 'us'),
    ('usa',          '^DJI',        'Dow Jones',              'USD', 'us'),
    ('usa',          '^RUT',        'Russell 2000',           'USD', 'us'),
    ('asia',         '^N225',       'Nikkei 225',             'JPY', 'jp'),
    ('asia',         '^HSI',        'Hang Seng',              'HKD', 'cn'),
    ('asia',         '000001.SS',   'Shanghai Composite',     'CNY', 'cn'),
    ('asia',         '^KS11',       'KOSPI',                  'KRW', 'kr'),
    ('cambi',        'EURUSD=X',    'Euro / Dollaro',         'rate','fx'),
    ('cambi',        'EURCHF=X',    'Euro / Franco svizzero', 'rate','fx'),
    ('cambi',        'EURGBP=X',    'Euro / Sterlina',        'rate','fx'),
    ('cambi',        'EURJPY=X',    'Euro / Yen',             'rate','fx'),
    ('cambi',        'USDJPY=X',    'Dollaro / Yen',          'rate','fx'),
    ('materie_prime','GC=F',        'Oro',                    'USD', 'comm_us'),
    ('materie_prime','SI=F',        'Argento',                'USD', 'comm_us'),
    ('materie_prime','BZ=F',        'Petrolio Brent',         'USD', 'comm_eu'),
    ('materie_prime','CL=F',        'Petrolio WTI',           'USD', 'comm_us'),
    ('materie_prime','TTF=F',       'Gas TTF (€/MWh)',        'EUR', 'comm_eu'),
    ('materie_prime','HG=F',        'Rame',                   'USD', 'comm_us'),
    ('vol_cripto',   '^VIX',        'VIX',                    'idx', 'us'),
    ('vol_cripto',   'BTC-USD',     'Bitcoin',                'USD', 'crypto'),
    ('vol_cripto',   'ETH-USD',     'Ether',                  'USD', 'crypto'),
    # US Bond yield tickers (Yahoo Finance)
    ('tassi',        '2YY=F',       'Treasury 2 anni',        'pct', 'rate_us'),
    ('tassi',        '^TNX',        'Treasury 10 anni',       'pct', 'rate_us'),
]

_specchio_cache_lock = threading.Lock()
_specchio_cache_data = None
_specchio_cache_ts   = 0.0
_SPECCHIO_TTL_OPEN   = 60    # usato solo nel check all_ready alla fine del calcolo
_SPECCHIO_TTL_CLOSED = 300

_SPECCHIO_SNAPSHOT_URL = (
    'https://raw.githubusercontent.com/roberto4871-dotcom/monitor-mercati/'
    'dati-segnali/specchio/ultimo.json'
)


def _specchio_startup_load():
    """All'avvio, popola la cache con l'ultimo specchio salvato su dati-segnali."""
    global _specchio_cache_data, _specchio_cache_ts
    try:
        import urllib.request as _urq
        with _urq.urlopen(_SPECCHIO_SNAPSHOT_URL, timeout=10) as _r:
            data = json.loads(_r.read().decode())
        # Accetta solo se ha almeno italia e europa
        if not data.get('italia') and not data.get('europa'):
            raise ValueError('snapshot vuoto')
        with _specchio_cache_lock:
            _specchio_cache_data = data
            _specchio_cache_ts   = 0.0  # forza ricalcolo alla prima iterazione del loop
        print('[specchio] snapshot caricato da dati-segnali (cold-start OK)')
        # Ripristina _de10y_sync (fallback intraday spread sync)
        _bs = data.get('_bund_sync')
        if _bs and _bs.get('yield'):
            try:
                _ts = None
                if _bs.get('ts'):
                    _ts = datetime.datetime.fromisoformat(_bs['ts'])
                with _bond_state_lock:
                    _bond_state['de10y_at_btp_sync'] = {'yield': _bs['yield'], 'ts': _ts}
                print(f'[specchio] de10y_sync ripristinato: {_bs["yield"]} (ts={_bs.get("ts","?")})')
            except Exception as _e2:
                print(f'[specchio] de10y_sync ripristino fallito: {_e2}')
        # Ripristina snapshot chiusura ufficiale (prezzi e var_oggi corretti dopo riavvio)
        _sn = data.get('_official_snap')
        _sn_prev = data.get('_official_snap_prev')
        if _sn and _sn.get('cnbc'):
            with _bond_state_lock:
                _bond_state['official_close_snap'] = _sn
            print(f'[specchio] official_snap ripristinato: {_sn.get("date")} '
                  f'IT10Y={_sn.get("cnbc",{}).get("IT10Y-IT",{}).get("yield")}')
        if _sn_prev and _sn_prev.get('cnbc'):
            with _bond_state_lock:
                # Non sovrascrivere il seed 17/12 se il file ha un prev precedente
                _existing_prev = _bond_state.get('official_close_snap_prev', {})
                if not _existing_prev.get('cnbc') or _sn_prev.get('date', '') > _existing_prev.get('date', ''):
                    _bond_state['official_close_snap_prev'] = _sn_prev
                    print(f'[specchio] official_snap_prev ripristinato: {_sn_prev.get("date")}')
    except Exception as e:
        print(f'[specchio] startup load fallito: {e}')


def _specchio_market_open(exchange, now_utc):
    """True se il mercato/segmento è aperto in questo momento."""
    if now_utc.weekday() >= 5:   # sabato/domenica
        return False
    h = now_utc.hour + now_utc.minute / 60.0
    if exchange in ('eu', 'comm_eu'):
        return 7.0 <= h < 16.5
    if exchange == 'us':
        return 14.5 <= h < 21.0
    if exchange == 'comm_us':
        return 1.0 <= h < 21.0   # CME quasi 24h, slot principale
    if exchange == 'jp':
        return 0.0 <= h < 6.5
    if exchange in ('cn', 'kr'):
        return 1.5 <= h < 8.0
    if exchange == 'fx':
        return 7.0 <= h < 21.0
    if exchange == 'crypto':
        return True
    if exchange == 'rate_us':
        return 14.5 <= h < 21.0
    return False


def _spx_bisect(dates_sorted, closes_sorted, target_date):
    """Ultima chiusura <= target_date (ricerca binaria)."""
    idx = _bisect.bisect_right(dates_sorted, target_date) - 1
    return closes_sorted[idx] if idx >= 0 else None


def _fetch_stooq_bond(ticker, n_days=365):
    """Scarica dati EOD rendimenti obbligazionari da Stooq.com.
    Ritorna lista di (date_str, yield_pct) ordinata cronologicamente, o None.
    """
    today = datetime.date.today()
    start = (today - datetime.timedelta(days=n_days)).strftime('%Y%m%d')
    end   = today.strftime('%Y%m%d')
    url   = (f'https://stooq.com/q/d/l/?s={ticker.lower()}'
             f'&d1={start}&d2={end}&i=d')
    try:
        req = urllib.request.Request(url, headers={
            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 '
                          '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Accept': 'text/csv,text/plain,*/*',
        })
        with urllib.request.urlopen(req, timeout=20) as resp:
            content = resp.read().decode('utf-8', errors='replace')
        lines = content.strip().split('\n')
        if len(lines) < 2 or 'No data' in content or 'Date' not in lines[0]:
            return None
        rows = []
        for line in lines[1:]:
            parts = line.strip().split(',')
            if len(parts) >= 5:
                try:
                    rows.append((parts[0], float(parts[4])))
                except (ValueError, IndexError):
                    pass
        return rows if len(rows) >= 5 else None
    except Exception as e:
        print(f'[stooq] {ticker}: {e}')
        return None


# Persistent EU bond yield history: {sym: {date_str: yield_pct}}
# Seeded with Dec 31, 2025 reference yields (verify against official sources).
# Filled in by daily _fetch_cnbc_bonds() calls: accumulates today + yesterday.
_cnbc_bond_hist: dict = {}
_cnbc_bond_hist_lock = threading.Lock()

_BOND_HIST_SEED = {
    # Reference closing yields (%) at key dates – sources in comments
    # Dec 30 2025: Radiocor/Il Sole 24 Ore (IT10Y), derived spread (DE10Y),
    #   Banque de France (FR10Y), TradingView Dec 29 (IT2Y/5Y/30Y), ECB AAA YC (DE2Y)
    # Nov 30 2026 & Dec 11 2026: ANSA (IT10Y/DE10Y/spread), Tradeweb (FR10Y),
    #   btpanalisi.it + ECB YC (IT2Y/5Y/30Y/DE2Y), Advisor Perspectives (US Treasury Dec 11)
    # 18/12/2026: ultimi valori CNBC (18:00) / Yahoo ^TNX dello Specchio del 18/12: riferimento per la settimana dal 21/12
    # 17/12/2026: chiusure ufficiali MTS/ANSA verificate (IT10Y=4.20%, DE10Y=3.19%, spread=100.8pb)
    'IT10Y-IT': {'2025-12-30': 3.52, '2026-11-30': 4.26, '2026-12-11': 4.13, '2026-12-17': 4.20, '2026-12-18': 4.1907},
    'IT2Y-IT':  {'2025-12-30': 2.30, '2026-11-30': 3.32, '2026-12-11': 3.19, '2026-12-17': 3.44, '2026-12-18': 3.2921},
    'IT5Y-IT':  {'2025-12-30': 2.89, '2026-11-30': 3.74, '2026-12-11': 3.61, '2026-12-17': 3.74, '2026-12-18': 3.6894},
    'IT30Y-IT': {'2025-12-30': 4.42, '2026-11-30': 4.88, '2026-12-11': 4.75, '2026-12-17': 4.89, '2026-12-18': 4.8977},
    'DE10Y-DE': {'2025-12-30': 2.86, '2026-11-30': 3.25, '2026-12-11': 3.12, '2026-12-17': 3.19, '2026-12-18': 3.1737},
    'DE2Y-DE':  {'2025-12-30': 2.05, '2026-11-30': 2.97, '2026-12-11': 2.88, '2026-12-17': 3.08, '2026-12-18': 3.0493},
    'FR10Y-FR': {'2025-12-30': 3.57, '2026-11-30': 4.64, '2026-12-11': 4.41, '2026-12-17': 4.53, '2026-12-18': 4.5172},
    # US Treasury ^TNX (from yfinance / Briefing.com / Advisor Perspectives)
    'TNX':      {'2025-12-30': 4.13, '2026-11-30': 4.93, '2026-12-11': 4.88, '2026-12-18': 4.979},
}
# Prime the history with all seeds
for _bsym, _dates in _BOND_HIST_SEED.items():
    _cnbc_bond_hist.setdefault(_bsym, {}).update(_dates)


def _fetch_cnbc_bonds():
    """Fetches IT10Y, IT2Y, IT5Y, IT30Y, DE10Y, DE2Y, FR10Y from CNBC (single call).
    Returns dict: {'IT10Y-IT': {'yield':float, 'time':datetime, 'prev':float, 'change':float}, ...}
    Also updates _cnbc_bond_hist with today's and yesterday's yields.
    """
    url = ('https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol'
           '?symbols=IT10Y-IT%7CIT2Y-IT%7CIT5Y-IT%7CIT30Y-IT%7CDE10Y-DE%7CDE2Y-DE%7CFR10Y-FR'
           '&requestMethod=itv&noform=1&partnerId=2&fund=1&exthrs=1&output=json')
    try:
        req = urllib.request.Request(url, headers={
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept': 'application/json,*/*',
            'Referer': 'https://www.cnbc.com/',
        })
        with urllib.request.urlopen(req, timeout=12) as r:
            d = json.loads(r.read().decode())
        quotes = d.get('FormattedQuoteResult', {}).get('FormattedQuote', [])
        result = {}
        for q in quotes:
            sym = q.get('symbol', '')
            if not sym:
                continue
            def _pct(s):
                try:
                    return round(float(str(s).strip().rstrip('%')), 4)
                except Exception:
                    return None
            yld  = _pct(q.get('last', ''))
            prev = _pct(q.get('previous_day_closing', ''))
            chg  = _pct(q.get('change', ''))
            ts   = None
            ts_s = q.get('last_time', '')
            if ts_s:
                try:
                    ts = datetime.datetime.fromisoformat(ts_s)
                except Exception:
                    pass
            if yld is not None:
                result[sym] = {'yield': yld, 'time': ts, 'prev': prev, 'change': chg}
        # Update persistent history
        today_str = datetime.date.today().isoformat()
        with _cnbc_bond_hist_lock:
            for sym, data in result.items():
                if data.get('yield') is not None:
                    _cnbc_bond_hist.setdefault(sym, {})[today_str] = data['yield']
                if data.get('prev') is not None:
                    # Determine previous session date from timestamp or walk back 1-3 days
                    if data.get('time'):
                        prev_dt = data['time'].date()
                        for _back in range(1, 4):
                            pd = (prev_dt - datetime.timedelta(days=_back)).isoformat()
                            if pd not in _cnbc_bond_hist.get(sym, {}):
                                _cnbc_bond_hist.setdefault(sym, {})[pd] = data['prev']
                                break
                    else:
                        for _back in range(1, 4):
                            pd = (datetime.date.today() - datetime.timedelta(days=_back)).isoformat()
                            if pd not in _cnbc_bond_hist.get(sym, {}):
                                _cnbc_bond_hist.setdefault(sym, {})[pd] = data['prev']
                                break
        return result
    except Exception as _e:
        print(f'[cnbc_bonds] {_e}')
        return {}


def _fetch_specchio_one(args):
    """Scarica dati per un simbolo. Usa fast_info per prezzo real-time e info per timestamp."""
    sym, nome, valuta, exchange = args
    try:
        import math as _m, datetime as _dt
        today = _dt.date.today()
        tk    = yf.Ticker(sym)
        # Future: prezzo e timestamp live dal contratto di riferimento (il continuo di Yahoo puo' essere sul mese dopo)
        _tk_live = tk
        if sym in _FRONT_UFFICIALE:
            try:
                _seg = _segmenti_front(sym, today, 1)
                _fc = _seg[0][0] if _seg else None
                if _fc:
                    _tk_live = yf.Ticker(_fc)
                    _fl = getattr(_tk_live.fast_info, 'last_price', None)
                    if _fl is None or (isinstance(_fl, float) and _m.isnan(_fl)):
                        _tk_live = tk
            except Exception:
                _tk_live = tk

        # 1. Prezzo attuale (fast_info = 1 chiamata veloce)
        fi = _tk_live.fast_info
        last_price = getattr(fi, 'last_price', None)
        if last_price is None or (isinstance(last_price, float) and _m.isnan(last_price)):
            return None
        # Settlement ufficiale della seduta precedente (congelato al momento del settlement,
        # non aggiornato in real-time come la barra daily durante la sessione in corso).
        # Usato come base di OGGI per evitare OGGI=0% all'apertura di sessione.
        _rm_prev = getattr(fi, 'regular_market_previous_close', None)
        if isinstance(_rm_prev, float) and _m.isnan(_rm_prev):
            _rm_prev = None

        # 2. Timestamp ultimo prezzo → ora italiana
        ora_dato    = '--:--'
        trade_date  = today.isoformat()
        _rmt_dt_utc = None   # datetime UTC dell'ultimo tick (per calcolo età)
        try:
            info_d  = _tk_live.info or {}
            rmt     = info_d.get('regularMarketTime')
            if rmt:
                dt_utc      = _dt.datetime.fromtimestamp(rmt, tz=_dt.timezone.utc)
                _rmt_dt_utc = dt_utc
                try:
                    import pytz as _tz
                    dt_local = dt_utc.astimezone(_tz.timezone('Europe/Rome'))
                except ImportError:
                    dt_local = dt_utc + _dt.timedelta(hours=1)
                trade_date = dt_local.date().isoformat()
                if trade_date < today.isoformat():
                    # dato di ieri o precedente: "ieri 11/12" o "GG/MM"
                    _d = _dt.date.fromisoformat(trade_date)
                    _diff = (today - _d).days
                    ora_dato = f'ieri {_d.day:02d}/{_d.month:02d}' if _diff == 1 else f'{_d.day:02d}/{_d.month:02d}'
                else:
                    ora_dato = dt_local.strftime('%H:%M')
        except Exception:
            pass

        # 3. Serie storica per OGGI/settimana/mese/YTD
        start = _dt.date(today.year - 1, 12, 15).isoformat()
        end   = (today + _dt.timedelta(days=1)).isoformat()
        h = tk.history(start=start, end=end, auto_adjust=False)
        if h is None or h.empty:
            return None
        h = h.dropna(subset=['Close'])
        if h.empty:
            return None
        dates_all  = [d.date().isoformat() for d in h.index]
        closes_all = list(h['Close'])
        closes_raw = list(closes_all)   # copia raw PRIMA del riallineamento (usata per YTD)

        # Riallineamento futures dalla tabella effettiva (fissa + auto-rilevata)
        _eff_roll = _get_effective_roll_entries(sym)
        for _sw, _bas in _eff_roll:
            for _j, _d in enumerate(dates_all):
                if _d < _sw:
                    closes_all[_j] += _bas

        # prev_close = ultima chiusura ufficiale PRIMA di oggi.
        # Per i futures (non cripto), salta eventuali barre sab/dom:
        # le sessioni overnight COMEX/ICE vengono a volte etichettate
        # con la data di apertura domenicale invece del settlement lunedì.
        # Le cripto hanno barre genuine sabato/domenica: non saltare.
        today_str = today.isoformat()
        _prev_bars = [(d, c) for d, c in zip(dates_all, closes_all) if d < today_str]
        if not _prev_bars:
            return None  # nessuna barra precedente
        if exchange != 'crypto':
            while len(_prev_bars) >= 2 and _dt.date.fromisoformat(_prev_bars[-1][0]).weekday() >= 5:
                _prev_bars = _prev_bars[:-1]
        prev_close = _prev_bars[-1][1]
        # Base OGGI: preferisci il settlement ufficiale di fast_info (non aggiornato in real-time);
        # se non disponibile, cade sulla barra daily (che può essere live durante la sessione).
        base_data  = _prev_bars[-1][0]                       # data della sessione precedente (ISO)
        base_prev  = _rm_prev if _rm_prev is not None else prev_close

        # Stale fast_info fix (non-futures): dopo un cold-start Railway, fast_info.last_price
        # può restituire la chiusura di ieri anche se history ha già la barra di oggi
        # (tipico per ^FCHI, ^SSMI, ^GDAXI dopo le 17:30). In questo caso usa la barra storica.
        if not sym.endswith('=F') and trade_date < today_str:
            _today_idx = [i for i, d in enumerate(dates_all) if d == today_str]
            if _today_idx:
                _ti = _today_idx[-1]
                last_price = closes_all[_ti]
                trade_date = today_str
                base_prev  = prev_close   # chiusura ieri da history, più affidabile di fast_info stale
                try:
                    _h_dt_utc = h.index[_ti].to_pydatetime()
                    if _h_dt_utc.tzinfo is None:
                        import pytz as _tz2
                        _h_dt_utc = _tz2.timezone('UTC').localize(_h_dt_utc)
                    try:
                        import pytz as _tz2
                        ora_dato = _h_dt_utc.astimezone(_tz2.timezone('Europe/Rome')).strftime('%H:%M')
                    except ImportError:
                        ora_dato = (_h_dt_utc + _dt.timedelta(hours=1)).strftime('%H:%M')
                except Exception:
                    ora_dato = 'chiusura'

        # Stale-bar retry: se l'ultima barra è più vecchia dell'ultimo giorno lavorativo
        # (es. TTF=F / BZ=F: il bar daily arriva in ritardo da yfinance dopo la chiusura
        # serale), riprova con un fetch breve per recuperare la barra mancante.
        _prev_bday = today - _dt.timedelta(days=1)
        while _prev_bday.weekday() >= 5:
            _prev_bday -= _dt.timedelta(days=1)
        if _dt.date.fromisoformat(base_data) < _prev_bday:
            try:
                h2 = yf.Ticker(sym).history(
                    start=(_prev_bday - _dt.timedelta(days=5)).isoformat(),
                    end=(today + _dt.timedelta(days=1)).isoformat(),
                    auto_adjust=False)
                if h2 is not None and not h2.empty:
                    h2 = h2.dropna(subset=['Close'])
                    _d2 = [_x.date().isoformat() for _x in h2.index]
                    _c2 = list(h2['Close'])
                    for _sw, _bas in _get_effective_roll_entries(sym):
                        for _j, _dj in enumerate(_d2):
                            if _dj < _sw:
                                _c2[_j] += _bas
                    _pb2 = [(_d, _c) for _d, _c in zip(_d2, _c2) if _d < today_str]
                    if exchange != 'crypto':
                        while len(_pb2) >= 2 and _dt.date.fromisoformat(_pb2[-1][0]).weekday() >= 5:
                            _pb2 = _pb2[:-1]
                    if _pb2 and _pb2[-1][0] > base_data:
                        _prev_bars = _pb2
                        prev_close = _prev_bars[-1][1]
                        base_data  = _prev_bars[-1][0]
                        base_prev  = prev_close  # barra fresca > fast_info stale
            except Exception:
                pass

        # 4. Date di riferimento
        yr_start      = _dt.date(today.year - 1, 12, 31)   # 31 dic anno precedente
        # Venerdi' di riferimento: venerdi' contro venerdi' precedente anche nel weekend.
        # Si parte dalla data dell'ultimo dato (non da oggi) tranne che per le cripto (24/7).
        _ref_day = today
        if exchange != 'crypto':
            try:
                _ref_day = min(today, _dt.date.fromisoformat(trade_date))
            except Exception:
                pass
        last_friday   = _venerdi_riferimento(_ref_day)
        prev_month_end = today.replace(day=1) - _dt.timedelta(days=1)

        yr_p    = _spx_bisect(dates_all, closes_raw,  yr_start.isoformat())  # raw: no rollover adj per YTD
        week_p  = _spx_bisect(dates_all, closes_all, last_friday.isoformat())
        month_p = _spx_bisect(dates_all, closes_all, prev_month_end.isoformat())

        # 5+6. Mercato aperto e variazioni
        def pct(a, b):
            if a is None or b is None or b == 0: return None
            return round((a / b - 1) * 100, 2)

        is_rate     = (valuta == 'pct')
        now_utc     = datetime.datetime.utcnow()
        aperto      = _specchio_market_open(exchange, now_utc)
        ritardo_min = -1 if (aperto and trade_date < today.isoformat()) else None

        # Età del timestamp del prezzo live (minuti); 9999 se non disponibile
        _now_aware  = _dt.datetime.now(_dt.timezone.utc)
        _rmt_age    = ((_now_aware - _rmt_dt_utc).total_seconds() / 60
                       if _rmt_dt_utc is not None else 9999)

        # Futures retry: barra di oggi mancante (chiuso) o prezzo live > 30 min
        # (ICE/NYM: BZ=F e TTF=F aggiornano ogni 30-60 min su Yahoo Finance).
        # Fetch breve con start=oggi: cache-key diverso → supera i dati stale.
        _had_fresh_retry = False
        if sym.endswith('=F'):
            _needs_fresh = (
                (aperto and (trade_date < today_str or _rmt_age > 30)) or
                (not aperto and not any(d == today_str for d in dates_all))
            )
            if _needs_fresh:
                try:
                    _h_fr = yf.Ticker(sym).history(
                        start=today_str,
                        end=(today + _dt.timedelta(days=1)).isoformat(),
                        auto_adjust=False)
                    if _h_fr is not None and not _h_fr.empty:
                        _h_fr = _h_fr.dropna(subset=['Close'])
                        _d_fr = [_x.date().isoformat() for _x in _h_fr.index]
                        _c_fr = list(_h_fr['Close'])
                        for _sw, _bas in _get_effective_roll_entries(sym):
                            for _j, _dj in enumerate(_d_fr):
                                if _dj < _sw:
                                    _c_fr[_j] += _bas
                        _fr_today = [(_d, _c) for _d, _c in zip(_d_fr, _c_fr)
                                     if _d == today_str]
                        if _fr_today:
                            if aperto:
                                # Stale-live: aggiorna last_price dal bar di oggi
                                last_price = _fr_today[-1][1]
                                trade_date = today_str
                                _had_fresh_retry = True
                            else:
                                # Today-bar: aggiunge la barra a dates_all/closes_all
                                dates_all  = dates_all  + [_fr_today[-1][0]]
                                closes_all = closes_all + [_fr_today[-1][1]]
                except Exception:
                    pass

        # Regola unificata per tutti i futures (sym=*=F):
        #   DATO VIVO   (aperto, trade oggi): ULTIMO = last_price live;
        #               base OGGI = settlement ultima seduta chiusa (_prev_bars[-1]).
        #   DATO FERMO  (chiuso OPPURE aperto ma trade_date < oggi):
        #               ULTIMO = settlement ultima seduta disponibile;
        #               base OGGI = settlement seduta precedente.
        #               → dato_fermo=True, label "chius. DD/MM".
        # Per indici, tassi, cambi e cripto il ramo è invariato.
        _is_futures  = sym.endswith('=F')
        # Stale se trade di ieri OPPURE futures con rmt > 30 min senza retry riuscito
        _live_stale  = aperto and (
            trade_date < today_str or
            (_is_futures and _rmt_age > 30 and not _had_fresh_retry)
        )
        _dato_fermo_ore = None

        if not is_rate and _is_futures:
            # Per il mercato chiuso, prova a includere la barra di oggi se disponibile
            # (settlement della seduta appena conclusa, ad es. TTF/BZ=F dopo le 17:30/23:00).
            if not aperto:
                _today_bars_fut = [(d, c) for d, c in zip(dates_all, closes_all)
                                   if d == today_str]
                _pb_full = _prev_bars + _today_bars_fut
            else:
                _today_bars_fut = []
                _pb_full = _prev_bars

            if _live_stale or not aperto:
                # Nessun dato live: mostra ultimo settlement disponibile
                _settle   = _pb_full[-1][1]
                _settle_d = _pb_full[-1][0]
                prezzo_out = round(_settle, 4)
                if len(_pb_full) >= 2:
                    _pp           = _pb_full[-2][1]
                    _ppd          = _pb_full[-2][0]
                    var_oggi      = pct(_settle, _pp)
                    base_out      = round(_pp, 4)
                    base_data_out = _ppd
                else:
                    var_oggi      = None
                    base_out      = round(_settle, 4)
                    base_data_out = _settle_d
                var_sett = pct(_settle, week_p)
                var_mese = pct(_settle, month_p)
                var_ytd  = pct(_settle, yr_p)
                # Fermo se stale (aperto senza dati live) o chiuso senza barra di oggi
                _has_today = (not aperto) and bool(_today_bars_fut)
                if _live_stale or not _has_today:
                    _d_s = _dt.date.fromisoformat(_settle_d)
                    _dato_fermo_ore = f'chius. {_d_s.day:02d}/{_d_s.month:02d}'
            else:
                # Dati live: prezzo in corso, base = settlement ultima seduta chiusa
                _settle   = _prev_bars[-1][1]
                _settle_d = _prev_bars[-1][0]
                prezzo_out    = round(last_price, 4)
                base_out      = round(_settle, 4)
                base_data_out = _settle_d
                var_oggi      = pct(last_price, _settle)
                var_sett      = pct(last_price, week_p)
                var_mese      = pct(last_price, month_p)
                var_ytd       = pct(last_price, yr_p)
        else:
            # Non-futures: comportamento originale (indici, tassi, cambi, cripto...)
            prezzo_out    = round(last_price, 4)
            base_out      = round(base_prev, 4)
            base_data_out = base_data
            if is_rate:
                var_oggi = round((last_price - base_prev)  * 100, 1)
                var_sett = round((last_price - week_p)  * 100, 1) if week_p  else None
                var_mese = round((last_price - month_p) * 100, 1) if month_p else None
                var_ytd  = round((last_price - yr_p)    * 100, 1) if yr_p    else None
            else:
                var_oggi = pct(last_price, base_prev)
                var_sett = pct(last_price, week_p)
                var_mese = pct(last_price, month_p)
                var_ytd  = pct(last_price, yr_p)

        return {
            'simbolo':        sym,
            'nome':           nome,
            'valuta':         valuta,
            'prezzo':         prezzo_out,
            'data_dato':      trade_date,
            'ora_dato':       ora_dato,
            'mercato_aperto': aperto,
            'ritardo_min':    ritardo_min,
            'dato_fermo':     _dato_fermo_ore is not None,
            'dato_fermo_ore': _dato_fermo_ore,
            'var_oggi':       var_oggi,
            'var_oggi_tipo':  'pb' if is_rate else 'pct',
            'base_prev':      base_out,
            'base_data':      base_data_out,
            'var_sett':       var_sett,
            'var_mese':       var_mese,
            'var_ytd':        var_ytd,
            'var_ytd_eur':    None,
        }
    except Exception as e:
        print(f'[specchio] {sym}: {e}')
        return None


def _handle_specchio_api(_force=False):
    global _specchio_cache_data, _specchio_cache_ts
    now_utc = datetime.datetime.utcnow()

    # Il loop background mantiene la cache sempre fresca.
    # Serve dalla cache immediatamente; calcola solo se cache vuota (startup load fallita)
    # oppure se chiamato dal loop stesso (_force=True).
    if not _force:
        with _specchio_cache_lock:
            if _specchio_cache_data is not None:
                return _specchio_cache_data
        # Cache vuota: primo calcolo bloccante (accade al più una volta per processo)

    # 1. Scarica tutti i simboli in parallelo
    from concurrent.futures import ThreadPoolExecutor as _TPE
    args_list = [(sym, nome, valuta, exch)
                 for _, sym, nome, valuta, exch in _SPECCHIO_SYMS]

    results_map = {}
    with _TPE(max_workers=12) as pool:
        futs = {pool.submit(_fetch_specchio_one, a): a[0] for a in args_list}
        for fut, sym in futs.items():
            try:
                r = fut.result(timeout=30)
                if r:
                    results_map[sym] = r
            except Exception as e:
                print(f'[specchio] timeout/error {sym}: {e}')

    # 2. Calcola var_ytd_eur per strumenti USD (usa EURUSD history già scaricata)
    eurusd = results_map.get('EURUSD=X')
    if eurusd:
        # Scarica EURUSD history per calcolo YTD in EUR
        try:
            today = datetime.date.today()
            start_yr = datetime.date(today.year - 1, 12, 20).isoformat()
            h_eu = yf.Ticker('EURUSD=X').history(
                start=start_yr, end=(today + datetime.timedelta(days=1)).isoformat(),
                auto_adjust=False).dropna(subset=['Close'])
            if not h_eu.empty:
                eu_dates  = [d.date().isoformat() for d in h_eu.index]
                eu_closes = list(h_eu['Close'])
                yr_start  = (datetime.date(today.year, 1, 1) - datetime.timedelta(days=1)).isoformat()
                eu_ytd0   = _spx_bisect(eu_dates, eu_closes, yr_start)
                eu_now    = eu_closes[-1]
                for sym, r in results_map.items():
                    if r['valuta'] == 'USD' and eu_ytd0 and eu_now:
                        # YTD asset in EUR = YTD asset in USD adjusted for EUR/USD change
                        p_ytd0 = _spx_bisect(eu_dates, eu_closes, yr_start)  # already computed
                        # We need sym's ytd0 price — not stored in results_map directly
                        # Use: ytd_eur = (1 + ytd_usd/100) * (eu_ytd0 / eu_now) - 1
                        if r.get('var_ytd') is not None:
                            ytd_usd = r['var_ytd'] / 100
                            fx_chg  = (eu_ytd0 / eu_now) - 1  # EUR strengthened = negative for USD
                            ytd_eur = ((1 + ytd_usd) * (1 + fx_chg) - 1) * 100
                            r['var_ytd_eur'] = round(ytd_eur, 2)
        except Exception as e:
            print(f'[specchio] ytd_eur: {e}')

    # 3. Bond yields europei dalla curva dei titoli (bond monitor) + ECB YC per storico
    tassi_blocco = []
    _bond_yields = {}

    _today_obj = datetime.date.today()

    # ── 3a. Curva titoli (BTP/Bund/OAT) dal bond monitor ────────────────────────
    # Prezzi di mercato MOT/Euronext, stessa fonte usata dal Termometro.
    # Dati aggiornati dal thread di refresh bond (prezzo chiusura del giorno).
    with _bond_state_lock:
        _bonds_snap         = list(_bond_state.get('bonds') or [])
        _bond_last_upd      = _bond_state.get('last_update')
        _cnbc_data          = _bond_state.get('cnbc_bonds', {})
        _de10y_sync         = _bond_state.get('de10y_at_btp_sync')
        _official_snap      = dict(_bond_state.get('official_close_snap') or {})
        _official_snap_prev = dict(_bond_state.get('official_close_snap_prev') or {})

    _bond_curve = _bond_yield_curve(_bonds_snap) if _bonds_snap else {}

    # Titoli di riferimento on-the-run per BTP 10Y e Bund 10Y
    _REF_BTP10  = {'isin': 'IT0005729931', 'nome': 'BTP 1/10/2036 4%'}
    _REF_BUND10 = {'isin': 'DE000BU2Z072', 'nome': 'Bund 15/8/2036 3%'}

    # Fonte primaria: CNBC (singola chiamata → stessa ora per tutti e tre i tassi).
    # Regola spread: si mostra solo se IT10Y e DE10Y hanno timestamp entro 15 minuti.
    _cnbc_it   = _cnbc_data.get('IT10Y-IT', {})
    _cnbc_it2  = _cnbc_data.get('IT2Y-IT',  {})
    _cnbc_it5  = _cnbc_data.get('IT5Y-IT',  {})
    _cnbc_it30 = _cnbc_data.get('IT30Y-IT', {})
    _cnbc_de   = _cnbc_data.get('DE10Y-DE', {})
    _cnbc_de2  = _cnbc_data.get('DE2Y-DE',  {})
    _cnbc_fr   = _cnbc_data.get('FR10Y-FR', {})

    def _cnbc_ts_ok(a, b):
        t_a = a.get('time'); t_b = b.get('time')
        if t_a and t_b:
            return abs((t_a - t_b).total_seconds()) <= 900
        return bool(a.get('yield') and b.get('yield'))

    # Snapshot chiusura ufficiale: attivo dopo 17:35 ora italiana = 16:35 UTC in inverno,
    # 15:35 UTC in estate (MTS chiude alle 17:30). Usa Europe/Rome per l'ora legale.
    _now_utc_tmp  = datetime.datetime.utcnow()
    _today_snap_s = _now_utc_tmp.date().isoformat()
    try:
        import pytz as _tz_snap
        _now_italy = _now_utc_tmp.replace(tzinfo=datetime.timezone.utc).astimezone(
            _tz_snap.timezone('Europe/Rome'))
    except Exception:
        _now_italy = _now_utc_tmp + datetime.timedelta(hours=1)  # CET fallback
    _eu_mkt_closed = (_now_italy.hour > 17 or (_now_italy.hour == 17 and _now_italy.minute >= 35))
    _use_snap      = _eu_mkt_closed and _official_snap.get('date') == _today_snap_s

    def _snap_yield(sym):
        """Rendimento da snapshot chiusura (None se non disponibile o mercato aperto)."""
        if _use_snap:
            return _official_snap.get('cnbc', {}).get(sym, {}).get('yield')
        return None

    def _snap_var_oggi(cur_yld, sym):
        """var_oggi come (snap_oggi - snap_ieri) × 100 pb; None se dati mancanti."""
        if _use_snap and cur_yld is not None:
            prev_y = _official_snap_prev.get('cnbc', {}).get(sym, {}).get('yield')
            if prev_y is not None:
                return round((cur_yld - prev_y) * 100, 1)
        return None

    _ref_btp10_yld  = _snap_yield('IT10Y-IT') or _cnbc_it.get('yield')
    # DE10Y: usa il dato CNBC direttamente, senza vincolo di sincronizzazione.
    # Il vincolo dei 15 min era pensato per lo spread intraday; a chiusura
    # i timestamp di IT10Y e DE10Y divergono naturalmente (mercati diversi).
    _ref_bund10_yld = _cnbc_de.get('yield')
    _bund10_dato_fermo = False
    _bund10_hist_date  = None
    if _ref_bund10_yld is None:
        # Fallback: ultimo valore noto da _cnbc_bond_hist (es. CNBC irraggiungibile)
        with _cnbc_bond_hist_lock:
            _hist_de = dict(_cnbc_bond_hist.get('DE10Y-DE', {}))
        if _hist_de:
            _bund10_hist_date  = max(_hist_de.keys())
            _ref_bund10_yld    = _hist_de[_bund10_hist_date]
            _bund10_dato_fermo = True
    _ref_oat10_yld  = _cnbc_fr.get('yield')

    # Fallback BTP: ISIN bond monitor se CNBC non disponibile
    if _ref_btp10_yld is None:
        for _b in _bonds_snap:
            if _b.get('isin') == _REF_BTP10['isin'] and _b.get('yield') is not None:
                _ref_btp10_yld = _b['yield']
                break

    def _interp_yield(pts, target_yrs):
        """Interpolazione lineare della curva a una scadenza precisa."""
        if not pts:
            return None
        pts_s = sorted(pts, key=lambda x: x[0])
        below = [(y, v) for y, v in pts_s if y <= target_yrs]
        above = [(y, v) for y, v in pts_s if y > target_yrs]
        if not below: return above[0][1] if above else None
        if not above: return below[-1][1]
        y1, v1 = below[-1]; y2, v2 = above[0]
        if y2 == y1: return v1
        t = (target_yrs - y1) / (y2 - y1)
        return round(v1 + t * (v2 - v1), 3)

    # Ora del dato bond: da CNBC (IT10Y timestamp) oppure default "chius. 17:30"
    _bond_ora = 'chius. 17:30'
    _bond_data_dato = _today_obj.isoformat()
    _cnbc_ref_ts = _cnbc_it.get('time') or _cnbc_de.get('time')
    if _cnbc_ref_ts:
        try:
            _bond_data_dato = _cnbc_ref_ts.strftime('%Y-%m-%d')
            _bond_ora       = _cnbc_ref_ts.strftime('%H:%M')
        except Exception:
            pass
    # Se mercato chiuso ma snapshot mancante: segnala l'orario OTC in chiaro
    if _eu_mkt_closed and not _use_snap and _bond_ora != 'chius. 17:30':
        _bond_ora = f'dopo la chiusura, ore {_bond_ora}'

    def _bond_hist_lookup(cnbc_sym, ref_str):
        """Walk backward up to 4 days to find nearest available yield in history."""
        with _cnbc_bond_hist_lock:
            hist = dict(_cnbc_bond_hist.get(cnbc_sym, {}))
        try:
            ref_dt = datetime.date.fromisoformat(ref_str)
        except Exception:
            return None
        for _back in range(0, 5):
            check = (ref_dt - datetime.timedelta(days=_back)).isoformat()
            if check in hist:
                return hist[check]
        return None

    def _bond_vars(cnbc_sym, cur_yld):
        """Return variation dict with bp changes AND absolute reference levels."""
        cnbc_d = _cnbc_data.get(cnbc_sym, {})
        chg = cnbc_d.get('change')
        # Preferisci snapshot per var_oggi (chiusura ufficiale vs CNBC OTC serale)
        _snap_vo = _snap_var_oggi(cur_yld, cnbc_sym)
        var_oggi = _snap_vo if _snap_vo is not None else (round(float(chg) * 100, 1) if chg is not None else None)
        today_dt      = _today_obj
        try:
            _ref_bond = min(_today_obj, datetime.date.fromisoformat(_bond_data_dato))
        except Exception:
            _ref_bond = _today_obj
        last_fri_str  = _venerdi_riferimento(_ref_bond).isoformat()
        last_mend_str = (today_dt.replace(day=1) - datetime.timedelta(days=1)).isoformat()
        ytd_ref_str   = '2025-12-30'
        ref_fri  = _bond_hist_lookup(cnbc_sym, last_fri_str)
        ref_mend = _bond_hist_lookup(cnbc_sym, last_mend_str)
        ref_ytd  = _bond_hist_lookup(cnbc_sym, ytd_ref_str)
        var_sett = round((cur_yld - ref_fri)  * 100, 1) if ref_fri  is not None else None
        var_mese = round((cur_yld - ref_mend) * 100, 1) if ref_mend is not None else None
        var_ytd  = round((cur_yld - ref_ytd)  * 100, 1) if ref_ytd  is not None else None
        return {
            'var_oggi': var_oggi, 'var_sett': var_sett,
            'var_mese': var_mese, 'var_ytd':  var_ytd,
            'ref_fri':  ref_fri,  'ref_mese': ref_mend, 'ref_ytd': ref_ytd,
        }

    def _bond_row(simbolo, nome, tenor_yrs, curve_key, direct_yield=None, nota=None, cnbc_sym=None):
        """Voce tassi da bond monitor (prezzi reali di mercato, stessa ora)."""
        if direct_yield is not None:
            y = direct_yield
        else:
            pts = _bond_curve.get(curve_key, [])
            y = _interp_yield(pts, tenor_yrs)
        if y is None:
            return None
        bv = _bond_vars(cnbc_sym, y) if cnbc_sym else {}
        row = {
            'simbolo':        simbolo,
            'nome':           nome,
            'valuta':         'pct',
            'prezzo':         y,
            'data_dato':      _bond_data_dato,
            'ora_dato':       _bond_ora,
            'mercato_aperto': False,
            'ritardo_min':    None,
            'dato_fermo':     False,
            'dato_fermo_ore': None,
            'var_oggi':       bv.get('var_oggi'),
            'var_oggi_tipo':  'pb',
            'var_sett':       bv.get('var_sett'),
            'var_mese':       bv.get('var_mese'),
            'var_ytd':        bv.get('var_ytd'),
            'ref_fri':        bv.get('ref_fri'),
            'ref_mese':       bv.get('ref_mese'),
            'ref_ytd':        bv.get('ref_ytd'),
            'var_ytd_eur':    None,
            'fonte':          'Bond Monitor',
        }
        if nota:
            row['nota'] = nota
        return row

    # Costruisce le voci tassi EU dalla curva bond / CNBC.
    # IT10Y / DE10Y / FR10Y: da CNBC (fonte omogenea, stesso timestamp).
    # 2Y, 5Y, 30Y: curva interpolata con label "dalla curva".
    # DE10Y: NON usa la curva come fallback — lo spread si mostra solo se BTP e Bund
    #        hanno la stessa ora (fonte CNBC). Se CNBC non disponibile: mostra None ("–").
    _use_cnbc_it   = _cnbc_it.get('yield')   is not None
    _use_cnbc_it2  = _cnbc_it2.get('yield')  is not None
    _use_cnbc_it5  = _cnbc_it5.get('yield')  is not None
    _use_cnbc_it30 = _cnbc_it30.get('yield') is not None
    _use_cnbc_de   = _cnbc_de.get('yield')   is not None   # senza vincolo ts_ok
    _use_cnbc_de2  = _cnbc_de2.get('yield')  is not None
    _use_cnbc_fr   = _cnbc_fr.get('yield')   is not None

    # Dopo chiusura europea: sostituisce CNBC OTC con snapshot 17:30 CET
    _snap_it2  = _snap_yield('IT2Y-IT')
    _snap_it5  = _snap_yield('IT5Y-IT')
    _snap_it30 = _snap_yield('IT30Y-IT')
    _snap_de2  = _snap_yield('DE2Y-DE')
    _snap_fr   = _snap_yield('FR10Y-FR')
    # (sim, nome, years, curve_key, direct_yield, nota, cnbc_required, cnbc_sym)
    _BOND_TARGETS = [
        ('IT2Y',  'BTP 2 anni',   2.0,  'BTP',
             _snap_it2 or _cnbc_it2.get('yield'),
             'riferimento a 2 anni',
             False, 'IT2Y-IT' if (_use_cnbc_it2 or _snap_it2) else None),
        ('IT5Y',  'BTP 5 anni',   5.0,  'BTP',
             _snap_it5 or _cnbc_it5.get('yield'),
             'riferimento a 5 anni',
             False, 'IT5Y-IT' if (_use_cnbc_it5 or _snap_it5) else None),
        ('IT10Y', 'BTP 10 anni',  10.0, 'BTP',  _ref_btp10_yld,
             _REF_BTP10['nome'] if (_use_cnbc_it or _use_snap) else None,
             False, 'IT10Y-IT' if (_use_cnbc_it or _use_snap) else None),
        ('IT30Y', 'BTP 30 anni',  30.0, 'BTP',
             _snap_it30 or _cnbc_it30.get('yield'),
             'riferimento a 30 anni',
             False, 'IT30Y-IT' if (_use_cnbc_it30 or _snap_it30) else None),
        ('DE2Y',  'Bund 2 anni',  2.0,  'Bund',
             _snap_de2 or _cnbc_de2.get('yield'),
             'riferimento a 2 anni',
             False, 'DE2Y-DE' if (_use_cnbc_de2 or _snap_de2) else None),
        ('DE10Y', 'Bund 10 anni', 10.0, 'Bund', _snap_yield('DE10Y-DE') or _ref_bund10_yld,
             _REF_BUND10['nome'],
             False,
             'DE10Y-DE' if (_use_cnbc_de or _use_snap) else None),
        ('FR10Y', 'OAT 10 anni',  10.0, 'OAT',  _snap_fr or _ref_oat10_yld,
             'OAT 25/11/2036 3%' if (_use_cnbc_fr or _snap_fr) else None,
             False, 'FR10Y-FR' if (_use_cnbc_fr or _snap_fr) else None),
    ]

    _bond_fonte = 'CNBC' if (_use_cnbc_it or _use_cnbc_de or _use_snap) else 'Bond Monitor'

    for sim, nome, yrs, ckey, direct_yld, nota, cnbc_req, cnbc_sym in _BOND_TARGETS:
        if cnbc_req and direct_yld is None:
            tassi_blocco.append({
                'simbolo': sim, 'nome': nome, 'valuta': 'pct', 'prezzo': None,
                'data_dato': _bond_data_dato, 'ora_dato': _bond_ora,
                'mercato_aperto': False, 'ritardo_min': None,
                'dato_fermo': False, 'dato_fermo_ore': None,
                'var_oggi': None, 'var_oggi_tipo': 'pb',
                'var_sett': None, 'var_mese': None, 'var_ytd': None,
                'var_ytd_eur': None, 'fonte': 'N/D', 'nota': nota,
            })
            continue
        # Per ora_dato: snapshot usa 'chius. 17:30', altrimenti orario CNBC
        _entry_ora = 'chius. 17:30' if (_use_snap and _snap_yield(cnbc_sym or '')) else _bond_ora
        entry = _bond_row(sim, nome, yrs, ckey, direct_yield=direct_yld, nota=nota, cnbc_sym=cnbc_sym)
        if not entry:
            print(f'[specchio tassi] {sim}: nessun dato dalla curva bond')
            continue
        if direct_yld is not None:
            if _use_snap and _snap_yield(cnbc_sym or '') is not None:
                entry['fonte']    = 'CNBC'    # snapshot da CNBC ore 17:30
                entry['ora_dato'] = 'chius. 17:30'
            elif sim == 'DE10Y' and _bund10_dato_fermo:
                entry['fonte'] = 'storico'
            else:
                entry['fonte'] = 'CNBC'
        if sim == 'DE10Y' and _bund10_dato_fermo and _bund10_hist_date and not _use_snap:
            entry['dato_fermo']     = True
            entry['dato_fermo_ore'] = _bund10_hist_date
        _bond_yields[sim] = entry['prezzo']
        tassi_blocco.append(entry)

    # Spread BTP-Bund 10Y: BTP e Bund devono essere alla stessa ora.
    # - ts_ok (entrambi live e in sync): usa il Bund live corrente
    # - non sync ma _de10y_sync disponibile: usa il Bund catturato all'ultima
    #   sincronia con il BTP (salvato dal bond-refresh quando ts_ok era True)
    # - fallback: usa comunque il Bund live con fonte "N/D"
    btp10_v  = _bond_yields.get('IT10Y')
    bund10_v = _bond_yields.get('DE10Y')  # live per la riga DE10Y

    _bund_for_spread    = None
    _bund_for_spread_ts = None
    _spread_sinc        = False
    _spread_ora         = _bond_ora  # default; aggiornato sotto

    if _use_snap:
        # Snapshot 17:30 CET: BTP e Bund dallo stesso istante → spread ufficiale, nessun drift OTC
        _snap_bund = _snap_yield('DE10Y-DE')
        if _snap_bund and btp10_v:
            _bund_for_spread = _snap_bund
            _spread_sinc     = True
            _spread_ora      = 'chius. 17:30'
    if _bund_for_spread is None:
        if _cnbc_ts_ok(_cnbc_it, _cnbc_de) and bund10_v is not None:
            # Entrambi live e sincronizzati → usa Bund live
            _bund_for_spread    = bund10_v
            _bund_for_spread_ts = _cnbc_de.get('time')
            _spread_sinc        = True
        elif _de10y_sync and _de10y_sync.get('yield') is not None:
            # Dopo chiusura italiana: usa Bund catturato all'ultima sincronia
            _bund_for_spread    = _de10y_sync['yield']
            _bund_for_spread_ts = _de10y_sync.get('ts')
            _spread_sinc        = True
        else:
            # Fallback: Bund live anche se timestamp diversi
            _bund_for_spread    = bund10_v
            _bund_for_spread_ts = _cnbc_de.get('time')
            _spread_sinc        = False

    _spread_val = round((btp10_v - _bund_for_spread) * 100, 1) if (btp10_v and _bund_for_spread) else None

    # ora_dato dello spread: aggiorna solo se non già impostato (snapshot lo imposta sopra)
    if _spread_ora == _bond_ora:
        if btp10_v and _bund_for_spread and _cnbc_it.get('time') and _bund_for_spread_ts:
            try:
                _btp_hm  = _cnbc_it['time'].strftime('%H:%M')
                _bund_hm = _bund_for_spread_ts.strftime('%H:%M')
                _spread_ora = _btp_hm if _btp_hm == _bund_hm else f'BTP {_btp_hm} · Bund {_bund_hm}'
            except Exception:
                pass

    _spread_nota = (f"{_REF_BTP10['nome']} · {_REF_BUND10['nome']}"
                    if (btp10_v and _bund_for_spread) else 'dalla curva')
    # Spread variations: (IT10Y - DE10Y) change in bp at each reference date
    _sp_oggi = _sp_sett = _sp_mese = _sp_ytd = None
    _sp_ref_fri = _sp_ref_mese = _sp_ref_ytd = None
    if (_use_cnbc_it or _use_snap) and _spread_val is not None and _bund_for_spread is not None:
        it_bv = _bond_vars('IT10Y-IT', _bond_yields.get('IT10Y', 0))
        de_bv = _bond_vars('DE10Y-DE', _bund_for_spread)
        def _sp_sub(a, b): return round(a - b, 1) if (a is not None and b is not None) else None
        _sp_oggi = _sp_sub(it_bv.get('var_oggi'), de_bv.get('var_oggi'))
        _sp_sett = _sp_sub(it_bv.get('var_sett'), de_bv.get('var_sett'))
        _sp_mese = _sp_sub(it_bv.get('var_mese'), de_bv.get('var_mese'))
        _sp_ytd  = _sp_sub(it_bv.get('var_ytd'),  de_bv.get('var_ytd'))
        # Absolute spread levels at reference dates (in bp)
        def _sp_level(r_it, r_de): return round((r_it - r_de) * 100, 1) if (r_it and r_de) else None
        _sp_ref_fri  = _sp_level(it_bv.get('ref_fri'),  de_bv.get('ref_fri'))
        _sp_ref_mese = _sp_level(it_bv.get('ref_mese'), de_bv.get('ref_mese'))
        _sp_ref_ytd  = _sp_level(it_bv.get('ref_ytd'),  de_bv.get('ref_ytd'))
    tassi_blocco.insert(0, {
        'simbolo':        'SPREAD_IT_DE',
        'nome':           'Spread BTP-Bund',
        'valuta':         'bp',
        'prezzo':         _spread_val,
        'data_dato':      _bond_data_dato,
        'ora_dato':       _spread_ora,
        'mercato_aperto': False,
        'ritardo_min':    None,
        'dato_fermo':     False,
        'dato_fermo_ore': None,
        'var_oggi':       _sp_oggi,
        'var_oggi_tipo':  'pb',
        'var_sett':       _sp_sett,
        'var_mese':       _sp_mese,
        'var_ytd':        _sp_ytd,
        'ref_fri':        _sp_ref_fri,
        'ref_mese':       _sp_ref_mese,
        'ref_ytd':        _sp_ref_ytd,
        'var_ytd_eur':    None,
        'fonte':          'CNBC' if ((_use_cnbc_it or _use_snap) and _spread_sinc) else ('CNBC*' if _spread_val else 'N/D'),
        'nota':           _spread_nota,
    })

    # 4. Rendimenti US bond dal results_map (già scaricati come Yahoo tickers)
    # Salta se dato più vecchio di 2 giorni (es. 2YY=F illiquido su Yahoo)
    _today_obj2 = datetime.date.today()
    for sym in ('^TNX',):
        if sym in results_map:
            r = results_map[sym].copy()
            try:
                _age = (_today_obj2 - datetime.date.fromisoformat(r.get('data_dato', '2000-01-01'))).days
                if _age > 2:
                    continue
            except Exception:
                pass
            # Inject reference levels from seed for the bond levels table
            _tnx_seed = _BOND_HIST_SEED.get('TNX', {})
            cur_tnx = r.get('prezzo')
            ytd_ref_str   = '2025-12-30'
            _tnx_ytd  = _tnx_seed.get(ytd_ref_str)
            _tnx_mend = _tnx_seed.get('2026-11-30')
            _tnx_fri  = None
            try:
                _rf = _venerdi_riferimento(min(_today_obj2, datetime.date.fromisoformat(r.get('data_dato'))))
                for _back in range(0, 5):   # cerca il venerdi' (o il giorno utile precedente)
                    _k = (_rf - datetime.timedelta(days=_back)).isoformat()
                    if _k in _tnx_seed:
                        _tnx_fri = _tnx_seed[_k]; break
            except Exception:
                pass
            r['ref_ytd']  = _tnx_ytd
            r['ref_mese'] = _tnx_mend
            r['ref_fri']  = _tnx_fri
            if cur_tnx and _tnx_ytd:  r['var_ytd']  = round((cur_tnx - _tnx_ytd)  * 100, 1)
            if cur_tnx and _tnx_mend: r['var_mese'] = round((cur_tnx - _tnx_mend) * 100, 1)
            if cur_tnx and _tnx_fri:  r['var_sett'] = round((cur_tnx - _tnx_fri)  * 100, 1)
            tassi_blocco.append(r)

    # 5. BTP 10Y inserito nel blocco italia (mensile, nessuno spread per ora)
    _btp10_entry = next((t for t in tassi_blocco if t['simbolo'] == 'IT10Y'), None)

    # 6. Costruisci blocchi ordinati
    blocco_map = {sym: r for sym, r in results_map.items()}
    def blocco(nome_blocco):
        out = []
        for blk, sym, _, _, _ in _SPECCHIO_SYMS:
            if blk == nome_blocco and sym in blocco_map:
                out.append(blocco_map[sym])
        return out

    # Blocco Italia: aggiunge BTP 10Y (mensile) in coda
    _italia = blocco('italia')
    if _btp10_entry:
        _italia.append(_btp10_entry)

    # 7. Clima (breadth + settori) — usa dati cached
    clima = {}
    try:
        md = _handle_mercato_api()
        clima['breadth'] = md.get('ampiezza', {})
    except Exception:
        pass
    try:
        sd = _handle_settori_api()
        usa_s = sorted(sd.get('usa', []), key=lambda x: x.get('var_sett') or -999, reverse=True)
        eur_s = sorted(sd.get('europa', []), key=lambda x: x.get('var_sett') or -999, reverse=True)
        def _sett_vintage(rows):
            dates = [r.get('data') for r in rows if r.get('data')]
            return max(dates) if dates else None
        clima['settori'] = {
            'usa':         usa_s,
            'eur':         eur_s,
            'usa_vintage': _sett_vintage(usa_s),
            'eur_vintage': _sett_vintage(eur_s),
        }
    except Exception:
        pass

    # Serializza _de10y_sync per ripristino al cold start (il bond-refresh
    # lo salva solo durante le ore di mercato; persisterlo qui evita il fallback
    # al Bund live dopo ogni riavvio serale).
    _bund_sync_serialized = None
    if _bund_for_spread and _spread_sinc:
        try:
            _ts_iso = (_bund_for_spread_ts.isoformat()
                       if hasattr(_bund_for_spread_ts, 'isoformat') else str(_bund_for_spread_ts))
            _bund_sync_serialized = {'yield': _bund_for_spread, 'ts': _ts_iso}
        except Exception:
            pass

    out = {
        'generato_il': datetime.datetime.utcnow().isoformat() + '+00:00',
        'italia':       _italia,
        'europa':       blocco('europa'),
        'usa':          blocco('usa'),
        'asia':         blocco('asia'),
        'tassi':        tassi_blocco,
        'cambi':        blocco('cambi'),
        'materie_prime': blocco('materie_prime'),
        'vol_cripto':   blocco('vol_cripto'),
        'clima':        clima,
        '_bund_sync':   _bund_sync_serialized,
        '_official_snap':      _official_snap      if _official_snap.get('date') == _today_snap_s else None,
        '_official_snap_prev': _official_snap_prev if _official_snap_prev.get('cnbc') else None,
    }

    ttl = _SPECCHIO_TTL_OPEN if _is_market_hours() else _SPECCHIO_TTL_CLOSED
    with _specchio_cache_lock:
        _specchio_cache_data = out
        # Timestamp corto se dati incompleti (loop riprova prima)
        bonds_ready = sum(1 for r in out.get('tassi', []) if r.get('prezzo') is not None) >= 3
        yf_ready = bool(out.get('vol_cripto')) and bool(out.get('materie_prime'))
        all_ready = bonds_ready and yf_ready
        _specchio_cache_ts = time.time() if all_ready else time.time() - (ttl - 30)
    return out


def _specchio_start():
    """Avvia il loop background che mantiene la cache Specchio sempre fresca."""
    def _loop():
        # 1. Carica snapshot da dati-segnali (risposta istantanea al cold start)
        _specchio_startup_load()
        # 2. Aspetta che il bond-refresh abbia caricato i dati CNBC (max 90s).
        #    Il bond thread parte 10s dopo l'avvio e impiega ~20s per CNBC.
        #    Senza questa attesa il primo calcolo usa _cnbc_data vuoto.
        _t0 = time.time()
        while time.time() - _t0 < 90:
            with _bond_state_lock:
                _ready = bool(_bond_state.get('cnbc_bonds'))
            if _ready:
                break
            time.sleep(3)
        # 3. Primo calcolo completo in background (aggiorna la cache del punto 1)
        try:
            _handle_specchio_api(_force=True)
            print('[specchio] primo calcolo completato')
        except Exception as e:
            print(f'[specchio] primo calcolo errore: {e}')
        # 4. Loop continuo: 60s a mercati aperti, 600s a mercati chiusi
        while True:
            interval = 60 if _is_market_hours() else 600
            time.sleep(interval)
            try:
                _handle_specchio_api(_force=True)
            except Exception as e:
                print(f'[specchio] bg loop error: {e}')
    threading.Thread(target=_loop, daemon=True, name='specchio-loop').start()

_specchio_start()

# Salvataggi puntuali alle 17:40, 23:30 e 07:00 di Roma (vedi orario_salvataggi.py)
try:
    import orario_salvataggi
    _AVVIO_STATO = orario_salvataggi.parti()
except Exception as _e:
    _AVVIO_STATO = {'attivo': False, 'esito': f'errore: {_e}'}
    print(f'[avvio] orologio non partito: {_e}')


class Handler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, fmt, *args):
        path = self.path[4:] if self.path.startswith('/yf/') else self.path
        print(f'  {args[1]}  {path}')

    def _json_or_503(self, data):
        if isinstance(data, dict) and data.get('error') and not data.get('titoli'):
            body = json.dumps(data, default=str).encode()
            self.send_response(503)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self._json(data)

    def _json(self, data):
        def _sanitize(obj):
            if isinstance(obj, float):
                return None if (math.isnan(obj) or math.isinf(obj)) else obj
            if isinstance(obj, dict):
                return {k: _sanitize(v) for k, v in obj.items()}
            if isinstance(obj, list):
                return [_sanitize(v) for v in obj]
            return obj
        body = json.dumps(_sanitize(data), default=str).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Cache-Control', 'no-store, no-cache, must-revalidate')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def end_headers(self):
        # Impedisce la cache del browser per HTML e JS
        # Consenti cache solo per route con dati frequenti; /macro-data e /sovereign-yields
        # devono avere no-cache (NON escluderli con /ma che fa startswith match errato!)
        _p = self.path
        _allow_cache = (_p.startswith('/yf') or _p.startswith('/fundamentals')
                        or _p.startswith('/news') or _p.startswith('/weekly')
                        or _p.startswith('/monthly') or _p.startswith('/calendar')
                        or (_p.startswith('/ma') and not _p.startswith('/macro')))
        if not _allow_cache:
            self.send_header('Cache-Control', 'no-store, no-cache, must-revalidate')
            self.send_header('Pragma', 'no-cache')
        super().end_headers()

    def do_GET(self):
        if self.path == '/health':
            self.send_response(200)
            self.send_header('Content-Type','application/json')
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
            return
        if self.path.startswith('/yf/batch'):
            self.handle_batch()
        elif self.path.startswith('/yf/'):
            self.handle_yf()
        elif self.path.startswith('/weekly/'):
            sym = urllib.parse.unquote(self.path[len('/weekly/'):].split('?')[0])
            self._json(fetch_weekly(sym))
        elif self.path.startswith('/monthly/'):
            sym = urllib.parse.unquote(self.path[len('/monthly/'):].split('?')[0])
            self._json(fetch_monthly(sym))
        elif self.path.startswith('/fundamentals/'):
            sym = urllib.parse.unquote(self.path[len('/fundamentals/'):].split('?')[0])
            self._json(fetch_fundamentals(sym))
        elif self.path.startswith('/news/'):
            sym = urllib.parse.unquote(self.path[len('/news/'):].split('?')[0])
            self._json(fetch_news(sym))
        elif self.path.startswith('/calendar'):
            self._json(fetch_calendar())
        # ATTENZIONE: /macro-data e /macro- DEVONO stare PRIMA di /ma
        # perché '/macro-data'.startswith('/ma') == True!
        elif self.path.startswith('/macro-live'):
            self._json(fetch_macro_live())
        elif self.path.startswith('/macro-data'):
            self._json(fetch_macro_data())
        elif self.path.startswith('/global-yields'):
            self._json(fetch_global_yields())
        elif self.path.startswith('/sovereign-yields'):
            self._json(fetch_sovereign_yields())
        elif self.path.startswith('/debug-sources'):
            self._json(self._debug_sources())
        elif self.path == '/ma' or self.path.startswith('/ma?'):
            parsed   = urllib.parse.urlparse(self.path)
            params   = urllib.parse.parse_qs(parsed.query)
            syms_raw = params.get('syms', [''])[0]
            symbols  = [s.strip() for s in syms_raw.split(',') if s.strip()]
            self._json(fetch_ma_batch(symbols))
        elif self.path.startswith('/seasonal/'):
            sym = urllib.parse.unquote(self.path[len('/seasonal/'):].split('?')[0])
            self._json(fetch_seasonal(sym))
        elif self.path.startswith('/correlation'):
            parsed = urllib.parse.urlparse(self.path)
            params = urllib.parse.parse_qs(parsed.query)
            syms   = [s for s in params.get('symbols', [''])[0].split(',') if s]
            days   = int(params.get('days', ['252'])[0])
            self._json(fetch_correlation(syms, days))
        elif self.path.startswith('/news-feed'):
            self._json(fetch_aggregated_news())
        elif self.path == '/api/lists':
            with _lists_lock:
                self._json(dict(_lists_data))
        elif self.path.startswith('/api/etf/data'):
            parsed = urllib.parse.urlparse(self.path)
            params = urllib.parse.parse_qs(parsed.query)
            syms   = [s.strip() for s in params.get('symbols', [''])[0].split(',') if s.strip()][:40]
            if not syms:
                self._json([])
            else:
                self._json(_etf_fetch_batch(syms))
        elif self.path.startswith('/api/trend'):
            parsed   = urllib.parse.urlparse(self.path)
            params   = urllib.parse.parse_qs(parsed.query)
            syms_p   = params.get('simboli', [''])[0]
            self._json(_handle_trend_api(syms_p))
        elif self.path.startswith('/api/history'):
            parsed   = urllib.parse.urlparse(self.path)
            params   = urllib.parse.parse_qs(parsed.query)
            syms_p   = params.get('simboli', [''])[0]
            anni_p   = int(params.get('anni', ['10'])[0])
            self._json(_handle_history_api(syms_p, anni_p))
        elif self.path.startswith('/api/serie/6mesi'):
            self._json(_handle_serie_6mesi_api())
        elif self.path.startswith('/api/serie/nomi'):
            self._json(_handle_serie_nomi_api())
        elif self.path.startswith('/api/roll_detect'):
            self._json(_handle_roll_detect())
        elif self.path.startswith('/api/roll_status'):
            _miss = _roll_warnings()
            self._json({'ok': len(_miss) == 0, 'rollover_mancante': _miss})
        elif self.path.startswith('/api/specchio'):
            self._json(_handle_specchio_api())
        elif self.path.startswith('/api/mercato'):
            self._json(_handle_mercato_api())
        elif self.path.startswith('/api/diag'):
            self._json(_handle_diag())
        elif self.path.startswith('/api/titoli/azioni'):
            self._json_or_503(_handle_titoli_azioni_api())
        elif self.path.startswith('/api/titoli/dividendi'):
            self._json_or_503(_handle_titoli_dividendi_api())
        elif self.path.startswith('/api/portafogli/rendimenti'):
            self._json(_handle_portafogli_rendimenti())
        elif self.path.startswith('/api/settori'):
            self._json(_handle_settori_api())
        elif self.path.startswith('/api/movimenti'):
            self._json(_handle_movimenti_api())
        elif self.path.startswith('/api/snapshot'):
            parsed   = urllib.parse.urlparse(self.path)
            params   = urllib.parse.parse_qs(parsed.query)
            syms_p   = params.get('simboli', [''])[0]
            self._json(_handle_snapshot_api(syms_p))
        elif self.path.startswith('/api/signals/attesi'):
            self._json(_handle_signals_attesi())
        elif self.path.startswith('/api/signals/ricalcola'):
            _q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            self._json(_handle_signals_ricalcola(_q.get('atteso', [''])[0] or str(datetime.date.today() - datetime.timedelta(days=1))))
        elif self.path == '/api/signals' or self.path.startswith('/api/signals?'):
            self._json(_signals_json())
        elif self.path == '/api/signals.txt':
            body = _signals_txt().encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain; charset=utf-8')
            self.send_header('Access-Control-Allow-Origin', '*')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        elif self.path.startswith('/api/series/'):
            self._json(_fetch_series(self.path))
        elif self.path.startswith('/api/b/'):
            _bond_handle(self, 'GET', self.path)
        else:
            super().do_GET()

    def do_DELETE(self):
        if self.path.startswith('/api/b/'):
            _bond_handle(self, 'DELETE', self.path)
        else:
            self.send_response(405)
            self.end_headers()

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET,POST,DELETE,OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

    def do_POST(self):
        if self.path == '/api/signals':
            # I segnali sono calcolati SOLO dal server (fonte autorevole: fonte_prezzo, date nel fuso della
            # borsa). I POST del browser vengono sempre ignorati, anche dopo un riavvio o con segnali vecchi:
            # il browser calcolava le date delle borse europee con un giorno di ritardo.
            try:
                length = int(self.headers.get('Content-Length', 0))
                if length:
                    self.rfile.read(length)
            except Exception:
                pass
            self._json({'ok': True, 'skipped': True, 'motivo': 'segnali calcolati solo dal server'})
            return
        if self.path.startswith('/api/b/'):
            try:
                length = int(self.headers.get('Content-Length', 0))
                body   = self.rfile.read(length)
                data   = json.loads(body) if body else {}
            except Exception:
                data = {}
            _bond_handle(self, 'POST', self.path, data)
            return
        if self.path == '/api/lists':
            try:
                length = int(self.headers.get('Content-Length', 0))
                body   = self.rfile.read(length)
                data   = json.loads(body)
                with _lists_lock:
                    global _lists_data
                    _lists_data = {**_LISTS_DEFAULT, **data}
                    _save_lists(_lists_data)
                self._json({'ok': True})
            except Exception as e:
                self._json({'ok': False, 'error': str(e)})
        else:
            self.send_response(404)
            self.end_headers()

    def _debug_sources(self):
        """Endpoint di debug: testa le sorgenti dati e restituisce i risultati."""
        import requests as req
        results = {}
        def _yf_test(sym, label):
            try:
                hist = yf.Ticker(sym).history(period='3d', interval='1d')
                closes = hist['Close'].dropna() if not hist.empty else []
                results[label] = {'ok': not hist.empty, 'rows': len(hist),
                                  'last': float(closes.iloc[-1]) if len(closes) else None}
            except Exception as e:
                results[label] = {'ok': False, 'error': str(e)[:120]}
        def _http_test(url, label, timeout=8):
            try:
                r = req.get(url, timeout=timeout, headers={'User-Agent': 'Mozilla/5.0'})
                results[label] = {'ok': r.status_code == 200, 'status': r.status_code,
                                  'preview': r.text[:150]}
            except Exception as e:
                results[label] = {'ok': False, 'error': str(e)[:120]}
        # Yahoo Finance: simboli yield
        for sym, label in [('^TNX','yf_10y'),('^IRX','yf_3m'),('^FVX','yf_5y'),('^TYX','yf_30y'),('^VIX','yf_vix')]:
            _yf_test(sym, label)
        # FRED
        _http_test('https://fred.stlouisfed.org/graph/fredgraph.csv?id=DGS10&observation_start=2025-03-01', 'fred')
        # Stooq
        _http_test('https://stooq.com/q/d/l/?s=10de.b&i=d', 'stooq')
        # ECB API
        _http_test('https://data-api.ecb.europa.eu/service/data/IRS/M.IT.L.L40.CI.0.EUR.N.Z?lastNObservations=2&format=csvdata', 'ecb')
        return results

    def handle_batch(self):
        parsed   = urllib.parse.urlparse(self.path)
        params   = urllib.parse.parse_qs(parsed.query)
        syms_raw = params.get('syms', [''])[0]
        symbols  = [s.strip() for s in syms_raw.split(',') if s.strip()]
        period   = params.get('period',   ['3mo'])[0]
        interval = params.get('interval', ['1d'])[0]

        self._json(fetch_batch_bulk(symbols, period, interval))

    def handle_yf(self):
        parts  = self.path[4:].split('?', 1)
        symbol = urllib.parse.unquote(parts[0].lstrip('/'))

        params   = {}
        if len(parts) > 1:
            for kv in parts[1].split('&'):
                k, _, v = kv.partition('=')
                params[k] = urllib.parse.unquote(v)

        period   = params.get('period', '3mo')
        interval = params.get('interval', '1d')

        self._json(fetch_symbol(symbol, period=period, interval=interval))


_ETF_WARMUP_SYMS = [
    'SWDA.MI','VWCE.DE','IUSQ.DE','SPY5.MI',
    'CSSPX.MI','IUS3.DE','EQQQ.MI',
    'EXSA.DE','MEUD.MI','IESE.MI',
    'EIMI.MI','VFEM.MI','AEEM.MI',
    'AGGH.MI','IEAG.AS','XGIU.MI','IBTS.MI','IEGE.MI',
    'IBTM.MI',
    'SGLN.MI','CMOD.MI','EXXY.MI','SXLE.MI',
    'IQQH.DE','HEAL.MI','IQQF.DE',
]

def _start_cache_warmup():
    """Popola le cache macro/yields/ETF in background all'avvio."""
    def _run():
        time.sleep(3)
        print('[warmup] Avvio pre-riscaldamento cache…')
        try:
            fetch_global_yields()
            print('[warmup] global-yields OK')
        except Exception as e:
            print(f'[warmup] global-yields: {e}')
        try:
            fetch_macro_live()
            print('[warmup] macro-live OK')
        except Exception as e:
            print(f'[warmup] macro-live: {e}')
        try:
            fetch_aggregated_news()
            print('[warmup] news-feed OK')
        except Exception as e:
            print(f'[warmup] news-feed: {e}')
        # Pre-fetch ETF con 1y di dati a chunk di 8 (più robusto)
        chunk_size = 8
        for i in range(0, len(_ETF_WARMUP_SYMS), chunk_size):
            chunk = _ETF_WARMUP_SYMS[i:i+chunk_size]
            try:
                fetch_batch_bulk(chunk, period='1y', interval='1d')
                print(f'[warmup] ETF chunk {i//chunk_size+1} OK ({chunk})')
            except Exception as e:
                print(f'[warmup] ETF chunk {i//chunk_size+1}: {e}')
        print('[warmup] Pre-riscaldamento completato.')
    threading.Thread(target=_run, daemon=True, name='cache-warmup').start()

_start_cache_warmup()


# ═══════════════════════════════════════════════════════════════════════
# ■ BOND MONITOR MODULE — backend Python (ported from Node.js)
#   Tutti i route: /api/b/*
# ═══════════════════════════════════════════════════════════════════════
import re as _re

try:
    from bs4 import BeautifulSoup as _BS
    _BS4_OK = True
except ImportError:
    _BS4_OK = False
    print('[bonds] WARN: beautifulsoup4 non installato — scraping bond disabilitato')

_bond_server_build = int(time.time() * 1000)

BOND_MONITORS = [
    {'id': 5,  'name': 'BTP - Italia'},
    {'id': 74, 'name': 'BTP Futura / Valore / Più'},
    {'id': 72, 'name': 'BOT'},
    {'id': 76, 'name': 'BTP in USD'},
    {'id': 66, 'name': 'Titoli di stato europei'},
    {'id': 43, 'name': 'Altri titoli di stato'},
    {'id': 23, 'name': 'Governativi extra-UE'},
    {'id': 10, 'name': 'Germania'},
    {'id': 13, 'name': 'Francia'},
    {'id': 78, 'name': 'Romania'},
    {'id': 58, 'name': 'Stati Uniti'},
    {'id': 62, 'name': 'Sovranazionali'},
    {'id': 63, 'name': 'Unione Europea'},
    {'id': 16, 'name': 'BEI / EIB'},
    {'id': 68, 'name': 'Bancari'},
    {'id': 67, 'name': 'Corporate'},
    {'id': 73, 'name': 'Green Bond'},
]

BOND_REFRESH_SEC = 20 * 60

BOND_COUNTRY_MAP = {
    'IT': 'Italia', 'DE': 'Germania', 'FR': 'Francia', 'ES': 'Spagna',
    'PT': 'Portogallo', 'GR': 'Grecia', 'BE': 'Belgio', 'NL': 'Paesi Bassi',
    'AT': 'Austria', 'FI': 'Finlandia', 'IE': 'Irlanda', 'RO': 'Romania',
    'PL': 'Polonia', 'HU': 'Ungheria', 'CZ': 'Rep. Ceca', 'SK': 'Slovacchia',
    'SI': 'Slovenia', 'HR': 'Croazia', 'BG': 'Bulgaria', 'LT': 'Lituania',
    'LV': 'Lettonia', 'EE': 'Estonia', 'SE': 'Svezia', 'DK': 'Danimarca',
    'NO': 'Norvegia', 'CH': 'Svizzera', 'GB': 'Regno Unito', 'US': 'Stati Uniti',
    'JP': 'Giappone', 'CA': 'Canada', 'AU': 'Australia', 'EU': 'Unione Europea',
}

BOND_SUPRA_KW = [
    'BEI ', 'EIB ', 'EUROPEAN INVESTMENT BANK',
    'WORLD BANK', 'IBRD ', 'IFC ',
    'EBRD', 'EUROPEAN BANK FOR RECONSTRUCTION',
    'EFSF', 'ESM ', 'EUROPEAN STABILITY',
    'EUROPEAN UNION', 'UNIONE EUROPEA',
    'ASIAN DEVELOPMENT', 'AFRICAN DEVELOPMENT',
    'INTER-AMERICAN', 'IADB ',
    'COUNCIL OF EUROPE', 'KFW ',
    'NORDIC INVESTMENT', 'NIB ',
]

BOND_DESC_PAESE = [
    (_re.compile(r'\bTURCHIA\b|\bTURKEY\b'),               'Turchia'),
    (_re.compile(r'\bNORVEGIA\b|\bNORWAY\b'),              'Norvegia'),
    (_re.compile(r'\bSVEZIA\b|\bSWEDEN\b'),                'Svezia'),
    (_re.compile(r'\bSVIZZERA\b|\bSWITZERLAND\b'),        'Svizzera'),
    (_re.compile(r'\bREGNO UNITO\b|\bUNITED KINGDOM\b|\bUK GOV'), 'Regno Unito'),
    (_re.compile(r'\bSERBIA\b'),                            'Serbia'),
    (_re.compile(r'\bUCRAINA\b|\bUKRAINE\b'),              'Ucraina'),
    (_re.compile(r'\bROMANIA\b'),                           'Romania'),
    (_re.compile(r'\bUNGHERIA\b|\bHUNGARY\b'),             'Ungheria'),
    (_re.compile(r'\bPOLONIA\b|\bPOLAND\b'),               'Polonia'),
    (_re.compile(r'\bBULGARIA\b'),                          'Bulgaria'),
    (_re.compile(r'\bCROAZIA\b|\bCROATIA\b'),              'Croazia'),
    (_re.compile(r'\bSLOVENIA\b'),                          'Slovenia'),
    (_re.compile(r'\bGRECIA\b|\bGREECE\b'),                'Grecia'),
    (_re.compile(r'\bPORTOGALLO\b|\bPORTUGAL\b'),         'Portogallo'),
    (_re.compile(r'\bSPAGNA\b|\bSPAIN\b'),                 'Spagna'),
    (_re.compile(r'\bBELGIO\b|\bBELGIUM\b'),               'Belgio'),
    (_re.compile(r'\bAUSTRIA\b'),                           'Austria'),
    (_re.compile(r'\bFINLANDIA\b|\bFINLAND\b'),            'Finlandia'),
    (_re.compile(r'\bIRLANDA\b|\bIRELAND\b'),              'Irlanda'),
    (_re.compile(r'\bPAESI BASSI\b|\bNETHERLANDS\b'),      'Paesi Bassi'),
    (_re.compile(r'\bLITUANIA\b|\bLITHUANIA\b'),           'Lituania'),
    (_re.compile(r'\bLETTONIA\b|\bLATVIA\b'),               'Lettonia'),
    (_re.compile(r'\bESTONIA\b'),                           'Estonia'),
    (_re.compile(r'\bSLOVACCHIA\b|\bSLOVAKIA\b'),          'Slovacchia'),
    (_re.compile(r'\bCIPRO\b|\bCYPRUS\b'),                 'Cipro'),
    (_re.compile(r'\bUSA\b|\bU\.S\.A\.\b'),                'Stati Uniti'),
    (_re.compile(r'\bGIAPPONE\b|\bJAPAN\b'),               'Giappone'),
    (_re.compile(r'\bCINA\b|\bCHINA\b'),                   'Cina'),
    (_re.compile(r'\bCANADA\b'),                            'Canada'),
    (_re.compile(r'\bAUSTRALIA\b'),                         'Australia'),
    (_re.compile(r'\bBRASILE\b|\bBRAZIL\b'),               'Brasile'),
    (_re.compile(r'\bMESSICO\b|\bMEXICO\b'),               'Messico'),
    (_re.compile(r'\bCOLOMBIA\b'),                          'Colombia'),
    (_re.compile(r'\bCILE\b|\bCHILE\b'),                   'Cile'),
    (_re.compile(r'\bPERU\b|\bPERÙ\b'),               'Perù'),
    (_re.compile(r'\bARGENTINA\b'),                         'Argentina'),
    (_re.compile(r'\bSUDAFRICA\b|\bSOUTH AFRICA\b'),       'Sudafrica'),
    (_re.compile(r'\bEGITTO\b|\bEGYPT\b'),                 'Egitto'),
    (_re.compile(r'\bBAHRAIN\b'),                           'Bahrain'),
    (_re.compile(r'\bINDONESIA\b'),                         'Indonesia'),
    (_re.compile(r'\bINDIA\b'),                             'India'),
    (_re.compile(r'\bFILIPPINE\b|\bPHILIPPINES\b'),        'Filippine'),
    (_re.compile(r'\bMAROCCO\b|\bMOROCCO\b'),              'Marocco'),
    (_re.compile(r'\bKENYA\b'),                             'Kenya'),
    (_re.compile(r'\bGHANA\b'),                             'Ghana'),
    (_re.compile(r'\bNIGERIA\b'),                           'Nigeria'),
    (_re.compile(r"\bIVORY COAST\b|\bCOTE D.IVOIRE\b"),    "Costa d'Avorio"),
]

BOND_EMITTENTE_KW = [
    (_re.compile(r'INTESA\b|ISP\b', _re.I),                        'Italia'),
    (_re.compile(r'UNICREDIT', _re.I),                              'Italia'),
    (_re.compile(r'MEDIOBANCA', _re.I),                             'Italia'),
    (_re.compile(r'MONTE.*PASCHI|BANCA MPS|\bMPS\b', _re.I),       'Italia'),
    (_re.compile(r'\bENEL\b', _re.I),                              'Italia'),
    (_re.compile(r'\bENI\b', _re.I),                               'Italia'),
    (_re.compile(r'AUTOSTRADE', _re.I),                             'Italia'),
    (_re.compile(r'FERROVIE|FERR\.? STATO', _re.I),                'Italia'),
    (_re.compile(r'ITALGAS', _re.I),                                'Italia'),
    (_re.compile(r'\bSNAM\b', _re.I),                              'Italia'),
    (_re.compile(r'\bTERNA\b', _re.I),                             'Italia'),
    (_re.compile(r'TELECOM ITALIA|\bTIM\b', _re.I),                 'Italia'),
    (_re.compile(r'\bACEA\b', _re.I),                              'Italia'),
    (_re.compile(r'\bNEXI\b', _re.I),                              'Italia'),
    (_re.compile(r'ALPERIA|ALERION', _re.I),                        'Italia'),
    (_re.compile(r'MEDIOCREDITO|BANCA IFIS|CREDITO EMILIANO|CREVAL', _re.I), 'Italia'),
    (_re.compile(r'DEUTSCHE BANK', _re.I),                          'Germania'),
    (_re.compile(r'COMMERZBANK', _re.I),                            'Germania'),
    (_re.compile(r'DEUTSCHE TELEKOM', _re.I),                       'Germania'),
    (_re.compile(r'\bE\.ON\b|\bEON\b', _re.I),                     'Germania'),
    (_re.compile(r'VOLKSWAGEN|\bVW\b|BMW\b|MERCEDES|DAIMLER', _re.I), 'Germania'),
    (_re.compile(r'BASF\b|BAYER\b|SIEMENS', _re.I),                'Germania'),
    (_re.compile(r'CREDIT AGRICOLE|CALYON|CA CIB', _re.I),          'Francia'),
    (_re.compile(r'SOCIETE GENERALE|SOC\.? GEN', _re.I),            'Francia'),
    (_re.compile(r'\bORANGE\b', _re.I),                             'Francia'),
    (_re.compile(r'\bBNP\b', _re.I),                                'Francia'),
    (_re.compile(r'AXA\b|ENGIE\b|TOTAL\b', _re.I),                 'Francia'),
    (_re.compile(r'TELEFONICA', _re.I),                             'Spagna'),
    (_re.compile(r'SANTANDER', _re.I),                              'Spagna'),
    (_re.compile(r'BBVA\b|IBERDROLA|ENDESA', _re.I),               'Spagna'),
    (_re.compile(r'BARCLAYS', _re.I),                               'Regno Unito'),
    (_re.compile(r'\bSHELL\b', _re.I),                             'Regno Unito'),
    (_re.compile(r'VODAFONE', _re.I),                               'Regno Unito'),
    (_re.compile(r'\bHSBC\b', _re.I),                              'Regno Unito'),
    (_re.compile(r'LLOYDS|NATWEST|STANDARD CHARTERED', _re.I),      'Regno Unito'),
    (_re.compile(r'\bING\b', _re.I),                                'Paesi Bassi'),
    (_re.compile(r'RABOBANK', _re.I),                               'Paesi Bassi'),
    (_re.compile(r'CITIGROUP|\bCITI\b', _re.I),                    'Stati Uniti'),
    (_re.compile(r'GOLDMAN SACHS', _re.I),                          'Stati Uniti'),
    (_re.compile(r'JPMORGAN|J\.P\. MORGAN', _re.I),                'Stati Uniti'),
    (_re.compile(r'BANK OF AMERICA|\bBOFA\b', _re.I),              'Stati Uniti'),
    (_re.compile(r'MORGAN STANLEY', _re.I),                         'Stati Uniti'),
    (_re.compile(r'WELLS FARGO', _re.I),                            'Stati Uniti'),
    (_re.compile(r'CREDIT SUISSE|\bUBS\b', _re.I),                 'Svizzera'),
]


def _bond_country_from_desc(desc):
    for pat, paese in BOND_DESC_PAESE:
        if pat.search(desc):
            return paese
    return None

def _bond_country_from_emittente(emittente):
    e = (emittente or '').upper()
    for pat, paese in BOND_EMITTENTE_KW:
        if pat.search(e):
            return paese
    return None

def _bond_get_paese(isin, monitor_name, descrizione, emittente):
    prefix = (isin or '')[:2].upper()
    desc   = (descrizione or '').upper()
    if monitor_name == 'Sovranazionali':
        return 'Unione Europea' if prefix == 'EU' else 'Sovranazionale'
    if monitor_name == 'Unione Europea':
        return 'Unione Europea'
    if prefix == 'EU':
        return 'Unione Europea'
    if prefix in BOND_COUNTRY_MAP:
        if prefix == 'US':
            fd = _bond_country_from_desc(desc)
            if fd and fd != 'Stati Uniti':
                return fd
        return BOND_COUNTRY_MAP[prefix]
    if prefix in ('XS', 'XF', 'XC', 'XB'):
        if any(kw in desc for kw in BOND_SUPRA_KW):
            return 'Sovranazionale'
        fd = _bond_country_from_desc(desc)
        if fd: return fd
        fe = _bond_country_from_emittente(emittente)
        if fe: return fe
        fed = _bond_country_from_emittente(descrizione)
        if fed: return fed
        return 'Altro'
    return 'Altro'

def _bond_parse_number(s):
    if not s or s in ('n.d.', 'N/A', '-', ''):
        return None
    cleaned = _re.sub(r'[^\d.\-]', '', s.replace(',', '.'))
    try:
        return float(cleaned)
    except ValueError:
        return None

def _bond_parse_date(s):
    if not s:
        return None
    m = _re.match(r'(\d{2})/(\d{2})/(\d{4})', s)
    if m:
        return f'{m.group(3)}-{m.group(2)}-{m.group(1)}'
    if _re.match(r'\d{4}-\d{2}-\d{2}', s):
        return s[:10]
    return s

def _bond_extract_issuer(description):
    if not description:
        return ''
    m = _re.match(r'^(.+?)\s+\d{2}[\/\-]\d{2}[\/\-]\d{4}', description)
    if m:
        return m.group(1).strip()
    parts = description.split()
    issuer = []
    for p in parts:
        if p and p[0].isdigit():
            break
        issuer.append(p)
    return ' '.join(issuer).strip() or (parts[0] if parts else '')

def _bond_parse_table(html, monitor_name):
    if not _BS4_OK:
        return []
    bonds = []
    soup  = _BS(html, 'html.parser')
    for table in soup.find_all('table'):
        col_map = None
        for row in table.find_all('tr'):
            if col_map is None:
                ths = row.find_all('th')
                if len(ths) >= 5:
                    col_map = {}
                    for idx, th in enumerate(ths):
                        t = th.get_text(strip=True).lower()
                        if 'isin' in t or 'codice' in t:         col_map['isin'] = idx
                        elif 'descri' in t:                       col_map['descrizione'] = idx
                        elif t in ('divisa', 'currency') or 'valuta' in t: col_map['divisa'] = idx
                        elif 'scadenza' in t or 'maturity' in t: col_map['scadenza'] = idx
                        elif 'lotto' in t or 'minimum' in t:     col_map['lotto'] = idx
                        elif t == 'status':                       col_map['status'] = idx
                        elif t in ('mercato', 'market'):          col_map['mercato'] = idx
                        elif 'prezzo' in t or 'price' in t or 'riferimento' in t: col_map['prezzo'] = idx
                        elif 'volume' in t and 'rating' not in t and t != 'vr': col_map['volume'] = idx
                        elif t == 'vr':                           col_map['vr'] = idx
                        elif 'tipo' in t or 'calcolo' in t:      col_map['tipoCalcolo'] = idx
                        elif t in ('yield', 'rend.', 'ytm') or 'rendimento' in t or 'tasso' in t: col_map['yield'] = idx
                        elif 'duration' in t:                     col_map['duration'] = idx
                        elif 'spread' in t:                       col_map['zSpread'] = idx
                continue
            tds = row.find_all('td')
            if len(tds) < 8:
                continue
            isin_idx = col_map.get('isin', 0)
            isin     = tds[isin_idx].get_text(strip=True) if isin_idx < len(tds) else ''
            if not _re.match(r'^[A-Z]{2}[A-Z0-9]{10}$', isin):
                continue
            def _get(key):
                idx = col_map.get(key)
                if idx is None or idx >= len(tds): return ''
                return tds[idx].get_text(strip=True)
            bondid = None; marketcode = 'MOT'
            for a in row.find_all('a', href=True):
                href = a['href']
                bm = _re.search(r'bondid=(\d+)', href, _re.I)
                if bm: bondid = bm.group(1)
                mm = _re.search(r'marketcode=([A-Z]+)', href, _re.I)
                if mm: marketcode = mm.group(1)
            descr = _get('descrizione')
            emit  = _bond_extract_issuer(descr)
            bonds.append({
                'isin': isin, 'monitor': monitor_name,
                'paese': _bond_get_paese(isin, monitor_name, descr, emit),
                'descrizione': descr, 'emittente': emit,
                'divisa': _get('divisa') or 'EUR',
                'scadenza': _bond_parse_date(_get('scadenza')),
                'scadenzaRaw': _get('scadenza'),
                'lottoMinimo': _get('lotto'), 'status': _get('status'), 'mercato': _get('mercato'),
                'prezzo': _bond_parse_number(_get('prezzo')), 'prezzoRaw': _get('prezzo'),
                'volume': _bond_parse_number(_get('volume')), 'vr': _get('vr'),
                'tipoCalcolo': _get('tipoCalcolo'),
                'yield': _bond_parse_number(_get('yield')), 'yieldRaw': _get('yield'),
                'duration': _bond_parse_number(_get('duration')), 'durationRaw': _get('duration'),
                'zSpread': _bond_parse_number(_get('zSpread')), 'zSpreadRaw': _get('zSpread'),
                'bondid': bondid, 'marketcode': marketcode,
            })
        if bonds:
            break
    return bonds


_bond_state      = {'bonds': [], 'last_update': None, 'is_updating': False, 'errors': [], 'next_update': None}
_bond_state_lock = threading.Lock()

# Snapshot rendimenti CNBC catturato intorno alle 15:30 UTC (17:30 CET = chiusura MTS/MOT).
# A quell'ora CNBC riflette ancora i prezzi ufficiali prima che l'OTC serale li sposti
# (BTP 10Y deriva ~2.5pb in 1.5h; Bund 10Y ~7.6pb in 3.5h verso sera).
# official_close_snap:      snapshot di OGGI (data odierna)
# official_close_snap_prev: snapshot del giorno precedente (base per var_oggi)
_OFFICIAL_SNAP_17DEC = {
    'date': '2026-12-17',
    'taken_at': '15:35',
    'cnbc': {
        'IT10Y-IT': {'yield': 4.20},
        'IT2Y-IT':  {'yield': 3.44},
        'IT5Y-IT':  {'yield': 3.74},
        'IT30Y-IT': {'yield': 4.89},
        'DE10Y-DE': {'yield': 3.19},
        'DE2Y-DE':  {'yield': 3.08},
        'FR10Y-FR': {'yield': 4.53},
    }
}
_bond_state['official_close_snap_prev'] = _OFFICIAL_SNAP_17DEC

BOND_DATA_DIR = os.environ.get('BOND_DATA_DIR', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'bond-data'))
os.makedirs(BOND_DATA_DIR, exist_ok=True)

def _bond_load(filename, default=None):
    path = os.path.join(BOND_DATA_DIR, filename)
    try:
        with open(path, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return default if default is not None else {}

def _bond_save(filename, data):
    try:
        os.makedirs(BOND_DATA_DIR, exist_ok=True)
        with open(os.path.join(BOND_DATA_DIR, filename), 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f'[bonds] save {filename}: {e}')

def _bond_scrape_monitor(monitor):
    url = f"https://www.simpletoolsforinvestors.eu/monitor_info.php?monitor={monitor['id']}&yieldtype=G&timescale=DUR"
    r = _req.get(url, headers={
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'it-IT,it;q=0.9,en-US;q=0.8',
    }, timeout=30)
    return _bond_parse_table(r.text, monitor['name'])

def _bond_refresh_data():
    with _bond_state_lock:
        if _bond_state['is_updating']:
            return
        _bond_state['is_updating'] = True
        _bond_state['errors'] = []
    ts = datetime.datetime.now().isoformat()
    print(f'[{ts}] [bonds] Avvio aggiornamento…')
    all_bonds = []; seen = set()
    for monitor in BOND_MONITORS:
        try:
            bonds = _bond_scrape_monitor(monitor)
            added = 0
            for b in bonds:
                if b['isin'] not in seen:
                    seen.add(b['isin']); all_bonds.append(b); added += 1
            print(f'  [bonds OK] {monitor["name"]}: {added} titoli')
        except Exception as e:
            msg = str(e)
            print(f'  [bonds ERR] {monitor["name"]}: {msg}')
            with _bond_state_lock:
                _bond_state['errors'].append({'monitor': monitor['name'], 'error': msg})
        time.sleep(0.8)
    if all_bonds:
        nxt = (datetime.datetime.now() + datetime.timedelta(seconds=BOND_REFRESH_SEC)).isoformat()
        with _bond_state_lock:
            _bond_state['bonds']       = all_bonds
            _bond_state['last_update'] = datetime.datetime.now().isoformat()
            _bond_state['next_update'] = nxt
        print(f'[bonds] Completato: {len(all_bonds)} titoli totali')
        # Rendimenti 10Y IT/DE/FR da CNBC (fonte omogenea, stesso timestamp per spread coerente).
        _cnbc = _fetch_cnbc_bonds()
        if _cnbc:
            with _bond_state_lock:
                _bond_state['cnbc_bonds'] = _cnbc
            _it = _cnbc.get('IT10Y-IT', {}); _de = _cnbc.get('DE10Y-DE', {}); _fr = _cnbc.get('FR10Y-FR', {})
            # Salva Bund all'ora del BTP: aggiorna solo quando i due sono sincronizzati.
            # Usato dallo spread dopo chiusura del mercato italiano.
            if _it.get('yield') and _de.get('yield'):
                t_it = _it.get('time'); t_de = _de.get('time')
                _in_sync = not t_it or not t_de or abs((t_it - t_de).total_seconds()) <= 900
                if _in_sync:
                    with _bond_state_lock:
                        _bond_state['de10y_at_btp_sync'] = {
                            'yield': _de['yield'], 'ts': t_de,
                        }
                    print(f'  [cnbc sync] BTP={_it["yield"]:.4f} Bund={_de["yield"]:.4f} (sincroni → salvato)')
            print(f'  [cnbc OK] IT={_it.get("yield")} IT2={_cnbc.get("IT2Y-IT",{}).get("yield")} '
                  f'IT5={_cnbc.get("IT5Y-IT",{}).get("yield")} IT30={_cnbc.get("IT30Y-IT",{}).get("yield")} '
                  f'DE={_de.get("yield")} DE2={_cnbc.get("DE2Y-DE",{}).get("yield")} FR={_fr.get("yield")}')
            # Snapshot chiusura ufficiale: cattura CNBC nella finestra 17:20-17:45 ora italiana
            # (MTS chiude alle 17:30 CET/CEST; usiamo Europe/Rome per gestire l'ora legale).
            # Finestra 25 min garantisce almeno un bond-refresh ogni 20 min.
            _snap_now = datetime.datetime.utcnow()
            try:
                import pytz as _tz_snap2
                _snap_italy = _snap_now.replace(tzinfo=datetime.timezone.utc).astimezone(
                    _tz_snap2.timezone('Europe/Rome'))
            except Exception:
                _snap_italy = _snap_now + datetime.timedelta(hours=1)  # CET fallback
            _in_snap_win = (
                _snap_italy.weekday() < 5 and
                _snap_italy.hour == 17 and 20 <= _snap_italy.minute <= 45
            )
            if _in_snap_win:
                _snap_today_s = _snap_now.date().isoformat()  # chiave in UTC (coerente)
                with _bond_state_lock:
                    _cur_snap = _bond_state.get('official_close_snap', {})
                if _cur_snap.get('date') != _snap_today_s:
                    _snap_data = {
                        sym: {'yield': d['yield']}
                        for sym, d in _cnbc.items() if d.get('yield') is not None
                    }
                    _new_snap = {
                        'date':     _snap_today_s,
                        'taken_at': f'{_snap_now.hour:02d}:{_snap_now.minute:02d}',
                        'cnbc':     _snap_data,
                    }
                    with _bond_state_lock:
                        _old_snap = _bond_state.get('official_close_snap')
                        if _old_snap and _old_snap.get('date') != _snap_today_s:
                            _bond_state['official_close_snap_prev'] = _old_snap
                        _bond_state['official_close_snap'] = _new_snap
                    print(f'  [close_snap] {_snap_today_s} @ {_new_snap["taken_at"]} UTC '
                          f'IT10Y={_snap_data.get("IT10Y-IT",{}).get("yield")} '
                          f'DE10Y={_snap_data.get("DE10Y-DE",{}).get("yield")}')
        else:
            print('  [cnbc ERR] nessun dato bond CNBC')
    else:
        print('[bonds] Nessun dato scraped, mantengo precedenti')
    with _bond_state_lock:
        _bond_state['is_updating'] = False

def _bond_start():
    def _loop():
        time.sleep(10)
        _bond_refresh_data()
        while True:
            time.sleep(BOND_REFRESH_SEC)
            _bond_refresh_data()
    threading.Thread(target=_loop, daemon=True, name='bond-refresh').start()

_bond_start()

# ── Bond Chart ────────────────────────────────────────────────────
_bond_chart_cache = {}
BOND_CHART_TTL    = 3600

def _bond_chart_site(bond):
    if not bond or not bond.get('bondid'):
        return None
    url = (f"https://www.simpletoolsforinvestors.eu/historicalgraph.php"
           f"?bondid={bond['bondid']}&marketcode={bond.get('marketcode','MOT')}")
    try:
        r = _req.get(url, headers={
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Referer': 'https://www.simpletoolsforinvestors.eu/',
        }, timeout=20)
        m = _re.search(r'"data"\s*:\s*(\[\[[\s\S]*?\]\])', r.text)
        if not m: return None
        raw = json.loads(m.group(1))
        if not raw: return None
        return {
            'source': 'simpletoolsforinvestors', 'symbol': bond['isin'],
            'currency': bond.get('divisa', 'EUR'),
            'price':      [[row[0], row[1]] for row in raw if len(row) > 1 and row[1] is not None],
            'yieldData':  [[row[0], row[2]] for row in raw if len(row) > 2 and row[2] is not None],
            'zspreadData':[[row[0], row[3]] for row in raw if len(row) > 3 and row[3] is not None],
        }
    except Exception as e:
        print(f'[bonds] chart site {bond.get("isin")}: {e}')
        return None

BOND_YAHOO_SFX = {
    'IT': ['.MI', '.F'], 'DE': ['.DE', '.F', '.BE', '.MI'], 'FR': ['.PA', '.F', '.MI'],
    'ES': ['.MC', '.MI'], 'XS': ['.MI', '.F', '.PA'], 'EU': ['.MI', '.F'],
    'US': ['', '.MI'], 'GB': ['.L', '.MI'], 'RO': ['.MI', '.F'],
}

def _bond_chart_yahoo(isin):
    prefix   = isin[:2].upper()
    suffixes = BOND_YAHOO_SFX.get(prefix, ['.MI', '.F'])
    for sfx in suffixes:
        sym = isin + sfx
        try:
            data = fetch_symbol(sym, period='max', interval='1d')
            if data and data.get('closes') and len(data.get('closes', [])) >= 20:
                pts = [[ts * 1000, c] for ts, c in zip(data['timestamps'], data['closes']) if c is not None]
                if pts:
                    return {'source': 'Yahoo Finance', 'symbol': sym,
                            'currency': data.get('currency', 'EUR'),
                            'price': pts, 'yieldData': [], 'zspreadData': []}
        except Exception:
            pass
    return None

def _bond_merge_chart(yahoo, site):
    if not yahoo and not site: return None
    if not yahoo: return site
    if not site:  return {**yahoo, 'source': 'Yahoo Finance'}
    site_ts    = {r[0] for r in site['price']}
    yonly      = [r for r in yahoo['price'] if r[0] not in site_ts]
    merged_p   = sorted(yonly + site['price'], key=lambda r: r[0])
    return {'source': 'Yahoo Finance + simpletoolsforinvestors', 'symbol': yahoo['symbol'],
            'currency': yahoo.get('currency') or site.get('currency', 'EUR'),
            'price': merged_p, 'yieldData': site['yieldData'], 'zspreadData': site['zspreadData']}

def _bond_filter_range(data, rng):
    now = datetime.datetime.now()
    def cut():
        d = now
        if rng == 'ytd': return int(datetime.datetime(d.year, 1, 1).timestamp() * 1000)
        if rng == '1y':  return int((d - datetime.timedelta(days=365)).timestamp() * 1000)
        if rng == '2y':  return int((d - datetime.timedelta(days=730)).timestamp() * 1000)
        if rng == '3y':  return int((d - datetime.timedelta(days=1095)).timestamp() * 1000)
        if rng == '5y':  return int((d - datetime.timedelta(days=1825)).timestamp() * 1000)
        return 0
    c = cut()
    return {**data, 'price': [r for r in data['price'] if r[0] >= c],
            'yieldData': [r for r in data['yieldData'] if r[0] >= c],
            'zspreadData': [r for r in data['zspreadData'] if r[0] >= c]}

# ── Bond Macro ────────────────────────────────────────────────────
def _bond_yield_10y(paese, target=10, rang=3):
    today = datetime.datetime.now()
    with _bond_state_lock:
        bonds = list(_bond_state['bonds'])
    cands = []
    for b in bonds:
        if b.get('paese') != paese or b.get('yield') is None or not b.get('scadenza'):
            continue
        try:
            years = (datetime.datetime.fromisoformat(b['scadenza']) - today).days / 365.25
        except Exception:
            continue
        if target - rang <= years <= target + rang and 0.5 <= b['yield'] <= 15:
            cands.append(b['yield'])
    if not cands: return None
    cands.sort()
    return round(cands[len(cands) // 2], 3)

def _bond_get_macro():
    result = {}
    btp = _bond_yield_10y('Italia')
    if btp: result['ita10y'] = {'value': btp, 'date': datetime.date.today().isoformat()}
    try:
        r  = _req.get('https://data-api.ecb.europa.eu/service/data/FM/B.U2.EUR.4F.KR.DFR.LEV?format=jsondata&lastNObservations=1', timeout=8)
        ds = r.json().get('dataSets', [{}])[0]
        sv = list((ds.get('series') or {}).values())
        if sv:
            obs = sv[0].get('observations', {})
            keys = sorted(obs.keys(), key=int)
            if keys: result['ecbRate'] = {'value': round(obs[keys[-1]][0], 2)}
    except Exception:
        result['ecbRate'] = {'value': 2.25, 'isStale': True}
    if not result.get('ecbRate'):
        result['ecbRate'] = {'value': 2.25, 'isStale': True}
    try:
        r  = _req.get('https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_10Y?format=jsondata&lastNObservations=1', timeout=8)
        ds = r.json().get('dataSets', [{}])[0]
        sv = list((ds.get('series') or {}).values())
        if sv:
            obs = sv[0].get('observations', {})
            keys = sorted(obs.keys(), key=int)
            if keys: result['ger10y'] = {'value': round(obs[keys[-1]][0], 3), 'note': 'ECB YC AAA'}
    except Exception:
        bund = _bond_yield_10y('Germania')
        if bund: result['ger10y'] = {'value': bund}
    if result.get('ita10y') and result.get('ger10y'):
        spread = round((result['ita10y']['value'] - result['ger10y']['value']) * 100)
        result['spreadBtpBund'] = {'value': spread}
    for sym, key in [('^TNX', 'us10y'), ('^IRX', 'us3m'), ('^TYX', 'us30y')]:
        try:
            d = fetch_symbol(sym, period='5d', interval='1d')
            if d and d.get('closes'):
                cls = [c for c in d['closes'] if c is not None]
                if cls: result[key] = {'value': round(cls[-1], 3)}
        except Exception:
            pass
    result['lastUpdate'] = datetime.datetime.now().isoformat()
    return result

_bond_macro_cache = {}; _bond_macro_ts = 0; BOND_MACRO_TTL = 1800

def _bond_get_macro_indicators():
    global _bond_macro_cache, _bond_macro_ts
    if _bond_macro_cache and time.time() - _bond_macro_ts < BOND_MACRO_TTL:
        return _bond_macro_cache
    macro = _bond_get_macro(); ind = {}
    if macro.get('ita10y'):       ind['btp10y']       = {'value': str(macro['ita10y']['value']),      'label': 'BTP 10Y',         'unit': '%'}
    if macro.get('ger10y'):       ind['bund10y']       = {'value': str(macro['ger10y']['value']),      'label': 'Bund 10Y',        'unit': '%'}
    if macro.get('spreadBtpBund'):ind['spreadBtpBund'] = {'value': str(macro['spreadBtpBund']['value']),'label': 'Spread BTP-Bund','unit': 'bp'}
    if macro.get('ecbRate'):      ind['ecbRate']       = {'value': str(macro['ecbRate']['value']),     'label': 'Tasso BCE',       'unit': '%'}
    if macro.get('us10y'):        ind['us10y']         = {'value': str(macro['us10y']['value']),       'label': 'US Treasury 10Y', 'unit': '%'}
    for sym, key, label in [('EURUSD=X', 'eurusd', 'EUR/USD'), ('^VIX', 'vix', 'VIX'), ('GC=F', 'gold', 'Oro XAU/USD')]:
        try:
            d = fetch_symbol(sym, period='5d', interval='1d')
            if d and d.get('closes'):
                cls = [c for c in d['closes'] if c is not None]
                if cls:
                    fmt = f'{cls[-1]:.4f}' if key == 'eurusd' else (f'{cls[-1]:.1f}' if key == 'vix' else f'{cls[-1]:.0f}')
                    ind[key] = {'value': fmt, 'label': label, 'unit': '' if key in ('eurusd','vix') else '$'}
        except Exception:
            pass
    result = {'indicators': ind, 'updatedAt': datetime.datetime.now().isoformat()}
    _bond_macro_cache = result; _bond_macro_ts = time.time()
    return result

BOND_ECB_DATES = [
    '2026-01-29','2026-03-12','2026-04-30','2026-06-18',
    '2026-07-23','2026-09-17','2026-10-29','2026-12-17',
]

def _bond_load_calendar():
    today = datetime.date.today().isoformat()
    ecb   = [{'date': d, 'type': 'ecb', 'title': 'Riunione BCE',
               'desc': 'Governing Council — decisione tassi', 'color': '#3b82f6'}
              for d in BOND_ECB_DATES if d >= today]
    custom = _bond_load('calendar-events.json', [])
    return sorted(ecb + custom, key=lambda e: e['date'])[:30]


# ---------------------------------------------------------------------------
# /api/b/titoli  — tutti i titoli del Bond Monitor in formato GitHub
# ---------------------------------------------------------------------------

_BOND_WHITELIST_PREFIXES = {
    'IT','DE','FR','ES','PT','GR','NL','BE','AT','FI','IE','LU','MT','CY',
    'SI','SK','HR','CZ','PL','HU','BG','RO','EE','LV','LT','SE','DK',
    'NO','IS','LI','US','GB','CH','JP','CA','AU','NZ','IL','KR','EU',
}

def _btax(isin, cat):
    if cat in ('Bancario','Corporate','Green Bond'):
        return 0.26
    prefix = (isin or '')[:2].upper()
    if prefix in _BOND_WHITELIST_PREFIXES:
        return 0.125
    if prefix in ('XS','XF'):
        return 0.125 if cat in ('Sovranazionale','BEI/EIB','ESM/EFSF','EU Bond') else 0.26
    return 0.26

_BOND_INDEXED_CATS = frozenset({'BTP€i', 'BTP Italia', 'BTP Futura'})

def _bcat(monitor_name, isin, descrizione):
    desc = (descrizione or '').upper()
    mon  = (monitor_name or '').upper()
    prefix = (isin or '')[:2].upper()
    if 'BOT' in mon or _re.match(r'^BOT\b', desc):
        return 'BOT'
    if 'BTP' in mon or (prefix == 'IT' and 'BTP' in desc):
        # BTP€i / BTPi / BTPei: indexed to Eurozone HICP
        if (_re.search(r'\bBTPI\b|\bBTPEI\b|BTP€I|€I\b', desc) or
                _re.match(r'^BTPI\b', desc)):             return 'BTP€i'
        if 'BTP ITALIA' in desc:                          return 'BTP Italia'
        if 'BTP FUTURA' in desc:                    return 'BTP Futura'
        if 'BTP VALORE' in desc or 'BTPV' in desc: return 'BTP Valore'
        if 'BTP PIÙ' in desc or 'BTP PIU' in desc: return 'BTP Più'
        if 'CCT' in desc:                           return 'CCT'
        if 'BTP USD' in desc or 'BTP IN USD' in mon: return 'BTP USD'
        return 'BTP'
    if 'GERMANIA' in mon or prefix == 'DE':  return 'Bund'
    if 'FRANCIA' in mon   or prefix == 'FR': return 'OAT'
    if 'STATI UNITI' in mon or prefix == 'US': return 'US Treasury'
    if 'SOVRANAZ' in mon:
        if 'BEI' in desc or 'EIB' in desc: return 'BEI/EIB'
        return 'Sovranazionale'
    if 'UNIONE EUROPEA' in mon: return 'EU Bond'
    if 'BEI' in mon or 'EIB' in mon: return 'BEI/EIB'
    if 'BANCARI' in mon: return 'Bancario'
    if 'CORPORATE' in mon: return 'Corporate'
    if 'GREEN' in mon: return 'Green Bond'
    return 'Governativo'

def _bcedola(descrizione):
    # Strip annotations before parsing
    desc = _re.sub(r'\(no cacs?\)', '', (descrizione or '').upper()).strip()
    if _re.search(r'\bBOT\b|\bCTZ\b|\bZERO COUPON\b|\bZC\b', desc):
        return 0.0, None
    # Semi-annual check for description type
    is_semi = bool(_re.search(r'\b(BTP|CCT|TREASURY|T-BOND|T-NOTE|BTPI|BTP€I)\b', desc))
    # Decimal coupon: "4,25%" or "4.25%"
    m = _re.search(r'(\d+)[,.](\d+)\s*%', desc)
    if m:
        pct = float(m.group(1) + '.' + m.group(2))
        return round(pct, 4), 2 if is_semi else 1
    # Integer coupon: "4%" or "4 %"
    m = _re.search(r'(?<![,.\d])(\d+)\s*%', desc)
    if m:
        pct = float(m.group(1))
        return round(pct, 4), 2 if is_semi else 1
    # Fractional coupon: "1 3/4%"
    m = _re.search(r'(\d+)\s+(\d+)/(\d+)\s*%', desc)
    if m:
        pct = int(m.group(1)) + int(m.group(2)) / int(m.group(3))
        return round(pct, 4), 2
    return None, None

def _bond_yield_curve(bonds):
    today = datetime.date.today()
    targets = [2, 3, 5, 7, 10, 15, 20, 30]

    def _curve(paese_kw, only_cats=None):
        pts = []
        for b in bonds:
            if b.get('yield') is None or not b.get('scadenza'): continue
            mon = b.get('monitor', '')
            if any(k in mon for k in ('Bancari','Corporate','Green')): continue
            if paese_kw and paese_kw not in b.get('paese', ''): continue
            if only_cats:
                cat = _bcat(mon, b.get('isin',''), b.get('descrizione',''))
                if cat not in only_cats: continue
            try:
                scad = datetime.date.fromisoformat(b['scadenza'])
                yrs  = (scad - today).days / 365.25
                yld  = b['yield']
                # Skip inflation-linked real yields (typically < 2%)
                if 0.3 < yrs < 36 and 2.0 <= yld <= 20:
                    pts.append((yrs, yld))
            except Exception:
                pass
        result = []
        for t in targets:
            if not pts: break
            nearest = min(pts, key=lambda x: abs(x[0] - t))
            if abs(nearest[0] - t) <= t * 0.7:
                result.append([round(nearest[0], 2), round(nearest[1], 3)])
        return result

    return {
        # Only nominal BTP (excludes BTP€i, BTP Italia, BOT)
        'BTP':  _curve('Italia', only_cats={'BTP', 'CCT', 'BTP USD'}),
        'Bund': _curve('Germania'),
        'OAT':  _curve('Francia', only_cats={'OAT'}),
    }

# Expected inflation by index type (ECB Survey of Professional Forecasters, Dec 2026)
_BOND_INFL = {
    'BTP€i':     (2.0,  'Eurozone HICP — ECB Survey of Professional Forecasters'),
    'BTP Italia': (2.1, 'Italian FOI — Banca d\'Italia / Consensus Economics'),
    'BTP Futura': (2.1, 'Italian FOI — Banca d\'Italia / Consensus Economics'),
}

def _bond_stimato(yld_reale, cat, today_str):
    """Return rendimento_stimato_con_inflazione dict for indexed bonds."""
    info = _BOND_INFL.get(cat)
    if info is None or yld_reale is None:
        return None
    infl_pct, source = info
    stimato = round(((1 + yld_reale/100) * (1 + infl_pct/100) - 1) * 100, 4)
    return {
        'valore':          stimato,
        'inflazione_usata': f'{infl_pct}% — {source}',
        'data':             today_str,
    }

_CAT_EMITTENTE = {
    # Italian
    'BTP': 'Repubblica Italiana', 'BOT': 'Repubblica Italiana',
    'CCT': 'Repubblica Italiana', 'BTP Italia': 'Repubblica Italiana',
    'BTP€i': 'Repubblica Italiana', 'BTP Valore': 'Repubblica Italiana',
    'BTP Futura': 'Repubblica Italiana', 'BTP Più': 'Repubblica Italiana',
    'BTP USD': 'Repubblica Italiana',
    # German
    'Bund': 'Repubblica Federale di Germania',
    # French
    'OAT': 'Repubblica Francese',
    # US
    'US Treasury': 'Tesoro degli Stati Uniti',
}

def _last_trading_day():
    """Return most recent weekday before or on today (skips Sat/Sun)."""
    d = datetime.date.today()
    # If today is Sunday(6) go to Friday, Saturday(5) go to Friday
    if d.weekday() == 6: d -= datetime.timedelta(days=2)
    elif d.weekday() == 5: d -= datetime.timedelta(days=1)
    return d.isoformat()

def _handle_bond_titoli_api():
    with _bond_state_lock:
        bonds      = list(_bond_state['bonds'])
        last_upd   = _bond_state['last_update']
    if not bonds:
        print('[bond/titoli] cold start — scraping…', flush=True)
        _bond_refresh_data()
        with _bond_state_lock:
            bonds    = list(_bond_state['bonds'])
            last_upd = _bond_state['last_update']

    today_str    = datetime.date.today().isoformat()
    data_prezzo  = _last_trading_day()
    out = []; esclusi = 0
    for b in bonds:
        p = b.get('prezzo'); y = b.get('yield'); d = b.get('duration')
        if p is None or y is None or d is None:
            esclusi += 1; continue
        isin = b.get('isin',''); desc = b.get('descrizione','')
        cat  = _bcat(b.get('monitor',''), isin, desc)
        tax  = _btax(isin, cat)
        ced, freq = _bcedola(desc)
        indexed = cat in _BOND_INDEXED_CATS
        emittente = _CAT_EMITTENTE.get(cat) or b.get('emittente','')
        titolo = {
            'isin':               isin,
            'descrizione':        desc,
            'emittente':          emittente,
            'paese':              b.get('paese',''),
            'categoria':          cat,
            'indicizzato':        indexed,
            'valuta':             b.get('divisa','EUR'),
            'cedola':             ced,
            'frequenza_cedola':   freq,
            'scadenza':           b.get('scadenza'),
            'prezzo':             round(p, 4),
            'data_prezzo':        data_prezzo,
            'rendimento_lordo':   round(y, 4),
            'rendimento_netto':   round(y * (1 - tax), 4),
            'duration_modificata': round(d, 4),
            'z_spread':           b.get('zSpread'),
            'rating':             None,
            'mercato':            b.get('mercato','MOT'),
        }
        if indexed:
            # rendimento_lordo/netto = base real yield (senza indicizzazione)
            titolo['rendimento_reale']                   = round(y, 4)
            titolo['rendimento_stimato_con_inflazione']  = _bond_stimato(y, cat, today_str)
        out.append(titolo)

    print(f'[bond/titoli] {len(out)} inclusi, {esclusi} esclusi per dati mancanti', flush=True)
    return {
        'aggiornato_al': last_upd or datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'titoli':        out,
        'esclusi':       esclusi,
        'curva':         _bond_yield_curve(bonds),
    }


def _bond_handle(handler, method, path, body=None):
    p = path[len('/api/b'):]  # /bonds, /chart/ISIN, /templates, ...

    def j(data, status=200):
        handler.send_response(status)
        handler.send_header('Content-Type', 'application/json; charset=utf-8')
        handler.send_header('Access-Control-Allow-Origin', '*')
        handler.end_headers()
        handler.wfile.write(json.dumps(data, ensure_ascii=False).encode('utf-8'))

    if method == 'GET':
        if p in ('/bonds', '/bonds/'):
            with _bond_state_lock: s = dict(_bond_state)
            j({'bonds': s['bonds'], 'lastUpdate': s['last_update'], 'nextUpdate': s['next_update'],
               'total': len(s['bonds']), 'isUpdating': s['is_updating'], 'errors': s['errors']})

        elif p == '/refresh':
            if not _bond_state['is_updating']:
                threading.Thread(target=_bond_refresh_data, daemon=True).start()
            j({'message': 'Aggiornamento avviato', 'isUpdating': True})

        elif p == '/status':
            with _bond_state_lock: s = dict(_bond_state)
            j({'lastUpdate': s['last_update'], 'nextUpdate': s['next_update'],
               'total': len(s['bonds']), 'isUpdating': s['is_updating'], 'errors': s['errors']})

        elif p.startswith('/chart/'):
            isin    = p[len('/chart/'):].split('?')[0].upper()
            parsed  = urllib.parse.parse_qs(urllib.parse.urlparse(path).query)
            rng     = parsed.get('range', ['max'])[0]
            if rng not in ('ytd','1y','2y','3y','5y','max'): rng = 'max'
            cached  = _bond_chart_cache.get(isin)
            if cached and time.time() - cached['ts'] < BOND_CHART_TTL:
                j(_bond_filter_range(cached['data'], rng)); return
            with _bond_state_lock:
                bond = next((b for b in _bond_state['bonds'] if b['isin'] == isin), None)
            yahoo = _bond_chart_yahoo(isin)
            site  = _bond_chart_site(bond)
            data  = _bond_merge_chart(yahoo, site)
            if not data or not data.get('price'):
                j({'error': 'Nessun dato storico disponibile', 'isin': isin}, 404); return
            if data['price']:
                min_ts = min(r[0] for r in data['price'])
                data['yearsAvailable'] = round((time.time() * 1000 - min_ts) / (365.25 * 24 * 3600 * 1000), 1)
            _bond_chart_cache[isin] = {'data': data, 'ts': time.time()}
            j(_bond_filter_range(data, rng))

        elif p == '/titoli':
            try: j(_handle_bond_titoli_api())
            except Exception as e: j({'error': str(e)}, 500)
        elif p == '/version':     j({'build': _bond_server_build})
        elif p == '/templates':   j(_bond_load('custom-templates.json', []))
        elif p == '/clients':     j(_bond_load('clients.json', []))
        elif p.startswith('/portfolios/'):
            j(_bond_load(f"portfolio_{p[len('/portfolios/'):]}.json", {}))
        elif p == '/notes':       j(_bond_load('notes.json', {}))
        elif p == '/watchlists':
            j(_bond_load('watchlists.json', {'lists': {'1':[],'2':[],'3':[]}, 'names': {'1':'Lista 1','2':'Lista 2','3':'Lista 3'}}))
        elif p == '/alerts':      j(_bond_load('alerts.json', []))
        elif p == '/calendar':    j(_bond_load_calendar())
        elif p == '/macro':
            try: j(_bond_get_macro())
            except Exception as e: j({'error': str(e)}, 500)
        elif p == '/macro-indicators':
            try: j(_bond_get_macro_indicators())
            except Exception as e: j({'error': str(e)}, 500)
        else: j({'error': 'Not found'}, 404)

    elif method == 'POST':
        data = body or {}
        if p == '/templates':
            if not data.get('key'): j({'error': 'key mancante'}, 400); return
            lst = _bond_load('custom-templates.json', [])
            idx = next((i for i,t in enumerate(lst) if t.get('key') == data['key']), -1)
            if idx >= 0: lst[idx] = data
            else: lst.append(data)
            _bond_save('custom-templates.json', lst); j({'ok': True, 'count': len(lst)})
        elif p == '/clients':
            cid, name = data.get('id'), data.get('name')
            if not cid or not name: j({'error': 'id and name required'}, 400); return
            lst = _bond_load('clients.json', [])
            if not any(c['id'] == cid for c in lst): lst.append({'id': cid, 'name': name})
            _bond_save('clients.json', lst); j({'ok': True})
        elif p.startswith('/portfolios/'):
            _bond_save(f"portfolio_{p[len('/portfolios/'):]}.json", data); j({'ok': True})
        elif p.startswith('/notes/'):
            notes = _bond_load('notes.json', {})
            notes[p[len('/notes/'):]] = data.get('text', '') if isinstance(data, dict) else ''
            _bond_save('notes.json', notes); j({'ok': True})
        elif p == '/watchlists':
            _bond_save('watchlists.json', data); j({'ok': True})
        elif p == '/alerts':
            if not data.get('id'): data['id'] = str(int(time.time() * 1000))
            lst = _bond_load('alerts.json', [])
            idx = next((i for i,a in enumerate(lst) if a.get('id') == data['id']), -1)
            if idx >= 0: lst[idx] = data
            else: lst.append(data)
            _bond_save('alerts.json', lst); j({'ok': True})
        elif p == '/calendar':
            custom = _bond_load('calendar-events.json', [])
            custom.append({**data, 'id': 'evt_' + str(int(time.time() * 1000))})
            _bond_save('calendar-events.json', custom); j({'ok': True})
        else: j({'error': 'Not found'}, 404)

    elif method == 'DELETE':
        if p.startswith('/templates/'):
            key = urllib.parse.unquote(p[len('/templates/'):])
            lst = [t for t in _bond_load('custom-templates.json', []) if t.get('key') != key]
            _bond_save('custom-templates.json', lst); j({'ok': True})
        elif p.startswith('/clients/'):
            lst = [c for c in _bond_load('clients.json', []) if c.get('id') != p[len('/clients/'):]]
            _bond_save('clients.json', lst); j({'ok': True})
        elif p.startswith('/alerts/'):
            lst = [a for a in _bond_load('alerts.json', []) if a.get('id') != p[len('/alerts/'):]]
            _bond_save('alerts.json', lst); j({'ok': True})
        elif p.startswith('/calendar/'):
            custom = [e for e in _bond_load('calendar-events.json', []) if e.get('id') != p[len('/calendar/'):]]
            _bond_save('calendar-events.json', custom); j({'ok': True})
        else: j({'error': 'Not found'}, 404)


# ═══════════════════════════════════════════════════════════════════════
# ■ ETF MODULE — performance via yfinance
# ═══════════════════════════════════════════════════════════════════════
_etf_cache    = {}
ETF_CACHE_TTL = 900  # 15 min

def _etf_fetch_batch(symbols):
    """Fetch ETF performance usando fetch_batch_bulk (già testato e funzionante)."""
    now = time.time()

    # Controlla cache ETF-specifica
    cached_results = []
    to_fetch = []
    for s in symbols:
        c = _etf_cache.get(s)
        if c and now - c['ts'] < ETF_CACHE_TTL:
            cached_results.append(c['data'])
        else:
            to_fetch.append(s)

    if not to_fetch:
        return sorted(cached_results, key=lambda r: symbols.index(r['symbol']) if r['symbol'] in symbols else 999)

    # Usa fetch_batch_bulk (1 chiamata yf.download per tutti)
    raw = fetch_batch_bulk(to_fetch, period='1y', interval='1d')

    today = datetime.datetime.now()
    yr_start_ts = datetime.datetime(today.year, 1, 1).timestamp()
    new_results = []

    for sym in to_fetch:
        data = raw.get(sym)
        if not data or not data.get('closes'):
            continue
        try:
            pairs = [(t, c) for t, c in zip(data['timestamps'], data['closes']) if c is not None]
            if len(pairs) < 5:
                continue
            ts_list, closes = zip(*pairs)
            closes = list(closes)
            ts_list = list(ts_list)
            last = closes[-1]

            def _chg(n, cl=closes):
                idx = max(0, len(cl) - 1 - n)
                ref = cl[idx]
                return round((last / ref - 1) * 100, 2) if ref else None

            def _ytd(cl=closes, tsl=ts_list):
                for i, ts in enumerate(tsl):
                    if ts >= yr_start_ts:
                        ref = cl[i - 1] if i > 0 else cl[0]
                        return round((last / ref - 1) * 100, 2) if ref else None
                return _chg(len(cl) - 1)

            result = {
                'symbol': sym,
                'price': round(last, 4),
                'currency': data.get('currency', ''),
                'change1d': _chg(1), 'change1w': _chg(5),
                'change1m': _chg(21), 'changeYTD': _ytd(),
                'change1y': _chg(252),
            }
            _etf_cache[sym] = {'data': result, 'ts': now}
            new_results.append(result)
        except Exception as e:
            print(f'[etf-batch] {sym}: {e}')

    all_results = cached_results + new_results
    return sorted(all_results, key=lambda r: symbols.index(r['symbol']) if r['symbol'] in symbols else 999)


def _etf_fetch_perf(symbol):
    res = _etf_fetch_batch([symbol])
    return res[0] if res else None


if __name__ == '__main__':
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    print(f'\n  Monitor Mercati — http://localhost:{PORT}/monitor-mercati.html\n')
    print('  (Ctrl+C per fermare)\n')
    class _Server(http.server.ThreadingHTTPServer):
        daemon_threads = True          # I thread hung non bloccano il restart
        request_queue_size = 50        # Coda connessioni OS
        allow_reuse_address = True

    with _Server(('', PORT), Handler) as srv:
        print(f'  Server avviato (daemon_threads=True, max queue={srv.request_queue_size})')
        srv.serve_forever()
