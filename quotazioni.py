"""Quotazioni per la pagina: una richiesta a Yahoo per simbolo, in coda (8 in parallelo),
con nuovi tentativi e l'ultimo dato buono sempre tenuto in memoria."""
import datetime
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, wait
from zoneinfo import ZoneInfo

PARALLELE = 8
PAUSE = (1, 2, 4)          # secondi prima del 2°, 3° e 4° tentativo
TTL_SEDUTA = 180           # seduta aperta: dato buono per 3 minuti
TTL_FESTIVO = 1800         # borsa "aperta" per l'orologio ma senza scambi (festivo)
TTL_LUNGO = 3600           # storici settimanali
ERRORE_TTL = 60            # un simbolo fallito 4 volte non si richiede per 60 secondi
UTC = datetime.timezone.utc

# ── Orari di Borsa ───────────────────────────────────────────────────────────
_EU = ('Europe/Rome', (9, 0), (17, 40))
_US = ('America/New_York', (9, 30), (16, 0))
_LN = ('Europe/London', (8, 0), (16, 35))
_JP = ('Asia/Tokyo', (9, 0), (15, 30))
_HK = ('Asia/Hong_Kong', (9, 30), (16, 10))
_CN = ('Asia/Shanghai', (9, 30), (15, 0))
_SEMPRE = ('UTC', (0, 0), (23, 59))     # cambi e futures: tutto il giorno, lun-ven
_SUFFISSI = {'.MI': _EU, '.PA': _EU, '.DE': _EU, '.AS': _EU, '.SW': _EU, '.MC': _EU, '.BR': _EU,
             '.HE': _EU, '.CO': _EU, '.ST': _EU, '.OL': _EU, '.LS': _EU, '.VI': _EU,
             '.L': _LN, '.IR': _LN, '.T': _JP, '.HK': _HK, '.SS': _CN, '.SZ': _CN}
_INDICI = {**{s: _US for s in ('^GSPC', '^NDX', '^DJI', '^IXIC', '^RUT', '^VIX', '^TNX', '^IRX', '^FVX', '^TYX')},
           **{s: _EU for s in ('^STOXX50E', '^STOXX', '^GDAXI', '^FCHI', '^SSMI', '^IBEX', '^AEX', '^BFX', '^ATX')},
           '^FTSE': _LN, '^N225': _JP, '^HSI': _HK}


def mercato(sym):
    if sym.endswith(('=X', '=F')) or sym.startswith('^'):
        return _INDICI.get(sym, _SEMPRE)
    for suffisso, m in _SUFFISSI.items():
        if sym.endswith(suffisso):
            return m
    return _US if '.' not in sym else _SEMPRE


def _orario(giorno, hm, fuso):
    return datetime.datetime(giorno.year, giorno.month, giorno.day, hm[0], hm[1], tzinfo=ZoneInfo(fuso))


def valido(sym, scaricato, dati, ora, interval='1d'):
    """Il dato scaricato all'istante `scaricato` e' ancora buono all'istante `ora` (epoch)?"""
    eta = ora - scaricato
    if interval != '1d':
        return eta < TTL_LUNGO
    if '-USD' in sym:
        return eta < TTL_SEDUTA
    fuso, apre, chiude = mercato(sym)
    adesso = datetime.datetime.fromtimestamp(ora, ZoneInfo(fuso))
    oggi = adesso.date()
    if oggi.weekday() < 5 and _orario(oggi, apre, fuso) <= adesso <= _orario(oggi, chiude, fuso):
        ultimo = (dati.get('meta') or {}).get('regularMarketTime')
        senza_scambi = (ultimo and datetime.datetime.fromtimestamp(ultimo, ZoneInfo(fuso)).date() < oggi
                        and adesso >= _orario(oggi, apre, fuso) + datetime.timedelta(minutes=45))
        return eta < (TTL_FESTIVO if senza_scambi else TTL_SEDUTA)
    # borsa chiusa: buono fino alla riapertura se scaricato dopo l'ultima chiusura (+20 minuti)
    g = oggi
    while g.weekday() >= 5 or _orario(g, chiude, fuso) > adesso:
        g -= datetime.timedelta(days=1)
    definitivo = (_orario(g, chiude, fuso) + datetime.timedelta(minutes=20)).timestamp()
    return scaricato >= definitivo or eta < TTL_SEDUTA


# ── Scaricamento di un simbolo ───────────────────────────────────────────────
_ANNI = {'1y': 1, '2y': 2, '3y': 3, '5y': 5, '10y': 10}


def _num(v):
    try:
        f = float(v)
        return None if f != f else f
    except (TypeError, ValueError):
        return None


def scarica_yahoo(yf, sym, period, interval, prezzo_dalle_barre=False):
    """Una sola chiamata a Yahoo: storico + ultimo prezzo (metadati). Solleva se non arriva nulla."""
    t = yf.Ticker(sym)
    oggi = datetime.date.today()
    fine = oggi + datetime.timedelta(days=1)
    kw = {'interval': interval, 'auto_adjust': False, 'timeout': 12}
    if period in _ANNI:
        h = t.history(start=oggi.replace(year=oggi.year - _ANNI[period], day=min(oggi.day, 28)), end=fine, **kw)
    elif period == 'max':
        h = t.history(start='1970-01-01', end=fine, **kw)
    elif period in ('1mo', '3mo', '6mo') and interval == '1d':
        # 400 giorni: servono la chiusura di fine anno, 240 sedute e la media a 200
        h = t.history(start=oggi - datetime.timedelta(days=400), end=fine, **kw)
    else:
        h = t.history(period=period, **kw)
    if h is not None and not h.empty:
        h = h.dropna(subset=['Close'])
    if h is None or h.empty:
        raise ValueError(f'Nessun dato per {sym}')

    closes = [_num(v) for v in h['Close'].tolist()]
    ts = [int(d.timestamp()) for d in h.index]
    fuso = str(h.index.tz) if h.index.tz else 'UTC'
    meta = {} if prezzo_dalle_barre else (getattr(t, 'history_metadata', None) or {})
    prezzo = _num(meta.get('regularMarketPrice'))
    quando = meta.get('regularMarketTime')
    if hasattr(quando, 'timestamp'):
        quando = quando.timestamp()
    prec = closes[-2] if len(closes) > 1 else None
    if prezzo and quando and interval == '1d':
        giorno = datetime.datetime.fromtimestamp(quando, h.index.tz or UTC).date()
        prima = [c for d, c in zip(h.index, closes) if d.date() < giorno]
        prec = prima[-1] if prima else None
    else:
        prezzo, quando = closes[-1], ts[-1]

    return {
        'meta': {'regularMarketPrice': prezzo, 'chartPreviousClose': prec,
                 'regularMarketTime': int(quando), 'exchangeTimezoneName': fuso,
                 'currency': meta.get('currency') or 'N/A'},
        'timestamp': ts,
        'closes': closes,
        'opens': [_num(v) for v in h['Open'].tolist()],
        'highs': [_num(v) for v in h['High'].tolist()],
        'lows': [_num(v) for v in h['Low'].tolist()],
        'volumes': [int(v) if v == v else 0 for v in h['Volume'].tolist()],
        'yield_pct': None,
    }


# ── Coda, memoria, nuovi tentativi ───────────────────────────────────────────
def _con_meta(dati, **segni):
    return {**dati, 'meta': {**dati['meta'], **segni}}


class Quotazioni:
    def __init__(self, scarica, dopo_errore=None, pausa=time.sleep, adesso=time.time):
        self.scarica, self.dopo_errore, self.pausa, self.adesso = scarica, dopo_errore, pausa, adesso
        self.memoria = {}      # (sym, period, interval) -> (quando, dati): ultimo dato buono
        self.ripiego = {}      # simbolo -> risposta leggera salvata prima del riavvio
        self.falliti = {}      # chiave -> (quando, messaggio)
        self.in_corso = {}     # chiave -> Future
        self.lock = threading.Lock()
        self.coda = ThreadPoolExecutor(max_workers=PARALLELE, thread_name_prefix='quote')

    def _lavoro(self, chiave):
        errore = None
        try:
            for attesa in (0,) + PAUSE:
                if attesa:
                    self.pausa(attesa)
                try:
                    dati = self.scarica(*chiave)
                    with self.lock:
                        self.memoria[chiave] = (self.adesso(), dati)
                        self.falliti.pop(chiave, None)
                    return dati
                except Exception as e:
                    errore = e
                    if self.dopo_errore:
                        self.dopo_errore(e)
            with self.lock:
                self.falliti[chiave] = (self.adesso(), str(errore)[:160])
            print(f'[quote] {chiave[0]}: 4 tentativi falliti ({errore})', flush=True)
            raise errore
        finally:
            with self.lock:
                self.in_corso.pop(chiave, None)

    def _chiedi(self, chiave):
        with self.lock:
            f = self.in_corso.get(chiave)
            if f:
                return f
            ko = self.falliti.get(chiave)
            if ko and self.adesso() - ko[0] < ERRORE_TTL:
                f = Future()
                f.set_exception(ValueError(ko[1]))
                return f
            f = self.in_corso[chiave] = self.coda.submit(self._lavoro, chiave)
            return f

    def prendi(self, simboli, period, interval, attesa=None, subito=False, leggero=False):
        """{simbolo: dati}. `attesa`: secondi massimi di attesa. `subito`: chi ha gia' un dato in
        memoria lo riceve all'istante (segnato _aggiorno) mentre il nuovo viene scaricato.
        `leggero`: per la tabella vale anche il dato salvato prima del riavvio."""
        out, inattesa = {}, {}
        for sym in simboli:
            chiave = (sym, period, interval)
            with self.lock:
                c = self.memoria.get(chiave)
            salvato = self.ripiego.get(sym) if leggero and interval == '1d' and not c else None
            if salvato and subito:
                self._chiedi(chiave)
                out[sym] = _con_meta(salvato, _aggiorno=True)
                continue
            if c and valido(sym, c[0], c[1], self.adesso(), interval):
                out[sym] = c[1]
            elif c and subito:
                self._chiedi(chiave)
                out[sym] = _con_meta(c[1], _aggiorno=True)
            else:
                inattesa[sym] = (chiave, self._chiedi(chiave), c or (salvato and (0, salvato)))
        if inattesa:
            wait([v[1] for v in inattesa.values()], timeout=attesa)
        for sym, (chiave, f, c) in inattesa.items():
            if f.done() and not f.exception():
                out[sym] = f.result()
            elif c:    # Yahoo non risponde: ultimo dato buono, con la sua data
                out[sym] = _con_meta(c[1], _vecchio=True, _aggiorno=not f.done())
            elif f.done():
                out[sym] = {'error': str(f.exception())}
            else:
                out[sym] = {'error': 'in coda', 'in_coda': True}
        return out

    def riscalda(self, simboli, period='6mo', interval='1d'):
        """Riempie la memoria a gruppi piccoli, cosi' le richieste della pagina non aspettano in fondo."""
        for i in range(0, len(simboli), PARALLELE):
            self.prendi(simboli[i:i + PARALLELE], period, interval)


# ── Risposta leggera per la tabella ──────────────────────────────────────────
_SEDUTE = (1, 5, 7, 21, 22, 26, 42, 52, 63, 104, 118, 156, 240, 252, 260)
BARRE_CORTE = 64


def compatta(dati, ora=None):
    """Solo cio' che serve alla tabella: prezzi di riferimento, medie 50/200 e 64 barre."""
    if 'error' in dati or 'rif' in dati:      # gia' leggera (salvata prima del riavvio)
        return dati
    coppie = [(t, round(c, 6)) for t, c in zip(dati['timestamp'], dati['closes']) if c is not None]
    if not coppie:
        return {'error': 'Nessun dato'}
    cl = [c for _, c in coppie]
    ora = ora or datetime.datetime.now(UTC)
    capodanno = datetime.datetime(ora.year, 1, 1, tzinfo=UTC).timestamp()
    lunedi = (ora - datetime.timedelta(days=ora.weekday())).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    anno_prima = [c for t, c in coppie if t < capodanno]
    fine = anno_prima[-1] if anno_prima else None
    # 15+ chiusure identiche a fine anno = riempitivo errato di Yahoo (stessa regola della pagina)
    errato = len(anno_prima) >= 15 and all(abs(c - fine) < 0.0001 for c in anno_prima[-15:])
    prima_lun = [c for t, c in coppie if t < lunedi]
    n = len(cl)
    medie = {k: (sum(cl[-k:]) / k if n >= k else None) for k in (50, 200)}
    return {
        'meta': dati['meta'],
        'rif': {'fine': None if errato else fine, 'fine_errata': errato,
                'sett': prima_lun[-1] if prima_lun else None,
                'primo': cl[0], 'n': {str(k): cl[-1 - k] for k in _SEDUTE if n > k}},
        'ma': {'above50': None if medie[50] is None else cl[-1] > medie[50],
               'above200': None if medie[200] is None else cl[-1] > medie[200],
               'ma200': None if medie[200] is None else round(medie[200], 6), 'cur': cl[-1]},
        'timestamp': [t for t, _ in coppie[-BARRE_CORTE:]],
        'closes': cl[-BARRE_CORTE:],
    }
