"""Unico punto di passaggio delle richieste di prezzi a Yahoo (Ticker.history e download).

- un rifiuto si riprova, con attesa crescente;
- dopo un rifiuto tutti rallentano: pochi per volta, per un paio di minuti;
- se Yahoo continua a rifiutare vale l'ultimo dato buono (al massimo di 2 ore), con la sua data
  in attrs['memoria_del'];
- se i rifiuti si accumulano tutti si fermano un momento, e non si insiste piu' (meno carico);
- senza un dato buono recente, per pochi simboli c'e' la riserva (FRED);
- per ogni simbolo si annota la fonte usata (vedi fonti());
- un simbolo che risponde vuoto senza aver mai dato nulla (contratto scaduto) non si insiste.
"""
import datetime
import threading
import time
from collections import OrderedDict

ATTESE = (3, 10, 25)          # secondi prima di ogni nuovo tentativo dopo un rifiuto
MEMORIA_SEC = 7200
VUOTO_SEC = 3600
PRUDENZA_SEC = 120
PRUDENZA_PARALLELI = 2
MAX_VOCI = 2000
FRENO_DOPO, BLOCCO_DOPO = 6, 20     # rifiuti di fila: pausa per tutti / un solo tentativo
FONTI_SEC = 6 * 3600


def rifiuto(e):
    s = f'{type(e).__name__} {e}'.lower()
    return any(x in s for x in ('429', 'too many', 'ratelimit', 'rate limit', 'rate-limit', 'rate limited',
                                'invalid crumb', 'unauthorized'))


def _giorni(v):
    try:
        return datetime.date.fromisoformat(str(v)[:10])
    except ValueError:
        return None


def chiave(chi, args, kw):
    """La stessa richiesta fatta un altro giorno ha la stessa chiave: conta l'ampiezza, non le date."""
    k = {n: str(v) for n, v in kw.items() if n not in ('timeout', 'progress', 'threads')}
    a, b = _giorni(kw.get('start')), _giorni(kw.get('end'))
    if a:
        k['start'] = str(((b or datetime.date.today()) - a).days)
        k.pop('end', None)
    return (chi, tuple(str(x) for x in args), tuple(sorted(k.items())))


class Yahoo:
    def __init__(self, adesso=time.time, dormi=time.sleep, riserva=None, intervallo=0):
        self.adesso, self.dormi, self.riserva = adesso, dormi, riserva
        self.intervallo = intervallo    # secondi minimi tra una richiesta e la successiva
        self.prossima = 0.0
        self.di_fila = 0                # rifiuti consecutivi, di tutti
        self.pausa_fino = 0.0
        self.usate = {}                 # simbolo -> {fonte: (quando, data dell'ultimo dato)}
        self.buoni = OrderedDict()      # chiave -> (quando, dati)
        self.vuoti = {}                 # chiave -> quando
        self.lock = threading.Lock()
        self.prudente_fino = 0.0
        self.pochi = threading.BoundedSemaphore(PRUDENZA_PARALLELI)
        self.conta = {'rifiuti': 0, 'recuperati': 0, 'da_memoria': 0, 'da_riserva': 0, 'persi': 0}

    def _annota(self, simbolo, fonte, dati):
        if not simbolo:
            return
        try:
            ultima = str(dati.index[-1])[:10]
        except Exception:
            ultima = None
        self.usate.setdefault(simbolo, {})[fonte] = (self.adesso(), ultima)

    def fonti(self):
        """{simbolo: {fonte: data dell'ultimo dato}} delle richieste delle ultime ore."""
        limite = self.adesso() - FONTI_SEC
        with self.lock:
            out = {s: {f: d for f, (q, d) in v.items() if q >= limite} for s, v in self.usate.items()}
        return {s: v for s, v in sorted(out.items()) if v}

    def _turno(self):
        """Un ritmo solo per tutti: le raffiche sono cio' che fa scattare il blocco di Yahoo."""
        if not self.intervallo:
            return
        with self.lock:
            ora = self.adesso()
            quando = max(ora, self.prossima)
            self.prossima = quando + self.intervallo
        if quando > ora:
            self.dormi(quando - ora)

    def _chiama(self, fn, args, kw):
        attesa = self.pausa_fino - self.adesso()
        if attesa > 0 and self.di_fila >= BLOCCO_DOPO:
            # blocco in corso: niente richiesta e niente attesa, si passa a memoria o riserva
            raise RuntimeError('Too Many Requests (Yahoo in pausa)')
        if attesa > 0:
            self.dormi(attesa)
        self._turno()
        if self.adesso() < self.prudente_fino:
            with self.pochi:
                return fn(*args, **kw)
        return fn(*args, **kw)

    def avvolgi(self, fn, chi):
        """Sostituto di Ticker.history ('history') o di yf.download ('download')."""
        def _w(*a, **k):
            if chi == 'history':     # la chiave e' il simbolo, non l'oggetto Ticker
                return self.chiedi(chi, fn, a, k, [getattr(a[0], 'ticker', '')] + list(a[1:]))
            return self.chiedi(chi, fn, a, k)
        _w._yf_limitata = True
        return _w

    def chiedi(self, chi, fn, args, kw, argomenti_chiave=None):
        k = chiave(chi, args if argomenti_chiave is None else argomenti_chiave, kw)
        simbolo = str(argomenti_chiave[0]) if argomenti_chiave else None
        with self.lock:
            noto = self.buoni.get(k)
            vuoto_da = self.vuoti.get(k)
        errore, res, rifiutato = None, None, False
        for n in range(len(ATTESE) + 1):
            try:
                res, errore = self._chiama(fn, args, kw), None
            except Exception as e:
                res, errore = None, e
            if res is not None and not getattr(res, 'empty', False):
                with self.lock:
                    self.buoni[k] = (self.adesso(), res.copy())
                    self.buoni.move_to_end(k)
                    while len(self.buoni) > MAX_VOCI:
                        self.buoni.popitem(last=False)
                    self.vuoti.pop(k, None)
                    self.di_fila = 0
                    self._annota(simbolo, 'Yahoo', res)
                    if n:
                        self.conta['recuperati'] += 1
                return res
            rifiutato = errore is not None and rifiuto(errore)
            if rifiutato:
                with self.lock:
                    self.conta['rifiuti'] += 1
                    self.prudente_fino = self.adesso() + PRUDENZA_SEC
                    self.di_fila += 1
                    if self.di_fila >= FRENO_DOPO:
                        self.pausa_fino = self.adesso() + (60 if self.di_fila >= BLOCCO_DOPO else 15)
                if self.di_fila >= BLOCCO_DOPO:
                    break                           # Yahoo e' bloccato: insistere lo prolunga
            elif errore is not None and n >= 1:
                break                               # errore diverso da un rifiuto: un solo nuovo tentativo
            elif errore is None and (n >= 1 or (vuoto_da and self.adesso() - vuoto_da < VUOTO_SEC)):
                break                               # risposta vuota: idem
            if n < len(ATTESE):
                self.dormi(ATTESE[n])
        with self.lock:
            if noto is None:
                noto = self.buoni.get(k)
            if noto and self.adesso() - noto[0] < MEMORIA_SEC:
                self.conta['da_memoria'] += 1
                copia = noto[1].copy()
                copia.attrs['memoria_del'] = datetime.datetime.fromtimestamp(
                    noto[0], datetime.timezone.utc).isoformat()
                self._annota(simbolo, 'Yahoo (memoria)', copia)
                return copia
        if rifiutato and self.riserva and chi == 'history':
            dati = self.riserva(simbolo, kw)
            if dati is not None:
                with self.lock:
                    self.conta['da_riserva'] += 1
                    self._annota(simbolo, 'FRED', dati)
                return dati
        with self.lock:
            self.conta['persi'] += 1
            if errore is None and not rifiutato:
                self.vuoti[k] = self.adesso()
        if errore is not None:
            raise errore
        return res
