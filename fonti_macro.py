"""Inflazione e tassi ufficiali: per ogni dato una fonte e una seconda fonte ufficiale.
Nessun valore e' scritto nel codice: se nessuna fonte risponde resta l'ultimo dato salvato."""
import csv
import datetime
import io
import re
from concurrent.futures import ThreadPoolExecutor

import requests

_H = {'User-Agent': 'Mozilla/5.0 (compatible; MarketMonitor/1.0)'}
_MESI = {m: i + 1 for i, m in enumerate(
    ('jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'))}


def _get(url, attesa=10):
    r = requests.get(url, timeout=attesa, headers=_H)
    r.raise_for_status()
    return r.text


def _testo(html):
    return re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', html)).strip()


def _righe(html):
    """Celle di testo di ogni riga della prima tabella con dati."""
    corpo = html[html.index('<tbody'):]
    corpo = corpo[:corpo.index('</tbody>')]
    return [[_testo(c) for c in re.findall(r'<t[dh][^>]*>(.*?)</t[dh]>', riga, re.S)]
            for riga in re.findall(r'<tr[^>]*>(.*?)</tr>', corpo, re.S)]


def _iso(giorno, mese, anno):
    anno = int(anno)
    return datetime.date(anno + 2000 if anno < 100 else anno, _MESI[mese[:3].lower()], int(giorno)).isoformat()


# ── BCE ──────────────────────────────────────────────────────────────────────
def leggi_pagina_bce(html):
    """Prima riga della tabella: anno, «23 Dec.», depositi, rifinanziamento, variabile, marginale."""
    anno, data, dfr, mrr = _righe(html)[0][:4]
    giorno, mese = data.split()[:2]
    d = _iso(giorno, mese, anno)
    return {'ECB_DFR': {'v': float(dfr), 'date': d}, 'ECB_MRR': {'v': float(mrr), 'date': d}}


def _bce_api(serie):
    testo = _get(f'https://data-api.ecb.europa.eu/service/data/FM/{serie}?lastNObservations=1&format=csvdata')
    riga = list(csv.DictReader(io.StringIO(testo)))[-1]
    return {'v': float(riga['OBS_VALUE']), 'date': riga['TIME_PERIOD'][:10]}


def tassi_bce():
    out = {}
    for chiave, serie in (('ECB_DFR', 'B.U2.EUR.4F.KR.DFR.LEV'), ('ECB_MRR', 'B.U2.EUR.4F.KR.MRR_FR.LEV')):
        try:
            out[chiave] = {**_bce_api(serie), 'src': 'BCE (dati)'}
        except Exception as e:
            print(f'  [macro] {chiave} API BCE: {e}', flush=True)
    if len(out) < 2:
        try:
            pagina = leggi_pagina_bce(_get(
                'https://www.ecb.europa.eu/stats/policy_and_exchange_rates/key_ecb_interest_rates/html/index.en.html'))
            for k, v in pagina.items():
                out.setdefault(k, {**v, 'src': 'BCE (sito)'})
        except Exception as e:
            print(f'  [macro] pagina BCE: {e}', flush=True)
    return out


# ── Fed ──────────────────────────────────────────────────────────────────────
def leggi_pagina_fed(html):
    """Ultima decisione: «December 10 | 25 | 0 | 4.00-4.25» sotto il titolo dell'anno."""
    inizio = html.index('<table')
    anno = re.findall(r'<h4>\s*(\d{4})\s*</h4>', html[:inizio])[-1]
    riga = _righe(html[inizio:])[0]
    mese, giorno = riga[0].split()[:2]
    return {'v': float(riga[-1].split('-')[-1]), 'date': _iso(giorno, mese, anno)}


def tasso_fed():
    try:
        import json
        voce = json.loads(_get('https://markets.newyorkfed.org/api/rates/unsecured/effr/last/1.json'))['refRates'][0]
        return {'v': float(voce['targetRateTo']), 'date': voce['effectiveDate'], 'src': 'NY Fed'}
    except Exception as e:
        print(f'  [macro] NY Fed: {e}', flush=True)
    return {**leggi_pagina_fed(_get('https://www.federalreserve.gov/monetarypolicy/openmarket.htm')),
            'src': 'Federal Reserve'}


# ── Bank of England ──────────────────────────────────────────────────────────
def leggi_pagina_boe(html):
    data, tasso = _righe(html)[0][:2]
    return {'v': float(tasso), 'date': _iso(*data.split())}


def tasso_boe():
    try:
        oggi = datetime.date.today()
        inizio = (oggi - datetime.timedelta(days=180)).strftime('%d/%b/%Y')
        testo = _get('https://www.bankofengland.co.uk/boeapps/database/_iadb-FromShowColumns.asp'
                     f'?csv.x=yes&Datefrom={inizio}&Dateto={oggi.strftime("%d/%b/%Y")}'
                     '&SeriesCodes=IUDBEDR&CSVF=TT&UsingCodes=Y&VPD=Y&VFD=N')
        for riga in reversed(testo.splitlines()):
            m = re.match(r'"?(\d{1,2}) (\w{3}) (\d{2,4})"?,\s*"?([\d.]+)', riga)
            if m:
                return {'v': float(m.group(4)), 'date': _iso(*m.groups()[:3]), 'src': 'BoE (dati)'}
        raise ValueError('nessuna riga con un tasso')
    except Exception as e:
        print(f'  [macro] BoE: {e}', flush=True)
    return {**leggi_pagina_boe(_get('https://www.bankofengland.co.uk/boeapps/database/Bank-Rate.asp')),
            'src': 'BoE (sito)'}


# ── Banca del Giappone ───────────────────────────────────────────────────────
def tasso_boj():
    """Tasso overnight non garantito (quello che la BoJ guida con le sue decisioni)."""
    import json
    da = (datetime.date.today() - datetime.timedelta(days=70)).strftime('%Y%m')
    try:
        serie = json.loads(_get('https://www.stat-search.boj.or.jp/api/v1/getDataCode?db=FM01&code=STRDCLUCON'
                                f'&format=json&lang=en&startDate={da}'))['RESULTSET'][0]['VALUES']
        giorni = [(d, v) for d, v in zip(serie['SURVEY_DATES'], serie['VALUES']) if v is not None]
        d, v = giorni[-1]
        d = str(d)
        return {'v': float(v), 'date': f'{d[:4]}-{d[4:6]}-{d[6:]}', 'src': 'BoJ'}
    except Exception as e:
        print(f'  [macro] BoJ: {e}', flush=True)
    riga = [r for r in _get('https://fred.stlouisfed.org/graph/fredgraph.csv?id=IRSTCI01JPM156N').splitlines()
            if r and r[-1].isdigit()][-1].split(',')
    return {'v': float(riga[1]), 'date': riga[0], 'src': 'FRED'}


# ── Banca nazionale svizzera ─────────────────────────────────────────────────
def leggi_rss_snb(testo):
    v, d = re.search(r'CH: (-?[\d.]+) SNBLZ (\d{4}-\d{2}-\d{2})', testo).groups()
    return {'v': float(v), 'date': d}


def tasso_snb():
    try:
        da = (datetime.date.today() - datetime.timedelta(days=40)).isoformat()
        testo = _get(f'https://data.snb.ch/api/cube/snbgwdzid/data/csv/en?dimSel=D0(LZ)&fromDate={da}')
        righe = re.findall(r'"(\d{4}-\d{2}-\d{2})";"LZ";"(-?[\d.]+)"', testo)
        d, v = righe[-1]
        return {'v': float(v), 'date': d, 'src': 'BNS (dati)'}
    except Exception as e:
        print(f'  [macro] BNS dati: {e}', flush=True)
    return {**leggi_rss_snb(_get('https://www.snb.ch/public/en/rss/interestRates')), 'src': 'BNS (sito)'}


# ── Inflazione ───────────────────────────────────────────────────────────────
def leggi_eurostat(d):
    """{paese: ultimo valore} dal formato JSON-stat (dimensioni: geo x time)."""
    geo = d['dimension']['geo']['category']['index']
    tempo = d['dimension']['time']['category']['index']
    n = len(tempo)
    out = {}
    for paese, i in geo.items():
        for periodo, j in sorted(tempo.items(), key=lambda x: -x[1]):
            v = d['value'].get(str(i * n + j))
            if v is not None:
                out['U2' if paese == 'EA' else paese] = {'v': round(float(v), 2), 'date': periodo, 'src': 'Eurostat'}
                break
    return out


def inflazione_europa():
    import json
    try:
        out = leggi_eurostat(json.loads(_get(
            'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/prc_hicp_minr?format=JSON'
            '&unit=RCH_A&coicop18=TOTAL&geo=EA&geo=DE&geo=IT&geo=FR&geo=ES&lastTimePeriod=4')))
    except Exception as e:
        print(f'  [macro] Eurostat: {e}', flush=True)
        out = {}
    for paese in ('U2', 'DE', 'IT', 'FR', 'ES'):      # seconda fonte: BIS (indice nazionale dei prezzi)
        if paese in out:
            continue
        try:
            testo = _get('https://stats.bis.org/api/v1/data/BIS,WS_LONG_CPI,1.0/'
                         f'M.{"XM" if paese == "U2" else paese}.771?lastNObservations=3&format=csvdata')
            r = max(csv.DictReader(io.StringIO(testo)), key=lambda x: x['TIME_PERIOD'])
            out[paese] = {'v': round(float(r['OBS_VALUE']), 2), 'date': r['TIME_PERIOD'], 'src': 'BIS', 'label': 'CPI'}
        except Exception as e:
            print(f'  [macro] BIS {paese}: {e}', flush=True)
    return out


def inflazione_usa():
    anno = datetime.date.today().year
    r = requests.post('https://api.bls.gov/publicAPI/v1/timeseries/data/', timeout=15, headers=_H,
                      json={'seriesid': ['CUUR0000SA0', 'CUUR0000SA0L1E'],
                            'startyear': str(anno - 2), 'endyear': str(anno)})
    out = {}
    for serie in r.json().get('Results', {}).get('series', []):
        valori = {(x['year'], x['period']): float(x['value']) for x in serie['data']
                  if x['period'].startswith('M') and x['value'] not in ('-', '')}
        if not valori:
            continue
        a, m = max(valori)
        prima = valori.get((str(int(a) - 1), m))
        if prima:
            chiave = 'US' if serie['seriesID'] == 'CUUR0000SA0' else 'US_core'
            out[chiave] = {'v': round((valori[(a, m)] / prima - 1) * 100, 1), 'date': f'{a}-{m[1:]}', 'src': 'BLS'}
    return out


# ── Ultima decisione di ogni banca (dal suo sito) ────────────────────────────
_VERSO = {'raise': 'hike', 'raises': 'hike', 'increase': 'hike', 'increases': 'hike', 'tighten': 'hike',
          'lower': 'cut', 'lowers': 'cut', 'reduce': 'cut', 'reduces': 'cut', 'cut': 'cut', 'cuts': 'cut',
          'maintain': 'hold', 'keep': 'hold', 'leaves': 'hold', 'unchanged': 'hold'}
_FRASI = {
    'FED': r'decided to (raise|lower|maintain) the target range',
    'ECB': r'Governing Council (?:today )?decided to (raise|increase|lower|reduce|cut|keep) the three key ECB',
    'BOE': r'voted[^.]{0,120}? to (increase|raise|reduce|lower|cut|maintain) Bank Rate',
    'SNB': r'Swiss National Bank (raises|increases|lowers|reduces|cuts|leaves) (?:the )?SNB policy rate',
}


def verso(banca, testo):
    """'hike', 'cut' o 'hold' dalla frase del comunicato; errore se la frase non c'e'."""
    return _VERSO[re.search(_FRASI[banca], testo, re.I).group(1).lower()]


def _decisione(banca, url, data):
    return {'trend': verso(banca, _testo(_get(url, 20)).replace('\xa0', ' ')), 'date': data, 'url': url}


def decisione_fed():
    base = 'https://www.federalreserve.gov'
    giorno = max(re.findall(r'monetary(\d{8})a\.htm', _get(base + '/monetarypolicy/fomccalendars.htm', 20)))
    return _decisione('FED', f'{base}/newsevents/pressreleases/monetary{giorno}a.htm',
                      f'{giorno[:4]}-{giorno[4:6]}-{giorno[6:]}')


def decisione_bce():
    base = 'https://www.ecb.europa.eu/press/'
    anno = datetime.date.today().year
    for a in (anno, anno - 1):      # a gennaio l'anno nuovo puo' essere ancora vuoto
        try:
            link = re.findall(r'/press/pr/date/\d{4}/html/(ecb\.mp(\d{6})~\w+\.en\.html)',
                              _get(f'{base}govcdec/mopo/{a}/html/index_include.en.html', 20))
            nome, g = max(link, key=lambda x: x[1])
            return _decisione('ECB', f'{base}pr/date/{a}/html/{nome}', f'20{g[:2]}-{g[2:4]}-{g[4:]}')
        except (ValueError, requests.HTTPError):
            if a != anno:
                raise


def decisione_boe():
    base = 'https://www.bankofengland.co.uk'
    pagina = _get(base + '/monetary-policy/the-interest-rate-bank-rate', 20)
    voci = re.findall(r'(/monetary-policy-summary-and-minutes/(\d{4})/([a-z]+)-\d{4})', pagina)
    url = base + max(voci, key=lambda v: (v[1], _MESI[v[2][:3]]))[0]
    testo = _testo(_get(url, 20))
    data = _iso(*re.search(r'Published on:? (\d{1,2}) (\w+) (\d{4})', testo).groups())
    return {'trend': verso('BOE', testo), 'date': data, 'url': url}


def decisione_snb():
    rss = _get('https://www.snb.ch/public/en/rss/pressrel', 20)
    data, url = re.search(r'Monetary policy assessment of \d.*?<link>(https://[^<]*pre_(\d{8}))</link>',
                          rss, re.S).group(2, 1)
    return _decisione('SNB', url, f'{data[:4]}-{data[4:6]}-{data[6:]}')


def verso_dal_tasso(giorno, serie):
    """Confronta il tasso del giorno della riunione con l'ultimo dei giorni dopo. serie: [(AAAAMMGG, valore)]."""
    prima = [v for d, v in serie if d <= giorno and v is not None]
    dopo = [v for d, v in serie if d > giorno and v is not None]
    if not prima or not dopo:
        return None                 # decisione di oggi: resta quella salvata finche' non c'e' il tasso nuovo
    scarto = dopo[-1] - prima[-1]
    return 'hike' if scarto > 0.1 else 'cut' if scarto < -0.1 else 'hold'


def decisione_boj():
    """Data dalla pagina delle riunioni della BoJ, verso dal tasso overnight pubblicato dalla BoJ."""
    import json
    anno = datetime.date.today().year
    date = []
    for a in (anno, anno - 1):
        try:
            url = f'https://www.boj.or.jp/en/mopo/mpmdeci/state_{a}/index.htm'
            testo = _testo(_get(url, 20)).replace('&nbsp;', ' ').replace('\xa0', ' ')
            date = [_iso(g, m, y) for m, g, y in re.findall(
                r'([A-Z][a-z]{2})[a-z]*\.? (\d{1,2}), (\d{4}) (?:Statement on Monetary Policy|Change in the Guideline)', testo)]
        except requests.HTTPError:
            date = []
        if date:
            break
    data = max(date)
    giorno = int(data.replace('-', ''))
    da = (datetime.date.fromisoformat(data) - datetime.timedelta(days=40)).strftime('%Y%m')
    s = json.loads(_get('https://www.stat-search.boj.or.jp/api/v1/getDataCode?db=FM01&code=STRDCLUCON'
                        f'&format=json&lang=en&startDate={da}', 20))['RESULTSET'][0]['VALUES']
    v = verso_dal_tasso(giorno, list(zip(s['SURVEY_DATES'], s['VALUES'])))
    if v is None:
        raise ValueError(f'tasso dopo il {data} non ancora pubblicato')
    return {'trend': v, 'date': data, 'url': url}


# ── Tutto insieme ────────────────────────────────────────────────────────────
_PAESI = [('US', 'USA', '🇺🇸', 'CPI'), ('US_core', 'USA Core', '🇺🇸', 'CPI Core'),
          ('U2', 'Eurozona', '🇪🇺', 'HICP'), ('DE', 'Germania', '🇩🇪', 'HICP'),
          ('IT', 'Italia', '🇮🇹', 'HICP'), ('FR', 'Francia', '🇫🇷', 'HICP'), ('ES', 'Spagna', '🇪🇸', 'HICP')]
_BANCHE = [('ECB_DFR', 'BCE — Depositi', '🇪🇺'), ('ECB_MRR', 'BCE — Rif. Princ.', '🇪🇺'),
           ('BOE', 'Bank of England', '🇬🇧'), ('FED', 'Federal Reserve', '🇺🇸'),
           ('BOJ', 'Banca del Giappone', '🇯🇵'), ('SNB', 'SNB Svizzera', '🇨🇭')]


def raccogli():
    def sicuro(f):
        try:
            return f()
        except Exception as e:
            print(f'  [macro] {f.__name__}: nessuna fonte risponde ({e})', flush=True)
            return None

    with ThreadPoolExecutor(max_workers=12) as ex:
        usa, eur, bce, fed, boe, boj, snb, *dec = ex.map(
            sicuro, (inflazione_usa, inflazione_europa, tassi_bce, tasso_fed, tasso_boe, tasso_boj, tasso_snb,
                     decisione_fed, decisione_bce, decisione_boe, decisione_boj, decisione_snb))
    infl = {**(usa or {}), **(eur or {})}
    tassi = {**(bce or {}), **{k: v for k, v in (('FED', fed), ('BOE', boe), ('BOJ', boj), ('SNB', snb)) if v}}
    return {
        'inflation': {k: {'name': n, 'flag': f, 'label': l, **infl[k]} for k, n, f, l in _PAESI if k in infl},
        'rates': {k: {'name': n, 'flag': f, **tassi[k]} for k, n, f in _BANCHE if k in tassi},
        # a parte, cosi' una decisione non letta lascia quella salvata anche se il tasso e' nuovo
        'decisions': {k: d for k, d in zip(('fed', 'ecb', 'boe', 'boj', 'snb'), dec) if d},
    }
