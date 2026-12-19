import os, types, time, datetime
import pandas as pd
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
a = src.index('def _fill_nan_close_from_quote')
b = src.index('def _compute_full_signal_py')
ns = {'time': time, 'datetime': datetime}
exec(src[a:b], ns)
f = ns['_fill_nan_close_from_quote']

FINE = 1797611400  # 18/12/2026 17:30 Roma
def hist(last):
    idx = pd.to_datetime(['2026-12-17', '2026-12-18']).tz_localize('Europe/Rome')
    return pd.DataFrame({'Close': [23.2, last]}, index=idx)
def tk(px=23.63, rmt=FINE + 300, tz='Europe/Rome'):
    return types.SimpleNamespace(history_metadata={'regularMarketPrice': px, 'regularMarketTime': rmt,
        'exchangeTimezoneName': tz, 'currentTradingPeriod': {'regular': {'end': FINE}}})

def test_nan_riempito_da_quote():
    h, fonte = f(tk(), hist(float('nan')), now_ts=FINE + 3600)
    assert fonte == 'quote_yahoo' and h['Close'].iloc[-1] == 23.63

def test_barra_valida_non_toccata():
    h, fonte = f(tk(), hist(23.5), now_ts=FINE + 3600)
    assert fonte == 'barra_giornaliera' and h['Close'].iloc[-1] == 23.5

def test_mercato_aperto_non_usa_quote():
    assert f(tk(), hist(float('nan')), now_ts=FINE - 3600)[1] == 'barra_giornaliera'

def test_quote_di_altro_giorno_ignorata():
    assert f(tk(rmt=FINE - 86400 + 300), hist(float('nan')), now_ts=FINE + 3600)[1] == 'barra_giornaliera'

if __name__ == '__main__':
    for n, fn in list(globals().items()):
        if n.startswith('test_'): fn()
    print('ok')
