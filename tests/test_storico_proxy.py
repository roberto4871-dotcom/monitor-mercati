import os
import pandas as pd
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
i = src.index('_PROXY_STORICO = '); j = src.index('def _compute_full_signal_py(')
ns = {}
exec(src[i:j], ns)
f = ns['_estendi_storico_proxy']

def df(dates, closes, tz):
    idx = pd.DatetimeIndex(pd.to_datetime(dates)).tz_localize(tz)
    return pd.DataFrame({'Open': closes, 'High': closes, 'Low': closes, 'Close': closes,
                         'Adj Close': closes, 'Volume': [100] * len(closes)}, index=idx)

proxy = df(pd.bdate_range('2026-01-01', '2026-12-18'), [1000 + k for k in range(len(pd.bdate_range('2026-01-01', '2026-12-18')))], 'America/New_York')
hist = df(pd.bdate_range('2026-12-02', '2026-12-18'), [50.0] * len(pd.bdate_range('2026-12-02', '2026-12-18')), 'Europe/Amsterdam')

def test():
    out, usato = f('PHAU.AS', hist, proxy)
    assert usato and len(out) > len(hist) + 200, len(out)
    assert out.index.is_monotonic_increasing and not out.index.duplicated().any()
    assert out.index.tz is not None and str(out.index.tz) == 'Europe/Amsterdam'
    # giunzione: la barra vera non cambia, la serie e' continua (nessun salto > 2% alla giunzione)
    assert out['Close'].iloc[-1] == 50.0 and (out.loc[hist.index, 'Close'] == 50.0).all()
    k = list(out.index).index(hist.index[0])
    assert abs(out['Close'].iloc[k - 1] / out['Close'].iloc[k] - 1) < 0.02
    # storico gia' lungo: non si tocca
    lungo = df(pd.bdate_range('2025-01-01', '2026-12-18'), [10.0] * len(pd.bdate_range('2025-01-01', '2026-12-18')), 'Europe/Amsterdam')
    assert f('X', lungo, proxy) == (lungo, False) or f('X', lungo, proxy)[1] is False
    # proxy vuoto o senza dati precedenti: nessuna modifica
    assert f('X', hist, proxy.iloc[0:0])[1] is False
    assert f('X', hist, proxy[proxy.index > '2026-12-03'])[1] is False
    print('test_storico_proxy OK')

if __name__ == '__main__':
    test()
