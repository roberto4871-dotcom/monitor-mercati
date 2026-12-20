import os, threading
import pandas as pd
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
i = src.index('_SIMBOLI_SENZA_WEEKEND = '); j = src.index('def _yf_limita')
ns = {}
exec(src[i:j], ns)
f = ns['_senza_weekend']

def test():
    idx = pd.DatetimeIndex(pd.to_datetime(['2026-12-17', '2026-12-18', '2026-12-20']))
    h = pd.DataFrame({'Close': [1.0, 2.0, 2.0]}, index=idx)
    out = f(h)
    assert list(out.index.strftime('%Y-%m-%d')) == ['2026-12-17', '2026-12-18']
    ok = pd.DataFrame({'Close': [1.0, 2.0]}, index=idx[:2])
    assert len(f(ok)) == 2
    cols = pd.MultiIndex.from_product([['Close'], ['^768692-ARS-STRD', 'ARGT']])
    m = pd.DataFrame([[1, 1], [2, 2], [2, 3]], index=idx, columns=cols, dtype=float)
    o = f(m, simboli=True)
    assert pd.isna(o.iloc[2, 0]) and o.iloc[2, 1] == 3.0   # solo il simbolo elencato viene azzerato
    print('test_senza_weekend OK')

if __name__ == '__main__':
    test()
