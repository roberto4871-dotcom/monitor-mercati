import os, types, datetime
import pandas as pd
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
a = src.index('def _riempi_chiusure_vuote')
b = src.index('def _handle_serie_6mesi_api')
ns = {'datetime': datetime}
exec(src[a:b], ns)
f = ns['_riempi_chiusure_vuote']

def df(righe):
    idx = pd.to_datetime([r[0] for r in righe]).tz_localize('Europe/Amsterdam')
    return pd.DataFrame({'Close': [r[1] for r in righe]}, index=idx)
NAN = float('nan')
HIST = df([('2026-12-17', 91.27), ('2026-12-18', NAN), ('2026-12-21', NAN), ('2026-12-22', 93.0)])
ORE = df([('2026-12-18 15:00', 92.02), ('2026-12-18 16:00', 92.93), ('2026-12-21 17:00', 93.48), ('2026-12-22 17:00', 93.09)])
PUNTI = [['2026-12-17', 91.27], ['2026-12-22', 93.0]]

def tk(chiamate):
    return types.SimpleNamespace(history=lambda **k: chiamate.append(k) or ORE)

def test_buco_in_mezzo_riempito_con_ultima_ora():
    r = f(tk([]), HIST, list(PUNTI), '2026-12-23')
    assert r == [['2026-12-17', 91.27], ['2026-12-18', 92.93], ['2026-12-21', 93.48], ['2026-12-22', 93.0]]

def test_oggi_non_riempito():
    r = f(tk([]), HIST, [PUNTI[0]], '2026-12-21')
    assert [p[0] for p in r] == ['2026-12-17', '2026-12-18']

def test_senza_vuoti_nessuna_chiamata():
    c = []
    f(tk(c), df([('2026-12-17', 1.0), ('2026-12-22', 2.0)]), list(PUNTI), '2026-12-23')
    assert c == []

if __name__ == '__main__':
    for n, t in list(globals().items()):
        if n.startswith('test_'):
            t()
    print('OK')
