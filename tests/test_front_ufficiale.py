import os, datetime, time
import pandas as pd
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
a = src.index('_FRONT_CFG = {'); b = src.index('def _brent_front')
ns = {'datetime': datetime, 'time': time}
exec(src[a:b], ns)
c = src.index('def _applica_front'); d = src.index('def _storico_contratto')
exec(src[c:d], ns)
D = datetime.date
seg = ns['_segmenti_front']; scad = ns['_scadenza_future']; applica = ns['_applica_front']

def df(dates, closes, tz='America/New_York'):
    idx = pd.DatetimeIndex(pd.to_datetime(dates)).tz_localize(tz)
    return pd.DataFrame({'Open': closes, 'High': closes, 'Low': closes, 'Close': closes,
                         'Adj Close': closes, 'Volume': [1] * len(closes)}, index=idx)

def test():
    # scadenze (ultimo giorno di negoziazione)
    assert scad('wti', 2027, 1) == D(2026, 12, 21)           # CLF27: 25/12 festivo -> 24/12, meno 3 gg lavorativi
    assert scad('ng', 2027, 1) == D(2026, 12, 29)            # NGF27
    assert scad('terzultimo', 2026, 12) == D(2026, 12, 29)   # HGZ26, SIZ26, PAZ26
    assert scad('giorno_prima_15', 2026, 12) == D(2026, 12, 14)   # ZCZ26, ZWZ26
    assert scad('brent', 2027, 2) == D(2026, 12, 31)         # BZG27
    assert scad('wti', 2026, 12) == D(2026, 11, 20)          # CLZ26
    # contratto di riferimento al 20/12/2026
    f = lambda s, o=D(2026, 12, 20): seg(s, o, 1)[0]
    assert f('BZ=F') == ('BZG27.NYM', D(2026, 12, 1), D(2026, 12, 31))
    assert f('CL=F')[0] == 'CLF27.NYM' and f('CL=F')[2] == D(2026, 12, 21)
    assert f('HG=F')[0] == 'HGZ26.CMX' and f('SI=F')[0] == 'SIZ26.CMX'
    assert f('NG=F')[0] == 'NGF27.NYM'
    assert f('ZC=F')[0] == 'ZCH27.CBT' and f('ZW=F')[0] == 'ZWH27.CBT'
    assert f('PL=F')[0] == 'PLF27.NYM'
    assert f('ZS=F')[0] == 'ZSF27.CBT'
    assert seg('GC=F', D(2026, 12, 20), 1) == []             # GC=F non gestito
    # dopo lo switch: WTI passa a CLG27 dal 22/12, il precedente (CLF27) resta nei segmenti
    s = seg('CL=F', D(2026, 12, 22), 2)
    assert [x[0] for x in s] == ['CLF27.NYM', 'CLG27.NYM'] and s[1][1] == D(2026, 12, 22)
    # rame: il continuo ha l'ultima barra sul marzo (5,45), il contratto di riferimento (dicembre) ha 5,383
    cont = df(['2026-12-16', '2026-12-17', '2026-12-18'], [5.222, 5.411, 5.45])
    hgz = df(['2026-12-16', '2026-12-17', '2026-12-18'], [5.222, 5.411, 5.383])
    out = applica(cont, 'HGZ26.CMX', D(2026, 9, 29), None, hgz, D(2026, 12, 29))
    assert abs(out['Close'].iloc[-1] - 5.383) < 1e-9 and abs(out['Close'].iloc[0] - 5.222) < 1e-9
    # WTI: continuo sul CLG27 (80,69), riferimento CLF27 = 81,25 ufficiale
    cl = df(['2026-12-15', '2026-12-17', '2026-12-18'], [76.08, 81.51, 80.69])
    clf = df(['2026-12-15', '2026-12-17', '2026-12-18'], [76.08, 81.51, 81.25])
    out = applica(cl, 'CLF27.NYM', D(2026, 11, 21), {'2026-12-18': 81.25}, clf, D(2026, 12, 21))
    assert out['Close'].iloc[-1] == 81.25
    # Brent, come prima: +6,19% sulla settimana con il settlement ufficiale 90,01
    cont = df(['2026-12-10', '2026-12-11', '2026-12-17', '2026-12-18'], [90.18, 84.77, 89.66, 87.80])
    feb = df(['2026-12-10', '2026-12-11', '2026-12-17', '2026-12-18'], [90.18, 84.77, 89.66, 90.02])
    out = applica(cont, 'BZG27.NYM', D(2026, 12, 1), ns['_SETTLEMENT_UFFICIALI']['BZ=F'], feb, D(2026, 12, 31))
    c = out['Close']; assert c.iloc[-1] == 90.01 and abs((c.iloc[-1] / c.iloc[1] - 1) * 100 - 6.19) < 0.05
    # barra mancante aggiunta; fuori dalle date del segmento non si tocca nulla; ufficiale assurdo ignorato; weekend scartato
    assert len(applica(cont.iloc[:3], 'X', D(2026, 12, 1), {}, feb, D(2026, 12, 31))) == 4
    assert applica(cont, 'X', D(2026, 12, 15), {}, feb, D(2026, 12, 31))['Close'].iloc[0] == 90.18
    assert applica(feb, 'X', D(2026, 12, 1), {'2026-12-18': 9.0}, feb)['Close'].iloc[-1] == 90.02
    dom = df(['2026-12-20'], [88.0]); assert len(applica(cont, 'X', D(2026, 12, 1), {}, dom)) == 4
    assert applica(cont, 'X', D(2026, 12, 1), {}, None)['Close'].iloc[-1] == 87.80
    # settlement ufficiali del 18/12: coincidono con le barre Yahoo dei contratti di riferimento (nessun cambiamento)
    uff = ns['_SETTLEMENT_UFFICIALI']
    attesi = {'BZ=F': 90.01, 'CL=F': 81.25, 'GC=F': 3677.90, 'PL=F': 1320.60, 'NG=F': 3.571,
              'ZC=F': 441.25, 'ZW=F': 550.50, 'ZS=F': 1271.25}
    for s, px in attesi.items():
        assert uff[s]['2026-12-18'] == px, s
    assert 'HG=F' not in uff and 'SI=F' not in uff and 'PA=F' not in uff      # dicembre: barra Yahoo
    for s, px in attesi.items():
        h = df(['2026-12-17', '2026-12-18'], [px * 0.99, px])
        assert applica(h, None, D(2000, 1, 1), uff[s], None)['Close'].iloc[-1] == px
    print('test_front_ufficiale OK')

if __name__ == '__main__':
    test()
