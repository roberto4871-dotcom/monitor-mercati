import os, datetime, time
import pandas as pd
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
a = src.index("_FRONT_UFFICIALE = {'BZ=F'}"); b = src.index('def _correggi_front_ufficiale')
ns = {'datetime': datetime, 'time': time}
exec(src[a:b], ns)
D = datetime.date

def df(dates, closes, tz='America/New_York'):
    idx = pd.DatetimeIndex(pd.to_datetime(dates)).tz_localize(tz)
    return pd.DataFrame({'Open': closes, 'High': closes, 'Low': closes, 'Close': closes,
                         'Adj Close': closes, 'Volume': [1] * len(closes)}, index=idx)

def test():
    f = ns['_brent_front']
    # dicembre 2026: front = febbraio 2027 (scade il 31/12/2026), in carica dal 1/12
    assert f(D(2026, 12, 20)) == ('BZG27.NYM', D(2026, 12, 1))
    assert f(D(2026, 12, 31))[0] == 'BZG27.NYM'          # ultimo giorno del febbraio
    assert f(D(2027, 1, 4))[0] == 'BZH27.NYM'            # poi marzo (scade 29/01)
    assert f(D(2026, 11, 20))[0] == 'BZF27.NYM'          # novembre: gennaio 2027
    # caso reale 18/12: il continuo ha l'ultima barra sul marzo (87,80), il febbraio ha fatto 90,02 (Yahoo) / 90,01 (ICE)
    cont = df(['2026-12-10', '2026-12-11', '2026-12-17', '2026-12-18'], [90.18, 84.77, 89.66, 87.80])
    feb = df(['2026-12-10', '2026-12-11', '2026-12-17', '2026-12-18'], [90.18, 84.77, 89.66, 90.02])
    out = ns['_applica_front'](cont, 'BZG27.NYM', D(2026, 12, 1), ns['_SETTLEMENT_UFFICIALI']['BZ=F'], feb)
    c = out['Close']
    assert c.iloc[-1] == 90.01 and c.loc[c.index[1]] == 84.77 and c.iloc[2] == 89.66
    var = (c.iloc[-1] / c.iloc[1] - 1) * 100
    assert abs(var - 6.19) < 0.05, var                       # +6,2% sugli 84,77 dell'11/12
    # barra mancante nel continuo: viene aggiunta dal contratto
    cont2 = cont.iloc[:3]
    out2 = ns['_applica_front'](cont2, 'BZG27.NYM', D(2026, 12, 1), {}, feb)
    assert len(out2) == 4 and abs(out2['Close'].iloc[-1] - 90.02) < 1e-9
    # prima dell'inizio del front month non si tocca nulla
    out3 = ns['_applica_front'](cont, 'BZG27.NYM', D(2026, 12, 15), {}, feb)
    assert out3['Close'].iloc[0] == 90.18 and out3['Close'].iloc[-1] == 90.02
    # settlement ufficiale assurdo (>3% dal dato) ignorato
    out4 = ns['_applica_front'](feb, 'BZG27.NYM', D(2026, 12, 1), {'2026-12-18': 9.0}, feb)
    assert out4['Close'].iloc[-1] == 90.02
    # storico vuoto / contratto assente: nessun errore
    assert ns['_applica_front'](cont, 'X', D(2026, 12, 1), {}, None)['Close'].iloc[-1] == 87.80
    print('test_brent_front OK')

if __name__ == '__main__':
    test()
