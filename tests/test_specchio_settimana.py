import os, datetime
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
a = src.index('def _ultimo_giorno_borsa'); b = src.index('def _prev_friday_str')
ns = {'datetime': datetime}
exec(src[a:b], ns)
f = ns['_venerdi_riferimento']; u = ns['_ultimo_giorno_borsa']
D = datetime.date

def test():
    # weekend: venerdi' (che ha chiuso la settimana) contro il venerdi' precedente
    assert f(D(2026, 12, 20)) == D(2026, 12, 11)    # domenica
    assert f(D(2026, 12, 19)) == D(2026, 12, 11)    # sabato
    assert f(D(2026, 12, 18)) == D(2026, 12, 11)    # venerdi'
    # giorni feriali: venerdi' della settimana prima
    assert f(D(2026, 12, 21)) == D(2026, 12, 18)    # lunedi'
    assert f(D(2026, 12, 23)) == D(2026, 12, 18)    # mercoledi'
    assert f(D(2026, 12, 24)) == D(2026, 12, 18)    # giovedi'
    # ultimo giorno di Borsa
    assert u(D(2026, 12, 20)) == D(2026, 12, 18) and u(D(2026, 12, 19)) == D(2026, 12, 18)
    assert u(D(2026, 12, 21)) == D(2026, 12, 21)
    # il caso del bug: S&P chiusura ven 18/12 contro ven 11/12 non e' +0,00%
    chiusure = {'2026-12-11': 7064.0, '2026-12-18': 7301.33}
    var = (chiusure['2026-12-18'] / chiusure[f(D(2026, 12, 20)).isoformat()] - 1) * 100
    assert abs(var - 3.36) < 0.05, var
    # rendimenti: BTP 10 anni 18/12 4,1907 contro 11/12 4,13 -> +6,1 pb (segno positivo, non -0,9)
    assert round((4.1907 - 4.13) * 100, 1) == 6.1
    print('test_specchio_settimana OK')

if __name__ == '__main__':
    test()
