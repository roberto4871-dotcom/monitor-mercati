import sys, os, datetime
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from storico_tassi import giorno_di_borsa, riferimento, precedente

D = datetime.date


def q(b, t):
    return {'IT10Y-IT': {'yield': b}, 'DE10Y-DE': {'yield': t}}


def roma(g, h, m=0):
    return datetime.datetime(2026, 12, g, h, m)


def test_festivi():
    assert giorno_di_borsa(D(2026, 12, 28)) and giorno_di_borsa(D(2026, 12, 30))
    for g in (24, 25, 26, 27, 31):
        assert not giorno_di_borsa(D(2026, 12, g))
    assert not giorno_di_borsa(D(2027, 3, 26)) and not giorno_di_borsa(D(2027, 3, 29))


def test_chiusura_di_oggi():
    snap = {'date': '2026-12-29', 'cnbc': q(4.361, 3.2846)}
    assert riferimento(snap, q(4.4, 3.3), roma(29, 17, 40)) == (4.361, 3.2846, '2026-12-29', True)


def test_giro_dopo_mezzanotte_tiene_la_data_giusta():
    snap = {'date': '2026-12-28', 'cnbc': q(4.3153, 3.2525)}
    assert riferimento(snap, q(4.33, 3.26), roma(29, 1, 48)) == (4.3153, 3.2525, '2026-12-28', True)


def test_quotazione_in_corso_non_e_chiusura():
    snap = {'date': '2026-12-29', 'cnbc': q(4.361, 3.2846)}
    assert riferimento(snap, q(4.30, 3.27), roma(30, 11)) == (4.30, 3.27, '2026-12-30', False)


def test_senza_fotografia_vale_il_dato_subito_dopo_la_chiusura():
    assert riferimento({}, q(4.3, 3.2), roma(30, 17, 40))[3] is True
    assert riferimento({}, q(4.3, 3.2), roma(30, 21))[3] is False


def test_festivo_mai_nello_storico():
    snap = {'date': '2026-12-25', 'cnbc': q(4.3291, 3.2623)}
    assert riferimento(snap, q(4.3291, 3.2623), roma(25, 17, 40))[3] is False


def test_fonte_muta():
    assert riferimento({}, {}, roma(30, 17, 40)) is None


def test_precedente():
    s = [{'data': '2026-12-28'}, {'data': '2026-12-23'}, {'data': '2026-12-29'}]
    assert precedente(s, '2026-12-29') == {'data': '2026-12-28'}
    assert precedente(s, '2026-12-23') is None


if __name__ == '__main__':
    for nome, f in list(globals().items()):
        if nome.startswith('test_'):
            f()
    print('OK test_storico_tassi')
