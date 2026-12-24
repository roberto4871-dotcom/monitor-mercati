import sys, os, datetime
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from chiusure_mercati import ultima_seduta_chiusa, ultima_chiusura_prevista

UTC = datetime.timezone.utc
D = datetime.date


def t(g, h, m=0):
    return datetime.datetime(2026, 12, g, h, m, tzinfo=UTC)


def test_seduta_in_corso_non_conta():
    barre = [D(2026, 12, 22), D(2026, 12, 23)]
    assert ultima_seduta_chiusa(barre, '^GSPC', t(23, 15)) == '2026-12-22'
    assert ultima_seduta_chiusa(barre, '^GSPC', t(23, 21, 34)) == '2026-12-23'
    assert ultima_seduta_chiusa(barre, 'FTSEMIB.MI', t(23, 13)) == '2026-12-22'
    assert ultima_seduta_chiusa(barre, 'FTSEMIB.MI', t(25, 8)) == '2026-12-23'


def test_ultima_chiusura_prevista():
    # 23/12 alle 21:34 UTC: Wall Street ha chiuso alle 21:05 UTC
    assert ultima_chiusura_prevista(t(23, 21, 34)) == t(23, 21, 5)
    # 23/12 alle 16:40 UTC (17:40 Roma): Europa appena chiusa
    assert ultima_chiusura_prevista(t(23, 16, 40)) == t(23, 16, 36)
    # sabato: venerdi' Wall Street
    assert ultima_chiusura_prevista(t(26, 6)) == t(25, 21, 5)


if __name__ == '__main__':
    for n, f in list(globals().items()):
        if n.startswith('test_'):
            f(); print('ok', n)
