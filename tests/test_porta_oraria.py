import sys, os, datetime
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '.github', 'scripts'))
import porta_oraria as p

T = ['40 15 * * 1-5=+2', '40 16 * * 1-5=+1']

def test():
    assert p.decidi('', T, 1)[0]                       # manuale
    assert p.decidi('40 15 * * 1-5', T, 2)[0]          # estate: parte il cron estivo
    assert not p.decidi('40 16 * * 1-5', T, 2)[0]      # estate: salta quello invernale
    assert p.decidi('40 16 * * 1-5', T, 1)[0]          # inverno: parte l'invernale
    assert not p.decidi('40 15 * * 1-5', T, 1)[0]
    assert p.decidi('0 0 * * *', T, 1)[0]              # sconosciuto: parte
    u = lambda *a: datetime.datetime(*a, tzinfo=datetime.timezone.utc)
    assert p.offset_roma(u(2026, 12, 19, 12)) == 1
    assert p.offset_roma(u(2027, 7, 1, 12)) == 2
    assert p.offset_roma(u(2027, 3, 27, 12)) == 1      # prima del cambio
    assert p.offset_roma(u(2027, 3, 29, 12)) == 2      # dopo il cambio
    print('test_porta_oraria OK')

if __name__ == '__main__':
    test()
