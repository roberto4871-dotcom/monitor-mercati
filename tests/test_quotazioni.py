import sys, os, time, threading, datetime
from zoneinfo import ZoneInfo
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import quotazioni as q

ROMA = ZoneInfo('Europe/Rome')


def ep(g, h, m=0):
    return datetime.datetime(2026, 12, g, h, m, tzinfo=ROMA).timestamp()


def dati(sym, rmt=None):
    return {'meta': {'regularMarketPrice': 1.0, 'regularMarketTime': rmt}, 'timestamp': [1], 'closes': [1.0]}


def test_ritenta_tre_volte_poi_riesce():
    prove, pause = [], []
    def scarica(*k):
        prove.append(k)
        if len(prove) < 4:
            raise RuntimeError('429')
        return dati(k[0])
    Q = q.Quotazioni(scarica, pausa=pause.append)
    assert 'error' not in Q.prendi(['A'], '6mo', '1d')['A']
    assert len(prove) == 4 and pause == [1, 2, 4]


def test_ultimo_dato_buono_se_yahoo_tace():
    ko, ora = [], [ep(22, 11)]
    def scarica(*k):
        if ko:
            raise RuntimeError('429')
        return dati(k[0])
    Q = q.Quotazioni(scarica, pausa=lambda s: None, adesso=lambda: ora[0])
    Q.prendi(['A.MI'], '6mo', '1d')
    ko.append(1); ora[0] += 600
    r = Q.prendi(['A.MI'], '6mo', '1d')['A.MI']
    assert r['meta']['_vecchio'] and r['closes'] == [1.0], r


def test_massimo_8_in_parallelo():
    attivi, picco, lock = [0], [0], threading.Lock()
    def scarica(*k):
        with lock:
            attivi[0] += 1; picco[0] = max(picco[0], attivi[0])
        time.sleep(0.02)
        with lock:
            attivi[0] -= 1
        return dati(k[0])
    r = q.Quotazioni(scarica).prendi([f'S{i}' for i in range(60)], '6mo', '1d')
    assert len(r) == 60 and picco[0] == 8, picco


def test_scadenza_attesa_e_subito():
    via = threading.Event()
    def scarica(*k):
        via.wait(2)
        return dati(k[0])
    Q = q.Quotazioni(scarica)
    r = Q.prendi(['A'], '6mo', '1d', attesa=0.05)
    assert r['A']['in_coda'], r
    via.set()
    assert 'error' not in Q.prendi(['A'], '6mo', '1d', attesa=2)['A']


def test_validita_per_orario():
    d = dati('A.MI', int(ep(23, 17, 35)))
    # seduta aperta: 3 minuti
    assert q.valido('A.MI', ep(23, 11), d, ep(23, 11, 2))
    assert not q.valido('A.MI', ep(23, 11), dati('A.MI', int(ep(23, 11))), ep(23, 11, 4))
    # chiusa: il dato preso dopo la chiusura vale fino alla riapertura
    assert q.valido('A.MI', ep(23, 18, 30), d, ep(24, 7))
    # preso in seduta, a borsa ormai chiusa va rifatto
    assert not q.valido('A.MI', ep(23, 17, 0), d, ep(23, 20))
    # 24/12: per l'orologio la seduta e' aperta, ma senza scambi: buono 30 minuti
    assert q.valido('A.MI', ep(24, 11), d, ep(24, 11, 20))


def test_compatta():
    base = datetime.datetime(2025, 11, 1, 12, tzinfo=q.UTC).timestamp()
    d = {'meta': {}, 'timestamp': [int(base + i * 86400) for i in range(300)], 'closes': [100.0 + i for i in range(300)]}
    c = q.compatta(d, datetime.datetime(2026, 8, 27, 12, tzinfo=q.UTC))
    assert len(c['closes']) == 64 and c['rif']['fine'] == 160.0 and c['rif']['n']['21'] == 378.0
    assert c['ma']['above200'] and abs(c['ma']['ma200'] - sum(d['closes'][-200:]) / 200) < 1e-6


if __name__ == '__main__':
    for n, f in list(globals().items()):
        if n.startswith('test_'):
            f(); print('ok', n)
