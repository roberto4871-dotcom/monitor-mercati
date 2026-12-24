import sys, os, threading
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from ultimo_dato import UltimoDato
import quotazioni as q


def test_salvato_subito_poi_nuovo():
    via = threading.Event()
    u = UltimoDato('x', lambda: via.wait(2) and {'v': 2}, 60)
    u.ripristina({'v': 1})
    assert u.leggi() == {'v': 1}               # subito, mentre aggiorna
    via.set()
    assert u.leggi(fresco=True) == {'v': 2}    # chi salva aspetta il nuovo


def test_fresco_non_salva_il_vecchio():
    def calcola():
        raise RuntimeError('giu')
    u = UltimoDato('x', calcola, 60)
    u.ripristina({'v': 1})
    assert 'error' in u.leggi(fresco=True) and u.leggi() == {'v': 1}


def test_quotazione_salvata_prima_del_riavvio():
    via = threading.Event()
    def scarica(*k):
        via.wait(2)
        return {'meta': {}, 'timestamp': [1], 'closes': [9.0]}
    Q = q.Quotazioni(scarica)
    Q.ripiego = {'A': {'meta': {}, 'rif': {'n': {}}, 'closes': [1.0]}}
    r = Q.prendi(['A'], '6mo', '1d', attesa=0.05, subito=True, leggero=True)['A']
    assert r['meta']['_aggiorno'] and q.compatta(r) is r, r
    via.set()
    assert Q.prendi(['A'], '6mo', '1d', attesa=2, leggero=True)['A']['closes'] == [9.0]


if __name__ == '__main__':
    for n, f in list(globals().items()):
        if n.startswith('test_'):
            f(); print('ok', n)
