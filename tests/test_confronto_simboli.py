import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '.github', 'scripts'))
from confronto_simboli import confronta

def f(sims, neutri=(), usciti=(), mancanti=()):
    return {'segnali': [{'simbolo': s} for s in sims], 'simboli_neutro': list(neutri), 'mancanti': list(mancanti),
            'cambi_venerdi': [{'simbolo': s, 'a': 'NEUTRO'} for s in usciti]}

OLD = f([f'S{i}' for i in range(40)])

def test_spiegati_da_neutro_o_usciti():  # caso 1ab14b6: 34 assenti ma tutti tracciati
    nuovo = f([f'S{i}' for i in range(10)], neutri=[f'S{i}' for i in range(10, 20)], usciti=[f'S{i}' for i in range(20, 40)])
    r = confronta(nuovo, OLD); assert r['ok'] and not r['senza_motivo'] and len(r['spiegati']) == 30

def test_spariti_senza_traccia():
    r = confronta(f([f'S{i}' for i in range(30)]), OLD)
    assert not r['ok'] and len(r['senza_motivo']) == 10

def test_fino_a_5_tollerati():
    assert confronta(f([f'S{i}' for i in range(35)]), OLD)['ok']

def test_falliti_non_spiegati():
    r = confronta(f([f'S{i}' for i in range(30)], neutri=['S30'], mancanti=['S30'] + [f'S{i}' for i in range(31, 40)]), OLD)
    assert 'S30' in r['senza_motivo'] and not r['ok']

if __name__ == '__main__':
    for n, fn in list(globals().items()):
        if n.startswith('test_'): fn()
    print('ok')
