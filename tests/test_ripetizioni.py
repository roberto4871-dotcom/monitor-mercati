import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import ripetizioni as r


def prova(rifiuti, simboli=25):
    """rifiuti: {simbolo: quante volte viene rifiutato prima di rispondere}."""
    chiamate, attese = {}, []

    def calcola(s):
        chiamate[s] = chiamate.get(s, 0) + 1
        return None if chiamate[s] <= rifiuti.get(s, 0) else s

    voci = {f'S{i}': (f'S{i}',) for i in range(simboli)}
    out = r.calcola_con_ripetizioni(voci, calcola, dormi=attese.append, avvisa=lambda *_: None)
    return out, chiamate, attese


def test_rifiutati_recuperati():
    out, chiamate, attese = prova({'S1': 1, 'S2': 3})
    assert len(out) == 25 and chiamate['S1'] == 2 and chiamate['S2'] == 4 and chiamate['S3'] == 1
    assert attese == [10, 30, 60]


def test_dopo_tre_tentativi_e_mancante():
    out, chiamate, attese = prova({'S5': 99})
    assert 'S5' not in out and len(out) == 24 and chiamate['S5'] == 4


def test_tutto_riuscito_non_aspetta():
    assert prova({})[2] == []


def test_a_piccoli_gruppi():
    out, _, attese = prova({f'S{i}': 1 for i in range(25)})
    assert len(out) == 25 and attese == [10, 2, 2]


if __name__ == '__main__':
    for n, fn in list(globals().items()):
        if n.startswith('test_'):
            fn(); print('ok', n)
