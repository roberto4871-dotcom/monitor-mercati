import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '.github', 'scripts'))
import dati_al as m

def test():
    # domenica 20/12: 6mesi con quasi tutti i simboli al 18/12 e uno (cripto) alla domenica
    sim = [{'punti': [['2026-12-18', 1.0]]}] * 5 + [{'punti': [['2026-12-20', 1.0]]}]
    assert m.dati_al('serie/6mesi.json', {'generato_il': '2026-12-20T01:17:14+00:00', 'simboli': sim}) == '2026-12-18'
    # snapshot / trend / rendimenti / bond / mercato
    assert m.dati_al('segnali/snapshot.json', {'generato_il': '2026-12-20T01:17:08+00:00', 'simboli': [{'data': '2026-12-18'}]}) == '2026-12-18'
    assert m.dati_al('segnali/trend.json', {'simboli': [{'data_prezzo': '2026-12-18'}]}) == '2026-12-18'
    assert m.dati_al('portafogli/rendimenti.json', {'dati': [{'d': '2026-12-18'}, {'d': '2026-12-17'}, {'d': '2026-12-18'}]}) == '2026-12-18'
    assert m.dati_al('bond/titoli.json', {'titoli': [{'data_prezzo': '2026-12-18'}]}) == '2026-12-18'
    assert m.dati_al('segnali/mercato.json', {'data': '2026-12-20', 'vix': {'data': '2026-12-18'}}) == '2026-12-18'
    # senza dati nel contenuto: dalla generazione
    assert m.dati_al('serie/nomi.json', {'generato_il': '2026-12-20T01:17:15+00:00', 'simboli': []}) == '2026-12-18'   # domenica
    assert m.dati_al('serie/nomi.json', {'generato_il': '2026-12-22T06:00:00+00:00'}) == '2026-12-21'                  # martedi' prima delle 7 UTC
    assert m.dati_al('serie/nomi.json', {'generato_il': '2026-12-22T22:30:00+00:00'}) == '2026-12-22'
    # dati_al esplicito nel weekend viene corretto
    assert m.dati_al('x.json', {'dati_al': '2026-12-19'}) == '2026-12-18'
    assert m.dati_al('x.json', {'dati_al': '2026-12-18'}) == '2026-12-18'
    print('test_dati_al OK')

if __name__ == '__main__':
    test()
