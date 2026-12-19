import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '.github', 'scripts'))
import registro_variazioni as r

def seg(s, v): return {'simbolo': s, 'nome': s, 'segnale': v}
prec = {'dati_al': '2026-12-17', 'segnali': [seg('A', 'BUY'), seg('B', 'SELL'), seg('C', 'BUY'), seg('D', 'BUY')]}
nuovo = {'dati_al': '2026-12-18', 'segnali': [seg('A', 'SELL'), seg('B', 'SELL'), seg('E', 'BUY')],
         'simboli_neutro': ['C'], 'mancanti': ['D']}

def test():
    ev = {e['simbolo']: e for e in r.eventi(prec, nuovo)}
    assert ev['A']['tipo'] == 'cambio' and (ev['A']['da'], ev['A']['a']) == ('BUY', 'SELL')
    assert 'B' not in ev
    assert ev['C']['tipo'] == 'uscito' and ev['C']['motivo'] == 'neutro' and ev['C']['a'] == 'NEUTRO'
    assert ev['D']['motivo'] == 'mancante'
    assert ev['E']['tipo'] == 'entrato'
    reg, n = r.aggiorna({'eventi': []}, prec, nuovo, adesso='t1')
    assert n == 4
    reg2, n2 = r.aggiorna(reg, prec, nuovo, adesso='t2')      # stesso giorno: nessun duplicato
    assert n2 == 0 and len(reg2['eventi']) == 4
    vecchio = {'eventi': [{'dati_al': '2026-01-01', 'simbolo': 'Z', 'da': 'BUY', 'a': 'SELL'}]}
    reg3, _ = r.aggiorna(vecchio, prec, nuovo, giorni=120)    # oltre 120 giorni: scartato
    assert all(e['simbolo'] != 'Z' for e in reg3['eventi'])
    print('test_registro_variazioni OK')

if __name__ == '__main__':
    test()
