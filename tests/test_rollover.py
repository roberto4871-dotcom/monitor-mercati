import os, datetime
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
a = src.index('_ROLL_BASIS_TABLE = {'); b = src.index('# Calendario prossime scadenze futures')
c = src.index('def _get_effective_roll_entries'); d = src.index('def _auto_detect_roll_basis')
ns = {'datetime': datetime, '_roll_basis_file': {}}
exec(src[a:b], ns); exec(src[c:d], ns)
D = datetime.date

def test():
    eff = ns['_get_effective_roll_entries']; reg = ns['_roll_registrato']
    # prima dello switch la voce CL=F non si applica (altrimenti i prezzi di oggi sarebbero sfalsati)
    assert eff('CL=F', D(2026, 12, 20)) == []
    assert eff('CL=F', D(2026, 12, 22)) == [('2026-12-22', -0.56)]
    # ma e' registrata (niente piu' rollover_mancante), pur essendo provvisoria
    assert reg('CL=F', '2026-12-22') and not reg('CL=F', '2026-12-22', definitivo=True)
    # la misura vera (file dinamico) sostituisce quella provvisoria
    ns['_roll_basis_file']['CL=F'] = [('2026-12-22', -0.61)]
    assert eff('CL=F', D(2026, 12, 23)) == [('2026-12-22', -0.61)]
    assert reg('CL=F', '2026-12-22', definitivo=True)
    # gas naturale: provvisoria, applicata solo dal 30/12, registrata subito
    assert eff('NG=F', D(2026, 12, 29)) == [] and eff('NG=F', D(2026, 12, 30)) == [('2026-12-30', -0.319)]
    assert reg('NG=F', '2026-12-30') and not reg('NG=F', '2026-12-30', definitivo=True)
    # Brent: registrato prima della scadenza del 31/12, ma applicato solo dal 2/1 (prima la serie e' BZG27)
    assert reg('BZ=F', '2027-01-02') and not reg('BZ=F', '2027-01-02', definitivo=True)
    assert [x[0] for x in eff('BZ=F', D(2027, 1, 1))] == ['2026-12-01']
    assert ('2027-01-02', -2.11) in eff('BZ=F', D(2027, 1, 2))
    # voci fisse gia' passate invariate
    assert ('2026-12-01', -5.22) in eff('BZ=F', D(2026, 12, 20))
    # continuita' della serie: vecchio contratto +basis prima dello switch = nuovo contratto
    basis = -0.56
    vecchio = [('2026-12-17', 81.51), ('2026-12-18', 81.25), ('2026-12-21', 81.00)]
    nuovo = [('2026-12-22', 80.45)]            # primo prezzo del contratto nuovo
    serie = [(d, c + basis) for d, c in vecchio] + nuovo
    salti = [abs(serie[i + 1][1] / serie[i][1] - 1) for i in range(len(serie) - 1)]
    assert max(salti) < 0.01, salti           # nessun salto del livello al cambio contratto
    print('test_rollover OK')

if __name__ == '__main__':
    test()
