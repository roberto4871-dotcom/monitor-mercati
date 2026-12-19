import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '.github', 'scripts'))
from riscalda import pronto, da_avviare

BOND = {'titoli': [0] * 1272, 'curva': {'BTP': [[1, 2]], 'Bund': [[1, 2]]}}
DIAG = {'avvio_utc': '2026-12-19T05:38:34.7', 'segnali_generato_il': '2026-12-19T05:39:30+00:00', 'segnali_calcolo_in_corso': False}


def test_tutto_pronto():
    assert pronto(DIAG, BOND, 'segnali')[0]


def test_bond_vuoto():  # caso run 50425532447
    assert not pronto(DIAG, {'titoli': [], 'curva': {}}, 'segnali')[0]


def test_calcolo_in_corso():
    assert not pronto({**DIAG, 'segnali_calcolo_in_corso': True}, BOND, 'segnali')[0]


def test_segnali_vecchi_o_assenti():
    assert not pronto({**DIAG, 'segnali_generato_il': '2026-12-19T05:30:00+00:00'}, BOND, 'segnali')[0]
    assert not pronto({**DIAG, 'segnali_generato_il': None}, BOND, 'segnali')[0]


def test_server_giu_e_base():
    assert not pronto(None, None, 'base')[0]
    assert pronto(DIAG, None, 'base')[0]


def test_da_avviare():  # caso run 50455222652: dopo il riavvio segnali_generato_il = null
    assert da_avviare({**DIAG, 'segnali_generato_il': None})
    assert da_avviare({**DIAG, 'segnali_generato_il': '2026-12-19T05:30:00+00:00'})
    assert not da_avviare({**DIAG, 'segnali_generato_il': None, 'segnali_calcolo_in_corso': True})
    assert not da_avviare(DIAG) and not da_avviare(None)


if __name__ == '__main__':
    for n, f in list(globals().items()):
        if n.startswith('test_'): f()
    print('ok')
