import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import yahoo_stabile as y


class Dati:
    def __init__(self, v):
        self.v, self.empty, self.attrs = v, v is None, {}

    def copy(self):
        return Dati(self.v)


class YFRateLimitError(Exception):
    pass


def finta(risposte):
    """risposte: lista di Dati o eccezioni, una per chiamata."""
    def fn(*a, **k):
        r = risposte.pop(0)
        if isinstance(r, Exception):
            raise r
        return r
    return fn


def nuovo():
    ora, attese = [1000.0], []
    return y.Yahoo(adesso=lambda: ora[0], dormi=attese.append), ora, attese


def test_rifiutato_si_riprova_con_attesa_crescente():
    s, _, attese = nuovo()
    r = s.chiedi('h', finta([YFRateLimitError('Too Many Requests'), YFRateLimitError(), Dati(1)]), (), {})
    assert r.v == 1 and attese == [3, 10] and s.conta['recuperati'] == 1


def test_ultimo_buono_con_la_sua_data():
    s, ora, _ = nuovo()
    s.chiedi('h', finta([Dati(7)]), (), {'start': '2025-01-01', 'end': '2026-01-01'})
    ora[0] += 3600
    r = s.chiedi('h', finta([YFRateLimitError()] * 4), (), {'start': '2025-01-02', 'end': '2026-01-02'})
    assert r.v == 7 and r.attrs['memoria_del'].startswith('1970-01-01T00:16:40')


def test_dato_troppo_vecchio_non_si_usa():
    s, ora, _ = nuovo()
    s.chiedi('h', finta([Dati(7)]), (), {})
    ora[0] += 8000
    try:
        s.chiedi('h', finta([YFRateLimitError()] * 4), (), {})
        assert False
    except YFRateLimitError:
        pass


def test_simbolo_inesistente_non_si_insiste():
    s, _, attese = nuovo()
    assert s.chiedi('h', finta([Dati(None), Dati(None)]), (), {}).empty and attese == [3]
    attese.clear()
    assert s.chiedi('h', finta([Dati(None)]), (), {}).empty and attese == []


def test_riserva_solo_se_rifiutato_e_fonte_annotata():
    chiesti = []
    s = y.Yahoo(adesso=lambda: 1000.0, dormi=lambda s: None,
                riserva=lambda sim, kw: chiesti.append(sim) or Dati(9))
    assert s.chiedi('history', finta([Dati(1)]), (), {}, ['^GSPC']).v == 1 and chiesti == []
    assert s.chiedi('history', finta([Dati(None), Dati(None)]), (), {'period': '5d'}, ['CLF27.NYM']).empty
    assert chiesti == []
    assert s.chiedi('history', finta([YFRateLimitError()] * 4), (), {'period': '1y'}, ['^VIX']).v == 9
    assert chiesti == ['^VIX'] and list(s.fonti()['^VIX']) == ['FRED'] and list(s.fonti()['^GSPC']) == ['Yahoo']


def test_blocco_prolungato_non_si_insiste():
    s, _, _ = nuovo()
    s.di_fila = y.BLOCCO_DOPO
    r = [YFRateLimitError()] * 4
    try:
        s.chiedi('h', finta(r), (), {})
    except YFRateLimitError:
        pass
    assert len(r) == 3


def test_durante_il_blocco_non_si_chiama_e_non_si_aspetta():
    s, ora, attese = nuovo()
    s.di_fila, s.pausa_fino = y.BLOCCO_DOPO, ora[0] + 60
    r = [Dati(1)]
    try:
        s.chiedi('h', finta(r), (), {})
        assert False
    except RuntimeError:
        pass
    assert len(r) == 1 and attese == []
    ora[0] += 61                                    # passata la pausa si riprova
    assert s.chiedi('h', finta(r), (), {}).v == 1 and s.di_fila == 0


def test_ritmo_massimo():
    attese = []
    s = y.Yahoo(adesso=lambda: 1000.0, dormi=attese.append, intervallo=0.5)
    for _ in range(3):
        s.chiedi('h', finta([Dati(1)]), (), {})
    assert attese == [0.5, 1.0]


def test_fred_senza_chiave_o_simbolo_non_coperto():
    import riserva_fred as f
    os.environ.pop('FRED_API_KEY', None)
    assert f.storico('^GSPC', {}) is None
    os.environ['FRED_API_KEY'] = 'x'

    class R:
        status_code = 200

        def json(self):
            return {'observations': [{'date': '2026-12-22', 'value': '.'}, {'date': '2026-12-23', 'value': '7431.1'}]}
    d = f.storico('^GSPC', {'period': '1mo'}, prendi=lambda *a, **k: R())
    assert list(d['Close']) == [7431.1] and d.attrs['fonte'] == 'FRED'
    assert f.storico('FTSEMIB.MI', {}) is None
    os.environ.pop('FRED_API_KEY')


if __name__ == '__main__':
    for n, fn in list(globals().items()):
        if n.startswith('test_'):
            fn(); print('ok', n)
