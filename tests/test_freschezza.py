import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '.github', 'scripts'))
from freschezza import attesi, valuta, area, riferimenti_completi


def sig(sym, d):
    return {'simbolo': sym, 'data_prezzo': d}


def mercato(us, eu, asia, d_us, d_eu, d_asia, stale_eu=0):
    s = [sig('AAPL', d_us), sig('MSFT', d_us), sig('JPM', d_us), sig('XOM', d_us)]
    s += [sig(f'T{i}.MI', d_eu) for i in range(8 - stale_eu)] + [sig(f'S{i}.PA', stale_eu and '0000-00-00') for i in range(stale_eu)]
    s += [sig('7203.T', d_asia), sig('GC=F', '1999-01-01')]  # futures: ignorato
    return s


def test_area():
    assert area('AAPL') == 'US' and area('ENI.MI') == 'IT' and area('SAP.DE') == 'DE' and area('7203.T') == 'JP' and area('0700.HK') == 'HK'
    assert area('^GSPC') is None and area('GC=F') is None and area('BTC-USD') is None


def test_28_dicembre_2026():
    # lunedi' 28/12 mattina: Milano/Xetra chiuse 24,25 (e 26 sab) -> ultima 23/12; NYSE chiusa 25 -> ultima 24/12; Tokyo 25/12
    att = attesi({'^GSPC': '2026-12-24', 'FTSEMIB.MI': '2026-12-23', '^STOXX50E': '2026-12-23',
                  '^N225': '2026-12-25', '^HSI': '2026-12-24'})
    r = valuta(mercato(0, 0, 0, '2026-12-24', '2026-12-23', '2026-12-25'), att)
    assert r['ok'] and r['vecchi'] == 0, r


def test_02_gennaio_2027():
    # sabato 02/01: ultime chiusure EU 30/12 (31/12 e 01/01 chiuse), US 31/12, Tokyo 30/12
    att = attesi({'^GSPC': '2026-12-31', 'FTSEMIB.MI': '2026-12-30', '^STOXX50E': '2026-12-30',
                  '^N225': '2026-12-30', '^HSI': '2026-12-31'})
    r = valuta(mercato(0, 0, 0, '2026-12-31', '2026-12-30', '2026-12-30'), att)
    assert r['ok'] and r['vecchi'] == 0, r


def test_dati_vecchi_rifiutati():
    att = attesi({'^GSPC': '2026-12-17', 'FTSEMIB.MI': '2026-12-17', '^STOXX50E': '2026-12-17', '^N225': '2026-12-18', '^HSI': '2026-12-18'})
    # come oggi: molti titoli EU fermi al 16/12
    s = [sig('AAPL', '2026-12-17')] * 4 + [sig('A.MI', '2026-12-17')] * 3 + [sig(f'B{i}.MI', '2026-12-16') for i in range(8)]
    r = valuta(s, att)
    assert not r['ok'], r


def test_un_solo_indice_in_ritardo():
    # se STOXX non ha ancora la chiusura ma FTSEMIB si': vale il piu' recente
    att = attesi({'FTSEMIB.MI': '2026-12-17', '^STOXX50E': '2026-12-16'})
    assert att['IT'] == '2026-12-17' and att['EU'] == '2026-12-16' and att['DE'] == '2026-12-16'


def test_24_dicembre_mezza_giornata():
    # sera del 24/12: Parigi/Amsterdam/Londra hanno la chiusura del 24, Milano e Xetra sono ferme al 23
    att = attesi({'^GSPC': '2026-12-24', 'FTSEMIB.MI': '2026-12-23', '^GDAXI': '2026-12-23',
                  '^FCHI': '2026-12-24', '^FTSE': '2026-12-24', '^STOXX50E': '2026-12-24',
                  '^SSMI': '2026-12-23', '^N225': '2026-12-24', '^HSI': '2026-12-24'})
    s = [sig(f'M{i}.MI', '2026-12-23') for i in range(20)] + [sig(f'D{i}.DE', '2026-12-23') for i in range(20)]
    s += [sig(f'P{i}.PA', '2026-12-24') for i in range(5)] + [sig('AAPL', '2026-12-24')] * 5
    r = valuta(s, att)
    assert r['ok'] and r['vecchi'] == 0, r


def test_riferimenti_vuoti():
    assert not riferimenti_completi(attesi({}))


def test_illiquidi_esclusi():
    att = attesi({'^GSPC': '2026-12-18', 'FTSEMIB.MI': '2026-12-18', '^STOXX50E': '2026-12-18', '^N225': '2026-12-21', '^HSI': '2026-12-21'})
    # 8 titoli EU regolari al 18/12 + 6 ETF illiquidi (prezzo e ultimo scambio al 17/12): non contano
    s = [sig(f'T{i}.MI', '2026-12-18') for i in range(8)]
    s += [dict(sig(f'E{i}.L', '2026-12-17'), data_ultimo_scambio='2026-12-17') for i in range(6)]
    r = valuta(s, att)
    assert r['ok'] and r['vecchi'] == 0 and r['illiquidi_esclusi'] == 6 and r['valutati'] == 8, r
    # guasto vero: Yahoo ha uno scambio del 18/12 ma il nostro prezzo e' del 17/12 -> conta come vecchio
    s = [sig(f'T{i}.MI', '2026-12-18') for i in range(4)]
    s += [dict(sig(f'G{i}.PA', '2026-12-17'), data_ultimo_scambio='2026-12-18') for i in range(4)]
    r = valuta(s, att)
    assert not r['ok'] and r['vecchi'] == 4 and r['illiquidi_esclusi'] == 0, r
    # senza il campo (file vecchi) si comporta come prima
    assert not valuta([sig('A.MI', '2026-12-17')] * 5, att)['ok']


if __name__ == '__main__':
    for n, f in list(globals().items()):
        if n.startswith('test_'):
            f(); print('ok', n)
