import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import fonti_macro as f


def test_pagina_bce():
    h = '<table><tbody><tr><td><strong>2026</strong></td><td>23 Dec.</td><td>2.75</td><td>2.90</td><td>-</td><td>3.15</td></tr></tbody></table>'
    r = f.leggi_pagina_bce(h)
    assert r['ECB_DFR'] == {'v': 2.75, 'date': '2026-12-23'} and r['ECB_MRR']['v'] == 2.9


def test_pagine_fed_boe_rss_snb():
    fed = '<h4>2026</h4><table><thead></thead><tbody><tr><th>December 10</th><td>25</td><td>0</td><td>4.00-4.25</td></tr></tbody></table>'
    assert f.leggi_pagina_fed(fed) == {'v': 4.25, 'date': '2026-12-10'}
    boe = '<table><tbody> <tr> <td>05 Nov 26</td> <td> 4.00</td> </tr></tbody></table>'
    assert f.leggi_pagina_boe(boe) == {'v': 4.0, 'date': '2026-11-05'}
    assert f.leggi_rss_snb('<title>CH: 0.00 SNBLZ 2026-12-24 SNB SNB policy rate</title>') == {'v': 0.0, 'date': '2026-12-24'}


def test_eurostat():
    d = {'dimension': {'geo': {'category': {'index': {'EA': 0, 'IT': 1}}},
                       'time': {'category': {'index': {'2026-10': 0, '2026-11': 1}}}},
         'value': {'0': 4.0, '1': 3.7, '2': 5.6}}       # l'Italia non ha ancora novembre
    r = f.leggi_eurostat(d)
    assert r['U2']['v'] == 3.7 and r['IT'] == {'v': 5.6, 'date': '2026-10', 'src': 'Eurostat'}


def test_ultima_decisione():
    assert f.verso('FED', 'The Committee decided to raise the target range for') == 'hike'
    assert f.verso('ECB', 'The Governing Council today decided to keep the three key ECB interest rates') == 'hold'
    assert f.verso('BOE', 'the MPC voted by a majority of 5-4 to maintain Bank Rate at 4%. Four members voted to increase Bank Rate') == 'hold'
    assert f.verso('SNB', 'Swiss National Bank leaves SNB policy rate unchanged at 0%') == 'hold'
    serie = [(20261217, 1.228), (20261218, 1.227), (20261221, 1.477)]
    assert f.verso_dal_tasso(20261218, serie) == 'hike'
    assert f.verso_dal_tasso(20261221, serie) is None


if __name__ == '__main__':
    for n, fn in list(globals().items()):
        if n.startswith('test_'):
            fn(); print('ok', n)
