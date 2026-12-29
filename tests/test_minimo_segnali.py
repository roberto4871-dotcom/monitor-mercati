"""Il controllo dei segnali letto da salva-segnali.yml: conta i titoli calcolati, non i BUY/SELL."""
import json, os, re, subprocess, sys, tempfile, textwrap

ROOT = os.path.join(os.path.dirname(__file__), '..')


def esegui(n_segnali, n_neutri):
    wf = open(os.path.join(ROOT, '.github/workflows/salva-segnali.yml')).read()
    blocco = textwrap.dedent(wf[wf.index('          # Valida segnali'):wf.index('          # Valida trend')])
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, 'ultimo.json'), 'w') as f:
            json.dump({'aggiornato_al': '2026-12-28', 'conteggio': {},
                       'segnali': [{'simbolo': f'S{i}', 'prezzo': 1.0} for i in range(n_segnali)],
                       'simboli_neutro': [f'N{i}' for i in range(n_neutri)]}, f)
        r = subprocess.run([sys.executable, '-c', 'import json, sys, re, os\n' + blocco.replace('/tmp/', d + '/')],
                           capture_output=True, text=True)
    return r.returncode, r.stdout


def test_minimo_segnali():
    assert esegui(101, 312)[0] == 0
    codice, out = esegui(60, 240)          # 300 calcolati, 60 segnali: passa con avviso
    assert codice == 0 and 'AVVISO' in out
    assert esegui(60, 190)[0] == 1         # 250 calcolati
    assert esegui(221, 200)[0] == 1        # troppi segnali


if __name__ == '__main__':
    test_minimo_segnali()
    print('test_minimo_segnali OK')
