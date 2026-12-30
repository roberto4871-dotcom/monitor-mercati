import glob, os, subprocess, sys, venv

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(ROOT)
errori = []

import yaml
for f in sorted(glob.glob('.github/workflows/*.y*ml')):
    try:
        yaml.safe_load(open(f))
    except Exception as e:
        errori.append(f'YAML non valido {f}: {str(e)[:150]}')

try:
    import pyflakes  # noqa
    py = sys.executable
except ImportError:
    vdir = os.path.join(ROOT, '.check-venv')
    py = os.path.join(vdir, 'bin', 'python')
    if not os.path.exists(py):
        venv.create(vdir, with_pip=True)
        subprocess.run([py, '-m', 'pip', 'install', '-q', 'pyflakes'], check=True)
r = subprocess.run([py, '-m', 'pyflakes', 'server.py'], capture_output=True, text=True)
for line in (r.stdout + r.stderr).splitlines():
    if 'undefined name' in line or 'syntax' in line.lower() or 'invalid' in line.lower():
        errori.append(line)

for f in glob.glob('.github/scripts/*.py'):
    try:
        compile(open(f).read(), f, 'exec')
    except SyntaxError as e:
        errori.append(f'{f}: {e}')

# anche il Python scritto dentro i workflow: un nome mancante li fa fallire solo su GitHub
import re, tempfile, textwrap
for f in sorted(glob.glob('.github/workflows/*.y*ml')):
    try:
        lavori = yaml.safe_load(open(f)).get('jobs', {})
    except Exception:
        continue
    for lavoro in lavori.values():
        for passo in lavoro.get('steps', []):
            blocchi = re.findall(r"<<\s*'?(PYEOF)'?[^\n]*\n(.*?)\n\s*\1", passo.get('run', ''), re.S)
            for n, (_, codice) in enumerate(blocchi, 1):
                with tempfile.NamedTemporaryFile('w', suffix='.py') as tmp:
                    tmp.write(textwrap.dedent(codice))
                    tmp.flush()
                    r = subprocess.run([py, '-m', 'pyflakes', tmp.name], capture_output=True, text=True)
                for line in (r.stdout + r.stderr).splitlines():
                    if 'undefined name' in line or 'syntax' in line.lower() or 'invalid' in line.lower():
                        errori.append(f'{f}, "{passo.get("name")}" blocco {n}: {line.split(":", 1)[-1]}')

for t in ('test_freschezza', 'test_riscalda', 'test_fonte_prezzo', 'test_confronto_simboli',
          'test_porta_oraria', 'test_tetto_yahoo', 'test_registro_variazioni', 'test_storico_proxy',
          'test_dati_al', 'test_senza_weekend', 'test_specchio_settimana', 'test_rollover', 'test_front_ufficiale', 'test_chiusure_vuote', 'test_orario_salvataggi', 'test_chiusure_mercati', 'test_quotazioni', 'test_ultimo_dato', 'test_fonti_macro', 'test_ripetizioni', 'test_yahoo_stabile', 'test_minimo_segnali', 'test_storico_tassi'):
    r = subprocess.run([sys.executable, f'tests/{t}.py'], capture_output=True, text=True)
    if r.returncode != 0:
        errori.append(f'{t} falliti: ' + (r.stdout + r.stderr)[-300:])

if errori:
    print('CONTROLLO FALLITO:')
    for e in errori:
        print('  ', e)
    sys.exit(1)
print('controllo OK: workflow YAML + pyflakes server.py + test freschezza')
