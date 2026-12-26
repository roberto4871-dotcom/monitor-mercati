#!/usr/bin/env python3
"""Prova generale: un salvataggio completo, in locale, con gli stessi scarichi e gli stessi
controlli di GitHub (letti da salva-segnali.yml, cosi' non possono divergere).
Non scrive nulla su GitHub. Se passa, annota la versione del codice provata."""
import os, re, shutil, subprocess, sys, tempfile, time, json, urllib.request

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(ROOT)
PORTA = 8097
BASE = f'http://localhost:{PORTA}'
ESITO = os.path.join(ROOT, '.git', 'prova_generale.json')


def impronta():
    """Identifica il codice che gira sul server: cambia se cambia un file pubblicabile."""
    file = sorted(subprocess.run(['git', 'ls-files', '-co', '--exclude-standard'], capture_output=True,
                                 text=True).stdout.splitlines())
    import hashlib
    h = hashlib.sha256()
    for f in file:
        if (f.endswith(('.py', '.html', '.yml', '.toml', '.txt')) or f == 'Procfile') \
                and not f.startswith('.claude/') and os.path.isfile(f):
            h.update(f.encode() + b'\0' + open(f, 'rb').read())
    return h.hexdigest()


def passo(nome, ok, dettaglio=''):
    print(f'{"OK    " if ok else "ERRORE"} {nome}' + (f' — {dettaglio}' if dettaglio else ''), flush=True)
    return ok


def stato_di_prova(passi, d):
    """Costruisce stato.json in una copia del ramo dati (nessuna scrittura su GitHub)."""
    repo = os.path.join(d, 'repo-dati')
    os.makedirs(repo)
    if subprocess.run(f'git archive origin/dati-segnali | tar -x -C "{repo}"', shell=True).returncode:
        return False
    for scaricato, percorso in (('ultimo.json', 'segnali/ultimo.json'), ('trend.json', 'segnali/trend.json'),
                                ('snapshot.json', 'segnali/snapshot.json'), ('serie6mesi.json', 'serie/6mesi.json'),
                                ('serienomi.json', 'serie/nomi.json'), ('bond.json', 'bond/titoli.json'),
                                ('mercato.json', 'segnali/mercato.json'), ('settori.json', 'segnali/settori.json'),
                                ('portafogli.json', 'portafogli/rendimenti.json')):
        shutil.copy(os.path.join(d, scaricato), os.path.join(repo, percorso))
    os.symlink(os.getcwd(), os.path.join(d, 'codice'))
    codice = next(c for p in passi.values()
                  for c in re.findall(r"python3 - <<'PYEOF'\n(.*?)\nPYEOF", p.get('run', ''), re.S)
                  if 'stato.json: ultimo dati_al' in c)
    env = {**os.environ, 'GITHUB_WORKSPACE': d}
    for comando in ([sys.executable, '.github/scripts/dati_al.py', 'inietta', repo],
                    [sys.executable, '-c', codice.replace('/tmp/', d + '/')]):
        r = subprocess.run(comando, env=env, capture_output=True, text=True)
        print(r.stdout + r.stderr[-1500:])
        if r.returncode:
            return False
    with open(os.path.join(repo, 'stato.json')) as f:
        stato = json.load(f)
    print('  stato.json: ok =', stato['ok'], '| rollover_mancante =', stato['rollover_mancante'])
    print('  rendimenti:', stato['files']['portafogli/rendimenti.json'])
    return True


def contatori():
    try:
        with urllib.request.urlopen(BASE + '/api/diag', timeout=30) as r:
            d = json.load(r)
        print('  Yahoo:', d.get('yahoo_rifiuti'), d.get('yahoo_chiamate'), flush=True)
    except Exception as e:
        print('  contatori non disponibili:', str(e)[:80])


def scarica(url, dest, attesa=600):
    with urllib.request.urlopen(url, timeout=attesa) as r:
        corpo = r.read()
    with open(dest, 'wb') as f:
        f.write(corpo)


def main():
    if os.path.exists(ESITO):
        os.remove(ESITO)
    prima = impronta()
    if not passo('controllo prima del push', subprocess.run([sys.executable, 'scripts/controlla.py']).returncode == 0):
        return 1
    wf = yaml.safe_load(open('.github/workflows/salva-segnali.yml'))
    passi = {s.get('name'): s for j in wf['jobs'].values() for s in j.get('steps', [])}
    scarico = passi['Scarica segnali con retry']['run']
    valida = passi['Valida JSON']['run']

    d = tempfile.mkdtemp(prefix='prova-')
    log = open(os.path.join(d, 'server.log'), 'w')
    env = {**os.environ, 'PORT': str(PORTA)}
    env.pop('GITHUB_AVVIO_TOKEN', None)      # la prova non avvia mai nulla su GitHub
    srv = subprocess.Popen([sys.executable, 'server.py'], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        avvio = time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime())
        for _ in range(90):
            try:
                urllib.request.urlopen(BASE + '/api/diag', timeout=5)
                break
            except Exception:
                time.sleep(2)
        gen, fine = '', time.time() + 600
        while time.time() < fine:                 # come riscalda.py: segnali calcolati ora
            try:
                with urllib.request.urlopen(BASE + '/api/signals', timeout=300) as r:
                    gen = json.load(r).get('generato_il', '')
                if gen[:19] > avvio:
                    break
            except Exception as e:
                print('  attesa segnali:', str(e)[:80], flush=True)
            time.sleep(20)
        if not passo('segnali calcolati in questa prova', gen[:19] > avvio, gen):
            return 1

        voci = dict(re.findall(r'(URL_\w+)="\$BASE([^"]+)"', scarico))
        file = dict((u, f) for u, f in re.findall(r'"\$(URL_\w+)"\s+-o /tmp/(\S+)', scarico))
        for nome, percorso in voci.items():
            if nome not in file:
                continue
            try:
                t = time.time()
                scarica(BASE + percorso, os.path.join(d, file[nome]))
                print(f'  {percorso}: {time.time() - t:.0f} s', flush=True)
            except Exception as e:
                if nome in ('URL_ROLLDET', 'URL_SPECCHIO', 'URL_FONTI'):
                    open(os.path.join(d, file[nome]), 'w').write('{}')
                else:
                    contatori()
                    return 0 if passo(f'scarico {percorso}', False, str(e)[:120]) else 1
        passo('scarico di tutti i file', True, f'{len(file)} file')

        codice = re.search(r"python3 - <<'PYEOF'\n(.*?)\nPYEOF", valida, re.S).group(1)
        codice = codice.replace('/tmp/', d + '/')
        r = subprocess.run([sys.executable, '-c', codice], env={**env, 'BASE_URL': BASE},
                           capture_output=True, text=True)
        print(r.stdout + r.stderr[-1500:])
        if not passo('controlli di GitHub sui file (segnali, trend, snapshot, serie 6 mesi e altri)', r.returncode == 0):
            return 1
        r = subprocess.run([sys.executable, '.github/scripts/freschezza.py', f'{d}/ultimo.json',
                            f'{BASE}/api/signals/attesi'], capture_output=True, text=True)
        print(r.stdout + r.stderr[-800:])
        if not passo('freschezza dei prezzi', r.returncode == 0):
            return 1
        prec = subprocess.run('git fetch -q origin dati-segnali && git show origin/dati-segnali:segnali/ultimo.json',
                              shell=True, capture_output=True, text=True)
        if prec.returncode == 0:
            open(f'{d}/prec.json', 'w').write(prec.stdout)
            r = subprocess.run([sys.executable, '.github/scripts/confronto_simboli.py', f'{d}/ultimo.json',
                                f'{d}/prec.json', '5'], capture_output=True, text=True)
            print(r.stdout + r.stderr[-800:])
            if not passo('confronto con l\'ultimo salvataggio', r.returncode == 0):
                return 1
        if not passo('stato.json costruito come su GitHub', stato_di_prova(passi, d)):
            return 1
        with urllib.request.urlopen(BASE + '/api/diag', timeout=30) as r:
            print('  richieste a Yahoo:', json.load(r).get('yahoo_rifiuti'))
        if impronta() != prima:
            return 0 if passo('codice invariato durante la prova', False) else 1
        json.dump({'impronta': prima, 'quando': time.strftime('%Y-%m-%d %H:%M')}, open(ESITO, 'w'))
        print('PROVA GENERALE SUPERATA')
        return 0
    finally:
        srv.terminate()
        log.close()
        print('  log del server:', log.name)


if __name__ == '__main__':
    sys.exit(main())
