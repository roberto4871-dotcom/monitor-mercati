"""Salva l'ultimo dato buono del server sul ramo dati-cache (un solo commit, sovrascritto):
dopo un riavvio il server lo riprende e risponde subito.
Uso: pubblica_istantanea.py BASE_URL URL_DEL_REPOSITORY"""
import json
import os
import subprocess
import sys
import tempfile
import urllib.request

base, repo = sys.argv[1].rstrip('/'), sys.argv[2]
with urllib.request.urlopen(base + '/api/istantanea', timeout=120) as r:
    grezzo = r.read()
dati = json.loads(grezzo)
n = len(dati.get('quote', {}))
if n < 350:
    sys.exit(f'istantanea incompleta ({n} simboli): resta quella precedente')
with tempfile.TemporaryDirectory() as d:
    open(os.path.join(d, 'istantanea.json'), 'wb').write(grezzo)
    git = ['git', '-C', d, '-c', 'user.name=GitHub Action', '-c', 'user.email=action@github.com']
    for passo in (['init', '-q'], ['add', 'istantanea.json'], ['commit', '-q', '-m', 'Ultimo dato buono del server'],
                  ['push', '-q', '-f', repo, 'HEAD:refs/heads/dati-cache']):
        subprocess.run(git + passo, check=True)
print(f'istantanea salvata: {n} simboli, {len(grezzo) // 1024} KB')
