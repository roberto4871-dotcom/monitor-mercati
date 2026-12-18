import json, shutil, os

NEW  = '/tmp/specchio.json'
DEST = 'specchio/ultimo.json'
REQUIRED_SECTIONS = ['italia', 'europa', 'usa', 'asia', 'tassi', 'cambi', 'materie_prime']
# Tassi chiave che devono avere prezzo non-null
REQUIRED_TASSI = ['IT10Y', 'DE10Y', 'SPREAD_IT_DE']

try:
    with open(NEW) as f:
        d = json.load(f)

    missing = [k for k in REQUIRED_SECTIONS if not d.get(k)]
    rows = sum(len(d.get(k, []) or []) for k in REQUIRED_SECTIONS)
    tassi_by_sym = {r.get('simbolo'): r for r in d.get('tassi', [])}
    null_tassi = [sym for sym in REQUIRED_TASSI
                  if not tassi_by_sym.get(sym) or tassi_by_sym[sym].get('prezzo') is None]
    tassi_con_prezzo = sum(1 for r in d.get('tassi', []) if r.get('prezzo') is not None)

    if missing:
        print(f'specchio INCOMPLETO (sezioni mancanti: {missing}), mantengo precedente')
    elif null_tassi:
        print(f'specchio: tassi chiave null ({null_tassi}), mantengo precedente')
    elif tassi_con_prezzo < 3:
        print(f'specchio: troppi tassi null ({tassi_con_prezzo} con prezzo), mantengo precedente')
    elif rows < 20:
        print(f'specchio: solo {rows} righe, mantengo precedente')
    else:
        # Preserva campi persistenti dal file precedente se il nuovo non li ha.
        # Il run delle 15:40 UTC precede la finestra snapshot (16:20-16:45 UTC in inverno):
        # se salva prima che lo snapshot venga catturato, il file perderebbe i dati
        # di chiusura. Preserviamo _bund_sync, _official_snap e _official_snap_prev
        # in modo che un riavvio serale trovi sempre la base corretta.
        PRESERVE_KEYS = ['_bund_sync', '_official_snap', '_official_snap_prev']
        needs_rewrite = False
        if os.path.exists(DEST):
            try:
                with open(DEST) as f_old:
                    old_d = json.load(f_old)
                for key in PRESERVE_KEYS:
                    if not d.get(key) and old_d.get(key):
                        d[key] = old_d[key]
                        print(f'  {key} preservato dal precedente')
                        needs_rewrite = True
            except Exception as _e:
                print(f'  preserve fallito: {_e}')
        if needs_rewrite:
            with open(NEW, 'w') as f_new:
                json.dump(d, f_new, ensure_ascii=False)
        shutil.copy(NEW, DEST)
        print(f'specchio/ultimo.json aggiornato ({rows} righe, {tassi_con_prezzo} tassi, generato_il={d.get("generato_il","?")})')
except Exception as e:
    print(f'specchio skip: {e}')
