"""Riscaldamento del server prima del download.
Uso: riscalda.py BASE_URL MODO   (MODO = segnali | base)
Chiama /api/diag (e per 'segnali' anche /api/b/titoli) ogni 20 s, max 10 minuti.
segnali: titoli >= 100 con curva BTP/Bund, nessun calcolo in corso, segnali generati dopo l'avvio.
base:    basta che il server risponda (le azioni/dividendi usano cache e thread propri).
Se dopo 10 minuti non e' pronto, esce con codice 1."""
import json, sys, time, urllib.request

ATTESA_MAX = 600
PAUSA = 20


def pronto(diag, bond, modo):
    """Ritorna (ok, motivo)."""
    if not diag:
        return False, 'server non risponde a /api/diag'
    if modo == 'base':
        return True, 'server attivo'
    motivi = []
    if bond is None:
        motivi.append('/api/b/titoli non risponde')
    else:
        n = len(bond.get('titoli') or [])
        curva = bond.get('curva') or {}
        if n < 100:
            motivi.append(f'titoli bond {n} < 100')
        if not curva.get('BTP') or not curva.get('Bund'):
            motivi.append('curva BTP/Bund assente')
    if diag.get('segnali_calcolo_in_corso'):
        motivi.append('calcolo segnali in corso')
    if diag.get('segnali_da_ricalcolare'):
        motivi.append('segnali da ricalcolare')
    gen, avvio = diag.get('segnali_generato_il'), diag.get('avvio_utc')
    if not gen:
        motivi.append('segnali non ancora generati')
    elif avvio and gen[:19] <= avvio[:19]:
        motivi.append('segnali generati prima dell\'avvio')
    return (not motivi), '; '.join(motivi) or 'pronto'


def da_avviare(diag):
    """True se in modo 'segnali' nessuno ha ancora avviato il calcolo dopo il riavvio:
    segnali_generato_il assente o anteriore all'avvio, e nessun calcolo in corso."""
    if not diag or diag.get('segnali_calcolo_in_corso'):
        return False
    gen, avvio = diag.get('segnali_generato_il'), diag.get('avvio_utc')
    return (not gen) or bool(avvio and gen[:19] <= avvio[:19])


def get(url, timeout=60):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.load(r)
    except Exception as e:
        print(f'  {url}: {str(e)[:80]}')
        return None


def main(base, modo):
    t0 = time.time()
    chiesti = False
    while True:
        diag = get(base + '/api/diag')
        # la prima volta si chiede sempre /api/signals: il server li ricalcola se sono
        # anteriori all'ultima chiusura di Borsa
        da_rifare = diag and diag.get('segnali_da_ricalcolare') and not diag.get('segnali_calcolo_in_corso')
        if modo == 'segnali' and diag and (not chiesti or da_avviare(diag) or da_rifare):
            chiesti = True
            print('  chiedo /api/signals (il server ricalcola se servono)', flush=True)
            get(base + '/api/signals', timeout=300)  # lo avvia e attende fino a ~180 s
            diag = get(base + '/api/diag')
        bond = get(base + '/api/b/titoli') if modo == 'segnali' and diag else None
        ok, motivo = pronto(diag, bond, modo)
        print(f'[{int(time.time() - t0):>3}s] {"PRONTO" if ok else "attesa"}: {motivo}', flush=True)
        if ok:
            return 0
        if time.time() - t0 + PAUSA > ATTESA_MAX:
            print(f'ERRORE: server non pronto dopo {ATTESA_MAX // 60} minuti ({motivo})')
            return 1
        time.sleep(PAUSA)


if __name__ == '__main__':
    sys.exit(main(sys.argv[1].rstrip('/'), sys.argv[2]))
