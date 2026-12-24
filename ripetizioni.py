"""Calcolo a piu' simboli con ripetizione di quelli rifiutati: 3 tentativi,
attesa crescente, a piccoli gruppi, prima di considerarli mancanti."""
import time
from concurrent.futures import ThreadPoolExecutor

ATTESE = (10, 30, 60)     # secondi prima di ogni nuovo tentativo
GRUPPO = 10               # simboli per gruppo nei nuovi tentativi
PARALLELI = 3
PAUSA_GRUPPI = 2


def calcola_con_ripetizioni(voci, calcola, paralleli=10, dormi=time.sleep, avvisa=print):
    """voci: {simbolo: argomenti}. calcola(*argomenti) -> risultato, o None se non riuscito.
    Ritorna {simbolo: risultato} dei soli riusciti."""
    def uno(sym):
        try:
            return sym, calcola(*voci[sym])
        except Exception as e:
            avvisa(f'  [ripetizioni] {sym}: {e}')
            return sym, None

    riusciti = {}

    def giro(simboli, quanti):
        with ThreadPoolExecutor(max_workers=quanti) as ex:
            riusciti.update((s, r) for s, r in ex.map(uno, simboli) if r is not None)

    giro(list(voci), paralleli)
    for n, attesa in enumerate(ATTESE, 1):
        mancano = [s for s in voci if s not in riusciti]
        if not mancano:
            break
        avvisa(f'  [ripetizioni] tentativo {n}/{len(ATTESE)} per {len(mancano)} simboli tra {attesa} s')
        dormi(attesa)
        for i in range(0, len(mancano), GRUPPO):
            if i:
                dormi(PAUSA_GRUPPI)
            giro(mancano[i:i + GRUPPO], PARALLELI)
    return riusciti
