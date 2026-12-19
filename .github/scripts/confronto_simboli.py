"""Confronto con l'ultimo segnali/ultimo.json salvato.
Uso: confronto_simboli.py nuovo.json precedente.json [soglia=5]
Un simbolo presente nel precedente e assente dai nuovi 'segnali' e' SPIEGATO se compare in
'simboli_neutro' (calcolato NEUTRO) o in 'cambi_venerdi' con a=NEUTRO (uscito da BUY/SELL).
Non e' spiegato se e' sparito senza traccia o e' in 'mancanti' (download/calcolo falliti).
Esce con 1 se i non spiegati superano la soglia."""
import json, sys


def confronta(nuovo, vecchio, soglia=5):
    sn = {x['simbolo'] for x in nuovo.get('segnali', [])}
    neutri = set(nuovo.get('simboli_neutro') or [])
    usciti = {c['simbolo'] for c in nuovo.get('cambi_venerdi') or [] if c.get('a') == 'NEUTRO'}
    falliti = set(nuovo.get('mancanti') or [])
    assenti = sorted({x['simbolo'] for x in vecchio.get('segnali', [])} - sn)
    spiegati = [s for s in assenti if (s in neutri or s in usciti) and s not in falliti]
    senza = [s for s in assenti if s not in spiegati]
    return {'assenti': assenti, 'spiegati': spiegati, 'senza_motivo': senza, 'ok': len(senza) <= soglia}


if __name__ == '__main__':
    soglia = int(sys.argv[3]) if len(sys.argv) > 3 else 5
    r = confronta(json.load(open(sys.argv[1])), json.load(open(sys.argv[2])), soglia)
    print(f"Confronto simboli: assenti rispetto al precedente={len(r['assenti'])}, "
          f"spiegati (NEUTRO/usciti)={len(r['spiegati'])}, senza motivo={len(r['senza_motivo'])}")
    if not r['ok']:
        print(f"ERRORE: {len(r['senza_motivo'])} simboli spariti senza motivo (soglia {soglia}): "
              + ', '.join(r['senza_motivo']))
        sys.exit(1)
