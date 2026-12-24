"""Risposte lente (macro, mercato): si da' subito l'ultimo dato buono e si aggiorna in sottofondo."""
import threading
import time


class UltimoDato:
    def __init__(self, nome, calcola, ttl, unisci=None, adesso=time.time):
        self.nome, self.calcola, self.ttl, self.unisci, self.adesso = nome, calcola, ttl, unisci, adesso
        self.valore, self.quando, self.ripristinato = None, 0.0, False
        self.lock = threading.Lock()
        self.fine = None            # Event dell'aggiornamento in corso

    def ripristina(self, valore):
        """Dato salvato prima del riavvio: buono da mostrare, ma da aggiornare."""
        with self.lock:
            if valore and self.valore is None:
                self.valore, self.ripristinato = valore, True
            elif valore and self.unisci:        # arrivato dopo il primo calcolo: colma i buchi
                self.valore = self.unisci(self.valore, valore)

    def _aggiorna(self, fine):
        try:
            nuovo = self.calcola()
            if self.unisci and self.valore:
                nuovo = self.unisci(nuovo, self.valore)
            with self.lock:
                self.valore, self.quando, self.ripristinato = nuovo, self.adesso(), False
        except Exception as e:
            print(f'[{self.nome}] aggiornamento fallito: {e}', flush=True)
        finally:
            with self.lock:
                self.fine = None
            fine.set()

    def leggi(self, fresco=False, attesa=None):
        """fresco=True: chi salva i file aspetta il dato nuovo invece di ricevere quello vecchio."""
        with self.lock:
            attuale = not self.ripristinato and self.adesso() - self.quando < self.ttl
            if self.valore is not None and attuale:
                return self.valore
            fine = self.fine
            if fine is None:
                fine = self.fine = threading.Event()
                threading.Thread(target=self._aggiorna, args=(fine,), daemon=True, name=self.nome).start()
            if self.valore is not None and not fresco:
                return self.valore
        fine.wait(attesa)
        if fresco and (self.ripristinato or self.valore is None):
            return {'error': f'{self.nome}: dato aggiornato non disponibile'}
        return self.valore
