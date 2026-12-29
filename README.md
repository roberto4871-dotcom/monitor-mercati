# Monitor Mercati

**Fino a nuovo ordine: solo stabilità, nessuna funzione nuova.**

## Orari in cui si può pubblicare (ora di Roma, tutti i giorni)

Ogni pubblicazione riavvia il server, e un riavvio a ridosso di un salvataggio lo fa fallire.

| Si può pubblicare | Non si pubblica | Perché |
|---|---|---|
| 01:30 – 05:30 | 05:30 – 10:30 | giri delle 06:30 e delle 07:00; il sabato anche 09:30 |
| 10:30 – 16:40 | 16:40 – 19:40 | giro delle 17:40, recuperabile per 2 ore |
| 19:40 – 22:00 | 22:00 – 01:30 | giri delle 23:00 e 23:30, recuperabile per 2 ore |

La regola di base è un'ora prima e un'ora dopo ogni giro. Dopo le 17:40 e le 23:30 il margine
è di due ore, perché per due ore il server può ancora rilanciare un salvataggio mancato.

Il server avvia anche «Salva movimenti» alle 17:40 (lun–ven) e «Salva Storico ETF» alle 23:00
(lun–ven) e alle 09:30 del sabato; i cron di GitHub restano solo di riserva.

## Come si pubblica (nessun `git push` diretto su `main`)

1. `python3 scripts/prova_generale.py` — salvataggio completo di prova in locale, con gli stessi
   controlli di GitHub. Non scrive nulla su GitHub.
2. `git commit`
3. `python3 scripts/pubblica.py` — rifiuta se l'orario non è consentito o se la prova generale
   non è stata superata su quel codice.
