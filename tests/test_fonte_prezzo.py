import os, types, time, datetime
import pandas as pd
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
a = src.index('def _fill_nan_close_from_quote')
b = src.index('def _compute_full_signal_py')
ns = {'time': time, 'datetime': datetime}
exec(src[a:b], ns)
f = ns['_fill_nan_close_from_quote']

FINE = 1797611400  # 18/12/2026 17:30 Roma
def hist(last):
    idx = pd.to_datetime(['2026-12-17', '2026-12-18']).tz_localize('Europe/Rome')
    return pd.DataFrame({'Close': [23.2, last]}, index=idx)
def tk(px=23.63, rmt=FINE + 300, tz='Europe/Rome'):
    return types.SimpleNamespace(history_metadata={'regularMarketPrice': px, 'regularMarketTime': rmt,
        'exchangeTimezoneName': tz, 'currentTradingPeriod': {'regular': {'start': FINE - 30600, 'end': FINE}}})

def test_nan_riempito_da_quote():
    h, fonte = f(tk(), hist(float('nan')), now_ts=FINE + 3600)
    assert fonte == 'quote_yahoo' and h['Close'].iloc[-1] == 23.63

def test_barra_valida_non_toccata():
    h, fonte = f(tk(), hist(23.5), now_ts=FINE + 3600)
    assert fonte == 'barra_giornaliera' and h['Close'].iloc[-1] == 23.5

def test_mercato_aperto_non_usa_quote():
    assert f(tk(), hist(float('nan')), now_ts=FINE - 3600)[1] == 'barra_giornaliera'

def test_quote_di_altro_giorno_ignorata():
    assert f(tk(rmt=FINE - 86400 + 300), hist(float('nan')), now_ts=FINE + 3600)[1] == 'barra_giornaliera'

def hist_adj(last_close, last_adj):
    idx = pd.to_datetime(['2026-12-16', '2026-12-17']).tz_localize('Europe/Rome')
    return pd.DataFrame({'Close': [100.0, 102.0], 'Adj Close': [98.0, 99.96]}, index=idx)

def test_candela_mancante_aggiunta_con_adj():  # ultima candela assente: 18/12 non c'e' nel grafico
    h, fonte = f(tk(px=104.0), hist_adj(None, None), now_ts=FINE + 3600)
    assert fonte == 'quote_yahoo' and str(h.index[-1].date()) == '2026-12-18'
    assert h['Close'].iloc[-1] == 104.0 and abs(h['Adj Close'].iloc[-1] - 104.0 * 99.96 / 102.0) < 1e-9

def test_nan_con_adj_nan():
    idx = pd.to_datetime(['2026-12-17', '2026-12-18']).tz_localize('Europe/Rome')
    h0 = pd.DataFrame({'Close': [102.0, float('nan')], 'Adj Close': [99.96, float('nan')]}, index=idx)
    h, fonte = f(tk(px=104.0), h0, now_ts=FINE + 3600)
    assert fonte == 'quote_yahoo' and abs(h['Adj Close'].iloc[-1] - 104.0 * 99.96 / 102.0) < 1e-9

def test_chiusura_gia_presente_non_toccata():
    h, fonte = f(tk(px=999.0), hist(23.5), now_ts=FINE + 3600)
    assert fonte == 'barra_giornaliera' and h['Close'].iloc[-1] == 23.5


def test_etf_poco_liquido_ultimo_scambio_prima_della_fine():  # IWRD.AS: ultimo scambio 15:59 UTC, fine 16:30
    h, fonte = f(tk(px=92.8, rmt=FINE - 3600), hist(float('nan')), now_ts=FINE + 3600)
    assert fonte == 'quote_yahoo' and h['Close'].iloc[-1] == 92.8

def test_scambio_prima_dell_apertura_ignorato():
    assert f(tk(rmt=FINE - 40000), hist(float('nan')), now_ts=FINE + 3600)[1] == 'barra_giornaliera'


def tk_prossima_sessione(px=56.49, rmt=FINE + 300, giorni=3):
    # weekend: currentTradingPeriod indica la sessione di LUNEDI' (giorni dopo), non quella dell'ultimo scambio
    d = 86400 * giorni
    return types.SimpleNamespace(history_metadata={'regularMarketPrice': px, 'regularMarketTime': rmt,
        'exchangeTimezoneName': 'Europe/Rome', 'currentTradingPeriod': {'regular': {'start': FINE + d - 30600, 'end': FINE + d}}})

def test_weekend_nan_riempito_con_sessione_successiva_nei_meta():  # ISPY.AS, COPX.MI, XSPS.L del 21/12
    h, fonte = f(tk_prossima_sessione(), hist(float('nan')), now_ts=FINE + 86400 * 2.5)
    assert fonte == 'quote_yahoo' and h['Close'].iloc[-1] == 56.49

def test_weekend_scambio_prima_dell_apertura_ignorato():
    assert f(tk_prossima_sessione(rmt=FINE - 40000), hist(float('nan')), now_ts=FINE + 86400 * 2.5)[1] == 'barra_giornaliera'


if __name__ == '__main__':
    for n, fn in list(globals().items()):
        if n.startswith('test_'): fn()
    print('ok')
