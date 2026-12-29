import os, sys, datetime
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import orario_salvataggi as m

def r(*a):
    return datetime.datetime(*a, tzinfo=m.ROMA)
MIN = datetime.timedelta(minutes=1)

def test_orari():
    assert m.ultimo_orario(r(2026, 12, 22, 18, 0)) == r(2026, 12, 22, 17, 40)   # martedi'
    assert m.ultimo_orario(r(2026, 12, 22, 7, 5)) == r(2026, 12, 22, 7, 0)
    assert m.ultimo_orario(r(2026, 12, 21, 7, 5)) == r(2026, 12, 20, 23, 30)    # lunedi': niente 07:00
    assert m.ultimo_orario(r(2026, 12, 20, 18, 0)) == r(2026, 12, 19, 23, 30)   # domenica: niente 17:40

def test_ora_legale():
    u = lambda *a: datetime.datetime(*a, tzinfo=datetime.timezone.utc)
    assert m.ultimo_orario(u(2026, 12, 22, 16, 41)) == r(2026, 12, 22, 17, 40)  # inverno UTC+1
    assert m.ultimo_orario(u(2027, 7, 6, 15, 41)) == r(2027, 7, 6, 17, 40)      # estate UTC+2

def orologio(salvato=False, occupato=False):
    lanci, stato = [], {'salvato': salvato, 'occupato': occupato}
    o = m.Orologio('x', salvato=lambda s, t: stato['salvato'], occupato=lambda t: stato['occupato'],
                   lancia=lambda t: lanci.append(1))
    return o, lanci, stato

def test_un_avvio_poi_un_solo_secondo_tentativo():
    o, lanci, _ = orologio()
    for k in range(60):
        o.giro(r(2026, 12, 22, 23, 30) + k * MIN)
        if k == 7:
            assert len(lanci) == 1
    assert len(lanci) == 2

def test_salvato_non_rilancia():
    o, lanci, stato = orologio()
    o.giro(r(2026, 12, 22, 23, 30))
    stato['salvato'] = True
    o.giro(r(2026, 12, 22, 23, 39))
    assert len(lanci) == 1 and o.stato['esito'] == 'salvato'

def test_run_in_corso_si_aspetta():
    o, lanci, _ = orologio(occupato=True)
    o.giro(r(2026, 12, 22, 23, 30))
    assert lanci == []

def test_recupero_dopo_riavvio_solo_entro_2_ore():
    o, lanci, _ = orologio()
    o.giro(r(2026, 12, 22, 20, 0))      # 2h20 dopo le 17:40
    assert lanci == []
    o.giro(r(2026, 12, 22, 23, 45))
    assert len(lanci) == 1

def test_movimenti_e_storico():
    u = m.ultimo_orario
    assert u(r(2026, 12, 29, 18, 13), 'movimenti.yml') == r(2026, 12, 29, 17, 40)
    assert u(r(2026, 12, 29, 23, 30), 'salva-storico.yml') == r(2026, 12, 29, 23, 0)
    assert u(r(2027, 1, 2, 10, 0), 'salva-storico.yml') == r(2027, 1, 2, 9, 30)      # sabato
    lanci = []
    o = m.Orologio('x', salvato=lambda s, t: False, occupato=lambda t: False,
                   lancia=lambda t: lanci.append(1), workflow='movimenti.yml')
    o.giro(r(2026, 12, 29, 17, 40))
    assert len(lanci) == 1

if __name__ == '__main__':
    for n, t in list(globals().items()):
        if n.startswith('test_'):
            t()
    print('OK')
