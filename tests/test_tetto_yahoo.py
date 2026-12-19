import os, threading, time
src = open(os.path.join(os.path.dirname(__file__), '..', 'server.py')).read()
i = src.index('def _yf_limita'); j = src.index('try:\n    if not getattr(yf.Ticker.history')
ns = {'threading': threading, '_yf_stats': {'a': 0, 'w': 0, 't': 0}, '_yf_stats_lock': threading.Lock()}
exec(src[i:j], ns)
cur = [0]; mx = [0]; l = threading.Lock()
def f():
    with l:
        cur[0] += 1; mx[0] = max(mx[0], cur[0])
    time.sleep(0.03)
    with l:
        cur[0] -= 1
w = ns['_yf_limita'](f, threading.BoundedSemaphore(3), 'a', 'w', 't')
ts = [threading.Thread(target=w) for _ in range(12)]
[t.start() for t in ts]; [t.join() for t in ts]
assert mx[0] <= 3, mx
assert ns['_yf_stats']['t'] == 12 and ns['_yf_stats']['a'] == 0 and ns['_yf_stats']['w'] == 0
print('test_tetto_yahoo OK')
