"""Run via python3 scripts/cluster-smoke.py --bench."""
import json
import time
import http.client
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from urllib.parse import urlsplit


def run(leader, follower, count=64):
    value = 'v' * 64
    for workers in (1, 8, 32):
        for redirect in (False, True):
            def worker(i):
                connections = {p: http.client.HTTPConnection('127.0.0.1', p, timeout=4)
                               for p in (leader, follower)}

                def send(path, data=None):
                    method = 'GET' if data is None else 'POST'
                    body = None if data is None else json.dumps(data)
                    port = follower if redirect else leader
                    for hop in range(2):
                        conn = connections[port]
                        conn.request(method, path, body, {'Content-Type':'application/json'})
                        response = conn.getresponse()
                        raw = response.read()
                        if response.status != 307:
                            return str(response.status) + ':' + json.loads(raw).get('error', '')
                        assert urlsplit(response.getheader('Location')).port == leader
                        port = leader
                    raise ValueError('redirect loop')

                key = f'{workers:02}-{int(redirect)}-{i:02}'
                put = {'key':key, 'value':value}
                rows = []
                for j in range(-1, count // workers):
                    lock = {'key':f'{case}-{key}-{j:04}', 'owner_id':f'{case}-{key}-{j:04}', 'ttl':60}
                    path, data = {
                        'read':('/query?key='+key, None),
                        'write':('/query', put),
                        'cas':('/cas', dict(key=key, expected=value, new=value)),
                        'conflict':('/cas', dict(key=key, expected='x'*64, new=value)),
                        'lock':('/lock', lock),
                        'renew':('/lock', lock),
                        'release':('/release', lock),
                        'hot':('/lock', dict(lock, key='shared')),
                    }[case]
                    if case == 'renew' or case == 'release':
                        assert send('/lock', lock) == '200:'
                    if case == 'read' and j == -1:
                        assert send('/query', put) == '200:'
                    start = time.perf_counter()
                    try:
                        status = send(path, data)
                    except (OSError, http.client.HTTPException) as error:
                        status = type(error).__name__
                        for conn in connections.values():
                            conn.close()
                    end = time.perf_counter()
                    if j >= 0:
                        rows.append((start, end, status))
                for conn in connections.values():
                    conn.close()
                return rows

            with ThreadPoolExecutor(workers) as pool:
                for case in ('read','write','cas','conflict','lock','renew','release','hot'):
                    rows = sum(pool.map(worker, range(workers)), [])
                    times = sorted((b-a)*1000 for a,b,_ in rows)
                    elapsed = max(b for _,b,_ in rows)-min(a for a,_,_ in rows)
                    print(workers, '307' if redirect else 'direct', case, round(count/elapsed),
                          *(round(times[int((count-1)*p)],2) for p in (.5,.95,.99)),
                          dict(Counter(s for _,_,s in rows)), flush=True)
