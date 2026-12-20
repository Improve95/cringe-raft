#!/usr/bin/env python3
"""Проверка трёх JVM: выборы, репликация, восстановление лога и потеря кворума."""
import json
import sys
import http.client
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / 'build/libs/raft-0.0.1-SNAPSHOT.jar'


def free_ports():
    sockets = [socket.socket() for _ in range(3)]
    try:
        for sock in sockets:
            sock.bind(('127.0.0.1', 0))
        return {f'n{i + 1}': sock.getsockname()[1] for i, sock in enumerate(sockets)}
    finally:
        for sock in sockets:
            sock.close()


def request(port, path, data=None):
    body = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(f'http://127.0.0.1:{port}{path}', body,
                                 {'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=3) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def eventually(check, description):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (OSError, ValueError):
            pass
        time.sleep(.1)
    raise AssertionError(f'Timeout: {description}')


def main():
    if not JAR.exists():
        raise SystemExit('Run ./gradlew bootJar first')
    large_json = '--large-json' in sys.argv
    ports = free_ports()
    processes = {}
    files = []
    with tempfile.TemporaryDirectory(prefix='raft-smoke-') as directory:
        config = Path(directory) / 'cluster.yaml'
        config.write_text('raft:\n  nodes:\n' + ''.join(
            f'    {node}: http://127.0.0.1:{port}\n' for node, port in ports.items()))
        def start(node):
            output = open(Path(directory) / f'{node}-{len(files)}.log', 'w')
            files.append(output)
            args = ['java', '-Xmx1g' if large_json else '-Xmx128m', '-jar', str(JAR), f'--server.port={ports[node]}',
                    f'--raft.node-id={node}']
            args.append(f'--RAFT_CONFIG=file:{config}')
            processes[node] = subprocess.Popen(args, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)

        def stop(node):
            process = processes.pop(node)
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

        def leader():
            statuses = [request(ports[node], '/status')[1] for node in processes]
            leaders = [status['nodeId'] for status in statuses if status['role'] == 'LEADER']
            if len(leaders) == 1 and all(status['leaderId'] == leaders[0] for status in statuses):
                return leaders[0]
            return None

        def submit(node, command):
            status, entry = request(ports[node], '/entries', {'command': command})
            assert status == 200, (status, entry)
            status, log = request(ports[node], '/log')
            assert status == 200, (status, log)
            assert log['commitIndex'] >= entry['index'], log
            assert log['entries'][entry['index'] - 1] == {
                'index': entry['index'], 'term': entry['term'], 'command': command}, log

        def logs_match(commands):
            logs = []
            for node in processes:
                status, log = request(ports[node], '/log')
                if status != 200:
                    return False
                logs.append(log)
            return all(
                log == logs[0]
                and log['commitIndex'] == len(log['entries'])
                and [entry['command'] for entry in log['entries'] if entry['command'] is not None] == commands
                for log in logs)

        try:
            initial_nodes = list(ports)[:2]
            joining_node = list(ports)[2]
            for node in initial_nodes:
                start(node)
            first = eventually(leader, 'initial leader')
            first_term = request(ports[first], '/status')[1]['term']
            print(f'Initial leader {first}: all followers recognize the leader', flush=True)
            commands = ['before-join-1', 'before-join-2']
            for command in commands:
                submit(first, command)
            eventually(lambda: logs_match(commands), 'initial commands replicated to majority')
            start(joining_node)
            assert eventually(leader, 'new node discovers existing leader') == first
            joining_status = request(ports[joining_node], '/status')[1]
            assert joining_status['role'] == 'FOLLOWER', joining_status
            assert joining_status['term'] == first_term, joining_status
            assert request(ports[first], '/status')[1]['term'] == first_term
            eventually(lambda: logs_match(commands), 'new node catches up with committed log')
            print('New node: joined as follower and recovered the committed log', flush=True)
            status, body = request(ports[joining_node], '/entries', {'command': 'wrong-role'})
            assert status == 409 and body['leaderId'] == first, (status, body)
            samples = []
            for i in range(60):
                t = time.monotonic()
                assert request(ports[first], "/entries", {"command":"baseline"})[0] == 200
                commands.append("baseline")
                if i >= 10: samples.append((time.monotonic()-t)*1000)
            print("entries median ms", sorted(samples)[25])
            item = {"key":"k","value":[None,True,{"nested":"я"}]}
            assert request(ports[first], "/query", item)[0] == 200
            def redirect(path, body=None):
                connection = http.client.HTTPConnection('127.0.0.1', ports[joining_node], timeout=3)
                connection.request('GET' if body is None else 'POST', path,
                                   None if body is None else json.dumps(body), {'Content-Type':'application/json'})
                response = connection.getresponse()
                assert response.status == 307 and response.getheader('Location') == f'http://127.0.0.1:{ports[first]}{path}'
                connection.close()
                return request(ports[first], path, body)

            escaped = {'key':'я +&', 'value':None}
            assert redirect('/query', escaped)[0] == 200
            assert redirect('/query?key=%D1%8F%20%2B%26') == (200, escaped)
            with ThreadPoolExecutor(8) as pool:
                results = list(pool.map(lambda i: request(ports[first], '/cas',
                    {'key':'k','expected':item['value'],'new':i}), range(8)))
            assert [r[0] for r in results].count(200) == 1, results
            assert results.count((412, {'error':'mismatch'})) == 7
            item['value'] = next(i for i,r in enumerate(results) if r[0] == 200)
            a = {'key':'k','owner_id':'secret-A','ttl':6}
            b = dict(a, owner_id='secret-B')
            assert redirect('/lock', a)[0] == 200
            assert 'secret-A' not in str(request(ports[first], '/log'))
            stop(first)
            second = eventually(leader, 'leader after failure')
            assert second != first
            assert request(ports[second], '/status')[1]['term'] > first_term
            assert request(ports[second], '/lock', b) == (412, {'error':'lease_held'})
            commands.append('after-failover')
            submit(second, commands[-1])
            assert request(ports[second], "/query?key=k") == (200,item)
            eventually(lambda: logs_match(commands), 'committed prefix survives leader failure')
            print(f'New leader {second}: committed prefix preserved and new command replicated', flush=True)
            start(first)
            eventually(leader, 'restarted node discovers leader')
            assert request(ports[first], '/status')[1]['role'] == 'FOLLOWER'
            eventually(lambda: logs_match(commands), 'restarted node recovers full log')
            print('Restarted node: full log and commit index recovered', flush=True)

            current = eventually(leader, 'leader before quorum loss')
            eventually(lambda: request(ports[current], '/lock', b)[0] == 200, 'lease expires')
            assert request(ports[current], '/release', a) == (412, {'error':'owner_retired'})
            assert request(ports[current], '/lock', dict(a, owner_id='C')) == (412, {'error':'lease_held'})
            assert request(ports[current], '/release', b)[0] == 200
            assert request(ports[current], '/lock', b) == (412, {'error':'owner_retired'})
            if "--bench" in sys.argv:
                def compare():
                    for path, body in [('/entries', {'command':'x'*64}), ('/query', {'key':'bench','value':'x'*64})]:
                        samples = []
                        for i in range(60):
                            t = time.monotonic()
                            assert request(ports[current], path, body)[0] == 200
                            if i >= 10:
                                samples.append((time.monotonic()-t)*1000)
                        print(path, 'median ms', sorted(samples)[25])
                compare()
                from benchmark import run
                run(ports[current], next(ports[n] for n in processes if n != current))
                compare()
            if large_json:
                # Exceed Jackson's default string limit on both client and AppendEntries paths.
                item = {'key': 'large', 'value': 'x' * 21_000_000}
                status, result = request(ports[current], '/query', item)
                assert status == 200, (status, result)
                stop(current)
                successor = eventually(leader, 'leader with large entry')
                assert request(ports[successor], '/query?key=large') == (200, item)
                status, result = request(ports[successor], '/cas',
                                         {'key': 'large', 'expected': item['value'], 'new': 1})
                assert status == 200, (status, result)
                assert request(ports[successor], '/query?key=large') == (200, {'key': 'large', 'value': 1})
                print('Large JSON: replicated 21 million characters, read and replaced after failover')
                return
            for node in list(processes):
                if node != current:
                    stop(node)
            _, before = request(ports[current], '/log')
            status, body = request(ports[current], '/entries', {'command': 'without-quorum'})
            assert status == 503, (status, body)
            _, after = request(ports[current], '/log')
            assert after['commitIndex'] == before['commitIndex'], (before, after)
            assert after['entries'][:-1] == before['entries'], (before, after)
            assert after['entries'][-1]['command'] == 'without-quorum', after
            assert request(ports[current], '/query', item) == (503, {'error':'apply_timeout'})
            print('No quorum: command timed out without advancing commit index', flush=True)
        except BaseException:
            for path in Path(directory).glob('*.log'):
                print(f'\n--- {path.name} ---\n{path.read_text()[-5000:]}')
            raise
        finally:
            for node in list(processes):
                stop(node)
            for output in files:
                output.close()


def compose_redirect():
    ports = {f'node-{i}':8080+i for i in range(1,4)}

    def find():
        statuses = [request(port, '/status')[1] for port in ports.values()]
        ids = {s['leaderId'] for s in statuses}
        if len(ids) == 1 and None not in ids:
            return ports[ids.pop()]

    leader = eventually(find, 'Compose election')
    follower = next(p for p in ports.values() if p != leader)
    path = '/query?key=compose%20redirect'
    conn = http.client.HTTPConnection('localhost', follower, timeout=3)
    conn.request('GET', path)
    response = conn.getresponse()
    location = response.getheader('Location')
    assert response.status == 307 and location == f'http://localhost:{leader}{path}', location
    conn.close()
    assert request(follower, path)[0] in (200, 404)
    print(f'{follower} -> {location} OK')


if __name__ == '__main__':
    if '--compose' in sys.argv:
        compose_redirect()
    else:
        main()
