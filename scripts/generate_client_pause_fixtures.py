#!/usr/bin/env python3
"""Capture CLIENT PAUSE argument semantics; UNPAUSE in EXEC avoids long waits."""
import json
from pathlib import Path
import subprocess
import tempfile
import select
from integration import Client, RedisError, free_port, frame
from cluster_integration import ROOT, eventually


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    port = free_port()
    clients = []
    cases = [[value] for value in [b'0', b'1', b'1000', b'-1', b'+1', b'01', b'-0', b'1.0',
             b' 1', b'1 ', b'', b'1\0', b'9223372036854775807', b'9223372036854775808',
             b'-9223372036854775808', b'-9223372036854775809']]
    cases += [[timeout, mode] for timeout in [b'0', b'1', b'bad', b'-1']
              for mode in [b'WRITE', b'ALL', b'wRiTe', b'all\0tail', b'invalid', b'', b'\xff']]
    with tempfile.TemporaryDirectory(prefix='client-pause-', dir=ROOT / '.local') as work:
        with (Path(work) / 'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        try:
            def ready():
                try:
                    clients.append(Client(port)); return True
                except OSError:
                    return False
            eventually(ready)
            client = clients[0]
            results = []
            for args in cases:
                seconds, micros = client.cmd('TIME')
                now_ms = int(seconds) * 1000 + int(micros) // 1000
                assert client.cmd('MULTI') == b'OK'
                assert client.cmd('CLIENT', 'PAUSE', *args) == b'QUEUED'
                assert client.cmd('CLIENT', 'UNPAUSE') == b'QUEUED'
                replies = client.cmd('EXEC')
                assert len(replies) == 2 and replies[1] == b'OK', replies
                reply = replies[0]
                wire = ('-' + str(reply) + '\r\n').encode() if isinstance(reply, RedisError) else b'+OK\r\n'
                results.append({'args': [arg.hex() for arg in args], 'now_ms': now_ms, 'reply': wire.hex()})
            # Verify physical retention versus logical visibility during WRITE
            # pause. Queue setup and PAUSE together so expiry cannot win the race.
            client.cmd('MULTI')
            for command in [('SET', 'key', 'v', 'PX', 10),
                            ('HSET', 'hash', 'dead', 'v', 'live', 'keep'),
                            ('HPEXPIRE', 'hash', 10, 'FIELDS', 1, 'dead'),
                            ('HSET', 'all', 'dead', 'v'),
                            ('HPEXPIRE', 'all', 10, 'FIELDS', 1, 'dead'),
                            ('CLIENT', 'PAUSE', 10000, 'WRITE')]:
                client.cmd(*command)
            client.cmd('EXEC')
            eventually(lambda: client.cmd('GET', 'key') is None)
            expiration_cases = [
                (('DBSIZE',), 3), (('GET', 'key'), None), (('EXISTS', 'all'), 1),
                (('TYPE', 'all'), b'hash'), (('HLEN', 'hash'), 2), (('HLEN', 'all'), 1),
                (('HGET', 'hash', 'dead'), None), (('HGETALL', 'hash'), [b'live', b'keep']),
                (('HSCAN', 'hash', 0), [b'0', [b'live', b'keep']]),
                (('HPTTL', 'hash', 'FIELDS', 2, 'dead', 'live'), [-2, -1]),
                (('HRANDFIELD', 'all'), b'dead'), (('HKEYS', 'all'), []),
            ]
            for command, expected in expiration_cases:
                actual = client.cmd(*command)
                assert actual == expected, (command, actual, expected)
            assert client.cmd('DBSIZE') == 3 and client.cmd('HLEN', 'hash') == 2
            client.cmd('CLIENT', 'UNPAUSE')
            eventually(lambda: client.cmd('DBSIZE') == 1)
            sources = [b'return 1', b'#!lua flags=no-writes\nreturn 1', b'#!lua\nreturn 1']
            digests = [client.cmd('SCRIPT', 'LOAD', body) for body in sources]
            library = b"#!lua name=pause_flags\nredis.register_function{function_name='pause_read', callback=function() return 1 end, flags={'no-writes'}}\nredis.register_function('pause_write', function() return 1 end)"
            client.cmd('FUNCTION', 'LOAD', library)
            commands = [[b'GET', b'key'], [b'SET', b'key', b'value'], [b'SORT', b'key'], [b'SORT_RO', b'key'],
                        [b'PING'], [b'CLIENT', b'ID'], [b'SCRIPT', b'LOAD', b'return 2'],
                        [b'FUNCTION', b'LOAD', b'invalid'], [b'FUNCTION', b'LIST']]
            commands += [[name, body, b'0'] for name in [b'EVAL', b'EVAL_RO'] for body in sources + [b'#!invalid\nreturn 1', b'#!lua flags=no-writes\ninvalid lua']]
            commands += [[name, digest, b'0'] for name in [b'EVALSHA', b'EVALSHA_RO'] for digest in digests + [b'0' * 40, b'bad']]
            commands += [[name, function, b'0'] for name in [b'FCALL', b'FCALL_RO'] for function in [b'pause_read', b'pause_write', b'missing']]
            classifications = []
            for command in commands:
                peer = Client(port)
                try:
                    identity = peer.cmd('CLIENT', 'ID')
                    client.cmd('CLIENT', 'PAUSE', 10000, 'WRITE')
                    peer.socket.sendall(frame(*command))
                    outcome = []
                    def classified():
                        if select.select([peer.socket], [], [], 0)[0]:
                            outcome.append(False); return True
                        info = client.cmd('CLIENT', 'LIST', 'ID', identity)
                        fields = dict(field.split(b'=', 1) for field in info.strip().split(b' '))
                        if b'b' in fields[b'flags']:
                            outcome.append(True); return True
                        return False
                    eventually(classified)
                    client.cmd('CLIENT', 'UNPAUSE')
                    peer.read()
                    classifications.append({'args': [arg.hex() for arg in command], 'blocked': outcome[0]})
                finally:
                    client.cmd('CLIENT', 'UNPAUSE')
                    peer.close()
            transactions = []
            definitions = [b"#!lua name=queue_pause\nredis.register_function{function_name='queue_f', callback=function() return 1 end, flags={'no-writes'}}",
                           b"#!lua name=queue_pause\nredis.register_function('queue_f',function() return 1 end)"]
            queue_cases = [('function', definitions[old], definitions[new], [b'FCALL', b'queue_f', b'0'])
                           for old, new in [(0, 1), (1, 0)]]
            queue_cases += [('script', sources[index], None, [name, digests[index], b'0'])
                            for index, name in [(1, b'EVALSHA'), (2, b'EVALSHA_RO')]]
            for kind, initial, replacement, command in queue_cases:
                if kind == 'function': client.cmd('FUNCTION', 'LOAD', 'REPLACE', initial)
                else: client.cmd('SCRIPT', 'LOAD', initial)
                peer = Client(port)
                try:
                    identity = peer.cmd('CLIENT', 'ID')
                    peer.cmd('MULTI')
                    assert peer.cmd(*command) == b'QUEUED'
                    if kind == 'function': client.cmd('FUNCTION', 'LOAD', 'REPLACE', replacement)
                    else: client.cmd('SCRIPT', 'FLUSH')
                    client.cmd('CLIENT', 'PAUSE', 10000, 'WRITE')
                    peer.socket.sendall(frame('EXEC'))
                    outcome = []
                    def classified_exec():
                        if select.select([peer.socket], [], [], 0)[0]:
                            outcome.append(False); return True
                        fields = dict(field.split(b'=', 1) for field in client.cmd('CLIENT', 'LIST', 'ID', identity).strip().split(b' '))
                        if b'b' in fields[b'flags']:
                            outcome.append(True); return True
                        return False
                    eventually(classified_exec)
                    client.cmd('CLIENT', 'UNPAUSE')
                    peer.read()
                    transactions.append({'kind': kind, 'initial': initial.hex(),
                        'replacement': replacement.hex() if replacement is not None else None,
                        'args': [arg.hex() for arg in command], 'blocked': outcome[0]})
                finally:
                    client.cmd('CLIENT', 'UNPAUSE')
                    peer.close()
        finally:
            for client in clients: client.close()
            process.terminate()
            process.wait(timeout=10)
    target = ROOT / 'crates/cache-core/src/server/client-pause-fixtures.json'
    target.write_text(json.dumps({'redis_version': '8.2.11', 'cases': results, 'scripts': [body.hex() for body in sources], 'library': library.hex(), 'classifications': classifications, 'transactions': transactions}, indent=2) + '\n')
    print(f'Captured {len(results)} CLIENT PAUSE cases, {len(classifications)} WRITE admission classifications and {len(transactions)} transaction classifications; verified {len(expiration_cases)} paused expiration observations and resumed cleanup')


if __name__ == '__main__': main()
