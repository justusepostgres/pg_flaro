"""Byte-for-byte CLIENT REPLY comparisons, including intentionally partial EXEC output."""
from pathlib import Path
import subprocess
import tempfile
from cluster_integration import ROOT, eventually
from integration import Client, frame, free_port


def check(shard, protocol):
    on = ('CLIENT', 'REPLY', 'ON')
    off = ('CLIENT', 'REPLY', 'OFF')
    skip = ('CLIENT', 'REPLY', 'SKIP')
    ping = ('PING',)
    reset = ('RESET',)
    multi = ('MULTI',)
    execute = ('EXEC',)
    cases = [
        [on, ping], [off, ping, on, ping], [skip, ping, ping],
        [skip, skip, ping, ping], [skip, on, ping],
        [off, skip, ping, on, ping], [off, reset, ping], [skip, reset, ping],
        [skip, ('MISSING',), ping], [off, ('MISSING',), on, ping],
        [skip, ('SET', 'reply-write', 'value'), ('GET', 'reply-write')],
        [off, ('SET', 'reply-write', 'value'), on, ('GET', 'reply-write')],
        [skip, ('BLPOP', 'reply-absent', '.001'), ping],
        [off, ('BLPOP', 'reply-absent', '.001'), on, ping],
        [skip, ('CLIENT', 'REPLY', 'invalid'), ping],
        [('CLIENT', 'REPLY')], [('CLIENT', 'REPLY', 'ON', 'extra')],
        [('CLIENT', 'REPLY', 'invalid')],
        [('client', 'reply', b'oFf\x00ignored'), ping, on],
        [('client', 'reply', b'sKiP\x00ignored'), ping, ping],
        [('EVAL', "return redis.call('CLIENT','REPLY','OFF')", 0)],
        [skip, multi, ping, execute, ping],
        [multi, skip, ping, execute, ping, ping],
        [multi, off, ping, execute, ping, on, ping],
        [multi, off, ping, on, ping, execute, ping],
        [off, multi, ping, on, ping, execute, ping],
        [multi, ping, skip, execute, ping, ping],
        [multi, skip, on, ping, execute, ping, ping],
        [multi, ping, skip, ('DISCARD',), ping, ping],
        [multi, skip, ('SET',), execute, ping, ping],
        [multi, ping, skip, off, on, execute, ping, ping],
    ]
    for command in (on, off, skip):
        cases.append([multi, command, execute, ping, on, ping])
    reply_count = len(cases)
    from authentication_compatibility import cases as authentication_cases
    auth_cases = authentication_cases()
    cases.extend(auth_cases)
    port = free_port()
    with tempfile.TemporaryDirectory(prefix='client-reply-', dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(ROOT/'.local/redis-8.2.11/src/redis-server'), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        def ready():
            try:
                client = Client(port)
            except OSError:
                return False
            client.close()
            return True
        try:
            eventually(ready)
            import redis
            for endpoint in (shard.port, port):
                client = redis.Redis(host='127.0.0.1', port=endpoint, username='default', password='anything', protocol=protocol, socket_timeout=5)
                try:
                    assert client.ping()
                finally:
                    client.close()
            for index, commands in enumerate(cases):
                marker = f'client-reply-end-{index}'.encode()
                ending = b'$%d\r\n' % len(marker) + marker + b'\r\n'
                request = b''.join(frame(*command) for command in commands + [on, ('ECHO', marker)])
                wires = []
                for endpoint in (shard.port, port):
                    client = Client(endpoint)
                    try:
                        client.cmd('HELLO', protocol)
                        client.socket.sendall(request)
                        wire = bytearray()
                        while not wire.endswith(ending):
                            chunk = client.socket.recv(65536)
                            assert chunk, (index, commands, bytes(wire))
                            wire.extend(chunk)
                        wires.append(bytes(wire))
                    finally:
                        client.close()
                assert wires[0] == wires[1], (index, commands, wires)
            for command in (off, skip):
                for endpoint in (shard.port, port):
                    client = Client(endpoint)
                    try:
                        client.cmd('HELLO', protocol)
                        client.socket.sendall(frame(*command) + b'*bad\r\n')
                        # Redis can leave CLOSE_AFTER_REPLY pending when every
                        # reply was suppressed. Compare emitted bytes, not EOF timing.
                        client.socket.settimeout(.2)
                        try:
                            assert client.socket.recv(1024) == b'', command
                        except TimeoutError:
                            pass
                    finally:
                        client.close()
            print(f'PASS: {len(auth_cases)} native AUTH scenarios (RESP{protocol})')
            print(f'PASS: {reply_count} native CLIENT REPLY raw-wire scenarios plus suppressed protocol errors (RESP{protocol})')
        finally:
            process.terminate()
            process.wait(timeout=10)
