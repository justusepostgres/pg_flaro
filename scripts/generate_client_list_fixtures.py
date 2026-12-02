#!/usr/bin/env python3
"""Capture native CLIENT LIST filtering, order and exact error bytes."""
import json
from pathlib import Path
import subprocess
import tempfile
from integration import Client, free_port, frame
from cluster_integration import ROOT, eventually


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    port = free_port()
    clients = []
    with tempfile.TemporaryDirectory(prefix='client-list-', dir=ROOT / '.local') as work:
        with (Path(work) / 'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        try:
            def ready():
                try:
                    clients.append(Client(port))
                    return True
                except OSError:
                    return False
            eventually(ready)
            clients.extend([Client(port), Client(port)])
            identities = []
            for index, client in enumerate(clients):
                client.cmd('CLIENT', 'SETNAME', f'peer{index}')
                identities.append(client.cmd('CLIENT', 'ID'))
            cases = [[], [b'TYPE'], [b'ID'], [b'bad'], [b'TYPE', b'normal', b'extra'],
                     [b'ID', str(identities[2]).encode(), str(identities[0]).encode(), str(identities[2]).encode()],
                     [b'ID', b'0', b'-1', b'9223372036854775807'],
                     [b'TYPE', b'normal', b'ID', b'1'], [b'ID', b'1', b'TYPE', b'normal']]
            cases += [[b'TYPE', value] for value in [b'normal', b'NORMAL', b'master', b'replica', b'slave', b'pubsub', b'normal\0tail', b'bad', b'bad\r\ntype', b'\xff', b'']]
            cases += [[b'ID', value] for value in [b'1', b'+1', b'01', b'-0', b'1.0', b' 1', b'1 ', b'1\0', b'', b'9223372036854775808', b'-9223372036854775809', b'-9223372036854775808']]
            cases += [[b'tYpE\0tail', b'normal'], [b'iD\0tail', str(identities[1]).encode()]]
            results = []
            caller = clients[0]
            for args in cases:
                caller.socket.sendall(frame(b'CLIENT', b'LIST', *args))
                header = caller.file.readline()
                if header.startswith(b'-'):
                    result = {'error': header.hex()}
                else:
                    assert header.startswith(b'$'), header
                    size = int(header[1:-2])
                    payload = caller.file.read(size)
                    assert caller.file.read(2) == b'\r\n'
                    names = [dict(field.split(b'=', 1) for field in line.split(b' '))[b'name'].decode() for line in payload.splitlines()]
                    result = {'names': names}
                results.append({'args': [arg.hex() for arg in args], **result})
        finally:
            for client in clients: client.close()
            process.terminate()
            process.wait(timeout=10)
    target = ROOT / 'crates/cache-core/src/server/client-list-fixtures.json'
    target.write_text(json.dumps({'redis_version': '8.2.11', 'ids': identities, 'cases': results}, indent=2) + '\n')
    print(f'Captured {len(results)} native CLIENT LIST cases')


if __name__ == '__main__': main()
