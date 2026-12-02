#!/usr/bin/env python3
"""Capture native CLIENT KILL parser errors without killing unrelated clients."""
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
    cases = [[b'never'], [b'ID'], [b'never\0suffix']]
    options = [[], [b'ID'], [b'unknown', b'value'], [b'TYPE', b'normal', b'extra'],
               [b'ID', b'1', b'ID', b'2'], [b'ID', b'bad', b'ID', b'1'],
               [b'USER', b'missing', b'ID', b'bad'], [b'ID', b'bad', b'USER', b'missing'],
               [b'id\0tail', b'1'], [b'maxage\0tail', b'1'],
               [b'LADDR', b'anything\0suffix'], [b'ADDR', b'never\0suffix']]
    numbers = [b'0', b'-1', b'1', b'+1', b'01', b'-0', b'1.0', b' 1', b'1 ', b'', b'1\0',
               b'9223372036854775807', b'9223372036854775808', b'-9223372036854775808']
    options += [[name, value] for name in [b'ID', b'MAXAGE'] for value in numbers]
    options += [[b'TYPE', value] for value in [b'normal', b'NORMAL', b'master', b'replica', b'slave', b'pubsub', b'normal\0x', b'bad', b'bad\r\nname', b'\xff']]
    options += [[b'SKIPME', value] for value in [b'yes', b'YES', b'no', b'no\0tail', b'bad', b'']]
    options += [[b'USER', value] for value in [b'default', b'missing', b'default\0x', b'missing\r\nname', b'\xff']]
    cases += [[b'ADDR', b'never', *option] for option in options]
    with tempfile.TemporaryDirectory(prefix='client-kill-', dir=ROOT / '.local') as work:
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
                client.socket.sendall(frame(b'CLIENT', b'KILL', *args))
                response = client.file.readline()
                assert response.startswith((b'-', b':')), response
                results.append({'args': [arg.hex() for arg in args], 'reply': response.hex()})
            for name in ['alice', 'bob']:
                assert client.cmd('ACL', 'SETUSER', name, 'on', 'nopass', '+@all') == b'OK'
            client.close()
            selections = []
            selection_options = [
                [b'TYPE', b'normal'], [b'TYPE', b'normal', b'SKIPME', b'no'],
                [b'ID', b'$owner'], [b'ID', b'$owner', b'SKIPME', b'no'],
                [b'ID', b'$peer'], [b'ID', b'$peer', b'USER', b'bob'],
                [b'ID', b'$peer', b'USER', b'alice'], [b'USER', b'alice'],
                [b'USER', b'default'], [b'USER', b'default', b'SKIPME', b'no'],
                [b'ADDR', b'$peeraddr'], [b'$peeraddr'], [b'$owneraddr'],
                [b'LADDR', b'$local'], [b'ADDR', b'$peeraddr', b'LADDR', b'wrong'],
                [b'TYPE', b'master'], [b'TYPE', b'slave'], [b'TYPE', b'pubsub'],
                [b'MAXAGE', b'9223372036854775807'],
                [b'USER', b'alice', b'USER', b'bob'],
                [b'ID', b'$owner', b'ID', b'$peer'],
            ]
            for options in selection_options:
                group = [Client(port) for _ in range(3)]
                clients.extend(group)
                group[1].cmd('AUTH', 'alice', '')
                group[2].cmd('AUTH', 'bob', '')
                ids = [peer.cmd('CLIENT', 'ID') for peer in group]
                snapshots = [dict(field.split(b'=', 1) for field in row.split(b' '))
                             for row in group[0].cmd('CLIENT', 'LIST').splitlines()]
                snapshots = [row for row in snapshots if int(row[b'id']) in ids]
                by_id = {int(row[b'id']): row for row in snapshots}
                substitutions = {b'$owner': str(ids[0]).encode(), b'$peer': str(ids[1]).encode(),
                                 b'$owneraddr': by_id[ids[0]][b'addr'], b'$peeraddr': by_id[ids[1]][b'addr'],
                                 b'$local': by_id[ids[0]][b'laddr']}
                args = [substitutions.get(arg, arg) for arg in options]
                group[0].socket.sendall(frame(b'CLIENT', b'KILL', *args))
                response = group[0].file.readline()
                assert response.startswith((b'+', b':')), response
                observer = Client(port)
                try:
                    live = {int(dict(field.split(b'=', 1) for field in row.split(b' '))[b'id'])
                            for row in observer.cmd('CLIENT', 'LIST').splitlines()}
                finally:
                    observer.close()
                selections.append({'args': [arg.hex() for arg in args], 'owner': ids[0],
                    'clients': [{key.decode(): row[key].hex() for key in [b'id', b'addr', b'laddr', b'user', b'age']} for row in snapshots],
                    'killed': [identity for identity in ids if identity not in live], 'reply': response.hex()})
                for peer in group: peer.close()
        finally:
            for client in clients: client.close()
            process.terminate()
            process.wait(timeout=10)
    target = ROOT / 'crates/cache-core/src/server/client-kill-fixtures.json'
    target.write_text(json.dumps({'redis_version': '8.2.11', 'cases': results, 'selections': selections}, indent=2) + '\n')
    print(f'Captured {len(results)} CLIENT KILL parser cases and {len(selections)} connection selections')


if __name__ == '__main__': main()
