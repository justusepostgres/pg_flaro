#!/usr/bin/env python3
"""Capture native ACL registry changes and live connection revocation semantics."""
import json
from pathlib import Path
import subprocess
import tempfile
from cluster_integration import ROOT, eventually
from integration import Client, frame, free_port
from generate_function_input_fixtures import read_frame


def main():
    binary = ROOT/'.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    operations = []
    for name in [b'', b'alice', b'Alice', b'\xff', b'user\x08', b'bad name', b'bad\tname', b'bad\nname', b'bad\0name']:
        operations.append(('set', [name, b'on', b'>one', b'+get', b'~a*']))
    operations += [
        ('set', [b'invalid', b'on', b'+missing']),
        ('login', [b'original', b'alice', b'one']),
        ('allow', [b'original', b'GET', b'abc']),
        ('allow', [b'original', b'SET', b'abc', b'v']),
        ('set', [b'alice', b'off', b'-get', b'+set']),
        ('login', [b'disabled', b'alice', b'one']),
        ('allow', [b'original', b'GET', b'abc']),
        ('allow', [b'original', b'SET', b'abc', b'v']),
        ('delete', [b'alice', b'default']),
        ('allow', [b'original', b'SET', b'abc', b'v']),
        ('delete', [b'alice', b'default\0suffix']),
        ('allow', [b'original', b'SET', b'abc', b'v']),
        ('delete', [b'alice', b'alice', b'absent']),
        ('allow', [b'original', b'GET', b'abc']),
        ('set', [b'alice', b'on', b'>one', b'+get', b'~a*']),
        ('allow', [b'original', b'GET', b'abc']),
        ('login', [b'recreated', b'alice', b'one']),
        ('allow', [b'recreated', b'GET', b'abc']),
        ('delete', [b'absent']),
        ('delete', [b'Alice', b'', b'\xff', b'user\x08']),
    ]
    cases = []; clients = []; labels = {}; closed = set(); port = free_port()
    with tempfile.TemporaryDirectory(prefix='acl-registry-fixtures-', dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        try:
            def connect():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(connect); admin = clients[0]
            def wire(client, *args):
                client.socket.sendall(frame(*args))
                return read_frame(client.file) if client.file.peek(1) else b''
            for action, args in operations:
                case = dict(action=action, args=[arg.hex() for arg in args])
                if action == 'set':
                    reply = wire(admin, 'ACL', 'SETUSER', *args)
                    case['error'] = None if reply == b'+OK\r\n' else 'InvalidUsername' if b'Usernames' in reply else 'User'
                elif action == 'delete':
                    reply = wire(admin, 'ACL', 'DELUSER', *args)
                    case['error'] = 'DefaultUser' if reply.startswith(b'-') else None
                    if case['error'] is None: case['deleted'] = int(reply[1:-2])
                elif action == 'login':
                    label, username, password = args
                    client = Client(port); clients.append(client)
                    reply = wire(client, 'AUTH', username, password)
                    case['authenticated'] = reply == b'+OK\r\n'
                    if case['authenticated']: labels[label] = client
                else:
                    label, *command = args
                    try:
                        reply = b'' if label in closed else wire(labels[label], *command)
                    except TimeoutError:
                        raise
                    except (EOFError, OSError):
                        reply = b''
                    case['alive'] = bool(reply)
                    case['allowed'] = bool(reply) and not reply.startswith(b'-NOPERM')
                    if not reply: closed.add(label)
                    else: assert not reply.startswith(b'-') or reply.startswith(b'-NOPERM'), reply
                if action in ('set','delete'): case['wire'] = reply.hex()
                case['users'] = [name.hex() for name in admin.cmd('ACL', 'USERS')]
                cases.append(case)
        finally:
            for client in clients: client.close()
            process.terminate(); process.wait(timeout=10)
    target = ROOT/'crates/cache-core/src/acl/registry-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11', cases=cases), indent=2)+'\n')
    print(f'Captured {len(cases)} native registry and connection lifecycle events')


if __name__ == '__main__': main()
