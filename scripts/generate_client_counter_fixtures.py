#!/usr/bin/env python3
"""Capture Redis client execution counts without changing the observed client."""
import json
from pathlib import Path
import subprocess
import tempfile
from integration import Client, free_port, frame
from cluster_integration import ROOT, eventually


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    commands = [
        ['PING'], ['GET', 'missing'], ['GET'], ['NOT_A_COMMAND'],
        ['SET', 'forbidden', 'value'], ['AUTH', 'missing', 'secret'],
        ['EVAL', "redis.call('GET','missing'); return redis.pcall('GET','missing')", '0'],
        ['EVAL', "return redis.pcall('NOT_A_COMMAND')", '0'],
        ['EVAL', "return redis.pcall('SET','forbidden','value')", '0'],
        ['EVAL', "redis.call('GET','missing'); return redis.pcall('SET','forbidden','value')", '0'],
        ['FUNCTION', 'LOAD', "#!lua name=counts\nredis.register_function('readtwice', function() redis.call('GET','missing'); return redis.call('GET','missing') end)"],
        ['FCALL', 'readtwice', '0'],
        ['MULTI'], ['GET', 'missing'], ['PING'], ['EXEC'],
        ['MULTI'], ['GET'], ['GET', 'ignored'], ['PING'], ['EXEC'], ['EXEC'], ['DISCARD'],
        ['MULTI'], ['GET', 'retained'], ['NOT_A_COMMAND'], ['GET', 'ignored'], ['EXEC'],
        ['MULTI'], ['SET', 'forbidden', 'value'], ['GET', 'ignored'], ['EXEC'],
        ['MULTI'], ['MULTI'], ['GET', 'missing'], ['DISCARD'],
        ['LPUSH', 'list', 'value'], ['GET', 'list'],
        ['BLPOP', 'empty', '0.001'],
        ['MULTI'], ['GET', 'list'], ['EVAL', "return redis.call('GET','missing')", '0'], ['EXEC'],
        ['MULTI'], ['ACL', 'SETUSER', 'reader', '-get'], ['GET', 'missing'],
        ['ACL', 'SETUSER', 'reader', '+get'], ['EXEC'],
        ['WATCH', 'list'], ['DEL', 'list'], ['MULTI'], ['GET', 'ignored'], ['EXEC'],
        ['WATCH', 'lua-watch', 'other-watch'], ['SET', 'denied', 'v'],
        ['EVAL', "redis.call('LPUSH','lua-watch','v'); return redis.pcall('SET','denied','v')", '0'], ['UNWATCH'],
        ['WATCH', 'missing'], ['LPUSH', 'missing', 'value'], ['SET', 'denied', 'v'],
        ['MULTI'], ['SET', 'denied', 'v'], ['DISCARD'], ['SET', 'denied', 'v'],
        ['WATCH', 'missing'], ['DEL', 'missing'], ['UNWATCH'], ['SET', 'denied', 'v'],
        ['WATCH', 'list'], ['LPUSH', 'list', 'v'], ['RESET'], ['AUTH', 'reader', ''], ['SET', 'denied', 'v'],
        ['WATCH', 'list', 'absent-watch'], ['SET', 'denied', 'v'], ['FLUSHDB'], ['SET', 'denied', 'v'], ['MULTI'], ['EXEC'],
        ['SET', 'denied', 'v'],
        ['WATCH', 'history'], ['LPUSH', 'history', 'v'], ['FLUSHALL'], ['SET', 'denied', 'v'], ['UNWATCH'],
        ['LPUSH', 'history', 'v'], ['WATCH', 'history'], ['FLUSHALL'], ['LPUSH', 'history', 'v'], ['SET', 'denied', 'v'],
        ['RESET'], ['PING'], ['AUTH', 'reader', ''],
        ['EVAL', "redis.pcall('SET','denied','v'); return redis.pcall('SET','denied','v')", '0'],
        ['ACL', 'SETUSER', 'reader', 'resetkeys', '~allowed:*'], ['GET', 'forbidden'],
        ['EVAL', "return redis.pcall('GET','forbidden')", '0'],
        ['SORT', 'allowed:list', 'BY', 'forbidden:*'],
        ['EVAL', "return redis.pcall('SORT','allowed:list','GET','forbidden:*')", '0'],
        ['ACL', 'DRYRUN', 'reader', 'GET', 'forbidden'],
        ['EVAL', "return redis.acl_check_cmd('GET','forbidden')", '0'],
        ['ACL', 'SETUSER', 'reader', 'resetkeys', '~*'],
        ['HELLO', '3', 'AUTH', 'missing', 'secret'], ['HELLO', '3'], ['AUTH', 'missing', 'secret'],
        ['SET', 'denied', 'v'], ['HELLO', '2'],
        ['AUTH', 'internal connection', 'secret'], ['AUTH', 'secret'],
        ['HELLO', '2', 'AUTH', 'internal connection', 'secret'], ['aUtH', 'missing', 'secret'],
    ]
    clients = []
    port = free_port()
    with tempfile.TemporaryDirectory(prefix='client-counter-', dir=ROOT / '.local') as work:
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
            admin = clients[0]
            admin.cmd('ACL', 'SETUSER', 'reader', 'on', 'nopass', '+@all', '-set', '~*')
            caller = Client(port)
            clients.append(caller)
            client_id = caller.cmd('CLIENT', 'ID')
            caller.cmd('AUTH', 'reader', '')
            def client_info():
                info = admin.cmd('CLIENT', 'LIST', 'ID', str(client_id)).strip()
                return dict(field.split(b'=', 1) for field in info.split())
            initial = int(client_info()[b'tot-cmds'])
            steps = []
            for command in commands:
                admin.cmd('ACL', 'LOG', 'RESET')
                blocked_command = None
                blocked_argument_bytes = None
                if command[0] == 'BLPOP':
                    # Hold the native connection blocked until its metadata has
                    # been observed; avoid timing-dependent sleep assertions.
                    caller.socket.sendall(frame(*command[:-1], '0'))
                    blocked_info = {}
                    def is_blocked():
                        blocked_info.update(client_info())
                        return b'b' in blocked_info[b'flags']
                    eventually(is_blocked)
                    blocked_command = blocked_info[b'cmd'].decode()
                    # Native uses timeout 0 to keep observation deterministic;
                    # normalize its byte count to the fixture's short timeout.
                    blocked_argument_bytes = int(blocked_info[b'argv-mem']) + len(command[-1]) - 1
                    assert admin.cmd('CLIENT', 'UNBLOCK', str(client_id), 'TIMEOUT') == 1
                    result = caller.read()
                else:
                    result = caller.cmd(*command)
                audits = []
                audit_flags = []
                audit_watches = []
                audit_fields = []
                audit_records = []
                for row in admin.cmd('ACL', 'LOG'):
                    row = dict(zip(row[::2], row[1::2]))
                    info = dict(field.split(b'=', 1) for field in row[b'client-info'].split())
                    audits.append(int(info[b'tot-cmds']))
                    audit_flags.append(info[b'flags'].decode())
                    audit_watches.append(int(info[b'watch']))
                    audit_fields.append([key.decode() for key in info])
                    stable = ['name', 'flags', 'db', 'sub', 'psub', 'ssub', 'multi', 'watch',
                              'argv-mem', 'multi-mem', 'events', 'cmd', 'user', 'redir', 'resp',
                              'lib-name', 'lib-ver', 'io-thread', 'tot-cmds']
                    audit_records.append({
                        'fields': [key.decode() for key in row],
                        'count': row[b'count'], 'entry-id': row[b'entry-id'],
                        'bulk': {key: row[key.encode()].hex() for key in ['reason', 'context', 'object', 'username']},
                        'client': {key: info[key.encode()].hex() for key in stable},
                    })
                info = client_info()
                steps.append({'command': command, 'count': int(info[b'tot-cmds']), 'audit_counts': audits, 'audit_flags': audit_flags, 'audit_watches': audit_watches, 'audit_fields': audit_fields, 'audit_records': audit_records,
                              'last_command': info[b'cmd'].decode(),
                              'blocked_command': blocked_command,
                              'argument_bytes': int(info[b'argv-mem']),
                              'blocked_argument_bytes': blocked_argument_bytes,
                              'queued': result == b'QUEUED', 'multi': int(info[b'multi']), 'multi_memory': int(info[b'multi-mem'])})
        finally:
            for client in clients:
                client.close()
            process.terminate()
            process.wait(timeout=10)
    target = ROOT / 'crates/cache-core/src/server/client_state/command-counter-fixtures.json'
    target.write_text(json.dumps({'redis_version': '8.2.11', 'initial': initial, 'steps': steps}, indent=2) + '\n')
    print(json.dumps(steps, indent=2))


if __name__ == '__main__':
    main()
