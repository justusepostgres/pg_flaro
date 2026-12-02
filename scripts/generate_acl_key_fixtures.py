#!/usr/bin/env python3
"""Capture ACL key-rule updates and DRYRUN decisions from pinned native Redis."""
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
    patterns = [b'~*', b'allkeys', b'ALLKEYS\0suffix', b'resetkeys', b'resetkeys\0suffix',
                b'~', b'~a*', b'~a?', b'~[a-z]*', b'~[^a]*', b'~a\\*', b'~\xff*',
                b'%R~a*', b'%W~a*', b'%RW~a*', b'%WR~a*', b'%r~a*', b'%w~a*',
                b'%R~*', b'%W~*', b'%RW~*', b'%R', b'%RW', b'%R~', b'%~x', b'%RR~x',
                b'%WW~x', b'%RX~x', b'%', b'~a b', b'~a\tb', b'~a\0b', b'~*\0suffix']
    rules = [[]] + [[rule] for rule in patterns]
    rules += [[b'~*', rule] for rule in patterns]
    rules += [[b'resetkeys', b'%R~a*', b'%W~a*'],
              [b'resetkeys', b'%R~a*', b'%W~*'],
              [b'resetkeys', b'%W~a*', b'%R~*'],
              [b'%RW~*', b'~other'], [b'~*', b'resetkeys', b'~a*'],
              [b'~a*', b'~b*', b'~a*'], [b'resetkeys', b'%R', b'%W'],
              [b'resetkeys', b'~good', b'%RR~bad']]
    commands = []
    for key in [b'', b'a', b'abc', b'a*', b'b', b'seed1', b'\xffkey', b'a\0tail']:
        commands += [[b'GET', key], [b'SET', key, b'v'], [b'SET', key, b'v', b'GET'],
                     [b'DEL', key], [b'APPEND', key, b'v'], [b'EXISTS', key]]
    commands += [[b'MGET', b'abc', b'b'], [b'MSET', b'abc', b'v', b'b', b'v'],
                 [b'RENAME', b'abc', b'b'], [b'COPY', b'abc', b'b'],
                 [b'BITOP', b'AND', b'abc', b'b', b'seed1'],
                 [b'BITFIELD', b'abc', b'GET', b'u8', b'0'],
                 [b'BITFIELD', b'abc', b'SET', b'u8', b'0', b'1'],
                 [b'LPUSH', b'abc', b'v'], [b'LPOP', b'abc'],
                 [b'ZUNIONSTORE', b'abc', b'2', b'b', b'seed1'],
                 [b'FCALL', b'f', b'1', b'abc'], [b'FCALL_RO', b'f', b'1', b'abc'],
                 [b'PING'], [b'FLUSHDB']]
    cases = []
    port = free_port()
    with tempfile.TemporaryDirectory(prefix='acl-key-fixtures-', dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        clients = []
        try:
            def connect():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(connect)
            client = clients[0]
            def wire(*args):
                client.socket.sendall(frame(*args)); return read_frame(client.file)
            for modifiers in rules:
                assert wire('ACL', 'SETUSER', 'probe', 'reset', 'on', 'nopass', '+@all', '%R~seed*') == b'+OK\r\n'
                outcome = wire('ACL', 'SETUSER', 'probe', *modifiers)
                error = None if outcome == b'+OK\r\n' else ('AlreadyAll' if b'Adding a pattern after the * pattern' in outcome else 'Syntax')
                fields = client.cmd('ACL', 'GETUSER', 'probe')
                fields = dict(zip(fields[::2], fields[1::2]))
                checks = []
                for args in commands:
                    result = wire('ACL', 'DRYRUN', 'probe', *args)
                    assert result == b'+OK\r\n' or b'no permissions to access' in result, (args, result)
                    checks.append(dict(args=[arg.hex() for arg in args], allowed=result == b'+OK\r\n'))
                cases.append(dict(setuser_wire=outcome.hex(), rules=[rule.hex() for rule in modifiers], error=error, keys=fields[b'keys'].hex(), checks=checks))
        finally:
            for client in clients: client.close()
            process.terminate(); process.wait(timeout=10)
    output = ROOT/'crates/cache-core/src/acl/key-fixtures.json'
    output.write_text(json.dumps(dict(redis_version='8.2.11', cases=cases), indent=2)+'\n')
    print(f'Captured {len(cases)} ACL updates and {sum(len(case["checks"]) for case in cases)} permission decisions')


if __name__ == '__main__': main()
