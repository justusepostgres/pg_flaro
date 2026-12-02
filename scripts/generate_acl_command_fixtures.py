#!/usr/bin/env python3
"""Capture native ACL command catalog, ordered updates and DRYRUN decisions."""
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
    patterns = [b'+get', b'-get', b'+GET', b'+get\0suffix', b'+@read', b'-@write', b'+@connection', b'+@slow', b'-@fast', b'+@all', b'-@all', b'allcommands', b'nocommands', b'ALLCOMMANDS\0suffix', b'+client', b'-client', b'+client|id', b'-client|id', b'+get|abc', b'+GET|ABC', b'+get|a\0suffix', b'+select|0', b'-get|abc', b'+client|missing', b'+client|id|extra', b'+get|', b'+missing', b'-missing', b'+@missing', b'+', b'-', b'+@', b'+\xff', b'+get|\xff']
    rules = [[]] + [[rule] for rule in patterns]
    rules += [[b'+@all', rule] for rule in patterns]
    rules += [[b'+get|abc', b'-get'], [b'+get|abc', b'+@read', b'-get'],
              [b'+client', b'-client|id'], [b'+client|id', b'-client'],
              [b'-@all', b'+@read', b'-get', b'+get|abc'],
              [b'+@all', b'-@read', b'+get'], [b'+@read', b'-@all', b'+set'],
              [b'+get', b'+missing'], [b'+get|abc', b'+get|def']]
    commands = [[b'GET', key] for key in (b'abc', b'ABC', b'def', b'a', b'a\0tail', b'\xff')]
    commands += [[b'SET', b'abc', b'v'], [b'APPEND', b'abc', b'v'], [b'DEL', b'abc'],
                 [b'HGET', b'h', b'f'], [b'HSET', b'h', b'f', b'v'],
                 [b'CLIENT', b'ID'], [b'client', b'getname'], [b'CLIENT', b'SETNAME', b'n'],
                 [b'CLIENT', b'REPLY', b'OFF'], [b'CLIENT', b'UNBLOCK', b'99'],
                 [b'AUTH', b'default', b'x'], [b'HELLO', b'2'], [b'PING'], [b'QUIT'], [b'RESET'],
                 [b'SELECT', b'0'], [b'SELECT', b'1'], [b'FLUSHDB'], [b'KEYS', b'*'],
                 [b'EVAL', b'return 1', b'0'], [b'EVAL_RO', b'return 1', b'0'],
                 [b'FCALL', b'f', b'0'], [b'FUNCTION', b'LIST'], [b'ACL', b'WHOAMI'],
                 [b'CLUSTER', b'INFO'], [b'COMMAND', b'INFO', b'GET']]
    port = free_port(); cases = []; catalog = {}; selectors = []
    with tempfile.TemporaryDirectory(prefix='acl-command-fixtures-', dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        clients = []
        try:
            def connect():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(connect); client = clients[0]
            categories = [name.decode() for name in client.cmd('ACL', 'CAT')]
            def collect(rows):
                for row in rows:
                    catalog[row[0].decode()] = dict(categories=[c.decode().removeprefix('@') for c in row[6]], no_auth=b'no_auth' in row[2])
                    collect(row[9])
            collect(client.cmd('COMMAND'))
            def wire(*args):
                client.socket.sendall(frame(*args)); return read_frame(client.file)
            for modifiers in rules:
                assert wire('ACL', 'SETUSER', 'probe', 'reset', 'on', 'nopass', '~*', '+ping') == b'+OK\r\n'
                result = wire('ACL', 'SETUSER', 'probe', *modifiers)
                outcome = result
                error = None if result == b'+OK\r\n' else ('FirstArgOfSubcommand' if b'first-arg of a subcommand' in result else 'Unknown' if b'Unknown command or category' in result else 'Syntax')
                checks = []
                for args in commands:
                    result = wire('ACL', 'DRYRUN', 'probe', *args)
                    assert result == b'+OK\r\n' or b'no permissions to run' in result, (args, result)
                    checks.append(dict(args=[arg.hex() for arg in args], allowed=result == b'+OK\r\n'))
                fields = client.cmd('ACL','GETUSER','probe')
                fields = dict(zip(fields[::2],fields[1::2]))
                cases.append(dict(setuser_wire=outcome.hex(), rules=[rule.hex() for rule in modifiers], error=error, checks=checks, description=fields[b'commands'].hex()))
            policies = [
                ([b'+get', b'~a*'], [[b'+get', b'~b*']]),
                ([b'+mget', b'~a*'], [[b'+mget', b'~b*']]),
                ([b'+mget', b'~a*'], [[b'+mget', b'~a*', b'~b*']]),
                ([b'+get'], [[b'+set', b'~a*']]),
                ([b'+set', b'%R~a*'], [[b'+set', b'%W~a*']]),
                ([b'+set', b'%R~a*', b'%W~a*'], []),
                ([b'+@all', b'%R~a*'], [[b'+@all', b'%W~b*']]),
                ([], [[b'+@read', b'~*'], [b'+@write', b'~a*']]),
            ]
            selector_commands = [[b'GET', b'abc'], [b'GET', b'bcd'], [b'SET', b'abc', b'v'],
                [b'SET', b'abc', b'v', b'GET'], [b'MGET', b'abc', b'bcd'],
                [b'RENAME', b'abc', b'bcd'], [b'PING'], [b'AUTH', b'default', b'x']]
            for root, extra in policies:
                groups = [b'(' + b' '.join(group) + b')' for group in extra]
                assert wire('ACL', 'SETUSER', 'probe', 'reset', 'on', 'nopass', *root, *groups) == b'+OK\r\n'
                checks = []
                for args in selector_commands:
                    result = wire('ACL', 'DRYRUN', 'probe', *args)
                    assert result == b'+OK\r\n' or b'no permissions' in result, (args, result)
                    checks.append(dict(args=[arg.hex() for arg in args], allowed=result == b'+OK\r\n'))
                selectors.append(dict(groups=[[rule.hex() for rule in group] for group in [root, *extra]], checks=checks))
        finally:
            for client in clients: client.close()
            process.terminate(); process.wait(timeout=10)
    base = ROOT/'crates/cache-core/src/acl'
    (base/'command-catalog.json').write_text(json.dumps(dict(categories=categories, commands=catalog), sort_keys=True, separators=(',', ':'))+'\n')
    (base/'command-fixtures.json').write_text(json.dumps(dict(redis_version='8.2.11', cases=cases), indent=2)+'\n')
    (base/'selector-fixtures.json').write_text(json.dumps(dict(redis_version='8.2.11', cases=selectors), indent=2)+'\n')
    print(f'Captured {len(selectors)} selector policies')
    print(f'Captured {len(catalog)} commands, {len(cases)} updates and {sum(len(case["checks"]) for case in cases)} permission decisions')


if __name__ == '__main__': main()
