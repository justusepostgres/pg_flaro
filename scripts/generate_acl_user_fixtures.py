#!/usr/bin/env python3
"""Capture native ACL user/password updates, authentication and selectors."""
import hashlib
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
    digest = lambda password: hashlib.sha256(password).hexdigest().encode()
    baseline = [b'on', b'>seed', b'+get', b'~seed*']
    singles = [b'', b'on', b'off', b'ON\0suffix', b'nopass', b'resetpass', b'reset',
               b'sanitize-payload', b'skip-sanitize-payload', b'>', b'>seed', b'>new',
               b'>a\0b', b'>\xff', b'<seed', b'<missing', b'<', b'#'+digest(b'new'),
               b'!'+digest(b'seed'), b'!'+digest(b'missing'), b'#', b'!', b'#'+b'0'*63,
               b'#'+b'0'*65, b'#'+digest(b'new').upper(), b'#'+b'g'*64,
               b'#'+digest(b'new')+b'\0', b'clearselectors']
    groups = [[], *[[rule] for rule in singles],
              [b'>new', b'>seed', b'>new'], [b'nopass', b'>new'], [b'>new', b'nopass'],
              [b'nopass', b'<seed'], [b'>new', b'<seed'], [b'<seed', b'>seed'],
              [b'resetpass', b'>'+b'\xff'], [b'off', b'nopass'], [b'off', b'>new', b'on'],
              [b'skip-sanitize-payload', b'reset'], [b'>new', b'#bad'],
              [b'off', b'<missing'], [b'reset', b'on', b'nopass', b'+@all', b'~*'],
              [b'(+set ~a*)'], [b'(+get', b'~a*)'], [b'(', b'+mget', b'~a*', b'~b*', b')'],
              [b'(+get ~a*)', b'(+set ~b*)'], [b'(+get ~a*)', b'clearselectors'],
              [b'(+get ~a*)', b'reset'], [b'()'], [b'( )'], [b'(+get "~a*")'],
              [b"(+get '~a*')"], [b'(+get "~a\\x00b")'], [b'(+get "unterminated)'],
              [b'(+get'], [b'>new', b'(+get'], [b'(on +get ~*)'],
              [b'(+get\n~a*)'], [b'(+get\r~a*)'], [b'(+get\t~a*)'],
              [b'(+get\v~a*)'], [b'(+get\f~a*)'], [b'(+get\0 ~*)'], [b'(+get', b'~a*\0ignored', b')']]
    passwords = [b'', b'seed', b'new', b'missing', b'a', b'a\0b', b'\xff']
    commands = [[b'GET', b'seed1'], [b'GET', b'abc'], [b'SET', b'abc', b'v'],
                [b'GET', b'bcd'], [b'SET', b'bcd', b'v'], [b'MGET', b'abc', b'bcd'],
                [b'PING'], [b'AUTH', b'default', b'x']]
    cases = []; port = free_port()
    with tempfile.TemporaryDirectory(prefix='acl-user-fixtures-', dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        clients = []
        try:
            def connect():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(connect); clients.append(Client(port))
            admin, auth = clients
            def wire(client, *args):
                client.socket.sendall(frame(*args)); return read_frame(client.file)
            for rules in groups:
                assert wire(admin, 'ACL', 'SETUSER', 'probe', 'reset', *baseline) == b'+OK\r\n'
                result = wire(admin, 'ACL', 'SETUSER', 'probe', *rules)
                error = None
                if result != b'+OK\r\n':
                    error = ('UnmatchedSelector' if b'Unmatched parenthesis' in result else
                             'InvalidHash' if b'password hash must be exactly' in result else
                             'MissingPassword' if b'password you are trying to remove' in result else 'Selector')
                fields = admin.cmd('ACL', 'GETUSER', 'probe')
                fields = dict(zip(fields[::2], fields[1::2]))
                authentications = []
                for password in passwords:
                    reply = wire(auth, 'AUTH', 'probe', password)
                    assert reply == b'+OK\r\n' or reply.startswith(b'-WRONGPASS'), reply
                    authentications.append(dict(password=password.hex(), allowed=reply == b'+OK\r\n'))
                    assert wire(auth, 'AUTH', 'default', 'anything') == b'+OK\r\n'
                checks = []
                for args in commands:
                    reply = wire(admin, 'ACL', 'DRYRUN', 'probe', *args)
                    assert reply == b'+OK\r\n' or b'no permissions' in reply, reply
                    checks.append(dict(args=[arg.hex() for arg in args], allowed=reply == b'+OK\r\n'))
                list_line = next(line for line in admin.cmd('ACL','LIST') if line.startswith(b'user probe '))
                cases.append(dict(setuser_wire=result.hex(), list_line=list_line.hex(), rules=[rule.hex() for rule in rules], error=error, getuser_wire=wire(admin,'ACL','GETUSER','probe').hex(),
                    flags=[flag.decode() for flag in fields[b'flags']],
                    passwords=[password.decode() for password in fields[b'passwords']],
                    selectors=len(fields[b'selectors']), authentications=authentications, checks=checks))
        finally:
            for client in clients: client.close()
            process.terminate(); process.wait(timeout=10)
    target = ROOT/'crates/cache-core/src/acl/user-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11', baseline=[rule.hex() for rule in baseline], cases=cases), indent=2)+'\n')
    print(f'Captured {len(cases)} user updates, {len(cases)*len(passwords)} authentications and {len(cases)*len(commands)} permission decisions')


if __name__ == '__main__': main()
