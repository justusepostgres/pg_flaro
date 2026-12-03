#!/usr/bin/env python3
"""Live ACL mutation, enforcement, revocation and atomic persistence checks."""
import argparse
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import redis
from cluster_integration import ROOT, Shard, eventually
from integration import Client, frame, free_port


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--protocol', type=int, choices=[2, 3], default=2)
    parser.add_argument('--journal', action='store_true')
    args = parser.parse_args()
    bindir = Path(subprocess.check_output([os.environ.get('PGRX_PG_CONFIG_PATH', 'pg_config'), '--bindir'], text=True).strip())
    artifact = ROOT/'target/debug'/('libpg_flaro.dylib' if os.uname().sysname == 'Darwin' else 'libpg_flaro.so')
    work = Path(tempfile.mkdtemp(prefix='acl-mutation-', dir=ROOT/'.local'))
    (work/'lib').mkdir(); shutil.copy2(artifact, work/'lib'/('pg_flaro'+artifact.suffix))
    shard = None; clients = []
    try:
        shard = Shard(work, 0, [dict(id='1'*40, host='127.0.0.1', port=free_port(), slots=[[0,16383]])], bindir, args.journal, cluster_mode=False)
        def connect(user=None, password=''):
            c = Client(shard.port); clients.append(c)
            if user: assert c.cmd('AUTH', user, password) == b'OK'
            c.cmd('HELLO', args.protocol)
            return c
        def closed(c):
            c.socket.settimeout(2)
            try: result = c.socket.recv(4096)
            except ConnectionResetError: return
            assert result == b'', ('revoked connection not closed', result)
        admin = connect()
        from acl_mutation_compatibility import check
        check(admin, args.protocol)
        assert admin.cmd('ACL','SETUSER','reader','on','>secret','+get','+ping','+eval','+multi','+exec','~allowed:*') == b'OK'
        assert admin.cmd('SET','allowed:key','yes') == b'OK'
        reader = connect('reader','secret')
        assert reader.cmd('GET','allowed:key') == b'yes'
        assert str(reader.cmd('GET','forbidden')).startswith('NOPERM')
        assert str(reader.cmd('SET','allowed:key','no')).startswith('NOPERM')
        assert str(reader.cmd('EVAL',"return redis.call('GET','forbidden')",0)).startswith('ERR ACL failure')
        library = redis.Redis(port=shard.port, protocol=args.protocol, username='reader', password='secret')
        try: assert library.get('allowed:key') == b'yes'
        finally: library.close()
        # Invalid updates are atomic, including an earlier password change.
        assert str(admin.cmd('ACL','SETUSER','reader','>new','+doesnotexist')).startswith('ERR')
        assert reader.cmd('AUTH','reader','new') != b'OK'
        assert reader.cmd('GET','allowed:key') == b'yes'
        assert admin.cmd('ACL','SETUSER','reader','off') == b'OK'
        assert reader.cmd('GET','allowed:key') == b'yes'
        assert admin.cmd('ACL','SETUSER','reader','on') == b'OK'
        # Idle and blocked clients are revoked without sending more input.
        assert admin.cmd('ACL','SETUSER','waiter','on','nopass','+@all','~*') == b'OK'
        idle = connect('waiter'); blocked = connect('waiter')
        blocked.socket.sendall(frame('BLPOP','empty',0))
        assert admin.cmd('ACL','DELUSER','waiter') == 1
        closed(idle); closed(blocked)
        # Native partial replies after self-deletion inside EXEC.
        fixtures = json.loads((ROOT/'crates/cache-core/src/server/transaction/acl-self-delete-fixtures.json').read_text())
        for case in fixtures['cases']:
            if case['protocol'] != args.protocol: continue
            assert admin.cmd('ACL','SETUSER','default','on','+@all','~*') == b'OK'
            admin.cmd('DEL','after')
            for name in ['alice','bob']:
                assert admin.cmd('ACL','SETUSER',name,'reset','on','nopass','+@all','~*') == b'OK'
            c = connect('alice')
            rules = [bytes.fromhex(x) for x in case['default_rules']]
            if rules: admin.cmd('ACL','SETUSER','default',*rules)
            assert c.cmd('MULTI') == b'OK'
            for command in case['commands']:
                assert c.cmd(*[bytes.fromhex(x) for x in command]) == b'QUEUED'
            c.socket.sendall(frame('EXEC')); c.socket.settimeout(2); output = b''
            while chunk := c.socket.recv(65536): output += chunk
            assert output.hex() == case['wire'], (case['name'], output)
            expected = None if case['after'] is None else bytes.fromhex(case['after'])
            assert admin.cmd('GET','after') == expected, case['name']
        admin.cmd('ACL','SETUSER','default','on','+@all','~*')
        # Mix all three durable components, then crash before any further write.
        source = b"#!lua name=atomic\nredis.register_function('atomic',function()return 42 end)"
        admin.cmd('MULTI')
        for command in [('ACL','SETUSER','durable','on','>persisted','+get','~atomic'), ('FUNCTION','LOAD',source), ('SET','atomic','committed')]:
            assert admin.cmd(*command) == b'QUEUED'
        assert admin.cmd('EXEC') == [b'OK', b'atomic', b'OK']
        for c in clients: c.close()
        clients.clear(); shard.crash_restart(); admin = connect()
        durable = connect('durable','persisted')
        assert durable.cmd('GET','atomic') == b'committed'
        assert admin.cmd('FCALL','atomic',0) == 42
        # Fail the ACL write after Function/data work; none may survive.
        shard.sql('ALTER TABLE cache_store.acl_catalog ADD CONSTRAINT acl_test_failure CHECK (false) NOT VALID')
        admin.cmd('MULTI')
        for command in [('SET','rejected','bad'), ('FUNCTION','LOAD',b"#!lua name=rejected\nredis.register_function('rejected',function()return 1 end)"), ('ACL','SETUSER','rejected','on','nopass')]:
            assert admin.cmd(*command) == b'QUEUED'
        try: reply = admin.cmd('EXEC')
        except (EOFError, OSError): pass
        else: raise AssertionError(('failed commit replied', reply))
        admin.close(); shard.ready(); admin = connect()
        assert admin.cmd('GET','rejected') is None
        assert admin.cmd('ACL','GETUSER','rejected') is None
        assert admin.cmd('FUNCTION','LIST','LIBRARYNAME','rejected') == []
        assert 'violates check constraint "acl_test_failure"' in shard.log.read_text()
        shard.sql('ALTER TABLE cache_store.acl_catalog DROP CONSTRAINT acl_test_failure')
        # A password-protected default user must also survive restart; HELLO
        # without AUTH and RESET may never bypass it.
        assert admin.cmd('ACL','SETUSER','default','resetpass','>rootsecret') == b'OK'
        anonymous = Client(shard.port); clients.append(anonymous)
        assert str(anonymous.cmd('PING')).startswith('NOAUTH')
        assert anonymous.cmd('AUTH','rootsecret') == b'OK'
        anonymous.cmd('HELLO',args.protocol)
        assert anonymous.cmd('RESET') == b'RESET'
        assert str(anonymous.cmd('PING')).startswith('NOAUTH')
        anonymous.cmd('HELLO',args.protocol,'AUTH','default','rootsecret')
        assert anonymous.cmd('PING') == b'PONG'
        for c in clients: c.close()
        clients.clear(); shard.stop('immediate'); shard.start(wait=False)
        def authenticated_ready():
            try:
                c = connect('default','rootsecret')
                return c.cmd('PING') == b'PONG'
            except (EOFError, OSError): return False
        eventually(authenticated_ready)
        admin = connect('default','rootsecret')
        assert admin.cmd('ACL','SETUSER','default','nopass') == b'OK'
        print(f'PASS: ACL mutation, restricted redis-py login, Lua/key permissions, revocation, native self-deletion, mixed EXEC crash recovery and SQL rollback (RESP{args.protocol}, {"journal" if args.journal else "direct"})')
        print(f'Isolated data and logs: {work}')
    finally:
        for c in clients: c.close()
        if shard: shard.stop()


if __name__ == '__main__': main()
