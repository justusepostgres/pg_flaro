#!/usr/bin/env python3
"""Compare live ACL inspection commands and discovery with native Redis."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import redis
from cluster_integration import ROOT, Shard, eventually
from integration import Client, free_port


def main():
    parser = argparse.ArgumentParser(); parser.add_argument('--protocol', type=int, choices=[2,3], default=2); parser.add_argument('--journal', action='store_true'); options = parser.parse_args()
    bindir = Path(subprocess.check_output([os.environ.get('PGRX_PG_CONFIG_PATH','pg_config'),'--bindir'],text=True).strip())
    artifact = ROOT/'target'/os.environ.get('PG_FLARO_PROFILE','debug')/('libpg_flaro.dylib' if os.uname().sysname=='Darwin' else 'libpg_flaro.so')
    work = Path(tempfile.mkdtemp(prefix='acl-inspection-',dir=ROOT/'.local')); (work/'lib').mkdir(); shutil.copy2(artifact,work/'lib'/('pg_flaro'+artifact.suffix))
    shard = None; process = None; clients = []
    try:
        node = dict(id='1'*40,host='127.0.0.1',port=free_port(),slots=[[0,16383]])
        shard = Shard(work,0,[node],bindir,options.journal,cluster_mode=False)
        port = free_port(); binary = ROOT/'.local/redis-8.2.11/src/redis-server'
        assert 'v=8.2.11 ' in subprocess.check_output([str(binary),'--version'],text=True)
        with (work/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary),'--bind','127.0.0.1','--port',str(port),'--save','','--appendonly','no'],stdout=log,stderr=log)
        actual = redis.Redis(port=shard.port,protocol=options.protocol); native = redis.Redis(port=port,protocol=options.protocol); clients = [actual,native]
        def ready():
            try: return native.ping()
            except redis.ConnectionError: return False
        eventually(ready)
        def call(client,args):
            try: return client.execute_command(*args)
            except redis.ResponseError as error: return ('error',str(error))
        cases = [('ACL',),('ACL','WHOAMI'),('ACL','USERS'),('ACL','CAT'),
                 ('ACL','WHOAMI','extra'),('ACL','USERS','extra'),('ACL','missing'),
                 ('ACL','CAT','missing'),('ACL','CAT','missing\r\ncategory'),
                 ('ACL','CAT','x'*140),('ACL','CAT','slow','extra'),
                 ('ACL','cat','slow','extra'),
                 ('EVAL',"return redis.pcall('ACL','WHOAMI')",0),
                 ('EVAL',"return redis.pcall('ACL','CAT')",0),
                 ('EVAL',"return redis.pcall('ACL','GENPASS')",0),
                 ('ACL','GENPASS','1','extra'),('ACL','genpass','1','extra')]
        for sub in ['HELP','LOAD','SAVE']:
            cases.extend([('ACL',sub),('acl',sub.lower()),('ACL',sub,'extra'),
                ('EVAL',f"return redis.pcall('ACL','{sub}')",0),
                ('EVAL_RO',f"return redis.pcall('ACL','{sub}')",0)])
        cases.extend(('ACL','GENPASS',value) for value in [b'0',b'-1',b'4097',b'+1',b'01',b'1.0',b' 1',b'1 ',b'1\0',b'',b'9223372036854775808',b'-9223372036854775809'])
        cases.extend([('ACL','LIST'),('ACL','LIST','extra'),('EVAL',"return redis.pcall('ACL','LIST')",0),('ACL','GETUSER','default'),('ACL','GETUSER','missing'),('ACL','GETUSER'),('ACL','GETUSER','default','extra'),('EVAL',"return redis.pcall('ACL','GETUSER','default')",0),('ACL','DRYRUN'),('ACL','DRYRUN','default'),
                      ('ACL','DRYRUN','missing','GET'),('ACL','DRYRUN','default','GET'),
                      ('ACL','DRYRUN','default','missing'),('ACL','DRYRUN','default','ACL','missing'),
                      ('ACL','DRYRUN','default','SET','key','value'),
                      ('EVAL',"return redis.pcall('ACL','DRYRUN','default','GET','key')",0)])
        for args in cases:
            assert call(actual,args) == call(native,args), (args,call(actual,args),call(native,args))
        # Redis hashes SDS length but compares command names with strcasecmp;
        # known-name + NUL lookup can succeed only on a random bucket collision.
        # This server consistently rejects the malformed command identity.
        assert call(actual,('ACL','WHOAMI\0')) == ('error',"unknown subcommand 'WHOAMI'. Try ACL HELP.")
        assert actual.execute_command('ACL','DRYRUN','default','PGFLARO.STATS') == b'OK'
        actual.set_response_callback('COMMAND', lambda response: response)
        for bits in [None,1,2,3,4,5,7,8,9,255,256,257,4095,4096]:
            args = ('ACL','GENPASS') if bits is None else ('ACL','GENPASS',bits)
            size = ((256 if bits is None else bits)+3)//4
            for client in clients:
                password = client.execute_command(*args)
                assert isinstance(password,bytes) and len(password) == size, (bits,password)
                assert all(byte in b'0123456789abcdef' for byte in password)
        supported = set(actual.execute_command('COMMAND','LIST'))
        for category in native.execute_command('ACL','CAT'):
            for spelling in [category,category.upper(),category+b'\0suffix']:
                expected = set(native.execute_command('ACL','CAT',spelling)) & supported
                result = set(actual.execute_command('ACL','CAT',spelling))
                assert result == expected, (spelling,result ^ expected)
        for client in clients:
            client.execute_command('FUNCTION','LOAD',"#!lua name=aclhelp\nredis.register_function{function_name='aclhelp',flags={'no-writes'},callback=function()return redis.call('ACL','HELP') end}")
        for command in [('FCALL','aclhelp',0),('FCALL_RO','aclhelp',0)]:
            assert call(actual,command) == call(native,command)
        readers = []
        try:
            for client, endpoint in [(actual,shard.port),(native,port)]:
                client.execute_command('ACL','SETUSER','help_reader','on','nopass','+eval','+fcall','+acl|help','~*')
                readers.append(redis.Redis(port=endpoint,protocol=options.protocol,username='help_reader',password=''))
            commands = [('ACL','HELP'),('EVAL',"return redis.pcall('ACL','HELP')",0),('FCALL','aclhelp',0)]
            for command in commands:
                assert call(readers[0],command) == call(readers[1],command)
            for client in clients: client.execute_command('ACL','SETUSER','help_reader','-acl|help')
            # pcall exposes the stable ACL error without source-location formatting.
            for command in commands[:2]:
                assert call(readers[0],command) == call(readers[1],command)
        finally:
            for reader in readers: reader.close()
            for client in clients: client.execute_command('ACL','DELUSER','help_reader')
        for client in clients:
            pipe = client.pipeline(transaction=True)
            for sub in ['HELP','LOAD','SAVE']: pipe.execute_command('ACL',sub)
            result = pipe.execute(raise_on_error=False)
            if client is actual: actual_admin = result
            else:
                assert [str(x) if isinstance(x,Exception) else x for x in result] == [str(x) if isinstance(x,Exception) else x for x in actual_admin]
        for client in clients:
            pipeline = client.pipeline(transaction=True)
            pipeline.execute_command('AUTH','default','anything')
            pipeline.execute_command('ACL','WHOAMI')
            pipeline.execute_command('ACL','USERS')
            pipeline.execute_command('ACL','GENPASS',9)
            pipeline.execute_command('ACL','LIST')
            result = pipeline.execute()
            assert result[:3] == [True,b'default',[b'default']]
            assert len(result[3]) == 3
            assert result[4] == client.execute_command('ACL','LIST')
            client.set('dryrun-key','original')
            assert client.execute_command('ACL','DRYRUN','default','DEL','dryrun-key') == b'OK'
            assert client.get('dryrun-key') == b'original'
            pipeline = client.pipeline(transaction=True)
            pipeline.execute_command('ACL','DRYRUN','default','SET','dryrun-key','changed')
            pipeline.get('dryrun-key')
            assert pipeline.execute() == [b'OK',b'original']
        metadata = actual.execute_command('COMMAND','INFO','acl')
        assert set(command[0] for command in metadata[0][9]) == {b'acl|whoami',b'acl|users',b'acl|cat',b'acl|genpass',b'acl|dryrun',b'acl|getuser',b'acl|setuser',b'acl|deluser',b'acl|list',b'acl|help',b'acl|load',b'acl|save',b'acl|log'}
        from acl_log_compatibility import check as check_log
        check_log(shard.port, port, options.protocol)
        from client_info_compatibility import check as check_info
        check_info(shard.port, port, options.protocol)
        from client_kill_compatibility import check as check_kill
        check_kill(shard.port, port, options.protocol)
        from client_pause_compatibility import check as check_pause
        check_pause(shard.port, port, options.protocol)
        from object_compatibility import check as check_object, check_blocking
        check_object(shard.port, port, options.protocol)
        check_blocking(shard.port, port, options.protocol)
        from client_eviction_compatibility import check as check_eviction
        check_eviction(shard.port, port, options.protocol)
        for client, endpoint in [(actual, shard.port), (native, port)]:
            probe = Client(endpoint)
            try:
                probe.cmd('HELLO', options.protocol)
                probe.cmd('AUTH', 'missing', 'secret')
            finally:
                probe.close()
            record = client.acl_log(1)[0]
            assert record['reason'] == 'auth' and record['username'] == 'missing'
            assert isinstance(record['client-info'], dict if options.protocol == 2 else str)
            assert client.acl_log_reset() is True
            assert client.acl_log() == []
        print(f'PASS: redis-py ACL LOG parsing and reset (RESP{options.protocol})')
        # Audit entries and IDs are process-local; the ACL catalog is durable.
        probe = shard.client()
        try:
            probe.cmd('HELLO', options.protocol)
            probe.cmd('AUTH', 'missing', 'secret')
            assert probe.cmd('ACL', 'LOG', 1)
            assert probe.cmd('SET', 'object-restart', 'durable') == b'OK'
            payload = probe.cmd('DUMP', 'object-restart')
            assert probe.cmd('RESTORE', 'object-restart', 0, payload, 'REPLACE', 'IDLETIME', 3600) == b'OK'
            assert probe.cmd('CLIENT', 'NO-TOUCH', 'ON') == b'OK'
            assert probe.cmd('GET', 'object-restart') == b'durable'
            assert 3598 <= probe.cmd('OBJECT', 'IDLETIME', 'object-restart') <= 3610
            # A durable ACL update waits for the preceding data-write barrier.
            assert probe.cmd('ACL', 'SETUSER', 'restart_audit_reader', 'on', 'nopass', '+get', '~allowed:*') == b'OK'

        finally:
            probe.close()
        identity_before = actual.info("server")
        shard.crash_restart()
        identity_after = actual.info("server")
        assert identity_after["run_id"] != identity_before["run_id"]
        assert identity_after["process_id"] != identity_before["process_id"]
        assert identity_after["uptime_in_seconds"] < 30
        probe = shard.client()
        try:
            probe.cmd('HELLO', options.protocol)
            assert probe.cmd('ACL', 'LOG') == []
            assert probe.cmd('OBJECT', 'REFCOUNT', 'object-restart') == 1
            assert 0 <= probe.cmd('OBJECT', 'IDLETIME', 'object-restart') < 30
            assert probe.cmd('GET', 'object-restart') == b'durable'
            probe.cmd('DEL', 'object-restart')

            assert probe.cmd('ACL', 'GETUSER', 'restart_audit_reader') is not None
            probe.cmd('AUTH', 'missing', 'secret')
            record = probe.cmd('ACL', 'LOG', 1)[0]
            record = record if isinstance(record, dict) else dict(zip(record[::2], record[1::2]))
            assert record[b'entry-id'] == 0
            probe.cmd('ACL', 'DELUSER', 'restart_audit_reader')
        finally:
            probe.close()
        from client_eviction_compatibility import check_pressure
        check_pressure(shard.port, port, options.protocol)
        from client_eviction_compatibility import check_idle_timeout
        check_idle_timeout(shard.port, port, options.protocol)
        from migration_compatibility import check as check_migration_discovery
        check_migration_discovery(shard.port, port, options.protocol)
        from info_compatibility import check as check_info_report
        check_info_report(shard.port, port, options.protocol)
        print(f'PASS: durable values and volatile access metadata after PostgreSQL crash (journal={options.journal})')
        print(f'PASS: volatile ACL audit reset and durable user recovery after PostgreSQL crash (journal={options.journal})')
        print(f'PASS: native ACL inspection/error comparisons, category membership, transaction identity and command discovery (RESP{options.protocol})')
        print(f'Isolated data and logs: {work}')
    finally:
        for client in clients: client.close()
        if process: process.terminate(); process.wait(timeout=5)
        if shard: shard.stop()


if __name__ == '__main__': main()
