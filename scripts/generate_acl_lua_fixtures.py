#!/usr/bin/env python3
"""Capture restricted-user Lua command calls and permission probes from Redis."""
import json
from pathlib import Path
import subprocess
import tempfile
from cluster_integration import ROOT, eventually
from integration import Client, frame, free_port
from generate_function_input_fixtures import read_frame


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    policies = [[], [b'+get', b'~a*'], [b'+get', b'+set', b'%R~a*', b'%W~b*'],
                [b'(+get ~a*)', b'(+set ~b*)'], [b'+mget', b'~a*', b'(+mget ~b*)'],
                [b'+@all', b'~*']]
    scripts = ["return redis.acl_check_cmd('GET','abc')",
               "return redis.acl_check_cmd('SET','abc','v')",
               "return redis.acl_check_cmd('SET','bcd','v')",
               "return redis.acl_check_cmd('MGET','abc','bcd')",
               "return redis.pcall('GET','abc').err",
               "return redis.pcall('SET','abc','v').err",
               "return redis.pcall('SET','bcd','v').err",
               "return redis.pcall('MGET','abc','bcd').err",
               "return redis.pcall('CLIENT','ID').err",
               "return redis.pcall('SET','abc','v','GET').err",
               "local ok,e=pcall(function() return redis.call('SET','abc','v') end); return ok",
               "return redis.acl_check_cmd('AUTH','default','anything')"]
    cases = []
    port = free_port()
    with tempfile.TemporaryDirectory(prefix='acl-lua-fixtures-', dir=ROOT / '.local') as work:
        with (Path(work) / 'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        clients = []
        try:
            def connect():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(connect)
            clients.append(Client(port))
            admin, client = clients
            def wire(c, *args):
                c.socket.sendall(frame(*args)); return read_frame(c.file)
            for rules in policies:
                base = [b'on', b'nopass', b'+eval', b'+eval_ro', b'+fcall', b'+fcall_ro']
                assert wire(admin, 'ACL', 'SETUSER', 'probe', 'reset', *base, *rules) == b'+OK\r\n'
                assert wire(client, 'AUTH', 'probe', '') == b'+OK\r\n'
                for script in scripts:
                    for readonly in [False, True]:
                        for function in [False, True]:
                            assert wire(admin, 'FLUSHDB') == b'+OK\r\n'
                            assert wire(admin, 'SET', 'abc', 'value') == b'+OK\r\n'
                            assert wire(admin, 'SET', 'bcd', 'value') == b'+OK\r\n'
                            if function:
                                source = "#!lua name=aclprobe\nredis.register_function('probe',function(keys,args) " + script + ' end)'
                                if readonly:
                                    source = "#!lua name=aclprobe\nredis.register_function{function_name='probe',flags={'no-writes'},callback=function(keys,args) " + script + ' end}'
                                loaded = wire(admin, 'FUNCTION', 'LOAD', 'REPLACE', source)
                                assert not loaded.startswith(b'-'), loaded
                                result = wire(client, 'FCALL_RO' if readonly else 'FCALL', 'probe', 0)
                            else:
                                result = wire(client, 'EVAL_RO' if readonly else 'EVAL', script, 0)
                            cases.append(dict(rules=[r.hex() for r in base + rules], script=script, readonly=readonly, function=function, wire=result.hex()))
        finally:
            for c in clients: c.close()
            process.terminate(); process.wait(timeout=5)
    output = ROOT / 'crates/cache-core/src/engine/scripting/acl-policy-fixtures.json'
    output.write_text(json.dumps(dict(redis_version='8.2.11', cases=cases), indent=2) + '\n')
    print(f'Wrote {len(cases)} restricted-user Lua cases')


if __name__ == '__main__': main()
