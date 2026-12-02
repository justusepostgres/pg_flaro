#!/usr/bin/env python3
"""Capture verbose ACL DRYRUN decisions, including selector/key error ordering."""
import json
from pathlib import Path
import subprocess
import tempfile
from cluster_integration import ROOT, eventually
from integration import Client, frame, free_port
from generate_function_input_fixtures import read_frame


def main():
    binary = ROOT/'.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary),'--version'],text=True)
    policies = [[],[b'+get',b'~a*'],[b'+mget',b'~a*',b'(+mget ~b*)'],
                [b'+rename',b'%R~a*',b'%W~b*'],[b'+@all',b'~*'],
                [b'+sort',b'~a*'],[b'off',b'+get',b'~a*']]
    commands = [[b'GET',b'abc'],[b'GET',b'bcd'],[b'GET',b'bad\0\xff'],
                [b'SET',b'abc',b'v'],[b'MGET',b'abc',b'bcd'],[b'MGET',b'bcd',b'abc'],
                [b'RENAME',b'abc',b'bcd'],[b'RENAME',b'bcd',b'abc'],
                [b'SORT',b'abc',b'GET',b'#'],[b'SORT',b'abc',b'bad'],
                [b'AUTH',b'foo',b'bar'],[b'ACL',b'WHOAMI'],[b'ACL'],[b'ACL',b'missing'],
                [b'GET'],[b'GET',b'a',b'b'],[b'missing'],[b'missing\0suffix'],
                [b'GET\0',b'abc'],[b'FUNCTION',b'HELP']]
    cases=[]; port=free_port(); clients=[]
    with tempfile.TemporaryDirectory(prefix='acl-dryrun-',dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process=subprocess.Popen([str(binary),'--bind','127.0.0.1','--port',str(port),'--save','','--appendonly','no'],stdout=log,stderr=log)
        try:
            def ready():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(ready); client=clients[0]
            def wire(*args): client.socket.sendall(frame(*args)); return read_frame(client.file)
            for rules in policies:
                rules=[b'on',b'nopass']+rules
                assert wire('ACL','SETUSER','probe','reset',*rules)==b'+OK\r\n'
                for command in commands:
                    for user in [b'probe',b'missing\0\r\nuser']:
                        args=[b'ACL',b'DRYRUN',user]+command
                        cases.append(dict(rules=[v.hex() for v in rules],args=[v.hex() for v in args],wire=wire(*args).hex()))
        finally:
            for client in clients: client.close()
            process.terminate(); process.wait(timeout=5)
    (ROOT/'crates/cache-core/src/acl/dryrun-fixtures.json').write_text(json.dumps(dict(redis_version='8.2.11',cases=cases),indent=2)+'\n')
    print(f'Wrote {len(cases)} native DRYRUN decisions')

if __name__=='__main__': main()
