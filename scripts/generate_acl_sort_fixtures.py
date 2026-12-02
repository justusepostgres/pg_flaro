#!/usr/bin/env python3
"""Capture SORT's indirect-key ACL execution checks, separate from ACL probes."""
import json
from pathlib import Path
import subprocess
import tempfile
from cluster_integration import ROOT, eventually
from integration import Client, frame, free_port
from generate_function_input_fixtures import read_frame

SOURCE = 'return redis.pcall(unpack(ARGV))'

def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    policies = [[b'~source',b'~dest'], [b'~*'], [b'%R~*'], [b'%RW~*'],
                [b'%W~*',b'%R~source'], [b'%R~*',b'%W~dest'],
                [b'~source', b'~dest', b'(+get ~*)'],
                [b'%R~*',b'(+sort +sort_ro ~source ~dest)'],
                [b'(+sort +sort_ro %R~* %W~dest)'],
                [b'%R~**',b'%W~dest']]
    options = [[], [b'BY',b'nosort'], [b'BY',b'w:*'], [b'BY',b'w:*',b'BY',b'nosort'],
               [b'BY',b'nosort',b'BY',b'w:*'], [b'GET',b'#'], [b'GET',b'constant'],
               [b'GET',b'w:*'], [b'GET',b'h:*->field'], [b'BY',b'w:\0*'],
               [b'GET\0suffix',b'#'], [b'GET',b'#\0suffix'],
               [b'GET',b'#',b'LIMIT',b'bad',b'1'], [b'LIMIT',b'bad',b'1',b'GET',b'#'],
               [b'bad',b'GET',b'#'], [b'GET'], [b'BY'],
               [b'STORE',b'dest',b'GET',b'#'], [b'BY',b'w:*',b'STORE',b'dest'],
               [b'GET',b'#',b'BY',b'w:*'], [b'BY',b'w:*',b'GET',b'#']]
    cases = []; port = free_port()
    with tempfile.TemporaryDirectory(prefix='acl-sort-fixtures-', dir=ROOT / '.local') as work:
        with (Path(work) / 'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        clients = []
        try:
            def connect():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(connect); clients.append(Client(port)); admin, client = clients
            def wire(c, *args):
                c.socket.sendall(frame(*args)); return read_frame(c.file)
            for rules in policies:
                rules = [b'on',b'nopass',b'+sort',b'+sort_ro',b'+eval'] + rules
                assert wire(admin,'ACL','SETUSER','probe','reset',*rules) == b'+OK\r\n'
                assert wire(client,'AUTH','probe','') == b'+OK\r\n'
                for name in [b'SORT', b'SORT_RO']:
                    for opts in options:
                        args = [name,b'source'] + opts
                        for mode in ['direct','lua','probe']:
                            wire(admin,'FLUSHDB'); wire(admin,'RPUSH','source','2','1'); wire(admin,'SET','dest','unchanged')
                            wire(admin,'MSET','w:1','5','w:2','3'); wire(admin,'HSET','h:1','field','hello')
                            if mode == 'direct': result = wire(client,*args)
                            elif mode == 'lua': result = wire(client,'EVAL',SOURCE,0,*args)
                            else: result = wire(client,'EVAL','return redis.acl_check_cmd(unpack(ARGV))',0,*args)
                            kind = wire(admin,'TYPE','dest')
                            destination = kind + (wire(admin,'LRANGE','dest',0,-1) if kind == b'+list\r\n' else wire(admin,'GET','dest'))
                            cases.append(dict(rules=[r.hex() for r in rules], args=[a.hex() for a in args], mode=mode, wire=result.hex(), destination=destination.hex()))
        finally:
            for c in clients: c.close()
            process.terminate(); process.wait(timeout=5)
    output = ROOT / 'crates/cache-core/src/engine/scripting/acl-sort-fixtures.json'
    output.write_text(json.dumps(dict(redis_version='8.2.11',cases=cases),indent=2)+'\n')
    print(f'Wrote {len(cases)} SORT ACL cases')

if __name__ == '__main__': main()
