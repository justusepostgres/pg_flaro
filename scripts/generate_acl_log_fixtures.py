#!/usr/bin/env python3
"""Capture Redis ACL log grouping, retention, reset and argument validation."""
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
    port = free_port(); clients = []; events = []; arguments = []
    with tempfile.TemporaryDirectory(prefix='acl-log-fixtures-',dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as output:
            process = subprocess.Popen([str(binary),'--bind','127.0.0.1','--port',str(port),'--save','','--appendonly','no'],stdout=output,stderr=output)
        try:
            def ready():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(ready); admin = clients[0]; caller = Client(port); clients.append(caller)
            def snapshot():
                result = []
                for row in admin.cmd('ACL','LOG',128):
                    row = dict(zip(row[::2],row[1::2]))
                    result.append({key.decode(): value.hex() if isinstance(value,bytes) else value for key,value in row.items() if key != b'age-seconds'})
                return result
            def record(*command):
                caller.cmd(*command)
                rows = snapshot()
                events.append(dict(action='record', event=rows[0], expected=rows))
            record('AUTH','missing','private-password-never-recorded')
            record('AUTH','missing','another-private-password')
            record('auth','missing','x')
            for index in range(11): record('AUTH',f'user-{index}','x')
            record('AUTH','missing','x')  # Outside Redis's ten-entry grouping search.
            record('AUTH','user-10','x')
            admin.cmd('ACL','SETUSER','reader','on','nopass','+get','+eval','+multi','+exec','+discard','~allowed:*')
            caller.cmd('AUTH','reader','')
            record('SET','allowed:key','value')
            record('GET',b'denied\x00\xff')
            record('EVAL',"return redis.pcall('SET','allowed:key','value')",0)
            caller.cmd('MULTI'); record('SET','allowed:key','value'); caller.cmd('DISCARD')
            caller.cmd('AUTH','default','')
            for limit in [3,0,2]:
                admin.cmd('CONFIG','SET','acllog-max-len',limit)
                events.append(dict(action='limit', limit=limit, expected=snapshot()))
                record('AUTH',f'limit-{limit}','x') if limit else caller.cmd('AUTH','disabled','x')
                if not limit: events.append(dict(action='disabled',expected=snapshot()))
            admin.cmd('ACL','LOG','RESET'); events.append(dict(action='reset',expected=snapshot()))
            record('AUTH','after-reset','x')
            for args in [[],[b'0'],[b'-1'],[b'1'],[b'01'],[b'+1'],[b'bad'],[b'9223372036854775808'],[b'1\0'],[b'reset',b'extra'],[b'RESET\0ignored']]:
                admin.socket.sendall(frame('ACL','LOG',*args)); wire = read_frame(admin.file)
                # Non-empty rows include nondeterministic ages; use the record fixtures instead.
                if args and args[0] == b'1': continue
                if not args: continue
                arguments.append(dict(args=[arg.hex() for arg in args],wire=wire.hex()))
        finally:
            for client in clients: client.close()
            process.terminate(); process.wait(timeout=10)
    target = ROOT/'crates/cache-core/src/acl/log-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11',events=events,arguments=arguments),indent=2)+'\n')
    print(f'Captured {len(events)} native ACL log events and {len(arguments)} argument replies')


if __name__ == '__main__': main()
