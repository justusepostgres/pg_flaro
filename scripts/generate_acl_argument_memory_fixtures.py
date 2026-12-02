#!/usr/bin/env python3
"""Capture native client argument accounting for ACL denials and EXEC."""
import json
from pathlib import Path
import subprocess
import tempfile
from integration import Client, free_port, frame
from cluster_integration import ROOT, eventually


def main():
    binary=ROOT/'.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary),'--version'],text=True)
    port=free_port(); clients=[]; cases=[]
    configurations=[
        ('ordinary',[],[b'GET',b'forbidden\0\xff'],False),
        ('queued_denial',[[b'GET',b'allowed:key']],[b'SET',b'allowed:key',b'x'*100],False),
        ('exec_auth',[[b'AUTH',b'missing',b'password'],[b'GET',b'allowed:key']],None,True),
        ('exec_lua',[[b'EVAL',b"return redis.pcall('GET','forbidden')",b'0'],[b'GET',b'allowed:key']],None,True),
    ]
    with tempfile.TemporaryDirectory(prefix='acl-argument-fixtures-',dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process=subprocess.Popen([str(binary),'--bind','127.0.0.1','--port',str(port),'--save','','--appendonly','no'],stdout=log,stderr=log)
        try:
            def ready():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(ready); admin=clients[0]
            admin.cmd('ACL','SETUSER','reader','on','nopass','+get','+eval','+multi','+exec','~allowed:*')
            for name,queue,denial,execute in configurations:
                caller=Client(port);clients.append(caller);caller.cmd('AUTH','reader','')
                admin.cmd('ACL','LOG','RESET')
                if queue:
                    caller.cmd('MULTI')
                    for command in queue: assert caller.cmd(*command)==b'QUEUED'
                if execute:
                    # The audit record is our oracle; failed AUTH inside EXEC can
                    # produce an incomplete array, so do not wait for its reply.
                    caller.socket.sendall(frame('EXEC'))
                    eventually(lambda: bool(admin.cmd('ACL', 'LOG', 1)))
                else: caller.cmd(*denial)
                record=admin.cmd('ACL','LOG',1)[0]; record=dict(zip(record[::2],record[1::2]))
                info=dict(field.split(b'=',1) for field in record[b'client-info'].split(b' '))
                cases.append(dict(name=name,queue=[[arg.hex() for arg in command] for command in queue],denial=None if denial is None else [arg.hex() for arg in denial],execute=execute,expected={key:info[key.encode()].decode() for key in ['cmd','multi','argv-mem','multi-mem']}))
                caller.close()
        finally:
            for client in clients: client.close()
            process.terminate();process.wait(timeout=10)
    (ROOT/'crates/cache-core/src/server/transaction/acl-argument-memory-fixtures.json').write_text(json.dumps(dict(redis_version='8.2.11',pointer_bytes=8,cases=cases),indent=2)+'\n')
    print(json.dumps(cases,indent=2))


if __name__=='__main__':main()
