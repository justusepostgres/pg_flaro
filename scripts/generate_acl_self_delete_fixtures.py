#!/usr/bin/env python3
"""Capture Redis self-deletion EXEC wire bytes and subsequent write side effects."""
import subprocess,tempfile,json
from pathlib import Path

from integration import Client,frame,free_port
from cluster_integration import eventually,ROOT
assert 'v=8.2.11 ' in subprocess.check_output([str(ROOT/'.local/redis-8.2.11/src/redis-server'), '--version'], text=True)
delete=[b'ACL',b'DELUSER',b'alice'];write=[b'SET',b'after',b'yes']
cases=[('delete_set',[delete,write],[]),
 ('delete_auth_set',[delete,[b'AUTH',b'bob',b''],write],[]),
 ('delete_last',[write,delete],[]),
 ('default_denies_set',[delete,write],[b'-set']),
 ('default_disabled',[delete,write],[b'off']),
 ('recreate_auth',[delete,[b'ACL',b'SETUSER',b'alice',b'on',b'nopass',b'+@all',b'~*'],[b'AUTH',b'alice',b''],write],[])]
results=[]
for protocol in [2,3]:
 for name,commands,rules in cases:
  port=free_port();clients=[]
  with tempfile.TemporaryDirectory(dir=ROOT/'.local') as work:
   log=open(Path(work)/'redis.log','wb');proc=subprocess.Popen([str(ROOT/'.local/redis-8.2.11/src/redis-server'),'--bind','127.0.0.1','--port',str(port),'--save','','--appendonly','no'],stdout=log,stderr=log)
   try:
    def connect():
     try: clients.append(Client(port));return True
     except OSError:return False
    eventually(connect);admin=clients[0]
    for user in ['alice','bob']:admin.cmd('ACL','SETUSER',user,'on','nopass','+@all','~*')
    c=Client(port);clients.append(c);c.cmd('HELLO',protocol);c.cmd('AUTH','alice','');
    if rules: admin.cmd('ACL','SETUSER','default',*rules)
    c.cmd('MULTI')
    for args in commands: assert c.cmd(*args)==b'QUEUED'
    c.socket.sendall(frame('EXEC'));data=b'';c.socket.settimeout(1)
    try:
     while chunk:=c.socket.recv(65536):data+=chunk
    except TimeoutError:raise AssertionError('deleted client stayed open')
    value=admin.cmd('GET','after')
    results.append(dict(name=name,protocol=protocol,commands=[[a.hex() for a in cmd] for cmd in commands],default_rules=[a.hex() for a in rules],wire=data.hex(),after=None if value is None else value.hex()))
   finally:
    for c in clients:c.close()
    proc.terminate();proc.wait();log.close()

(ROOT/'crates/cache-core/src/server/transaction/acl-self-delete-fixtures.json').write_text(json.dumps(dict(redis_version='8.2.11',cases=results),indent=2)+'\n')
print(f'Captured {len(results)} native self-deletion EXEC cases')
