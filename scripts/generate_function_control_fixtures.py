#!/usr/bin/env python3
"""Capture Function kill eligibility, command distinction and Lua outcomes."""
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from generate_function_input_fixtures import ROOT,frame,read_frame


def main():
    binary=ROOT/'.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary),'--version'],text=True)
    output=dict(redis_version='8.2.11',idle=[],modes=[],eligibility=[],killed=[])
    with tempfile.TemporaryDirectory(prefix='function-control-') as work:
        endpoint=str(Path(work)/'redis.sock')
        with open(Path(work)/'redis.log','wb') as log:
            process=subprocess.Popen([str(binary),'--port','0','--unixsocket',endpoint,'--save','','--appendonly','no','--lua-time-limit','1'],stdout=log,stderr=log)
            connections=[]
            try:
                deadline=time.monotonic()+10
                while not Path(endpoint).exists():
                    if process.poll() is not None or time.monotonic()>deadline:raise RuntimeError('Reference did not start')
                    time.sleep(.01)
                for _ in range(2):
                    connection=socket.socket(socket.AF_UNIX);connection.settimeout(3);connection.connect(endpoint)
                    connections.append((connection,connection.makefile('rb')))
                def command(index,*args):
                    connections[index][0].sendall(frame(args));return read_frame(connections[index][1])
                def run(body,function=True,readonly=False):
                    if function:
                        assert command(1,'FUNCTION','FLUSH')==b'+OK\r\n'
                        source="#!lua name=control\nredis.register_function{function_name='f',flags={"+("'no-writes'" if readonly else '')+"},callback=function(keys,args) "+body+" end}"
                        assert command(1,'FUNCTION','LOAD',source).startswith(b'$')
                        args=['FCALL_RO' if readonly else 'FCALL','f',0]
                    else:
                        source=body;args=['EVAL',body,0]
                    connections[0][0].sendall(frame(args))
                    deadline=time.monotonic()+2
                    while not command(1,'PING').startswith(b'-BUSY '):
                        if time.monotonic()>deadline:raise RuntimeError('Reference did not become busy')
                    return source
                finite="local finish=os.clock()+0.15;while os.clock()<finish do end;return 42"
                for kind in ['SCRIPT','FUNCTION']:
                    output['idle'].append(dict(kind=kind,wire=command(1,kind,'KILL').hex()))
                for function in [False,True]:
                    for dirty in [False,True]:
                        for kill_function in [False,True]:
                            run(("redis.call('SET','key','value');" if dirty else '')+finite,function)
                            reply=command(1,'FUNCTION' if kill_function else 'SCRIPT','KILL')
                            if reply.startswith(b'-BUSY '):assert command(1,'FUNCTION' if function else 'SCRIPT','KILL')==b'+OK\r\n'
                            read_frame(connections[0][1])
                            output['modes'].append(dict(function=function,dirty=dirty,kill_function=kill_function,wire=reply.hex()))
                prefixes=["redis.pcall('GET','key')","redis.pcall('SET','key','value','NX')","redis.pcall('DEL','absent')","redis.pcall('HSET','key','f','v')","redis.pcall('SET','key','v','bad')","redis.pcall('SET','key')","redis.pcall('MISSING')","redis.pcall('INCRBY','key','bad')"]
                for readonly in [False,True]:
                    for prefix in prefixes:
                        assert command(1,'SET','key','original')==b'+OK\r\n'
                        run(prefix+';'+finite,readonly=readonly)
                        reply=command(1,'FUNCTION','KILL');read_frame(connections[0][1])
                        output['eligibility'].append(dict(prefix=prefix,readonly=readonly,wire=reply.hex()))
                bodies=['while true do end','pcall(function() while true do end end)',
                        'local co=coroutine.create(function() while true do end end);coroutine.resume(co)',
                        'local co=coroutine.wrap(function() while true do end end);co()',
                        "local co=coroutine.create(function() while true do end end);coroutine.resume(co);return redis.call('SET','after-kill','written')",
                        'local co=coroutine.create(function() while true do end end);local ok,err=coroutine.resume(co);return {ok,err}']
                for body in bodies:
                    assert command(1,'DEL','after-kill').startswith(b':')
                    source=run(body)
                    assert command(1,'FUNCTION','KILL')==b'+OK\r\n'
                    reply=read_frame(connections[0][1])
                    output['killed'].append(dict(source=source,wire=reply.hex(),after=command(1,'GET','after-kill').hex()))
            finally:
                for connection,stream in connections:stream.close();connection.close()
                process.terminate()
                try:process.wait(timeout=5)
                except subprocess.TimeoutExpired:process.kill();process.wait()
    target=ROOT/'crates/cache-core/src/engine/scripting/function-control-fixtures.json'
    target.write_text(json.dumps(output,indent=2)+'\n')
    print('Captured 8 command distinctions, 16 eligibility cases and 6 killed outcomes')


if __name__=='__main__':main()
