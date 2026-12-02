#!/usr/bin/env python3
"""Capture FCALL validation and binary argument partitioning from Redis 8.2.11."""
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from generate_function_input_fixtures import ROOT, frame, read_frame


def main():
    binary=ROOT/'.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary),'--version'],text=True)
    functions=[('plain',None),('readonly','no-writes'),('oom','allow-oom'),('stale','allow-stale'),('nocluster','no-cluster'),('cross','allow-cross-slot-keys')]
    source=b'#!lua name=calls\n'+b'\n'.join(("redis.register_function{function_name='%s',callback=function(keys,args) return {keys,args} end,flags={%s}}"%(name,"'%s'"%flag if flag else '')).encode() for name,flag in functions)
    commands=[]
    for command in [b'FCALL',b'FCALL_RO']:
        commands.extend([[command],[command,b'plain']])
        for name in [name.encode() for name,_ in functions]+[b'missing',b'PLAIN',b'plain\0ignored']:
            for count in [b'0',b'1',b'2',b'3',b'-1',b'-0',b'+0',b'00',b' 0',b'9223372036854775808',b'',b'0\0ignored']:
                commands.append([command,name,count,b'key\0\xff',b''])
    cases=[]
    runtime=[]
    bodies=["return redis.call('PING')", "return {keys,args}",
            "return {redis.call('SET',keys[1],args[1]),redis.call('GET',keys[1])}",
            "return redis.pcall('SET',keys[1],args[1])", "return redis.call('GET',keys[1])",
            "redis.setresp(3); return redis.call('GET','absent')",
            "return KEYS", "return ARGV", "return {type(redis.debug),type(redis.breakpoint),type(redis.replicate_commands)}",
            "error('oops')", "return redis.call('MISSING')", "return redis.pcall('MISSING')",
            "redis.call('SET',keys[1],args[1]); error('after write')",
            "return redis.call('EVAL','return 1',0)",
            "keys[1]='changed'; args[1]='changed'; return {keys,args}",
            "return redis.sha1hex(args[1])", "return redis.status_reply('hello')"]
    with tempfile.TemporaryDirectory(prefix='function-call-') as work:
        endpoint=str(Path(work)/'redis.sock')
        with open(Path(work)/'redis.log','wb') as log:
            process=subprocess.Popen([str(binary),'--port','0','--unixsocket',endpoint,'--save','','--appendonly','no'],stdout=log,stderr=log)
            try:
                deadline=time.monotonic()+10
                while not Path(endpoint).exists():
                    if process.poll() is not None or time.monotonic()>deadline: raise RuntimeError('Reference failed to start')
                    time.sleep(.01)
                with socket.socket(socket.AF_UNIX) as connection:
                    connection.settimeout(5);connection.connect(endpoint)
                    with connection.makefile('rb') as stream:
                        connection.sendall(frame([b'FUNCTION',b'LOAD',source]));assert read_frame(stream)==b'$5\r\ncalls\r\n'
                        for args in commands:
                            connection.sendall(frame(args))
                            cases.append(dict(args=[arg.hex() for arg in args],wire=read_frame(stream).hex()))
                        def command(*args):
                            connection.sendall(frame(args));return read_frame(stream)
                        for body in bodies:
                            for flag in ['',"'no-writes'"]:
                                for name in [b'FCALL',b'FCALL_RO']:
                                    assert command('FUNCTION','FLUSH')==b'+OK\r\n'
                                    assert command('FLUSHALL')==b'+OK\r\n'
                                    assert command('SET','k','old')==b'+OK\r\n'
                                    code=("#!lua name=runtime\nredis.register_function{function_name='f',flags={"+flag+"},callback=function(keys,args) "+body+" end}").encode()
                                    assert command('FUNCTION','LOAD',code).startswith(b'$')
                                    args=[name,b'f',b'1',b'k',b'new']
                                    result=command(*args)
                                    runtime.append(dict(source=code.hex(),args=[a.hex() for a in args],wire=result.hex(),after=command('GET','k').hex()))
            finally:
                process.terminate()
                try: process.wait(timeout=5)
                except subprocess.TimeoutExpired: process.kill();process.wait()
    target=ROOT/'crates/cache-core/src/engine/scripting/function-call-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11',source=source.hex(),cases=cases,runtime=runtime),indent=2)+'\n')
    print(f'Captured {len(cases)} FCALL cases')


if __name__=='__main__': main()
