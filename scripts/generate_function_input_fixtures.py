#!/usr/bin/env python3
"""Capture FUNCTION LOAD input validation from disposable Redis 8.2.11."""
import json
import io
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from generate_lua_reply_fixtures import ROOT, read_frame
from integration import Client


def frame(args):
    parts = [f'*{len(args)}\r\n'.encode()]
    for arg in args:
        arg = arg if isinstance(arg, bytes) else str(arg).encode()
        parts.extend([f'${len(arg)}\r\n'.encode(), arg, b'\r\n'])
    return b''.join(parts)


def main():
    binary=ROOT/'.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary),'--version'],text=True)
    body=b"\nredis.register_function('f',function(keys,args) return 42 end)"
    headers=[b'#!lua name=lib',b'#!LUA NAME=Lib_01',b'#!lua name=_',b'#!lua name=123',
             b'#!lua',b'#!lua name=',b'#!lua name=lib name=again',b'#!lua NAME=lib name=again',
             b'#!lua flags=no-writes name=lib',b'#!lua name=lib extra',b'#!lua extra name=lib',
             b'#!missing name=lib',b'#!missing name=',b'#! name=lib',b'#!lua name=bad-name',
             b'#!lua name=bad.name',b'#!lua name=bad/name',b'#!lua name=\xff',
             b'#!lua "name=quoted"',b"#!lua 'name=single'",b'#!lua name="quoted"',
             b'#!lua name="bad name"',b'#!lua name="bad\\x00name"',
             b'#!lua name="bad\\nname"',b'#!lua name="unfinished',b'#!lua name="lib"suffix',
             b'#!lua\tname=lib\r',b'#!lua  name=lib  ',b'#!lua name=lib\0',
             b'#!lua "unknown\\x00suffix"',b'#!"l\\x00ua" name=lib',
             b'#!lua name=lib\v',b'#!lua name=lib\f',b'#!lua name=lib name',
             b'#!lua "NAME=lib"',b'#!lua name=lib "name=again"']
    payloads=[b'',b'return 1',b'#!lua name=lib',b'\n#!lua name=lib'+body,
              b'#!lua name=lib\0\n'+body]+[header+body for header in headers]
    commands=[[b'FUNCTION',b'LOAD'],[b'FUNCTION',b'LOAD',b'REPLACE']]
    for payload in payloads:
        commands.append([b'FUNCTION',b'LOAD',payload])
        commands.append([b'FUNCTION',b'LOAD',b'REPLACE',payload])
    for options in [[b'REPLACE',b'replace'],[b'RePlAcE\0ignored'],[b'bad'],[b'bad\0ignored'],[b'REPLACE',b'bad'],[b'bad',b'REPLACE']]:
        commands.append([b'FUNCTION',b'LOAD',*options,headers[0]+body])
    cases=[]
    registrations=[]
    libraries=[]
    registry=[]
    def library(name, function, start):
        return f"#!lua name={name}\nlocal n={start}; redis.register_function('{function}',function() n=n+1; return n end)"
    sequence=[
        ['FUNCTION','LOAD',library('one','f',0)], ['FCALL','f','0'],
        ['FUNCTION','LOAD','#!lua name=one\ninvalid code'],
        ['FUNCTION','LOAD','REPLACE','#!lua name=one\ninvalid code'], ['FCALL','f','0'],
        ['FUNCTION','LOAD','REPLACE','#!lua name=one\nreturn 42'],
        ['FUNCTION','LOAD',library('two','g',100)],
        ['FUNCTION','LOAD',library('three','f',200)],
        ['FUNCTION','LOAD','REPLACE',library('one','g',300)], ['FCALL','f','0'], ['FCALL','g','0'],
        ['FUNCTION','LOAD','REPLACE',library('one','h',400)], ['FCALL','h','0'],
        ['FUNCTION','LOAD',library('three','f',500)], ['FCALL','f','0'],
        ['FUNCTION','LOAD',library('ONE','F',600)],
        ['FUNCTION','DELETE','missing'], ['FUNCTION','DELETE','one'],
        ['FUNCTION','LOAD',library('four','h',700)], ['FCALL','h','0'],
        ['FUNCTION','DELETE','ONE'], ['FUNCTION','FLUSH'], ['FUNCTION','FLUSH'],
        ['FUNCTION','LOAD',library('one','f',800)], ['FCALL','f','0'], ['FCALL','F','0'],
    ]
    bodies=["", "return 42", "this is invalid", "local x=math", "local x=_G",
            "local x=KEYS", "local x=ARGV", "local x=redis.call", "local x=redis.missing",
            "x=42", "redis.x=42", "redis.LOG_DEBUG=42",
            "redis.register_function('f',function() return 42 end)",
            "redis.register_function('f',function() end); redis.register_function('f',function() end)",
            "redis.register_function('f',function() end); redis.register_function('F',function() end)",
            "redis.register_function('f',function() end); local x=missing",
            "local register=redis.register_function; register('f',function() return register('g',function() end) end)",
            "local x=redis.register_function('f',function() return 42 end); if x then redis.missing() end",
            "redis.log(redis.LOG_DEBUG,'quiet'); redis.register_function('f',function() return 42 end)",
            "local version=redis.REDIS_VERSION; redis.register_function('f',function() return version end)",
            "local x=redis[false]", "local x=redis[{}]", "local x=redis[42]", "local x=redis[nil]",
            "while true do end"]
    callback='function(keys,args) return 42 end'
    expressions=['', 'nil', 'false', "'f'", '{}', callback, "'f',nil", "false,"+callback,
                 "{},"+callback, "'f',"+callback+",'extra'"]
    for name in ["'f'","'F_01'","'123'","''","'bad-name'","'a\\000b'",'42','1.5','true']:
        expressions += [name+','+callback, '{function_name='+name+',callback='+callback+'}']
    expressions += ['{function_name="f"}', '{callback='+callback+'}',
                    '{[false]=1}', '{[1]=1}', '{unknown=true}',
                    '{function_name="f",callback=false}',
                    '{FUNCTION_NAME="f",CALLBACK='+callback+'}',
                    '{["function_name\\000ignored"]="f",callback='+callback+'}']
    for desc in ["'text'","'binary\\000description'",'42','false','{}']:
        expressions.append('{function_name="f",callback='+callback+',description='+desc+'}')
    for flags in ['{}', "{'no-writes'}", "{'allow-oom'}", "{'allow-stale'}", "{'no-cluster'}",
                  "{'allow-cross-slot-keys'}", "{'NO-WRITES'}", "{'no-writes\\000ignored'}",
                  "{'no-writes','allow-oom','no-writes'}", "{'unknown'}", '{1}', '{false}',
                  "{[2]='unknown'}", "{[1]='no-writes',[3]='unknown'}", "{extra='unknown'}", 'false', "'no-writes'"]:
        expressions.append('{function_name="f",callback='+callback+',flags='+flags+'}')
    with tempfile.TemporaryDirectory(prefix='function-input-') as work:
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
                        for args in commands:
                            connection.sendall(frame(['FUNCTION','FLUSH']))
                            assert read_frame(stream)==b'+OK\r\n'
                            connection.sendall(frame(args));wire=read_frame(stream)
                            cases.append(dict(args=[arg.hex() for arg in args],
                                replace=bool(args[2:-1]),wire=wire.hex()))
                        for expression in expressions:
                            connection.sendall(frame(['FUNCTION','FLUSH']));assert read_frame(stream)==b'+OK\r\n'
                            source='#!lua name=lib\nredis.register_function('+expression+')'
                            connection.sendall(frame(['FUNCTION','LOAD',source]));wire=read_frame(stream)
                            row=dict(expression=expression,wire=wire.hex())
                            if wire.startswith(b'$'):
                                connection.sendall(frame(['FUNCTION','LIST']))
                                decoder=Client.__new__(Client);decoder.file=io.BytesIO(read_frame(stream))
                                library=decoder.read()[0];library=dict(zip(library[::2],library[1::2]))
                                function=library[b'functions'][0];function=dict(zip(function[::2],function[1::2]))
                                row.update(name=function[b'name'].hex(),description=None if function[b'description'] is None else function[b'description'].hex(),flags=sorted(flag.decode() for flag in function[b'flags']))
                            registrations.append(row)
                        for body in bodies:
                            connection.sendall(frame(['FUNCTION','FLUSH']));assert read_frame(stream)==b'+OK\r\n'
                            source='#!lua name=lib\n'+body
                            connection.sendall(frame(['FUNCTION','LOAD',source]))
                            libraries.append(dict(source=source,wire=read_frame(stream).hex()))
                        connection.sendall(frame(['FUNCTION','FLUSH']));assert read_frame(stream)==b'+OK\r\n'
                        for args in sequence:
                            connection.sendall(frame(args));wire=read_frame(stream)
                            connection.sendall(frame(['FUNCTION','LIST','WITHCODE']))
                            decoder=Client.__new__(Client);decoder.file=io.BytesIO(read_frame(stream))
                            state=[]
                            for row in decoder.read():
                                row=dict(zip(row[::2],row[1::2]))
                                names=[]
                                for function in row[b'functions']:
                                    function=dict(zip(function[::2],function[1::2]));names.append(function[b'name'].decode())
                                state.append(dict(name=row[b'library_name'].decode(),source=row[b'library_code'].decode(),functions=sorted(names)))
                            registry.append(dict(args=args,wire=wire.hex(),state=sorted(state,key=lambda row:row['name'])))
            finally:
                process.terminate()
                try: process.wait(timeout=5)
                except subprocess.TimeoutExpired: process.kill();process.wait()
    target=ROOT/'crates/cache-core/src/engine/scripting/function-input-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11',cases=cases,registrations=registrations,libraries=libraries,registry=registry),indent=2)+'\n')
    print(f'Captured {len(cases)} FUNCTION LOAD input cases and {len(registrations)} registrations')


if __name__=='__main__': main()
