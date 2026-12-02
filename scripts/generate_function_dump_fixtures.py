#!/usr/bin/env python3
"""Check Function dump interoperability with disposable native Redis 8.2.11."""
import io
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from generate_function_input_fixtures import ROOT, frame, read_frame
from integration import Client


def footer(data, version=12):
    data += version.to_bytes(2, 'little')
    crc = 0
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x95ac9329ac4bc9b5 if crc & 1 else 0)
    return data + crc.to_bytes(8, 'little')


def string(value):
    size = len(value)
    if size < 64:
        head = bytes([size])
    elif size < 16384:
        head = (size | 0x4000).to_bytes(2, 'big')
    else:
        head = b'\x80' + size.to_bytes(4, 'big')
    return head + value


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    def library(name, pad=0):
        return (f"#!lua name={name}\nredis.register_function('{name}',function() return 42 end)\n--".encode() + b'x'*pad)
    groups = [[], [b"#!lua name=s\nredis.register_function('s',function()end)"], [library('a')], [library('a'), library('b')], [library('compressed',1000)], [library('large',17000)]]
    invalid = [b'',b'\0'*9,footer(b'',13),footer(b'\xf6'),footer(b'\x00'),footer(b'\xf5'),
               footer(b'\xf5\x80\x00'),footer(b'\xf5\x3fabc'),footer(b'\xf5\xc4'),
               footer(b'\xf5\xc3\x01\x10\x00')]
    corrupt = bytearray(footer(b'\xf5'+string(library('a'))));corrupt[-1]^=1;invalid.append(bytes(corrupt))
    result = dict(redis_version='8.2.11',libraries=[],invalid=[],restores=[])
    def counter(lib, fn, start):
        return f"#!lua name={lib}\nlocal n={start}; redis.register_function('{fn}',function() n=n+1; return n end)".encode()
    initial=[counter('one','f',10),counter('two','g',100)]
    replacements=[[],[counter('three','h',200)],[counter('one','h',300)],
                  [counter('three','f',400)],[counter('one','g',500)],
                  [counter('one','g',600),counter('two','f',700)],
                  [counter('same','h',0),counter('same','h',1)],
                  [b'#!lua name=bad\ninvalid lua']]
    restore_cases=[(footer(b''.join(b'\xf5'+string(s) for s in sources)),[policy])
                   for sources in replacements for policy in [b'APPEND',b'REPLACE',b'FLUSH']]
    empty=footer(b'')
    restore_cases += [(empty,[]),(empty,[b'FlUsH\0ignored']),(b'bad',[b'invalid']),
                      (empty,[b'FLUSH',b'extra']),
                      (footer(b'\xf5'+string(b'#!lua name=bad\ninvalid lua')+b'\0'),[b'FLUSH'])]
    with tempfile.TemporaryDirectory(prefix='function-dump-') as work:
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
                        def command(*args):
                            connection.sendall(frame(args));return read_frame(stream)
                        for sources in groups:
                            assert command('FUNCTION','FLUSH')==b'+OK\r\n'
                            for source in sources: assert command('FUNCTION','LOAD',source).startswith(b'$')
                            decoder=Client.__new__(Client);decoder.file=io.BytesIO(command('FUNCTION','DUMP'))
                            native=decoder.read()
                            exported=footer(b''.join(b'\xf5'+string(source) for source in sources))
                            reply=command('FUNCTION','RESTORE',exported,'FLUSH')
                            assert reply==b'+OK\r\n',reply
                            result['libraries'].append(dict(sources=[s.hex() for s in sources],native=native.hex(),export=exported.hex(),restore=reply.hex()))
                        for payload in invalid:
                            reply=command('FUNCTION','RESTORE',payload,'FLUSH');assert reply.startswith(b'-ERR '),reply
                            result['invalid'].append(dict(payload=payload.hex(),wire=reply.hex()))
                        for payload,options in restore_cases:
                            assert command('FUNCTION','FLUSH')==b'+OK\r\n'
                            for source in initial: assert command('FUNCTION','LOAD',source).startswith(b'$')
                            for name in ['f','g']: assert command('FCALL',name,0).startswith(b':')
                            args=[b'FUNCTION',b'RESTORE',payload,*options]
                            reply=command(*args)
                            calls=[dict(name=name,wire=command('FCALL',name,0).hex()) for name in ['f','g','h']]
                            row=dict(initial=[s.hex() for s in initial],args=[a.hex() for a in args],wire=reply.hex(),calls=calls)
                            # Redis reports the first collision in its randomly seeded dictionary.
                            swap=footer(b''.join(b'\xf5'+string(s) for s in replacements[5]))
                            if payload==swap and options==[b'APPEND']:
                                row['wire_alternatives']=[f'-ERR Library {name} already exists\r\n'.encode().hex() for name in ['one','two']]
                                assert reply.hex() in row['wire_alternatives']
                            result['restores'].append(row)
            finally:
                process.terminate()
                try: process.wait(timeout=5)
                except subprocess.TimeoutExpired: process.kill();process.wait()
    target=ROOT/'crates/cache-core/src/engine/scripting/function-dump-fixtures.json'
    target.write_text(json.dumps(result,indent=2)+'\n')
    print(f"Captured {len(groups)} dump exchanges and {len(invalid)} invalid payloads")


if __name__=='__main__': main()
