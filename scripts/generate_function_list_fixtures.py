#!/usr/bin/env python3
"""Capture FUNCTION LIST metadata and option replies in RESP2 and RESP3."""
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from generate_function_input_fixtures import ROOT, frame, read_frame


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    base = b"#!lua name=Lib_1\nredis.register_function{function_name='Fn',callback=function()end"
    groups = [[], [base+b'}'], [base+b",description='' }"],
              [base+b",description='a\\000b\\255' }"], [base+b",description=123,flags={'no-writes','allow-stale'} }"],
              [base+b",flags={'no-writes','allow-oom','allow-stale','no-cluster','allow-cross-slot-keys'} }"]]
    options = [[], [b'WITHCODE'], [b'withcode\0ignored'], [b'WITHCODE', b'WITHCODE'],
               [b'LIBRARYNAME'], [b'WITHCODE', b'LIBRARYNAME'], [b'LIBRARYNAME', b'*', b'LIBRARYNAME', b'*'],
               [b'bad'], [b'bad\0ignored'], [b'bad\r\n\xff'], [b''],
               [b'LIBRARYNAME', b'WITHCODE'], [b'WITHCODE', b'LIBRARYNAME', b'lib*'],
               [b'LIBRARYNAME\0ignored', b'lIb*', b'WITHCODE']]
    options += [[b'LIBRARYNAME', pattern, b'WITHCODE'] for pattern in
                [b'*', b'', b'lIb_1', b'Lib_?', b'[lL]ib*', b'[a-z]ib*', b'[^x]*', b'no*', b'Lib*\0', b'Lib\\_1', b'Lib_[1-3]', b'*1']]
    cases = []
    with tempfile.TemporaryDirectory(prefix='function-list-') as work:
        endpoint = str(Path(work) / 'redis.sock')
        with open(Path(work) / 'redis.log', 'wb') as log:
            process = subprocess.Popen([str(binary), '--port', '0', '--unixsocket', endpoint, '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
            try:
                deadline = time.monotonic() + 10
                while not Path(endpoint).exists():
                    if process.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError('Reference failed to start')
                    time.sleep(.01)
                with socket.socket(socket.AF_UNIX) as connection:
                    connection.settimeout(5)
                    connection.connect(endpoint)
                    with connection.makefile('rb') as stream:
                        def command(args):
                            connection.sendall(frame(args))
                            return read_frame(stream)
                        for protocol in [2, 3]:
                            command([b'HELLO', str(protocol).encode()])
                            for sources in groups:
                                assert command([b'FUNCTION', b'FLUSH']) == b'+OK\r\n'
                                for source in sources:
                                    assert command([b'FUNCTION', b'LOAD', source]).startswith(b'$')
                                for option in options:
                                    args = [b'FUNCTION', b'LIST', *option]
                                    cases.append(dict(protocol=protocol, sources=[s.hex() for s in sources], args=[a.hex() for a in args], wire=command(args).hex()))
            finally:
                process.terminate()
                process.wait(timeout=10)
    output = ROOT / 'crates/cache-core/src/engine/scripting/function-list-fixtures.json'
    output.write_text(json.dumps(dict(redis_version='8.2.11', cases=cases), indent=2) + '\n')
    print(f'Captured {len(cases)} cases in {output}')


if __name__ == '__main__':
    main()
