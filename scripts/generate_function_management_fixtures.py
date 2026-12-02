#!/usr/bin/env python3
"""Capture management dispatch errors and mutation outcomes from Redis 8.2.11."""
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from generate_function_input_fixtures import ROOT, frame, read_frame
from generate_function_dump_fixtures import footer, string


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    source = b"#!lua name=one\nredis.register_function('f',function()return 1 end)"
    payload = footer(b'\xf5' + string(source))
    commands = [[b'FUNCTION']]
    commands += [[b'FUNCTION', b'HELP'], [b'function', b'help'], [b'FUNCTION', b'HELP', b'extra']]
    commands += [[b'FUNCTION', b'STATS'], [b'function', b'stats'], [b'FUNCTION', b'STATS', b'extra']]
    for subcommand in [b'LOAD', b'DELETE', b'FLUSH', b'DUMP', b'RESTORE']:
        for suffix in [[], [b'bad'], [b'one'], [b'one', b'extra']]:
            commands.append([b'FUNCTION', subcommand, *suffix])
    for mode in [b'SYNC', b'ASYNC', b'sYnC', b'async\0ignored', b'', b'bad\r\n\xff', b'SYNC extra']:
        commands.append([b'FUNCTION', b'FLUSH', mode])
    for subcommand in [b'flush', b'FLUSH\0ignored', b'unknown', b'', b'\xff\r\n', b'x'*150]:
        commands.append([b'FUNCTION', subcommand])
    for options in [[], [b'REPLACE'], [b'replace\0ignored'], [b'bad']]:
        commands.append([b'FUNCTION', b'LOAD', *options, source])
    for options in [[], [b'APPEND'], [b'REPLACE'], [b'FLUSH'], [b'bad'], [b'FLUSH', b'extra']]:
        commands.append([b'FUNCTION', b'RESTORE', payload, *options])
    for name in [b'ONE', b'one\0ignored', b'one']:
        commands.append([b'FUNCTION', b'DELETE', name])
    cases = []
    help_calls = []
    help_source = b"#!lua name=help_probe\nredis.register_function{function_name='help_probe',flags={'no-writes'},callback=function() return redis.call('FUNCTION','HELP') end}"
    with tempfile.TemporaryDirectory(prefix='function-management-') as work:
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
                        for initial in [False, True]:
                            for args in commands:
                                assert command([b'FUNCTION', b'FLUSH']) == b'+OK\r\n'
                                if initial:
                                    assert command([b'FUNCTION', b'LOAD', source]).startswith(b'$')
                                reply = command(args)
                                wire3 = None
                                if len(args) == 2 and args[1].lower() == b'stats':
                                    command([b'HELLO', b'3'])
                                    wire3 = command(args).hex()
                                    command([b'HELLO', b'2'])
                                calls = command([b'FCALL', b'f', b'0'])
                                cases.append(dict(initial=[source.hex()] if initial else [], args=[a.hex() for a in args], wire=reply.hex(), wire3=wire3, call=calls.hex()))
                        assert command([b'FUNCTION', b'LOAD', help_source]).startswith(b'$')
                        help_reply = command([b'FUNCTION', b'HELP'])
                        for args in [[name, b"return redis.call('FUNCTION','HELP')", b'0'] for name in [b'EVAL', b'EVAL_RO']] + [[name, b'help_probe', b'0'] for name in [b'FCALL', b'FCALL_RO']]:
                            reply = command(args)
                            assert reply == help_reply, (args, reply)
                            help_calls.append(dict(args=[a.hex() for a in args], wire=reply.hex()))
            finally:
                process.terminate()
                process.wait(timeout=10)
    output = ROOT / 'crates/cache-core/src/engine/scripting/function-management-fixtures.json'
    output.write_text(json.dumps(dict(redis_version='8.2.11', cases=cases, help_source=help_source.hex(), help_calls=help_calls), indent=2) + '\n')
    print(f'Captured {len(cases)} cases in {output}')


if __name__ == '__main__':
    main()
