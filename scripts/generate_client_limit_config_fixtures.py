#!/usr/bin/env python3
"""Capture native maxmemory-clients numeric parsing and failed-set atomicity."""
import json
from pathlib import Path
import subprocess
import tempfile
import sys
from integration import Client, RedisError, free_port
from cluster_integration import ROOT, eventually


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    values = [b'', b'\0', b'-0', b'-1', b'+1', b'01', b'0001', b' 1', b'1 ', b'1.0',
              b'1e3', b'kb', b'Gb', b'1KiB', b'1tb', b'1\0ignored', b'10%\0', b'1\0%',
              b'0%', b'1%', b'01%', b'+1%', b'-0%', b'-1%', b'100%', b'101%', b'1.0%',
              b' 1%', b'1 %', b'100%%', b'9223372036854775807%', b'9223372036854775808%']
    for number in [0, 1, 100, 131071, 131072, 131073, (1 << 63)-1, 1 << 63,
                   (1 << 64)-101, (1 << 64)-100, (1 << 64)-1, 1 << 64, (1 << 65)]:
        values += [(str(number) + unit).encode() for unit in ['', 'b', 'k', 'KB', 'm', 'Mb', 'g', 'gB']]
    values += [b'0'*count + suffix for count in [126,127,128,129] for suffix in [b'',b'kb',b'1',b'%']]
    commands = []
    for patterns in [[b'maxmemory-clients'], [b'MAXMEMORY-CLIENTS'],
                     [b'MAXMEMORY-CLIENTS', b'maxmemory-clients'],
                     [b'maxmemory-client?', b'MAXMEMORY-CLIENTS'],
                     [b'MAXMEMORY-CLIENTS', b'maxmemory-client?'],
                     [b'MAXMEMORY-CLIENT?'], [b'maxmemory-client[s]'],
                     [b'maxmemory-client[^x]'], [b'maxmemory-clients\0'],
                     [b'maxmemory-client?\0ignored'], [b'unknown'], []]:
        commands.append([b'CONFIG', b'GET', *patterns])
    for options in [[b'maxmemory-clients', b'64kb'],
                    [b'MAXMEMORY-CLIENTS', b'32%'],
                    [b'maxmemory-clients', b'bad'],
                    [b'maxmemory-clients', b'bad', b'MAXMEMORY-CLIENTS', b'2'],
                    [b'maxmemory-clients', b'bad', b'unknown', b'2'],
                    [b'unknown', b'1', b'maxmemory-clients', b'bad'],
                    [b'maxmemory-clients', b'1', b'maxmemory-clients', b'2', b'unknown', b'3'],
                    [b'maxmemory-clients\0ignored', b'1'],
                    [b'unknown\r\nname', b'1'],
                    [b'unknown\0ignored', b'1'],
                    [b'maxmemory-clients', b'1', b'unknown'],
                    [b'maxmemory-clients'], []]:
        commands.append([b'CONFIG', b'SET', *options])
    for value in [b'1', b'2', b'128', b'256', b'10000', b'0', b'-1', b'-0', b'01',
                  b'+1', b' 1', b'1 ', b'1kb', b'1%', b'1\0', b'',
                  b'4294967296', b'9223372036854775807', b'9223372036854775808']:
        commands.append([b'CONFIG', b'SET', b'maxclients', value])
    commands.extend([
        [b'CONFIG', b'GET', b'MAXCLIENTS'],
        [b'CONFIG', b'GET', b'MAXCLIENT?'],
        [b'CONFIG', b'SET', b'maxclients', b'64', b'maxmemory-clients', b'256kb'],
        [b'CONFIG', b'SET', b'maxmemory-clients', b'256kb', b'maxclients', b'bad'],
        [b'CONFIG', b'SET', b'maxclients', b'64', b'maxmemory-clients', b'bad'],
        [b'CONFIG', b'SET', b'maxclients', b'bad', b'maxmemory-clients', b'bad'],
        [b'CONFIG', b'SET', b'maxclients', b'bad', b'MAXCLIENTS', b'32'],
        [b'CONFIG', b'SET', b'maxclients', b'64', b'unknown', b'2'],
    ])
    for value in [b'0', b'1', b'2147483647', b'2147483648', b'-1', b'-0', b'01',
                  b'+1', b' 1', b'1 ', b'1s', b'1\0', b'', b'9223372036854775808']:
        commands.append([b'CONFIG', b'SET', b'timeout', value])
    commands.extend([
        [b'CONFIG', b'GET', b'TIMEOUT'],
        [b'CONFIG', b'SET', b'timeout', b'10', b'maxclients', b'64', b'maxmemory-clients', b'256kb'],
        [b'CONFIG', b'SET', b'timeout', b'10', b'maxclients', b'bad'],
        [b'CONFIG', b'SET', b'maxclients', b'64', b'timeout', b'-1'],
    ])
    for value in [b'0', b'1', b'6', b'300', b'2147483647', b'2147483648', b'-1',
                  b'-0', b'01', b'+1', b' 1', b'1 ', b'1s', b'1\0', b'']:
        commands.append([b'CONFIG', b'SET', b'tcp-keepalive', value])
    commands.extend([
        [b'CONFIG', b'GET', b'TCP-KEEPALIVE'],
        [b'CONFIG', b'SET', b'tcp-keepalive', b'6', b'timeout', b'-1'],
        [b'CONFIG', b'SET', b'timeout', b'10', b'tcp-keepalive', b'bad'],
    ])
    def wire(reply):
        if isinstance(reply, RedisError): return b'-' + str(reply).encode() + b'\r\n'
        if reply == b'OK': return b'+OK\r\n'
        if isinstance(reply, list): return b'*' + str(len(reply)).encode() + b'\r\n' + b''.join(wire(item) for item in reply)
        assert isinstance(reply, bytes), reply
        return b'$' + str(len(reply)).encode() + b'\r\n' + reply + b'\r\n'
    port = free_port(); clients = []; cases = []; command_cases = []
    with tempfile.TemporaryDirectory(prefix='client-limit-config-', dir=ROOT / '.local') as directory:
        with (Path(directory) / 'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        try:
            def ready():
                try: clients.append(Client(port)); return True
                except OSError: return False
            eventually(ready); client = clients[0]
            assert client.cmd('CLIENT','NO-EVICT','ON') == b'OK'
            for value in values:
                assert client.cmd('CONFIG','SET','maxmemory-clients',4096) == b'OK'
                reply = client.cmd('CONFIG','SET','maxmemory-clients',value)
                reply = str(reply) if isinstance(reply, RedisError) else reply.decode()
                after = client.cmd('CONFIG','GET','maxmemory-clients')[1].decode()
                cases.append(dict(value=value.hex(), reply=reply, after=after))
            for command in commands:
                assert client.cmd('CONFIG','SET','tcp-keepalive',300) == b'OK'
                assert client.cmd('CONFIG','SET','timeout',0) == b'OK'
                assert client.cmd('CONFIG','SET','maxclients',128) == b'OK'
                assert client.cmd('CONFIG','SET','maxmemory-clients',4096) == b'OK'
                reply = client.cmd(*command)
                after = client.cmd('CONFIG','GET','maxmemory-clients')[1].decode()
                names = command[2::2] if command[1] == b'SET' else command[2:]
                unstable_name = any(b'\0' in name and name.split(b'\0')[0].lower() in
                                    [b'maxmemory-clients', b'maxclients', b'timeout'] for name in names)
                command_cases.append(dict(args=[arg.hex() for arg in command], reply=wire(reply).hex(), after=after, maxclients=client.cmd('CONFIG','GET','maxclients')[1].decode(), timeout=client.cmd('CONFIG','GET','timeout')[1].decode(), tcp_keepalive=client.cmd('CONFIG','GET','tcp-keepalive')[1].decode(), unstable_name=unstable_name))
        finally:
            for client in clients: client.close()
            process.terminate(); process.wait(timeout=5)
    (ROOT / 'crates/cache-core/src/server/client-limit-config-fixtures.json').write_text(json.dumps({'reference':'Redis 8.2.11','platform':'macos' if sys.platform == 'darwin' else sys.platform,'cases':cases,'commands':command_cases},indent=2)+'\n')
    print(f'Captured {len(cases)} parser cases and {len(command_cases)} CONFIG command cases')


if __name__ == '__main__': main()
