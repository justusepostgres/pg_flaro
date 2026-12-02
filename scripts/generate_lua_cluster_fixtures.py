#!/usr/bin/env python3
"""Capture Lua routing behavior from two disposable Redis 8.2.11 cluster nodes."""
import binascii
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import sys
from generate_lua_reply_fixtures import ROOT, frame, read_frame


def slot(key):
    key = key.encode()
    if b'{' in key:
        rest = key.split(b'{', 1)[1]
        if b'}' in rest and rest.split(b'}', 1)[0]:
            key = rest.split(b'}', 1)[0]
    return binascii.crc_hqx(key, 0) & 16383


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class Client:
    def __init__(self, port):
        self.socket = socket.create_connection(('127.0.0.1', port), timeout=2)
        self.stream = self.socket.makefile('rb')

    def command(self, *args):
        self.socket.sendall(frame(args))
        return read_frame(self.stream)

    def ok(self, *args):
        result = self.command(*args)
        if result != b'+OK\r\n':
            raise RuntimeError((args, result))

    def close(self):
        self.stream.close()
        self.socket.close()


def cases():
    local = [f'key-{i}' for i in range(100) if slot(f'key-{i}') < 8192][:2]
    remote = next(f'key-{i}' for i in range(100) if slot(f'key-{i}') >= 8192)
    a, b = local
    rows = []

    def add(command, phase='stable', node=0, asking=False, initial=None):
        rows.append(dict(command=command, phase=phase, node=node, asking=asking,
                         initial=initial or []))

    source = "redis.call('GET',ARGV[1]);redis.call('GET',ARGV[2]);return 42"
    for prefix in ['', '#!lua\n', '#!lua flags=allow-cross-slot-keys\n']:
        for second in [b, remote]:
            add(['EVAL', prefix + source, 0, a, second])
    add(['EVAL', "#!lua\nreturn redis.call('GET',ARGV[1])", 1, a, b])
    add(['EVAL', "return redis.call('MGET',ARGV[1],ARGV[2])", 0, a, b])
    add(['EVAL_RO', "return redis.call('SET',ARGV[1],'value')", 0, remote])
    add(['EVAL', 'invalid syntax!', 1, remote])
    add(['EVALSHA', 'invalid-sha', 1, remote])
    add(['EVAL', '#!lua flags=allow-cross-slot-keys\nreturn 1', 2, a, b])
    add(['EVAL', '#!lua flags=no-cluster\nreturn 1', 1, a])
    # Compare read-only cluster calls from both Lua RESP modes. Topology IDs,
    # endpoints and election epochs are deployment-specific, so inspect shape.
    for mode in (2, 3):
        prefix = f'redis.setresp({mode});'
        for command in ('KEYSLOT', 'COUNTKEYSINSLOT', 'GETKEYSINSLOT'):
            for value in ('0', '16383', '16384', '-1', 'bad', '01', '+1'):
                tail = ", '9223372036854775807'" if command == 'GETKEYSINSLOT' else ''
                add(['EVAL_RO', prefix + f"return redis.call('CLUSTER','{command}','{value}'{tail})", 0])
        for command in ('MYID', 'NODES', 'INFO', 'SLOTS', 'SHARDS'):
            expression = {
                'MYID': 'return #r',
                'NODES': "local n=0;for _ in string.gmatch(r,'[^\\n]+') do n=n+1 end;return n",
                'INFO': "return string.match(r,'cluster_known_nodes:(%d+)')",
                'SLOTS': 'return #r',
                'SHARDS': 'return #r',
            }[command]
            if mode == 3 and command in ('INFO', 'NODES'):
                expression = "assert(r.verbatim_string.format=='txt');r=r.verbatim_string.string;" + expression
            add(['EVAL_RO', prefix + f"local r=redis.call('CLUSTER','{command}');" + expression, 0])
        for count in ('0', '1', '1025', '-1', 'bad', '01'):
            add(['EVAL_RO', prefix + f"local r=redis.call('CLUSTER','GETKEYSINSLOT','{slot(a)}','{count}');table.sort(r);return r", 0], initial=[[a,'present']])
        add(['EVAL_RO', prefix + f"return redis.call('CLUSTER','COUNTKEYSINSLOT','{slot(a)}')", 0], initial=[[a,'present']])
    tag = a
    a, b = '{' + tag + '}:a', '{' + tag + '}:b'
    for command in [
        ['EVAL', 'return 1', 1, b],
        ['EVAL', "return redis.call('GET',ARGV[1])", 0, b],
        ['EVAL', "return redis.call('MGET',ARGV[1],ARGV[2])", 0, a, b],
        ['EVAL', "return redis.call('GET',KEYS[1])", 1, a],
    ]:
        add(command, 'migration', initial=[[a, 'present']])
    for asking in [False, True]:
        add(['EVAL', "return redis.call('SET',ARGV[1],'imported')", 0, a],
            'migration', 1, asking)
        add(['EVAL', 'return 1', 2, a, b], 'migration', 1, asking, [[a, 'present']])
        add(['EVAL', "return redis.call('MGET',ARGV[1],ARGV[2])", 0, a, b],
            'migration', 1, asking, [[a, 'present']])
    return rows, slot(a)


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    if 'v=8.2.11 ' not in subprocess.check_output([str(binary), '--version'], text=True):
        raise RuntimeError('Expected Redis 8.2.11')
    rows, moving_slot = cases()
    functions = '--functions' in sys.argv[1:]
    if functions:
        converted=[]
        for row in rows:
            command,source,*args=row['command']
            if command=='EVALSHA' or source=='invalid syntax!': continue
            flags=[]
            if source.startswith('#!lua'):
                header,source=source.split('\n',1)
                if 'flags=' in header: flags=header.split('flags=',1)[1].split(',')
            if command=='EVAL_RO' and 'no-writes' not in flags: flags.append('no-writes')
            body=source.replace('ARGV[','args[').replace('KEYS[','keys[')
            flag_text=','.join(repr(flag) for flag in flags)
            row['source']="#!lua name=cluster_functions\nredis.register_function{function_name='f',flags={"+flag_text+"},callback=function(keys,args) "+body+" end}"
            row['command']=['FCALL_RO' if command=='EVAL_RO' else 'FCALL','f',*args]
            converted.append(row)
        rows=converted
    ports = []
    while len(ports) != 4:
        candidate = free_port()
        if candidate not in ports:
            ports.append(candidate)
    processes, clients, logs = [], [], []
    with tempfile.TemporaryDirectory(prefix='lua-cluster-reference-') as work:
        try:
            for index in range(2):
                log = open(Path(work) / f'node-{index}.log', 'wb')
                logs.append(log)
                processes.append(subprocess.Popen([
                    str(binary), '--bind', '127.0.0.1', '--port', str(ports[index]),
                    '--cluster-port', str(ports[index + 2]), '--cluster-enabled', 'yes',
                    '--cluster-config-file', str(Path(work) / f'nodes-{index}.conf'),
                    '--cluster-node-timeout', '1000', '--save', '', '--appendonly', 'no',
                ], stdout=log, stderr=log))
                deadline = time.monotonic() + 10
                while True:
                    try:
                        clients.append(Client(ports[index]))
                        break
                    except OSError:
                        if processes[-1].poll() is not None or time.monotonic() > deadline:
                            raise RuntimeError('Disposable Redis cluster node did not start')
                        time.sleep(.02)
            ids = [client.command('CLUSTER', 'MYID').split(b'\r\n')[1].decode() for client in clients]
            clients[0].ok('CLUSTER', 'MEET', '127.0.0.1', ports[1], ports[3])
            clients[0].ok('CLUSTER', 'ADDSLOTSRANGE', 0, 8191)
            clients[1].ok('CLUSTER', 'ADDSLOTSRANGE', 8192, 16383)
            deadline = time.monotonic() + 15
            while not all(b'cluster_state:ok\r\n' in c.command('CLUSTER', 'INFO') for c in clients):
                if time.monotonic() > deadline:
                    raise RuntimeError('Disposable Redis cluster did not converge')
                time.sleep(.05)
            migration = False
            for row in rows:
                if row['phase'] == 'migration' and not migration:
                    clients[1].ok('CLUSTER', 'SETSLOT', moving_slot, 'IMPORTING', ids[0])
                    migration = True
                if migration:
                    clients[0].ok('CLUSTER', 'SETSLOT', moving_slot, 'STABLE')
                for client in clients:
                    client.ok('FLUSHDB')
                    client.ok('SCRIPT', 'FLUSH')
                client = clients[row['node']]
                if functions:
                    client.ok('FUNCTION','FLUSH')
                    loaded=client.command('FUNCTION','LOAD',row['source'])
                    if not loaded.startswith(b'$'): raise RuntimeError(loaded)
                for key, value in row['initial']:
                    if migration and row['node'] == 1:
                        client.ok('ASKING')
                    client.ok('SET', key, value)
                if migration:
                    clients[0].ok('CLUSTER', 'SETSLOT', moving_slot, 'MIGRATING', ids[1])
                if row['asking']:
                    client.ok('ASKING')
                wire = client.command(*row['command'])
                # Only redirect error lines contain endpoints; normalize them to
                # the fixed ports used by the in-memory topology test.
                if wire.startswith((b'-MOVED ', b'-ASK ')):
                    for index in range(2):
                        wire = wire.replace(f'127.0.0.1:{ports[index]}'.encode(),
                                            f'127.0.0.1:{6380+index}'.encode())
                row['wire'] = wire.hex()
        finally:
            for client in clients:
                client.close()
            for process in processes:
                process.terminate()
            for process in processes:
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            for log in logs:
                log.close()
    target = ROOT / ('crates/cache-core/src/engine/scripting/function-cluster-fixtures.json' if functions else 'crates/cache-core/src/engine/scripting/cluster-fixtures.json')
    target.write_text(json.dumps(dict(redis_version='8.2.11', moving_slot=moving_slot, cases=rows), indent=2) + '\n')
    print(f'Captured {len(rows)} native cluster script cases in {target}')


if __name__ == '__main__':
    main()
