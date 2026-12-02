#!/usr/bin/env python3
"""Compare flush semantics with native Redis, then verify PostgreSQL recovery."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from cluster_integration import ROOT, Shard, eventually
from integration import Client, RedisError, free_port


def normalize(value):
    if isinstance(value, RedisError):
        return ('error', str(value))
    if isinstance(value, list):
        return [normalize(item) for item in value]
    return value


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--protocol', type=int, choices=[2, 3], default=2)
    parser.add_argument('--journal', action='store_true')
    options = parser.parse_args()
    bindir = Path(subprocess.check_output([os.environ.get('PGRX_PG_CONFIG_PATH', 'pg_config'), '--bindir'], text=True).strip())
    artifact = ROOT/'target'/os.environ.get('PG_CACHE_PROFILE', 'debug')/('libpg_cache.dylib' if os.uname().sysname == 'Darwin' else 'libpg_cache.so')
    work = Path(tempfile.mkdtemp(prefix='flush-integration-', dir=ROOT/'.local'))
    (work/'lib').mkdir()
    shutil.copy2(artifact, work/'lib'/('pg_cache'+artifact.suffix))
    shard = None
    process = None
    clients = []
    count = 0
    try:
        shard = Shard(work, 0, [dict(id='1'*40, host='127.0.0.1', port=free_port(), slots=[[0, 16383]])], bindir, options.journal, cluster_mode=False)
        port = free_port()
        with (work/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(ROOT/'.local/redis-8.2.11/src/redis-server'), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no'], stdout=log, stderr=log)
        def connect():
            try:
                native = Client(port)
            except OSError:
                return False
            clients.extend([shard.client(), native])
            return True
        eventually(connect)
        for client in clients:
            client.cmd('HELLO', options.protocol)
        def compare(*args):
            nonlocal count
            replies = [client.cmd(*args) for client in clients]
            assert normalize(replies[0]) == normalize(replies[1]), (args, replies)
            count += 1
            return replies[0]
        source = b"#!lua name=flush_probe\nredis.register_function('keep',function() return 42 end)"
        compare('FUNCTION', 'LOAD', source)
        sha = compare('SCRIPT', 'LOAD', 'return 42')
        for command in ('FLUSHDB', 'FLUSHALL'):
            for mode in ([], ['SYNC'], ['ASYNC'], ['sYnC'], [b'async\x00ignored']):
                compare('SET', b's\x00\xff', 'value')
                compare('HSET', 'hash', 'field', 'value')
                compare('RPUSH', 'list', 'value')
                compare('SADD', 'set', 'value')
                compare('ZADD', 'zset', 1, 'value')
                compare('WATCH', b's\x00\xff')
                other = [shard.client(), Client(port)]
                try:
                    assert [peer.cmd(command, *mode) for peer in other] == [b'OK', b'OK']
                finally:
                    for peer in other: peer.close()
                compare('MULTI'); compare('PING'); assert compare('EXEC') is None
                assert compare('DBSIZE') == 0
                compare('WATCH', 'missing')
                compare(command, *mode)
                compare('MULTI'); compare('PING'); assert compare('EXEC') == [b'PONG']
                compare('MULTI')
                compare('SET', 'before-flush', 'x')
                compare(command, *mode)
                compare('SET', 'after-flush', 'y')
                assert compare('EXEC') == [b'OK', b'OK', b'OK']
                compare('GET', 'before-flush'); compare('GET', 'after-flush')
                compare('FCALL', 'keep', 0); compare('SCRIPT', 'EXISTS', sha)
                compare('EVAL', "return redis.call(ARGV[1],ARGV[2])", 0, command, mode[0] if mode else 'SYNC')
                compare('DBSIZE')
            for tail in (['bad'], [''], ['SYNC', 'ASYNC']):
                compare(command, *tail)
            compare('EVAL_RO', "return redis.call(ARGV[1])", 0, command)
        compare('SET', 'remove-on-restart', 'old')
        compare('FLUSHALL', 'ASYNC')
        compare('SET', 'keep-on-restart', 'new')
        eventually(shard.committed)
        clients[0].close()
        shard.crash_restart()
        clients[0] = shard.client()
        assert compare('GET', 'remove-on-restart') is None
        assert compare('GET', 'keep-on-restart') == b'new'
        compare('FCALL', 'keep', 0)
        print(f'PASS: {count} native flush comparisons, WATCH, EXEC, Lua, catalog preservation and crash recovery (RESP{options.protocol}, journal={options.journal})')
    finally:
        for client in clients: client.close()
        if shard: shard.stop()
        if process:
            process.terminate(); process.wait(timeout=10)
        print(f'Isolated data and logs: {work}')


if __name__ == '__main__':
    main()
