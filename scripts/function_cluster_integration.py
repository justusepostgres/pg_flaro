#!/usr/bin/env python3
"""Replay native Function cluster fixtures through two isolated PostgreSQL nodes."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from redis.cluster import RedisCluster
from cluster_integration import ROOT, Shard, eventually, expect_error
from integration import frame, free_port
from generate_function_input_fixtures import read_frame

SOURCE = b"#!lua name=client_functions\nredis.register_function{function_name='read',flags={'no-writes'},callback=function(k,a)return redis.call('GET',k[1])end};redis.register_function('write',function(k,a)return redis.call('SET',k[1],a[1])end)"


def clear_keys(client):
    # FLUSHDB is not implemented yet. Reset the fixture's local dataset through
    # supported commands; ASKING permits removal of imported-slot keys.
    for key in client.cmd('KEYS', '*'):
        assert client.cmd('ASKING') == b'OK'
        assert client.cmd('DEL', key) == 1


def check(shards, protocol):
    clients = [shard.client() for shard in shards]
    cluster = None
    try:
        for client in clients:
            client.cmd('HELLO', protocol)
        fixture = json.loads((ROOT/'crates/cache-core/src/engine/scripting/function-cluster-fixtures.json').read_text())
        assert fixture['redis_version'] == '8.2.11'
        moving = fixture['moving_slot']
        migration = False
        for case in fixture['cases']:
            if case['phase'] == 'migration' and not migration:
                assert clients[1].cmd('CLUSTER', 'SETSLOT', moving, 'IMPORTING', shards[0].id) == b'OK'
                migration = True
            if migration:
                assert clients[0].cmd('CLUSTER', 'SETSLOT', moving, 'STABLE') == b'OK'
            for client in clients:
                clear_keys(client)
                assert client.cmd('FUNCTION', 'FLUSH') == b'OK'
            client = clients[case['node']]
            assert client.cmd('FUNCTION', 'LOAD', case['source']) == b'cluster_functions'
            for key, value in case['initial']:
                if migration and case['node'] == 1:
                    assert client.cmd('ASKING') == b'OK'
                assert client.cmd('SET', key, value) == b'OK'
            if migration:
                assert clients[0].cmd('CLUSTER', 'SETSLOT', moving, 'MIGRATING', shards[1].id) == b'OK'
            if case['asking']:
                assert client.cmd('ASKING') == b'OK'
            client.socket.sendall(frame(*case['command']))
            actual = read_frame(client.file)
            if actual.startswith((b'-ASK ', b'-MOVED ')):
                for index, shard in enumerate(shards):
                    actual = actual.replace(f'127.0.0.1:{shard.port}'.encode(), f'127.0.0.1:{6380+index}'.encode())
            assert actual == bytes.fromhex(case['wire']), (case, actual)
        for client in clients:
            clear_keys(client)
            assert client.cmd('CLUSTER', 'SETSLOT', moving, 'STABLE') == b'OK'
            assert client.cmd('FUNCTION', 'FLUSH') == b'OK'
        # Catalogs are node-local. A cluster client must deploy to every primary.
        assert clients[0].cmd('FUNCTION', 'LOAD', SOURCE) == b'client_functions'
        assert clients[1].cmd('FUNCTION', 'LIST') == []
        assert clients[1].cmd('FUNCTION', 'LOAD', SOURCE) == b'client_functions'
        cluster = RedisCluster(host='127.0.0.1', port=shards[0].port, protocol=protocol, username='default', password='anything', socket_timeout=10)
        for key in ('bar', 'foo'):
            assert cluster.fcall('write', 1, key, b'value\x00\xff') == b'OK'
            assert cluster.fcall_ro('read', 1, key) == b'value\x00\xff'
        pipeline = cluster.pipeline()
        pipeline.fcall_ro('read', 1, 'foo')
        pipeline.fcall_ro('read', 1, 'bar')
        assert pipeline.execute() == [b'value\x00\xff'] * 2
        expect_error(clients[0].cmd('FCALL_RO', 'read', 1, 'foo'), 'MOVED 12182 ')
        expect_error(clients[0].cmd('FCALL', 'write', 2, 'bar', 'foo', 'bad'), 'CROSSSLOT')
        assert clients[0].cmd('MULTI') == b'OK'
        assert clients[0].cmd('FCALL', 'write', 1, 'bar', 'transaction') == b'QUEUED'
        assert clients[0].cmd('FCALL_RO', 'read', 1, 'bar') == b'QUEUED'
        assert clients[0].cmd('EXEC') == [b'OK', b'transaction']
        for shard in shards:
            eventually(shard.committed)
        for client in clients:
            client.close()
        clients.clear()
        for shard in shards:
            shard.crash_restart()
            peer = shard.client()
            try:
                assert b'[' not in peer.cmd('CLUSTER', 'NODES')
            finally:
                peer.close()
        assert cluster.fcall_ro('read', 1, 'bar') == b'transaction'
        assert cluster.fcall_ro('read', 1, 'foo') == b'value\x00\xff'
        print(f"PASS: {len(fixture['cases'])} native Function cluster wire cases (RESP{protocol}), redis-py routing/pipeline, EXEC and per-node crash recovery")
    finally:
        if cluster:
            cluster.close()
        for client in clients:
            client.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--protocol', type=int, choices=[2, 3], default=2)
    parser.add_argument('--journal', action='store_true')
    options = parser.parse_args()
    bindir = Path(subprocess.check_output([os.environ.get('PGRX_PG_CONFIG_PATH', 'pg_config'), '--bindir'], text=True).strip())
    artifact = ROOT/'target'/os.environ.get('PG_CACHE_PROFILE', 'debug')/('libpg_cache.dylib' if os.uname().sysname == 'Darwin' else 'libpg_cache.so')
    work = Path(tempfile.mkdtemp(prefix='function-cluster-integration-', dir=ROOT/'.local'))
    (work/'lib').mkdir()
    shutil.copy2(artifact, work/'lib'/('pg_cache'+artifact.suffix))
    ports = set()
    while len(ports) < 2:
        ports.add(free_port())
    nodes = [dict(id=str(i+1)*40, host='127.0.0.1', port=port, slots=[slots]) for i, (port, slots) in enumerate(zip(sorted(ports), [[0, 8191], [8192, 16383]]))]
    shards = []
    try:
        for i in range(2):
            shards.append(Shard(work, i, nodes, bindir, options.journal))
        check(shards, options.protocol)
    finally:
        for shard in shards:
            shard.stop()
        print(f'Isolated data and logs: {work}')


if __name__ == '__main__':
    main()
