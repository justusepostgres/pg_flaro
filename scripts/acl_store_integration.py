#!/usr/bin/env python3
"""Check private WAL-logged ACL storage and fail-closed invalid-catalog recovery."""
import argparse
import copy
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
from cluster_integration import ROOT, Shard, eventually
from integration import free_port


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--journal', action='store_true')
    args = parser.parse_args()
    bindir = Path(subprocess.check_output([
        os.environ.get('PGRX_PG_CONFIG_PATH', 'pg_config'), '--bindir'], text=True).strip())
    artifact = ROOT / 'target' / os.environ.get('PG_CACHE_PROFILE', 'debug') / (
        'libpg_cache.dylib' if os.uname().sysname == 'Darwin' else 'libpg_cache.so')
    work = Path(tempfile.mkdtemp(prefix='acl-store-integration-', dir=ROOT / '.local'))
    (work / 'lib').mkdir()
    shutil.copy2(artifact, work / 'lib' / ('pg_cache' + artifact.suffix))
    commands = json.loads((ROOT / 'crates/cache-core/src/acl/command-catalog.json').read_text())
    payload = dict(version=2, command_catalog='redis-8.2.11', users=[dict(
        name=list(b'default'), user=dict(enabled=True, nopass=True, sanitize_payload=True,
        password_hashes=[], root=dict(all_channels=True, commands=dict(future=True, rules=[], allowed=sorted(commands['commands']),
        first_args=[]), key_rules=[list(b'allkeys')]), selectors=[]))])
    shard = None
    try:
        node = dict(id='1' * 40, host='127.0.0.1', port=free_port(), slots=[[0, 16383]])
        shard = Shard(work, 0, [node], bindir, args.journal, cluster_mode=False)
        assert shard.sql("SELECT relpersistence FROM pg_class WHERE oid='cache_store.acl_catalog'::regclass") == 'p'
        assert shard.sql("SELECT NOT EXISTS(SELECT FROM pg_class c, aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a WHERE c.oid='cache_store.acl_catalog'::regclass AND a.grantee=0)") == 't'

        def inject(raw):
            shard.sql(f"INSERT INTO cache_store.acl_catalog VALUES(true,decode('{raw.hex()}','hex')) ON CONFLICT(singleton) DO UPDATE SET payload=EXCLUDED.payload")

        raw = json.dumps(payload).encode()
        inject(raw)
        shard.crash_restart()
        assert shard.sql("SELECT encode(payload,'hex') FROM cache_store.acl_catalog") == raw.hex()
        legacy = copy.deepcopy(payload)
        legacy['version'] = 1
        legacy_root = legacy['users'][0]['user']['root']
        legacy_root.pop('all_channels')
        legacy_root['commands'].pop('future')
        legacy_root['commands'].pop('rules')
        for invalid, error in [(b'\x00\xff', 'invalid stored ACL catalog'),
                               (json.dumps(legacy).encode(), 'invalid stored ACL catalog')]:
            inject(invalid)
            offset = shard.log.stat().st_size
            shard.stop('immediate')
            shard.start(wait=False)
            eventually(lambda: error in shard.log.read_text()[offset:])
            try:
                connection = socket.create_connection(('127.0.0.1', shard.port), timeout=1)
            except OSError:
                pass
            else:
                connection.close()
                raise AssertionError('unsafe ACL catalog exposed client listener')
            shard.sql('DELETE FROM cache_store.acl_catalog')
            shard.stop()
            shard.start()
        print(f"PASS: private logged ACL catalog, crash recovery, corrupt/legacy startup rejection and repair ({'journal' if args.journal else 'direct'})")
        print(f'Isolated data and logs: {work}')
    finally:
        if shard:
            shard.stop()


if __name__ == '__main__':
    main()
