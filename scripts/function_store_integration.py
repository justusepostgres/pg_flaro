#!/usr/bin/env python3
"""Verify Function client commands, atomic persistence and startup recovery."""
import argparse
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
from cluster_integration import ROOT,Shard,eventually
from integration import free_port
from function_client_compatibility import check


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--journal',action='store_true');parser.add_argument('--protocol',type=int,choices=[2,3],default=3);args=parser.parse_args()
    bindir=Path(subprocess.check_output([os.environ.get('PGRX_PG_CONFIG_PATH','pg_config'),'--bindir'],text=True).strip())
    artifact=ROOT/'target'/os.environ.get('PG_CACHE_PROFILE','debug')/('libpg_cache.dylib' if os.uname().sysname=='Darwin' else 'libpg_cache.so')
    work=Path(tempfile.mkdtemp(prefix='function-store-integration-',dir=ROOT/'.local'))
    (work/'lib').mkdir();shutil.copy2(artifact,work/'lib'/('pg_cache'+artifact.suffix))
    payload=json.loads((ROOT/'crates/cache-core/src/engine/scripting/function-dump-fixtures.json').read_text())['libraries'][2]['native']
    shard=None
    try:
        node=dict(id='1'*40,host='127.0.0.1',port=free_port(),slots=[[0,16383]])
        shard=Shard(work,0,[node],bindir,args.journal,cluster_mode=False)
        check(shard,args.protocol)
        from client_reply_compatibility import check as check_replies
        check_replies(shard,args.protocol)
        assert shard.sql("SELECT relpersistence FROM pg_class WHERE oid='cache_store.function_libraries'::regclass")=='p'
        assert shard.sql("SELECT NOT EXISTS(SELECT FROM pg_class c, aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a WHERE c.oid='cache_store.function_libraries'::regclass AND a.grantee=0)")=='t'
        shard.sql(f"INSERT INTO cache_store.function_libraries VALUES(true,decode('{payload}','hex')) ON CONFLICT(singleton) DO UPDATE SET payload=EXCLUDED.payload")
        shard.crash_restart()
        assert shard.sql("SELECT encode(payload,'hex') FROM cache_store.function_libraries")==payload
        shard.sql("UPDATE cache_store.function_libraries SET payload=decode('00ff','hex')")
        offset=shard.log.stat().st_size
        shard.stop('immediate');shard.start(wait=False)
        eventually(lambda:'invalid stored Function catalog' in shard.log.read_text()[offset:])
        try:
            connection=socket.create_connection(('127.0.0.1',shard.port),timeout=1)
        except OSError:
            pass
        else:
            connection.close();raise AssertionError('invalid catalog exposed client listener')
        shard.sql('DELETE FROM cache_store.function_libraries')
        shard.stop();shard.start()
        assert shard.sql('SELECT count(*) FROM cache_store.function_libraries')=='0'
        print(f"PASS: logged private Function catalog, crash recovery, invalid-catalog rejection and repaired startup ({'journal' if args.journal else 'direct'})")
        print(f'Isolated data and logs: {work}')
    finally:
        if shard:shard.stop()


if __name__=='__main__':main()
