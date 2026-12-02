#!/usr/bin/env python3
"""Capture real Redis object access behavior before adding engine metadata."""
import json
from pathlib import Path
import subprocess
import tempfile
from integration import Client, RedisError, free_port
from cluster_integration import ROOT, eventually


def encode(value):
    if isinstance(value, RedisError): return {'error': str(value)}
    if isinstance(value, bytes): return {'hex': value.hex()}
    if isinstance(value, list): return [encode(item) for item in value]
    return value


def main():
    binary = ROOT/'.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    port = free_port(); client = None; cases = []
    setup = {
        'string': ('SET', 'key', '123'),
        'hash': ('HSET', 'key', 'field', 'value'),
        'list': ('RPUSH', 'key', 'value'),
        'set': ('SADD', 'key', 'value'),
        'zset': ('ZADD', 'key', '1', 'value'),
    }
    commands = {
        'string': [('OBJECT','IDLETIME','key'), ('OBJECT','FREQ','key'), ('GET','key'), ('MGET','key','missing'), ('EXISTS','key'),
            ('TYPE','key'), ('TTL','key'), ('PTTL','key'), ('EXPIRETIME','key'),
            ('PEXPIRETIME','key'), ('DUMP','key'), ('STRLEN','key'), ('GETRANGE','key',0,-1),
            ('GETBIT','key',0), ('BITCOUNT','key'), ('TOUCH','key'), ('KEYS','*'),
            ('SCAN',0), ('RANDOMKEY',), ('DBSIZE',), ('MEMORY','USAGE','key'),
            ('OBJECT','ENCODING','key'), ('OBJECT','REFCOUNT','key'),
            ('SET','key','replacement'), ('SET','key','replacement','NX'),
            ('SET','key','replacement','XX'), ('SET','key','replacement','GET'),
            ('SET','key','replacement','NX','GET'), ('SET','key','replacement','KEEPTTL'),
            ('SET','key','replacement','PX','bad'), ('SET','key','replacement','PX',0),
            ('SETEX','key',10,'replacement'), ('PSETEX','key',10000,'replacement'),
            ('GETEX','key'), ('GETEX','key','PERSIST'), ('GETEX','key','PX',10000),
            ('GETEX','key','PX','bad'), ('GETEX','key','PX',0), ('GETEX','key','invalid'),
            ('INCR','key'), ('DECR','key'), ('INCRBY','key',0), ('INCRBY','key','bad'),
            ('DECRBY','key','-9223372036854775808'), ('INCRBY','key','9223372036854775807'),
            ('INCRBYFLOAT','key','0.5'), ('INCRBYFLOAT','key','bad'),
            ('APPEND','key','4'), ('APPEND','key',''),
            ('EXPIRE','key',100), ('EXPIRE','key',100,'XX'), ('EXPIRE','key','bad'),
            ('EXPIRE','key',100,'invalid'), ('PEXPIREAT','key',1), ('PERSIST','key'),
            ('RENAME','key','key'), ('RENAMENX','key','key'), ('COPY','key','key'), ('HGET','key','field'),
            ('GETDEL','key'), ('GETSET','key','replacement'), ('SETNX','key','replacement'),
            ('MSETNX','missing','one','key','two'), ('MSETNX','dest','one','dest','two'), ('MSET','key','one','key','two'),
            ('MSET','dest','one','dest','two'), ('MSET','key','one','dest','two'),
            ('MSET','key','one','invalid'),
            ('SETRANGE','key',1,'x'), ('SETRANGE','key',1,''), ('SETRANGE','key','bad','x'),
            ('SETRANGE','key',-1,'x'), ('GET','key','extra'), ('RENAME','key','dest'), ('COPY','key','dest'),
            ('WATCH','key'), ('EVAL',"return redis.call('GET',KEYS[1])",1,'key'),
            ('EVAL',"return redis.call('TOUCH',KEYS[1])",1,'key')],
        'hash': [('HGET','key','field'), ('HLEN','key'), ('HGETALL','key'),
            ('HEXISTS','key','field'), ('HSCAN','key',0), ('HRANDFIELD','key'),
            ('HSET','key','field','replacement'), ('HGET','key','missing'),
            ('HSET','key','field','value','extra'), ('HINCRBY','key','field','bad'),
            ('HINCRBY','key','field','1'), ('HSCAN','key','bad'),
            ('HSCAN','key',0,'COUNT','bad'), ('HRANDFIELD','key','bad'),
            ('HRANDFIELD','key',1,'bad'), ('GETSET','key','replacement'), ('GETDEL','key'),
            ('SETNX','key','replacement'), ('SETRANGE','key',1,'x'),
            ('SET','key','replacement'), ('SET','key','replacement','GET'),
            ('SET','key','replacement','NX','GET'), ('GETEX','key','PX','bad'), ('INCR','key'), ('INCRBY','key','bad'),
            ('DECRBY','key','-9223372036854775808'), ('APPEND','key','x'),
            ('INCRBYFLOAT','key','bad'), ('HINCRBYFLOAT','key','field','bad'),
            ('MSET','key','one','key','two'), ('HINCRBYFLOAT','key','field','1'), ('HINCRBYFLOAT','key','new','1')],
        'list': [('LLEN','key'), ('LINDEX','key',0), ('LRANGE','key',0,-1), ('RPUSH','key','new'),
            ('LINDEX','key','bad'), ('LRANGE','key','bad',-1), ('LSET','key','bad','new'),
            ('LSET','key',99,'new'), ('LSET','key',0,'new'), ('LREM','key','bad','value'),
            ('LREM','key',0,'missing'), ('LTRIM','key','bad',-1), ('LTRIM','key',0,-1),
            ('LPOP','key','bad'), ('LPOP','key',0), ('LPOS','key','value','RANK','bad'),
            ('LINSERT','key','invalid','value','new'), ('LINSERT','key','BEFORE','missing','new'),
            ('LMOVE','key','key','RIGHT','LEFT'), ('RPOPLPUSH','key','key'),
            ('LMOVE','key','dest','RIGHT','LEFT'), ('LMOVE','missing','key','RIGHT','LEFT'),
            ('LMOVE','key','dest','invalid','LEFT'), ('LINDEX','missing','bad'), ('LSET','missing','bad','new'), ('LMPOP',2,'missing','key','LEFT'), ('ZMPOP',1,'key','MIN'), ('LMPOP',1,'key','LEFT','COUNT','bad')],
        'set': [('SCARD','key'), ('SMEMBERS','key'), ('SISMEMBER','key','value'), ('SSCAN','key',0),
            ('SADD','key','value'), ('SADD','key','new'), ('SREM','key','missing'),
            ('SMOVE','key','key','value'), ('SMOVE','key','key','missing'),
            ('SMOVE','key','dest','value'), ('SMOVE','missing','key','value'),
            ('SMISMEMBER','key','value','missing'),
            ('SUNION','key','key'), ('SINTER','key','key'), ('SDIFF','key','key'),
            ('SINTER','missing','key'), ('SDIFF','missing','key'),
            ('SINTERCARD',2,'key','key'), ('SINTERCARD',2,'missing','key'),
            ('SINTERCARD',1,'key','LIMIT','bad'), ('SINTERCARD',1,'key','LIMIT',0),
            ('SUNIONSTORE','dest','key','key'), ('SINTERSTORE','dest','key','key'),
            ('SDIFFSTORE','dest','key','missing'), ('SUNIONSTORE','key','key')],
        'zset': [('ZCARD','key'), ('ZSCORE','key','value'), ('ZRANGE','key',0,-1), ('ZSCAN','key',0),
            ('ZADD','key',2,'value'), ('ZADD','key','bad','value'), ('ZADD','key','NX',2,'value'),
            ('ZADD','key','NX','XX',2,'value'), ('ZINCRBY','key','bad','value'), ('ZINCRBY','key',0,'value'),
            *[('ZINCRBY','key',option,'value') for option in ('NX','XX','GT','LT','CH','INCR','nx')],
            ('ZCOUNT','key','bad',2), ('ZLEXCOUNT','key','bad','+'),
            ('ZRANGE','key','bad',-1), ('ZRANGE','key',0,-1,'invalid'),
            ('ZRANGEBYSCORE','key','bad',2), ('ZREMRANGEBYSCORE','key','bad',2),
            ('ZREMRANGEBYRANK','key','bad',2), ('ZREMRANGEBYLEX','key','bad','+'),
            ('ZPOPMIN','key','bad'), ('ZPOPMIN','key',0), ('ZRANK','key','value','bad'),
            ('ZMSCORE','key','value','missing'), ('ZREM','key','missing'),
            ('ZUNION',2,'key','key'), ('ZINTER',2,'missing','key'), ('ZDIFF',2,'key','key'),
            ('ZINTERCARD',2,'key','key'), ('ZINTERCARD',1,'key','LIMIT','bad'),
            ('ZUNION',1,'key','WEIGHTS','bad'), ('ZUNION',1,'key','invalid'),
            ('ZUNIONSTORE','dest',2,'key','key'), ('ZINTERSTORE','dest',2,'key','key'),
            ('ZDIFFSTORE','dest',2,'key','missing'), ('ZUNIONSTORE','key',1,'key'),
            ('ZRANGESTORE','dest','key',0,-1), ('ZRANGESTORE','key','key',0,-1),
            ('ZRANGESTORE','dest','key','bad',-1), ('ZMPOP',2,'missing','key','MIN'), ('LMPOP',1,'key','LEFT'), ('ZMPOP',1,'key','MIN','COUNT','bad')],
    }
    field_expiry_probes = [
        ('HEXPIRE','key',100,'FIELDS',1,'field'), ('HEXPIRE','key',100,'XX','FIELDS',1,'field'),
        ('HEXPIRE','key','bad','FIELDS',1,'field'), ('HEXPIRE','key',100,'invalid',1,'field'),
        ('HPEXPIRE','key',10000,'FIELDS',1,'field'), ('HEXPIREAT','key',1,'FIELDS',1,'field'),
        ('HPEXPIREAT','key',1,'FIELDS',1,'field'), ('HTTL','key','FIELDS',1,'field'),
        ('HPTTL','key','FIELDS',1,'field'), ('HEXPIRETIME','key','FIELDS',1,'field'),
        ('HPEXPIRETIME','key','FIELDS',1,'field'), ('HTTL','key','FIELDS','bad','field'),
        ('HPERSIST','key','FIELDS',1,'field'), ('HPERSIST','key','invalid',1,'field'),
        ('HGETEX','key','FIELDS',1,'field'), ('HGETEX','key','PX',10000,'FIELDS',1,'field'),
        ('HGETEX','key','PX','bad','FIELDS',1,'field'), ('HGETEX','key','PERSIST','FIELDS',1,'field'),
        ('HSETEX','key','FIELDS',1,'field','new'), ('HSETEX','key','FNX','FIELDS',1,'field','new'),
        ('HSETEX','key','PX','bad','FIELDS',1,'field','new'), ('HSETEX','key','invalid','FIELDS',1,'field','new')]
    commands['hash'] += field_expiry_probes
    commands['string'] += field_expiry_probes
    setup['sort_list'] = ('RPUSH','key','key','key')
    commands['sort_list'] = [('SORT','key','ALPHA'), ('SORT_RO','key','ALPHA'),
        ('SORT','key','invalid'), ('SORT','key','BY','*','GET','*'),
        ('SORT','key','BY','*','GET','*','STORE','key'),
        ('SORT','key','ALPHA','STORE','dest'), ('SORT','key','ALPHA','LIMIT',0,0,'STORE','key')]
    setup['sort_external'] = (('RPUSH','key','dest','dest'), ('SET','dest','2'))
    setup['sort_hash'] = (('RPUSH','key','dest','dest'), ('HSET','dest','field','2'))
    setup['sort_error'] = (('RPUSH','key','bad','dest'), ('SET','bad','invalid'), ('SET','dest','2'))
    commands['sort_external'] = [('SORT','key','BY','*','GET','*'), ('SORT','key','BY','*','GET','*','STORE','dest')]
    commands['sort_hash'] = [('SORT','key','BY','*->field','GET','*->field'), ('SORT','key','BY','*->field','GET','*->field','STORE','dest')]
    commands['sort_error'] = [('SORT','key','BY','*'), ('SORT','key','BY','*','STORE','dest')]
    setup['geo'] = ('GEOADD','key',13.36,38.11,'value')
    commands['geo'] = [('GEOPOS','key','value'), ('GEOHASH','key','value'),
        ('GEODIST','key','value','value'), ('GEODIST','key','value','value','bad'),
        ('GEOADD','key',13.36,38.11,'value'), ('GEOADD','key','bad',38.11,'value'),
        ('GEOADD','key','NX','XX',13.36,38.11,'value'),
        ('GEOSEARCH','key','FROMMEMBER','value','BYRADIUS',100,'km'),
        ('GEOSEARCH','key','FROMMEMBER','value','BYRADIUS','bad','km'),
        ('GEOSEARCH','key','FROMMEMBER','missing','BYRADIUS',100,'km'),
        ('GEOSEARCHSTORE','dest','key','FROMMEMBER','value','BYRADIUS',100,'km'),
        ('GEOSEARCHSTORE','key','key','FROMMEMBER','value','BYRADIUS',100,'km'),
        ('GEORADIUS','key',13.36,38.11,100,'km','STORE','key'),
        ('GEORADIUS_RO','key',13.36,38.11,100,'km'),
        ('GEORADIUSBYMEMBER','key','value',100,'km','STOREDIST','dest'),
        ('GEORADIUSBYMEMBER_RO','key','value',100,'km'),
        ('GEOSEARCHSTORE','key','missing','FROMLONLAT',0,0,'BYRADIUS',1,'km')]
    commands['hash'] += [('GEOPOS','key','value'), ('GEOSEARCH','key','invalid'),
        ('GEOADD','key','bad',0,'value'), ('GEODIST','key','a','b','bad')]
    setup['hll'] = ('PFADD','key','one','two')
    commands['hll'] = [('PFADD','key','one'), ('PFADD','key','new'), ('PFADD','key'),
        ('PFCOUNT','key'), ('PFCOUNT','key','key'), ('PFCOUNT','missing','key'),
        ('PFMERGE','key','key'), ('PFMERGE','dest','key','key'),
        ('PFDEBUG','ENCODING','key'), ('PFDEBUG','TODENSE','key'), ('PFDEBUG','invalid','key')]
    for kind in ['string','hash']:
        commands[kind] += [('LCS','key','key'), ('LCS','missing','key','LEN'),
            ('LCS','key','key','invalid'), ('PFCOUNT','key'), ('PFADD','key','new'),
            ('PFDEBUG','ENCODING','key')]
    commands['string'] += [
        ('RESTORE','key',0,'$payload'), ('RESTORE','key',0,'$payload','REPLACE'),
        ('RESTORE','key',0,'$payload','REPLACE','IDLETIME',100),
        ('RESTORE','key',0,'$payload','REPLACE','IDLETIME',0),
        ('RESTORE','key',0,'$payload','REPLACE','IDLETIME',16777216),
        ('RESTORE','key',0,'$payload','REPLACE','IDLETIME',9223372036854775807),
        ('RESTORE','key',0,'$payload','REPLACE','FREQ',42),
        ('RESTORE','key',0,'$payload','REPLACE','FREQ',255),
        ('RESTORE','key',0,'$payload','REPLACE','FREQ',1,'FREQ',7),
        ('RESTORE','key',0,'$payload','REPLACE','IDLETIME',100,'IDLETIME',7),
        ('RESTORE','key',0,'$payload','REPLACE','IDLETIME','bad'),
        ('RESTORE','key',0,'$payload','REPLACE','FREQ',256),
        ('RESTORE','key',-1,'$payload','REPLACE'),
        ('RESTORE','key',0,'invalid','REPLACE'),
        ('RESTORE','key',1,'$payload','REPLACE','ABSTTL'),
        ('RESTORE','dest',0,'$payload','FREQ',42),
    ]
    setup['string_pair'] = ('MSET','key','123','dest','other')
    commands['string_pair'] = [('RENAME','key','dest'), ('RENAMENX','key','dest'),
        ('COPY','key','dest'), ('COPY','key','dest','REPLACE'),
        ('RENAME','missing','dest'), ('COPY','missing','dest')]
    bitmap_probes = [
        ('GETBIT','key',0), ('GETBIT','key','bad'), ('SETBIT','key',0,1),
        ('SETBIT','key',0,0), ('SETBIT','key',0,'bad'), ('SETBIT','key','bad',1),
        ('BITCOUNT','key'), ('BITCOUNT','key','bad',2), ('BITCOUNT','key',0,2,'bad'),
        ('BITPOS','key',1), ('BITPOS','key','bad'), ('BITPOS','key',1,0,2,'bad'),
        ('BITFIELD','key'), ('BITFIELD','key','GET','u8',0),
        ('BITFIELD','key','SET','u8',0,42), ('BITFIELD','key','GET','bad',0),
        ('BITFIELD_RO','key','GET','u8',0), ('BITFIELD_RO','key','SET','u8',0,42),
        ('BITOP','OR','dest','key','key'), ('BITOP','OR','key','key','key'),
        ('BITOP','OR','key','missing'), ('BITOP','invalid','dest','key')]
    commands['string'] += bitmap_probes
    commands['hash'] += bitmap_probes
    setup['list_many'] = ('RPUSH', 'key', 'one', 'two')
    setup['zset_many'] = ('ZADD', 'key', 1, 'one', 2, 'two')
    commands['list_many'] = [('LMPOP',2,'missing','key','LEFT'), ('LMPOP',2,'key','key','RIGHT')]
    commands['zset_many'] = [('ZMPOP',2,'missing','key','MIN'), ('ZMPOP',2,'key','key','MAX')]
    commands['list_many'] += [('BLPOP','missing','key',0), ('BRPOP','key','key',0),
        ('BLMPOP',0,2,'missing','key','LEFT'), ('BZPOPMIN','key',0),
        ('BLPOP','key','bad'), ('BLMOVE','key','key','RIGHT','LEFT',0)]
    commands['zset_many'] += [('BZPOPMIN','missing','key',0), ('BZPOPMAX','key','key',0),
        ('BZMPOP',0,2,'missing','key','MIN'), ('BLPOP','key',0), ('BZPOPMIN','key','bad'), ('BLMOVE','key','key','RIGHT','LEFT',0), ('BRPOPLPUSH','key','key',0)]
    setup['copied_string'] = (('SET','key','value'), ('COPY','key','dest'))
    setup['copied_hash'] = (('HSET','key','field','value'), ('COPY','key','dest'))
    setup['large_string'] = ('SET','key','x'*1000)
    for kind in setup:
        commands.setdefault(kind, []).extend([('OBJECT','REFCOUNT','key'), ('OBJECT','REFCOUNT','missing')])
        if kind.startswith('copied_'):
            commands[kind].append(('OBJECT','REFCOUNT','dest'))
    with tempfile.TemporaryDirectory(prefix='access-metadata-', dir=ROOT/'.local') as work:
        with (Path(work)/'redis.log').open('wb') as log:
            process = subprocess.Popen([str(binary),'--bind','127.0.0.1','--port',str(port),'--save','','--appendonly','no'], stdout=log, stderr=log)
        try:
            holders = []
            def ready():
                try: holders.append(Client(port)); return True
                except OSError: return False
            eventually(ready); client = holders[0]
            for policy, metric, option, initial in [('noeviction','IDLETIME','IDLETIME',1000), ('allkeys-lfu','FREQ','FREQ',100)]:
                assert client.cmd('CONFIG','SET','maxmemory-policy',policy) == b'OK'
                assert client.cmd('CONFIG','SET','lfu-log-factor',0,'lfu-decay-time',0) == b'OK'
                for no_touch in [False, True]:
                    client.cmd('CLIENT','NO-TOUCH','ON' if no_touch else 'OFF')
                    for kind, probes in commands.items():
                        for command in probes:
                            client.cmd('UNWATCH'); client.cmd('FLUSHDB')
                            setup_commands = setup[kind] if isinstance(setup[kind][0], tuple) else (setup[kind],)
                            for setup_command in setup_commands:
                                result = client.cmd(*setup_command)
                                assert not isinstance(result, RedisError), result
                            payload = client.cmd('DUMP','key')
                            assert client.cmd('RESTORE','key',0,payload,'REPLACE',option,initial) == b'OK'
                            before = client.cmd('OBJECT',metric,'key')
                            if metric == 'IDLETIME': assert 1000 <= before <= 1002
                            else: assert before == initial
                            destination_before = client.cmd('OBJECT',metric,'dest')
                            actual_command = tuple(payload if arg == '$payload' else arg for arg in command)
                            reply = client.cmd(*actual_command)
                            after = client.cmd('OBJECT',metric,'key')
                            destination = client.cmd('OBJECT',metric,'dest')
                            cases.append({'policy':policy, 'no_touch':no_touch, 'kind':kind,
                                'setup':[str(arg).encode().hex() for arg in setup_commands[0]],
                                'extra_setup':[[str(arg).encode().hex() for arg in command] for command in setup_commands[1:]],
                                'args':[(arg if isinstance(arg,bytes) else str(arg).encode()).hex() for arg in actual_command],
                                'before':before, 'after':after, 'destination':destination, 'destination_before':destination_before,
                                'reply':encode(reply)})
            client.cmd('CLIENT','NO-TOUCH','OFF')
            frequency_cases = []
            client.cmd('FLUSHDB'); client.cmd('SET', 'key', 'value')
            payload = client.cmd('DUMP', 'key')
            for initial in range(256):
                client.cmd('RESTORE','key',0,payload,'REPLACE','FREQ',initial)
                client.cmd('GET','key')
                frequency_cases.append({'initial':initial,'after':client.cmd('OBJECT','FREQ','key')})
        finally:
            if client: client.close()
            process.terminate(); process.wait(timeout=10)
    target = ROOT/'crates/cache-core/src/engine/access-metadata-fixtures.json'
    target.write_text(json.dumps({'redis_version':'8.2.11','lfu_log_factor':0,'lfu_decay_time':0,'cases':cases,'frequency_cases':frequency_cases}, indent=2)+'\n')
    print(f'Captured {len(cases)} native access observations across LRU/LFU and NO-TOUCH modes')


if __name__ == '__main__': main()
