"""UNLINK state, WATCH/EXEC, and RANDOMKEY membership contracts."""
import redis


def check_generic(actual, reference):
    checks = 0
    def compare(*command):
        nonlocal checks
        replies = []
        for client in (actual, reference):
            try:
                replies.append(('ok', client.execute_command(*command)))
            except redis.ResponseError as error:
                replies.append(('error', str(error)))
        assert replies[0] == replies[1], (command, replies)
        checks += 1
        return replies[0]

    compare('UNLINK')
    compare('RANDOMKEY', 'extra')
    for create in [('SET', 'generic:string', b'\0\xff'),
                   ('HSET', 'generic:hash', 'f', 'v'),
                   ('RPUSH', 'generic:list', 'a', 'b'),
                   ('SADD', 'generic:set', 'a', 'b'),
                   ('ZADD', 'generic:zset', 1, 'a')]:
        compare(*create)
        key = create[1]
        compare('PEXPIREAT', key, 4102444800000)
        compare('UNLINK', key, key, 'generic:missing')
        compare('TYPE', key)
        compare('UNLINK', key)
    compare('SET', 'generic:expired', 'v')
    compare('PEXPIREAT', 'generic:expired', 1)
    compare('UNLINK', 'generic:expired')
    for client in (actual, reference):
        client.set('generic:watch', 'v')
        with client.pipeline() as pipe:
            pipe.watch('generic:watch')
            assert client.unlink('generic:watch') == 1
            pipe.multi()
            pipe.set('generic:watch', 'bad')
            try:
                pipe.execute()
                raise AssertionError('UNLINK must invalidate WATCH')
            except redis.WatchError:
                pass
        with client.pipeline() as pipe:
            pipe.watch('generic:missing')
            assert client.unlink('generic:missing') == 0
            pipe.multi()
            pipe.get('generic:missing')
            assert pipe.execute() == [None]
        with client.pipeline() as pipe:
            pipe.hset('generic:tx', 'f', 'v')
            pipe.unlink('generic:tx', 'generic:tx')
            pipe.exists('generic:tx')
            assert pipe.execute() == [1, 1, 0]
        client.set(b'generic:\0\xff', 'v')
        keys = set(client.keys('*'))
        for _ in range(128):
            assert client.randomkey() in keys
            checks += 1
        checks += 3
    return checks


def check_scan_mutations(actual, reference):
    """Compare SCAN's continuous-presence contract, not implementation-specific pages."""
    stable = {f'scan-mutation:stable:{n}'.encode() for n in range(200)}
    transient = [f'scan-mutation:temporary:{n}' for n in range(40)]
    for client in (actual, reference):
        client.mset({key: b'v' for key in stable})
        cursor = 0
        seen = set()
        try:
            for page in range(1000):
                cursor, keys = client.scan(cursor, match='scan-mutation:stable:*', count=7, _type='string')
                assert set(keys) <= stable
                seen.update(keys)
                if cursor == 0:
                    break
                if page % 2:
                    client.delete(*transient)
                else:
                    client.mset({key: b'temporary' for key in transient})
            else:
                raise AssertionError('SCAN failed to terminate over a bounded keyspace')
            assert seen == stable, stable - seen
        finally:
            client.delete(*stable, *transient)
    return 2


def check_member_scan_mutations(actual, reference):
    stable = {f'stable:{n}'.encode() for n in range(600)}
    transient = [f'temporary:{n}'.encode() for n in range(40)]
    for client in (actual, reference):
        for kind in ('hash', 'set', 'zset'):
            key = 'scan-members:' + kind
            client.delete(key)
            if kind == 'hash': client.hset(key, mapping={m: b'v' for m in stable})
            elif kind == 'set': client.sadd(key, *stable)
            else: client.zadd(key, {m: 1 for m in stable})
            cursor, seen = 0, set()
            try:
                for page in range(1000):
                    scan = {'hash': client.hscan, 'set': client.sscan, 'zset': client.zscan}[kind]
                    cursor, members = scan(key, cursor, match='stable:*', count=7)
                    if kind == 'hash':
                        assert all(value == b'v' for value in members.values())
                        members = members.keys()
                    elif kind == 'zset':
                        assert all(score == 1 for _, score in members)
                        members = [member for member, _ in members]
                    assert set(members) <= stable
                    seen.update(members)
                    if cursor == 0: break
                    if page % 2:
                        {'hash': client.hdel, 'set': client.srem, 'zset': client.zrem}[kind](key, *transient)
                    elif kind == 'hash': client.hset(key, mapping={m: b't' for m in transient})
                    elif kind == 'set': client.sadd(key, *transient)
                    else: client.zadd(key, {m: 2 for m in transient})
                else:
                    raise AssertionError(('member scan failed to terminate', kind))
                assert seen == stable, (kind, stable - seen)
            finally:
                client.delete(key)
    return 6
