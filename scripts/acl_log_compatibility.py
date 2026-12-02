"""Live Redis ACL LOG comparison using raw RESP2/RESP3 replies."""
from integration import Client, RedisError


def check(actual_port, native_port, protocol):
    admins = [Client(actual_port), Client(native_port)]
    callers = [Client(actual_port), Client(native_port)]
    clients = admins + callers
    def pair(args, endpoints=admins):
        values = [client.cmd(*args) for client in endpoints]
        if any(isinstance(value, RedisError) for value in values):
            assert all(isinstance(value, RedisError) for value in values), (args, values)
            assert str(values[0]) == str(values[1]), (args, values)
        else:
            assert values[0] == values[1], (args, values)
        return values
    def rows(client, *options):
        result = client.cmd('ACL', 'LOG', *options)
        assert isinstance(result, list), result
        records = []
        for row in result:
            assert isinstance(row, dict if protocol == 3 else list), row
            row = row if isinstance(row, dict) else dict(zip(row[::2], row[1::2]))
            assert set(row) == {b'count', b'reason', b'context', b'object', b'username', b'age-seconds', b'client-info', b'entry-id', b'timestamp-created', b'timestamp-last-updated'}
            assert isinstance(row[b'age-seconds'], float if protocol == 3 else bytes)
            assert float(row[b'age-seconds']) >= 0
            assert 0 < row[b'timestamp-created'] <= row[b'timestamp-last-updated']
            info = dict(field.split(b'=', 1) for field in row[b'client-info'].split(b' '))
            assert int(info[b'tot-mem']) > 0
            assert info[b'resp'] == str(protocol).encode()
            row['info'] = info
            records.append(row)
        return records
    def compare(*options):
        records = [rows(client, *options) for client in admins]
        def stable(row):
            return ({key: row[key] for key in [b'count', b'reason', b'context', b'object', b'username']},
                    {key: row['info'][key] for key in [b'cmd', b'user', b'resp', b'flags', b'multi', b'watch', b'argv-mem', b'multi-mem']})
        assert [stable(row) for row in records[0]] == [stable(row) for row in records[1]], records
        return records
    try:
        for client in clients:
            assert not isinstance(client.cmd('HELLO', protocol), RedisError)
        pair(('COMMAND', 'INFO', 'acl|log'))
        pair(('ACL', 'SETUSER', 'audit_reader', 'on', 'nopass', '+get', '+eval', '+multi', '+exec', '~allowed:*'))
        pair(('AUTH', 'audit_reader', ''), callers)
        pair(('ACL', 'LOG', 'RESET'))
        assert compare() == [[], []]
        for args in [('SET', 'allowed:key', 'value'), ('GET', b'forbidden\0\xff'), ('AUTH', 'missing', 'secret'),
                     ('EVAL', "redis.pcall('SET','allowed:key','v'); return redis.pcall('SET','allowed:key','v')", 0),
                     ('ACL', 'LOG'), ('ACL', 'LOG', 'RESET')]:
            pair(('ACL', 'LOG', 'RESET'))
            pair(args, callers)
            found = compare()
            assert len(found[0]) == 1, found
            assert b'secret' not in found[0][0][b'client-info']
        pair(('ACL', 'LOG', 'RESET'))
        pair(('MULTI',), callers)
        pair(('SET', 'allowed:key', 'v'), callers)
        assert compare()[0][0][b'context'] == b'multi'
        pair(('EXEC',), callers)
        pair(('EVAL', "return redis.pcall('ACL','LOG')", 0))  # NOSCRIPT, even for administrators.
        pair(('ACL', 'LOG', 'RESET'))
        for index in range(130):
            pair(('GET', f'forbidden:{index}'), callers)
        limited = compare(1000)
        assert all(len(records) == 128 for records in limited)
        assert len(compare()[0]) == 10
        assert len(compare(3)[0]) == 3
        assert compare(0) == [[], []]
        assert compare(-1) == [[], []]
        last_ids = [records[0][b'entry-id'] for records in limited]
        for value in ['+1', '01', 'x', '9223372036854775808']:
            pair(('ACL', 'LOG', value))
        pair(('ACL', 'LOG', '1', 'extra'))
        pair(('ACL', 'LOG', b'rEsEt\0suffix'))
        assert compare() == [[], []]
        pair(('GET', 'forbidden:after-reset'), callers)
        after = compare()
        assert [records[0][b'entry-id'] for records in after] == [value + 1 for value in last_ids]
        pair(('ACL', 'SETUSER', 'audit_reader', '+acl|log'))
        for caller in callers:
            assert len(rows(caller)) == 1
        pair(('ACL', 'LOG', 'RESET'), callers)
        assert compare() == [[], []]
        for admin in admins:
            assert admin.cmd('MULTI') == b'OK'
            assert admin.cmd('ACL', 'LOG', 'RESET') == b'QUEUED'
            assert admin.cmd('ACL', 'LOG') == b'QUEUED'
            assert admin.cmd('EXEC') == [b'OK', []]
        print(f'PASS: public ACL LOG records, RESP{protocol} types, permissions, grouping, 128-entry retention, reset IDs, NOSCRIPT and EXEC')
    finally:
        for admin in admins:
            try: admin.cmd('ACL', 'DELUSER', 'audit_reader')
            except (OSError, EOFError): pass
        for client in clients:
            client.close()
