"""Live Function wire fixtures and transactional recovery checks."""
from concurrent.futures import ThreadPoolExecutor
import json
from cluster_integration import ROOT, eventually
from integration import Client, RedisError, frame
from generate_function_input_fixtures import read_frame

SOURCE = b"#!lua name=net\nredis.register_function('store',function(k,a) redis.call('SET',k[1],a[1]); return a[1] end); redis.register_function{function_name='read',flags={'no-writes'},callback=function(k,a) return redis.call('GET',k[1]) end}; redis.register_function('spin',function() while true do end end)"


def check(shard, protocol):
    def connect():
        client = Client(shard.port)
        client.socket.settimeout(15)
        assert not isinstance(client.cmd('HELLO', protocol), RedisError)
        return client

    client = connect()
    try:
        def wire(args):
            client.socket.sendall(frame(*args))
            return read_frame(client.file)
        count = 0
        for filename in ['function-management-fixtures.json', 'function-list-fixtures.json']:
            fixtures = json.loads((ROOT/'crates/cache-core/src/engine/scripting'/filename).read_text())['cases']
            for case in fixtures:
                if case.get('protocol', protocol) != protocol:
                    continue
                assert client.cmd('FUNCTION', 'FLUSH') == b'OK'
                for source in case.get('sources', case.get('initial', [])):
                    assert not isinstance(client.cmd('FUNCTION', 'LOAD', bytes.fromhex(source)), RedisError)
                args = [bytes.fromhex(value) for value in case['args']]
                actual = wire(args)
                expected = (case.get('wire3') if protocol == 3 else None) or case['wire']
                assert actual == bytes.fromhex(expected), (args, actual, expected)
                count += 1
        fixture = json.loads((ROOT/'crates/cache-core/src/engine/scripting/function-management-fixtures.json').read_text())
        assert client.cmd('FUNCTION', 'LOAD', bytes.fromhex(fixture['help_source'])) == b'help_probe'
        for case in fixture['help_calls']:
            assert wire([bytes.fromhex(arg) for arg in case['args']]) == bytes.fromhex(case['wire'])
            count += 1
        help_reply = client.cmd('FUNCTION', 'HELP')
        assert client.cmd('MULTI') == b'OK'
        assert client.cmd('FUNCTION', 'HELP') == b'QUEUED'
        assert client.cmd('EXEC') == [help_reply]
        assert client.cmd('MULTI') == b'OK'
        assert isinstance(client.cmd('FUNCTION', 'HELP', 'extra'), RedisError)
        assert str(client.cmd('EXEC')).startswith('EXECABORT')
        assert client.cmd('FUNCTION', 'FLUSH') == b'OK'
        assert client.cmd('FUNCTION', 'LOAD', SOURCE) == b'net'
        def mapping(value):
            return value if isinstance(value, dict) else dict(zip(value[::2], value[1::2]))
        def stats():
            value = mapping(client.cmd('FUNCTION', 'STATS'))
            assert mapping(mapping(value[b'engines'])[b'LUA']) == {b'libraries_count': 1, b'functions_count': 3}
            return value[b'running_script']
        assert stats() is None
        assert client.cmd('FUNCTION', 'KILL').__class__ is RedisError
        assert client.cmd('COMMAND', 'GETKEYS', 'FCALL', 'store', 1, 'atomic', 'value') == [b'atomic']
        assert client.cmd('SET', 'earlier', 'before') == b'OK'
        assert client.cmd('MULTI') == b'OK'
        assert client.cmd('FUNCTION', 'LOAD', 'REPLACE', SOURCE) == b'QUEUED'
        assert client.cmd('FCALL', 'store', 1, 'atomic', 'value') == b'QUEUED'
        assert client.cmd('EXEC') == [b'net', b'value']
        payload = client.cmd('FUNCTION', 'DUMP')
        assert shard.sql("SELECT encode(payload,'hex') FROM cache_store.function_libraries") == payload.hex()
        client.close(); shard.crash_restart(); client = connect()
        assert client.cmd('GET', 'earlier') == b'before'
        assert client.cmd('FCALL_RO', 'read', 1, 'atomic') == b'value'
        assert client.cmd('MULTI') == b'OK'
        assert client.cmd('FUNCTION', 'FLUSH', 'SYNC') == b'QUEUED'
        assert client.cmd('EXEC') == [b'OK']
        client.close(); shard.crash_restart(); client = connect()
        assert str(client.cmd('FCALL', 'read', 1, 'atomic')) == 'ERR Function not found'
        assert client.cmd('FUNCTION', 'RESTORE', payload) == b'OK'
        client.close(); shard.crash_restart(); client = connect()
        assert client.cmd('FCALL_RO', 'read', 1, 'atomic') == b'value'

        # Fail the catalog UPSERT after the data write/append in its transaction.
        # NOT VALID leaves the existing catalog available for worker recovery.
        shard.sql('ALTER TABLE cache_store.function_libraries ADD CONSTRAINT function_test_failure CHECK (false) NOT VALID')
        assert client.cmd('MULTI') == b'OK'
        assert client.cmd('FUNCTION', 'LOAD', b"#!lua name=rejected\nredis.register_function('rejected',function()return 99 end)") == b'QUEUED'
        assert client.cmd('SET', 'must-rollback', 'bad') == b'QUEUED'
        try:
            reply = client.cmd('EXEC')
        except (EOFError, OSError):
            pass
        else:
            raise AssertionError(('failed database commit exposed a reply', reply))
        client.close()
        shard.ready()
        assert 'violates check constraint "function_test_failure"' in shard.log.read_text()
        client = connect()
        assert client.cmd('GET', 'must-rollback') is None
        assert client.cmd('FUNCTION', 'LIST', 'LIBRARYNAME', 'rejected') == []
        assert client.cmd('FCALL_RO', 'read', 1, 'atomic') == b'value'
        shard.sql('ALTER TABLE cache_store.function_libraries DROP CONSTRAINT function_test_failure')
        client.close(); shard.crash_restart(); client = connect()
        assert client.cmd('GET', 'must-rollback') is None

        runner = connect()
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                running = pool.submit(runner.cmd, 'fcall', 'SPIN', 0, b'\x00\xff')
                def busy():
                    reply = client.cmd('PING')
                    return isinstance(reply, RedisError) and 'FUNCTION KILL' in str(reply)
                eventually(busy)
                assert client.cmd('AUTH', 'default', 'anything') == b'OK'
                assert str(client.cmd('AUTH', 'missing', 'anything')).startswith('WRONGPASS')
                assert client.cmd('MULTI') == b'OK'
                assert client.cmd('AUTH', 'default', 'anything') == b'QUEUED'
                assert client.cmd('DISCARD') == b'OK'
                active = mapping(stats())
                assert active[b'name'] == b'spin'
                assert active[b'command'] == [b'fcall', b'SPIN', b'0', b'\x00\xff']
                assert active[b'duration_ms'] >= 5000
                assert client.cmd('MULTI') == b'OK'
                assert client.cmd('FUNCTION', 'STATS') == b'QUEUED'
                assert client.cmd('DISCARD') == b'OK'
                assert 'FUNCTION KILL' in str(client.cmd('FUNCTION', 'HELP'))
                assert 'FUNCTION KILL' in str(client.cmd('SCRIPT', 'KILL'))
                assert client.cmd('FUNCTION', 'KILL') == b'OK'
                assert str(running.result(timeout=10)).startswith('ERR Script killed by user with SCRIPT KILL')
        finally:
            runner.close()
        assert stats() is None
        assert client.cmd('FUNCTION', 'DELETE', 'net') == b'OK'
        client.close(); shard.crash_restart(); client = connect()
        assert client.cmd('FUNCTION', 'LIST') == []
        print(f'PASS: {count} native Function wire fixtures, combined/catalog-only EXEC recovery, forced database rollback and live FUNCTION KILL (RESP{protocol})')
    finally:
        client.close()
