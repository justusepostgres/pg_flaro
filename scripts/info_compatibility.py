"""Native comparisons for the implemented INFO fields and section selection."""
from client_info_compatibility import WireClient
from integration import RedisError, frame
from cluster_integration import eventually
from object_compatibility import normalized


def body(reply):
    if isinstance(reply, tuple):
        assert reply[0] == b'txt', reply
        return reply[1]
    assert isinstance(reply, bytes), reply
    return reply


def fields(reply):
    from redis._parsers.helpers import parse_info
    return parse_info(body(reply))


def check_network_bytes(admin, protocol):
    # INFO includes its request but cannot include its own unwritten reply.
    def wire_size(reply):
        payload = body(reply)
        size = len(payload) + (4 if protocol == 3 else 0)
        return 1 + len(str(size)) + 2 + size + 2
    previous = admin.cmd('INFO', 'stats')
    for payload in [b'', b'binary\0payload', b'x' * 500000]:
        request = frame('ECHO', payload)
        # Fragment a request across sends; only socket bytes count, not commands.
        admin.socket.sendall(request[:7])
        admin.socket.sendall(request[7:])
        assert admin.read() == payload
        current = admin.cmd('INFO', 'stats')
        before, after = fields(previous), fields(current)
        assert after['total_net_input_bytes'] - before['total_net_input_bytes'] == len(request) + len(frame('INFO', 'stats'))
        echo_size = 1 + len(str(len(payload))) + 2 + len(payload) + 2
        assert after['total_net_output_bytes'] - before['total_net_output_bytes'] == wire_size(previous) + echo_size
        previous = current


def check_command_totals(admins):
    scenarios = [
        [('PING',)], [('GET',)], [('unknown-command',)],
        [('SET', 'info-counter-key', 'value'), ('INCR', 'info-counter-key')],
        [('MULTI',), ('PING',), ('GET', 'info-counter-key'), ('EXEC',)],
        [('MULTI',), ('PING',), ('DISCARD',)],
        [('MULTI',), ('GET',), ('EXEC',)],
        [('EVAL_RO', "redis.call('PING'); return redis.call('GET','info-counter-key')", 0)],
        [('EVAL', "return redis.pcall('INCR','info-counter-key')", 0)],
        [('EVAL_RO', "return redis.call('unknown-command')", 0)],
        [('BLPOP', 'info-counter-missing', .01)],
    ]
    for commands in scenarios:
        deltas = []
        for admin in admins:
            before = fields(admin.cmd('INFO', 'stats'))['total_commands_processed']
            for args in commands: admin.cmd(*args)
            after = fields(admin.cmd('INFO', 'stats'))['total_commands_processed']
            deltas.append(after - before)
        assert deltas[0] == deltas[1], (commands, deltas)


def check_resetstat(admins):
    observations = []
    for admin in admins:
        connected = fields(admin.cmd('INFO', 'clients'))['connected_clients']
        assert admin.cmd('PING') == b'PONG'
        assert admin.cmd('CONFIG', 'RESETSTAT') == b'OK'
        stats = fields(admin.cmd('INFO', 'stats'))
        assert stats['total_commands_processed'] == 1, stats
        assert stats['total_connections_received'] == 0, stats
        assert stats['rejected_connections'] == stats['evicted_clients'] == 0, stats
        assert stats['total_net_input_bytes'] == len(frame('INFO', 'stats')), stats
        assert stats['total_net_output_bytes'] == len(b'+OK\r\n'), stats
        assert fields(admin.cmd('INFO', 'clients'))['connected_clients'] == connected
        replies = []
        for command in [('CONFIG','RESETSTAT','extra'),
                        ('EVAL', "return redis.call('CONFIG','RESETSTAT')", 0),
                        ('MULTI',), ('CONFIG','RESETSTAT'), ('DISCARD',)]:
            replies.append(normalized(admin.cmd(*command)))
        observations.append(replies)
        assert admin.cmd('MULTI') == b'OK'
        for command in [('PING',), ('CONFIG','RESETSTAT'), ('PING',), ('INFO','stats')]:
            assert admin.cmd(*command) == b'QUEUED'
        result = admin.cmd('EXEC')
        assert result[:3] == [b'PONG', b'OK', b'PONG'], result
        assert fields(result[3])['total_commands_processed'] == 2, result
        assert fields(result[3])['total_connections_received'] == 0, result
        assert fields(admin.cmd('INFO','stats'))['total_commands_processed'] == 4
    assert observations[0] == observations[1], observations


def check_keyspace(admins):
    keys = ['info-space-plain', 'info-space-expiring', 'info-space-hash']
    observations = []
    for index, admin in enumerate(admins):
        admin.cmd('DEL', *keys)
        def counts():
            db = fields(admin.cmd('INFO', 'keyspace')).get('db0', {})
            assert db.get('avg_ttl', 0) >= 0, db
            return tuple(db.get(name, 0) for name in ['keys', 'expires', 'subexpiry'])
        base = counts()
        try:
            admin.cmd('SET', keys[0], 'value')
            admin.cmd('SET', keys[1], 'value', 'PX', 600000)
            admin.cmd('HSET', keys[2], 'a', '1', 'b', '2')
            admin.cmd('HPEXPIRE', keys[2], 600000, 'FIELDS', 2, 'a', 'b')
            delta = tuple(a-b for a,b in zip(counts(), base))
            assert delta == (3, 1, 1), delta
            admin.cmd('MULTI')
            admin.cmd('PERSIST', keys[1])
            admin.cmd('HPERSIST', keys[2], 'FIELDS', 2, 'a', 'b')
            admin.cmd('INFO', 'keyspace')
            result = admin.cmd('EXEC')
            staged = fields(result[2])['db0']
            observations.append(tuple(staged[name]-b for name,b in zip(['keys','expires','subexpiry'],base)))
            assert observations[-1][:2] == (3, 0), observations
            # Native HPERSIST leaves a stale global HFE bucket until maintenance;
            # our exact deadline index removes it immediately (documented difference).
            assert observations[-1][2] == (0 if index == 0 else 1), observations
        finally:
            admin.cmd('DEL', *keys)
        assert counts() == base
    assert observations[0][:2] == observations[1][:2]


def check_cpu(admins):
    import re
    reports = [body(admin.cmd('INFO', 'CPU')) for admin in admins]
    names = []
    for report in reports:
        lines = report.splitlines()[1:]
        assert all(re.fullmatch(rb'used_cpu_(sys|user)(_children|_main_thread)?:[0-9]+\.[0-9]{6}', line) for line in lines), report
        names.append([line.split(b':', 1)[0] for line in lines])
    assert names[0] == names[1], names
    for admin, report in zip(admins, reports):
        before = fields(report)
        # Include real CPU work, then verify cumulative accounting in Lua too.
        result = admin.cmd('EVAL_RO', "local n=0; for i=1,100000 do n=n+i end; return redis.call('INFO','cpu')", 0)
        after = fields(result)
        assert after.keys() == before.keys()
        assert all(after[name] >= value for name, value in before.items()), (before, after)
        assert after['used_cpu_user'] > before['used_cpu_user'], (before, after)
        admin.cmd('MULTI')
        admin.cmd('INFO', 'cpu')
        assert fields(admin.cmd('EXEC')[0]).keys() == before.keys()


def check_mode(admin, enabled):
    expected = {'cluster_enabled': int(enabled), 'redis_mode': 'cluster' if enabled else 'standalone'}
    def verify(reply):
        report = fields(reply)
        assert {name: report[name] for name in expected} == expected, report
    verify(admin.cmd('INFO', 'server', 'cluster'))
    for script in ["return redis.call('INFO','server','cluster')",
                   "redis.setresp(3); return redis.call('INFO','server','cluster')"]:
        verify(admin.cmd('EVAL_RO', script, 0))
    admin.cmd('MULTI')
    admin.cmd('INFO', 'server', 'cluster')
    admin.cmd('EVAL_RO', "return redis.call('INFO','server','cluster')", 0)
    for reply in admin.cmd('EXEC'): verify(reply)


def check_identity(admin, port):
    import re
    import time
    before = fields(admin.cmd('INFO', 'server'))
    assert re.fullmatch('[0-9a-f]{40}', before['run_id']), before
    assert before['process_id'] > 0 and before['arch_bits'] in (32, 64), before
    assert before['tcp_port'] == port, before
    assert before['uptime_in_days'] == before['uptime_in_seconds'] // 86400, before
    assert abs(before['server_time_usec'] - time.time_ns()//1000) < 5_000_000, before
    assert admin.cmd('CONFIG', 'RESETSTAT') == b'OK'
    admin.cmd('MULTI'); admin.cmd('INFO','server')
    reports = [fields(admin.cmd('EXEC')[0]),
               fields(admin.cmd('EVAL_RO', "return redis.call('INFO','server')", 0))]
    for report in reports:
        for key in ['run_id','process_id','arch_bits','tcp_port']:
            assert report[key] == before[key], (key, before, report)
        assert report['uptime_in_seconds'] >= before['uptime_in_seconds']


def check(actual_port, native_port, protocol):
    admins = [WireClient(port) for port in [actual_port, native_port]]
    caps = [admin.cmd('CONFIG', 'GET', 'maxclients')[1] for admin in admins]
    peers = []
    try:
        for admin in admins:
            admin.cmd('HELLO', protocol)
            admin.cmd('CLIENT', 'NO-EVICT', 'ON')
            admin.cmd('CONFIG', 'SET', 'maxclients', 128)
        for admin, port in zip(admins, [actual_port, native_port]):
            check_mode(admin, False)
            check_identity(admin, port)
        check_cpu(admins)
        check_keyspace(admins)
        check_command_totals(admins)
        check_resetstat(admins)
        metadata = [normalized(admin.cmd('COMMAND', 'INFO', 'info')) for admin in admins]
        assert metadata[0] == metadata[1], metadata
        for selection in [(), ('clients',), ('MEMORY',), ('stats', 'CLIENTS', 'stats'),
                          ('unknown',), ('keyspace',), ('server',), ('CLUSTER',), ('CPU',), ('cpu', 'clients', 'cpu'), ('default',), ('all',), ('everything',),
                          (b'clients\0ignored',), ('stats', 'unknown')]:
            replies = [admin.cmd('INFO', *selection) for admin in admins]
            assert all(isinstance(reply, tuple if protocol == 3 else bytes) for reply in replies)
            actual_headers = [line for line in body(replies[0]).splitlines() if line.startswith(b'#')]
            native_headers = [line for line in body(replies[1]).splitlines() if line in [b'# Server', b'# Clients', b'# Memory', b'# Stats', b'# CPU', b'# Cluster', b'# Keyspace']]
            assert actual_headers == native_headers, (selection, actual_headers, native_headers)
        for admin in admins:
            check_network_bytes(admin, protocol)
            listed = admin.cmd('CLIENT', 'LIST')
            count = len(body(listed).splitlines())
            clients = fields(admin.cmd('INFO', 'clients'))
            assert clients['connected_clients'] == count, (clients, count)
            assert clients['maxclients'] == 128
            assert clients['blocked_clients'] == 0
            memory = fields(admin.cmd('INFO', 'memory'))
            assert memory['used_memory_dataset'] >= 0
            assert memory['maxmemory'] >= 0
            assert memory['maxmemory_policy'] == 'noeviction'
            for script in ["return redis.call('INFO','clients')", "redis.setresp(3); return redis.call('INFO','clients')"]:
                report = fields(admin.cmd('EVAL_RO', script, 0))
                assert report['connected_clients'] == count and report['maxclients'] == 128, report
            admin.cmd('MULTI')
            for args in [('INFO', 'clients'), ('CONFIG', 'SET', 'maxclients', 129),
                         ('INFO', 'clients'), ('CONFIG', 'SET', 'maxclients', 128)]:
                assert admin.cmd(*args) == b'QUEUED'
            result = admin.cmd('EXEC')
            assert fields(result[0])['maxclients'] == 128
            assert fields(result[2])['maxclients'] == 129
            assert fields(admin.cmd('INFO', 'clients'))['maxclients'] == 128
        for port, admin in zip([actual_port, native_port], admins):
            base = fields(admin.cmd('INFO', 'stats'))
            initial = fields(admin.cmd('INFO', 'clients'))['connected_clients']
            peer = WireClient(port); peers.append(peer)
            assert peer.cmd('PING') == b'PONG'
            assert fields(admin.cmd('INFO', 'stats'))['total_connections_received'] == base['total_connections_received'] + 1
            assert fields(admin.cmd('INFO', 'clients'))['connected_clients'] == initial + 1
            identity = peer.cmd('CLIENT', 'ID')
            peer.socket.sendall(frame('BLPOP', 'info-empty-list', 0))
            eventually(lambda: fields(admin.cmd('INFO', 'clients'))['blocked_clients'] == 1)
            assert admin.cmd('CLIENT', 'UNBLOCK', identity) == 1
            assert peer.read() is None
            eventually(lambda: fields(admin.cmd('INFO', 'clients'))['blocked_clients'] == 0)
            assert admin.cmd('CLIENT', 'KILL', 'ID', identity) == 1
            eventually(lambda: fields(admin.cmd('INFO', 'clients'))['connected_clients'] == initial)
            assert fields(admin.cmd('INFO', 'stats'))['evicted_clients'] == base['evicted_clients']
            peer.close(); peers.remove(peer)
            admin.cmd('CONFIG', 'SET', 'maxclients', initial)
            rejected = WireClient(port); peers.append(rejected)
            assert isinstance(rejected.read(), RedisError)
            current = fields(admin.cmd('INFO', 'stats'))
            assert current['rejected_connections'] == base['rejected_connections'] + 1
            assert current['total_connections_received'] == base['total_connections_received'] + 1
            admin.cmd('CONFIG', 'SET', 'maxclients', 128)
            rejected.close(); peers.remove(rejected)
            victim = WireClient(port); peers.append(victim)
            assert victim.cmd('PING') == b'PONG'
            victim.socket.sendall(b'*2\r\n$4\r\nECHO\r\n$1000000\r\n' + b'x' * 500000)
            admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 262144)
            try: assert victim.socket.recv(1) == b''
            except ConnectionResetError: pass
            eventually(lambda: fields(admin.cmd('INFO', 'stats'))['evicted_clients'] == base['evicted_clients'] + 1)
            assert fields(admin.cmd('INFO', 'clients'))['connected_clients'] == initial
            admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 0)
            victim.close(); peers.remove(victim)
            actor = WireClient(port); peers.append(actor)
            admin.cmd('DEL', 'info-evicted-owner-marker')
            actor.socket.sendall(frame('ECHO', b'x' * 500000)
                                 + frame('CONFIG', 'SET', 'maxmemory-clients', 262144)
                                 + frame('SET', 'info-evicted-owner-marker', 'must-not-run'))
            try:
                while actor.socket.recv(65536): pass
            except ConnectionResetError: pass
            assert admin.cmd('GET', 'info-evicted-owner-marker') is None
            eventually(lambda: fields(admin.cmd('INFO', 'stats'))['evicted_clients'] == base['evicted_clients'] + 2)
            current = fields(admin.cmd('INFO', 'stats'))
            assert current['total_connections_received'] == base['total_connections_received'] + 3
            assert current['rejected_connections'] == base['rejected_connections'] + 1
            assert fields(admin.cmd('INFO', 'clients'))['connected_clients'] == initial
            admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 0)
            actor.close(); peers.remove(actor)
    finally:
        for admin, cap in zip(admins, caps):
            try: admin.cmd('CONFIG', 'SET', 'maxclients', cap, 'maxmemory-clients', 0)
            finally: admin.close()
        for peer in peers: peer.close()
    print(f'INFO native comparisons passed with documented avg_ttl/subexpiry differences, RESP{protocol}')
