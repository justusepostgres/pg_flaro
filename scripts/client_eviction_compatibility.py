"""Native NO-EVICT state, CONFIG controls and client-memory pressure checks."""
from client_info_compatibility import WireClient
from object_compatibility import normalized


def check(actual_port, native_port, protocol):
    admins = [WireClient(port) for port in [actual_port, native_port]]
    actors = [WireClient(port) for port in [actual_port, native_port]]

    def pair(args, clients=actors):
        replies = [normalized(client.cmd(*args)) for client in clients]
        assert replies[0] == replies[1], (args, replies)
        return replies[0]

    def flags(info):
        if protocol == 3:
            info = info[1]
        return dict(field.split(b'=', 1) for field in info.strip().split(b' '))[b'flags']

    def expect_flags(expected):
        for admin, actor, identity in zip(admins, actors, identities):
            assert flags(actor.cmd('CLIENT', 'INFO')) == expected
            assert flags(admin.cmd('CLIENT', 'LIST', 'ID', identity)) == expected

    try:
        for client in actors + admins:
            client.cmd('HELLO', protocol)
        identities = [actor.cmd('CLIENT', 'ID') for actor in actors]
        pair(('COMMAND', 'INFO', 'client|no-evict'), admins)
        expect_flags(b'N')
        for option, expected in [(b'ON', b'e'), (b'off', b'N'), (b'on\0suffix', b'e')]:
            assert pair(('CLIENT', 'NO-EVICT', option)) == b'OK'
            expect_flags(expected)
        for args in [('CLIENT', 'NO-EVICT'), ('CLIENT', 'NO-EVICT', 'ON', 'extra'),
                     ('CLIENT', 'NO-EVICT', 'invalid'), ('CLIENT', 'NO-EVICT', b'ON '),
                     ('EVAL', "return redis.pcall('CLIENT','NO-EVICT','OFF')", 0),
                     ('EVAL_RO', "return redis.pcall('CLIENT','NO-EVICT','OFF')", 0)]:
            error = pair(args)
            assert error[0] == 'error', (args, error)
            expect_flags(b'e')
        pair(('CLIENT', 'NO-TOUCH', 'ON'))
        expect_flags(b'eT')
        pair(('CLIENT', 'NO-EVICT', 'OFF'))
        expect_flags(b'T')
        pair(('RESET',))
        for actor in actors:
            actor.cmd('HELLO', protocol)
        expect_flags(b'N')
        # Queued flags remain invisible to other connections until EXEC.
        pair(('MULTI',))
        assert pair(('CLIENT', 'NO-EVICT', 'ON')) == b'QUEUED'
        for admin, identity in zip(admins, identities):
            assert flags(admin.cmd('CLIENT', 'LIST', 'ID', identity)) == b'x'
        pair(('DISCARD',))
        expect_flags(b'N')
        pair(('MULTI',))
        for args in [('CLIENT', 'NO-EVICT', 'ON'), ('CLIENT', 'INFO'),
                     ('CLIENT', 'NO-EVICT', 'OFF'), ('CLIENT', 'INFO')]:
            assert pair(args) == b'QUEUED'
        for actor in actors:
            replies = actor.cmd('EXEC')
            assert replies[0] == replies[2] == b'OK'
            assert flags(replies[1]) == b'xe' and flags(replies[3]) == b'x', replies
        expect_flags(b'N')
        pair(('ACL', 'SETUSER', 'eviction_reader', 'reset', 'on', 'nopass', '+client|info'), admins)
        for actor in actors:
            assert actor.cmd('AUTH', 'eviction_reader', '') == b'OK'
        denied = pair(('CLIENT', 'NO-EVICT', 'ON'))
        assert denied[0] == 'error', denied
        pair(('ACL', 'SETUSER', 'eviction_reader', '+client|no-evict'), admins)
        assert pair(('CLIENT', 'NO-EVICT', 'ON')) == b'OK'
        expect_flags(b'e')
        # NO-EVICT only exempts memory-pressure eviction, not an explicit kill.
        for admin, identity in zip(admins, identities):
            assert admin.cmd('CLIENT', 'KILL', 'ID', identity) == 1
    finally:
        for actor in actors:
            actor.close()
        for admin in admins:
            admin.cmd('ACL', 'DELUSER', 'eviction_reader')
            admin.close()
    print(f'PASS: native NO-EVICT parsing, flags, RESET, EXEC/DISCARD, ACL and explicit kill (RESP{protocol})')


def check_pressure(actual_port, native_port, protocol):
    """Compare CONFIG semantics and observable socket eviction with native Redis."""
    import json
    from pathlib import Path
    from integration import frame
    from cluster_integration import eventually
    admins = [WireClient(port) for port in [actual_port, native_port]]
    peers = []
    previous_max = [admin.cmd('CONFIG', 'GET', 'maxclients')[1] for admin in admins]
    try:
        for admin in admins:
            admin.cmd('HELLO', protocol)
            assert admin.cmd('CLIENT', 'NO-EVICT', 'ON') == b'OK'
        def pair(args, channels=admins):
            values = [normalized(admin.cmd(*args)) for admin in channels]
            assert values[0] == values[1], (args, values)
            return values[0]
        pair(('COMMAND', 'INFO', 'config|get', 'config|set'))
        fixtures = json.loads((Path(__file__).resolve().parents[1] / 'crates/cache-core/src/server/client-limit-config-fixtures.json').read_text())
        for case in fixtures['commands']:
            pair(('CONFIG', 'SET', 'tcp-keepalive', 300))
            pair(('CONFIG', 'SET', 'timeout', 0))
            pair(('CONFIG', 'SET', 'maxclients', 128))
            pair(('CONFIG', 'SET', 'maxmemory-clients', 4096))
            args = tuple(bytes.fromhex(arg) for arg in case['args'])
            if case.get('unstable_name'):
                actual = normalized(admins[0].cmd(*args))
                native = normalized(admins[1].cmd(*args))
                if args[1] == b'SET':
                    assert actual[0] == 'error' and 'Unknown option' in actual[1], actual
                    assert native == actual or native == b'OK', native
                else:
                    assert actual == ({} if protocol == 3 else []), actual
                    key = args[2].split(b'\0')[0]
                    accepted = {key: b'4096'} if protocol == 3 else [key, b'4096']
                    assert native == actual or native == accepted, native
                # Native hash-bucket collisions can accept this malformed name;
                # restore the common baseline before comparing later reads.
                pair(('CONFIG', 'SET', 'maxmemory-clients', 4096, 'maxclients', 128, 'timeout', 0))
            else:
                pair(args)
            pair(('CONFIG', 'GET', 'maxmemory-clients'))
        pair(('CONFIG', 'SET', 'timeout', 0, 'tcp-keepalive', 300))
        for patterns in [('maxclients', 'maxmemory-clients'),
                         ('maxclient?', 'maxmemory-client?', 'MAXCLIENTS')]:
            results = [admin.cmd('CONFIG', 'GET', *patterns) for admin in admins]
            if protocol == 2: results = [dict(zip(result[::2], result[1::2])) for result in results]
            assert results[0] == results[1], (patterns, results)
        pair(('CONFIG', 'SET', 'maxmemory-clients', 0))
        pair(('MULTI',))
        for args in [('CONFIG', 'SET', 'maxmemory-clients', '256kb'),
                     ('CONFIG', 'GET', 'maxmemory-clients'),
                     ('CONFIG', 'SET', 'maxmemory-clients', 'bad'),
                     ('CONFIG', 'GET', 'maxmemory-clients')]:
            assert pair(args) == b'QUEUED'
        pair(('EXEC',))
        pair(('CONFIG', 'SET', 'maxmemory-clients', 0))
        for args in [('CONFIG',), ('CONFIG', 'unknown'),
                     ('EVAL', "return redis.pcall('CONFIG','GET','maxmemory-clients')", 0)]:
            pair(args)
        for args in [('COMMAND', 'INFO', 'config|help'), ('CONFIG', 'HELP'),
                     ('CONFIG', 'HELP', 'extra'),
                     ('EVAL', "return redis.call('CONFIG','HELP')", 0),
                     ('EVAL_RO', "return redis.call('CONFIG','HELP')", 0)]:
            pair(args)
        pair(('MULTI',))
        pair(('CONFIG', 'HELP'))
        pair(('EXEC',))
        # DISCARD and dirty EXEC must not change the published setting.
        for abort in ['discard', 'dirty']:
            pair(('MULTI',))
            pair(('CONFIG', 'SET', 'maxmemory-clients', '512kb'))
            if abort == 'dirty':
                pair(('CONFIG', 'GET'))
                pair(('EXEC',))
            else:
                pair(('DISCARD',))
            pair(('CONFIG', 'GET', 'maxmemory-clients'))
        limited = [WireClient(port) for port in [actual_port, native_port]]
        peers.extend(limited)
        pair(('ACL', 'SETUSER', 'config_reader', 'reset', 'on', 'nopass', '+config|get', '+multi', '+exec'))
        for client in limited:
            client.cmd('HELLO', protocol)
            assert client.cmd('AUTH', 'config_reader', '') == b'OK'
        pair(('CONFIG', 'GET', 'maxmemory-clients'), limited)
        denied = pair(('CONFIG', 'SET', 'maxmemory-clients', 0), limited)
        assert denied[0] == 'error' and 'NOPERM' in denied[1], denied
        pair(('ACL', 'SETUSER', 'config_reader', '+config|set'))
        pair(('MULTI',), limited)
        pair(('CONFIG', 'SET', 'maxmemory-clients', '512kb'), limited)
        pair(('ACL', 'SETUSER', 'config_reader', '-config|set'))
        replies = pair(('EXEC',), limited)
        assert replies[0][0] == 'error' and 'NOPERM' in replies[0][1], replies
        pair(('CONFIG', 'GET', 'maxmemory-clients'))
        pair(('ACL', 'DELUSER', 'config_reader'))
        for client in limited:
            client.close(); peers.remove(client)
        for port, admin in zip([actual_port, native_port], admins):
            # The active pipeline owner participates in eviction priority.
            # Its next SET must not run, and a smaller eligible peer survives.
            actor = WireClient(port); sentinel = WireClient(port)
            peers.extend([actor, sentinel])
            assert admin.cmd('DEL', 'evicted-owner-marker') in [0, 1]
            actor.socket.sendall(frame('ECHO', b'x' * 500000)
                                 + frame('CONFIG', 'SET', 'maxmemory-clients', 262144)
                                 + frame('SET', 'evicted-owner-marker', 'must-not-run'))
            try:
                while actor.socket.recv(65536): pass
            except ConnectionResetError:
                pass
            configured = admin.cmd('CONFIG', 'GET', 'maxmemory-clients')
            assert configured == ({b'maxmemory-clients': b'262144'} if protocol == 3 else [b'maxmemory-clients', b'262144']), configured
            assert admin.cmd('GET', 'evicted-owner-marker') is None
            assert sentinel.cmd('PING') == b'PONG'
            assert admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 0) == b'OK'
            actor.close(); sentinel.close()
            peers.remove(actor); peers.remove(sentinel)
            # A newly enabled limit must take effect before the next pipelined
            # command, including when CONFIG was committed by EXEC.
            for transaction in [False, True]:
                victim = WireClient(port); peers.append(victim)
                identity = victim.cmd('CLIENT', 'ID')
                victim.socket.sendall(b'*2\r\n$4\r\nECHO\r\n$1000000\r\n' + b'x' * 500000)
                def buffered():
                    info = admin.cmd('CLIENT', 'LIST', 'ID', identity)
                    if protocol == 3: info = info[1]
                    fields = dict(field.split(b'=', 1) for field in info.strip().split(b' '))
                    return int(fields[b'qbuf']) >= 400000
                eventually(buffered)
                commands = [('CONFIG', 'SET', 'maxmemory-clients', 131072)]
                expected = [b'OK']
                if transaction:
                    commands = [('MULTI',), *commands, ('EXEC',)]
                    expected = [b'OK', b'QUEUED', [b'OK']]
                commands.append(('CLIENT', 'LIST', 'ID', identity))
                admin.socket.sendall(b''.join(frame(*command) for command in commands))
                for reply in expected: assert admin.read() == reply
                result = admin.read()
                if protocol == 3: result = result[1]
                assert result == b'', ('pipeline did not evict before CLIENT LIST', transaction, result)
                assert admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 0) == b'OK'
                victim.close(); peers.remove(victim)
            # A protected partial request must survive pressure. An eligible
            # connection with the same input allocation must be closed.
            protected = WireClient(port); peers.append(protected)
            protected_id = protected.cmd('CLIENT', 'ID')
            assert protected.cmd('CLIENT', 'NO-EVICT', 'ON') == b'OK'
            partial = b'*2\r\n$4\r\nECHO\r\n$1000000\r\n' + b'x' * 500000
            protected.socket.sendall(partial)
            assert admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 131072) == b'OK'
            victim = WireClient(port); peers.append(victim)
            try:
                victim.socket.sendall(partial)
                assert victim.socket.recv(1) == b'', 'pressure victim was not closed'
            except (ConnectionResetError, BrokenPipeError):
                pass
            info = admin.cmd('CLIENT', 'LIST', 'ID', protected_id)
            if protocol == 3: info = info[1]
            assert b'flags=e ' in info, info
            assert admin.cmd('PING') == b'PONG'
            assert admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 0) == b'OK'
            protected.close(); peers.remove(protected)
            # Evict a registered blocking waiter; CLIENT UNBLOCK must no longer
            # find its ID after the socket closes.
            waiter = WireClient(port); peers.append(waiter)
            identity = waiter.cmd('CLIENT', 'ID')
            waiter.socket.sendall(frame('BLPOP', b'k' * 400000, 0))
            def waiting():
                info = admin.cmd('CLIENT', 'LIST', 'ID', identity)
                if protocol == 3: info = info[1]
                return b'flags=b ' in info
            eventually(waiting)
            assert admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 131072) == b'OK'
            assert waiter.socket.recv(1) == b''
            assert admin.cmd('CLIENT', 'UNBLOCK', identity) == 0
            assert admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 0) == b'OK'
    finally:
        for admin, previous in zip(admins, previous_max):
            try:
                admin.cmd('CONFIG', 'SET', 'maxmemory-clients', 0)
                admin.cmd('CONFIG', 'SET', 'maxclients', previous)
            finally: admin.close()
        for peer in peers: peer.close()
    print(f'CONFIG help, permissions, transactions and client-memory pressure matched native Redis, RESP{protocol}')


def check_connection_limit(actual_port, native_port):
    """Compare dynamic admission, including limits below current client count."""
    from cluster_integration import eventually
    from integration import RedisError
    for port in [actual_port, native_port]:
        clients = []
        admin = WireClient(port)
        previous = admin.cmd('CONFIG', 'GET', 'maxclients')[1]
        def reject():
            client = WireClient(port)
            try:
                error = client.read()
                assert isinstance(error, RedisError) and str(error) == 'ERR max number of clients reached', error
                assert client.socket.recv(1) == b''
            finally: client.close()
        try:
            assert admin.cmd('CONFIG', 'SET', 'maxclients', 128) == b'OK'
            eventually(lambda: len(admin.cmd('CLIENT', 'LIST').splitlines()) == 1)
            for _ in range(127):
                client = WireClient(port); clients.append(client)
                assert client.cmd('PING') == b'PONG'
            reject()
            assert admin.cmd('CONFIG', 'SET', 'maxclients', 129) == b'OK'
            client = WireClient(port); clients.append(client)
            assert client.cmd('PING') == b'PONG'
            assert len(admin.cmd('CLIENT', 'LIST').splitlines()) == 129
            reject()
            # Lowering the cap rejects newcomers without dropping established
            # clients; even the admin remains usable while above the new cap.
            assert admin.cmd('CONFIG', 'SET', 'maxclients', 2) == b'OK'
            assert len(admin.cmd('CLIENT', 'LIST').splitlines()) == 129
            assert clients[0].cmd('PING') == b'PONG'
            reject()
            for client in clients: client.close()
            clients.clear()
            eventually(lambda: len(admin.cmd('CLIENT', 'LIST').splitlines()) == 1)
            client = WireClient(port); clients.append(client)
            assert client.cmd('PING') == b'PONG'
            reject()
        finally:
            for client in clients: client.close()
            admin.cmd('CONFIG', 'SET', 'maxclients', previous)
            admin.close()
    print('Runtime connection limits, existing-client retention and slot reuse matched native Redis')


def check_idle_timeout(actual_port, native_port, protocol):
    """Idle NO-EVICT clients expire; blocked and actively receiving peers live."""
    import time
    from cluster_integration import eventually
    from integration import frame
    admins = [WireClient(port) for port in [actual_port, native_port]]
    previous = [admin.cmd('CONFIG', 'GET', 'timeout')[1] for admin in admins]
    idle = []; blocked = []; receiving = []; blocked_ids = []; receiving_ids = []
    try:
        for port, admin in zip([actual_port, native_port], admins):
            admin.cmd('HELLO', protocol)
            assert admin.cmd('CONFIG', 'SET', 'timeout', 0) == b'OK'
            admin.cmd('DEL', 'idle-timeout-empty')
            quiet = WireClient(port); idle.append(quiet)
            assert quiet.cmd('CLIENT', 'NO-EVICT', 'ON') == b'OK'
            waiter = WireClient(port); blocked.append(waiter)
            waiter.cmd('HELLO', protocol)
            identity = waiter.cmd('CLIENT', 'ID'); blocked_ids.append(identity)
            waiter.socket.sendall(frame('BLPOP', 'idle-timeout-empty', 0))
            def waiting():
                info = admin.cmd('CLIENT', 'LIST', 'ID', identity)
                if protocol == 3: info = info[1]
                return b'flags=b ' in info
            eventually(waiting)
            active = WireClient(port); receiving.append(active)
            receiving_ids.append(active.cmd('CLIENT', 'ID'))
            active.socket.sendall(b'*2\r\n$4\r\nECHO\r\n$100000\r\n')
            assert admin.cmd('CONFIG', 'SET', 'timeout', 1) == b'OK'
        sent = 0; until = time.monotonic() + 4
        while time.monotonic() < until:
            for admin, active in zip(admins, receiving):
                assert admin.cmd('PING') == b'PONG'
                active.socket.sendall(b'x')
            sent += 1
            time.sleep(.2)
        for index, admin in enumerate(admins):
            assert idle[index].socket.recv(1) == b''
            for identity in [blocked_ids[index], receiving_ids[index]]:
                info = admin.cmd('CLIENT', 'LIST', 'ID', identity)
                if protocol == 3: info = info[1]
                assert info, ('exempt or active connection expired', identity)
            assert admin.cmd('CONFIG', 'SET', 'timeout', 0) == b'OK'
            assert admin.cmd('CLIENT', 'UNBLOCK', blocked_ids[index]) == 1
            assert blocked[index].read() is None
            receiving[index].socket.sendall(b'x' * (100000 - sent) + b'\r\n')
            assert receiving[index].read() == b'x' * 100000
    finally:
        for admin, setting in zip(admins, previous):
            try: admin.cmd('CONFIG', 'SET', 'timeout', setting)
            finally: admin.close()
        for client in idle + blocked + receiving: client.close()
    print(f'Idle timeouts, blocked exemptions and partial-input activity matched native Redis, RESP{protocol}')
