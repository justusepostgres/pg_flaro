"""Live access inspection, connection suppression and ACL comparisons."""
from client_info_compatibility import WireClient
from integration import RedisError, frame


def normalized(value):
    if isinstance(value, RedisError):
        return ('error', str(value))
    if isinstance(value, list):
        return [normalized(item) for item in value]
    return value


def check(actual_port, native_port, protocol):
    ports = [actual_port, native_port]
    admins = [WireClient(port) for port in ports]
    actors = [WireClient(port) for port in ports]
    keys = ['object-quiet', 'object-normal', 'object-explicit']

    def pair(args, clients=admins):
        replies = [normalized(client.cmd(*args)) for client in clients]
        assert replies[0] == replies[1], (args, replies)
        return replies[0]

    def age():
        for admin in admins:
            for key in keys:
                assert admin.cmd('SET', key, 'value') == b'OK'
                payload = admin.cmd('DUMP', key)
                assert admin.cmd('RESTORE', key, 0, payload, 'REPLACE', 'IDLETIME', 120) == b'OK'

    def idle(key, untouched):
        times = [admin.cmd('OBJECT', 'IDLETIME', key) for admin in admins]
        assert all(isinstance(value, int) for value in times), times
        assert abs(times[0] - times[1]) <= 2, times
        assert all(118 <= value <= 130 if untouched else 0 <= value <= 2 for value in times), times

    try:
        for client in admins + actors:
            client.cmd('HELLO', protocol)
        pair(('COMMAND', 'INFO', 'object|idletime', 'object|freq', 'object|refcount', 'object|help', 'client|no-touch'))
        for sub in ['IDLETIME', 'FREQ', 'REFCOUNT']:
            pair(('COMMAND', 'GETKEYS', 'OBJECT', sub, 'object-quiet'))
            pair(('COMMAND', 'GETKEYSANDFLAGS', 'OBJECT', sub, 'object-quiet'))
            pair(('OBJECT', sub, 'object-missing'))
            pair(('OBJECT', sub))
            pair(('OBJECT', sub, 'object-quiet', 'extra'))
        pair(('OBJECT', 'HELP'))
        pair(('OBJECT', 'unknown'))
        pair(('OBJECT',))
        for args in [('CLIENT', 'NO-TOUCH'), ('CLIENT', 'NO-TOUCH', 'invalid'),
                     ('CLIENT', 'NO-TOUCH', 'ON', 'extra'),
                     ('EVAL', "return redis.pcall('CLIENT','NO-TOUCH','ON')", 0)]:
            pair(args, actors)
        age()
        pair(('OBJECT', 'FREQ', 'object-quiet'))
        assert pair(('OBJECT', 'REFCOUNT', 'object-quiet')) == 1
        idle('object-quiet', True)
        assert pair(('CLIENT', 'NO-TOUCH', 'ON'), actors) == b'OK'
        pair(('GET', 'object-quiet'), actors)
        pair(('EVAL_RO', "return redis.call('GET',KEYS[1])", 1, 'object-quiet'), actors)
        pair(('EVAL_RO', "return redis.call('OBJECT','REFCOUNT',KEYS[1])", 1, 'object-quiet'), actors)
        idle('object-quiet', True)
        for actor in actors:
            info = actor.cmd('CLIENT', 'INFO')
            if protocol == 3:
                info = info[1]
            assert b'flags=T ' in info, info
        pair(('GET', 'object-normal'))  # The independent connection still touches.
        idle('object-normal', False)
        assert pair(('TOUCH', 'object-explicit'), actors) == 1
        idle('object-explicit', False)
        age()
        # Suppression changes apply in order inside the same committed EXEC.
        pair(('MULTI',), actors)
        for args in [('GET', 'object-quiet'), ('CLIENT', 'NO-TOUCH', 'OFF'),
                     ('GET', 'object-normal'), ('SET', 'object-written', 'persisted')]:
            assert pair(args, actors) == b'QUEUED'
        assert pair(('EXEC',), actors) == [b'value', b'OK', b'value', b'OK']
        idle('object-quiet', True)
        idle('object-normal', False)
        # Inspections and client settings cannot invalidate a watched value.
        pair(('WATCH', 'object-quiet'), actors)
        pair(('OBJECT', 'REFCOUNT', 'object-quiet'))
        pair(('MULTI',), actors)
        pair(('CLIENT', 'NO-TOUCH', 'ON'), actors)
        pair(('GET', 'object-quiet'), actors)
        assert pair(('EXEC',), actors) == [b'OK', b'value']
        idle('object-quiet', True)
        # RESET and the following read share a single network pipeline.
        for actor in actors:
            actor.socket.sendall(frame('RESET') + frame('GET', 'object-quiet'))
            assert actor.read() == b'RESET' and actor.read() == b'value'
            actor.cmd('HELLO', protocol)
        idle('object-quiet', False)
        # Key inspection must enforce the subcommand's actual key position.
        pair(('ACL', 'SETUSER', 'object_reader', 'reset', 'on', 'nopass', '+object', '~object-quiet'))
        for actor in actors:
            assert actor.cmd('AUTH', 'object_reader', '') == b'OK'
        assert pair(('OBJECT', 'REFCOUNT', 'object-quiet'), actors) == 1
        denied = pair(('OBJECT', 'REFCOUNT', 'object-normal'), actors)
        assert denied[0] == 'error', denied
        denied = pair(('OBJECT', 'IDLETIME', 'object-normal'), actors)
        assert denied[0] == 'error', denied
        pair(('ACL', 'SETUSER', 'object_reader', '-object|refcount'))
        denied = pair(('OBJECT', 'REFCOUNT', 'object-quiet'), actors)
        assert denied[0] == 'error', denied
    finally:
        for actor in actors:
            actor.close()
        for admin in admins:
            admin.cmd('ACL', 'DELUSER', 'object_reader')
            admin.cmd('DEL', *keys, 'object-written')
            admin.close()
    print(f'PASS: native OBJECT inspection, NO-TOUCH, EXEC, Lua, pipeline and ACL comparisons (RESP{protocol})')


def check_blocking(actual_port, native_port, protocol):
    """Exercise the retained command and pipeline after a real socket wait."""
    from cluster_integration import eventually
    source, destination, marker = 'object-block-source', 'object-block-dest', 'object-block-marker'
    observations = []
    for port in [actual_port, native_port]:
        admin, actor = WireClient(port), WireClient(port)
        results = []
        try:
            for client in [admin, actor]:
                client.cmd('HELLO', protocol)
            identity = actor.cmd('CLIENT', 'ID')

            def blocked():
                info = admin.cmd('CLIENT', 'LIST', 'ID', identity)
                if protocol == 3:
                    info = info[1]
                fields = dict(field.split(b'=', 1) for field in info.strip().split(b' '))
                return b'b' in fields[b'flags']

            for command in ['BLMOVE', 'BRPOPLPUSH']:
                for suppress in [False, True]:
                    for outcome in ['move', 'wrongtype', 'cancel', 'error', 'timeout']:
                        admin.cmd('DEL', source, destination, marker)
                        if outcome == 'wrongtype':
                            assert admin.cmd('SET', destination, 'old') == b'OK'
                        else:
                            assert admin.cmd('RPUSH', destination, 'old') == 1
                        assert admin.cmd('SET', marker, 'marker') == b'OK'
                        for key in [destination, marker]:
                            payload = admin.cmd('DUMP', key)
                            assert admin.cmd('RESTORE', key, 0, payload, 'REPLACE', 'IDLETIME', 120) == b'OK'
                        assert actor.cmd('CLIENT', 'NO-TOUCH', 'ON' if suppress else 'OFF') == b'OK'
                        timeout = '0.2' if outcome == 'timeout' else '0'
                        args = (command, source, destination, 'RIGHT', 'LEFT', timeout) if command == 'BLMOVE' else (command, source, destination, timeout)
                        actor.socket.sendall(frame(*args) + frame('GET', marker))
                        eventually(blocked)
                        # Merely waiting cannot touch the destination or run the pipeline.
                        assert 118 <= admin.cmd('OBJECT', 'IDLETIME', destination) <= 130
                        assert 118 <= admin.cmd('OBJECT', 'IDLETIME', marker) <= 130
                        if outcome in ['cancel', 'error']:
                            assert admin.cmd('CLIENT', 'UNBLOCK', identity, 'ERROR' if outcome == 'error' else 'TIMEOUT') == 1
                        elif outcome != 'timeout':
                            assert admin.cmd('RPUSH', source, 'new') == 1
                        reply = normalized(actor.read())
                        assert actor.read() == b'marker'
                        if outcome == 'move':
                            assert reply == b'new', reply
                        elif outcome in ['cancel', 'timeout']:
                            assert reply is None, reply
                        elif outcome == 'error':
                            assert reply[0] == 'error' and reply[1].startswith('UNBLOCKED'), reply
                        else:
                            assert reply[0] == 'error' and reply[1].startswith('WRONGTYPE'), reply
                        dest_idle = admin.cmd('OBJECT', 'IDLETIME', destination)
                        marker_idle = admin.cmd('OBJECT', 'IDLETIME', marker)
                        dest_untouched = suppress or outcome in ['cancel', 'error', 'timeout']
                        assert 118 <= dest_idle <= 130 if dest_untouched else 0 <= dest_idle <= 2, (command, suppress, outcome, dest_idle)
                        assert 118 <= marker_idle <= 130 if suppress else 0 <= marker_idle <= 2, (command, suppress, outcome, marker_idle)
                        assert not blocked()
                        results.append((command, suppress, outcome, reply, dest_untouched))
            # RESTORE with an aged clock wakes each pop family. Two elements
            # leave a resident source whose access time can be inspected afterward.
            for command in ['BLPOP', 'BRPOP', 'BLMPOP', 'BZPOPMIN', 'BZPOPMAX', 'BZMPOP']:
                sorted_set = command.startswith('BZ')
                for suppress in [False, True]:
                    admin.cmd('DEL', source, destination)
                    if sorted_set:
                        assert admin.cmd('ZADD', destination, 1, 'one', 2, 'two') == 2
                    else:
                        assert admin.cmd('RPUSH', destination, 'one', 'two') == 2
                    payload = admin.cmd('DUMP', destination)
                    assert actor.cmd('CLIENT', 'NO-TOUCH', 'ON' if suppress else 'OFF') == b'OK'
                    if command in ['BLMPOP', 'BZMPOP']:
                        args = (command, 0, 1, source, 'MIN' if sorted_set else 'LEFT')
                    else:
                        args = (command, source, 0)
                    actor.socket.sendall(frame(*args))
                    eventually(blocked)
                    assert admin.cmd('RESTORE', source, 0, payload, 'IDLETIME', 120) == b'OK'
                    reply = normalized(actor.read())
                    assert isinstance(reply, list) and reply[0] == source.encode(), (command, reply)
                    source_idle = admin.cmd('OBJECT', 'IDLETIME', source)
                    assert 118 <= source_idle <= 130 if suppress else 0 <= source_idle <= 2, (command, suppress, source_idle)
                    assert admin.cmd('ZCARD' if sorted_set else 'LLEN', source) == 1
                    assert not blocked()
                    results.append((command, suppress, reply))
            observations.append(results)
        finally:
            actor.close()
            admin.cmd('DEL', source, destination, marker)
            admin.close()
    assert observations[0] == observations[1], observations
    print(f'PASS: native blocking list/zset wake-up, errors, timeout, cancellation and NO-TOUCH pipeline comparisons (RESP{protocol})')
