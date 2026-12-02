"""Compare CLIENT KILL replies and actual socket effects with native Redis."""
from integration import RedisError, frame
from client_info_compatibility import WireClient
from cluster_integration import eventually
import redis


def check(actual_port, native_port, protocol):
    ports = [actual_port, native_port]
    admins = [WireClient(port) for port in ports]
    def pair(args):
        values = [admin.cmd(*args) for admin in admins]
        if any(isinstance(value, RedisError) for value in values):
            assert all(isinstance(value, RedisError) for value in values)
            assert str(values[0]) == str(values[1]), (args, values)
        else:
            assert values[0] == values[1], (args, values)
        return values
    def rows(value):
        if protocol == 3:
            assert value[0] == b'txt'
            value = value[1]
        return [dict(field.split(b'=', 1) for field in row.split(b' ')) for row in value.splitlines()]
    def eof(peer):
        peer.socket.settimeout(2)
        assert peer.file.read(1) == b'', 'killed connection emitted extra output'
    try:
        for admin in admins: admin.cmd('HELLO', protocol)
        pair(('COMMAND', 'INFO', 'client|kill'))
        pair(('CLIENT', 'KILL'))
        pair(('CLIENT', 'KILL', 'ID', '0'))
        pair(('CLIENT', 'KILL', 'MAXAGE', 'bad'))
        pair(('EVAL', "return redis.pcall('CLIENT','KILL','ID','1')", 0))
        for port, admin in zip(ports, admins):
            for mode in ['id', 'legacy', 'addr', 'local', 'type', 'age', 'discard', 'exec', 'blocked']:
                peer = WireClient(port)
                try:
                    identity = peer.cmd('CLIENT', 'ID')
                    info = rows(admin.cmd('CLIENT', 'LIST', 'ID', identity))[0]
                    if mode == 'blocked':
                        peer.socket.sendall(frame('BLPOP', 'client-kill-empty', '0'))
                        eventually(lambda: b'b' in rows(admin.cmd('CLIENT', 'LIST', 'ID', identity))[0][b'flags'])
                    options = ['ID', identity]
                    if mode == 'legacy': options = [info[b'addr']]
                    if mode == 'addr': options = ['ADDR', info[b'addr']]
                    if mode == 'local': options += ['LADDR', info[b'laddr']]
                    if mode == 'type': options += ['TYPE', 'normal']
                    if mode == 'age':
                        assert admin.cmd('CLIENT', 'KILL', *options, 'MAXAGE', 9223372036854775807) == 0
                        assert peer.cmd('PING') == b'PONG'
                    if mode == 'discard':
                        assert admin.cmd('MULTI') == b'OK'
                        assert admin.cmd('CLIENT', 'KILL', *options) == b'QUEUED'
                        assert admin.cmd('DISCARD') == b'OK'
                        assert peer.cmd('PING') == b'PONG'
                    if mode == 'exec':
                        assert admin.cmd('MULTI') == b'OK'
                        assert admin.cmd('CLIENT', 'KILL', *options) == b'QUEUED'
                        assert admin.cmd('CLIENT', 'LIST', 'ID', identity) == b'QUEUED'
                        result = admin.cmd('EXEC')
                        assert result[0] == 1 and rows(result[1]) == [], result
                    else:
                        assert admin.cmd('CLIENT', 'KILL', *options) == (b'OK' if mode == 'legacy' else 1)
                    eof(peer)
                    assert rows(admin.cmd('CLIENT', 'LIST', 'ID', identity)) == []
                finally:
                    peer.close()
            for transaction in [False, True]:
                owner = WireClient(port)
                try:
                    owner.cmd('HELLO', protocol)
                    identity = owner.cmd('CLIENT', 'ID')
                    assert owner.cmd('CLIENT', 'KILL', 'ID', identity) == 0
                    if transaction:
                        admin.cmd('DEL', 'client-kill-after')
                        owner.cmd('MULTI')
                        owner.cmd('CLIENT', 'KILL', 'ID', identity, 'SKIPME', 'no')
                        owner.cmd('SET', 'client-kill-after', 'yes')
                        owner.cmd('PING')
                        owner.socket.sendall(frame('EXEC'))
                        owner.socket.settimeout(2)
                        assert owner.file.read() == b'*3\r\n:1\r\n'
                        assert admin.cmd('GET', 'client-kill-after') == b'yes'
                        admin.cmd('DEL', 'client-kill-after')
                    else:
                        owner.socket.sendall(frame('CLIENT', 'KILL', 'ID', identity, 'SKIPME', 'no') + frame('PING'))
                        assert owner.read() == 1
                        eof(owner)
                finally:
                    owner.close()
            actor, peer = WireClient(port), WireClient(port)
            try:
                admin.cmd('ACL', 'SETUSER', 'kill_actor', 'on', 'nopass', '+client|id')
                admin.cmd('ACL', 'SETUSER', 'kill_target', 'on', 'nopass', '+ping')
                actor.cmd('AUTH', 'kill_actor', '')
                peer.cmd('AUTH', 'kill_target', '')
                denied = actor.cmd('CLIENT', 'KILL', 'USER', 'kill_target')
                assert isinstance(denied, RedisError) and str(denied).startswith('NOPERM'), denied
                assert peer.cmd('PING') == b'PONG'
                admin.cmd('ACL', 'SETUSER', 'kill_actor', '+client|kill')
                assert actor.cmd('CLIENT', 'KILL', 'USER', 'kill_target') == 1
                eof(peer)
                admin.cmd('ACL', 'SETUSER', 'kill_actor', '-client|kill')
                assert isinstance(actor.cmd('CLIENT', 'KILL', 'USER', 'kill_target'), RedisError)
            finally:
                actor.close(); peer.close()
                admin.cmd('ACL', 'DELUSER', 'kill_actor', 'kill_target')
            library = redis.Redis(port=port, protocol=protocol)
            try:
                for legacy in [False, True]:
                    peer = WireClient(port)
                    try:
                        identity = peer.cmd('CLIENT', 'ID')
                        if legacy:
                            info = rows(admin.cmd('CLIENT', 'LIST', 'ID', identity))[0]
                            assert library.client_kill(info[b'addr']) is True
                        else:
                            assert library.client_kill_filter(_id=identity) == 1
                        eof(peer)
                    finally:
                        peer.close()
            finally:
                library.close()
        print(f'PASS: CLIENT KILL RESP{protocol} metadata, errors, filters, peer/self close, blocked cleanup, DISCARD, EXEC, ACL grants, NOSCRIPT and redis-py')
    finally:
        for admin in admins: admin.close()
