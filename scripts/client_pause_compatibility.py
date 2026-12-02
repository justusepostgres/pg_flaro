"""Exercise pause admission and transaction timing against native Redis."""
import json
import select
from integration import RedisError, frame
from client_info_compatibility import WireClient
from cluster_integration import ROOT, eventually


def check(actual_port, native_port, protocol):
    admins = [WireClient(port) for port in [actual_port, native_port]]
    def normalized(value):
        if isinstance(value, RedisError): return ('error', str(value))
        if isinstance(value, list): return [normalized(item) for item in value]
        return value
    def pair(args):
        replies = [normalized(admin.cmd(*args)) for admin in admins]
        assert replies[0] == replies[1], (args, replies)
        return replies[0]
    try:
        for admin in admins: admin.cmd('HELLO', protocol)
        pair(('COMMAND', 'INFO', 'client|pause', 'client|unpause'))
        actors = [WireClient(port) for port in [actual_port, native_port]]
        try:
            pair(('ACL', 'SETUSER', 'pause_actor', 'reset', 'on', 'nopass', '+ping'))
            for actor in actors: assert actor.cmd('AUTH', 'pause_actor', '') == b'OK'
            denied = [normalized(actor.cmd('CLIENT', 'PAUSE', 0)) for actor in actors]
            assert denied[0] == denied[1] and denied[0][0] == 'error'
            pair(('ACL', 'SETUSER', 'pause_actor', '+client|pause', '+client|unpause'))
            for actor in actors:
                assert actor.cmd('CLIENT', 'PAUSE', 0) == b'OK'
                assert actor.cmd('CLIENT', 'UNPAUSE') == b'OK'
        finally:
            for actor in actors: actor.close()
            pair(('ACL', 'DELUSER', 'pause_actor'))
        for args in [('CLIENT', 'PAUSE'), ('CLIENT', 'UNPAUSE', 'extra'),
                     ('CLIENT', 'PAUSE', '0', 'WRITE', 'extra'),
                     ('EVAL', "return redis.pcall('CLIENT','PAUSE','0')", 0),
                     ('EVAL', "return redis.pcall('CLIENT','UNPAUSE')", 0)]:
            pair(args)
        fixture = json.loads((ROOT/'crates/cache-core/src/server/client-pause-fixtures.json').read_text())
        for case in fixture['cases']:
            pair(('MULTI',))
            pair(('CLIENT', 'PAUSE', *(bytes.fromhex(arg) for arg in case['args'])))
            pair(('CLIENT', 'UNPAUSE'))
            pair(('EXEC',))
        for port, admin in zip([actual_port, native_port], admins):
            peer = WireClient(port)
            try:
                peer.cmd('HELLO', protocol)
                identity = peer.cmd('CLIENT', 'ID')
                def blocked():
                    info = admin.cmd('CLIENT', 'LIST', 'ID', identity)
                    if protocol == 3: info = info[1]
                    fields = dict(field.split(b'=', 1) for field in info.strip().split(b' '))
                    return b'b' in fields[b'flags']
                admin.cmd('DEL', 'pause-counter')
                assert admin.cmd('CLIENT', 'PAUSE', 10000, 'WRITE') == b'OK'
                peer.socket.sendall(frame('INCR', 'pause-counter') + frame('GET', 'pause-counter'))
                eventually(blocked)
                assert admin.cmd('GET', 'pause-counter') is None
                assert admin.cmd('CLIENT', 'UNBLOCK', identity, 'ERROR') == 0
                assert admin.cmd('CLIENT', 'UNPAUSE') == b'OK'
                assert peer.read() == 1 and peer.read() == b'1'
                # A pause queued inside EXEC must not suspend later commands.
                admin.cmd('MULTI')
                for args in [('CLIENT', 'PAUSE', 10000, 'ALL'), ('INCR', 'pause-counter'), ('CLIENT', 'UNPAUSE')]:
                    assert admin.cmd(*args) == b'QUEUED'
                assert admin.cmd('EXEC') == [b'OK', 2, b'OK']
                assert admin.cmd('PING') == b'PONG'
                # A write EXEC pauses as a unit, preserving its queued command.
                peer.cmd('MULTI'); peer.cmd('INCR', 'pause-counter')
                admin.cmd('CLIENT', 'PAUSE', 10000, 'WRITE')
                peer.socket.sendall(frame('EXEC'))
                eventually(blocked)
                assert admin.cmd('GET', 'pause-counter') == b'2'
                admin.cmd('CLIENT', 'UNPAUSE')
                assert peer.read() == [3]
                # ALL stops reads too, and expires without an UNPAUSE command.
                admin.cmd('CLIENT', 'PAUSE', 150, 'ALL')
                peer.socket.sendall(frame('PING'))
                assert not select.select([peer.socket], [], [], 0.02)[0]
                assert peer.read() == b'PONG'
                # Logical expiry still applies while physical hash fields stay.
                admin.cmd('DEL', 'pause-hash')
                admin.cmd('MULTI')
                for args in [('HSET', 'pause-hash', 'field', 'value'),
                             ('HPEXPIRE', 'pause-hash', 10, 'FIELDS', 1, 'field'),
                             ('CLIENT', 'PAUSE', 10000, 'WRITE')]: admin.cmd(*args)
                admin.cmd('EXEC')
                eventually(lambda: admin.cmd('HGET', 'pause-hash', 'field') is None)
                assert admin.cmd('HLEN', 'pause-hash') == 1
                admin.cmd('CLIENT', 'UNPAUSE')
                eventually(lambda: admin.cmd('HLEN', 'pause-hash') == 0)
            finally:
                admin.cmd('CLIENT', 'UNPAUSE'); peer.close()
    finally:
        for admin in admins: admin.close()
    print(f'CLIENT PAUSE/UNPAUSE native comparison passed (RESP{protocol})')
