"""Compare CLIENT INFO wire types, stable fields and client-library decoding."""
import redis
from integration import Client, RedisError, frame
from cluster_integration import eventually


class WireClient(Client):
    def read(self):
        if self.file.peek(1)[:1] == b'=':
            size = int(self.file.readline()[1:-2])
            payload = self.file.read(size)
            assert len(payload) == size and self.file.read(2) == b'\r\n'
            assert payload[:4] == b'txt:'
            return (b'txt', payload[4:])
        return super().read()


def check(actual_port, native_port, protocol):
    callers = [WireClient(actual_port), WireClient(native_port)]
    admins = [WireClient(actual_port), WireClient(native_port)]
    def pair(args, clients=callers):
        values = [client.cmd(*args) for client in clients]
        if any(isinstance(value, RedisError) for value in values):
            assert all(isinstance(value, RedisError) for value in values)
            assert str(values[0]) == str(values[1]), (args, values)
        else:
            assert values[0] == values[1], (args, values)
        return values
    def compare(values):
        infos = []
        for value in values:
            if protocol == 3:
                assert isinstance(value, tuple) and value[0] == b'txt', value
                value = value[1]
            assert isinstance(value, bytes) and value.endswith(b'\n'), value
            info = dict(field.split(b'=', 1) for field in value.rstrip(b'\n').split(b' '))
            assert int(info[b'tot-mem']) > 0
            assert int(info[b'resp']) == protocol
            infos.append(info)
        assert list(infos[0]) == list(infos[1])
        stable = ['name', 'flags', 'db', 'sub', 'psub', 'ssub', 'multi', 'watch', 'argv-mem', 'multi-mem',
                  'events', 'cmd', 'user', 'redir', 'resp', 'lib-name', 'lib-ver', 'io-thread', 'tot-cmds']
        assert {key: infos[0][key.encode()] for key in stable} == {key: infos[1][key.encode()] for key in stable}, infos
        return infos
    try:
        for client in callers + admins:
            client.cmd('HELLO', protocol)
        pair(('COMMAND', 'INFO', 'client|help'), admins)
        for args in [('CLIENT', 'HELP'), ('client', 'help'), ('CLIENT', 'HELP', 'extra'),
                     ('EVAL', "return redis.call('CLIENT','HELP')", 0),
                     ('EVAL_RO', "return redis.call('CLIENT','HELP')", 0)]:
            pair(args)
        pair(('MULTI',))
        pair(('CLIENT', 'HELP'))
        pair(('EXEC',))
        pair(('FUNCTION', 'LOAD', "#!lua name=client_help\nredis.register_function{function_name='client_help',flags={'no-writes'},callback=function()return redis.call('CLIENT','HELP')end}"))
        pair(('FCALL_RO', 'client_help', 0))
        pair(('FUNCTION', 'DELETE', 'client_help'))
        pair(('COMMAND', 'INFO', 'client|info'), admins)
        pair(('CLIENT', 'SETNAME', 'info-worker'))
        pair(('CLIENT', 'SETINFO', 'LIB-NAME', 'test-client'))
        pair(('CLIENT', 'SETINFO', 'LIB-VER', '1.0'))
        ids = [client.cmd('CLIENT', 'ID') for client in callers]
        infos = compare([client.cmd('CLIENT', 'INFO') for client in callers])
        assert [int(info[b'id']) for info in infos] == ids
        assert all(info[b'cmd'] == b'client|info' for info in infos)
        pair(('COMMAND', 'INFO', 'client|list'), admins)
        def rows(value):
            if protocol == 3:
                assert isinstance(value, tuple) and value[0] == b'txt', value
                value = value[1]
            assert isinstance(value, bytes), value
            return [line + b'\n' for line in value.splitlines()]
        def wrap(value):
            return (b'txt', value) if protocol == 3 else value
        listed = [rows(client.cmd('CLIENT', 'LIST')) for client in callers]
        own = [[row for row in group if b' name=info-worker ' in row] for group in listed]
        assert all(len(group) == 1 for group in own), own
        infos = compare([wrap(group[0]) for group in own])
        assert all(info[b'cmd'] == b'client|list' for info in infos)
        duplicated = [rows(admin.cmd('CLIENT', 'LIST', 'ID', identity, -1, identity))
                      for admin, identity in zip(admins, ids)]
        assert all(len(group) == 2 and group[0] == group[1] for group in duplicated)
        idle = compare([wrap(group[0]) for group in duplicated])
        assert all(info[b'argv-mem'] == b'0' for info in idle)
        for kind in ['master', 'replica', 'slave', 'pubsub']:
            assert all(rows(value) == [] for value in pair(('CLIENT', 'LIST', 'TYPE', kind)))
        for options in [('TYPE',), ('ID',), ('ID', '01'), ('TYPE', 'invalid'), ('TYPE', 'normal', 'ID', '1')]:
            pair(('CLIENT', 'LIST', *options))
        pair(('EVAL', "return redis.pcall('CLIENT','LIST')", 0))
        pair(('MULTI',))
        pair(('CLIENT', 'LIST', 'TYPE', 'normal'))
        executions = [client.cmd('EXEC') for client in callers]
        own = [[row for row in rows(result[0]) if b' name=info-worker ' in row] for result in executions]
        infos = compare([wrap(group[0]) for group in own])
        assert all(info[b'cmd'] == b'exec' and info[b'flags'] == b'x' and info[b'multi'] == b'1' for info in infos)
        infos = compare([client.cmd('CLIENT', 'INFO') for client in callers])
        before = [int(info[b'tot-cmds']) for info in infos]
        infos = compare([client.cmd('client', 'info') for client in callers])
        assert [int(info[b'tot-cmds']) for info in infos] == [count + 1 for count in before]
        pair(('CLIENT', 'INFO', 'extra'))
        pair(('EVAL', "return redis.pcall('CLIENT','INFO')", 0))
        pair(('MULTI',))
        pair(('GET', 'absent-client-info-key'))
        pair(('CLIENT', 'INFO'))
        result = [client.cmd('EXEC') for client in callers]
        assert all(len(value) == 2 and value[0] is None for value in result)
        infos = compare([value[1] for value in result])
        assert all(info[b'cmd'] == b'exec' and info[b'flags'] == b'x' and info[b'multi'] == b'2' for info in infos)
        pair(('RESET',))
        if protocol == 3:
            for client in callers: client.cmd('HELLO', 3)
        infos = compare([client.cmd('CLIENT', 'INFO') for client in callers])
        assert all(info[b'name'] == b'' and info[b'lib-name'] == b'test-client' for info in infos)
        # Observe an idle peer becoming blocked, then disconnect it and verify
        # its indexed ID disappears without issuing another command on that peer.
        peers = [WireClient(actual_port), WireClient(native_port)]
        try:
            for peer, admin in zip(peers, admins):
                peer.cmd('HELLO', protocol)
                identity = peer.cmd('CLIENT', 'ID')
                peer.socket.sendall(frame('BLPOP', 'client-list-empty', '0'))
                def blocked():
                    result = rows(admin.cmd('CLIENT', 'LIST', 'ID', identity))
                    if len(result) != 1:
                        return False
                    info = dict(field.split(b'=', 1) for field in result[0].strip().split(b' '))
                    if b'b' not in info[b'flags']:
                        return False
                    assert info[b'cmd'] == b'blpop' and int(info[b'argv-mem']) == 23, info
                    return True
                eventually(blocked)
                peer.close()
                eventually(lambda: rows(admin.cmd('CLIENT', 'LIST', 'ID', identity)) == [])
        finally:
            for peer in peers: peer.close()
        for port, admin in zip([actual_port, native_port], admins):
            peer = WireClient(port)
            try:
                assert admin.cmd('ACL', 'SETUSER', 'list_revoked', 'on', 'nopass', '+client|id') == b'OK'
                assert peer.cmd('AUTH', 'list_revoked', '') == b'OK'
                identity = peer.cmd('CLIENT', 'ID')
                assert admin.cmd('MULTI') == b'OK'
                assert admin.cmd('ACL', 'DELUSER', 'list_revoked') == b'QUEUED'
                assert admin.cmd('CLIENT', 'LIST', 'ID', identity) == b'QUEUED'
                result = admin.cmd('EXEC')
                listed = rows(result[1])
                assert result[0] == 1 and len(listed) == 1, result
                info = dict(field.split(b'=', 1) for field in listed[0].strip().split(b' '))
                assert info[b'flags'] == b'A' and info[b'user'] == b'default', info
                eventually(lambda: rows(admin.cmd('CLIENT', 'LIST', 'ID', identity)) == [])
            finally:
                peer.close()
                admin.cmd('ACL', 'DELUSER', 'list_revoked')
        pair(('ACL', 'SETUSER', 'info_reader', 'on', 'nopass', '+client|info', '+client|list'), admins)
        pair(('AUTH', 'info_reader', ''))
        infos = compare([client.cmd('CLIENT', 'INFO') for client in callers])
        assert all(info[b'user'] == b'info_reader' for info in infos)
        for caller, identity in zip(callers, ids):
            assert len(rows(caller.cmd('CLIENT', 'LIST', 'ID', identity))) == 1
        pair(('ACL', 'SETUSER', 'info_reader', '-client|info'), admins)
        assert all(isinstance(value, RedisError) for value in pair(('CLIENT', 'INFO')))
        pair(('ACL', 'SETUSER', 'info_reader', '-client|list'), admins)
        assert all(isinstance(value, RedisError) for value in pair(('CLIENT', 'LIST')))
        for port in [actual_port, native_port]:
            client = redis.Redis(port=port, protocol=protocol)
            try:
                info = client.client_info()
                assert info['cmd'] == 'client|info' and int(info['resp']) == protocol
                assert info['id'] == client.client_id()
                listed = client.client_list(client_id=[info['id']])
                assert len(listed) == 1 and int(listed[0]['id']) == info['id']
            finally:
                client.close()
        print(f'PASS: CLIENT INFO/LIST RESP{protocol} wire types, fields, ID/type filters, duplicates, blocked disconnects, EXEC, RESET, ACL grants, NOSCRIPT and redis-py parsing')
    finally:
        for admin in admins:
            try: admin.cmd('ACL', 'DELUSER', 'info_reader')
            except (OSError, EOFError): pass
        for client in callers + admins:
            client.close()
