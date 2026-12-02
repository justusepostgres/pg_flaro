"""Replay native ACL mutation fixtures against the public RESP listener."""
import io
import json
from integration import Client, frame
from generate_function_input_fixtures import read_frame
from cluster_integration import ROOT


def description(value):
    if isinstance(value, list): value = dict(zip(value[::2], value[1::2]))
    value[b'flags'] = sorted(value[b'flags'])
    value[b'selectors'] = [description_selector(item) for item in value[b'selectors']]
    return value


def description_selector(value):
    return dict(zip(value[::2], value[1::2])) if isinstance(value, list) else value


def decoded(raw):
    client = Client.__new__(Client)
    client.file = io.BytesIO(raw)
    return client.read()


def check(admin, protocol):
    def wire(*args):
        admin.socket.sendall(frame(*args))
        return read_frame(admin.file)
    def fixture(name):
        value = json.loads((ROOT/f'crates/cache-core/src/acl/{name}-fixtures.json').read_text())
        assert value['redis_version'] == '8.2.11'
        return value
    baselines = {
        'user': [b'on',b'>seed',b'+get',b'~seed*'],
        'key': [b'on',b'nopass',b'+@all',b'%R~seed*'],
        'command': [b'on',b'nopass',b'~*',b'+ping'],
    }
    count = 0; permissions = 0; authentications = 0; unsupported_select = 0
    for transaction in [False, True]:
        for name, baseline in baselines.items():
            for case in fixture(name)['cases']:
                assert wire('ACL','SETUSER','probe','reset',*baseline) == b'+OK\r\n'
                before = wire('ACL','GETUSER','probe')
                command = ('ACL','SETUSER','probe',*[bytes.fromhex(rule) for rule in case['rules']])
                if transaction:
                    assert wire('MULTI') == b'+OK\r\n'
                    assert wire(*command) == b'+QUEUED\r\n'
                    result = wire('EXEC')
                    expected = b'*1\r\n'+bytes.fromhex(case['setuser_wire'])
                else:
                    result = wire(*command)
                    expected = bytes.fromhex(case['setuser_wire'])
                assert result == expected, (name,transaction,case['rules'],result,expected)
                after = wire('ACL','GETUSER','probe')
                if case['error'] is not None: assert after == before, (name,case)
                user = description(decoded(after))
                if name == 'user':
                    assert user == description(decoded(bytes.fromhex(case['getuser_wire']))), case
                    assert bytes.fromhex(case['list_line']) in admin.cmd('ACL','LIST'), case
                elif name == 'key':
                    assert user[b'keys'] == bytes.fromhex(case['keys']), case
                else:
                    assert user[b'commands'] == bytes.fromhex(case['description']), case
                if not transaction:
                    for check in case['checks']:
                        command = [bytes.fromhex(arg) for arg in check['args']]
                        result = wire('ACL','DRYRUN','probe',*command)
                        if command[0] == b'SELECT':
                            assert result == b"-ERR Command 'SELECT' not found\r\n", result
                            unsupported_select += 1
                            continue
                        assert (result == b'+OK\r\n') == check['allowed'], (name,case['rules'],command,result,check)
                        permissions += 1
                    if name == 'user':
                        caller = Client(admin.socket.getpeername()[1])
                        try:
                            caller.cmd('HELLO',protocol)
                            for attempt in case['authentications']:
                                caller.socket.sendall(frame('AUTH','probe',bytes.fromhex(attempt['password'])))
                                result = read_frame(caller.file)
                                assert (result == b'+OK\r\n') == attempt['allowed'], (case['rules'],attempt,result)
                                authentications += 1
                        finally: caller.close()
                count += 1
    assert wire('ACL','DELUSER','probe') == b':1\r\n'
    # Registry batches include invalid binary usernames, default protection,
    # absent users and duplicate deletion counts. Login cases are tested separately.
    mutations = 0
    for case in fixture('registry')['cases']:
        if case['action'] not in ('set','delete'): continue
        subcommand = 'SETUSER' if case['action'] == 'set' else 'DELUSER'
        result = wire('ACL',subcommand,*[bytes.fromhex(arg) for arg in case['args']])
        assert result == bytes.fromhex(case['wire']), (case,result)
        assert admin.cmd('ACL','USERS') == [bytes.fromhex(name) for name in case['users']], case
        mutations += 1
    # SELECT is an explicit remaining compatibility gap, not a passing permission case.
    assert unsupported_select == 156
    print(f'PASS: {count} native ACL mutations (ordinary/EXEC), descriptions and rejection atomicity; {mutations} registry batches, {permissions} permission decisions and {authentications} authentications (RESP{protocol})')
