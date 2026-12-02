"""AUTH cases for the unrestricted default/nopass deployment profile."""

def cases():
    commands = [('AUTH',), ('AUTH', 'one', 'two', 'three')]
    for password in (b'', b'password', b'\x00\xff'):
        commands.append(('AUTH', password))
        for user in (b'default', b'Default', b'default\x00', b'', b'\xff', b'internal connection', b'internal connection\x00suffix'):
            commands.append(('AUTH', user, password))
    result = [[command, ('PING',)] for command in commands]
    result.extend([
        [('PING',), ('AUTH', 'missing', 'anything'), ('PING',)],
        [('MULTI',), ('HELLO', 2, 'AUTH', 'missing', 'anything'), ('PING',), ('EXEC',)],
        [('MULTI',), ('AUTH', 'default', 'anything'), ('PING',), ('EXEC',)],
        [('MULTI',), ('AUTH', 'missing', 'anything'), ('PING',), ('EXEC',)],
        [('MULTI',), ('AUTH',), ('PING',), ('EXEC',)],
        [('MULTI',), ('AUTH', 'one', 'two', 'three'), ('PING',), ('EXEC',)],
        [('CLIENT', 'REPLY', 'OFF'), ('AUTH', 'default', 'anything'), ('CLIENT', 'REPLY', 'ON'), ('PING',)],
        [('CLIENT', 'REPLY', 'SKIP'), ('AUTH', 'missing', 'anything'), ('PING',)],
        [('EVAL', "return redis.call('AUTH','default','anything')", 0)],
        [('EVAL_RO', "return redis.call('AUTH','default','anything')", 0)],
        [('AUTH', 'default', 'anything'), ('RESET',), ('AUTH', 'default', 'other'), ('PING',)],
    ])
    return result
