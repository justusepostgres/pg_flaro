"""Native command discovery comparisons; never executes a transfer."""
from client_info_compatibility import WireClient
from integration import RedisError
from object_compatibility import normalized


def check(actual_port, native_port, protocol):
    clients = [WireClient(port) for port in [actual_port, native_port]]
    count = 0
    try:
        for client in clients: client.cmd('HELLO', protocol)
        for sub in ['INFO', 'DOCS']:
            values = [normalized(client.cmd('COMMAND', sub, 'migrate')) for client in clients]
            assert values[0] == values[1], (sub, values)
        tails = [[], ['COPY'], ['REPLACE'], ['KEYS'], ['KEYS','a','b','a'],
                 ['AUTH','KEYS'], ['AUTH','KEYS','KEYS','a','b'],
                 ['AUTH2','user','KEYS','KEYS','a'], ['AUTH2','KEYS','password'],
                 ['unknown','KEYS','a'], ['KEYS','a','AUTH','password'],
                 [b'keys\0suffix','a','b'], [b'auth\0suffix','KEYS','KEYS','a']]
        for key in [b'', b'fixed', b'KEYS', b'binary\0key']:
            for host in [b'localhost', b'KEYS']:
                for tail in tails:
                    args = ['MIGRATE', host, 1, key, 0, 100, *tail]
                    for sub in ['GETKEYS', 'GETKEYSANDFLAGS']:
                        values = [client.cmd('COMMAND', sub, *args) for client in clients]
                        if any(isinstance(value, RedisError) for value in values):
                            assert all(isinstance(value, RedisError) for value in values), (args, values)
                            assert str(values[0]) == str(values[1]), (args, values)
                        else: assert normalized(values[0]) == normalized(values[1]), (args, values)
                        count += 1
        user = 'migration-discovery-reader'
        try:
            for client in clients:
                assert client.cmd('ACL','SETUSER',user,'reset','on','nopass','+migrate','~allowed:*') == b'OK'
            for tail in [['KEYS','allowed:a','allowed:b'], ['KEYS','allowed:a','denied:b'],
                         ['AUTH','KEYS','KEYS','allowed:a'], ['AUTH2','u','KEYS','KEYS','denied:a']]:
                args = ['MIGRATE','localhost',1,'',0,100,*tail]
                values = [client.cmd('ACL','DRYRUN',user,*args) for client in clients]
                if any(isinstance(value, RedisError) for value in values):
                    assert all(isinstance(value, RedisError) for value in values), (args,values)
                    assert str(values[0]) == str(values[1]), (args,values)
                else: assert values[0] == values[1], (args,values)
        finally:
            for client in clients: client.cmd('ACL','DELUSER',user)
    finally:
        for client in clients: client.close()
    print(f'MIGRATE metadata and {count} key-discovery comparisons matched native Redis, RESP{protocol}')
