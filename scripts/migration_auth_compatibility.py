"""Authenticated migration and explicit extension ACL grants on local shards."""
import time
from integration import RedisError

USER = 'migration-target'
PASSWORD = 'test-migration-target-password'
KEY = '{bar}auth-ok'
DENIED = '{bar}auth-denied'
EXPIRING = '{bar}auth-ok-expiring'

def seed(source):
    for key in [KEY, KEY+'-second', DENIED, EXPIRING]: assert source.cmd('SET',key,'auth-value') == b'OK'

def check(source, target, target_shard):
    def migrate(key=KEY, *options):
        return source.cmd('MIGRATE','127.0.0.1',target_shard.port,key,0,5000,*options)
    def error(reply, prefix):
        assert isinstance(reply,RedisError) and str(reply).startswith(prefix), reply
    grants = ('+pgcache.import','+pgcache.finish')
    try:
        assert target.cmd('ACL','SETUSER',USER,'reset','on','>'+PASSWORD,*grants,'%W~{bar}auth-ok*') == b'OK'
        error(migrate(KEY,'AUTH2',USER,'wrong','COPY'), 'ERR Target instance replied with error: WRONGPASS')
        assert source.cmd('PGCACHE.MIGRATION') is None
        assert source.cmd('GET',KEY) == b'auth-value'
        assert target.cmd('ASKING') == b'OK' and target.cmd('GET',KEY) is None
        error(migrate(DENIED,'AUTH2',USER,PASSWORD), 'ERR Target instance replied with error: NOPERM')
        assert source.cmd('PGCACHE.MIGRATION') is None
        assert source.cmd('GET',DENIED) == b'auth-value'
        assert target.cmd('ACL','SETUSER',USER,'+@all') == b'OK'
        error(migrate(KEY,'AUTH2',USER,PASSWORD,'COPY'), 'ERR Target instance replied with error: NOPERM')
        assert target.cmd('ACL','SETUSER',USER,'-@all',*grants) == b'OK'
        assert migrate(KEY,'AUTH2',USER,PASSWORD,'COPY') == b'OK'
        assert source.cmd('MIGRATE','127.0.0.1',target_shard.port,'',0,5000,'COPY','REPLACE','AUTH2',USER,PASSWORD,'KEYS',KEY,KEY+'-second') == b'OK'
        error(migrate(KEY,'AUTH'), 'ERR syntax error')
        error(migrate(KEY,'AUTH2',USER), 'ERR syntax error')
        assert target.cmd('ACL','SETUSER',USER,'-pgcache.import') == b'OK'
        error(migrate(KEY,'AUTH2',USER,PASSWORD,'COPY','REPLACE'), 'ERR Target instance replied with error: NOPERM')
        assert target.cmd('ACL','SETUSER',USER,'+pgcache.import') == b'OK'
        assert PASSWORD.encode() not in repr(target.cmd('ACL','LOG')).encode()
        # Credentials and explicit command grants survive destination restart.
        target.close(); target_shard.crash_restart(); target = target_shard.client()
        assert migrate(KEY,'AUTH2',USER,'wrong','AUTH',PASSWORD,'COPY','REPLACE') == b'OK'
        assert target.cmd('ASKING') == b'OK' and target.cmd('GET',KEY) == b'auth-value'
        # Expired uncertain imports authenticate their FINISH replay fence too.
        target.close(); target_shard.stop('immediate')
        assert source.cmd('PEXPIRE',EXPIRING,1000) == 1
        error(source.cmd('MIGRATE','127.0.0.1',target_shard.port,EXPIRING,0,50,'AUTH2',USER,PASSWORD), 'IOERR')
        time.sleep(1.1)
        target_shard.start(); target = target_shard.client()
        assert migrate(EXPIRING,'AUTH2',USER,PASSWORD,'REPLACE') == b'NOKEY'
        assert source.cmd('PGCACHE.MIGRATION') is None
        # Password-only AUTH to the default destination user.
        assert target.cmd('ACL','SETUSER','default','resetpass','>default-transfer-password',*grants) == b'OK'
        error(migrate(KEY,'COPY','REPLACE'), 'ERR Target instance replied with error: NOAUTH')
        error(migrate(KEY,'AUTH','wrong','COPY','REPLACE'), 'ERR Target instance replied with error: WRONGPASS')
        assert migrate(KEY,'AUTH','default-transfer-password','COPY','REPLACE') == b'OK'
        assert source.cmd('GET',KEY) == b'auth-value'
    finally:
        if not target_shard.running: target_shard.start()
        if target.socket.fileno() < 0: target = target_shard.client()
        restored = target.cmd('ACL','SETUSER','default','on','nopass','+@all','~*')
        assert restored == b'OK', restored
        target.cmd('ACL','DELUSER',USER)
    print('MIGRATE AUTH/AUTH2, key-scoped explicit grants, revocation, durable recovery, and authenticated FINISH passed')
    return target


def check_native_auth(peers, ports, native=False):
    """Run the same authentication cases on already-open migrating shards."""
    source, target = peers[2], peers[1]
    key = '{foo}native-auth'
    username, password = 'native-migration-user', 'native-migration-password'
    grants = ('+select', '+restore', '+restore-asking') if native else ('+pgcache.import', '+pgcache.finish')
    try:
        assert target.cmd('ACL', 'SETUSER', username, 'reset', 'on', '>'+password, '~'+key, *grants) == b'OK'
        cases = [
            (('AUTH2', username, 'wrong'), 'WRONGPASS'),
            (('AUTH2', username, password), None),
            (('AUTH2', username, 'wrong', 'AUTH', password), None),
            (('AUTH2', username, password, 'AUTH', 'wrong'), 'WRONGPASS'),
            (('AUTH',), 'syntax'),
            (('AUTH2', username), 'syntax'),
        ]
        for options, expected in cases:
            reply = source.cmd('MIGRATE', '127.0.0.1', ports[1], key, 0, 5000, 'COPY', 'REPLACE', *options)
            if expected is None:
                assert reply == b'OK', reply
                assert target.cmd('ASKING') == b'OK'
                assert target.cmd('GET', key) == b'value'
            else:
                prefix = 'ERR syntax error' if expected == 'syntax' else 'ERR Target instance replied with error: '+expected
                assert isinstance(reply, RedisError) and str(reply).startswith(prefix), reply
            assert source.cmd('GET', key) == b'value'
    finally:
        assert target.cmd('ACL', 'DELUSER', username) == 1
    return len(cases)


def check_authenticated_resharding(nodes, shards, source, target, slot, password_only=False):
    """Exercise per-shard credentials, failed login, and pending-intent resume."""
    import redis
    from reshard import move_slot
    credentials = {
        shard.id: {'username': 'slot-operator', 'password': 'operator-'+shard.id}
        for shard in shards
    }
    grants = ('+@all', '+pgcache.migration', '+pgcache.import', '+pgcache.finish', '~*')
    try:
        for shard in shards:
            peer = shard.client()
            try:
                assert peer.cmd('ACL','SETUSER','slot-operator','reset','on','>'+credentials[shard.id]['password'],*grants) == b'OK'
            finally:
                peer.close()
        if password_only:
            credentials[target.id].pop('username')
            peer = target.client()
            try:
                assert peer.cmd('ACL','SETUSER','default','resetpass','>'+credentials[target.id]['password'],'+pgcache.import','+pgcache.finish') == b'OK'
            finally:
                peer.close()
        invalid = {key: dict(value) for key, value in credentials.items()}
        invalid[target.id]['password'] = 'wrong'
        try:
            move_slot(nodes, source.id, target.id, slot, credentials=invalid)
        except redis.AuthenticationError:
            pass
        else:
            raise AssertionError('resharding accepted invalid credentials')
        # Arrange an uncertain transfer before invoking the resume-safe tool.
        a, b = source.client(), target.client()
        try:
            if password_only: assert b.cmd('AUTH',credentials[target.id]['password']) == b'OK'
            assert b.cmd('CLUSTER','SETSLOT',slot,'IMPORTING',source.id) == b'OK'
            assert a.cmd('CLUSTER','SETSLOT',slot,'MIGRATING',target.id) == b'OK'
            key = a.cmd('CLUSTER','GETKEYSINSLOT',slot,1)[0]
            target.stop('immediate')
            authentication = (['AUTH', credentials[target.id]['password']] if password_only else ['AUTH2', credentials[target.id]['username'], credentials[target.id]['password']])
            reply = a.cmd('MIGRATE','127.0.0.1',target.port,key,0,50,*authentication)
            assert isinstance(reply, RedisError) and str(reply).startswith('IOERR'), reply
            assert a.cmd('PGCACHE.MIGRATION') is not None
        finally:
            a.close(); b.close()
            if not target.running:
                # Password-protected default users cannot use Shard.ready's anonymous PING.
                target.start(wait=not password_only)
                if password_only:
                    with redis.Redis(port=target.port, **credentials[target.id]) as probe:
                        deadline = time.monotonic()+20
                        while True:
                            try:
                                if probe.ping(): break
                            except redis.ConnectionError:
                                if time.monotonic() >= deadline: raise
                            time.sleep(.05)
        assert move_slot(nodes, source.id, target.id, slot, credentials=credentials) >= 3
        assert move_slot(nodes, source.id, target.id, slot, credentials=credentials) == 0
        # Exercise the actual CLI JSON reader as well as the Python API.
        import json
        import subprocess
        import sys
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory(prefix='reshard-auth-') as directory:
            config = Path(directory)/'cluster.json'
            secret = Path(directory)/'credentials.json'
            config.write_text(json.dumps({'nodes': nodes}))
            secret.write_text(json.dumps(credentials)); secret.chmod(0o600)
            result = subprocess.run([sys.executable, str(Path(__file__).with_name('reshard.py')),
                '--config', str(config), '--credentials-file', str(secret),
                '--source', source.id, '--target', target.id, '--slot', str(slot)],
                check=True, capture_output=True, text=True)
            assert 'transferred 0 keys' in result.stdout, result.stdout
            assert all(entry['password'] not in result.stdout+result.stderr for entry in credentials.values())
    finally:
        for shard in shards:
            peer = shard.client()
            try:
                if password_only and shard.id == target.id:
                    assert peer.cmd('AUTH',credentials[target.id]['password']) == b'OK'
                    assert peer.cmd('ACL','SETUSER','default','on','nopass','+@all','~*') == b'OK'
                assert peer.cmd('ACL','DELUSER','slot-operator') == 1
            finally:
                peer.close()
    print('Authenticated resharding: per-shard credentials, rejected login, pending resume and idempotent completion passed')
