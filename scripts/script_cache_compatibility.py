"""Native Lua 5.1 SCRIPT LOAD/EXISTS/FLUSH differential checks."""
import hashlib
import redis


def check_lua_logging(actual, reference, actual_log, reference_log):
    scripts = [
        "return {redis.REDIS_VERSION,redis.REDIS_VERSION_NUM,redis.LOG_DEBUG,redis.LOG_VERBOSE,redis.LOG_NOTICE,redis.LOG_WARNING}",
        "return select('#',redis.log(redis.LOG_NOTICE,'lua-log:notice',{},42,1.25))",
        "return select('#',redis.log(redis.LOG_WARNING,'lua-log:warning',false,'binary\\255\\000not-written'))",
        "redis.log(redis.LOG_DEBUG,'lua-log:hidden-debug');redis.log(redis.LOG_VERBOSE,'lua-log:hidden-verbose');return 42",
    ]
    for script in scripts:
        assert actual.eval_ro(script, 0) == reference.eval_ro(script, 0), script
    expected = [b'lua-log:notice 42 1.25', b'lua-log:warning binary\xff']
    for path in (actual_log, reference_log):
        contents = path.read_bytes()
        lines = [line[line.index(b'lua-log:'):] for line in contents.splitlines() if b'lua-log:' in line]
        assert lines == expected, (path, lines)
        assert b'not-written' not in contents
    return len(scripts) + 2


def check_eval(actual, reference):
    """Exercise the network VM, shared cache, EXEC and redis-py Script API."""
    checks = 0
    def compare(*command):
        nonlocal checks
        if command[0] == 'COMMAND':
            command = ('COMMAND ' + command[1], *command[2:])
        answers = []
        for client in (actual, reference):
            try: answers.append(('ok', client.execute_command(*command)))
            except redis.ResponseError as error: answers.append(('error', str(error)))
        assert answers[0] == answers[1], (command, answers)
        checks += 1
        return answers[0]

    compare('SCRIPT', 'FLUSH')
    for command in ('EVAL','EVAL_RO'):
        for source in [
            "return redis.acl_check_cmd('SET','eval:acl-probe','value')",
            "return redis.acl_check_cmd('SCRIPT','KILL')",
            "return redis.acl_check_cmd('FUNCTION','LIST')",
            "return redis.acl_check_cmd('GET')",
            "return redis.acl_check_cmd('SCRIPT','unknown')",
            "return redis.acl_check_cmd()",
            "return redis.acl_check_cmd('GET',false)",
            "return redis.acl_check_cmd('GET','key','extra')",
            "return redis.acl_check_cmd('gEt','binary\\000key')",
            "return redis.acl_check_cmd('SET','key','value','invalid-option')",
        ]:
            compare(command,source,0)
    compare('EXISTS','eval:acl-probe')
    for command in ('EVAL','EVAL_RO'):
        for source in [
            "return {redis.replicate_commands(),redis.breakpoint(),select('#',redis.debug('ignored'))}",
            "return {select('#',redis.replicate_commands(nil,{})),select('#',redis.breakpoint(false,{}))}",
            "redis.debug(setmetatable({}, {__tostring=function() error('must not stringify') end}));return 42",
            "return redis.replicate_commands(false,function() end)",
        ]:
            compare(command,source,0)
    compare('EVAL',"local before=redis.replicate_commands();redis.call('SET','eval:replicate-helper','saved');return {before,redis.replicate_commands()}",0)
    compare('GET','eval:replicate-helper')
    for subcommand in ('MYID', 'SHARDS', 'SLOTS', 'NODES', 'INFO'):
        compare('EVAL_RO', f"return redis.call('CLUSTER','{subcommand}')", 0)
    for name in ('EVAL', 'EVALSHA', 'EVAL_RO', 'EVALSHA_RO'):
        compare(name, 'return 1', -1)
        compare('COMMAND', 'GETKEYS', name, 'body', 2, 'eval:a', 'eval:b', 'arg')
        compare('COMMAND', 'GETKEYSANDFLAGS', name, 'body', 1, 'eval:a')
        for count in (0, -1, 2, 'bad', '01', '+1', '1x'):
            compare('COMMAND', 'GETKEYS', name, 'body', count, 'eval:a')
            compare('COMMAND', 'GETKEYSANDFLAGS', name, 'body', count, 'eval:a')
    bodies = [
        b'return {KEYS[1],ARGV[1],false,42}',
        b'return redis.call("SET",KEYS[1],ARGV[1])',
        b'return redis.call("GET",KEYS[1])',
        b'redis.call("SET",KEYS[1],ARGV[1]);error("after write")',
        b'return redis.pcall("HGET",KEYS[1],"field")',
        b'return {cjson.decode("[1,true]")[1],struct.unpack("B",struct.pack("B",42)),bit.band(7,3)}',
        b'return cmsgpack.unpack(cmsgpack.pack({ARGV[1],42}))',
        b'redis.setresp(3);return {map={a=42}}',
        b'#!lua flags=no-writes\nreturn redis.call("GET",KEYS[1])',
    ]
    for body in bodies:
        compare('EVAL', body, 1, b'eval:key\0', b'value\0\xff')
        sha = hashlib.sha1(body).hexdigest()
        compare('EVALSHA', sha, 1, b'eval:key\0', b'value\0\xff')
        compare('EVALSHA_RO', sha, 1, b'eval:key\0', b'value\0\xff')
        compare('EVAL_RO', body, 1, b'eval:key\0', b'value\0\xff')
    compare('GET', b'eval:key\0')
    compare('EVAL', b'math.randomseed(7);return math.random()', 0)
    compare('SCRIPT', 'FLUSH', 'ASYNC')
    compare('EVAL', b'return math.random()', 0)
    compare('EVALSHA', hashlib.sha1(bodies[0]).hexdigest(), 0)
    for client in (actual, reference):
        # A separate connection must see the same script source cache.
        other = redis.Redis(**client.connection_pool.connection_kwargs)
        try:
            sha = client.script_load(b'return ARGV[1]')
            assert other.evalsha(sha, 0, b'shared\0') == b'shared\0'
            script = other.register_script(b'return redis.call("INCR",KEYS[1])')
            client.delete('eval:counter')
            assert script(keys=['eval:counter']) == 1
            client.script_flush()
            assert script(keys=['eval:counter']) == 2  # NOSCRIPT auto-load
            with client.pipeline() as pipe:
                pipe.eval('return redis.call("SET",KEYS[1],ARGV[1])', 1, 'eval:tx', 'persisted')
                pipe.eval('return redis.call("GET",KEYS[1])', 1, 'eval:tx')
                pipe.execute_command('SCRIPT', 'LOAD', 'return 42')
                pipe.evalsha(hashlib.sha1(b'return 42').hexdigest(), 0)
                pipe.execute_command('SCRIPT', 'FLUSH')
                pipe.evalsha(hashlib.sha1(b'return 42').hexdigest(), 0)
                replies = pipe.execute(raise_on_error=False)
                assert replies[:4] == [b'OK', b'persisted', hashlib.sha1(b'return 42').hexdigest().encode(), 42], replies
                assert replies[4] == b'OK' and isinstance(replies[5], redis.exceptions.NoScriptError), replies
            checks += 5
        finally:
            other.close()
    compare('EVAL', 'redis.call("SET",KEYS[1],ARGV[1]);return redis.call("GET",KEYS[1])', 1, 'eval:recovery', b'persisted\0\xff')
    assert actual.eval('return 42', 0) == 42 and actual.ping()
    checks += 2
    return checks


def check_script_cache(actual, reference):
    checks = 0
    def compare(*command):
        nonlocal checks
        answers = []
        for client in (actual, reference):
            try: answers.append(('ok', client.execute_command(*command)))
            except redis.ResponseError as error: answers.append(('error', str(error)))
        assert answers[0] == answers[1], (command, answers)
        checks += 1
        return answers[0]
    compare('SCRIPT', 'FLUSH')
    scripts = [b'', b'return 1', b'return ARGV[1]', b'return redis.call("GET",KEYS[1])',
               b'while true do end', b'error("not executed")', b'return "\xff"',
               b'#!lua\nreturn 1', b'#!lua flags=no-writes,allow-oom\nreturn 2',
               b'#!lua flags=allow-stale,no-cluster,allow-cross-slot-keys\nreturn 3',
               b'#!lua flags=\nreturn 4', b'#!lua "flags=no-writes"\nreturn 5',
               b'#!lua flags=no-writes flags=no-writes\nreturn 6']
    hashes = []
    for script in scripts:
        answer = compare('SCRIPT', 'LOAD', script)
        sha = hashlib.sha1(script).hexdigest().encode()
        assert answer == ('ok', sha), (script, answer)
        hashes.append(sha)
        compare('SCRIPT', 'LOAD', script)
        compare('SCRIPT', 'EXISTS', sha, sha.upper(), sha, b'invalid', sha + b'\0x')
    for body in [b'return +', b'local = 1', b'return 1\nreturn 2', b'function(', b'if true then',
                 b'#!lua', b'#!python\nreturn 1', b'#!Lua\nreturn 1', b'#!lua unknown\nreturn 1',
                 b'#!lua flags=invalid\nreturn 1', b'#!lua flags=no-writes,\nreturn 1',
                 b'#!lua "unclosed\nreturn 1', b'#!lua\0\nreturn 1', b'return "\0"']:
        compare('SCRIPT', 'LOAD', body)
        compare('SCRIPT', 'EXISTS', hashlib.sha1(body).hexdigest())
    for command in [('SCRIPT',), ('SCRIPT','LOAD'), ('SCRIPT','LOAD','return 1','extra'),
                    ('SCRIPT','EXISTS'), ('SCRIPT','unknown'), ('SCRIPT','FLUSH','bad'),
                    ('SCRIPT','FLUSH','SYNC','extra')]:
        compare(*command)
    compare('SCRIPT','EXISTS',*hashes)
    for mode in [(),('SYNC',),('ASYNC',),('sync',),(b'ASYNC\0ignored',)]:
        compare('SCRIPT','FLUSH',*mode)
        assert compare('SCRIPT','EXISTS',*hashes) == ('ok',[0]*len(hashes))
        compare('SCRIPT','LOAD',b'return 1')
    for client in (actual, reference):
        with client.pipeline() as pipe:
            pipe.execute_command('SCRIPT','LOAD',b'return 42')
            pipe.execute_command('SCRIPT','EXISTS',hashlib.sha1(b'return 42').hexdigest())
            pipe.execute_command('SCRIPT','FLUSH','ASYNC')
            pipe.execute_command('SCRIPT','EXISTS',hashlib.sha1(b'return 42').hexdigest())
            assert pipe.execute() == [hashlib.sha1(b'return 42').hexdigest().encode(), [1], b'OK', [0]]
            checks += 1
        client.execute_command('SCRIPT','LOAD',b'return "ephemeral"')
    return checks
