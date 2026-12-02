#!/usr/bin/env python3
"""Capture SCRIPT KILL eligibility using finite scripts on disposable Redis."""
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from generate_lua_reply_fixtures import ROOT, frame, read_frame


def main():
    binary = ROOT / '.local/redis-8.2.11/src/redis-server'
    assert 'v=8.2.11 ' in subprocess.check_output([str(binary), '--version'], text=True)
    cases = []
    busy_cases = []
    watch_cases = []
    expiry_cases = []
    killed_cases = []
    killed_return_cases = []
    with tempfile.TemporaryDirectory(prefix='lua-control-') as work:
        endpoint = str(Path(work) / 'redis.sock')
        with open(Path(work) / 'redis.log', 'wb') as log:
            process = subprocess.Popen([str(binary), '--port', '0', '--unixsocket', endpoint,
                                        '--save', '', '--appendonly', 'no', '--lua-time-limit', '1'], stdout=log, stderr=log)
            connections = []
            try:
                deadline = time.monotonic() + 10
                while not Path(endpoint).exists():
                    if process.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError('Reference failed to start')
                    time.sleep(.01)
                for _ in range(3):
                    connection = socket.socket(socket.AF_UNIX)
                    connection.settimeout(3)
                    connection.connect(endpoint)
                    connections.append((connection, connection.makefile('rb')))
                def command(index, *args):
                    connection, stream = connections[index]
                    connection.sendall(frame(args))
                    return read_frame(stream)
                assert command(1, 'SCRIPT', 'KILL').startswith(b'-NOTBUSY ')
                for body in [
                    'while true do end',
                    '\n\nwhile true do end',
                    'local function f()\n while true do end\nend\nf()',
                    'pcall(function()\n while true do end\nend)',
                    'xpcall(function()\n while true do end\nend,function(e) return e end)',
                    "assert(loadstring('while true do end','@nested'))()",
                    'local co=coroutine.create(function()\n while true do end\nend)\ncoroutine.resume(co)',
                    'local co=coroutine.wrap(function()\n while true do end\nend)\nco()',
                    "assert(loadstring('while true do end','@name\\r\\nline\\000tail'))()",
                    'local co=coroutine.create(function() while true do end end);local ok,err=coroutine.resume(co);return {ok,err}',
                    "local co=coroutine.create(function() while true do end end);coroutine.resume(co);return redis.call('SET','after-kill','written')",
                    "local co=coroutine.create(function() while true do end end);coroutine.resume(co);return redis.call('PING')",
                ]:
                    connections[0][0].sendall(frame(['EVAL',body,0]))
                    deadline=time.monotonic()+2
                    while not command(1,'PING').startswith(b'-BUSY '):
                        if time.monotonic()>deadline: raise RuntimeError('Reference did not become busy')
                    assert command(1,'SCRIPT','KILL')==b'+OK\r\n'
                    reply=read_frame(connections[0][1])
                    target_cases = killed_cases if reply.startswith(b'-') else killed_return_cases
                    target_cases.append(dict(source=body,wire=reply.hex()))
                for read_only in (False, True):
                    for source in ["redis.pcall('GET','key')", "redis.pcall('SET','key','v','NX')",
                                   "redis.pcall('DEL','absent')", "redis.pcall('HSET','key','f','v')",
                                   "redis.pcall('SET','key','v','bad-option')", "redis.pcall('SET','key')",
                                   "redis.pcall('missing-command')", "redis.pcall('INCRBY','key','bad')"]:
                        assert command(1, 'SET', 'key', 'original') == b'+OK\r\n'
                        body = source + ";local finish=os.clock()+0.3;while os.clock()<finish do end;return 42"
                        connections[0][0].sendall(frame(['EVAL_RO' if read_only else 'EVAL', body, 0]))
                        deadline = time.monotonic() + 2
                        while not command(1, 'PING').startswith(b'-BUSY '):
                            if time.monotonic() > deadline:
                                raise RuntimeError('Finite reference script did not become busy')
                        killed = command(1, 'SCRIPT', 'KILL')
                        result = read_frame(connections[0][1])
                        assert killed == b'+OK\r\n' or killed.startswith(b'-UNKILLABLE '), killed
                        if killed == b'+OK\r\n':
                            assert b'Script killed by user' in result, result
                        else:
                            assert result == b':42\r\n', result
                        cases.append(dict(source=source, read_only=read_only, kill_wire=killed.hex()))
                sequences = [
                    [['PING'], ['GET','key'], ['SET','key','value'], ['EVAL','return 1',0]],
                    [['GET'], ['SET','key'], ['PING','a','b'], ['CLIENT','ID','extra']],
                    [['SCRIPT','LOAD'], ['SCRIPT','EXISTS'], ['SCRIPT','FLUSH'], ['SCRIPT','KILL','extra']],
                    [['CLUSTER','KEYSLOT'], ['CLUSTER','INFO'], ['COMMAND','COUNT'], ['TIME']],
                    [['MULTI'], ['GET','key'], ['UNWATCH'], ['EXEC'], ['DISCARD']],
                    [['MULTI'], ['MULTI'], ['DISCARD'], ['MULTI'], ['RESET'], ['EXEC']],
                    [['WATCH','key'], ['MULTI'], ['WATCH','key'], ['UNWATCH'], ['DISCARD']],
                    [['EXEC'], ['EXEC','extra'], ['MULTI'], ['GET'], ['EXEC','extra']],
                    [['HELLO','bad'], ['HELLO',4], ['HELLO',2,'BAD'], ['RESET','extra']],
                    [['MULTI'], ['SCRIPT','KILL'], ['HELLO',3], ['UNWATCH'], ['DISCARD']],
                ]
                for sequence in sequences:
                    assert command(1, 'RESET') == b'+RESET\r\n'
                    body = "local finish=os.clock()+0.5;while os.clock()<finish do end;return 42"
                    connections[0][0].sendall(frame(['EVAL', body, 0]))
                    deadline = time.monotonic() + 2
                    while not command(2, 'PING').startswith(b'-BUSY '):
                        if time.monotonic() > deadline: raise RuntimeError('Reference did not become busy')
                    replies = [command(1, *args).hex() for args in sequence]
                    assert command(2, 'SCRIPT', 'KILL') == b'+OK\r\n'
                    assert b'Script killed by user' in read_frame(connections[0][1])
                    busy_cases.append(dict(commands=sequence, replies=replies))
                for write_after in (False, True):
                    assert command(1, 'RESET') == b'+RESET\r\n'
                    body = "redis.call('SET','watched','before');local finish=os.clock()+0.3;while os.clock()<finish do end;"
                    if write_after: body += "redis.call('SET','watched','after');"
                    body += 'return 42'
                    connections[0][0].sendall(frame(['EVAL', body, 0]))
                    deadline = time.monotonic() + 2
                    while not command(2, 'PING').startswith(b'-BUSY '):
                        if time.monotonic() > deadline: raise RuntimeError('Reference did not become busy')
                    assert command(1, 'WATCH', 'watched') == b'+OK\r\n'
                    assert read_frame(connections[0][1]) == b':42\r\n'
                    assert command(1, 'MULTI') == b'+OK\r\n'
                    assert command(1, 'SET', 'observer', 'value') == b'+QUEUED\r\n'
                    watch_cases.append(dict(write_after=write_after, exec_wire=command(1, 'EXEC').hex()))
                for field in (False, True):
                    for write_after in (False, True):
                        assert command(1, 'RESET') == b'+RESET\r\n'
                        assert command(1, 'DEL', 'watched') in (b':0\r\n', b':1\r\n')
                        setup = ("redis.call('HSET','watched','f','before');redis.call('HPEXPIRE','watched',100,'FIELDS',1,'f');"
                                 if field else "redis.call('SET','watched','before','PX',100);")
                        read = "redis.call('HGET','watched','f')" if field else "redis.call('GET','watched')"
                        update = ("redis.call('HSET','watched','f','after');" if field else "redis.call('SET','watched','after');") if write_after else ''
                        body = setup + 'local finish=os.clock()+0.4;while os.clock()<finish do end;' + update + 'return ' + read
                        connections[0][0].sendall(frame(['EVAL',body,0]))
                        deadline = time.monotonic()+2
                        while not command(2,'PING').startswith(b'-BUSY '):
                            if time.monotonic()>deadline: raise RuntimeError('Reference did not become busy')
                        time.sleep(.15)
                        assert command(1,'WATCH','watched') == b'+OK\r\n'
                        script_wire = read_frame(connections[0][1])
                        # Force lazy expiry before EXEC instead of depending on
                        # the reference server's background expiry scheduling.
                        command(2, *(['HGET','watched','f'] if field else ['GET','watched']))
                        assert command(1,'MULTI') == b'+OK\r\n'
                        assert command(1,'SET','observer','value') == b'+QUEUED\r\n'
                        expiry_cases.append(dict(field=field,write_after=write_after,script_wire=script_wire.hex(),exec_wire=command(1,'EXEC').hex()))
            finally:
                for connection, stream in connections:
                    stream.close(); connection.close()
                process.terminate()
                try: process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait()
    target = ROOT / 'crates/cache-core/src/engine/scripting/control-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11', cases=cases, killed_cases=killed_cases, killed_return_cases=killed_return_cases), indent=2)+'\n')
    print(f'Captured {len(cases)} native kill-eligibility cases in {target}')
    print(f'Captured {len(killed_cases)} killed-script errors and {len(killed_return_cases)} non-error kill outcomes')
    target = ROOT / 'crates/cache-core/src/server/busy-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11', cases=busy_cases), indent=2)+'\n')
    print(f'Captured {len(busy_cases)} native busy command sequences in {target}')
    target = ROOT / 'crates/cache-core/src/server/busy-watch-fixtures.json'
    target.write_text(json.dumps(dict(redis_version='8.2.11', cases=watch_cases, expiry_cases=expiry_cases), indent=2)+'\n')
    print(f'Captured {len(watch_cases)} native busy WATCH cases and {len(expiry_cases)} expiry cases in {target}')


if __name__ == '__main__':
    main()
