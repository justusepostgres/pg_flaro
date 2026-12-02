"""Live TCP busy-script controls; only disposable Redis/PostgreSQL instances."""
import queue
import hashlib
import json
from pathlib import Path
import select
import threading
import time
import redis
from integration import Client, RedisError, frame


def check_script_control(actual, reference):
    checks = 0
    blocked_results = []
    def result(client, *command):
        try: return ('ok', client.execute_command(*command))
        except redis.ResponseError as error: return ('error', str(error))
    for command in [('SCRIPT','KILL'), ('SCRIPT','KILL','extra')]:
        assert result(actual,*command) == result(reference,*command)
        checks += 1
    original = reference.config_get('lua-time-limit')['lua-time-limit']
    reference.config_set('lua-time-limit',100)
    try:
        for client in (actual,reference):
            kwargs=dict(client.connection_pool.connection_kwargs)
            kwargs['socket_timeout']=15
            owner=redis.Redis(**kwargs)
            owner.ping()
            try:
                for transaction, writes in [(False,False),(True,False),(False,True)]:
                    replies=queue.Queue()
                    duration=5.6 if client is actual else .6
                    client.delete('eval:busy-list')
                    waiter=Client(kwargs['port'],kwargs.get('host','127.0.0.1'))
                    waiter.socket.settimeout(15)
                    waiter.cmd('HELLO', kwargs.get('protocol',2))
                    waiter.socket.sendall(frame('BLPOP','eval:busy-list',.2)+frame('ECHO','after-block'))
                    time.sleep(.02)
                    assert client.ping()
                    source=("redis.call('SET','eval:busy-write','saved');redis.call('RPUSH','eval:busy-list','ready');local finish=os.clock()+"+str(duration)+";while os.clock()<finish do end;return 'done'") if writes else 'while true do end'
                    def run():
                        try:
                            if transaction:
                                with owner.pipeline() as pipe:
                                    pipe.eval(source,0)
                                    pipe.set('eval:busy-after','done')
                                    replies.put(pipe.execute(raise_on_error=False))
                            else: replies.put(owner.eval(source,0))
                        except Exception as error: replies.put(error)
                    worker=threading.Thread(target=run,daemon=True)
                    worker.start()
                    peer=None
                    try:
                        deadline=time.monotonic()+12
                        while True:
                            answer=result(client,'PING')
                            if answer[0]=='error' and answer[1].startswith('BUSY '): break
                            assert replies.empty(), list(replies.queue)
                            assert time.monotonic()<deadline, 'script never became busy'
                            time.sleep(.005)
                        assert result(client,'GET','eval:busy-write')[1].startswith('BUSY ')
                        # Expired blocking timeouts and script-produced values must
                        # both remain invisible until the active script has ended.
                        time.sleep(.15)
                        assert not select.select([waiter.socket],[],[],0)[0], 'blocked client replied during script'
                        checks += 2
                        if writes:
                            answer=result(client,'SCRIPT','KILL')
                            assert answer[0]=='error' and answer[1].startswith('UNKILLABLE '), answer
                            assert replies.get(timeout=10)==b'done'
                            assert client.get('eval:busy-write')==b'saved'
                            checks += 3
                        else:
                            # Connect after busy mode begins, preserving the active
                            # owner's connection and testing the live accept path.
                            peer=Client(kwargs['port'],kwargs.get('host','127.0.0.1'))
                            assert peer.cmd('MULTI')==b'OK'
                            assert peer.cmd('SCRIPT','KILL')==b'QUEUED'
                            assert peer.cmd('DISCARD')==b'OK'
                            assert peer.cmd('HELLO',3)[b'proto']==3
                            packet=frame('PING')
                            peer.socket.sendall(packet[:7])
                            assert result(client,'PING')[1].startswith('BUSY ')
                            peer.socket.sendall(packet[7:]+frame('RESET')+frame('SCRIPT','KILL'))
                            busy=peer.read()
                            assert isinstance(busy,RedisError) and str(busy).startswith('BUSY '),busy
                            assert peer.read()==b'RESET' and peer.read()==b'OK'
                            answer=replies.get(timeout=5)
                            if transaction:
                                assert len(answer)==2 and answer[1] is True,answer
                                answer=answer[0]
                                assert client.get('eval:busy-after')==b'done'
                            expected=f'Script killed by user with SCRIPT KILL... script: {hashlib.sha1(source.encode()).hexdigest()}, on @user_script:1.'
                            assert isinstance(answer,redis.ResponseError) and str(answer)==expected,answer
                            checks += 9
                        worker.join(timeout=2)
                        assert not worker.is_alive()
                        blocked_results.append((waiter.read(), waiter.read(), client.lrange('eval:busy-list',0,-1)))
                        assert client.ping() and client.eval('return 42',0)==42
                        checks += 2
                    finally:
                        waiter.close()
                        if peer: peer.close()
                        if worker.is_alive():
                            try: client.execute_command('SCRIPT','KILL')
                            except redis.RedisError: pass
                            worker.join(timeout=10)
            finally: owner.close()
    finally:
        reference.config_set('lua-time-limit',original)
    assert blocked_results[:3] == blocked_results[3:], blocked_results
    checks += 6
    return checks


def check_busy_watch_expiry(actual, reference):
    """WATCH uses fresh time; Lua retains its frozen key/field expiry view."""
    results=[]
    original=reference.config_get('lua-time-limit')['lua-time-limit']
    reference.config_set('lua-time-limit',100)
    try:
        for client in (actual,reference):
            kwargs=dict(client.connection_pool.connection_kwargs)
            kwargs['socket_timeout']=15
            owner=redis.Redis(**kwargs)
            owner.ping()
            try:
                for field in (False,True):
                    for write_after in (False,True):
                        client.delete('eval:busy-watch')
                        watcher=Client(kwargs['port'],kwargs.get('host','127.0.0.1'))
                        watcher.socket.settimeout(15)
                        watcher.cmd('HELLO',kwargs.get('protocol',2))
                        setup=("redis.call('HSET',KEYS[1],'f','before');redis.call('HPEXPIRE',KEYS[1],50,'FIELDS',1,'f');" if field else "redis.call('SET',KEYS[1],'before','PX',50);")
                        update=("redis.call('HSET',KEYS[1],'f','after');" if field else "redis.call('SET',KEYS[1],'after');") if write_after else ''
                        read="redis.call('HGET',KEYS[1],'f')" if field else "redis.call('GET',KEYS[1])"
                        duration=5.5 if client is actual else .5
                        source=setup+f'local finish=os.clock()+{duration};while os.clock()<finish do end;'+update+'return '+read
                        replies=queue.Queue()
                        def run():
                            try: replies.put(owner.eval(source,1,'eval:busy-watch'))
                            except Exception as error: replies.put(error)
                        worker=threading.Thread(target=run,daemon=True)
                        worker.start()
                        try:
                            deadline=time.monotonic()+12
                            while True:
                                try: client.ping()
                                except redis.ResponseError as error:
                                    assert str(error).startswith('BUSY '),error
                                    break
                                assert replies.empty() and time.monotonic()<deadline, 'script did not become busy'
                                time.sleep(.005)
                            assert watcher.cmd('WATCH','eval:busy-watch')==b'OK'
                            reply=replies.get(timeout=10)
                            assert reply==(b'after' if write_after else b'before'),reply
                            # Force expiry rather than relying on background cron.
                            client.execute_command(*(['HGET','eval:busy-watch','f'] if field else ['GET','eval:busy-watch']))
                            assert watcher.cmd('MULTI')==b'OK'
                            assert watcher.cmd('SET','eval:busy-observer','done')==b'QUEUED'
                            results.append(watcher.cmd('EXEC'))
                        finally:
                            worker.join(timeout=15)
                            watcher.close()
                        assert not worker.is_alive()
            finally: owner.close()
    finally: reference.config_set('lua-time-limit',original)
    assert results[:4]==results[4:]==[[b'OK'],[b'OK'],None,None],results
    return 32


def check_coroutine_kill(actual, reference):
    fixtures=json.loads((Path(__file__).resolve().parents[1]/'crates/cache-core/src/engine/scripting/control-fixtures.json').read_text())
    cases=fixtures['killed_return_cases']
    assert len(cases)==4
    original=reference.config_get('lua-time-limit')['lua-time-limit']
    reference.config_set('lua-time-limit',100)
    results=[]
    def normalized(value):
        if isinstance(value,RedisError): return ('error',str(value))
        if isinstance(value,list): return [normalized(item) for item in value]
        return value
    try:
        for client in (actual,reference):
            kwargs=client.connection_pool.connection_kwargs
            client.delete('after-kill')
            for case in cases:
                owner=Client(kwargs['port'],kwargs.get('host','127.0.0.1'))
                owner.socket.settimeout(15)
                try:
                    owner.cmd('HELLO',kwargs.get('protocol',2))
                    owner.socket.sendall(frame('EVAL',case['source'],0))
                    deadline=time.monotonic()+12
                    while True:
                        try: client.ping()
                        except redis.ResponseError as error:
                            assert str(error).startswith('BUSY '),error
                            break
                        assert time.monotonic()<deadline, 'script did not become busy'
                        time.sleep(.005)
                    assert client.execute_command('SCRIPT','KILL')==b'OK'
                    result=normalized(owner.read())
                    results.append((result,client.get('after-kill')))
                    assert client.ping()
                finally:
                    owner.close()
    finally: reference.config_set('lua-time-limit',original)
    assert results[:4]==results[4:],results
    assert results[2]==(b'OK',b'written'),results
    return 12
