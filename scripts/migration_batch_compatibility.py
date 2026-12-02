"""Shared native/Flaro MIGRATE KEYS behavior checks, using isolated test keys."""
from integration import RedisError
PREFIX = '{bar}migration-batch:'

def seed(source):
    for suffix in ['a','b','c','duplicate','copy','last']:
        assert source.cmd('SET', PREFIX+suffix, 'source-'+suffix) == b'OK'

def check(source, target, port, importing=False):
    def target_cmd(*args):
        if importing: assert target.cmd('ASKING') == b'OK'
        return target.cmd(*args)
    def source_value(key):
        value = source.cmd('GET', key)
        if isinstance(value, RedisError) and str(value).startswith('ASK '): return None
        return value
    def migrate(keys, *options):
        return source.cmd('MIGRATE','127.0.0.1',port,'',0,5000,*options,'KEYS',*keys)
    def busy(reply):
        assert isinstance(reply, RedisError) and str(reply) == 'ERR Target instance replied with error: BUSYKEY Target key name already exists.', reply
    a,b,c = [PREFIX+suffix for suffix in ['a','b','c']]
    assert target_cmd('SET',b,'destination-b') == b'OK'
    busy(migrate([a,b,c]))
    assert [source_value(key) for key in [a,b,c]] == [None,b'source-b',None]
    assert [target_cmd('GET',key) for key in [a,b,c]] == [b'source-a',b'destination-b',b'source-c']
    assert migrate([a,b,c], 'REPLACE') == b'OK'
    assert source_value(b) is None and target_cmd('GET',b) == b'source-b'
    duplicate = PREFIX+'duplicate'
    busy(migrate([duplicate,duplicate]))
    assert source_value(duplicate) is None
    assert target_cmd('GET',duplicate) == b'source-duplicate'
    copy = PREFIX+'copy'
    busy(migrate([copy,copy], 'COPY'))
    assert source_value(copy) == target_cmd('GET',copy) == b'source-copy'
    assert migrate([copy,copy], 'COPY','REPLACE') == b'OK'
    assert source_value(copy) == b'source-copy'
    assert migrate([copy], 'REPLACE') == b'OK'
    last = PREFIX+'last'
    assert migrate([PREFIX+'absent',last]) == b'OK'
    assert source_value(last) is None and target_cmd('GET',last) == b'source-last'
    assert migrate([PREFIX+'absent']) == b'NOKEY'
    assert migrate([]) == b'NOKEY'
    invalid = source.cmd('MIGRATE','127.0.0.1',port,copy,0,5000,'KEYS',copy)
    assert isinstance(invalid,RedisError) and str(invalid) == 'ERR When using MIGRATE KEYS option, the key argument must be set to the empty string', invalid
    print('MIGRATE KEYS partial errors, duplicates, COPY/REPLACE, missing keys, and syntax passed')
