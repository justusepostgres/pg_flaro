#!/usr/bin/env python3
"""Capture exact Lua return-value wires from a disposable pinned Redis 8.2.11.

Only the curated expressions below execute. No existing Redis instance is used.
Run with --redis-server PATH; output is checked in for offline Rust regression tests.
"""
import argparse
import hashlib
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
EXPRESSIONS = [
    'nil', 'false', 'true', '0', '42', '-3.9', '3.9', '9007199254740993', '0/0', '1/0', '-1/0', '1e50', '-1e50',
    '""', '"a\\000b\\255"', '{}', '{1,false,3}', '{1,nil,3}', '{x=1}',
    '{[2]=2}', '{{1},{2,false},{}}', 'function() end',
    '{err="ERR failure"}', '{err="failure"}', '{err=""}',
    '{err="ERR a\\r\\nb\\000ignored"}', '{err="ERR \\255"}',
    '{ok="OK"}', '{ok="a\\r\\nb\\000ignored"}', '{ok="\\255"}',
    '{err="ERR first",ok="second",[1]="ignored"}', '{err=1,ok="OK"}',
    '{ok=1,[1]="array"}',
    '{double=1.25}', '{double=0}', '{double=-0.0}', '{double=1/0}',
    '{double=-1/0}', '{double=0/0}', '{double=1e-7}', '{double=1e20}',
    '{double="1.25",[1]="array"}', '{ok="OK",double=2}',
    '{big_number="123456789012345678901234567890"}',
    '{big_number="-123456789012345678901234567890"}',
    '{big_number="123\\r\\n456\\000789"}',
    '{verbatim_string={format="txt",string="hello\\000\\255"}}',
    '{verbatim_string={format="t",string="value"}}',
    '{verbatim_string={format="abcdef",string="value"}}',
    '{verbatim_string={format="x\\000y",string="value"}}',
    '{verbatim_string={format=1,string="value"},[1]="fallback"}',
    '{map={a=1}}', '{map={[2]=false}}', '{map={}}',
    '{set={a=true}}', '{set={a=false}}', '{set={}}',
    '{map={a={set={b=true}}}}',
    '{{double=1.5},{big_number="12345678901234567890"},{ok="OK"},{err="ERR no"}}',
    'setmetatable({}, {__index=function() return 42 end})',
    'setmetatable({7}, {__len=function() return 0 end})',
]

REQUEST_CASES = []
for name in ['EVAL','EVAL_RO','EVALSHA','EVALSHA_RO']:
    for body in ['return 42', 'return {KEYS,ARGV}', '#!lua\nreturn 42',
                 '#!lua flags=no-writes\nreturn 42', '#!lua flags=allow-oom\nreturn 42',
                 '#!lua flags=allow-stale,no-writes\nreturn 42',
                 '#!lua flags=no-cluster\nreturn 42',
                 '#!lua flags=no-writes\nreturn redis.pcall("SET","k","v")']:
        sha = hashlib.sha1(body.encode()).hexdigest()
        sha_form = name.startswith('EVALSHA')
        REQUEST_CASES.append(dict(setup=[['SCRIPT','LOAD',body]] if sha_form else [],
                                  command=[name,sha.upper() if sha_form else body,'1','key','arg'],sha=sha))
for name in ['EVAL','EVAL_RO','EVALSHA','EVALSHA_RO']:
    for count in ['', '-1', '+1', '01', '-0', ' 0', '0 ', '1', '9223372036854775808', '0\0']:
        body = 'return 42';sha=hashlib.sha1(body.encode()).hexdigest()
        REQUEST_CASES.append(dict(setup=[],command=[name,sha if name.startswith('EVALSHA') else body,count],sha=sha))
    REQUEST_CASES.append(dict(setup=[],command=[name,'return 42'],sha='0'*40))
for sha in ['', 'a'*39, 'a'*41, 'g'*40, 'a'*39+'\0']:
    for count in ['0','bad']:
        REQUEST_CASES.append(dict(setup=[],command=['EVALSHA',sha,count],sha='0'*40))
for body in ['#!lua flags=no-writes', '#!python\nreturn 1', '#!lua flags=unknown\nreturn 1']:
    REQUEST_CASES.append(dict(setup=[],command=['EVAL',body,'0'],sha=hashlib.sha1(body.encode()).hexdigest()))

UNORDERED_REPLY_NORMALIZER = """
local function normalized(value)
  if type(value) ~= 'table' then return value end
  if value.set then
    local members={}
    for member in pairs(value.set) do members[#members+1]=normalized(member) end
    table.sort(members,function(a,b) return cjson.encode(a)<cjson.encode(b) end)
    return members
  elseif value.map then
    local pairs_list={}
    for key,item in pairs(value.map) do pairs_list[#pairs_list+1]={normalized(key),normalized(item)} end
    table.sort(pairs_list,function(a,b) return cjson.encode(a[1])<cjson.encode(b[1]) end)
    return pairs_list
  end
  for i=1,#value do value[i]=normalized(value[i]) end
  return value
end
"""
for name in ['EVAL','EVAL_RO']:
    for protocol in [2,3]:
        for source in [
            "local t=redis.call('TIME');return {#t,type(t[1]),type(t[2]),tonumber(t[1])>0,tonumber(t[2])>=0 and tonumber(t[2])<1000000}",
            "return redis.call('COMMAND','INFO','GET')",
            "return redis.call('COMMAND','GETKEYS','SET','key','value')",
            "return redis.call('COMMAND','GETKEYSANDFLAGS','MGET','one','two')",
            "return redis.call('COMMAND','DOCS','GET')",
            "return redis.call('COMMAND','COUNT')>0",
            "return redis.call('COMMAND','LIST','FILTERBY','PATTERN','g?t')",
            "return redis.pcall('COMMAND','not-a-subcommand')",
        ]:
            body=f'redis.setresp({protocol});'+source
            if protocol == 3:
                # Raw RESP3 retains container types, so the Rust comparator can
                # normalize sets/maps. RESP2 loses those tags on down-conversion:
                # also exercise a real Lua script that canonicalizes its result
                # before returning it, on both clients, without guessing shapes.
                REQUEST_CASES.append(dict(setup=[],command=[name,body,'0'],sha=hashlib.sha1(body.encode()).hexdigest(),clients=[3]))
                body='redis.setresp(3);'+UNORDERED_REPLY_NORMALIZER+';local function result() '+source+' end;return normalized(result())'
            REQUEST_CASES.append(dict(setup=[],command=[name,body,'0'],sha=hashlib.sha1(body.encode()).hexdigest()))

ERROR_SCRIPTS = [
    "return redis.call('GET')", "return redis.sha1hex()", "return redis.setresp(4)",
    "error('failure')", "error('failure',0)", "local x=1\nerror('failure')",
    "error(42)", "error(nil)", "error(false)", "error({})",
    "error({err='WRONGTYPE custom'})", "error({err=42})", "error({err=false})",
    "error({err='ERR a\\r\\nb\\000ignored'})",
    "local function f() error('nested') end; f()",
    "local function f() error('nested') end; return f()",
    "loadstring(\"error('inner')\",'@pgcache_fake')()",
    "loadstring(\"error('inner')\",'@global_guard')()",
    "return missing_global", "return nil + 1",
    "redis.call('GET')", "redis.call('SET','key','value');redis.call('LPUSH','key','x')",
    "redis.call('SET','key',{})", "redis.sha1hex()", "redis.setresp(4)",
    "error(redis.status_reply('OK'))",
    "error(setmetatable({err='ERR custom'},{__newindex=function(t,k,v) rawset(t,k,v) end}))",
    "error(math)",
]
for source in ERROR_SCRIPTS:
    for prefix in ['', '#!lua flags=no-writes\n']:
        body=prefix+source
        REQUEST_CASES.append(dict(setup=[],command=['EVAL',body,'0'],sha=hashlib.sha1(body.encode()).hexdigest()))

HELPER_SCRIPTS = []
for expression in ["''", "'abc'", "'a\\000b\\255'", "'\\r\\nERR msg\\r\\n'",
                   "'ERR msg'", "'-ERR msg'", "'message'", "'ERR'", "'-'", "'--ERR msg'",
                   "' code'", "'ERR  spaced '", "'ERR \\r\\n'", "'a\\000ignored'",
                   '0', '-0', '1.25', '1e20', '1e-10', 'math.huge', '0/0',
                   'true', 'false', 'nil', '{}', 'function() end']:
    for helper in ['sha1hex', 'status_reply', 'error_reply']:
        HELPER_SCRIPTS.append(f'return redis.{helper}({expression})')
        if helper != 'sha1hex':
            HELPER_SCRIPTS.append(f"local r=redis.{helper}({expression});return {{r.ok or false,r.err or false}}")
for helper in ['sha1hex', 'status_reply', 'error_reply']:
    for args in ['', "'one','two'"]:
        suffix = ','+args if args else ''
        HELPER_SCRIPTS.append(f"local ok,r=pcall(redis.{helper}{suffix});if ok then return r else return {{err=r}} end")
HELPER_SCRIPTS.extend([
    "return {redis.REDIS_VERSION,redis.REDIS_VERSION_NUM,redis.LOG_DEBUG,redis.LOG_VERBOSE,redis.LOG_NOTICE,redis.LOG_WARNING}",
    "return pcall(string.dump,redis.log)",
    "local ok=pcall(function() redis.LOG_NOTICE=99 end);return ok",
    "return pcall(string.dump,redis.call)",
    "return pcall(string.dump,redis.pcall)",
    "return pcall(string.dump,redis.sha1hex)",
    "return pcall(string.dump,redis.setresp)",
    "return select('#',redis.setresp(2))",
    "return select('#',redis.call('PING'))",
    "return select('#',redis.sha1hex('abc'))",
    "local ok,e=pcall(function() redis.sha1hex=1 end);return ok",
    "local r=redis.status_reply('OK');r.ok='changed';return r",
    "local r=redis.error_reply('ERR original');r.err='ERR changed';return r",
    "local t=setmetatable({}, {__tostring=function() return 'not coerced' end});return redis.sha1hex(t)",
])

for arguments in ["", "2", "'bad','message'", "true,'message'", "nil,'message'",
                  "{},'message'", "-1,'message'", "4,'message'", "0/0,'message'",
                  "math.huge,'message'", "-math.huge,'message'", "-0.5,'message'",
                  "3.9,'message'", "'2','message'", "0,'hidden'", "1,'hidden'",
                  "2,'notice'", "3,'warning'", "2,{},'later'", "2,nil,false,42,1.25",
                  "2,'binary\\000tail\\255'", "2,'line\\nnext'",
                  "2,setmetatable({}, {__tostring=function() error('unused') end})"]:
    HELPER_SCRIPTS.append(f"local ok,e=pcall(function() return select('#',redis.log({arguments})) end);if ok then return e else return {{err=e}} end")

for helper in ['replicate_commands','debug','breakpoint']:
    for args in ['', "'message'", 'nil', 'false', '1,2,3', '{} ,function() end',
                 "setmetatable({}, {__tostring=function() error('must not stringify') end})"]:
        HELPER_SCRIPTS.append(f'return redis.{helper}({args})')
        HELPER_SCRIPTS.append(f"return select('#',redis.{helper}({args}))")
    HELPER_SCRIPTS.append(f'return pcall(string.dump,redis.{helper})')
    HELPER_SCRIPTS.append(f'local ok=pcall(function() redis.{helper}=false end);return ok')

POLICY_COMMANDS = [
    ['SET','key','value'], ['GET','key'], ['SORT','key'], ['SORT_RO','key'],
    ['BITFIELD','key','GET','u8','0'], ['BITFIELD_RO','key','GET','u8','0'],
    ['BLPOP','key','0'], ['MULTI'], ['EXEC'], ['DISCARD'], ['WATCH','key'],
    ['SCRIPT','LOAD','return 1'], ['SCRIPT','LOAD'], ['SCRIPT','EXISTS','abc'],
    ['SCRIPT','FLUSH'], ['SCRIPT','unknown'], ['SCRIPT'],
    ['CLIENT','ID'], ['CLIENT','SETNAME','name'], ['CLIENT','unknown'],
    ['CLUSTER','NODES'], ['CLUSTER','SETSLOT','1','STABLE'],
    ['COMMAND','COUNT'], ['COMMAND','INFO','GET'], ['COMMAND','BOGUS'],
    ['mUlTi'], ['sCrIpT','LoAd','return 1'], ['SET'], ['not-a-command'],
]

RUNTIME_SCRIPTS = [
    "return redis.pcall('definitely_unknown')",
    "local function pack(...) return {select('#',...),...} end;return pack(pcall(function() return 1,nil,3,nil end))",
    "local function pack(...) return {select('#',...),...} end;return pack(pcall(function() error({}) end))",
    "local function pack(...) return {select('#',...),...} end;return pack(pcall(function() error({err=false}) end))",
    "return {pcall(function() error({err=42}) end)}",
    "return {pcall(function() error({err='test'}) end)}",
    "local ok,e=xpcall(function() redis.call('GET') end,function(e) return type(e) end);return {ok,e}",
    "local ok,e=pcall(redis.call,'GET');return type(e)",
    "return redis.pcall()",
    "return redis.pcall('SET','key',{})",
    "return redis.pcall('SET','key',true)",
    "return redis.pcall('SET','key',nil)",
    "local ok,e=pcall(redis.call,'GET');return {ok,e.err}",
    "return redis.pcall('SET','key')",
    "return redis.call('ECHO','a\\000b\\255')",
    "redis.call('SET','key','value');return redis.call('GET','key')",
    "redis.call('SET','key','value');return redis.pcall('LPUSH','key','x')",
    "redis.setresp(3);return redis.call('GET','missing')==nil",
    "return redis.call('GET','missing')==false",
]
for number in ['0','-0','1','-1','1.25','1e9','1e20','1e-10','math.huge','-math.huge','0/0',
               '4503599627370495','4503599627370496','4611686018427387904','-4611686018427387904',
               '9223372036854775808','1e-6','1e-7','1e15','1e16','1e17','5e-324','1.7976931348623157e308']:
    RUNTIME_SCRIPTS.append(f"return redis.call('ECHO',{number})")
for argument in ['','1','4','nil','true','2,3',"'3'",'2.9','3.1']:
    RUNTIME_SCRIPTS.append(f"local ok,e=pcall(redis.setresp{',' + argument if argument else ''});if ok then return 'ok' else return e.err end")

SANDBOX_SCRIPTS = [
    "return {_VERSION,type(math),type(string),type(table),type(coroutine),type(os.clock)}",
    "return {rawget(_G,'io')==nil,rawget(_G,'debug')==nil,rawget(_G,'package')==nil,rawget(_G,'require')==nil,rawget(_G,'dofile')==nil,rawget(_G,'loadfile')==nil,rawget(_G,'print')==nil}",
    "return {rawget(_G,'setfenv')==nil,rawget(_G,'getfenv')==nil,rawget(_G,'newproxy')==nil}",
    "local n=0;for k in pairs(os) do n=n+1 end;return n",
    "local t={3,1};rawset(t,3,2);table.sort(t);table.insert(t,4);return table.concat(t,',')",
    "return loadstring('return 42')()",
    "return load(function() return nil end)()==nil",
    "local b=string.dump(function() return 42 end);return loadstring(b)==nil",
    "local b=string.dump(function() return 42 end);local done=false;return load(function() if not done then done=true;return b end end)==nil",
    "local ok,err=pcall(function() return not_a_global end);return {ok,string.find(err,\"Script attempted to access nonexistent global variable 'not_a_global'\",1,true)~=nil}",
]
for statement in ["new_global=1", "math=1", "math.pi=1", "math.newfield=1",
                  "rawset(_G,'x',1)", "rawset(math,'pi',1)", "setmetatable(math,{})",
                  "setmetatable(_G,{})", "table.insert(math,3)",
                  "getmetatable('').__index={}", "rawset(getmetatable(''),'__index',{})",
                  "getmetatable(_G).__index=nil", "loadstring('math.pi=0')()"]:
    SANDBOX_SCRIPTS.append("local ok,err=pcall(function() " + statement +
                           " end);return {ok,string.find(err,'Attempt to modify a readonly table',1,true)~=nil}")

LIBRARY_SCRIPTS = []
for value in ['0','1','-1','2147483647','2147483648','4294967295','4294967296',
              '0.5','1.5','2.5','-1.5','1e20','0/0','1/0','-1/0','"0xff"','"42"']:
    for operation in ['tobit','bnot','bswap']:
        LIBRARY_SCRIPTS.append(f'return bit.{operation}({value})')
    for width in ['0','1','4','8','9','-4','-8','-2147483648']:
        LIBRARY_SCRIPTS.append(f'return bit.tohex({value},{width})')
    for shift in ['0','1','31','32','33','-1','-32','1.5']:
        LIBRARY_SCRIPTS.append('return {' + ','.join(f'bit.{op}({value},{shift})' for op in
                                                   ['lshift','rshift','arshift','rol','ror']) + '}')
for operation in ['band','bor','bxor']:
    for args in ['0','-1','0xff,0xf0,0xaa','2147483648,4294967295','1.5,3.5','"15",7']:
        LIBRARY_SCRIPTS.append(f'return bit.{operation}({args})')
for call in ['bit.tobit()', 'bit.band()', 'bit.band(1,{})', 'bit.lshift(1)',
             'bit.bor(false)', 'bit.tohex(1,"bad")']:
    LIBRARY_SCRIPTS.append('local ok,err=pcall(function() return '+call+' end);return {ok,err}')
for fmt,args in [('>i4','-123456'),('<I4','4294967295'),('bB','-128,255'),
                 ('>hH','-32768,65535'),('<i8','-123456789'),('>fd','1.5,-3.25'),
                 ('c3','"a\\000b"'),('s','"hello"'),('!4bxi4','1,42'),('', '')]:
    comma=',' if args else ''
    LIBRARY_SCRIPTS.append(f'return struct.pack("{fmt}"{comma}{args})')
    LIBRARY_SCRIPTS.append(f'return {{struct.unpack("{fmt}",struct.pack("{fmt}"{comma}{args}))}}')
for fmt in ['b','h','l','T','i8','I2','f','d','c3','!4bi4','>bxi4','']:
    LIBRARY_SCRIPTS.append(f'return struct.size("{fmt}")')
for call in ['struct.pack("?",1)','struct.unpack("i4","")','struct.pack("c4","x")',
             'struct.size("s")','struct.pack("!3i4",1)','struct.unpack("s","abc")',
             'struct.pack("B")','struct.pack("c1",false)']:
    LIBRARY_SCRIPTS.append('local ok,err=pcall(function() return '+call+' end);return {ok,err}')
LIBRARY_SCRIPTS += [
    "return tostring(struct.unpack('d',struct.pack('d',1.25)))",
    "local ok,err=pcall(function() bit.tobit=nil end);return {ok,string.find(err,'readonly table',1,true)~=nil}",
    "local ok,err=pcall(function() rawset(struct,'pack',nil) end);return {ok,string.find(err,'readonly table',1,true)~=nil}",
]

MSGPACK_SCRIPTS = []
for value in ['nil','false','true','0','1','-1','127','128','255','256','65535','65536',
              '-32','-33','-128','-129','-32768','-32769','2147483647','2147483648',
              '4294967295','4294967296','9007199254740992','-9007199254740992',
              '1.25','-3.5','1e100','1/0','-1/0','0/0','""','"a\\000b\\255"',
              '{}','{1,2,3}','{a=42}','{[3]="sparse"}','{false,true}',
              'function() end','{{1},{2}}']:
    MSGPACK_SCRIPTS.append(f'return cmsgpack.pack({value})')
    MSGPACK_SCRIPTS.append(f'return {{cmsgpack.unpack(cmsgpack.pack({value}))}}')
for length in [31,32,255,256,65535,65536]:
    MSGPACK_SCRIPTS.append(f'local s=string.rep("x",{length});local p=cmsgpack.pack(s);return {{string.len(p),string.sub(p,1,6),cmsgpack.unpack(p)==s}}')
for count in [15,16,255,256]:
    MSGPACK_SCRIPTS.append(f'local a={{}};for i=1,{count} do a[i]=i end;local p=cmsgpack.pack(a);return {{string.len(p),string.sub(p,1,8),#cmsgpack.unpack(p)}}')
for byte in range(256):
    MSGPACK_SCRIPTS.append(f'local ok,value=pcall(function() return cmsgpack.unpack(string.char({byte})) end);return {{ok,value}}')
for call in ['cmsgpack.pack()', 'cmsgpack.unpack()', 'cmsgpack.unpack({})',
             'cmsgpack.unpack_one("abc",-1)', 'cmsgpack.unpack_limit("abc",-1)',
             'cmsgpack.unpack_one("abc",4)', 'cmsgpack.unpack(string.char(0x81,0xc0,1))',
             'cmsgpack.unpack(string.char(0x91))']:
    MSGPACK_SCRIPTS.append('local ok,value=pcall(function() return '+call+' end);return {ok,value}')
MSGPACK_SCRIPTS += [
    'return cmsgpack.pack(1,"x",false,nil)',
    'return {cmsgpack.unpack(cmsgpack.pack(1,"x",false))}',
    'return {cmsgpack.unpack_one(cmsgpack.pack(1,"x",false))}',
    'return {cmsgpack.unpack_one(cmsgpack.pack(1,"x",false),1)}',
    'return {cmsgpack.unpack_limit(cmsgpack.pack(1,"x",false),2)}',
    'return {cmsgpack.unpack_limit(cmsgpack.pack(1,"x",false),0)}',
    'return {cmsgpack.unpack_limit(cmsgpack.pack(1,"x",false),3)}',
    'return {cmsgpack.unpack_one("")}',
    'local a={};a[1]=a;return cmsgpack.pack(a)',
    'local a={};a.x=a;return cmsgpack.pack(a)',
    'return {cmsgpack._NAME,cmsgpack._VERSION}',
    "local ok,err=pcall(function() cmsgpack.pack=nil end);return {ok,string.find(err,'readonly table',1,true)~=nil}",
]


def lua_bytes(value):
    data = value if isinstance(value,bytes) else value.encode()
    return '"'+''.join('\\%03d'%byte for byte in data)+'"'

CJSON_SCRIPTS = []
def cjson_case(body):
    CJSON_SCRIPTS.append('local cjson=cjson.new();'+body)
def cjson_call(expression):
    cjson_case('local ok,value=pcall(function() return '+expression+' end);return {ok,value}')
for value in ['nil','cjson.null','false','true','0','-0.0','1.25','1e-7','1e20','1e100',
              '9007199254740993','1/0','-1/0','0/0','""','"a\\000b\\255"','"a\\r\\n\\t\\\"\\\\"',
              '{}','{1,2,3}','{cjson.null,false,true}','{a=1}','{a={b=2}}','{[3]="hole"}',
              '{[100]="sparse"}','{[1]="a",[3]="c"}','{[false]=1}','function() end']:
    cjson_call(f'cjson.encode({value})')
for source in ['null','true','false','0','-0','1.25','1e-7','1e20','""','"a\\u0000b"',
               '"\\u20ac"','"\\ud83d\\ude00"','[]','{}','[1,null,false]','{"a":1}',
               '{"a":{"b":2}}','{"a":1,"a":2}','  [1,2]  ', 'NaN','Infinity','-Infinity','0x10',
               '','[',']','{','{"a"}','[1,]','{"a":1,}','null extra','"\\ud800"',
               '"\\udc00"','"\\uZZZZ"','"\\x"','"unterminated','01','1.','1e','+1',
               b'"a\x00b"', b'"\xff"', b'\x00\x00']:
    cjson_call(f'cjson.encode(cjson.decode({lua_bytes(source)}))')
for precision in [1,2,7,14]:
    cjson_case(f'cjson.encode_number_precision({precision});return cjson.encode({{1.23456789012345,1e-9,1e20}})')
for setting in ['true','false','"null"']:
    cjson_case(f'cjson.encode_invalid_numbers({setting});local ok,v=pcall(cjson.encode,{{0/0,1/0,-1/0}});return {{ok,v}}')
for setting in ['true','false']:
    for source in ['NaN','Infinity','-Infinity','0x10']:
        cjson_case(f'cjson.decode_invalid_numbers({setting});local ok,v=pcall(cjson.decode,{lua_bytes(source)});return {{ok,tostring(v)}}')
for call in ['cjson.encode()', 'cjson.encode(1,2)', 'cjson.decode()', 'cjson.decode({})',
             'cjson.encode_number_precision(0)','cjson.encode_number_precision(15)',
             'cjson.encode_max_depth(0)','cjson.decode_max_depth(-1)',
             'cjson.encode_keep_buffer("bad")','cjson.encode_sparse_array(false,-1,1)',
             'cjson.encode_invalid_numbers("bad")','cjson.decode_invalid_numbers("bad")']:
    cjson_call(call)
CJSON_BODIES = [
    'return {cjson._NAME,cjson._VERSION,cjson.encode_max_depth(),cjson.decode_max_depth(),cjson.encode_number_precision(),cjson.encode_keep_buffer()}',
    'return {cjson.encode_sparse_array()}',
    'return {cjson.encode_invalid_numbers(),cjson.decode_invalid_numbers()}',
    'cjson.encode_sparse_array(true,2,10);return cjson.encode({[100]="x"})',
    'cjson.encode_sparse_array(false,2,100);return #cjson.encode({[100]="x"})',
    'cjson.encode_max_depth(2);local ok,v=pcall(cjson.encode,{{{1}}});return {ok,v}',
    'cjson.decode_max_depth(2);local ok,v=pcall(cjson.decode,"[[[1]]]");return {ok,v}',
    'local a={};a[1]=a;cjson.encode_max_depth(3);local ok,v=pcall(cjson.encode,a);return {ok,v}',
    'local result={};for i=1,10 do cjson.encode_keep_buffer(i%2==0);result[i]=cjson.encode({i}) end;return result',
    'local c=cjson.new();c.encode_number_precision(2);return {c.encode(1.2345),cjson.encode(1.2345)}',
    'local c=cjson.new();c.encode=function() return "mutable" end;return c.encode()',
    'local co=coroutine.create(function() return cjson.encode({42}) end);local ok,v=coroutine.resume(co);return {ok,v,cjson.encode({43})}',
    'local co=coroutine.create(function() cjson.encode_keep_buffer(false);return cjson.encode({42}) end);local ok,v=coroutine.resume(co);return {ok,v,cjson.encode({43})}',
    'local co=coroutine.create(function() return cjson.decode("[42]")[1] end);local ok,v=coroutine.resume(co);return {ok,v,cjson.decode("[43]")[1]}',
    'local ok,err=pcall(function() _G.cjson.encode=nil end);return {ok,string.find(err,"readonly table",1,true)~=nil}',
]
CJSON_BODIES += [
    'local ok,c=coroutine.resume(coroutine.create(function() return cjson.new() end));collectgarbage();return {ok,c.encode({42}),c.decode("[43]")[1]}',
    'local co=coroutine.create(function() return cjson.encode(string.rep("x",2000)) end);local ok,v=coroutine.resume(co);co=nil;collectgarbage();cjson.encode_keep_buffer(false);return {ok,#v,cjson.encode({44})}',
]
for body in CJSON_BODIES: cjson_case(body)

RANDOM_DEFAULT = 'local r={};for i=1,12 do r[i]=string.format("%.17g",math.random()) end;return r'
RANDOM_SCRIPTS = []
seeds = ['0','1','-1','123','-123','2147483647','2147483648','4294967295','4294967296',
         '1.9','-1.9','"42"','"0xff"','0/0','1/0','-1/0']
# Exercise the rare highest 31-bit sample, which Redis maps back to zero.
a=0x5deece66d; modulus=1<<32; carry=((0x330e*a+11)&((1<<48)-1))>>16
for high in [0xfffffffe,0xffffffff]:
    seeds.append(str(((high-carry)*pow(a,-1,modulus))%modulus))
for seed in seeds:
    RANDOM_SCRIPTS.append(f'math.randomseed({seed});'+RANDOM_DEFAULT)
    RANDOM_SCRIPTS.append(f'math.randomseed({seed});local r={{}};for i=1,32 do r[i]=math.random(-100,100) end;return r')
for args in ['1','2','100','2147483647','-5,5','0,0','-10,-1','1.9,8.9',
             '-2147483648,2147483647','0,2147483647','-2147483648,0','"1","5"',
             '0','-1','10,1','1,0','nil','{}','false','1,nil','1,{}','1,2,3',
             '2147483648','4294967296','0/0','1/0','-1/0']:
    RANDOM_SCRIPTS.append('math.randomseed(123);local ok,v=pcall(function() return math.random('+args+') end);return {ok,v,string.format("%.17g",math.random())}')
for args in ['', 'nil','{}','false','"bad"','123,456']:
    RANDOM_SCRIPTS.append('math.randomseed(123);local ok,v=pcall(function() return math.randomseed('+args+') end);return {ok,v,string.format("%.17g",math.random())}')
RANDOM_SCRIPTS += [
    'math.randomseed(123);local a=math.random();math.randomseed(123);return a==math.random()',
    'math.randomseed(123);local co=coroutine.create(function() return string.format("%.17g",math.random()) end);local ok,v=coroutine.resume(co);return {ok,v,string.format("%.17g",math.random())}',
    'math.randomseed(123);local co=coroutine.create(function() math.randomseed(456) end);coroutine.resume(co);return string.format("%.17g",math.random())',
    'math.randomseed(123);local ok,v=pcall(function() math.random=nil end);return {ok,string.find(v,"readonly table",1,true)~=nil}',
]

SETUP = [
    ['SET','str','value'], ['SET','binary','a\x00b'], ['SET','number','9007199254740993'],
    ['SET','lcs-a','ohmytext'], ['SET','lcs-b','mynewtext'],
    ['HSET','hash','field','value'], ['SADD','set','member'],
    ['ZADD','zset','1.25','member'], ['RPUSH','list','a','b'],
    ['GEOADD','geo','13.361389','38.115556','Palermo'],
]
COMMANDS = [
    ['GET','missing'], ['GET','binary'], ['INCR','number'], ['SET','new','value'],
    ['MGET','str','missing','binary'], ['LRANGE','list','0','-1'], ['HGETALL','hash'],
    ['HGETALL','absent'], ['SMEMBERS','set'], ['SMEMBERS','absent'],
    ['SUNION','set'], ['SINTER','set'], ['SDIFF','set'], ['SPOP','set','1'],
    ['ZSCORE','zset','member'], ['ZSCORE','zset','missing'],
    ['ZINCRBY','zset','0.5','member'], ['ZADD','zset','INCR','0.5','member'],
    ['ZMSCORE','zset','member','missing','member'],
    ['ZRANGE','zset','0','-1','WITHSCORES'], ['ZREVRANGE','zset','0','-1','WITHSCORES'],
    ['ZRANGEBYSCORE','zset','-inf','+inf','WITHSCORES'],
    ['ZREVRANGEBYSCORE','zset','+inf','-inf','WITHSCORES'],
    ['ZUNION','1','zset','WITHSCORES'], ['ZINTER','1','zset','WITHSCORES'],
    ['ZDIFF','1','zset','WITHSCORES'], ['ZRANK','zset','member','WITHSCORE'],
    ['ZREVRANK','zset','member','WITHSCORE'], ['HRANDFIELD','hash','1','WITHVALUES'],
    ['ZRANDMEMBER','zset','1','WITHSCORES'], ['ZPOPMIN','zset'], ['ZPOPMAX','zset','1'],
    ['ZMPOP','1','zset','MIN'], ['BZMPOP','0','1','zset','MAX'],
    ['BZPOPMIN','zset','0'], ['BZPOPMAX','zset','0'], ['BLPOP','missing','0'],
    ['GEOPOS','geo','Palermo','missing'],
    ['GEOSEARCH','geo','FROMMEMBER','Palermo','BYRADIUS','100','km','WITHCOORD','WITHDIST','WITHHASH'],
    ['GEORADIUS','geo','13.361389','38.115556','100','km','WITHCOORD'],
    ['LCS','lcs-a','lcs-b','IDX','WITHMATCHLEN'], ['HGET','str','field'],
]

def frame(args):
    parts = [f'*{len(args)}\r\n'.encode()]
    for arg in args:
        arg = str(arg).encode()
        parts += [f'${len(arg)}\r\n'.encode(),arg,b'\r\n']
    return b''.join(parts)


def read_frame(stream):
    line = stream.readline()
    if not line.endswith(b'\r\n'): raise RuntimeError('truncated Redis reply')
    kind, payload = line[:1], line[1:-2]
    if kind in (b'$',b'=',b'!'):
        length = int(payload)
        return line if length < 0 else line + stream.read(length + 2)
    if kind in (b'*',b'~',b'%'):
        count = max(0,int(payload)) * (2 if kind == b'%' else 1)
        return line + b''.join(read_frame(stream) for _ in range(count))
    return line


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--redis-server',type=Path,default=ROOT/'.local/redis-8.2.11/src/redis-server')
    options = parser.parse_args()
    version = subprocess.check_output([str(options.redis_server),'--version'],text=True).strip()
    if 'v=8.2.11 ' not in version: raise RuntimeError(f'Expected Redis 8.2.11: {version}')
    rows = []
    commands = []
    sandbox = []
    libraries = []
    msgpack = []
    cjson = []
    random = []
    runtime = []
    policy = []
    helpers = []
    acl_checks = []
    catalog=json.loads((ROOT/'crates/cache-core/src/engine/scripting/acl-commands.json').read_text())
    acl_calls=[]
    for name,(arity,children) in catalog.items():
        entries=[([name],arity)]+[([name,child],n) for child,n in children.items()]
        for prefix,n in entries:
            args=prefix+['x']*max(0,abs(n)-len(prefix))
            acl_calls.append(','.join(json.dumps(a) for a in args))
            if len(args)>1: acl_calls.append(','.join(json.dumps(a) for a in args[:-1]))
            if n>0: acl_calls.append(','.join(json.dumps(a) for a in args+['x']))
    acl_calls += ['', 'false', '{}', '42', "'GET',false", "'GET',1.5", "'GET','x','y'", "'gEt','x'", "'SCRIPT','kIlL'", "'SCRIPT','unknown'", "'script|kill'", "'SENTINEL','MASTERS'", "'GET\\000x','k'", "'unknown'", "'SET','k','v','invalid-option'"]
    # Experimental commands are absent from the standard executable catalog.
    acl_calls += ['"sflush","x","x"', '"sflush","x"']
    acl_scripts=[f'local ok,r=pcall(redis.acl_check_cmd{"," if args else ""}{args});return r' for args in acl_calls]
    requests = []
    with tempfile.TemporaryDirectory(prefix='lua-reference-') as work:
        endpoint = str(Path(work)/'redis.sock')
        with open(Path(work)/'redis.log','wb') as log:
            process = subprocess.Popen([str(options.redis_server),'--port','0','--unixsocket',endpoint,
                                        '--save','','--appendonly','no'],stdout=log,stderr=log)
            try:
                deadline = time.monotonic()+10
                while not Path(endpoint).exists():
                    if process.poll() is not None or time.monotonic()>deadline:
                        raise RuntimeError('Disposable Redis did not start')
                    time.sleep(.02)
                for client_resp in (2,3):
                    with socket.socket(socket.AF_UNIX) as connection:
                        connection.connect(endpoint)
                        with connection.makefile('rb') as stream:
                            connection.sendall(frame(['HELLO',client_resp]));read_frame(stream)
                            if client_resp == 2:
                                connection.sendall(frame(['EVAL',RANDOM_DEFAULT,0]))
                                random.append(dict(script=RANDOM_DEFAULT,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script in RANDOM_SCRIPTS:
                                connection.sendall(frame(['EVAL',script,0]))
                                random.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for read_only in (False, True):
                                for command in POLICY_COMMANDS:
                                    connection.sendall(frame(['FLUSHDB']));read_frame(stream)
                                    connection.sendall(frame(['EVAL_RO' if read_only else 'EVAL', 'return redis.pcall(unpack(ARGV))', 0, *command]))
                                    policy.append(dict(command=command,read_only=read_only,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for case in REQUEST_CASES:
                                if client_resp not in case.get('clients',[2,3]): continue
                                connection.sendall(frame(['FLUSHDB']));read_frame(stream)
                                connection.sendall(frame(['SCRIPT','FLUSH']));read_frame(stream)
                                for setup in case['setup']:
                                    connection.sendall(frame(setup));read_frame(stream)
                                connection.sendall(frame(case['command']))
                                wire = read_frame(stream).hex()
                                connection.sendall(frame(['SCRIPT','EXISTS',case['sha']]))
                                requests.append(dict(**case,client_resp=client_resp,wire=wire,exists=read_frame(stream).hex()))
                            for script in HELPER_SCRIPTS:
                                connection.sendall(frame(['EVAL',script,0]))
                                helpers.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script in acl_scripts:
                                connection.sendall(frame(['EVAL',script,0]))
                                acl_checks.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script in RUNTIME_SCRIPTS:
                                connection.sendall(frame(['FLUSHDB']));read_frame(stream)
                                connection.sendall(frame(['EVAL',script,0]))
                                runtime.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script in SANDBOX_SCRIPTS:
                                connection.sendall(frame(['EVAL',script,0]))
                                sandbox.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script in LIBRARY_SCRIPTS:
                                connection.sendall(frame(['EVAL',script,0]))
                                libraries.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script in MSGPACK_SCRIPTS:
                                connection.sendall(frame(['EVAL',script,0]))
                                msgpack.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script in CJSON_SCRIPTS:
                                connection.sendall(frame(['EVAL',script,0]))
                                cjson.append(dict(script=script,client_resp=client_resp,wire=read_frame(stream).hex()))
                            for script_resp in (2,3):
                                for expression in EXPRESSIONS:
                                    script = f'redis.setresp({script_resp}); return {expression}'
                                    connection.sendall(frame(['EVAL',script,0]))
                                    reply = read_frame(stream)
                                    rows.append(dict(expression=expression,script_resp=script_resp,
                                                     client_resp=client_resp,wire=reply.hex()))
                                for command in COMMANDS:
                                    connection.sendall(frame(['FLUSHDB']));read_frame(stream)
                                    for setup in SETUP:
                                        connection.sendall(frame(setup));read_frame(stream)
                                    script = f'redis.setresp({script_resp}); return redis.pcall(unpack(ARGV))'
                                    connection.sendall(frame(['EVAL',script,0,*command]))
                                    reply = read_frame(stream)
                                    commands.append(dict(command=command,script_resp=script_resp,
                                                         client_resp=client_resp,wire=reply.hex()))
            finally:
                process.terminate()
                try: process.wait(timeout=5)
                except subprocess.TimeoutExpired: process.kill();process.wait()
    target = ROOT/'crates/cache-core/src/engine/scripting/request-fixtures.json'
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':requests},indent=2)+'\n')
    print(f'Captured {len(requests)} native request cases in {target}')
    target = ROOT/'crates/cache-core/src/engine/scripting/helper-fixtures.json'
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':helpers},indent=2)+'\n')
    print(f'Captured {len(helpers)} native helper cases in {target}')
    target = ROOT/'crates/cache-core/src/engine/scripting/acl-fixtures.json'
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':acl_checks},indent=2)+'\n')
    print(f'Captured {len(acl_checks)} native ACL probe cases in {target}')
    target = ROOT/'crates/cache-core/src/engine/scripting/policy-fixtures.json'
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':policy},indent=2)+'\n')
    print(f'Captured {len(policy)} native policy cases in {target}')
    target = ROOT/'crates/cache-core/src/engine/scripting/runtime-fixtures.json'
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':runtime},indent=2)+'\n')
    print(f'Captured {len(runtime)} native runtime cases in {target}')
    target = ROOT/'crates/cache-core/src/engine/scripting/reply-fixtures.json'
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':rows},indent=2)+'\n')
    print(f'Captured {len(rows)} native Lua reply cases in {target}')
    target = target.with_name('command-reply-fixtures.json')
    target.write_text(json.dumps({'redis_version':'8.2.11','setup':SETUP,'cases':commands},indent=2)+'\n')
    print(f'Captured {len(commands)} native command reply cases in {target}')
    target = target.with_name('sandbox-fixtures.json')
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':sandbox},indent=2)+'\n')
    print(f'Captured {len(sandbox)} native sandbox cases in {target}')
    target = target.with_name('library-fixtures.json')
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':libraries},indent=2)+'\n')
    print(f'Captured {len(libraries)} native library cases in {target}')
    target = target.with_name('msgpack-fixtures.json')
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':msgpack},indent=2)+'\n')
    print(f'Captured {len(msgpack)} native MessagePack cases in {target}')
    target = target.with_name('cjson-fixtures.json')
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':cjson},indent=2)+'\n')
    print(f'Captured {len(cjson)} native CJSON cases in {target}')
    target = target.with_name('random-fixtures.json')
    target.write_text(json.dumps({'redis_version':'8.2.11','cases':random},indent=2)+'\n')
    print(f'Captured {len(random)} native random cases in {target}')

if __name__ == '__main__': main()
