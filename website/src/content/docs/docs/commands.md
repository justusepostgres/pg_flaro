---
title: Command Compatibility
description: Supported RESP2/RESP3 commands, data types, transactions, introspection, and intentional exclusions in pg_flaro.
---

`pg_flaro` accepts RESP2 and RESP3 arrays of bulk strings as well as Redis-style inline commands (up to 64 KiB per inline line, 1 MiB per command frame) on database `0`. Keys, hash fields, values, and collection members are binary-safe, and command names are case-insensitive.

:::note
Streams and Pub/Sub are intentionally outside the compatibility target. Push notifications, client-side tracking, and databases other than `0` are not implemented. Use `COMMAND INFO` to verify implemented commands at runtime.
:::

## Connection, Transactions & Introspection

| Area | Commands | Notes |
| --- | --- | --- |
| **Connection** | `PING`, `ECHO`, `QUIT`, `HELLO`, `RESET`, `SELECT 0`, `TIME` | `HELLO` negotiates RESP2/RESP3, `SETNAME`, and `AUTH`, reporting Flaro's product/version. `RESET` restores RESP2. |
| **Transactions** | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | Optimistic guards via key-local versions; up to 4,096 commands and 1 MiB queue storage per `MULTI`; atomic persistence admission. |
| **Discovery** | `COMMAND`, `COMMAND COUNT`, `COMMAND INFO`, `COMMAND LIST`, `COMMAND GETKEYS`, `COMMAND GETKEYSANDFLAGS`, `COMMAND DOCS`, `COMMAND HELP` | Key extraction and command metadata for cluster-aware clients and Lua/ACLs; `LIST` filters by `PATTERN`, `ACLCAT`, or `MODULE`. |
| **Telemetry** | `INFO [section ...]`, `PGCACHE.STATS`, `PGCACHE.IOSTATS` | `INFO` supports `Server`, `Clients`, `Memory`, `Stats`, `CPU`, `Cluster`, and `Keyspace` (with `DEFAULT`/`ALL`/`EVERYTHING`). `PGCACHE.IOSTATS` requires the `io-diagnostics` feature. |
| **Client Control** | `CLIENT HELP`, `ID`, `INFO`, `LIST`, `KILL`, `PAUSE`, `UNPAUSE`, `SETNAME`, `GETNAME`, `SETINFO`, `REPLY`, `NO-TOUCH`, `NO-EVICT`, `UNBLOCK` | Local `WRITE`/`ALL` pauses, access-clock suppression (`NO-TOUCH`), client-eviction exemption (`NO-EVICT`), and blocking waiter cancellation (`UNBLOCK`). |

## Strings, Bitmaps & HyperLogLog

| Area | Commands | Notes |
| --- | --- | --- |
| **Strings** | `GET`, `MGET`, `SET`, `GETEX`, `GETDEL`, `GETSET`, `SETEX`, `PSETEX`, `SETNX`, `MSET`, `MSETNX`, `APPEND`, `STRLEN`, `GETRANGE`, `SUBSTR`, `SETRANGE`, `INCR`, `INCRBY`, `DECR`, `DECRBY`, `INCRBYFLOAT` | `SET` supports `NX`/`XX`/`GET`/`KEEPTTL`/`EX`/`PX`/`EXAT`/`PXAT`. `INCRBYFLOAT` uses native `long double` arithmetic and persists computed decimal bytes. |
| **Bitmaps** | `GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS`, `BITFIELD`, `BITFIELD_RO`, `BITOP` | Signed/unsigned `BITFIELD` (`#` offsets, `WRAP`/`SAT`/`FAIL`); `BITOP` supports `AND`, `OR`, `XOR`, `NOT`, `DIFF`, `DIFF1`, `ANDOR`, and `ONE`. |
| **HyperLogLog** | `PFADD`, `PFCOUNT`, `PFMERGE`, `PFDEBUG`, `PFSELFTEST` | Redis `HYLL` format (16,384 6-bit registers, MurmurHash64A, Ertl estimator, sparse/dense promotion at 3,000 bytes). |

## Keys, Expiry & Serialization

| Area | Commands | Notes |
| --- | --- | --- |
| **Keys & Expiry** | `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `RENAME`, `RENAMENX`, `COPY`, `RANDOMKEY`, `KEYS`, `DBSIZE`, `SCAN`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`, `TOUCH`, `OBJECT` (`IDLETIME`, `FREQ`, `REFCOUNT`, `HELP`), `FLUSHDB`, `FLUSHALL` | `UNLINK` reclaims values on a dedicated background worker after admission/commit. `EXPIRE*` supports `NX`/`XX`/`GT`/`LT`. `SCAN` uses opaque cursors and supports `MATCH`, `COUNT`, and `TYPE`. |
| **Dump / Sort** | `DUMP`, `RESTORE`, `SORT`, `SORT_RO` | `DUMP` exports Redis RDB v12 payloads with CRC64; `RESTORE` validates checksums and accepts raw/integer/LZF strings, listpacks, quicklists, and field-expiry hashes. `SORT` supports numeric/`ALPHA`, `ASC`/`DESC`, `LIMIT`, `BY`, `GET`, and `STORE`. |

## Collections & Geospatial

| Type | Commands | Notes |
| --- | --- | --- |
| **Hashes** | `HSET`, `HMSET`, `HSETNX`, `HGET`, `HGETDEL`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT`, `HSTRLEN`, `HRANDFIELD`, `HSCAN`, `HGETEX`, `HSETEX`, `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST` | Supports `COL1` and `COL2` (per-field expiration) binary persistence encodings and `HSCAN NOVALUES`. |
| **Lists** | `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LPOS`, `LINSERT`, `LMOVE`, `RPOPLPUSH`, `LMPOP`, `LSET`, `LTRIM`, `LREM` | Structurally shared vectors with blocking pops (`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`) scheduled at 1-ms polling intervals. |
| **Sets** | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SRANDMEMBER`, `SPOP`, `SSCAN`, `SMOVE`, `SUNION`, `SINTER`, `SDIFF`, `SINTERCARD`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE` | Binary-safe flat hash tables; `SINTERCARD` short-circuits at `LIMIT`. |
| **Sorted Sets** | `ZADD`, `ZINCRBY`, `ZREM`, `ZSCORE`, `ZMSCORE`, `ZCARD`, `ZCOUNT`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZRANGESTORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX`, `ZLEXCOUNT`, `ZREMRANGEBYLEX`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZPOPMIN`, `ZPOPMAX`, `ZMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZRANDMEMBER`, `ZSCAN`, `ZUNION`, `ZUNIONSTORE`, `ZINTER`, `ZINTERSTORE`, `ZINTERCARD`, `ZDIFF`, `ZDIFFSTORE` | `binary64` scores with lexicographical tie-breaking; `ZADD` supports `NX`/`XX`/`GT`/`LT`/`CH`/`INCR`. |
| **Geospatial** | `GEOADD`, `GEOPOS`, `GEOHASH`, `GEODIST`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEORADIUS`, `GEORADIUSBYMEMBER` (+ `_RO` variants) | 52-bit interleaved geohash scores inside sorted sets; supports `FROMMEMBER`/`FROMLONLAT`, `BYRADIUS`/`BYBOX`, `ASC`/`DESC`, `COUNT`/`ANY`. |

For detailed semantics, encoding formats, and complexity notes, see [`docs/data-types.md`](https://github.com/justusepostgres/pg_flaro/blob/main/docs/data-types.md) and [`docs/redis-compatibility-roadmap.md`](https://github.com/justusepostgres/pg_flaro/blob/main/docs/redis-compatibility-roadmap.md) in the repository.
