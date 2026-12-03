<p align="center">
  <img alt="pg_flaro" src="assets/pg-flaro-logo-dark.svg#gh-dark-mode-only" width="460">
  <img alt="pg_flaro" src="assets/pg-flaro-logo.svg#gh-light-mode-only" width="460">
</p>

<p align="center">
  <strong>What if Redis lived inside PostgreSQL?</strong><br>
  An in-memory RESP2/RESP3 cache backed by WAL-logged tables—so you don't need another cache database.
</p>

<p align="center">
  <a href="https://justusepostgres.github.io/pg_flaro/"><img alt="Docs" src="https://img.shields.io/badge/Docs-pg__flaro-F04F47"></a>
  <img alt="PostgreSQL 17 | 18 | 19" src="https://img.shields.io/badge/PostgreSQL-17%20|%2018%20|%2019-336791">
  <img alt="RESP2 | RESP3" src="https://img.shields.io/badge/Protocol-RESP2%20|%20RESP3-F04F47">
  <img alt="Rust + pgrx" src="https://img.shields.io/badge/Engine-Rust%20%2B%20pgrx-11161F">
</p>

<p align="center">
  <a href="https://github.com/justusepostgres">
    <img alt="justusepostgres" src="assets/justusepostgres/justusepostgres-avatar.svg" width="24">
  </a><br>
  <sub>A <a href="https://github.com/justusepostgres">justusepostgres</a> project</sub>
</p>

---

## Why pg_flaro?

`pg_flaro` embeds an in-memory, Redis-compatible RESP2/RESP3 server directly inside **PostgreSQL 17, 18, and 19** using Rust and `pgrx`, eliminating a separate Redis cluster for workloads that fit in memory and persist to PostgreSQL.

- **WAL-logged PostgreSQL persistence** — Mutations flush asynchronously into ordinary WAL-logged PostgreSQL tables (`cache_store.entries` or `cache_journal.*`), preserving values, types, and absolute Unix-millisecond TTLs across restarts, streaming replication, and CloudNativePG promotion.
- **In-memory RESP2 & RESP3 speed** — A dedicated Rust event loop serves TCP clients directly from an in-memory map with pipelining, `MULTI`/`EXEC` transactions, optimistic `WATCH`/`UNWATCH` guards, and nonblocking `UNLINK` reclamation.
- **Rich data structures & Lua 5.1** — Supports binary-safe strings, bitmaps, HyperLogLog, hashes (with per-field expiration), lists (with blocking pops), sets, sorted sets (with geospatial queries), `SORT`, `DUMP`/`RESTORE`, ephemeral scripts, and durable Lua Function libraries.
- **Durable ACLs & opt-in Redis Cluster mode** — Manage users, key/command selectors, and `ACL LOG` with PostgreSQL-persisted rules, or shard across independent PostgreSQL/CNPG clusters with `MOVED`/`ASK` routing and online slot migration.
- **No separate cache tier to operate** — Preload the shared library in PostgreSQL, run `CREATE EXTENSION pg_flaro;`, and connect standard Redis clients (`redis-cli`, `redis-py`).

> [!NOTE]
> `pg_flaro` supports **PostgreSQL 17, 18, and 19** on **Linux (`amd64`/`x86_64` and `arm64`)** and **macOS**. Extension-specific commands use the `PGFLARO.*` prefix. Ordinary write acknowledgments precede PostgreSQL WAL commit (uncommitted writes can be lost on crash), and Streams and Pub/Sub are intentionally outside the compatibility target.

---

## Linux ARM64 Performance

Compared against **Redis 8.2.11** (AOF `appendfsync everysec`) and PostgreSQL 17.11 WAL-logged journal write-behind on a 4-CPU OCI A1 ARM64 host (24 GiB RAM, 500 GiB Balanced block volume, loopback connections, `memtier 2.5.2`, 50/50 `SET`/`GET` over 1M keys with 32-byte payloads, pipeline 10, 100 connections across 4 client threads, 180 s per round over 3 alternating rounds):

| Metric | pg_flaro | Redis 8.2.11 (AOF everysec) |
| --- | ---: | ---: |
| **Throughput (ops/s)** | **586,618** *(1.50×)* | 390,423 |
| **p99 latency** | **5.471 ms** | 7.551 ms |
| **p99.9 latency** | 13.375 ms | **12.799 ms** |
| **Trailing durability barrier** | **124 ms** | 262 ms |
| **Whole-test cgroup CPU (incl. client)** | 3.04 cores | 1.87 cores |

All rounds passed zero-error/miss checks, exact accepted write counts, durability barriers, and full PostgreSQL materialization across all one million keys after restart.

<details>
<summary><strong>Additional benchmarks: redis-benchmark, collections &amp; methodology caveats</strong></summary>

### Stock `redis-benchmark` (10,000 keys, 50 connections, 1 thread, 2M requests/command, 3 runs)

| Value bytes | Pipeline | Command | pg_flaro median ops/s | Redis median ops/s | Ratio |
| ---: | ---: | --- | ---: | ---: | ---: |
| 64 | 1 | `GET` | 95,324 | 98,707 | 0.97× |
| 64 | 1 | `SET` | 96,297 | 102,323 | 0.94× |
| 64 | 16 | `GET` | 1,305,483 | 990,589 | **1.32×** |
| 64 | 16 | `SET` | 839,983 | 518,135 | **1.62×** |
| 4096 | 1 | `GET` | 85,970 | 90,510 | 0.95× |
| 4096 | 1 | `SET` | 74,358 | 43,609 | **1.71×** |
| 4096 | 16 | `GET` | 415,110 | 349,956 | **1.19×** |
| 4096 | 16 | `SET` | 203,169 | 56,400 | **3.60×** |

### Modified benchmark client (fresh binary bytes per `SET`, 2 client threads, 3 runs)

| Value bytes | Pipeline | Command | pg_flaro median ops/s | Redis median ops/s | Ratio |
| ---: | ---: | --- | ---: | ---: | ---: |
| 64 | 1 | `GET` | 156,556 | 137,504 | **1.14×** |
| 64 | 1 | `SET` | 139,733 | 114,976 | **1.22×** |
| 64 | 16 | `GET` | 1,392,758 | 995,520 | **1.40×** |
| 64 | 16 | `SET` | 841,751 | 523,697 | **1.61×** |
| 4096 | 1 | `GET` | 109,721 | 100,346 | **1.09×** |
| 4096 | 1 | `SET` | 86,666 | 45,725 | **1.90×** |
| 4096 | 16 | `GET` | 416,146 | 352,858 | **1.18×** |
| 4096 | 16 | `SET` | 219,563 | 56,820 | **3.86×** |

### Collection benchmark (Linux ARM64, 32 fixed-size cases)

- `pg_flaro` achieved higher median throughput in **31 of 32 cases** (up to **2.33×** Redis), with the remaining case (1,024-field `HSET`, pipeline 1) **0.33% slower**.
- **Tail-latency caveat:** Larger 1,024-element write p99 latency was **1.04–1.98× Redis**, and in the modified string benchmark `64B p1 SET` p99 was `0.791 ms` vs. `0.735 ms` and `4 KiB GET` p99.9 was `2.711 / 6.831 ms` vs. `2.055 / 6.015 ms` at pipeline 1/16.
- **Sustained write compaction limit:** In an earlier 3-minute 1M-key `SET`/`GET` test under the former 100-ms admission deadline, sustained writes exhausted journal capacity (`MISCONF`). Backpressure now waits for capacity, and beating Redis remains a workload-specific target rather than a universal parity claim.
- Full data & runner: [Linux ARM64 collection report](docs/collection-performance-arm64.md) · [Collection bench runner](bench/README.md)

</details>

---

## Quick Start

### 1. Preload and configure PostgreSQL

Add `pg_flaro` to `postgresql.conf` (append to any existing `shared_preload_libraries` list) and restart PostgreSQL:

```conf
shared_preload_libraries = 'pg_flaro'
pg_flaro.database = 'postgres'
pg_flaro.port = 6380
pg_flaro.memory_mb = 64
pg_flaro.flush_ms = 100
```

> [!IMPORTANT]
> Set `pg_flaro.listen_address` explicitly if remote/pod clients need access (default is `127.0.0.1`), and configure an `ACL SETUSER` password before exposing the RESP port beyond loopback.

### 2. Enable the extension

Connect as a superuser to the configured `pg_flaro.database` and run:

```sql
CREATE EXTENSION pg_flaro;
```

For journal persistence mode (`pg_flaro.journal = on`), build with `FEATURES=journal-prototype` and also run `CREATE EXTENSION pg_flaro_journal;`.

### 3. Connect any Redis client

Use RESP2 or RESP3 on database `0`:

```sh
redis-cli -h 127.0.0.1 -p 6380 SET greeting "hello from postgres" PX 60000
redis-cli -h 127.0.0.1 -p 6380 GET greeting
redis-cli -h 127.0.0.1 -p 6380 HSET user:42 name "Ada" role "admin"
redis-cli -h 127.0.0.1 -p 6380 PGFLARO.STATS
```

```python
import redis

cache = redis.Redis(host="127.0.0.1", port=6380, protocol=3)
cache.set("greeting", "hello", px=60000)
assert cache.get("greeting") == b"hello"
```

---

## Installation

### Build from Source

**Prerequisites:** Rust `1.99.1+`, a C/C++ compiler toolchain (`clang`, `libclang`, and `llvm-ar`), Python 3 (for integration scripts), and **PostgreSQL 17, 18, or 19** server development headers and binaries (`pgrx` is pinned to `0.20.1`; `cargo-pgrx` is not required).

```sh
git clone https://github.com/justusepostgres/pg_flaro.git
cd pg_flaro

cargo test --locked
# Makefile auto-detects PG 17, 18, or 19 from PG_CONFIG:
make build PG_CONFIG=/path/to/postgresql/bin/pg_config
make install PG_CONFIG=/path/to/postgresql/bin/pg_config
```

To target a specific PostgreSQL major version directly with Cargo, pass `--no-default-features --features pg17` (or `pg18`, `pg19`) alongside `PGRX_PG_CONFIG_PATH`.

To include journal-mode persistence (`pg_flaro.journal = on`):

```sh
make install FEATURES=journal-prototype PG_CONFIG=/path/to/postgresql/bin/pg_config
```

Use `DESTDIR=/staging/path` to stage a package.

### Native ARM64 Archive

From an extracted native Linux ARM64 archive (tested on Debian 12, PostgreSQL 17.11; see `manifest.json` for checksums):

```sh
PG_CONFIG=/path/to/postgresql/bin/pg_config
install -m 755 pg_flaro.so "$("$PG_CONFIG" --pkglibdir)/pg_flaro.so"
install -m 644 pg_flaro.control pg_flaro_journal.control \
  pg_flaro--0.1.0.sql pg_flaro_journal--0.1.0.sql \
  "$("$PG_CONFIG" --sharedir)/extension/"
```

### Container Image & CloudNativePG

Multi-arch (`linux/amd64` and `linux/arm64`) CloudNativePG images for PostgreSQL 17, 18, and 19 are built and published by CI to GitHub Container Registry:

```text
ghcr.io/justusepostgres/pg_flaro:17
ghcr.io/justusepostgres/pg_flaro:18
ghcr.io/justusepostgres/pg_flaro:19
```

You can also build from source using [`deploy/cnpg/Dockerfile`](deploy/cnpg/Dockerfile) (defaults to PostgreSQL 17; override `PG_MAJOR`, `PG_BUILD_IMAGE`, and `CNPG_BASE_IMAGE` for PostgreSQL 18 or 19) and deploy with [`deploy/cnpg/cluster.yaml`](deploy/cnpg/cluster.yaml) (single-shard HA with planned promotion) or [`deploy/cnpg/sharded.yaml`](deploy/cnpg/sharded.yaml) (3-shard synchronous cluster). See the [CNPG deployment guide](deploy/cnpg/README.md) for image tagging, `NetworkPolicy` isolation notes, and promotion verification.

### Non-persistent local harness

Run the standalone in-memory RESP engine without PostgreSQL for quick protocol testing:

```sh
cargo run -p pg-flaro-core --bin memory-server -- 6380
```

---

## Architecture & Configuration

```text
Redis client ──► TCP (RESP2 / RESP3) ──► Rust event loop + in-memory engine
                                                 │ bounded FIFO channel
                                                 ▼
                                        PostgreSQL bgworker main thread
                                                 │ batched WAL-logged tx
                                                 ▼
                              cache_store.entries  (or cache_journal.segment0/1)
```

One `pgrx` background worker hosts both the TCP RESP network thread and the PostgreSQL persistence main thread. Only the main thread calls PostgreSQL SPI/heap APIs.

- **Write-behind contract:** A write succeeds once capacity is reserved in the bounded persistence queue and memory is updated. The event loop stages batches on a 5-ms handoff target (or 128 KiB), coalesces repeated keys, and flushes in one `synchronous_commit=on` transaction.
- **Direct mode (default):** Writes directly to `cache_store.entries` using validated tuple-location hints for existing keys and typed-array SQL `MERGE` for new keys, with hash indexes over full binary keys.
- **Journal mode (`pg_flaro.journal = on`):** Appends batches into two bounded WAL-logged tables (`cache_journal.segment0` / `segment1`) while a separate `pg_flaro_compactor` background worker materializes sealed segments into `cache_journal.entries`.
- **Startup recovery:** Restores the full live dataset from WAL-logged tables before opening the TCP listener. Standbys wait until PostgreSQL promotion completes (`pg_is_in_recovery() = false`) before listening.

### PostgreSQL GUCs (`postgresql.conf`, restart required)

| Setting | Default | Description |
| --- | --- | --- |
| `pg_flaro.database` | `'postgres'` | Database where `pg_flaro` tables and extension live. |
| `pg_flaro.listen_address` | `'127.0.0.1'` | IP address bound by the RESP TCP listener. |
| `pg_flaro.port` | `6380` | RESP TCP port (`1024`–`65535`). |
| `pg_flaro.memory_mb` | `64` | In-memory dataset accounting budget in MiB (`1`–`16384`). |
| `pg_flaro.flush_ms` | `100` | Target write-behind flush interval in ms (`1`–`60000`). |
| `pg_flaro.journal` | `off` | Enable bounded WAL journal + compactor (`journal-prototype` build). |
| `pg_flaro.journal_pending_mb` | `16` | Pending queue budget in MiB (`16`–`128`, `journal-prototype` build). |
| `pg_flaro.cluster_config` | *(unset)* | Single-line JSON bootstrap topology for Redis Cluster client mode. |

### Runtime `CONFIG GET` / `CONFIG SET`

Volatile per-node parameters configurable at runtime include `maxclients` (default `128`), `maxmemory-clients` (default `0` / disabled; minimum nonzero `128 KiB`), `timeout` (idle expiry in seconds, default `0`), and `tcp-keepalive` (default `300 s`), plus `CONFIG RESETSTAT`.

---

## Command Compatibility

Keys, hash fields, values, and members are binary-safe on database `0` over RESP2 and RESP3 (`HELLO`, `RESET`).

| Category | Supported Commands |
| --- | --- |
| **Connection & Info** | `PING`, `ECHO`, `QUIT`, `HELLO`, `RESET`, `SELECT 0`, `TIME`, `INFO`, `COMMAND` (`COUNT`, `INFO`, `LIST`, `GETKEYS`, `GETKEYSANDFLAGS`, `DOCS`, `HELP`), `CONFIG` (`GET`, `SET`, `RESETSTAT`, `HELP`), `PGFLARO.STATS` |
| **Transactions** | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| **ACLs & Client Control** | `AUTH`, `ACL` (`SETUSER`, `DELUSER`, `WHOAMI`, `USERS`, `CAT`, `LIST`, `LOG`, `GETUSER`, `DRYRUN`, `GENPASS`, `LOAD`, `SAVE`, `HELP`), `CLIENT` (`ID`, `INFO`, `LIST`, `KILL`, `PAUSE`, `UNPAUSE`, `SETNAME`, `GETNAME`, `SETINFO`, `REPLY`, `NO-TOUCH`, `NO-EVICT`, `UNBLOCK`, `HELP`) |
| **Strings & Bitmaps** | `GET`, `MGET`, `SET` (`NX`/`XX`/`GET`/`KEEPTTL`/`EX`/`PX`/`EXAT`/`PXAT`), `GETEX`, `GETDEL`, `GETSET`, `SETEX`, `PSETEX`, `SETNX`, `MSET`, `MSETNX`, `APPEND`, `STRLEN`, `GETRANGE`, `SUBSTR`, `SETRANGE`, `INCR`, `INCRBY`, `DECR`, `DECRBY`, `INCRBYFLOAT`, `GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS`, `BITFIELD`, `BITFIELD_RO`, `BITOP` |
| **Keys, Expiry & Serialization** | `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `RENAME`, `RENAMENX`, `COPY`, `RANDOMKEY`, `KEYS`, `DBSIZE`, `SCAN`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`, `TOUCH`, `OBJECT` (`IDLETIME`, `FREQ`, `REFCOUNT`, `HELP`), `DUMP`, `RESTORE`, `SORT`, `SORT_RO`, `FLUSHDB`, `FLUSHALL` |
| **Hashes & Field Expiry** | `HSET`, `HMSET`, `HSETNX`, `HGET`, `HGETDEL`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT`, `HSTRLEN`, `HRANDFIELD`, `HSCAN`, `HGETEX`, `HSETEX`, `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST` |
| **Lists** | `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LPOS`, `LINSERT`, `LMOVE`, `RPOPLPUSH`, `LMPOP`, `LSET`, `LTRIM`, `LREM` |
| **Sets** | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SRANDMEMBER`, `SPOP`, `SSCAN`, `SMOVE`, `SUNION`, `SINTER`, `SDIFF`, `SINTERCARD`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE` |
| **Sorted Sets & Geospatial** | `ZADD`, `ZINCRBY`, `ZREM`, `ZSCORE`, `ZMSCORE`, `ZCARD`, `ZCOUNT`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZRANGESTORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX`, `ZLEXCOUNT`, `ZREMRANGEBYLEX`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZPOPMIN`, `ZPOPMAX`, `ZMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZRANDMEMBER`, `ZSCAN`, `ZUNION`, `ZUNIONSTORE`, `ZINTER`, `ZINTERSTORE`, `ZINTERCARD`, `ZDIFF`, `ZDIFFSTORE`, `GEOADD`, `GEOPOS`, `GEOHASH`, `GEODIST`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEORADIUS`, `GEORADIUSBYMEMBER` (+ `_RO`) |
| **HyperLogLog** | `PFADD`, `PFCOUNT`, `PFMERGE`, `PFDEBUG`, `PFSELFTEST` |
| **Lua 5.1 & Functions** | `SCRIPT` (`LOAD`, `EXISTS`, `FLUSH`), `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, `FUNCTION` (`LOAD`, `DELETE`, `FLUSH`, `DUMP`, `RESTORE`, `LIST`, `KILL`, `HELP`, `STATS`), `FCALL`, `FCALL_RO` |
| **Cluster (Opt-in)** | `CLUSTER` (`SLOTS`, `SHARDS`, `NODES`, `MYID`, `INFO`, `KEYSLOT`, `COUNTKEYSINSLOT`, `GETKEYSINSLOT`, `SETSLOT`), `ASKING`, `MIGRATE`, `PGFLARO.MIGRATION` |

See the detailed guides for [Collections, Hashes, Geo & HyperLogLog](docs/data-types.md), [Redis Cluster Client Mode](docs/redis-cluster.md), and the [Compatibility Tracker](docs/redis-compatibility-roadmap.md).

---

## Limits & Scope

- **Non-durable until WAL commit:** Ordinary write commands reply before PostgreSQL commits; crashes or `kill -9` can lose uncommitted queued writes.
- **Memory capacity & frame bounds:** No key eviction (`OOM` when `pg_flaro.memory_mb` is reached); 1 MiB max command frame; 2 MiB max queued client output; database `0` only.
- **Excluded features:** Streams, Pub/Sub, TLS, Redis replication/Sentinel, cluster gossip bus, and runtime `maxmemory` resizing are not implemented.
- **Schema & lifecycle:** Direct SQL writes to `cache_store.*` / `cache_journal.*` are unsupported and do not invalidate memory. Disable `shared_preload_libraries` and restart before dropping the extension.

---

## Development & Testing

```sh
# Rust unit tests
cargo test --locked

# Isolated local PostgreSQL integration & recovery suite (PG 17, 18, or 19)
make integration PG_CONFIG=/path/to/postgresql/bin/pg_config

# Collection, cluster & function differential suites (with Redis 8.2.11 reference)
PGRX_PG_CONFIG_PATH=/path/to/pg_config python3 scripts/collections_integration.py --redis-server /path/to/redis-server
PGRX_PG_CONFIG_PATH=/path/to/pg_config python3 scripts/cluster_integration.py --journal
PGRX_PG_CONFIG_PATH=/path/to/pg_config python3 scripts/function_cluster_integration.py --protocol 3 --journal
```

An optional `io-diagnostics` Cargo feature enables `PGFLARO.IOSTATS` socket counters (compiled out of standard and benchmark builds).

## Documentation

Full documentation and landing site sources live in [`website/`](website/) alongside repository reference documents in [`docs/`](docs/) and [`deploy/cnpg/README.md`](deploy/cnpg/README.md).
