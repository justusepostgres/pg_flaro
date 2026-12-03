<p align="center">
  <img alt="pg_flaro" src="assets/pg-flaro-logo-dark.svg#gh-dark-mode-only" width="460">
  <img alt="pg_flaro" src="assets/pg-flaro-logo.svg#gh-light-mode-only" width="460">
</p>

<p align="center">
  <strong>An in-memory, Redis-compatible RESP2/RESP3 server embedded inside PostgreSQL.</strong><br>
  In-memory cache speed backed by WAL-logged PostgreSQL tables—no separate cache tier to operate.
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

## Overview

`pg_flaro` is a PostgreSQL extension written in Rust (`pgrx`) that runs an in-memory RESP2/RESP3 cache server directly inside **PostgreSQL 17, 18, and 19** on Linux (`amd64`, `arm64`) and macOS. Standard Redis clients (`redis-cli`, `redis-py`, etc.) connect over TCP while PostgreSQL handles persistence, replication, and high availability.

- **PostgreSQL-native persistence:** Writes flush asynchronously to standard WAL-logged tables, preserving keys, types, and millisecond TTLs across restarts, streaming replication, and CloudNativePG promotion.
- **In-memory RESP2/RESP3 engine:** A dedicated Rust event loop serves pipelined commands, `MULTI`/`EXEC` transactions, optimistic `WATCH` guards, and nonblocking `UNLINK` directly from memory.
- **Rich data structures & scripting:** Binary-safe strings, bitmaps, HyperLogLog, hashes (with per-field TTLs), lists (with blocking pops), sets, sorted sets (with geospatial queries), Lua 5.1 scripts, and durable Lua Function libraries.
- **Security & horizontal scaling:** Durable PostgreSQL-backed ACLs and opt-in Redis Cluster client mode with `MOVED`/`ASK` routing and online slot migration.

---

## Architecture

```mermaid
flowchart LR
    Clients["Redis Clients (RESP2 / RESP3)"]

    subgraph PG["PostgreSQL 17-19"]
        subgraph Worker["pg_flaro Background Worker"]
            Engine["Rust Event Loop + In-Memory Store"]
            Writer["Persistence Thread (Batched Tx)"]
        end

        Tables[("WAL-Logged Tables")]
        Compactor["pg_flaro_compactor (Journal Mode)"]
        WAL[("WAL & Streaming Replication")]
    end

    Clients <-->|"TCP :6380"| Engine
    Engine -->|"Bounded FIFO Queue"| Writer
    Writer -->|"Batched WAL Commit"| Tables
    Tables -.->|"Startup Recovery"| Engine
    Tables <-->|"Optional Compaction"| Compactor
    Tables --> WAL
```

A single `pgrx` background worker hosts the Rust TCP event loop and the PostgreSQL persistence thread (only the persistence thread calls PostgreSQL SPI/heap APIs):

- **Write-behind pipeline:** Mutations update memory immediately once capacity is reserved in a bounded FIFO queue, then coalesce and flush in batched `synchronous_commit=on` transactions.
- **Direct mode (default):** Persists directly to `cache_store.entries` using tuple-location hints for updates and batched `MERGE` for inserts.
- **Journal mode (`pg_flaro.journal = on`):** Appends batches to bounded WAL-logged segments (`cache_journal.segment0/1`) while a separate `pg_flaro_compactor` worker materializes them into `cache_journal.entries`.
- **Recovery & HA:** On startup or standby promotion (`pg_is_in_recovery() = false`), the worker reloads the full live dataset from PostgreSQL before opening the TCP listener.

---

## Quick Start

### 1. Configure PostgreSQL

Add `pg_flaro` to `postgresql.conf` and restart PostgreSQL:

```conf
shared_preload_libraries = 'pg_flaro'
pg_flaro.database = 'postgres'
pg_flaro.port = 6380
pg_flaro.memory_mb = 64
pg_flaro.flush_ms = 100
```

> [!IMPORTANT]
> `pg_flaro.listen_address` defaults to `127.0.0.1`. Configure an `ACL SETUSER` password before exposing the RESP port beyond loopback.

### 2. Enable the Extension

Connect as a superuser to `pg_flaro.database`:

```sql
CREATE EXTENSION pg_flaro;
-- Optional: if built with FEATURES=journal-prototype and pg_flaro.journal = on
CREATE EXTENSION pg_flaro_journal;
```

### 3. Connect a Redis Client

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

### Container Images & CloudNativePG

Multi-arch (`linux/amd64`, `linux/arm64`) CloudNativePG images are published to GHCR:

```text
ghcr.io/justusepostgres/pg_flaro:17
ghcr.io/justusepostgres/pg_flaro:18
ghcr.io/justusepostgres/pg_flaro:19
```

Manifests for single-shard HA ([`deploy/cnpg/cluster.yaml`](deploy/cnpg/cluster.yaml)) and 3-shard clusters ([`deploy/cnpg/sharded.yaml`](deploy/cnpg/sharded.yaml)) are documented in the [CNPG deployment guide](deploy/cnpg/README.md).

### Build from Source

Requires Rust `1.99.1+`, `clang`/`libclang`/`llvm-ar`, Python 3 (for integration tests), and PostgreSQL 17, 18, or 19 development headers (`pgrx` is pinned to `0.20.1`; `cargo-pgrx` is not required).

```sh
git clone https://github.com/justusepostgres/pg_flaro.git
cd pg_flaro

cargo test --locked
make build PG_CONFIG=/path/to/postgresql/bin/pg_config
make install PG_CONFIG=/path/to/postgresql/bin/pg_config
```

Pass `FEATURES=journal-prototype` to `make install` to enable journal persistence mode, or `DESTDIR=/staging/path` to stage files for packaging.

### Standalone In-Memory Harness

Run the RESP engine without PostgreSQL for quick local protocol testing:

```sh
cargo run -p pg-flaro-core --bin memory-server -- 6380
```

---

## Performance

Measured on Linux ARM64 (4-CPU OCI A1, 24 GiB RAM, loopback) comparing `pg_flaro` (PostgreSQL 17.11 WAL journal mode) against **Redis 8.2.11** (`appendfsync everysec`) using `memtier 2.5.2` (50/50 `SET`/`GET`, 1M keys, 32-byte payloads, pipeline 10, 100 connections, 3 × 180 s alternating rounds):

| Metric | pg_flaro | Redis 8.2.11 (AOF everysec) |
| --- | ---: | ---: |
| **Throughput (ops/s)** | **586,618** *(1.50×)* | 390,423 |
| **p99 latency** | **5.471 ms** | 7.551 ms |
| **p99.9 latency** | 13.375 ms | **12.799 ms** |
| **Trailing durability barrier** | **124 ms** | 262 ms |
| **Whole-test cgroup CPU (incl. client)** | 3.04 cores | 1.87 cores |

All rounds passed zero-error checks, exact write counts, and full PostgreSQL recovery across all 1M keys after restart. For `redis-benchmark` results, 32-case collection benchmarks, and tail-latency caveats, see the [Linux ARM64 performance report](docs/collection-performance-arm64.md) and [benchmark runner](bench/README.md).

---

## Configuration

### PostgreSQL GUCs (`postgresql.conf`, restart required)

| Setting | Default | Description |
| --- | --- | --- |
| `pg_flaro.database` | `'postgres'` | Target database hosting the extension and tables. |
| `pg_flaro.listen_address` | `'127.0.0.1'` | IP address bound by the RESP TCP listener. |
| `pg_flaro.port` | `6380` | RESP TCP port (`1024`–`65535`). |
| `pg_flaro.memory_mb` | `64` | In-memory dataset budget in MiB (`1`–`16384`). |
| `pg_flaro.flush_ms` | `100` | Target write-behind flush interval in ms (`1`–`60000`). |
| `pg_flaro.journal` | `off` | Enable WAL journal + compactor (`journal-prototype` build). |
| `pg_flaro.journal_pending_mb` | `16` | Pending journal queue budget in MiB (`16`–`128`). |
| `pg_flaro.cluster_config` | *(unset)* | Single-line JSON topology for Redis Cluster client mode. |

Runtime parameters (`maxclients`, `maxmemory-clients`, `timeout`, `tcp-keepalive`) can be adjusted live via `CONFIG GET` / `CONFIG SET`.

---

## Command Compatibility

`pg_flaro` supports binary-safe keys and values on database `0` over RESP2 and RESP3:

| Area | Highlights |
| --- | --- |
| **Strings & Bitmaps** | `GET`/`SET` (full options), `MGET`/`MSET`, `INCR*`, `APPEND`, `GETRANGE`/`SETRANGE`, `BIT*` |
| **Collections** | Hashes (including per-field `HEXPIRE`/`HTTL`), Lists (including `BLPOP`/`BRPOP`/`BLMOVE`), Sets, Sorted Sets, Geospatial (`GEO*`), HyperLogLog (`PF*`) |
| **Keys & Transactions** | `DEL`, `UNLINK`, `SCAN`, `EXPIRE*`/`TTL*`, `SORT`, `DUMP`/`RESTORE`, `MULTI`/`EXEC`/`WATCH` |
| **Scripting** | Lua 5.1 (`EVAL`, `EVALSHA`, `SCRIPT`) and durable Function libraries (`FUNCTION`, `FCALL`) |
| **Admin, ACL & Cluster** | `INFO`, `COMMAND`, `CONFIG`, `CLIENT`, durable `ACL` rules, opt-in `CLUSTER` / `MIGRATE`, `PGFLARO.STATS` |

See the full reference guides for [Data Types](docs/data-types.md), [Redis Cluster Mode](docs/redis-cluster.md), and the [Command Compatibility Tracker](docs/redis-compatibility-roadmap.md).

---

## Limitations & Scope

- **Async write-behind durability:** Ordinary writes reply before PostgreSQL WAL commit; a process crash or `kill -9` can lose uncommitted queued writes.
- **No key eviction:** Reaches `OOM` at `pg_flaro.memory_mb` (no LRU/LFU eviction). Database `0` only; 1 MiB max command frame; 2 MiB max queued client output.
- **Out of scope:** Streams, Pub/Sub, TLS, Redis replication/Sentinel, cluster gossip bus, and runtime `maxmemory` resizing.
- **Schema ownership:** Direct SQL mutations to `cache_store.*` or `cache_journal.*` are unsupported and do not update in-memory state. Remove `pg_flaro` from `shared_preload_libraries` and restart before dropping the extension.

---

## Development & Documentation

```sh
# Rust unit tests
cargo test --locked

# Local PostgreSQL integration & recovery suite (PG 17, 18, or 19)
make integration PG_CONFIG=/path/to/postgresql/bin/pg_config
```

- **Documentation site:** [justusepostgres.github.io/pg_flaro](https://justusepostgres.github.io/pg_flaro/) (source in [`website/`](website/))
- **Reference docs:** [`docs/`](docs/) · [`deploy/cnpg/README.md`](deploy/cnpg/README.md)
