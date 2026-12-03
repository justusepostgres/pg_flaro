---
title: Overview
description: "What if Redis lived inside PostgreSQL? An in-memory RESP2/RESP3 cache backed by WAL-logged tables—so you don't need another cache database."
---

`pg_flaro` embeds an in-memory, Redis-compatible RESP2/RESP3 server directly inside **PostgreSQL 17, 18, and 19** using Rust and `pgrx`. Live datasets stay in memory for fast client reads and writes while mutations flush asynchronously into ordinary WAL-logged PostgreSQL tables.

:::note
`pg_flaro` supports **PostgreSQL 17, 18, and 19** on **Linux (`amd64`/`x86_64` and `arm64`)** and **macOS**. The SQL extension, shared library, and configuration prefix currently remain named `pg_flaro`, and extension-specific commands use the `PGFLARO.*` prefix.
:::

## Why `pg_flaro`?

- **WAL-logged PostgreSQL persistence** — Values, data types, and absolute Unix-millisecond expirations flush into ordinary WAL-logged PostgreSQL tables (`cache_store.entries` or `cache_journal.*`), recovering across restarts, streaming replication, and CloudNativePG promotion.
- **In-memory RESP2 & RESP3 execution** — A dedicated Rust event loop handles TCP framing, pipelining, `MULTI`/`EXEC` transactions, optimistic `WATCH`/`UNWATCH` guards, and nonblocking `UNLINK` reclamation.
- **Rich data structures & Lua 5.1** — Supports binary-safe strings, bitmaps, HyperLogLog, hashes (with per-field expiration), lists (with blocking pops), sets, sorted sets (with geospatial queries), `SORT`, `DUMP`/`RESTORE`, ephemeral scripts, and durable Lua Function libraries.
- **Durable ACLs & opt-in Redis Cluster mode** — Manage users, key patterns, command/category selectors, and `ACL LOG` with PostgreSQL-persisted rules, or shard across independent PostgreSQL/CNPG clusters with `MOVED`/`ASK` routing and online slot migration.
- **No external cache cluster to run** — Preload the shared library in PostgreSQL, enable `CREATE EXTENSION pg_flaro;`, and connect standard Redis clients.

## How it works

1. **Single `pgrx` background worker** — One PostgreSQL background worker hosts both the TCP RESP network thread and the PostgreSQL persistence main thread. Only the main thread calls PostgreSQL APIs; the network thread inherits a signal mask keeping PostgreSQL signal handlers on the main thread.
2. **Write-behind batching & coalescing** — A write succeeds once capacity is reserved in the bounded persistence queue and memory is updated. The event loop stages mutations with a 5-ms handoff target (or 128 KiB), coalescing repeated keys and releasing superseded payload reservations before committing in a `synchronous_commit=on` transaction.
3. **Direct or journal storage** — By default, `pg_flaro` persists directly to `cache_store.entries` using validated tuple-location hints and typed-array SQL `MERGE`. With the `journal-prototype` feature and `pg_flaro.journal = on`, writes append to two bounded WAL-logged tables (`cache_journal.segment0` and `segment1`) while a `pg_flaro_compactor` worker materializes sealed segments into `cache_journal.entries`.
4. **Warm startup recovery** — Before opening the TCP port, the worker restores the full live dataset from WAL-logged tables (failing explicitly if the dataset exceeds `pg_flaro.memory_mb`). Standbys wait until PostgreSQL promotion completes (`pg_is_in_recovery() = false`).

## Scope & exclusions

- **Write-behind durability:** Ordinary write acknowledgments precede PostgreSQL commit; an immediate crash or `kill -9` can lose uncommitted queued writes.
- **Explicitly out of scope:** Streams and Pub/Sub are intentionally excluded from the compatibility target. TLS, Redis replication/Sentinel, cluster gossip, and key eviction (`OOM` is returned when `pg_flaro.memory_mb` is full) are not implemented.

## Next steps

- Follow the [Quick Start](../quick-start/) guide to enable `pg_flaro` and connect with `redis-cli` or `redis-py`.
- Review [Installation](../installation/) for source builds, native ARM64 archives, and CloudNativePG manifests.
- Explore [Architecture & Persistence](../architecture/) and [Configuration & Tuning](../configuration/).
- Inspect [Linux ARM64 Benchmarks](../benchmarks/) and the [Command Compatibility](../commands/) reference.
