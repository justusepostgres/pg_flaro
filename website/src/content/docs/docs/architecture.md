---
title: Architecture & Persistence
description: How pg_flaro pairs a Rust RESP event loop with WAL-logged PostgreSQL storage, write-behind batching, and startup recovery.
---

`pg_flaro` runs inside a single `pgrx` background worker (`pg_cache`) attached to the configured PostgreSQL database.

```text
Redis client ──► TCP / RESP2·RESP3 ──► Rust event loop + in-memory map
                                                 │ bounded FIFO channel
                                                 ▼
                                        PostgreSQL worker main thread
                                                 │ batched PostgreSQL tx
                                                 ▼
                           cache_store.entries + checkpoint + WAL
                     (or cache_journal.segment0 / segment1 + compactor)
```

## Threading & Signal Model

- **Process-local cache:** The in-memory dataset belongs to one background worker owner; it is not duplicated across SQL backends.
- **PostgreSQL API isolation:** Only the worker's main thread invokes PostgreSQL SPI/heap APIs. The TCP network thread inherits a signal mask keeping asynchronous PostgreSQL signal handlers on the main thread.
- **Standby readiness:** Standbys keep `pg_is_in_recovery() = true` and wait until promotion completes before opening the RESP TCP port.

## Write-Behind Contract

1. **Admission & memory update:** A mutating command succeeds once capacity is reserved in the bounded persistence queue and the in-memory mutation is applied. **Success does not mean the write is yet durable on disk.**
2. **Staging & coalescing:** The event loop stages mutations with a 5-ms handoff target, flushing sooner at 128 KiB of staged mutations. Repeated keys in a handoff coalesce to their final value or deletion, releasing superseded payload reservations before the transaction begins.
3. **Batch commit:** Values, data type tags (`0` = String, `1` = Hash, `2` = List, `3` = Set, `4` = Sorted Set), absolute Unix-millisecond deadlines, and `committed_sequence` update in a single PostgreSQL transaction with `synchronous_commit = on`.
4. **Backpressure & failure:** When the persistence queue is full, command processing on that connection pauses until capacity is released (other connections continue serving reads, and command ordering per connection is preserved). On a persistence error, the worker terminates and PostgreSQL restarts it after 5 seconds to reload committed state.

:::caution
An immediate shutdown or `kill -9` can lose every uncommitted write in the queue. A clean PostgreSQL shutdown stops the TCP listener, joins the network thread, and drains all accepted writes in one final transaction.
:::

## Storage Modes

### Direct Mode (default)

Direct mode persists keys to `cache_store.entries` alongside `cache_store.checkpoint`:

- **Tuple-location hints:** Existing keys use validated tuple-location hints (up to an 8-MiB accounting cap) and PostgreSQL's heap/index update helpers; new keys and stale hints fall back to typed-array SQL `MERGE` and deletes use SQL.
- **Hash indexes:** `cache_store.entries` uses a PostgreSQL hash index over the full binary key to avoid B-tree index-tuple size limits on large keys (PostgreSQL rechecks binary key equality on hash matches).
- **Expiration sweep:** Direct mode deletes up to 1,000 expired persisted entries every minute in addition to lazy/1-second in-memory expiry sweeps.

### Journal Mode (`pg_cache.journal = on`)

Requires building with `FEATURES=journal-prototype` and running `CREATE EXTENSION pg_cache_journal;`:

- **Bounded segments:** The persistence worker appends batches into two bounded, WAL-logged tables: `cache_journal.segment0` and `cache_journal.segment1`.
- **Background compactor:** A second background worker (`pg_cache_compactor`) coalesces sealed segments and applies them to `cache_journal.entries` via batched SQL `MERGE`, advancing the materialized sequence and retiring the segment in the same transaction.
- **Inspection & limits:** Inspect `cache_journal.state` for `materialized` vs. `committed` sequences and segment byte counts (`PGCACHE.STATS.committed_sequence` measures journal durability, not materialization). Toggling `pg_cache.journal` does not migrate data between `cache_store` and `cache_journal`.

:::note
Storage tables are **logged** PostgreSQL tables (`not UNLOGGED`), ensuring committed state survives crashes via WAL. Direct SQL writes to `cache_store.*` or `cache_journal.*` are unsupported and do not invalidate the in-memory cache.
:::

## Startup Recovery

On startup (or restart after worker failure), the worker reads the full committed dataset into memory before opening the TCP listener, discarding entries whose absolute Unix-millisecond deadlines have already elapsed. Startup fails explicitly if the restored dataset exceeds `pg_cache.memory_mb`.
