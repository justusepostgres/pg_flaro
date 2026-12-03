---
title: Configuration & Tuning
description: PostgreSQL GUCs (pg_flaro.*) and runtime Redis CONFIG parameters for pg_flaro.
---

## PostgreSQL GUCs (`postgresql.conf`)

All `pg_flaro.*` GUCs use `Postmaster` context and **require a PostgreSQL restart** to take effect.

| Setting | Default | Valid Range / Format | Description |
| --- | --- | --- | --- |
| `pg_flaro.database` | `'postgres'` | Database name | Target database where `pg_flaro` tables and extension live. |
| `pg_flaro.listen_address` | `'127.0.0.1'` | IP address | IP address bound by the RESP TCP listener. Set explicitly for remote/pod access. |
| `pg_flaro.port` | `6380` | `1024`–`65535` | TCP port for RESP2/RESP3 connections. |
| `pg_flaro.memory_mb` | `64` | `1`–`16384` | In-memory dataset accounting budget in MiB. Writes return `OOM` when full (no eviction). |
| `pg_flaro.flush_ms` | `100` | `1`–`60000` | Target write-behind flush interval in milliseconds. |
| `pg_flaro.journal` | `off` | `on` / `off` | Enable bounded WAL journal + `pg_flaro_compactor` (`journal-prototype` build required). |
| `pg_flaro.journal_pending_mb` | `16` | `16`–`128` | Pending mutation accounting limit in MiB for journal mode (`journal-prototype` build required). |
| `pg_flaro.cluster_config` | *(unset)* | Single-line JSON | Bootstrap shard/slot topology for [Redis Cluster Mode](../redis-cluster/). |

### Example `postgresql.conf`

```ini
shared_preload_libraries = 'pg_flaro'
pg_flaro.database = 'postgres'
pg_flaro.listen_address = '0.0.0.0'
pg_flaro.port = 6380
pg_flaro.memory_mb = 512
pg_flaro.flush_ms = 100

# Optional journal mode (requires journal-prototype build + pg_flaro_journal extension)
pg_flaro.journal = on
pg_flaro.journal_pending_mb = 128
```

## Runtime `CONFIG GET` / `CONFIG SET`

Runtime server parameters can be inspected and updated over RESP with `CONFIG GET` and `CONFIG SET`. Settings are **volatile** and scoped to one serving worker (`CONFIG REWRITE` and runtime changes to `maxmemory` remain pending). Multi-parameter `CONFIG SET` is atomic.

| Parameter | Default | Description |
| --- | --- | --- |
| `maxclients` | `128` | Maximum concurrent RESP client connections. Lowering the cap rejects new connections without closing existing ones. Requires `maxclients + 32` file descriptors to fit the process `RLIMIT_NOFILE`. |
| `maxmemory-clients` | `0` (disabled) | Client output/connection memory pressure eviction threshold. Accepts bytes, Redis memory suffixes, or `%` of `pg_flaro.memory_mb` (minimum nonzero limit `128 KiB`). Evicts eligible clients from largest bucket first (FIFO within bucket); exempts `CLIENT NO-EVICT ON`. |
| `timeout` | `0` (disabled) | Idle client expiration in whole seconds. Socket reads/writes refresh activity; blocking waits and `CLIENT PAUSE` are exempt, while `NO-EVICT` is not. |
| `tcp-keepalive` | `300` | TCP keepalive idle interval in seconds for newly accepted sockets (`0` disables; Linux/macOS request 3 probes spaced by `interval / 3`, min 1 s). |

Use `CONFIG RESETSTAT` to reset cumulative `INFO` counters while preserving live connections, configuration, and CPU time, and `CONFIG HELP` to inspect reference help text.

## Memory & Frame Limits

- **Key/value accounting:** Strings account for `2 × key_len + value_len + 288` bytes (including key indexes). Collections account for encoded/decoded payloads, member indexes, and per-item/root overhead. This is conservative engine accounting, not an exact OS RSS cap.
- **Per-collection bounds:** `key + encoded collection + 128 bytes <= 1 MiB`, and estimated collection entry memory `<= 8 MiB`.
- **Protocol frame limits:** Maximum incoming command frame is `1 MiB`; maximum queued client output is `2 MiB` (slow clients exceeding `2 MiB` are disconnected, and oversized `MGET`/array replies are rejected before copying).
- **Pending queue limits:** Direct mode permits `16 MiB` of pending mutations; journal mode permits `16–128 MiB` via `pg_flaro.journal_pending_mb`. The writer drains up to `1,024` queued handoffs per cycle and flushes at `8,192` distinct keys, `2 MiB` accounted size, or `pg_flaro.flush_ms`.
