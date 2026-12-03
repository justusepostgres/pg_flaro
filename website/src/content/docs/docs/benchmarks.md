---
title: Linux ARM64 Benchmarks
description: Measured throughput, latency percentiles, and methodology comparing pg_flaro against Redis 8.2.11 on OCI Linux ARM64.
---

All published benchmarks ran on a dedicated **OCI A1 Linux ARM64** worker (4 Neoverse-N1 cores, 24 GiB RAM, 500 GiB Balanced block volume, loopback networking) running **PostgreSQL 17.11** and **Redis 8.2.11**.

:::caution
Beating Redis is a workload-specific engineering target, not a universal parity claim. Ordinary write acknowledgments in `pg_flaro` are write-behind (not yet WAL-committed), larger-collection write p99 latencies are higher than Redis, and sustained 1M-key write saturation can be limited by journal compaction throughput.
:::

## 1. Mixed 50/50 `SET`/`GET` (`memtier 2.5.2`)

- **Configuration:** 1,000,000 keys, 32-byte repeated payloads, pipeline 10, 100 connections across 4 client threads, 180 seconds per round across 3 alternating rounds.
- **Servers:** `pg_flaro` with 1 GiB shared buffers, 4 GiB `max_wal_size`, 512 MiB cache, 128 MiB pending-write budget, two 256 MiB WAL journal segments vs. Redis 8.2.11 with AOF `appendfsync everysec`.

| Metric | pg_flaro | Redis 8.2.11 (AOF everysec) |
| --- | ---: | ---: |
| **Median throughput** | **586,618 ops/s** *(1.50×)* | 390,423 ops/s |
| **p99 latency** | **5.471 ms** | 7.551 ms |
| **p99.9 latency** | 13.375 ms | **12.799 ms** |
| **Trailing durability barrier** | **124 ms** | 262 ms |
| **Whole-test cgroup CPU (incl. client)** | 3.04 cores | 1.87 cores |

All rounds passed zero-error/miss checks, exact accepted write counts, durability barriers, and full PostgreSQL materialization of all one million keys after PostgreSQL restart.

## 2. Stock `redis-benchmark`

Unmodified Redis 8.2.11 `redis-benchmark` across 10,000 keys, 50 connections, 1 client thread, 2,000,000 requests per command, 3 repetitions:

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

## 3. Modified String Benchmark Client

A separate modified client (fresh binary bytes generated per `SET`, monotonic clock, 2 client threads, 10,000 keys, 50 connections, 2,000,000 requests per command, 3 repetitions) should be assessed independently of stock `redis-benchmark`:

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

**Latency notes:** `64B` pipeline-1 `SET` p99 was `0.791 ms` (Flaro) vs. `0.735 ms` (Redis); `4 KiB GET` p99.9 was `2.711 / 6.831 ms` (Flaro) vs. `2.055 / 6.015 ms` (Redis) at pipeline `1 / 16`.

## 4. Collections (`HSET`, `HGET`, `LSET`, `LINDEX`, `SREM/SADD`, `SISMEMBER`, `ZINCRBY`, `ZSCORE`)

Evaluated across 32 fixed-size cases (128 or 1,024 elements per key, 50 connections, 2 threads, pipelines 1 and 16, 3 × 3 s trials; Redis run without AOF/RDB, `pg_flaro` with WAL journal write-behind `flush_ms=100` — not an equal-durability comparison):

- **Throughput:** Higher median throughput in **31 of 32 cases** (ratios from `0.997×` on 1,024-field pipeline-1 `HSET` up to **`2.33×`** on 128-element pipeline-16 `set-churn`).
- **Tail latency:** Lower median trial p99 in 24 cases, but **1.04–1.98× higher p99** in all eight 1,024-element write cases due to snapshot cloning and whole-collection serialization.
- **Improvement over initial baseline (`6121d96`):** In-place private updates + immutable handoff snapshots improved 1,024-element pipeline-16 writes by `34.8×` (`lset`) to `89.1×` (`hset`).

See the full 32-row table and raw JSON artifacts in [`docs/collection-performance-arm64.md`](https://github.com/justusepostgres/pg_flaro/blob/main/docs/collection-performance-arm64.md) and [`bench/README.md`](https://github.com/justusepostgres/pg_flaro/blob/main/bench/README.md).
