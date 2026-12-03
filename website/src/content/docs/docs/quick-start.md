---
title: Quick Start
description: Preload pg_flaro in PostgreSQL 17, 18, or 19, enable the extension, and connect with redis-cli or redis-py.
---

## 1. Preload and configure PostgreSQL

`pg_flaro` requires `shared_preload_libraries` because it launches a dedicated `pgrx` background worker (`pg_flaro`) at PostgreSQL startup. Add the following settings to `postgresql.conf` (appending to any existing preload list) and restart PostgreSQL:

```ini
shared_preload_libraries = 'pg_flaro'
pg_flaro.database = 'postgres'
pg_flaro.port = 6380
pg_flaro.memory_mb = 64
pg_flaro.flush_ms = 100
```

:::caution
The RESP listener defaults to `127.0.0.1` with an unrestricted passwordless `default` user. Set `pg_flaro.listen_address` explicitly for private network access and configure `ACL SETUSER` before exposing the port beyond loopback.
:::

## 2. Create the extension

Connect as a superuser to the configured `pg_flaro.database` and run:

```sql
CREATE EXTENSION pg_flaro;
```

The background worker polls until `cache_store.checkpoint` exists before opening the TCP listener. Exactly one persistence database and one RESP listener are supported per PostgreSQL cluster.

If you built with `FEATURES=journal-prototype` and set `pg_flaro.journal = on`, also create the journal extension:

```sql
CREATE EXTENSION pg_flaro_journal;
```

## 3. Connect with `redis-cli`

Use RESP2 or RESP3 on database `0`:

```sh
redis-cli -h 127.0.0.1 -p 6380 SET greeting "hello from postgres" PX 60000
redis-cli -h 127.0.0.1 -p 6380 GET greeting
redis-cli -h 127.0.0.1 -p 6380 HSET user:42 name "Ada" role "admin"
redis-cli -h 127.0.0.1 -p 6380 ZADD leaderboard 980 "player:1" 1120 "player:2"
redis-cli -h 127.0.0.1 -p 6380 PGFLARO.STATS
```

`PGFLARO.STATS` returns a JSON payload reporting `accepted_sequence`, `committed_sequence`, `pending_bytes`, and cumulative persistence diagnostics.

## 4. Connect with `redis-py`

With `redis-py` (`6.4.0` tested), specify `protocol=2` or `protocol=3`:

```python
import redis

cache = redis.Redis(host="127.0.0.1", port=6380, protocol=3)

# Strings with TTL
cache.set("session:42", "active", px=60000)
assert cache.get("session:42") == b"active"

# Optimistic transactions (WATCH / MULTI / EXEC)
with cache.pipeline() as pipe:
    pipe.watch("counter")
    current = int(pipe.get("counter") or 0)
    pipe.multi()
    pipe.set("counter", current + 1)
    pipe.execute()

# Ordinary non-transactional pipelining
pipe = cache.pipeline(transaction=False)
pipe.incr("hits").get("hits")
assert pipe.execute() == [1, b"1"]
```

## Next steps

- Review [Configuration & Tuning](../configuration/) for memory budgets, flush intervals, and runtime `CONFIG` parameters.
- See [Installation](../installation/) for CloudNativePG deployment and the standalone in-memory dev harness.
