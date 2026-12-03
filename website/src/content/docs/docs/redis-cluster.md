---
title: Redis Cluster Mode
description: Opt-in multi-shard Redis Cluster client routing across independent PostgreSQL/CNPG clusters with online slot migration.
---

`pg_flaro` supports an opt-in **Redis Cluster client protocol subset** over RESP2 and RESP3, where each shard is an independent PostgreSQL (or CloudNativePG) cluster holding its own in-memory dataset and WAL-logged tables.

:::note
This is a client-routing protocol subset, not the Redis cluster bus. Gossip, Redis replication, Sentinel, automatic shard membership discovery, and Redis-native elections are not implemented; `pg_flaro` cannot join a cluster of native Redis servers.
:::

## Bootstrap Configuration

Set `pg_cache.cluster_config` to a single-line JSON object in each shard's `postgresql.conf`, then restart PostgreSQL. Every shard must use the exact same ordered `nodes` array and a distinct `local_id`:

```json
{
  "local_id": "1111111111111111111111111111111111111111",
  "nodes": [
    {"id": "1111111111111111111111111111111111111111", "host": "flaro-a-redis", "port": 6380, "slots": [[0, 5460]]},
    {"id": "2222222222222222222222222222222222222222", "host": "flaro-b-redis", "port": 6380, "slots": [[5461, 10922]]},
    {"id": "3333333333333333333333333333333333333333", "host": "flaro-c-redis", "port": 6380, "slots": [[10923, 16383]]}
  ]
}
```

- **Requirements:** 1–64 nodes, unique 40-character lowercase hexadecimal IDs, reachable DNS/IP endpoints, and all `16,384` slots assigned exactly once.
- **Persistent state:** On bootstrap, the worker creates a private WAL-logged table `cache_store.cluster_state` recording live slot ownership, import/export markers, and pending transfer intents. **Do not edit `pg_cache.cluster_config` after moving slots**; changing IDs, endpoints, or ordering—or removing the GUC from a clustered database—fails closed.
- **CNPG example:** [`deploy/cnpg/sharded.yaml`](https://github.com/justusepostgres/pg_flaro/blob/main/deploy/cnpg/sharded.yaml) configures three independent 2-instance CNPG clusters with synchronous replication and stable primary Services.

## Client Routing & Compatibility

- **Slot hashing:** CRC16/XMODEM with nonempty `{hash tags}` and binary keys. Multi-key commands (`MGET`, `MSET`, `DEL`, `EXISTS`, set algebra including `*STORE` destinations) and `MULTI`/`EXEC` transactions require all keys to resolve to the same hash slot (`CROSSSLOT` otherwise).
- **Redirections:** `MOVED` for stable remote slots, `ASK` / per-connection `ASKING` (for the next command or transaction) during migration, and `TRYAGAIN` for multi-key requests hitting split migrating state.
- **Cluster commands:** `CLUSTER SLOTS`, `SHARDS`, `NODES`, `MYID`, `INFO`, `KEYSLOT`, `COUNTKEYSINSLOT`, `GETKEYSINSLOT`, `CLUSTER SETSLOT` (`IMPORTING`, `MIGRATING`, `NODE`, `STABLE`), `ASKING`, `MIGRATE`, and `PGCACHE.MIGRATION`.
- **Client usage (`redis-py 6.4.0`):**

```python
from redis.cluster import RedisCluster

cache = RedisCluster(host="flaro-a-redis", port=6380, protocol=2)
cache.set("{customer:42}name", "Ada")
cache.mget("{customer:42}name", "{customer:42}email")
```

:::note
`redis-py 6.4.0` `RedisCluster` cannot follow `ASK` to a node missing from its cached slot map, so give every shard a nonempty initial slot range at bootstrap.
:::

## Online Slot Migration

Move a slot online using the supplied controller (`scripts/reshard.py`), running one controller at a time:

```sh
python3 scripts/reshard.py --config cluster.json \
  --source 1111111111111111111111111111111111111111 \
  --target 3333333333333333333333333333333333333333 \
  --slot 5061
```

For authenticated shards, pass `--credentials-file credentials.json` mapping node IDs to `username`/`password` (`AUTH2`) or `password` (`AUTH`). Destination operator accounts need `+pgcache.import`, `+pgcache.finish`, and write-key permissions; source operator accounts need `+pgcache.migration` and cluster management permissions.

### Crash & Timeout Guarantees

1. Source flushes prior writes and commits a durable transfer intent.
2. Destination imports the value, data type, and absolute Unix-millisecond deadline and commits a per-source replay watermark before acknowledging.
3. Source deletes the key and waits for WAL commit, then clears the transfer intent.

If the destination reply is uncertain, the source retains the key and fences that slot with `TRYAGAIN` across restarts until you rerun the same `reshard.py` command to complete recovery. Because source deletion relies on destination WAL retention, configure synchronous PostgreSQL replication (`synchronous_standby_names` / CNPG synchronous mode) if migrating across HA failovers.

See [`docs/redis-cluster.md`](https://github.com/justusepostgres/pg_flaro/blob/main/docs/redis-cluster.md) in the repository for full operational details and differential verification coverage.
