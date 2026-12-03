---
title: Scripting & Security
description: Lua 5.1 scripts, durable Function libraries, ACL users and selectors, and network security in pg_flaro.
---

## Lua 5.1 Scripting (`EVAL` / `EVALSHA`)

`pg_flaro` embeds Lua 5.1 for ephemeral script execution and caching:

- **Commands:** `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH` (`SYNC`/`ASYNC`), `EVAL`, `EVALSHA`, `EVAL_RO`, and `EVALSHA_RO`.
- **Memory & compilation:** `SCRIPT LOAD` validates syntax in a temporary compiler with a 16-MiB memory limit; the script cache has an 8-MiB accounting cap and is ephemeral per node (persisted Functions survive `FLUSHDB`/`FLUSHALL`, while cached scripts are not written to PostgreSQL). The owner-thread Lua VM also enforces a 16-MiB memory limit.
- **Busy scripts & cancellation:** Executions exceeding 5 seconds enter `BUSY` mode, allowing other clients to issue `SCRIPT KILL` (including for Lua inside `EXEC`). `SCRIPT KILL` succeeds before any write attempt, returns `UNKILLABLE` after an admitted write, and returns `NOTBUSY` when idle.
- **Lua APIs:** Exposes `redis.call`, `redis.pcall`, `redis.acl_check_cmd` (validating permissions against the active user's ACL without executing), `redis.replicate_commands()` (no-op returning `true`), `redis.log` (`LOG_DEBUG`/`VERBOSE`/`NOTICE`/`WARNING`, routed to PostgreSQL stderr at notice threshold), `redis.debug()`/`redis.breakpoint()` no-ops, and `redis.REDIS_VERSION` / `REDIS_VERSION_NUM` (`8.2.11` reference target).

:::note
Interactive `SCRIPT DEBUG`, replication scripting APIs, and cluster topology mutations inside scripts remain unsupported. Scripts are never implicitly retried on persistence admission failure because Lua library state is not rolled back.
:::

## Durable Lua Functions (`FUNCTION` / `FCALL`)

- **Commands:** `FUNCTION LOAD`, `DELETE`, `FLUSH`, `DUMP`, `RESTORE`, `LIST`, `KILL`, `HELP`, `STATS`, `FCALL`, and `FCALL_RO` (including inside `MULTI`/`EXEC`).
- **PostgreSQL durability:** Library changes (`LOAD`, `DELETE`, `FLUSH`, `RESTORE`) commit synchronously to a WAL-logged PostgreSQL catalog. Mixed library + data mutations inside `EXEC` commit together after earlier queued writes drain.
- **Runtime:** Functions run in a separate owner-thread Lua runtime and respect `FUNCTION KILL` (becoming unkillable once writes occur). Data-only `FCALL` invocations retain write-behind persistence.

## Authentication & ACLs

`pg_flaro` implements Redis-style ACL management persisted in PostgreSQL:

- **Commands:** `AUTH`, `ACL SETUSER`, `ACL DELUSER`, `ACL WHOAMI`, `ACL USERS`, `ACL CAT`, `ACL LIST`, `ACL LOG [count|RESET]`, `ACL GETUSER`, `ACL DRYRUN`, `ACL GENPASS [bits]`, `ACL LOAD`, `ACL SAVE`, and `ACL HELP`.
- **PostgreSQL catalog persistence:** `ACL SETUSER` and `ACL DELUSER` commit synchronously to a private WAL-logged PostgreSQL catalog (and commit atomically alongside Function/data changes inside `EXEC`). Deleting a user closes its active connections. `ACL LOAD`/`SAVE` return the native no-ACL-file-configured error because rules already persist in PostgreSQL.
- **Extension command permissions:** Extension-specific `PGFLARO.*` commands (such as `PGFLARO.STATS`, `PGFLARO.IMPORT`, `PGFLARO.FINISH`, `PGFLARO.MIGRATION`) require explicit grants (e.g., `+pgflaro.import`). Native `+@all` and category grants do not implicitly grant `PGFLARO.*` commands, while the untouched initial `default` user retains bootstrap access.
- **Audit log:** `ACL LOG` keeps up to 128 recent events per worker in memory (returning 10 by default, without storing plaintext passwords). `ACL LOG` is unavailable inside Lua and Functions.

:::caution
By default, the `default` user has no password and unrestricted permissions, and TLS is not implemented. PostgreSQL's `pg_hba.conf` does **not** authenticate RESP connections. Always configure `ACL SETUSER` passwords and network boundaries (loopback or enforcing Kubernetes `NetworkPolicy`) before allowing remote access.
:::
