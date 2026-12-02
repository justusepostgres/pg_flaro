<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/pg-flaro-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/pg-flaro-logo-light.svg">
    <img alt="pg_flaro logo: a blue elephant with an orange flame and the pg_flaro wordmark" src="docs/assets/pg-flaro-logo-light.svg" width="520">
  </picture>
</p>

# Flaro (`pg_flaro`)

Experimental PostgreSQL 17 extension written with Rust/pgrx. The current SQL
extension, library, and configuration prefix remain named `pg_cache`. It serves a documented
Redis RESP2 command subset over TCP, keeps the live dataset in memory, and persists
writes asynchronously into **ordinary WAL-logged PostgreSQL tables**.

This is a working first version, not a full Redis replacement. Beating Redis is a
performance target, not a general performance guarantee. The deployment target is
Linux ARM64. See [the CNPG deployment notes](deploy/cnpg/README.md) for current
deployment limitations.

Hashes, lists, sets, and sorted sets are supported through a documented
[collection command subset](docs/data-types.md), including persistence and migration.
The [Linux ARM64 collection benchmark](docs/collection-performance-arm64.md)
measured higher median throughput in 31 of 32 cases (up to 2.33× Redis), with the
remaining case 0.33% slower. Larger-collection write p99 was still 1.04–1.98×
Redis's latency; these results do not establish universal Redis parity.

Redis Cluster client mode and online slot moves are available as an opt-in
experimental feature. See [cluster setup, compatibility, migration recovery, and
limits](docs/redis-cluster.md). Each shard uses its own PostgreSQL/CNPG cluster.

## Architecture and durability

```text
Redis client → TCP / RESP2 → Rust event loop + in-memory map
                                         │ bounded FIFO channel
                                         ▼
                                PostgreSQL worker main thread
                                         │ batched PostgreSQL transaction
                                         ▼
                          cache_store.entries + checkpoint + WAL
```

One pgrx background worker contains the network thread and persistence main thread.
Only the main thread calls PostgreSQL APIs. The network thread inherits a signal
mask that keeps asynchronous PostgreSQL signal handlers on the main thread.
The cache is process-local, with one owner; it is not copied per SQL connection.

- A write succeeds after persistence-queue capacity is reserved and the memory
  mutation is applied. Success **does not mean the write is durable**.
- The event loop groups mutations with a 5-ms handoff target, sending sooner at
  128 KiB of staged mutations. This staging time can add to persistence latency;
  it does not delay successful command replies. Batches
  coalesce repeated keys as handoffs arrive, preserving the final value or deletion
  and releasing superseded payload reservations before the transaction starts. Values,
  expirations, deletes, and the committed sequence update in one transaction with
  `synchronous_commit=on`. Absolute Unix-millisecond expiration times survive restart.
- `PGCACHE.STATS` returns JSON with `accepted_sequence`, `committed_sequence`, and
  `pending_bytes`. The committed sequence advances only after commit returns.
  Sequence numbers refer to mutating commands within this instance's history;
  uncommitted sequence numbers can be reused after recovery.
- Diagnostic counters include `flushes`, `persisted_rows`, `native_rows`, `prepare_us`, `sql_us`,
  `persist_total_us`, `max_flush_us`, `max_sql_us`, and `max_non_sql_us`. Times are
  cumulative microseconds except the independent maxima. The legacy `sql_us` and
  `max_sql_us` names now measure storage execution, including native heap updates
  and SQL parameter conversion/execution. `native_rows` counts committed native
  updates; other rows use SQL. Total time
  also includes array preparation and transaction commit. Collection/coalescing
  occurs before the flush timer and is excluded from these timings. These diagnostic counters
  reset on worker restart and are approximate concurrent snapshots, not latency
  percentiles. PostgreSQL table statistics are published once per second.
  `max_non_sql_us` measures total flush time minus SQL time, including preparation
  and transaction setup/commit. The maxima can come from different flushes and
  must not be added or subtracted to infer a particular transaction's timing.
- The target flush interval is not a maximum crash-loss window. Database stalls
  can increase it. A full queue pauses that connection's command processing until
  persistence releases capacity. Its input remains bounded and reads on other
  connections continue. Commands on a blocked connection retain their original
  order. A prolonged database stall therefore increases write latency; client
  timeouts do not establish whether a queued command was eventually applied.
- An immediate shutdown or crash can lose every uncommitted write. Already
  committed data recovers from PostgreSQL WAL. Clean shutdown stops the listener,
  joins the network thread, then drains accepted writes.
- A persistence error terminates the worker; PostgreSQL restarts it after five
  seconds and it reloads committed data. There is no in-process retry mechanism.
- Startup restores the full live dataset before opening the TCP listener. Recovery
  fails explicitly if the live dataset exceeds the configured memory limit.

The persistence tables are **not UNLOGGED**. Unlogged tables are unsuitable for this
durability contract because PostgreSQL truncates them after a crash. SQL reads show
the last flushed state and can include expired rows awaiting cleanup. Direct SQL
updates to these tables are unsupported and do not invalidate the memory cache.

The entries tables use PostgreSQL hash indexes over the full binary key. PostgreSQL
rechecks equality after a hash match, so colliding hashes do not identify the same
key. These indexes avoid the B-tree index-tuple limit for larger keys. Hash indexes
do not enforce uniqueness: the private writer serializes its exact-key `MERGE`
operations, and journal compactors share a transaction-scoped advisory lock.
Direct SQL writes can violate these invariants and remain unsupported. This schema
revision requires a fresh installation; no in-place migration is provided yet.

### Journal mode used by the CNPG example

The default build writes directly to `cache_store.entries`. The CNPG example
uses the optional `journal-prototype` build feature and `pg_cache.journal=on`.
Install both SQL extensions with `make install FEATURES=journal-prototype`, then
create `pg_cache` and `pg_cache_journal` in the configured database.

In journal mode the persistence worker commits batches into two bounded,
WAL-logged tables, `cache_journal.segment0` and `segment1`. A separate PostgreSQL
background worker coalesces a sealed segment's changes and applies them to
`cache_journal.entries`. It retires that segment and advances the materialized
sequence in the same transaction. Recovery combines materialized entries with
committed journal changes, including deletes and absolute expiration times.
The direct-store tuple-location optimization described below does not run in
this mode; journal materialization currently uses batched SQL `MERGE` statements.
Persistence batches temporarily disable hash/merge joins and JIT so freshly
populated tables use indexed key lookups rather than repeated full-table joins.
The extension restores the caller's planner settings after the operation.

`PGCACHE.STATS.committed_sequence` measures journal durability, not completion of
materialization. Inspect `cache_journal.state` for the `materialized` and
`committed` sequences and the two segment byte counts. SQL queries of
`cache_journal.entries` alone can lag committed Redis writes. The two modes use
different storage tables; toggling the setting does not migrate their data.

Sustained write throughput remains a limitation: a three-minute, million-key
mixed SET/GET test on Linux ARM64 exhausted journal capacity and produced
`MISCONF` replies under the former 100-ms admission deadline, even with a
128-MiB pending queue and 1-GiB shared buffers. The current backpressure candidate
waits for capacity; its sustained throughput and latency remain under validation.
Short successful runs do not establish sustained Redis parity. Increasing queue
capacity can absorb bursts but does not increase compaction throughput.

## Build and run

Requires Rust 1.92+, a C compiler/libclang, and PostgreSQL **17** server development
headers and binaries. pgrx is pinned to 0.16.1, which was available locally and
validated for this version. `cargo-pgrx` is not required: the extension has explicit
SQL and no generated SQL functions.

```sh
cargo test --locked
make build PG_CONFIG=/path/to/postgresql17/bin/pg_config
make install PG_CONFIG=/path/to/postgresql17/bin/pg_config
```

`make install` copies the library, control file, and SQL into that PostgreSQL
installation. Use an appropriate account, or `DESTDIR=/staging/path` to stage a
package. It does not change configuration or restart any server.

If using the native ARM64 archive instead, its `manifest.json` records file
checksums and the tested platform: Debian 12, PostgreSQL 17.11. From the extracted
directory, use the matching PostgreSQL 17 installation's `pg_config`:

```sh
PG_CONFIG=/path/to/postgresql17/bin/pg_config
install -m 755 pg_cache.so "$("$PG_CONFIG" --pkglibdir)/pg_cache.so"
install -m 644 pg_cache.control pg_cache_journal.control \
  pg_cache--0.1.0.sql pg_cache_journal--0.1.0.sql \
  "$("$PG_CONFIG" --sharedir)/extension/"
```

The native archive includes journal support. Enable `pg_cache.journal=on` and
create both extensions to use the benchmarked journal mode; see the journal-mode
and CNPG sections. Fresh installation is required for this schema revision.

Add to `postgresql.conf` (append to any existing preload list):

```conf
shared_preload_libraries = 'pg_cache'
pg_cache.database = 'postgres'
pg_cache.port = 6380
pg_cache.memory_mb = 64
pg_cache.flush_ms = 100
```

Restart PostgreSQL and, as a superuser in `pg_cache.database`, run:

```sql
CREATE EXTENSION pg_cache;
```

The worker waits for the schema before listening. All settings require restart.
Exactly one persistence database and one listener are supported per PostgreSQL cluster.
Redis sharding uses multiple such clusters.

```sh
redis-cli -h 127.0.0.1 -p 6380 SET greeting hello PX 60000
redis-cli -h 127.0.0.1 -p 6380 GET greeting
redis-cli -h 127.0.0.1 -p 6380 PGCACHE.STATS
```

Use RESP2 or RESP3 clients and database 0. `HELLO` supports protocol negotiation,
SETNAME and AUTH; it reports Flaro's own product/version.
`CLIENT HELP`, `ID`, `INFO`, `LIST`, `KILL`, `PAUSE`, `UNPAUSE`, `GETNAME`, `SETNAME`, `SETINFO`, `REPLY ON/OFF/SKIP`, `NO-TOUCH ON/OFF`, `NO-EVICT ON/OFF`, and `UNBLOCK` are supported.
`CLIENT HELP` returns Redis 8.2.11's reference text, including descriptions of
client features still pending here; use `COMMAND INFO` to discover implemented
commands. HELP also works inside transactions, Lua scripts and Functions.
`CLIENT NO-TOUCH ON` suppresses access-clock updates from that connection,
including its Lua reads and commands inside EXEC. Explicit `TOUCH` still updates
access metadata. `OFF` or `RESET` restores normal tracking. This is resident-only
metadata; `OBJECT IDLETIME` inspects it without touching the key. LFU policy
configuration remains pending; `OBJECT FREQ` returns the native policy error.

`CLIENT NO-EVICT ON/OFF` maintains the connection's exemption flag, visible as
`e` in CLIENT INFO/LIST and cleared by RESET. `CONFIG GET/SET maxmemory-clients`
controls client-memory pressure eviction: zero disables it, byte values accept
Redis memory suffixes, and percentages use the configured cache memory budget.
The effective nonzero limit is at least 128 KiB. Eligible clients are evicted
from the largest memory bucket first, in FIFO order within a bucket.
NO-EVICT protects against this pressure eviction, but does not bypass explicit
CLIENT KILL or the existing output-size limits. Accounting measures this
implementation's allocations, so exact eviction thresholds differ from Redis.
`CONFIG HELP` returns Redis's reference text, including pending subcommands;
use `COMMAND INFO` to discover implemented commands. It also works in Lua and EXEC.
Settings are volatile and scoped to one server; EXEC publishes changes only
after persistence admission. `CONFIG GET/SET maxclients` changes connection admission without closing existing
clients when the cap is lowered. Its default is 128. Multi-parameter SET is atomic;
invalid values leave all settings unchanged. NUL-suffixed parameter names are
rejected consistently; Redis 8.2 can accept them depending on a hash-bucket
collision because its name comparison is not binary-safe. The extension requires the requested
connection count plus 32 reserved descriptors to fit the process's current open-file
limit; it does not raise PostgreSQL's process-wide resource limits.
`CONFIG GET/SET timeout` controls idle connection expiry in whole seconds; zero
(the default) disables it. Socket reads and successful writes refresh activity.
Blocking commands and CLIENT PAUSE waits are exempt, while NO-EVICT is not.
`CONFIG GET/SET tcp-keepalive` tunes newly accepted connections only. The default
is 300 seconds; zero leaves keepalive disabled on new sockets. On Linux and macOS,
the server requests three probes spaced by one-third of the idle interval
(minimum one second). Kernel socket tuning is best-effort, as in Redis.
`CONFIG RESETSTAT` resets the implemented INFO cumulative statistics while
preserving live connections, configuration, and CPU time. Inside EXEC, later INFO
commands observe the reset and publication waits for successful persistence
admission. Other CONFIG parameters, including runtime changes to `maxmemory`,
and CONFIG REWRITE remain pending.

`INFO` currently implements the Server, Clients, Memory, Stats, CPU, Cluster, and Keyspace sections, including
section selection, DEFAULT/ALL/EVERYTHING, RESP3 verbatim text, Lua and EXEC.
Server reports `redis_mode`, `arch_bits`, `process_id`, `run_id`, `tcp_port`,
`server_time_usec`, and uptime in seconds/days. Identity and uptime survive
statistics resets; a serving-worker restart creates a new run ID. Uptime uses
a monotonic clock. Cluster reports `cluster_enabled`, including
inside Lua and transactions. Other reported fields are `connected_clients`, `maxclients`, `blocked_clients`,
`used_memory_dataset`, `maxmemory`, `maxmemory_policy`, `total_connections_received`,
`total_commands_processed`, `rejected_connections`, `evicted_clients`, `total_net_input_bytes`, and
`total_net_output_bytes`. Network totals count bytes actually read or written on
accepted client sockets, including incomplete requests. Dataset memory is the engine's
resident allocation estimate, not process RSS. Other INFO fields and sections
remain pending. Keyspace reports resident `db0` keys, keys with expiration,
and hashes with expiring fields (`subexpiry`). Its `avg_ttl` is the current mean
of nonnegative resident key TTLs, rather than Redis's sampled moving estimate.
Our `subexpiry` drops a hash immediately when its last field deadline is cleared;
Redis can retain a stale expiration-bucket entry until maintenance removes it.
These two diagnostic fields are not exact Redis matches.
Keyspace inspection scans resident keys only when that section is requested.
CPU fields use OS process and child-process accounting in seconds; Linux also
reports the executing RESP thread under Redis's `*_main_thread` field names.
In PostgreSQL, process totals describe the hosting worker process.
Connection counters are volatile and scoped to one RESP worker.

`CLIENT PAUSE timeout [WRITE|ALL]` delays command execution on the local shard;
`UNPAUSE` clears it. Queued transaction writes still finish when PAUSE runs inside
EXEC. Pause state is volatile, and transaction pause changes become visible only
after persistence admission succeeds. Expired keys remain logically absent while
physical expiration cleanup is paused. Paused clients currently use the existing
one-millisecond deferred retry loop.
`CLIENT LIST` reports local connections in creation order, with `TYPE` and `ID`
filters. ID queries preserve requested order and duplicates. RESP3 uses a `txt`
verbatim reply; connection memory figures are implementation-specific estimates.
`CLIENT KILL` supports legacy addresses and ID/TYPE/USER/ADDR/LADDR/SKIPME/MAXAGE
filters for local connections. Peers close immediately; self-kills close after
their reply. EXEC continues later commands but suppresses their replies after a
self-kill, matching Redis. Connection termination cannot be rolled back if
PostgreSQL persistence admission fails; such transactions return the error
without automatic replay.
`ACL SETUSER` and `ACL DELUSER` manage users, password hashes, command/category
permissions, key patterns and selectors. ACL changes commit synchronously to a
private WAL-logged PostgreSQL catalog; mixed ACL/Function/data EXEC changes commit
in one transaction. Deleted users' existing connections are closed.
The initial default user is enabled with no password and unrestricted permissions.
Configure it before allowing remote access. The listener defaults to `127.0.0.1`;
set `pg_cache.listen_address` to an explicit IP (restart required) for private
remote access. PostgreSQL's `pg_hba.conf` does not authenticate RESP connections.
TLS, external ACL files, channel-pattern policies and Redis multi-database isolation
are not implemented. ACL policy is local to each shard; configure each node.
`ACL LOG` retains 128 recent events per worker, returns ten by default, and supports
count limits and RESET. RESET preserves the next entry ID; worker restart clears
the log and restarts IDs. Logs are not written to PostgreSQL. Command/key failures
and failed credential checks are recorded without passwords; client memory totals
are implementation-specific estimates. Configure permissions with `+acl|log`
or the applicable administrative category. The command is unavailable inside Lua
and Functions.
Registered extension-only `PGCACHE.*` commands support explicit ACL grants and
revocation, including durable recovery. Native `+@all` and category grants do not
implicitly grant extension commands. The exact initial default ACL catalog retains
its bootstrap access. `PGCACHE.IMPORT` also enforces write-key permissions. `ACL HELP` retains native Redis
text; its file-management descriptions and CONFIG REWRITE guidance in LOAD/SAVE
errors do not enable external ACL files or CONFIG REWRITE here.
`ACL WHOAMI`, `ACL USERS`, and `ACL CAT [category]` support inspection of the
current profile and executable command categories. `ACL GENPASS [bits]` generates
OS-backed random hexadecimal passwords (256 bits by default, up to 4096 bits). See
[CNPG deployment](deploy/cnpg/README.md) for the private Service example and test
status. With redis-py use `protocol=2` or `protocol=3`. Default `pipeline()`
transactions are supported for implemented commands; `pipeline(transaction=False)`
uses ordinary pipelining. `WATCH`/`UNWATCH` support optimistic transactions;
`incr()`, `incrby()`, `setex()` and `psetex()` use supported commands.

For a disposable local PostgreSQL test cluster, without installing any system files:

```sh
make integration PG_CONFIG=/path/to/postgresql17/bin/pg_config
```

The test applies the same extension SQL directly, starts PostgreSQL on randomly
selected loopback ports, tests recovery, and shuts it down. Artifacts and logs stay
under `.local/`. This verifies the worker and SQL, but not the system-wide
`CREATE EXTENSION` installation path.

An independent **nonpersistent** development harness is also available:

```sh
cargo run -p pg-cache-core --bin memory-server -- 6380
```

## Command compatibility

Keys, string values, hash fields, and collection members are binary-safe. Commands are case-insensitive. TCP
fragmentation, multiple connections, and pipelining are supported. Requests accept
RESP arrays of bulk strings and Redis-style inline commands, including quoted
arguments and escapes. Inline lines are capped at 64 KiB; the existing argument
and reply limits still apply. RESP3 uses maps, sets, doubles and nulls where
required by the supported commands; push notifications and client tracking remain
unsupported. `RESET` restores RESP2.

| Commands | Supported behavior |
|---|---|
| `PING`, `ECHO`, `QUIT` | Basic connection commands |
| `WATCH`, `UNWATCH` | Optimistic transaction guards; admitted writes and expiration invalidate watched keys; EXEC returns null on conflict |
| `MULTI`, `EXEC`, `DISCARD` | Bounded transaction queues, runtime-error replies, atomic persistence admission; same-slot cluster transactions |
| `RESET`, `TIME` | Reset implemented connection state while retaining client/library identity; server seconds and microseconds |
| `AUTH` | Redis default/nopass behavior, including transaction and busy-script handling; no configurable password enforcement |
| `ACL HELP` | Native help text, also callable from Lua and Functions; help text does not imply every listed feature is implemented |
| `ACL LOAD`, `ACL SAVE` | Native no-ACL-file-configured error; ACL mutations already persist to PostgreSQL without SAVE |
| `ACL SETUSER`, `ACL DELUSER` | Durable user/rule management, transactional updates and deleted-user connection revocation |
| `ACL WHOAMI`, `ACL USERS`, `ACL CAT` | Authenticated username, users, and command categories; category membership includes only supported commands |
| `ACL LIST` | User configuration lines in binary username order, including hashes and selectors |
| `ACL LOG [count\|RESET]` | Recent ACL failures with Redis-compatible grouping and RESP2/RESP3 records; 128-entry, process-local log |
| `ACL GETUSER` | Flags, password hashes, command rules, keys and selectors; missing users return null |
| `ACL DRYRUN` | Checks a user’s permissions for a supported command without executing it; denials identify the command or key |
| `ACL GENPASS` | OS-backed random hexadecimal password generation, with Redis bit-length validation and rounding |
| `CLIENT HELP`, `CLIENT ID`, `CLIENT INFO`, `CLIENT LIST`, `CLIENT KILL`, `CLIENT PAUSE`, `CLIENT UNPAUSE`, `CLIENT SETNAME`, `CLIENT GETNAME`, `CLIENT SETINFO`, `CLIENT REPLY`, `CLIENT NO-TOUCH`, `CLIENT NO-EVICT`, `CLIENT UNBLOCK` | Native help, connection identity, diagnostics/termination, local WRITE/ALL command pauses, per-connection access suppression, metadata and reply control; cancel a local collection waiter with `TIMEOUT` (default) or `ERROR` |
| `GET`, `MGET` | Missing/expired keys return null bulk strings |
| `SET` | `NX`/`XX`, `GET`, `KEEPTTL`, `EX`/`PX`/`EXAT`/`PXAT`; overwrites clear TTL unless preserved or replaced |
| `GETEX` | Return a string and optionally set its expiration or `PERSIST` |
| `SETEX`, `PSETEX` | Atomic value replacement with a positive seconds/milliseconds TTL |
| `MSET` | Atomic within the cache, including on memory/backlog rejection |
| `DEL`, `UNLINK`, `EXISTS` | Multiple keys; Redis duplicate-key counting behavior; `UNLINK` reclaims removed values on a worker after admission/transaction commit |
| `RANDOMKEY` | Indexed random live-key selection on the local shard, with lazy cleanup of expired samples |
| `DUMP`, `RESTORE` | Native Redis value interchange, including compact/compressed encodings and hash field deadlines; `REPLACE` and `ABSTTL`; access/eviction metadata and full Redis size limits remain incomplete |
| `FLUSHDB`, `FLUSHALL` | Database 0; optional `SYNC`/`ASYNC`, atomic write-behind admission and WATCH invalidation; Function libraries and cached scripts survive |
| `KEYS`, `DBSIZE` | Binary glob key enumeration and resident key count; `KEYS` uses the existing reply-size limit |
| `OBJECT IDLETIME`, `OBJECT FREQ`, `OBJECT REFCOUNT`, `OBJECT HELP` | Non-touching resident access inspection; missing keys return null; FREQ reports the native policy error under the current LRU default. REFCOUNT reports resident ownership; HELP mirrors native text; ENCODING remains unsupported. |
| `TOUCH` | Count and update resident access metadata for existing key arguments, including duplicates; overrides `CLIENT NO-TOUCH`; `OBJECT IDLETIME` inspection is supported; eviction policy configuration remains pending |
| `GETDEL`, `GETSET` | Return the previous string and atomically delete or replace it |
| `SETNX`, `MSETNX` | Set only if all target keys are absent; multi-key writes are atomic |
| `GETRANGE`, `SUBSTR`, `SETRANGE` | Byte ranges, negative read indexes, zero-filled write gaps |
| `SCAN`, `HSCAN`, `SSCAN`, `ZSCAN` | Opaque cursors, `MATCH`, `COUNT`; `SCAN TYPE`, `HSCAN NOVALUES`; pages currently examine the full source |
| `SORT`, `SORT_RO` | Lists/sets/sorted sets; numeric or C-locale alpha order, `ASC`/`DESC`, `LIMIT`, external `BY`/`GET`, hash-field lookups and `SORT STORE` |
| `LCS` | Binary longest common subsequence; `LEN`, `IDX`, `MINMATCHLEN`, `WITHMATCHLEN`; temporary table limited to 1 MiB |
| `APPEND`, `STRLEN` | Binary-safe append and byte length; append preserves TTL |
| `INCRBYFLOAT`, `HINCRBYFLOAT` | Native long-double arithmetic and decimal replies; finite results, TTL preservation, atomic persistence admission |
| `INCR`, `INCRBY`, `DECR`, `DECRBY` | Signed 64-bit integer semantics, checked overflow, retains TTL |
| `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` | Relative/absolute deadlines; `NX`, `XX`, `GT`, `LT` conditions; past deadlines delete immediately |
| `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST` | Redis missing/no-expiration sentinel values |
| `RENAME`, `RENAMENX`, `COPY` | Atomic typed-value rename/copy, preserving TTL; `COPY REPLACE` and `DB 0` |
| `GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS` | String-backed bits; byte/bit counting and search ranges; writes preserve TTL |
| `BITFIELD`, `BITFIELD_RO` | Signed/unsigned fields, `#` offsets, `GET`/`SET`/`INCRBY`, `WRAP`/`SAT`/`FAIL`; read-only variant |
| `BITOP` | `AND`, `OR`, `XOR`, `NOT`, `DIFF`, `DIFF1`, `ANDOR`, `ONE`; atomic destination replacement |
| `HGETEX`, `HSETEX`, `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST` | Hash-field expiration, conditional deadlines, TTL inspection and persistence removal |
| `GEOADD`, `GEOPOS`, `GEOHASH`, `GEODIST`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEORADIUS`, `GEORADIUSBYMEMBER` and `_RO` variants | Redis geospatial scores stored in sorted sets, coordinate/hash lookup and distance units |
| `PFADD`, `PFCOUNT`, `PFMERGE`, `PFDEBUG`, `PFSELFTEST` | Redis-format HyperLogLog strings, cached cardinality, multi-key union, TTL-preserving writes |
| `TYPE` | `none`, `string`, `hash`, `list`, `set`, or `zset` |
| Hash/list/set/sorted-set commands | [Supported collection commands, persistence and limits](docs/data-types.md) |
| `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH` | Lua 5.1 syntax validation and per-node ephemeral cache; SYNC/ASYNC flush |
| `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO` | Lua 5.1 execution over supported commands, binary KEYS/ARGV, read-only scripts and atomic write-behind admission; limits below |
| `FUNCTION LOAD`, `DELETE`, `FLUSH`, `DUMP`, `RESTORE`, `LIST`, `KILL`, `HELP`, `STATS` | Lua libraries with PostgreSQL persistence, Redis-compatible dump payloads, discovery, cancellation and running-call statistics |
| `FCALL`, `FCALL_RO` | Registered Lua function execution, including inside `MULTI`/`EXEC` |
| `SELECT 0` | Only database 0 |
| `PGCACHE.STATS` | Extension-specific persistence counters |
| `COMMAND`, `COMMAND COUNT`, `COMMAND INFO`, `COMMAND LIST`, `COMMAND GETKEYS`, `COMMAND GETKEYSANDFLAGS`, `COMMAND DOCS`, `COMMAND HELP` | Supported command metadata and key discovery; LIST filters by PATTERN, ACLCAT or MODULE |
| `INFO [section ...]` | Implemented Server, Clients, Memory, Stats, CPU, Cluster and Keyspace fields; RESP2/RESP3, Lua and EXEC |
| `CONFIG GET`, `CONFIG SET`, `CONFIG HELP` | Volatile `maxmemory-clients`, `maxclients`, `timeout`, and `tcp-keepalive` settings; atomic multi-parameter SET and transaction admission |
| `CLUSTER`, `ASKING`, `MIGRATE`, `PGCACHE.MIGRATION` | Opt-in [cluster subset and online resharding](docs/redis-cluster.md) |

Streams and Pub/Sub are intentionally outside the compatibility target.
Other commands/options return errors. Full Function coverage, Redis replication and cluster-bus protocols,
Sentinel and eviction remain unsupported.
Malformed/unsupported syntax errors are not all byte-for-byte Redis matches.

## Limits and remaining work

- String accounting includes twice the key length, the value length and 288 bytes
  per entry, including key indexes. Collections also account for decoded payloads,
  member indexes and estimated item overhead. This is not
  an exact RSS limit; hash-table capacity, allocations, socket buffers, pending
  writes, and PostgreSQL memory add overhead.
- The script cache has a separate 8-MiB accounting cap. Loading validates Lua in
  a temporary compiler with a 16-MiB memory limit; it does not execute code or
  persist scripts. A shared owner-thread Lua VM caches compiled scripts and has a
  16-MiB memory limit. Network executions enter BUSY mode after five seconds:
  other clients can connect and issue `SCRIPT KILL`, including for Lua inside EXEC.
  Kill succeeds before a write command, returns UNKILLABLE after a write command,
  and returns NOTBUSY when idle. These executions have no hard instruction or time
  cutoff; native parsing/library calls are not interrupted mid-call. Internal
  executions without network servicing retain bounded execution limits.
  Killed-script errors include the script SHA and source location. Serviced
  execution uses Redis's per-coroutine kill hooks: after `coroutine.resume`
  catches a child kill, the parent can finish or issue commands before its own
  hook runs. Post-kill writes still require persistence admission.
  `SCRIPT DEBUG`,
  replication scripting APIs and cluster mutations
  inside scripts remain unsupported. Read-only CLUSTER commands work in scripts
  and transactions. Script errors preserve earlier successful
  writes. Persistence admission failure rolls back data and returns MISCONF;
  scripts are never implicitly retried because Lua library state is not rolled back.
- Flush commands clear the local node's database 0. Cluster-aware clients must
  broadcast to flush every shard. `ASYNC` releases removed values on a worker;
  preparing per-key persistence deletions still takes O(N) time and is subject to
  the atomic persistence batch limit. `SYNC` controls reclamation, not WAL durability:
  both modes use the configured write-behind guarantees. A pending key transfer
  rejects a flush with TRYAGAIN until migration recovery completes.
- Function libraries use a separate owner-thread Lua runtime. Library changes
  commit synchronously to a WAL-logged PostgreSQL catalog. An `EXEC` that changes
  libraries and keys commits both together after earlier data writes have drained.
  Data-only Function calls retain write-behind persistence. A rejected commit
  restores the catalog and keys without replaying Lua callbacks; uncertain commit
  acknowledgement stops the server so recovery can reload authoritative state.
  Long-running Functions use `FUNCTION KILL`; attempted writes make them unkillable.
  Live two-node checks cover native Function routing/migration fixtures, redis-py
  cluster pipelines, EXEC and per-node crash recovery in RESP2 and RESP3.
- Lua exposes `redis.acl_check_cmd` for the authenticated user's current policy.
  It validates native Redis command identities and arities without executing them,
  including in read-only scripts. It checks permission, not whether this extension
  implements the command. Loaded-module commands are not supported by this probe.
  Lua command execution enforces the same user policy and key selectors.
- Lua supports Redis 8.2's deprecated `redis.replicate_commands()` no-op, which
  always returns true, including after writes. With the debugger inactive,
  `redis.debug()` returns no values and `redis.breakpoint()` returns false;
  both accept arbitrary arguments. Interactive `SCRIPT DEBUG` remains unsupported.
- Lua exposes `redis.log` and `LOG_DEBUG/VERBOSE/NOTICE/WARNING`. Notice and
  warning messages go to the PostgreSQL process stderr log; debug and verbose
  messages are filtered at the default notice threshold. Log messages have a
  1-MiB assembly limit. CONFIG-based verbosity changes remain unsupported.
  `redis.REDIS_VERSION` and `REDIS_VERSION_NUM` report the pinned API target
  (8.2.11), not a claim that every Redis feature is implemented.
- Maximum command frame: 1 MiB; array headers accept up to Redis's 2,147,483,647 argument count, with completed requests constrained by the frame limit; default maximum clients: 128, adjustable with `CONFIG SET maxclients`. Excess connections receive Redis's connection-limit error before closing; the limit includes the connection executing a long-running script.
  Slow clients are disconnected when queued responses exceed 2 MiB. Large `MGET`
  responses are rejected before copying values if they would exceed the limit.
- Pending mutations: direct mode permits 16 MiB by payload accounting. Journal
  mode defaults to 16 MiB and allows 16–128 MiB through
  `pg_cache.journal_pending_mb`. Accounting includes staged, queued, and currently
  committing mutations. Staged writes are handed off even
  when clients disconnect or send no more commands; clean shutdown hands off all
  remaining staged writes. The writer receives grouped event-loop
  handoffs, draining at most 1,024 additional handoffs before rechecking flush and
  shutdown conditions. It flushes once the collected distinct keys reach 8,192,
  their accounted size reaches 2 MiB,
  or the target interval elapses. A handoff
  can itself contain many commands; the byte budget bounds its size. Shutdown
  drains the remaining queue in one transaction.
  No eviction: memory-full writes receive `OOM`.
- Expiration is checked on reads; a full memory expiration sweep runs each second.
  Direct mode deletes up to 1,000 expired persisted entries every minute. Journal
  mode filters expired values during recovery but has no periodic table expiry
  sweep; expired table rows can remain until overwritten or deleted. High TTL churn
  needs a better expiration index/scheduler and more effective disk cleanup.
- In direct mode, existing keys use validated tuple-location hints and PostgreSQL's heap/index
  update helpers. New keys and stale hints use typed-array SQL `MERGE`; deletes
  use SQL. Values are never interpolated into SQL text. Hints are installed only
  after commit and have a separate 8-MiB accounting cap (key length plus 128 bytes
  per hint). Reaching the cap clears the hints; this can reduce performance on
  larger keyspaces. Frequent updates still generate WAL, dead tuples, and
  autovacuum work.
- The native path verifies the exact plain-heap column layout and one plain hash
  index on the key. Extra indexes, triggers, check constraints, RLS, or other
  incompatible metadata cause SQL fallback. It holds a table lock that serializes
  writers and maintenance during the batch; ordinary SQL readers remain allowed.
  Stale hints after row changes or physical rewrites are validated against the key
  and current relation bounds before use. Schema changes remain unsupported as
  an operational workflow; fallback checks protect against bypassing constraints.
- The worker runs with its PostgreSQL role's privileges (currently the default
  bootstrap superuser). Role isolation and a production deployment review remain.
- Disable preload and restart before dropping the extension or modifying its
  storage schema. Lifecycle DDL coordination and upgrades are not implemented.

## Linux ARM64 performance validation

The current hash-index/journal build was compared with Redis 8.2.11 using Redis
AOF `appendfsync everysec` and PostgreSQL 17.11 WAL-logged write-behind storage.
Measurements used one dedicated OCI A1 host with 4 CPU cores, 24 GiB RAM and a
500 GiB Balanced block volume. Clients and servers shared that host and used
loopback connections. PostgreSQL used 1 GiB shared buffers, 4 GiB `max_wal_size`,
a 512 MiB cache, a 128 MiB pending-write limit and two 256 MiB journal segments.
CNPG deployment tests were separate from these timing measurements.

Unmodified memtier 2.5.2 ran a 50/50 SET/GET workload with one million keys,
32-byte repeated payloads, pipeline 10, and 100 connections across four client
threads. Each server ran for 180 seconds per round, with alternating server order
over three rounds. Medians were:

| Metric | Flaro | Redis |
|---|---:|---:|
| Operations/s | 586,618 | 390,423 |
| p99 latency | 5.471 ms | 7.551 ms |
| p99.9 latency | 13.375 ms | 12.799 ms |
| Trailing durability barrier | 124 ms | 262 ms |
| Whole test cgroup CPU usage, including client | 3.04 cores | 1.87 cores |

Flaro delivered 1.50× throughput in this workload, with higher CPU usage and a
slightly higher p99.9. All rounds passed zero-error/miss checks, exact accepted
write counts, durability barriers and full PostgreSQL materialization. All one
million workload keys were verified after PostgreSQL restart.

The **unmodified stock Redis 8.2.11 benchmark** also ran three repetitions with
10,000 keys, 50 connections, one client thread and two million requests per
command. Flaro was faster in five of eight cases, including every pipelined case,
but 3–6% slower on small unpipelined operations and 4 KiB unpipelined reads:

| Value bytes | Pipeline | Command | Flaro median ops/s | Redis median ops/s | Ratio |
|---:|---:|---|---:|---:|---:|
| 64 | 1 | GET | 95,324 | 98,707 | 0.97× |
| 64 | 1 | SET | 96,297 | 102,323 | 0.94× |
| 64 | 16 | GET | 1,305,483 | 990,589 | 1.32× |
| 64 | 16 | SET | 839,983 | 518,135 | 1.62× |
| 4096 | 1 | GET | 85,970 | 90,510 | 0.95× |
| 4096 | 1 | SET | 74,358 | 43,609 | 1.71× |
| 4096 | 16 | GET | 415,110 | 349,956 | 1.19× |
| 4096 | 16 | SET | 203,169 | 56,400 | 3.60× |

All stock-client cases passed error, accepted-write count, durability and full
materialization checks. The stock and modified-client results below use different
payload behavior and client thread counts and should be assessed separately.

A separate **modified** Redis benchmark client generated fresh binary bytes for
every SET, used a monotonic clock and checked latency sample counts. This is not
the stock Redis benchmark. It used 10,000 keys, 50 connections, two client threads,
two million requests per command and three repetitions per case:

| Value bytes | Pipeline | Command | Flaro median ops/s | Redis median ops/s | Ratio |
|---:|---:|---|---:|---:|---:|
| 64 | 1 | GET | 156,556 | 137,504 | 1.14× |
| 64 | 1 | SET | 139,733 | 114,976 | 1.22× |
| 64 | 16 | GET | 1,392,758 | 995,520 | 1.40× |
| 64 | 16 | SET | 841,751 | 523,697 | 1.61× |
| 4096 | 1 | GET | 109,721 | 100,346 | 1.09× |
| 4096 | 1 | SET | 86,666 | 45,725 | 1.90× |
| 4096 | 16 | GET | 416,146 | 352,858 | 1.18× |
| 4096 | 16 | SET | 219,563 | 56,820 | 3.86× |

Every case passed error, accepted-write count, durability and full materialization
checks. Higher throughput did not imply lower latency at every percentile:
64-byte pipeline-1 SET p99 was 0.791 ms versus Redis's 0.735 ms.
4 KiB GET p99.9 was 2.711/6.831 ms for Flaro versus 2.055/6.015 ms for Redis at
pipeline 1/16. Pipelined latency samples describe batches rather than independent
command timings. Both systems acknowledged writes before durability; trailing
barriers were measured separately from foreground latency. These results cover
the stated workloads and do not establish performance for other commands,
concurrency levels, hardware or network paths.

References: [pgrx background workers](https://docs.rs/pgrx/0.16.1/pgrx/bgworkers/index.html),
[PostgreSQL background workers](https://www.postgresql.org/docs/17/bgworker.html),
[PostgreSQL hash indexes](https://www.postgresql.org/docs/17/hash-index.html),
[PostgreSQL MERGE](https://www.postgresql.org/docs/17/sql-merge.html),
[Redis RESP](https://redis.io/docs/latest/develop/reference/protocol-spec/),
[Redis benchmarking](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/benchmarks/).

### Socket diagnostics

The optional `io-diagnostics` Cargo feature adds socket-call counters and duration
buckets, available through `PGCACHE.IOSTATS` and an orderly shutdown log. It is
compiled out of normal builds. The comparison harness detects this feature and
rejects instrumented timings as performance evidence. Benchmark artifacts and
local experiment tooling are excluded from this repository.
