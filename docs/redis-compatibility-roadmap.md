# Redis compatibility work tracker

The objective is Redis compatibility beyond the currently supported subset,
with Streams and Pub/Sub explicitly excluded from the target at the user's request.
These exclusions are intentional and are not pending implementation work.
Redis 8.2.11 is the initial executable reference already used by this repository.
Newer Redis releases require a separate version delta audit; passing the existing
suite does not prove full compatibility with either version.

## Verification gates

For each command: compare successful replies and errors against the reference,
including binary input, missing/expired keys, wrong types, boundary numbers,
options, arity, and duplicate keys. For mutations also verify atomic rejection,
TTL effects, persistence and recovery. Verify COMMAND metadata and cluster key
routing. Protocol changes need real-client tests, not only engine tests.

## Work remaining

- Finish strings, generic key commands, expiration options and scan complexity parity.
- Finish hashes, lists, sets and sorted sets, including blocking operations,
  random selections and field expiration; audit remaining command options.
- Complete transaction edge cases and performance parity; finish scripting lifecycle,
  server-state/API compatibility and Functions.
- Complete HyperLogLog performance and malformed-payload audits;
  finish geospatial boundary/rounding audits and performance comparisons;
  audit the reference command catalog for additional types and commands.
- Complete remaining handshakes, CLIENT behavior and database selection; RESP3
  replies and HELLO negotiation are implemented for supported commands.
- Complete external-file ACL administration, extension-command grants,
  cluster/error-precedence and enforcement audits; implement TLS. User/password
  authentication, selectors, durable SETUSER/DELUSER and process-local ACL LOG are now implemented.
- Implement eviction, memory/size/client limit compatibility and administration.
- Implement and verify Redis replication/Sentinel/cluster interoperability,
  native cluster administration, replica reads and Redis data interchange.
- Audit exact errors, command introspection, complexity, durability semantics and
  client libraries. The current PostgreSQL write-behind architecture is not
  evidence of native Redis replication or persistence compatibility.
- Compare later Redis versions to the pinned reference before making an
  unqualified compatibility claim.

## Implemented increments

- APPEND, STRLEN, DECR and DECRBY, including binary strings, TTL preservation,
  integer boundaries and rejected persistence admission.
- GETDEL, GETSET, SETNX, MSETNX, GETRANGE/SUBSTR and SETRANGE. Range tests cover
  extreme signed indexes, empty writes, zero-filled gaps and binary data.
  MSETNX checks original key existence and applies duplicate-key writes atomically.
- Cluster command metadata and real RedisCluster routing tests for these commands,
  including cross-slot rejection of MSETNX.

- EXPIREAT, PEXPIREAT, EXPIRETIME and PEXPIRETIME; EXPIRE/PEXPIRE and
  absolute variants accept NX/XX/GT/LT, including valid combinations and repeated
  options. The option matrix is compared across all five supported data types.

- SET GET/KEEPTTL/EXAT/PXAT and GETEX with PERSIST or expiration options.
  Repeated options and validation ordering follow the reference. Tests preserve
  raw SET responses rather than redis-py's boolean coercion, so old-value replies
  and condition-failure replies are actually compared.

- RENAME, RENAMENX and COPY preserve value types and absolute expiration.
  COPY supports REPLACE and DB 0; other databases remain an open compatibility
  requirement. Tests verify source/destination isolation after collection writes.

- GETBIT, SETBIT and BITCOUNT with BYTE/BIT range options. Writes preserve
  TTLs, unchanged bits avoid persistence writes, and sparse growth is bounded
  before allocation. BITPOS supports BYTE/BIT ranges, explicit-end behavior and
  implicit zero padding.
- BITOP supports AND/OR/XOR/NOT and Redis 8.2 DIFF/DIFF1/ANDOR/ONE.
  Inputs are read before destination replacement, TTL is cleared, and empty
  results delete the destination. Randomized comparisons include overlapping
  source/destination keys and unequal lengths.
- BITFIELD and BITFIELD_RO support signed/unsigned fields, scaled offsets,
  sequential GET/SET/INCRBY and WRAP/SAT/FAIL. Parsing and persistence rejection
  are atomic; reads after writes see the new bits. Tests cover Redis 8.2's signed
  saturation behavior at extreme i64 inputs and zero-extension on failed writes.

- LPOS supports RANK/COUNT/MAXLEN, including negative ranks and duplicate
  options. LINSERT supports BEFORE/AFTER the first matching pivot, with TTL
  preservation and atomic admission. Both use collection command discovery.

- LMOVE and RPOPLPUSH atomically update both keys, preserve independent TTLs,
  delete emptied sources and support same-key rotation. Cluster metadata routes
  both source and destination; cross-slot tests cover both commands.

- SMOVE supports atomic source/destination updates, same-key no-ops, independent
  TTLs and empty-source deletion. Existing destination members avoid redundant
  destination writes. Differential tests cover missing and wrong-type inputs.

- ZRANK/ZREVRANK support WITHSCORE, including null-array replies for absent
  members. The new RESP2 null-array representation also corrects missing-key
  LPOP/RPOP with a count; byte-level unit tests distinguish it from null bulk.

- SINTERCARD supports dynamic key counts and LIMIT, including duplicate keys
  and repeated LIMIT options. COMMAND advertises movablekeys and GETKEYS excludes
  the count and options. Counting stops at LIMIT without building a result set.

- LMPOP supports first-nonempty-list selection, LEFT/RIGHT, COUNT, null-array
  replies and dynamic key discovery. Pops reserve persistence capacity before
  changing the selected list; other listed keys are untouched.

- ZMPOP supports MIN/MAX, COUNT and dynamic key discovery, sharing parsing
  and atomic persistence with LMPOP. Nested member/score replies preserve tie
  ordering; the first nonempty sorted set is selected.

- ZRANGESTORE stores rank/score/lex ranges, clears destination TTL and handles
  source=destination atomically. ZRANGE also supports BYLEX/REV/LIMIT. Lex ranges
  are tested on equal-score members, as required for defined Redis ordering.

- ZRANGEBYLEX/ZREVRANGEBYLEX, ZLEXCOUNT and ZREMRANGEBYLEX cover lexical
  selection, counting and atomic removal. They share binary bound handling with
  ZRANGE BYLEX and are tested with equal-score sets.

- ZDIFF/ZDIFFSTORE support set and sorted-set inputs, WITHSCORES on reads,
  destination/source overlap and atomic replacement with TTL clearing. Dynamic
  key discovery includes the store destination as well as counted source keys.

- ZUNION/ZUNIONSTORE and ZINTER/ZINTERSTORE support WEIGHTS, SUM/MIN/MAX,
  mixed set/sorted-set inputs, repeated keys and atomic destination replacement.
  ZINTERCARD supports LIMIT. Tests cover infinite scores, zero weights, TTL
  clearing, destination/source overlap and persistence admission rejection.

- LCS supports binary strings, LEN, IDX, MINMATCHLEN and WITHMATCHLEN.
  Differential tests cover tie-breaking, reverse match order, repeated options,
  missing keys and type errors. Temporary table allocation is bounded to 1 MiB,
  smaller than Redis's default limit; matching larger inputs remains a limit gap.

- SCAN/HSCAN/SSCAN/ZSCAN support opaque stateless cursors, MATCH/COUNT,
  SCAN TYPE and HSCAN NOVALUES. Full-iteration differential tests compare
  unordered results rather than requiring identical Redis page boundaries.
  Tests cover binary glob syntax, cursor parsing, missing/type-error precedence,
  real cluster client iterators and continuously present keys during mutations.
  Each page still examines the full source; a persistent scan index remains
  required for Redis's scan complexity. Scan selection memory is bounded by
  1,025 hash groups; response limits remain as documented for other commands.

- KEYS shares binary glob matching with SCAN, filters expired entries and bounds
  response allocation. DBSIZE counts resident entries, including expirations not
  yet reaped. TOUCH counts existing arguments including duplicates and leaves
  values/TTLs unchanged. TOUCH access-time/frequency updates remain pending with
  eviction metadata; its current support is limited to lookup/count behavior.

- SRANDMEMBER and SPOP support single-member and counted replies, distinct
  positive-count selection, negative-count SRANDMEMBER sampling with replacement,
  TTL preservation and atomic pop admission. Tests check random-result invariants
  independently against both servers and recover the actual post-pop snapshot.
  Selection currently builds an array of member references, so O(1) random-member
  access remains a complexity gap.

- HRANDFIELD/ZRANDMEMBER share the random sampler and implement positive
  distinct counts, negative sampling with replacement, WITHVALUES/WITHSCORES,
  paired-count overflow checks and RESP2 flat pairs. Tests validate membership,
  uniqueness, pair values/scores, TTL preservation, output bounds and cluster
  routing. Their single-member selection also remains O(N), pending indexed
  random access. Hash-field expiration remains a separate compatibility gap.

- INCRBYFLOAT/HINCRBYFLOAT use native long-double arithmetic through a small
  C shim, preserve key TTLs and store the computed decimal result atomically.
  Raw reply/GET/HGET comparisons cover decimal repetition, hex floats, negative
  zero, invalid syntax, infinities, range failures and input length bounds.
  Parsing uses a C locale and formatting restores the calling thread's locale.
  Linux ARM64 validation of this new shim remains pending; this increment was
  verified on macOS ARM64. Hash-field expiry remains unsupported.

- HGETDEL supports FIELDS/count validation, ordered replies, duplicate-field
  nulls, TTL preservation and atomic deletion. Tests cover no-op admission,
  last-field deletion and partial hashes after restart. The journal test exposed
  incorrect incremental hash size accounting for its FIELDS/count prefix; this
  is corrected, and unknown hash commands now fall back to full recalculation.
  A regression assertion compares incremental sizes with the canonical encoding
  and full memory calculation. Hash-field expiration remains pending.

- Inline request framing supports LF/CRLF, single/double quotes, quoted escapes,
  binary hexadecimal escapes, blank lines and mixed inline/RESP pipelines.
  RESP arrays retain borrowed argument storage. Live differential socket tests
  verify fragmentation, unbalanced-quote errors and connection closure; unit
  tests cover every prefix of a binary quoted request. Inline lines are bounded
  to 64 KiB, with the existing argument count ceiling. Remaining
  protocol edge cases remain open.

- RESP array headers accept zero and negative counts as empty commands and
  leave following pipelined commands intact. Numeric headers require canonical
  signed decimal syntax; leading zeros, plus signs, negative zero and overflow
  are rejected. Live tests compare exact numeric-header error replies and
  connection closure with Redis. Existing argument/frame limits remain, as does
  stricter CRLF validation for malformed requests and early rejection of overly
  long unfinished numeric headers.

- CLIENT ID/SETNAME/GETNAME/SETINFO maintain per-connection IDs, names and
  LIB-NAME/LIB-VER metadata. Exact differential replies cover empty names,
  invalid attributes, embedded NUL behavior and wrong arity. Tests verify
  connection isolation, stable IDs, pipelined updates and redis-py client_name
  initialization. CLIENT INFO/LIST, tracking, reply control, management commands
  and complete subcommand introspection remain pending.

- RESET clears the client name and ASKING permission, retaining connection ID
  and library metadata. It leaves cached data untouched. Tests cover pipelining,
  identity preservation and revoked ASKING permission during migration. Resetting
  authentication, transactions and other unimplemented connection modes
  remains tied to implementing those features. TIME returns decimal bulk-string
  seconds/microseconds, checked against wall-clock bounds and Redis reply shape.

Latest validation: 105 Rust tests and Clippy passed. Real PostgreSQL tests passed
17,870 Redis differential/contract checks in each of the four RESP2/RESP3 and
direct/journal combinations, including
crash/recovery. Three-shard RedisCluster integration passed in journal mode
through CLIENT connection metadata, including inline MOVED replies. Direct-mode cluster tests passed through RESET/TIME, including
explicit all-primary aggregation and node-local counts. Redis-py defaults KEYS
and DBSIZE to its default node unless all primaries are requested.
Dynamic-key discovery and cross-slot rejection are
covered with the real RedisCluster client. The list-pop null-array correction
is included in the rebuilt PostgreSQL binary and covered by byte-level unit tests.
The standalone socket lifecycle suite also passed after inline framing was added,
covering pipelining, binary values, backlog bounds, crash/TTL recovery and graceful
drain.

The reference rejects DECRBY with -9223372036854775808 regardless of the old
value; this boundary behavior is explicitly covered. Differential error checks
currently compare error classes, not all exact messages. Flaro's existing string
size and output limits remain compatibility gaps.

This tracker is a work queue, not a compatibility certification. The command
catalog, protocol, security and distributed-system gates above remain open.


RESP3 increment: HELLO negotiates RESP2/RESP3 with SETNAME and default-nopass
AUTH options. Failed negotiation preserves protocol and name; RESET restores
RESP2. Supported replies use maps, sets, doubles, nested score pairs and RESP3
nulls. Live redis-py tests cover switching on the same connection. HELLO reports
Flaro's product/version and an empty module list; configurable ACLs and password
enforcement are still absent. Push notifications and client tracking remain
unsupported. Streams and Pub/Sub remain explicitly out of scope.

COMMAND descriptions include the ACL-category field required by redis-py's
RESP3 cluster discovery. The later discovery increment populates descriptive
categories; ACL enforcement and full modern command key specifications remain
pending. The socket lifecycle suite passed after RESP3 changes.

RESP3 three-shard integration passed in both direct and journal modes with
redis-py 6.4.0: discovery, MOVED/ASK/ASKING, CROSSSLOT, pipelines, TTL migration,
interrupted transfers, durable topology and crash recovery.


SORT increment: SORT and SORT_RO support list/set/zset numeric and C-locale
alpha ordering, ASC/DESC, LIMIT, constant BY (native-order traversal), external
string/hash-field BY/GET patterns and repeated GET. STORE writes an admitted
list replacement, supports source overlap, clears destination TTL, replaces null
GETs with empty strings and deletes an empty destination. Tests cover failed
admission, exact syntax/numeric errors, NUL-terminated numeric parsing, repeated
options, and recovery from journal overlays and compacted rows. 625 new checks
run in all four protocol/persistence combinations. Three-shard RESP3 direct-mode
integration passed with SORT STORE routing and external-pattern slot checks.
Journal cluster validation remains at the previous RESP3 increment.

SORT limitations still requiring work: full-sort complexity for small LIMIT,
configurable non-C locale collation, and existing size ceilings. Unsorted set
order and equal ALPHA weights are unspecified; tests compare unordered GET pairs
only when all external ALPHA weights are equal. Dynamic external-key behavior
during slot migration still needs dedicated differential coverage.


Transaction execution groundwork (not yet exposed as Redis commands):
`Engine::transact` runs commands against a speculative key directory, returns
per-command runtime errors without discarding other successful commands, and
submits one final mutation per changed key in one admission call. Admission
failure leaves live entries, expiry tracking and memory accounting unchanged.
Read-only batches do not need persistence admission. Six new tests cover
read-your-writes, repeated writes/deletes, journal encoding/replay, typed-value
sharing, expiry rollback, retry after backlog rejection, and coherent FIFO and
coalescing handoff snapshots. 95 Rust tests, Clippy and the PostgreSQL extension
build passed. These unit tests do not establish live Redis transaction support
or PostgreSQL transaction crash recovery.

Next transaction work: connection queues and dirty-transaction errors; MULTI,
EXEC, DISCARD, WATCH/UNWATCH; RESP3 per-command reply encoding; cluster routing
and slot migration checks; reset/disconnect cleanup; bounded queue/output
accounting; real redis-py transaction tests and persistence/crash recovery.
The initial engine primitive cloned the entire key directory (immutable values
shared storage), with O(database keys) setup. The touched-key rollback increment
below replaces that implementation. The later wire integration is recorded below.


Transaction wire increment: MULTI/EXEC/DISCARD now use the speculative engine.
Connection-local metadata is staged alongside cache changes; per-command RESP3
encoding preserves map/set/double/null reply shapes. Queue-time unknown command,
arity and supported subcommand errors poison the transaction. Invalid EXEC arity
immediately discards it with EXECABORT. RESET drops the queue. Same-slot cluster
transactions validate source/destination slots while queuing and recheck routing
at EXEC. Oversized queues/responses/persistence batches are rejected; temporary
backlog pressure preserves the queue for retry without publishing metadata or
cache writes. Three new unit tests cover queue limits, output rollback and retry.
Live redis-py default transaction pipelines, isolation before EXEC, runtime errors,
DISCARD/RESET, failed queue validation, and persistence/recovery pass differential
checks against Redis 8.2.11. Direct-mode three-shard RESP3 tests passed including
same-slot transactions and cross-slot rejection.

Remaining transaction gates: WATCH/UNWATCH and mutation tracking; full admin and
subcommand coverage; native-cluster differential tests during slot migration,
ASKING and ownership changes; per-transaction timestamp/backlog-retry semantics;
transaction performance parity; queue/response/configuration limit parity. These
remain open requirements; initial MULTI support is not full transaction parity.


WATCH increment: WATCH/UNWATCH now track admitted mutations with per-key versions
and weak lifetime references. Failed EXEC admission restores original versions,
so a failed write cannot invalidate another connection's watch. Expiration guards distinguish keys expiring after WATCH from already
expired keys. Missing-key deletion and unchanged ZINCRBY scores do not spuriously
invalidate guards. Guard cleanup is wired to EXEC, DISCARD, RESET, UNWATCH and
connection lifetime. Engine maintenance prunes unused registrations.

New differential checks cover same-value/ABA writes, no-op set/zset changes,
list/hash writes, failed conditionals and runtime errors, own-connection writes,
other transactions, expiration, repeated WATCH, UNWATCH, DISCARD and RESET.
Redis-py optimistic read/modify/write and recovery of the resulting value are
included. Three additional unit tests cover expiration/reaping, failed admission
and speculative version publication. 101 Rust tests and Clippy passed.

Remaining WATCH gates: wider mutation/no-op option audits, cluster topology and
ASKING changes during optimistic transactions, memory accounting/limit parity,
and performance of watch maintenance. General transaction migration semantics
and transaction performance parity remain open.


Transaction scaling increment: replaced the full key-directory/watch-directory
clone with a first-write undo record per changed key. Repeated writes retain one
original snapshot; untouched keys are not copied. One coalesced persistence batch
is still admitted before publishing the command result. Rejection or unwinding
restores entries, watch versions, memory accounting and the expiration deadline.
The single serving thread and Rust's exclusive engine borrow prevent another
client from observing intermediate execution. Expiration maintenance is deferred
while a checkpoint is active; command lookups retain their transaction timestamp.

Checkpoint setup is O(1), and rollback/coalescing storage is O(changed keys),
excluding the normal value and command costs. Transactions still use immutable
collection replacements rather than the nontransactional in-place shortcut.
New tests detect accidental copying of untouched values, repeated-key checkpoint
growth, unwind rollback, maintenance deferral and nested checkpoint rejection.
104 unit tests pass; one opt-in local scaling probe is excluded from normal tests.
This improvement does not establish network throughput, persistence throughput,
Linux ARM64 or Redis transaction performance parity.


Local scaling evidence (macOS ARM64, Rust 1.92.0, release profile, 2026-11-04):
three runs of the opt-in `transaction_scaling_report`, 200 iterations per size.
Median nanoseconds per operation:

| Database keys | SET+GET transaction, accepting in-memory callback | Directory clone/drop alone (old-path lower bound) |
|---|---:|---:|
| 100 | 470 | 742 |
| 10,000 | 355 | 85,251 |
| 100,000 | 385 | 1,056,895 |

These measure core execution only, with no network, reply encoding, actual sink,
PostgreSQL persistence or Redis reference process. The clone comparator excludes
old command execution and is not an end-to-end before/after benchmark. Reproduce
with `CARGO_INCREMENTAL=0 cargo test -p pg-flaro-core --release --lib --locked
transaction_scaling_report -- --ignored --nocapture` (as one shell command).
Raw local output is in `.local/transaction-scaling-repeat.log`.
All four live protocol/persistence combinations passed 17,870 checks after the
rollback change. Direct-mode three-shard RESP3 integration also passed, including
transactions, watch conflicts, redirection, migration and recovery.


Native-cluster transaction increment: a three-node Redis 8.2.11 oracle exposed
premature CROSSSLOT rejection during queuing. Transactions now queue same-node
commands independently and route the aggregate key set at EXEC, before dirty-queue
and WATCH checks. ASKING survives MULTI and queued commands, then clears when the
transaction finishes. Importing nodes reject distinct multi-key requests with
missing keys using TRYAGAIN, while repeated references to one missing key remain
allowed. EXEC checks aggregate key presence when migration begins after queuing.
Queued ASKING returns the native reply and does not grant permission past EXEC.

105 unit tests and Clippy passed (one manual scaling probe remains opt-in).
42 exact native-cluster comparisons passed in RESP2/direct and RESP3/journal
runs; addresses are normalized by node only. Both runs also passed the full
three-shard migration/recovery suite, and the standalone RESP3 journal suite
passed 17,870 checks. Wider topology-change, WATCH/migration, malformed key-spec,
admin-command and Redis-version audits remain pending.


Blocking-list increment: BLPOP and BRPOP now support multiple keys, binary
values, fractional-second deadlines, indefinite waits, FIFO waiters per ready
key, and immediate nonblocking execution inside MULTI/EXEC. Producer pipelines
yield to existing waiters after writes. Persistence admission precedes each pop;
disconnected waiters are removed without consuming the next item. COMMAND
metadata reports blocking flags and cluster routing includes every input key.
The Redis 8.2.11 oracle showed that wakeup re-executes the original key order,
including wrong-type checks; readiness order determines which waiter runs first.

108 Rust tests and Clippy pass. The standalone suite passes 17,903 checks in
RESP2/RESP3 and direct/journal modes, including the new blocking cases and crash
recovery of the remaining list. The RESP3 journal three-shard suite passes with
blocking-command MOVED/CROSSSLOT checks. The scheduler still polls blocked sockets
at 1 ms intervals; waiter scaling and performance parity are unverified.
The subsequent increment below adds blocking moves and sorted-set pops. Streams
and Pub/Sub remain intentionally excluded.


Blocking-family increment: added BLMOVE, BRPOPLPUSH, BLMPOP, BZPOPMIN,
BZPOPMAX and BZMPOP. Blocking moves wait only on their source while routing
both source and destination. Existing atomic collection operations preserve
TTL and leave both keys unchanged on persistence rejection. Multi-pop shares
option parsing with its nonblocking counterpart, including validation order
before timeout parsing. Readiness tracking now covers lists and sorted sets;
moves can wake consumers waiting on their destination. RESP3 sorted-set scores
use doubles, including nested BZMPOP results.

109 Rust tests and Clippy pass. Each of four standalone RESP2/RESP3 and
direct/journal runs passes 18,002 checks against Redis 8.2.11, including timeout,
wrong-type, rotation, count, transaction, chained wakeup, and list/sorted-set
crash-recovery cases. Three-shard RESP3 journal integration checks MOVED,
CROSSSLOT and variable key discovery for these commands. The 1 ms polling
scheduler, broader concurrency/topology corner cases, and Linux ARM64 performance
remain to be audited; command-family coverage is not full Redis compatibility.


Blocked-client control increment: CLIENT UNBLOCK supports default/TIMEOUT and
ERROR modes for all implemented blocking list/sorted-set commands. Only local
blocked connections are eligible; absent, already cancelled and nonblocking
clients return zero. Timeout preserves the command's null shape and ERROR uses
the UNBLOCKED error class. Pipelined commands resume on the same connection.
Cancellation effects are staged with transaction connection state and applied
by the socket loop after successful EXEC admission, so failed admission retries
and DISCARD do not affect another client.

110 Rust tests and Clippy pass, including rejected-admission cancellation
isolation. Each standalone RESP2/RESP3 × direct/journal run passes 18,120 checks
against Redis 8.2.11. Coverage includes all eight blocking commands, repeated
cancellation, malformed arguments, idle IDs, DISCARD, EXEC and pipelining.
The RESP3 journal three-shard suite passes with local-node cancellation coverage.
CLIENT KILL/PAUSE/UNPAUSE/LIST, tracking, broader administrative behavior and
blocking scheduler performance remain pending independently of this increment.


Command discovery increment: COMMAND LIST now returns supported top-level and
subcommand names and supports FILTERBY PATTERN/ACLCAT/MODULE. Pattern matching
is case-insensitive, including Redis bracket-range and escape semantics, while
SCAN keeps its case-sensitive behavior. INFO without names returns the full
catalog. INFO accepts supported subcommand names; flags and categories are RESP3
sets. GETKEYS distinguishes unknown commands, keyless commands, wrong arity and
invalid key specifications using the reference error messages.

Descriptive categories are generated from the pinned Redis 8.2.11 command JSON
plus its implicit category rules. Regenerate with
`python3 scripts/generate_command_categories.py .local/redis-8.2.11/src/commands`
and `cargo fmt --all`. Categories describe reference semantics, not proof of
complexity parity or ACL enforcement. COMMAND DOCS, GETKEYSANDFLAGS, full modern
key-spec/tip fields, nested subcommand metadata and wider error audits remain
pending.

111 Rust tests and Clippy pass. Each standalone protocol/persistence combination
passes 18,348 checks against Redis 8.2.11, including category comparisons for
every advertised reference command, filters, exact errors, subcommand lookup
and transactional LIST. RESP3 journal cluster integration verifies redis-py's
metadata parsing alongside migration and recovery.


Key-access discovery increment: COMMAND GETKEYSANDFLAGS returns per-key access
modes and effects with RESP2 arrays or RESP3 sets. Source and destination roles
remain distinct when the names are identical. Static flags are generated from
the pinned reference specifications; SET and BITFIELD derive dynamic flags from
their options, including conservative read/write reporting for malformed BITFIELD
operations. Discovery does not execute the command or require its keys to exist.
The subcommand participates in LIST, INFO, category filtering and transactions.

112 Rust tests and Clippy pass. Each standalone RESP2/RESP3 × direct/journal run
passes 18,516 checks against Redis 8.2.11. The new tests generate a key-discovery
request for every advertised key-bearing command, then check dynamic options,
duplicate keys, source/destination flags, exact errors and transactional replies.
RESP3 journal cluster integration also passes. Full modern INFO key-spec/tip
fields, nested subcommand metadata, COMMAND DOCS and broader malformed-input
coverage remain pending.


Modern command INFO increment: descriptions now have ten fields, including
reference command flags, legacy key positions, tips, full key specifications
and supported nested subcommands. RESP2 flattens maps/sets into arrays; RESP3
preserves nested maps and sets. Generated JSON is embedded in the binary and
included in the integration source manifest. Header arities are checked against
the executable command registry, not merely copied into descriptions. This
caught QUIT's negative arity: extra arguments are now ignored and QUIT executes
immediately during MULTI, discarding queued writes when the socket closes.

114 Rust tests and Clippy pass. Each standalone RESP2/RESP3 × direct/journal run
passes 19,045 checks against Redis 8.2.11. Discovery compares headers, categories,
tips and key specifications for every advertised reference command, verifies
supported nested descriptions, and tests QUIT with/without extra arguments both
inside and outside transactions. RESP3 journal cluster integration also passes.
Reference flags/categories describe the intended command semantics; they do not
prove complexity, performance, ACL, replication or scripting compatibility.
COMMAND DOCS and wider malformed-option/version audits remain pending alongside
the broader compatibility roadmap.


Command documentation increment: added COMMAND DOCS and COMMAND HELP. DOCS
supports the full local catalog, case-insensitive named lookups, duplicate names,
unknown-name omission and supported nested subcommands. Reference summaries,
histories, deprecation fields, argument trees and argument flags are generated
from Redis 8.2.11. Public group names, uppercase tokens and omitted empty optional
fields match the executable reference. RESP2 uses flattened maps and RESP3 uses
nested maps/sets. Metadata flags now use Redis's simple-string wire encoding.

114 Rust tests and Clippy pass. Each standalone RESP2/RESP3 × direct/journal run
passes 19,239 checks, including documentary comparisons for every advertised
reference command, whole-catalog output, repeated/unknown names, HELP, exact
errors, transaction replies and byte-level key-flag encoding. The RESP3 journal
cluster suite also passes. The generated documentation describes the reference
contract; matching it does not establish option coverage, computational
complexity, performance, ACL, scripting, or replication parity. Those remain
part of the broader compatibility work, with Streams and Pub/Sub still excluded.


HyperLogLog increment: added PFADD, PFCOUNT and PFMERGE over Redis-compatible
HYLL strings, with sparse/dense decoding, six-bit dense packing, MurmurHash64A
and Ertl cardinality estimation. Cached single-key counts preserve TTL and
participate in WATCH/persistence admission; multi-key counts do not modify
inputs. Merges include the existing destination. Dense PFADD updates packed
registers directly and avoids copying on no-op additions. Sparse writes currently
rebuild a canonical valid representation, which can differ byte-for-byte from
Redis's incremental sparse layout.

116 Rust tests and Clippy pass. All four standalone RESP2/RESP3 × direct/journal
runs pass 19,456 checks against Redis 8.2.11, including larger randomized sketches,
binary inputs, uncached sketch interchange in both directions, cache bytes,
malformed envelopes/sparse payloads, TTLs, WATCH, transactions and crash recovery.
The RESP3 journal three-shard suite passes with HyperLogLog MOVED/CROSSSLOT,
union, online migration and restart checks. Wider malformed-
payload behavior and HyperLogLog performance parity remain pending; geospatial
commands are still unimplemented.

PFDEBUG increment: GETREG, DECODE, ENCODING and TODENSE now expose HLL registers
and encodings. Sparse-to-dense conversion preserves cached counts, TTL and WATCH
versions, with admission and transaction rollback checks. Imported sketches are
compared byte-for-byte after conversion; malformed headers and sparse opcodes,
missing keys, wrong types and arity are checked against Redis 8.2.11. SIMD ON/OFF
reports disabled; the invalid-argument extra reply emitted by Redis is deliberately
not reproduced. Sparse DECODE output reflects the actual stored encoding, whose
canonical layout can differ from Redis's incremental layout.
Validation: all four RESP2/RESP3 × direct/journal runs pass 19,522
Redis differential/contract checks. RESP2 journal and RESP3 direct additionally
snapshot the converted sketch and verify its encoding after crash recovery.
The RESP3 journal three-shard suite passes PFDEBUG MOVED routing, conversion,
online migration and recovery. Core tests, extension build and Clippy pass.

PFSELFTEST increment: implemented the actual diagnostic rather than an unconditional
success response. It checks 1,000 packed-register round trips, independently
accumulated dense versus sparse register values, small-cardinality sparse encoding,
and estimation error at powers of ten through ten million distinct inputs. The
fixed input seed makes failures reproducible; no engine/database state is passed
into the diagnostic. Command metadata and arity are compared against Redis 8.2.11.
Validation: 116 Rust tests pass (one opt-in scaling test ignored), extension
build and Clippy pass, and RESP2 direct plus RESP3 journal each pass 19,529
Redis differential/contract checks. Geospatial commands are the next missing
command family; full compatibility and performance parity remain unproven.

Geospatial increment: GEOADD, GEOPOS, GEOHASH and GEODIST operate on native
sorted-set values using Redis's coordinate encoding. NX/XX/CH, binary members,
validation-before-mutation, TTL preservation, four distance units, coordinate
extrema, hexadecimal input, exact lookup results and transaction execution are
compared against Redis 8.2.11. A persistence-admission unit test verifies unchanged
values and WATCH versions on rejection. RESP3 GEOPOS encodes coordinates as
doubles, while GEODIST keeps bulk distance strings. GEOSEARCH/GEOSEARCHSTORE and
GEORADIUS variants remain unimplemented; this increment does not establish full
geospatial compatibility or Linux ARM64 performance/rounding parity.
Validation: 117 Rust tests pass (one opt-in scaling probe ignored), extension
build and Clippy pass. RESP2 direct and RESP3 journal each pass 20,038 differential/
contract checks. The RESP3 journal three-shard suite passes geospatial MOVED
routing, online slot migration and recovery, retaining the expected geohash and
sorted-set type. Both standalone modes verify geospatial scores, positions and
absolute expiration after crash recovery. Other protocol/backend combinations
and Linux ARM64 have not been rerun for this increment.

Geospatial search increment: GEOSEARCH and GEOSEARCHSTORE implement member/coordinate
origins, radius/box filters, ordering, COUNT/ANY, result details and stored distances.
Stored results replace any destination type, remove its expiration, and allow the
source and destination to be the same key. Empty searches delete the destination.
Admission and transaction rollback tests preserve the original destination and
WATCH versions on failure. Search still scans sorted-set scores; Redis's spatial
neighbor traversal, complexity parity, boundary audits and GEORADIUS variants
remain pending. Unsorted result ordering and ANY subsets need not be identical.
Validation: 118 Rust tests pass (one opt-in scaling probe ignored), extension
build and Clippy pass. RESP2 direct and RESP3 journal each pass 20,210 Redis
checks, including exact stored scores, shape/option errors, aliases and recovery.
The RESP3 journal three-shard suite passes search-store CROSSSLOT checks and
stored-result migration/recovery. Differential tests also corrected shortest-score
notation and ARM64 fused distance arithmetic; other architectures remain unaudited.

Radius-command increment: GEORADIUS, GEORADIUS_RO, GEORADIUSBYMEMBER and
GEORADIUSBYMEMBER_RO share the geospatial search implementation. Writable variants
support STORE/STOREDIST, replacing any destination type and using the last store
option when repeated. Read-only variants reject storage. Member-origin validation
matches Redis's missing-source behavior. COMMAND metadata and GETKEYS/GETKEYSANDFLAGS
include correct source/read and final-destination/write roles, even for duplicate
options and malformed syntax. Rejected radius-store persistence leaves the original
destination unchanged. Indexed spatial traversal, performance parity and broader
boundary/rounding audits remain pending.
Validation: full core suite passes 118 tests (one scaling probe ignored), followed
by passing expanded geospatial admission tests. Extension build and Clippy pass.
RESP2 direct and RESP3 journal each pass 20,428 Redis differential/contract checks.
The RESP3 journal three-shard suite passes radius last-destination routing,
CROSSSLOT/MOVED responses and stored-result migration/recovery. Standalone recovery
checks retain full STOREDIST scores.

Indexed geospatial increment: replaced whole-set scans with Morton-prefix score
ranges over the persistent ordered index. Search chooses cell precision from the
query size and latitude, expands at cell boundaries, prunes unnecessary neighbors,
and visits center/cardinal/diagonal cells in reference order. Duplicate cells and
COUNT ANY stop behavior match the exercised Redis 8.2.11 cases. Differential
coverage includes poles, antimeridian crossings, zero/tiny/world-sized radii,
rectangular searches, coordinate extrema and exact unsorted result order. A focused
candidate test seeks past 10,000 unrelated entries and visits only three local
entries. This is evidence of bounded candidate traversal, not Redis performance
parity; sorting, broader boundary audits and Linux ARM64 benchmarks remain open.
Validation: 120 Rust tests pass (one opt-in scaling probe ignored), extension
build and Clippy pass. RESP2 direct and RESP3 journal each pass 20,707 differential/
contract checks. The RESP3 journal three-shard suite passes searches after online
migration and crash recovery. Geospatial command coverage is implemented, while
full Redis compatibility remains incomplete for the other tracked families.

Hash-field expiration groundwork: replaced the plain field map with a hash value
that owns optional absolute field deadlines. Added backward-compatible COL1 reading
and plain-hash writing, plus a hash-only COL2 encoding for timestamped fields.
Overwrites/deletions clear metadata and numeric increments preserve it. Size/memory
accounting includes metadata; expiring hashes bypass the old HSET fast path and
incremental-size shortcut. Strict decoding, snapshot isolation, rejected persistence
and transaction rollback tests cover the new representation.

This is storage infrastructure, not completed hash-field expiration support.
HEXPIRE/HPEXPIRE/HEXPIREAT/HPEXPIREAT, TTL queries, HPERSIST, HGETEX/HSETEX, read-time
filtering, active cleanup, WATCH expiry semantics and timestamped-hash migration
verification still need implementation or validation. No new Redis commands are
advertised in this increment.

Validation: 123 Rust tests pass (one scaling probe ignored), extension build and
Clippy pass. Existing RESP2 direct and RESP3 journal suites each retain 20,707
Redis differential/contract checks. Additional internal PostgreSQL fixtures load
COL2 values, increment fields, inspect persisted deadlines, crash/restart, overwrite
fields and verify conversion back to COL1 in both persistence modes.

Hash-field expiration increment: implemented HEXPIRE/HPEXPIRE/HEXPIREAT/HPEXPIREAT,
HTTL/HPTTL/HEXPIRETIME/HPEXPIRETIME and HPERSIST. Setters admit timestamp changes
atomically, preserve key TTLs, implement NX/XX/GT/LT, and process duplicate fields
in order. Expired fields are removed at command boundaries, during maintenance
and on restore; removing the final field removes its hash. WATCH captures the
next field deadline and cleanup updates versions. Undo restores the scheduling
bound as well as snapshots and watch versions. Cleanup itself needs no persistence
admission because the deadline already exists durably.

The initial expiry scheduler scans the cache when a conservative earliest hash
field deadline becomes due. HGETEX/HSETEX, scalable expiration indexing, broader
command/transaction/clock-edge audits and Linux ARM64 performance remain pending.
Validation: 125 Rust tests pass (one opt-in scaling probe ignored), extension
build and Clippy pass. RESP2 direct and RESP3 journal each pass 21,008 Redis
checks. Tests cover conditions, duplicate fields, exact errors, expiry-aware reads,
last-field key removal, WATCH invalidation and field deadlines across recovery.
Internal cold-load fixtures discard already-expired fields. The three-shard RESP3
journal suite preserves future field deadlines across online migration and restart.

HGETEX/HSETEX increment: implemented field reads with expiry/PERSIST, multi-field
writes with FNX/FXX and EX/PX/EXAT/PXAT/KEEPTTL, and default deadline clearing.
Validation order differs intentionally: HSETEX parses options before type lookup,
while HGETEX checks type first. Duplicate fields are processed sequentially after
conditions inspect the pre-write state. Read-only and no-op HGETEX paths borrow
rather than clone the hash. A transient set with an immediately-expired deadline
invalidates an absent-key WATCH only after admission; transaction rollback restores
its watch version. Tests cover rejected read-with-expiry mutations and conditional
no-ops without persistence submission.

Validation: 127 Rust tests pass (one opt-in scaling probe ignored), extension
build and Clippy pass. RESP2 direct and RESP3 journal each pass 21,142 Redis checks,
including option/error matrices, duplicates, conditions and WATCH behavior. Stored
and persisted field deadlines survive restart. The RESP3 journal three-shard suite
passes HGETEX redirects and HSETEX KEEPTTL through migration/recovery. Scalable
expiry scheduling and broader field-expiry interaction/performance audits remain.


### Ordered hash-expiration scheduling

Replaced the cache-wide due-expiration scan with a persistent ordered index holding
one earliest deadline per expiring hash. Writes, deletes, copies, renames, recovery,
and whole-key reaping keep the index exact; repeated deadline changes leave no
stale entries. Transaction setup snapshots the index in constant time, and rejected
or unwinding execution restores it alongside values and WATCH versions. Tests
cover replacement/deletion and cleanup with 2,000 unrelated keys, plus rollback
after expiration cleanup.

Validation: 129 Rust tests pass (one opt-in scaling probe ignored), extension build
and Clippy pass. RESP2 direct and RESP3 journal each pass 21,142 Redis checks,
including persistence and crash recovery. The RESP3 journal three-shard suite
also passes routing, online migration, interrupted transfers and recovery.
Per-hash field scans, copying and serialization remain; Linux ARM64 performance
parity has not been established.


### Per-field deadline index

Hashes now maintain an ordered set of field deadlines alongside the field lookup
map. Earliest-deadline and live-field checks use the tree endpoints; expiration
removes only due deadlines. Replacements, persistence, numeric increments and
field deletion keep both indexes consistent. Reassigning a deadline removes the
old index entry. Recovery rebuilds the index from existing COL2 metadata, without
changing the persisted format. Memory estimates include the extra tree storage.

An independent model checks 5,000 mixed field mutations, expiration, and snapshot
restoration. Validation: 130 Rust tests pass (one opt-in scaling probe ignored),
Clippy and the extension build pass, and RESP2 direct plus RESP3 journal each pass
21,142 Redis differential/contract checks including crash recovery. The complete
cleanup operation still copies and serializes modified hashes, so this does not
establish Redis complexity or Linux ARM64 performance parity.


### Generic key catalog audit and UNLINK/RANDOMKEY

Compared the advertised command tables with the pinned Redis 8.2.11 command JSON.
All top-level command names in the string, hash, list, set, and sorted-set groups
are now advertised; this is a name-coverage observation, not proof of complete
option, error, complexity or behavioral compatibility. Generic key gaps after this
increment include DUMP, RESTORE, MIGRATE, MOVE, OBJECT and its subcommands, WAIT,
and WAITAOF. Scripting/Functions, authentication/ACLs, additional CLIENT controls,
database selection and native replication remain separate substantive gaps.

Implemented UNLINK with deduplicated live-key deletion, atomic persistence
admission, WATCH invalidation and deferred value reclamation. A shared worker
releases values after deletion; transactions hold values until successful commit
and release rollback references before handing them to the worker. Rejected
transactions restore data, field-expiry schedules and WATCH versions. RANDOMKEY
uses uniform reservoir sampling over live local keys and returns null for an
empty database; it still scans the key table rather than matching Redis complexity.
Generated command metadata includes both commands and their native key flags.


Validation: 133 Rust tests pass (one opt-in scaling probe ignored), extension build
and Clippy pass. RESP2 direct and RESP3 journal each pass 21,445 differential/
contract checks, including native command discovery, command-specific arity errors,
all-type deletion, duplicates, WATCH/EXEC, RANDOMKEY membership and restart
verification of persisted deletions. The RESP3 journal three-shard suite passes
UNLINK MOVED/CROSSSLOT routing alongside migration and crash recovery.


### Native DUMP export

Implemented DUMP for strings, hashes, lists, sets and sorted sets. Payloads use
native RDB object encodings, an RDB v12 footer and Redis CRC64. Plain collection
encodings avoid depending on Redis's in-memory packing choices. Hash metadata
preserves absolute field deadlines using the minimum-deadline/relative-TTL format,
including offsets requiring 64-bit lengths. Missing/expired keys return null;
whole-key TTL is excluded. Command discovery, arity errors, WATCH/EXEC and cluster
routing are covered. PostgreSQL COL1/COL2 persistence remains unchanged.

Validation: 135 Rust tests, extension build and Clippy pass. RESP2 direct and
RESP3 journal each pass 21,506 differential/contract checks. Native Redis RESTORE
accepts exported binary and integer-looking strings, length-boundary payloads,
lists with duplicates, sets, hashes, infinite sorted-set scores and large hashes
with field deadlines; resulting values/deadlines match. Native Redis rejects a
checksum-corrupted payload. The RESP3 journal cluster suite passes DUMP redirects
and payload framing alongside migration/recovery. Large hash fixtures require
batched writes because the existing 1,024-argument limit remains a compatibility
gap. RESTORE import, compact/compressed RDB decoding, older/newer-version audits
and full Redis size limits remain pending.


### Native RESTORE import

Added checksum/version validation, bounded native RDB decoding and atomic RESTORE
admission/replacement. Supports raw/integer/LZF strings; plain lists, sets, hashes
and sorted sets; integer sets; listpacks; current packed/plain quicklist nodes;
legacy ziplists, zipmaps and quicklists; current and pre-GA hash-field-expiration
metadata. Relative TTL, ABSTTL, REPLACE, duplicate options, BUSYKEY/error ordering,
WATCH and EXEC are exercised against native Redis. Imported field deadlines remain
absolute through PostgreSQL restart and cluster migration. Rejected writes restore
values, key deadlines, field schedules and WATCH versions.

Validation: 138 Rust tests pass (one opt-in scaling probe ignored); extension build
and Clippy pass. RESP2 direct and RESP3 journal each pass 21,729 differential/
contract checks, including native DUMP imports for all current encodings and
historical payload fixtures. Tests cover truncation, 4,096 checksum-valid random
bodies, expansion limits, checksum errors, invalid packed structures, admission
rejection and recovery. The RESP3 journal three-shard suite passes RESTORE redirects
and migration/recovery of a restored hash with field deadlines.

Remaining limitations: IDLETIME/FREQ options are validated but metadata is not
retained; strict malformed-payload rejection differs from default Redis. The
malformed native comparisons enable `sanitize-dump-payload yes` specifically,
while normal comparisons retain the default. Streams remain excluded, module
payloads unsupported, and full Redis resource limits plus exhaustive historical/
newer-version interoperability audits remain pending.


### Wide command argument vectors

Removed the 1,024-argument ceiling from RESP and inline commands. RESP array
headers now accept Redis's signed-32-bit count range, while the existing frame
byte limit bounds completed requests. Initial argument storage is capped by both
received bytes and 1,024 entries, then grows only as complete arguments are parsed;
a header declaring billions of arguments does not reserve that many slots. The
large-hash DUMP fixture now uses a single HSET rather than a batching workaround.

Validation: 140 Rust tests pass (one opt-in scaling probe ignored), extension build
and Clippy pass. RESP2 direct and RESP3 journal each pass 21,751 checks, covering
2,048-element collection writes/reads, wide EXEC, 100,001-argument EXISTS, fragmented
frames, inline input, pipeline boundaries and PostgreSQL restart recovery. Unit
checks exercise INT_MAX headers, count overflow and frame-limit enforcement.
The 1 MiB request limit, response limits and fragmented-input parsing performance
remain compatibility/performance work; accepting the native count range does not
mean a complete INT_MAX-argument request fits the current frame limit.


### Indexed RANDOMKEY sampling

Added a dense resident-key index with reverse positions. RANDOMKEY samples indexed
slots instead of scanning the cache, removes expired samples without new persistence
admission, and terminates when all resident keys have expired. Inserts, deletes,
renames, copies, UNLINK, hash-field cleanup and whole-key reaping keep the index
synchronized. Persistent vector/map snapshots preserve constant-time transaction
setup and restore exact slot order on rejection or unwind. Memory estimates now
include the index; ordinary and optimized collection writes share resident-cost
accounting to prevent accounting drift.

Validation: 142 Rust tests pass (one opt-in scaling probe ignored), extension build
and Clippy pass. Tests cover slot consistency across 2,000 keys, deletion/reordering,
expiry, rollback after random expiration cleanup, and absent-key WATCH semantics.
RESP2 direct and RESP3 journal each pass 21,751 checks including crash recovery.
Tree-operation costs, expired-key reclamation and Linux ARM64 throughput remain
performance work; this removes the normal full-table scan without proving Redis
performance parity.

The RESP3 journal three-shard suite also passes, including 100 local RANDOMKEY
samples per shard after restart and migration in both directions.


### Indexed keyspace SCAN

Added an ordered stable-hash index to the resident-key index. Keyspace SCAN now
ranges from its opaque cursor and visits only the requested hash groups plus
lookahead, preserving collision groups across page boundaries. Empty expired groups
advance the cursor rather than prematurely ending iteration. The existing stable
hash scheme and continuous-presence semantics remain unchanged. Insert/delete,
expiration, migration/recovery and transaction rollback maintain the index through
the shared key-index mutation path. Memory estimates include the additional tree.

Validation: 144 Rust tests pass (one opt-in scaling probe ignored), extension build
and Clippy pass. A 10,000-key test verifies that a seven-key page visits nine index
entries, including lookahead; another covers pages containing only expired keys.
Existing tests check continuous-presence semantics, index consistency and rollback.
RESP2 direct and RESP3 journal each pass 21,753 differential/contract checks,
including scans that retain all 200 continuously present keys while unrelated
entries are inserted/deleted between pages. HSCAN/SSCAN/ZSCAN still traverse their
collections; performance parity and broader scan audits remain pending.

The RESP3 journal three-shard suite also passes; after recovery and migration in
both directions, each complete local SCAN matches that shard's live key set.


### Indexed collection scans

HSCAN, SSCAN and ZSCAN now range over stable member-hash indexes instead of
examining every member per page. A shared page selector preserves collision groups
and opaque cursor behavior. Hash insert/delete/expiration, set mutation/algebra,
and sorted-set insert/delete maintain the indexes; score/value replacements keep
member identity stable. Persisted COL1/COL2 and native RDB imports rebuild indexes
through the same collection mutation APIs. Snapshot clones preserve old index roots.

Cache memory estimates include the member trees, including the optimized write
path. Stable journal accounting explicitly excludes auxiliary scan-index memory;
the existing pre-upgrade 313-byte journal fixture remains unchanged and passes.

Validation: 146 Rust tests pass (one opt-in scaling probe ignored), extension build
and Clippy pass. Tests cover bounded page visits with synthetic hash collisions,
index membership after mixed mutations/expiration, snapshot preservation and storage
round-trips. RESP2 direct and RESP3 journal each pass 21,759 checks, including all
600 continuously present members while unrelated members change between pages in
each collection type. The RESP3 journal three-shard suite passes collection scans
after migration/recovery. Full Redis compatibility and Linux ARM64 performance
parity remain unproven; mutation cloning costs and broader audits remain pending.


### Lua script-cache foundation

SCRIPT LOAD validates Lua 5.1 syntax without executing code and caches the original
body by SHA-1. SCRIPT EXISTS matches Redis case-insensitive digest lookup and
SCRIPT FLUSH supports SYNC/ASYNC reclamation. Shebang engine/flag parsing and
compilation errors are compared with Redis 8.2.11. Transaction checkpoints restore
cache changes if persistence admission rejects EXEC. Caches are per node and empty
after restart; scripts are not stored in PostgreSQL.

This is cache management only: compiled closures are discarded after validation.
EVAL/EVALSHA, script execution, redis.call/pcall, runtime sandboxing, execution
limits, scripting cluster semantics and Functions remain pending. The cache has
an independent 8-MiB accounting cap and each temporary compiler a 16-MiB limit;
these resource policies differ from Redis. Streams and Pub/Sub remain out of scope.

Validation: 149 Rust tests pass (one opt-in probe ignored), extension build and
Clippy pass. RESP2 direct and RESP3 journal each pass 21,872 differential/contract
checks, including compilation errors, duplicate loads, digest normalization,
flush modes, transaction sequencing and crash-time cache loss. The RESP3 journal
three-shard suite passes cache isolation and restart checks. These results are on
macOS ARM64; no new Linux ARM64 performance comparison was run.


### Lua value and reply conversion

The execution-layer reply bridge now represents Lua booleans, doubles, big
numbers, verbatim strings, binary status/error text, arrays, maps and sets. RESP2
and RESP3 encoders preserve nested types and apply the correct protocol fallback.
The script protocol is tracked independently from the calling connection's
protocol. Canonical command replies convert back into Lua tables/scalars, including
RESP2 false versus RESP3 nil, status/error wrappers and Lua 5.1 integer precision.

A reproducible fixture generator starts a disposable Redis 8.2.11 over a temporary
Unix socket and captures exact native replies. The checked-in fixtures cover 244
combinations of script/client protocol and Lua return value, including binary
text, wrapper precedence, array holes, numbers and ignored table metamethods.
Conversions bound recursion and total estimated reply memory; cycles and repeated
subtrees cannot cause unbounded traversal. Those limits are implementation policies,
not a claim of identical Redis resource limits.

This bridge is internal and not yet connected to EVAL/EVALSHA. Command dispatch,
command-specific RESP3 normalization for redis.call, sandboxing, runtime limits,
error stack context and cluster execution rules still need implementation and
verification. No new externally callable scripting command is advertised here.

Validation: 152 Rust tests pass (one opt-in probe ignored), including all 244
native reply fixtures and bounded-conversion tests. Extension build and Clippy
pass. The live RESP3 journal suite still passes 21,872 compatibility checks with
crash recovery. This work was verified on macOS ARM64 and does not establish
Linux ARM64 throughput or complete scripting compatibility.


### Command-specific Lua replies

The RESP3 network encoder and Lua command-reply bridge now use one borrowed
traversal of the engine reply. It defines maps, sets, score doubles, nested
member/score pairs, geospatial coordinates and command metadata shapes once.
Lua conversion builds the script's selected protocol view directly without
cloning the engine reply or serializing and reparsing a temporary wire buffer.
RESP2 conversion retains the existing array/string/null conventions. Lua conversion
errors stop traversal immediately, including on aggregate memory/depth limits.

The native fixture generator now also executes 42 commands through Redis 8.2.11
redis.pcall for all four script/client RESP combinations (168 exact reply cases).
They cover strings, missing values, integer precision, wrong types, collections,
scored queries, pops, geospatial replies and LCS. Engine replies converted through
the Lua bridge match those captured native results. These are bridge tests, not
proof of end-to-end EVAL execution in the extension. EVAL/EVALSHA dispatch,
redis.call/pcall invocation rules, runtime error context, sandboxing and cluster
execution remain pending.

Validation: 154 Rust tests pass (one opt-in probe ignored), covering the 168 new
command-reply fixtures plus the preceding 244 Lua return-value fixtures. Clippy
and the extension build pass. The live RESP3 journal suite passes 21,872 checks;
the three-shard RESP3 journal suite passes discovery, routing, migration and crash
recovery. Verification remains macOS ARM64; performance parity is not established.


### Interpreter-backed Lua sandbox foundations

The workspace now pins the Lua 5.1 source used by mlua under vendor/lua-src.
A small VM/C API patch provides host-controlled read-only tables, enforced for
normal assignment, rawset/rawseti, table-library writes and metatable replacement.
The source parser also rejects binary chunks through all load paths. License
notices and the upstream build logic are retained; PGFLARO.md describes the source
pin and modifications. CNPG image inputs now include the vendored source.

The internal sandbox builder exposes the allowed core Lua libraries, restricts
os to clock, removes host/module/debug access and deprecated environment APIs,
and recursively seals globals, library tables and metatables, including the
separate string metatable. Scripts can still mutate their own tables and compile
text. This uses actual read-only tables, preserving table identity and normal
raw reads/iteration rather than emulating protection with proxy tables.

Native Redis 8.2.11 fixtures exercise 46 sandbox/protection cases across RESP2
and RESP3. Additional tests cover host-initialized cyclic tables, table sorting
and removal, and every bytecode loader. This is not yet a complete runtime:
execution interruption, CJSON/MessagePack/bit/struct libraries, Redis random
behavior, redis.call/pcall, error context and EVAL dispatch remain pending.
The sandbox builder is internal; no new execution command is advertised.

Validation: 158 Rust tests pass (one opt-in probe ignored), including all preceding
Lua value/command fixtures and the 46 new native sandbox comparisons. Clippy and
the PostgreSQL extension build pass. The live RESP3 journal suite passes 21,872
checks, including script-cache loading and crash recovery with the patched Lua
library. CNPG build inputs were updated; no new image build or Linux benchmark
was performed. Full Redis compatibility remains incomplete.


### Lua bit operations and binary structures

The internal sandbox now loads the bit and struct libraries bundled with Redis
8.2.11 before recursively sealing their tables. The pinned MIT-licensed sources
and provenance hashes are included under vendor/lua-src. Bit rotations mask their
complementary shift count to avoid undefined C shifts by 32 while retaining native
results. Vendored C source changes explicitly invalidate the Lua build artifacts.

The reference generator captures 780 additional cases against native Redis across
RESP2/RESP3: signed and fractional bit conversion, non-finite numbers, numeric
strings, shifts/rotations, boolean operations, hexadecimal widths/case, integer
and floating binary formats, padding/alignment, embedded NULs, pack/unpack offsets,
format sizes, invalid arguments and library-table protection. The VM also passes
a forced struct.pack allocation failure followed by a successful command, checking
that the Lua memory limit produces a recoverable error.

These libraries are available to the internal sandbox, not yet to an exposed EVAL
command. MessagePack's direct allocator calls require adaptation to fallible VM
allocation before it can be enabled. CJSON, MessagePack, deterministic Redis random
behavior, execution interruption and the EVAL command layer remain pending.

Validation: 160 Rust tests pass (one opt-in probe ignored), including all 780 new
library fixtures and the allocation-failure test. Clippy and the PostgreSQL
extension build pass. No new externally callable command was added, and the live
integration suites were not rerun for this internal library increment. Validation
was on macOS ARM64; Linux performance parity remains unproven.


### Lua MessagePack with VM-owned buffers

The internal sandbox now loads Redis 8.2.11's cmsgpack library. Packing uses
Lua-owned userdata for temporary byte buffers instead of calling the allocator
directly. Each buffer remains rooted during growth; on errors, normal stack
unwinding and GC reclaim temporary allocations. This accounts buffer growth
against the VM limit and avoids the upstream assumption that realloc succeeds.
The successful encode/decode formats and stream-offset APIs remain unchanged.
Decoding has an explicit 128-value nesting limit to protect the native C stack;
that limit and peak growth memory differ from Redis's resource policies.

Native fixtures cover 728 MessagePack cases across RESP2/RESP3, including numeric
boundaries, fractions and non-finite values, binary strings, length boundaries,
arrays/maps, cyclic-table encoding, multi-value streams, offset/limit decoding,
all 256 one-byte inputs, malformed values, argument errors and library protection.
Repeated forced buffer-growth failures return memory errors, release temporary
allocations and leave the VM usable. Deep decoding and invalid map-key errors
also leave the VM usable for subsequent operations.

MessagePack remains an internal runtime capability until EVAL dispatch is wired.
CJSON, deterministic Redis random behavior, execution interruption, command
invocation/error context and cluster scripting rules still need implementation.

Validation: 163 Rust tests pass (one opt-in probe ignored), including all 728 new
MessagePack fixtures and recovery/depth tests. Clippy passes; final tests and the
PostgreSQL extension build also pass after adding explicit Lua stack reservations
for temporary buffer slots. The live network suites were not rerun because this
increment adds an internal library without exposing EVAL. Validation was on macOS
ARM64; Linux performance parity and full Redis compatibility remain unproven.


### Lua CJSON with recoverable allocation

The internal sandbox now loads the Redis 8.2.11 CJSON implementation and its
configuration API. Reusable encoding buffers and temporary decoding buffers use
Lua-owned userdata, retained by private userdata environments. Buffer operations
rebind to the active coroutine on each call; buffers/configurations remain valid
after a creating coroutine is collected. Buffer growth and number-conversion
scratch storage count against the VM memory limit. Error paths rely on Lua GC
instead of external-buffer finalizers, and unsupported locales/size overflow
raise Lua errors rather than terminating the process. Numeric locale state is
thread-local. Encode/decode recursion is capped at 128 levels independently of
the requested CJSON depth setting; that is an implementation resource policy.

The native fixture generator adds 228 CJSON comparisons covering JSON null,
Unicode and surrogate handling, embedded NUL/invalid bytes, number precision and
invalid-number settings, sparse arrays, depth settings, malformed input, buffer
retention modes, independent configurations, coroutine use and library protection.
Tests force repeated encode/decode allocation failures in both buffer modes,
verify buffer release, recover after re-enabling a buffer fails, and reject deep
native recursion while keeping the VM usable.

CJSON is still an internal runtime capability. Redis-specific random behavior,
execution interruption, redis.call/pcall dispatch/error context and cluster EVAL
semantics remain pending; no EVAL command is advertised yet.

Validation: 167 Rust tests pass (one opt-in probe ignored), including all 228 new
CJSON fixtures and allocation/depth recovery tests. Clippy passes. Final tests
and the PostgreSQL extension build pass after removing the remaining CJSON abort
paths. This increment adds an internal library; live network suites were not
rerun. Verification was on macOS ARM64, with no new Linux performance claim.


### Redis Lua random-number behavior

The internal sandbox replaces platform libc randomness with the 48-bit linear
congruential sequence used by Redis. math.random and math.randomseed share state
owned by their Lua VM, including coroutine calls. Draws occur before argument
validation, seeds use Lua's integer coercion, and interval-width arithmetic
matches the observed 32-bit behavior without relying on signed C overflow.
The default state matches a fresh Redis process. Runtime integration must retain
this state across script invocations; recreating a VM for each EVAL would reset
it incorrectly.

The native generator adds 147 comparisons: default and seeded sequences with
17-digit floating output, integer/fractional/string/non-finite seed inputs,
interval limits and overflow boundaries, invalid-call state changes, coroutine
sharing and read-only library protection. Two algebraically selected seeds
exercise the rare maximum 31-bit sample, which Redis reduces to zero. Separate
tests verify state persistence across calls and isolation between VMs.

This remains internal scripting groundwork. Execution interruption, runtime
argument injection, redis.call/pcall and EVAL dispatch/error/cluster semantics
still need implementation and end-to-end verification.

Validation: 169 Rust tests pass (one opt-in probe ignored), including all 147 new
random fixtures and the VM-state tests. Clippy and the PostgreSQL extension build
pass. No externally callable scripting command was added, so live network suites
were not rerun for this internal increment. Verification remains macOS ARM64;
full Redis compatibility and Linux performance parity are still unproven.


### Lua execution interruption

An internal host-run context now supports bytecode limits, monotonic deadlines
and an atomic cancellation signal. All Lua coroutines share the context. After a
stop, the VM rejects every subsequent bytecode dispatch until host cleanup;
pcall, xpcall, coroutine wrappers and repeated coroutine creation cannot suppress
termination. User xpcall handlers are skipped after interruption, including C
handlers that could otherwise run without another VM check. Ordinary Lua runtime
errors still follow their normal path.

The host callback does not allocate, call Lua or unwind. Lua raises only after
it returns. A scope guard removes all callback pointers without allocating, on
success, failure or host unwinding. Nested run contexts are rejected. Completed
calls retain their results, ordinary errors remain errors, and the VM is reusable
after interruption. Deadlines/cancellation are also checked after native C calls
return; those calls are not preempted mid-call.

Hang-sensitive tests run in child processes with an independent watchdog. Cases
include nested protected calls, looping error handlers, coroutine resume/wrap,
tail recursion, loadstring, deadlines and cancellation from another thread.
These are internal execution controls, not a completed Redis SCRIPT KILL/BUSY
implementation. Runtime argument injection, command dispatch, persistence and
cluster EVAL semantics still need end-to-end implementation and verification.

### Lua per-call arguments

The internal runtime can now install binary-safe, one-based KEYS and ARGV arrays
in an already sealed VM. Their contents remain mutable, while assigning the
global bindings remains forbidden. Each call receives fresh arrays, including
empty arrays when no arguments are supplied. References to old arrays retain
their original identity.

Both arrays are prepared before either global slot changes. The host-only VM
setter updates existing slots without allocation or temporarily lifting global
write protection. Allocation failure while preparing either array leaves both
previous bindings intact. Tests cover binary strings, mutation, replacement,
empty calls, allocation failure and recovery. This is internal groundwork;
EVAL dispatch, Redis command calls and persistence integration remain pending.

Validation for execution interruption and per-call arguments: 175 Rust tests
pass (one opt-in probe ignored), including 12 watchdog-isolated interruption
probes. Clippy with warnings denied and the PostgreSQL extension build pass.
The interruption path uses an internal stack push because interpreter frames
can already fill their public C API stack limit. No external command was added;
live network suites and Linux ARM64 benchmarks were not rerun for this increment.

### Lua host-command runtime

A reusable internal runtime now connects redis.call and redis.pcall to a scoped
host command dispatcher. Command arguments preserve binary strings; numbers use
the same integer fast path and pinned fpconv conversion as Redis 8.2.11, including
non-finite values and exponent formatting. Invalid argument types return errors
before dispatch. redis.call raises a Lua error table, while redis.pcall returns
it. redis.setresp selects command/reply conversion independently of the client
protocol and resets to RESP2 on the next invocation.

The runtime reuses its VM, replaces KEYS/ARGV per invocation, applies the shared
execution limits and invalidates borrowed host callbacks when the scope ends.
Tests also exercise callback unwinding and subsequent VM reuse. Engine integration
tests verify that scripts read their own writes, changed keys are submitted once,
persistence rejection restores previous values, and a script runtime error keeps
successful earlier writes once their persistence batch is admitted.

This runtime is still internal. Server EVAL/EVALSHA dispatch, script policy and
cluster key checks, remaining redis helper APIs, exact uncaught error context,
compiled-script caching, and SCRIPT KILL/BUSY servicing remain unfinished. The
runtime's dispatcher contract does not itself authorize commands: the server
integration must enforce noscript, read-only, cluster and script-flag rules.

Native comparison exposed two additional requirements now implemented: script
command arity/existence errors use Redis's script-specific messages, and Lua
pcall converts error tables to their string/numeric `err` values. xpcall still
receives the original object. The pcall conversion uses the native stack so error
handling does not allocate an intermediate result table.

Validation: 180 Rust tests pass (one opt-in probe ignored), including 102 exact
native Redis 8.2.11 runtime wire fixtures across RESP2/RESP3. Clippy with warnings
denied, formatting checks and the PostgreSQL extension build pass. Reference
fixtures came from a disposable local Redis instance. This increment was tested
on macOS ARM64; it adds no externally callable EVAL command, and live PostgreSQL
network suites and Linux performance benchmarks were not rerun.

### Lua command restrictions

The internal runtime now rejects `noscript` commands and write/may-replicate
commands in read-only invocations before calling the host dispatcher. Command
and subcommand metadata come from the pinned Redis command catalog; missing
entries fail closed. Subcommands such as SCRIPT LOAD and CLIENT ID use their own
flags and arities rather than inheriting permissive container flags. Validation
order is command lookup, arity, noscript, then read-only restrictions. Command
names remain case-insensitive, and read-only mode is supplied per invocation.

Native reference cases cover normal EVAL and EVAL_RO restrictions, including
SORT versus SORT_RO, BITFIELD versus BITFIELD_RO, blocking commands, transaction
commands, SCRIPT/CLIENT/CLUSTER/COMMAND subcommands, unknown names and malformed
arity. Internal callback tests assert forbidden commands never reach the host
and a subsequent writable invocation does not retain the read-only policy.
This does not yet add EVAL to the network server or implement ACL, cluster
ownership, OOM admission, replica-state checks or script flag derivation.

Validation: 182 Rust tests pass (one opt-in probe ignored), including 116 native
Redis 8.2.11 restriction comparisons across normal/read-only scripts and both
client protocols. Clippy with warnings denied, formatting and the PostgreSQL
extension build pass. Verification remains local macOS ARM64. Live network
suites and Linux performance benchmarks were not rerun for this internal change.

### Lua reply and hashing helpers

The reusable runtime now installs redis.sha1hex, redis.status_reply and
redis.error_reply before sealing its Redis API table. Hashing preserves binary
strings and uses Lua's own numeric coercion; other single argument types follow
Redis's empty-string hashing behavior. Wrong hash arity raises an error. Reply
constructors require exactly one string and return an error table on invalid
arguments. status_reply preserves the string in its `ok` field; error_reply
normalizes optional leading '-', error codes, C-string truncation and message
CR/LF trimming before placing the result in its `err` field. Returned tables
remain mutable even though the API table is sealed.

Reference fixtures cover both the final wire reply and inspection of helper
fields, including binary strings, embedded nulls, non-finite numbers, invalid
types/arity, metatables and attempts to modify the sealed Redis API. These
helpers remain internal until server EVAL dispatch is completed.

Validation: 183 Rust tests pass (one opt-in probe ignored), including 280 exact
native Redis 8.2.11 helper comparisons across both client protocols. Clippy with
warnings denied, formatting and the PostgreSQL extension build pass. The
reference process was disposable and local; validation remains macOS ARM64.
No live PostgreSQL network suite or Linux performance benchmark was rerun for
this internal-only helper addition.

### EVAL request preparation

An internal preparation path now handles EVAL, EVAL_RO, EVALSHA and EVALSHA_RO.
It validates arity and canonical integer key counts, separates binary-safe KEYS
from ARGV, resolves SHA digests case-insensitively and shares cache insertion
with SCRIPT LOAD. EVALSHA rejects a digest whose full length is not 40 before
parsing numkeys; correct-length misses follow key-count validation. This differs
intentionally from SCRIPT EXISTS's C-string-prefix lookup.

Preparation retains the original-body SHA and skips the shebang for execution
without shifting its following line numbers. It derives read-only, allow-oom,
allow-stale, legacy and cross-slot flags. Flagged writable scripts are rejected
by *_RO, while legacy scripts can run under read-only command restrictions.
The no-cluster flag rejects a cluster invocation. Successful compilation enters
the cache before these execution-policy rejections, matching Redis. Preparation
does not execute user code; a loop body is safe to prepare.

Native request comparisons execute accepted requests through the internal
runtime and compare both replies and subsequent SCRIPT EXISTS state. This is
not yet server EVAL dispatch: cluster ownership/migration checks, server-state
admission, compiled-function caching and exact uncaught runtime error reporting
still need integration.

Validation: 185 Rust tests pass (one opt-in probe ignored), including 178 native
Redis 8.2.11 request/result/cache-state comparisons across RESP2 and RESP3.
Clippy with warnings denied, formatting and the PostgreSQL extension build pass.
Validation remains macOS ARM64; no new external EVAL command was exposed and
live PostgreSQL network suites or Linux benchmarks were not rerun.

### VM-local compiled script reuse

Prepared requests now use a compiled-function cache in the reusable Lua runtime.
A source entry carries a shared identity, and each source-cache generation has
its own identity. Repeated EVAL/EVALSHA requests reuse the compiled function;
replacing the source cache with SCRIPT FLUSH invalidates it on synchronization
or the next prepared execution. The VM itself survives, preserving random state.
The server integration must call synchronization when handling a flush; no
network EVAL dispatch is added by this change.

Lua function handles stay outside the engine cache, transaction snapshots and
background reclamation worker. Weak source identities let a cache miss discard
compiled entries abandoned by rolled-back transactions without scanning on
ordinary cache hits. A rolled-back flush restores the source generation and
causes recompilation when needed. Failed compilation never inserts a function
and preserves usable existing entries. The source-cache estimate now includes
its additional identity allocation (192 bytes per entry plus source bytes).

Compilation remains a native Lua operation subject to the VM memory limit;
bytecode interruption does not preempt the parser. Execution still uses the
shared limits and scoped command callback. The compiled path runs the existing
native EVAL request comparisons, while focused tests verify reuse, flush/random
continuity, rollback cleanup and recovery after compilation memory failure.

Validation: 188 Rust tests pass (one opt-in probe ignored), including the 178
native request comparisons through compiled execution and the new cache-lifetime
and allocation-failure tests. Clippy with warnings denied, formatting and the
PostgreSQL extension build pass. This was verified locally on macOS ARM64;
no Redis throughput claim or new Linux benchmark is implied.

### Engine script execution boundary

A single internal execution adapter now combines request preparation, compiled
execution, command dispatch and persistence admission. Standalone scripts run
inside the engine's change checkpoint and submit the final changed keys once.
Scripts invoked inside an existing EXEC checkpoint reuse it, so multiple scripts
share the outer batch and rollback. Preparation occurs before a standalone data
checkpoint, preserving newly compiled source-cache entries on admission failure.

A Lua runtime error does not discard earlier successful commands: their writes
are admitted before the error returns. If admission fails, the data checkpoint
restores values, expirations and indexes, and the persistence error takes
precedence. Read-only scripts and pre-execution validation failures submit no
mutations. The adapter keeps one supplied timestamp throughout execution.
Tests cover coalescing, retry after rejection, expiry restoration, runtime error
writes, outer-transaction rollback and unwinding from the persistence callback.

The 178 native request/result/cache comparisons now run through this execution
boundary. It remains internal: network dispatch, server-only commands, cluster
ownership/migration checks, server-state admission, SCRIPT KILL/BUSY and uncaught
runtime error formatting are still pending. The caller must provide those
checks before exposing this adapter to client traffic.

Validation: 193 Rust tests pass (one opt-in probe ignored), including the native
request cases through the execution adapter and five persistence-boundary tests.
Clippy with warnings denied, formatting and the PostgreSQL extension build pass.
Verification remains macOS ARM64; live network suites and Linux benchmarks were
not rerun for this internal change.

### TIME and COMMAND from scripts

The internal script dispatcher now routes TIME to the same clock-reply helper
used by ordinary connections, and COMMAND to the existing command metadata
implementation. Neither submits persistence mutations. TIME uses the live clock
rather than the timestamp held fixed for script data lookups. Normal and read-only
script tests cover command information, documentation, key/flag discovery,
listing, counts and unknown subcommands under both Lua RESP modes.

These comparisons exposed an existing COMMAND INFO ordering difference: the
category generator sorted ACL categories alphabetically. It now reads the pinned
Redis ACL category order and preserves it, including for RESP2 arrays observed
inside Lua. RESP3 set-member order can vary because Lua represents some members
as table keys. The request comparator therefore normalizes only sets and map
pairs, preserving array order, scalar wire types, map associations and duplicate
counts. A separate test verifies those comparison rules.

RESP2 down-conversion loses the set/map tags, so arbitrary array sorting would
hide real array-order bugs. The reference suite keeps raw RESP3 cases and also
runs Lua scripts that normalize unordered containers before returning results
to both client protocols. This compares complete metadata content without
assuming table-key iteration order or guessing RESP2 array shapes.

Validation: 195 Rust tests pass (one opt-in probe ignored), including 258 native
request/result/cache-state cases and the live-clock and comparison-rule tests.
Clippy with warnings denied, formatting and the PostgreSQL extension build pass.
The disposable native Redis comparison and build ran on macOS ARM64. Network
EVAL exposure, Linux benchmarks and the remaining compatibility gaps are still
pending; no full-compatibility or Redis-performance-parity claim is made.

### Uncaught Lua error replies

The runtime now captures uncaught error objects before mlua stringifies them.
Script errors retain their Redis error code and append the original script SHA,
source and line. Numeric/non-table errors, missing error fields, binary/C-string
behavior and line-break sanitization follow the native reference cases. The
engine adapter returns these replies after admitting successful prior writes;
persistence rejection still takes precedence and rolls the data back.

Command/helper errors are raised in C frames, matching Redis and preserving the
user frame even for `return redis.call(...)`. redis.pcall is also a C function,
and redis.setresp returns zero Lua values on success. Host wrapper identities
are registered privately, so a user-chosen loadstring source name cannot hide
its frame. Field assignment still honors error-table metamethods and read-only
protection; errors inside the handler retain Redis's err_handler_def locations.
Rust callback failures and panics are preserved for mlua's boundary, while the
existing interruption controls continue to bypass user handlers.

Reference requests cover ordinary and shebang scripts, nested/tail calls,
helper argument errors, wrong types after writes, custom error tables, spoofed
source names, and errors caused by read-only error objects. Additional helper
cases verify native-function dump behavior and return counts. Native resource
failure/error-handling corner cases and SCRIPT KILL/BUSY still need broader
end-to-end coverage before network EVAL is complete.

Validation: 195 Rust tests pass (one opt-in probe ignored), including 370 native
request/result/cache-state cases and 294 helper cases. Existing callback-panic,
interruption and persistence-error tests remain green with the new error path.
Clippy with warnings denied, formatting and the PostgreSQL extension build pass.
Native reference capture and verification ran locally on macOS ARM64; no network
EVAL release or Linux performance-parity claim is made.

### Script cluster routing

The execution adapter now accepts the current cluster and ASKING state. It routes
declared keys before compilation, preserving client MOVED/ASK/CROSSSLOT/TRYAGAIN
replies and avoiding cache insertion for redirected requests. Declared keys must
share a slot even with allow-cross-slot-keys. Each dispatched Lua command also
passes the normal ownership/migration checks; redirects and unstable-slot errors
become Redis's script-specific errors rather than escaping as client redirects.

Flagged scripts track their initial declared slot or first accessed slot unless
allow-cross-slot-keys is set. Legacy scripts retain Redis's cross-slot allowance
between individual commands on locally owned slots. A multi-key command still
cannot span slots. Read-only rejection precedes inner routing, and importing
shards apply the original ASKING state to inner commands, including presence
checks for multi-key operations.

Four focused tests cover declared-key ordering/cache effects, script slot policy,
migrating source slots and importing targets. A separate generator launches two
disposable native Redis 8.2.11 cluster nodes, assigns all slots, establishes a
migration, captures 23 cases and stops both nodes. Rust compares those replies
against the in-memory topology/engine path. Only ephemeral redirect endpoint
ports are normalized; script error messages and results are compared exactly.
This is internal routing integration, not network EVAL exposure or native Redis
cluster-bus/election support. Cluster administration commands inside scripts and
further routing/command-option edge cases remain to be audited.

Validation: 200 Rust tests pass (one opt-in probe ignored), including all 23
native cluster-routing cases plus the existing 370 request and 294 helper cases.
Clippy with warnings denied, formatting and the PostgreSQL extension build pass.
The disposable cluster capture completed and both reference processes were
stopped. Verification remains macOS ARM64; network EVAL and Linux benchmarks
remain pending.

### Network EVAL and client integration

The server now exposes EVAL, EVALSHA, EVAL_RO and EVALSHA_RO. One lazy Lua VM
belongs to each server owner thread and is shared across client connections;
Lua handles remain outside engine snapshots and persistence workers. SCRIPT
FLUSH invalidates compiled functions without resetting the VM's random sequence.
Command discovery includes the four commands, their declared keys and native
fallback behavior for malformed key counts.

Standalone scripts and scripts inside EXEC use atomic persistence admission.
Successful commands before a Lua runtime error remain committed, matching Redis.
Rejected persistence admission restores data and returns MISCONF. Scripts and
transactions containing scripts are not silently retried: VM library state,
including random draws, is not rolled back with the database.

Real-client differential checks cover binary KEYS/ARGV, read-only restrictions,
error replies, Lua libraries, RESP3 conversion, shared source caches, redis-py's
register_script/NOSCRIPT recovery, SCRIPT FLUSH inside EXEC, and crash recovery
of script-written values. Cluster tests cover declared-key MOVED/CROSSSLOT,
inner nonlocal-key errors, ASK/TRYAGAIN, one-use ASKING and scripted transactions.

This is a bounded scripting subset. Each execution has a 10-million instruction
budget and five-second deadline, with a 16-MiB Lua VM memory cap. Native parser
and library calls are not preempted mid-call. SCRIPT KILL/DEBUG, native BUSY
servicing, Functions, ACL/replication scripting APIs, cluster mutations called
from Lua and full server-state flag semantics remain unfinished. An actual-only
infinite-loop test verifies interruption and recovery; it is not a claim of
native Redis long-running-script behavior.

Validation: 201 Rust tests pass (one ignored), Clippy with warnings denied,
formatting and the PostgreSQL extension build pass. The live suites pass 22,019
checks each with RESP2/direct persistence and RESP3/journal persistence. The
three-shard RESP3/journal suite also passes. Validation remains macOS ARM64;
no new Linux performance comparison or container build was performed.

### Shared cluster reads in Lua and EXEC

Read-only CLUSTER commands now use the same implementation for network requests,
Lua calls and EXEC: SHARDS, SLOTS, NODES, MYID, INFO, KEYSLOT, COUNTKEYSINSLOT and
GETKEYSINSLOT. Standalone Lua calls return Redis's cluster-disabled error. INFO
and NODES use RESP3 verbatim strings, including Lua's verbatim_string wrapper
when the script selects RESP3. RESP2 still receives bulk strings.

Slot/count parsing now follows native signed-integer validation and error order.
GETKEYSINSLOT accepts nonnegative signed 64-bit counts instead of rejecting counts
above 1,024; the existing bounded reply budget still applies. Cluster mutations
inside Lua and EXEC remain unsupported. The topology model still lacks native
Redis elections, cluster-bus communication and replica-state semantics.

The disposable native Redis cluster capture now contains 89 cases (66 additional
read-command cases), covering both Lua RESP modes, malformed/boundary slot/count
arguments, topology reply shapes, verbatim wrappers and populated/empty slots.
Deployment-specific topology IDs, ports and epochs are not asserted as equal.
Live cluster tests compare scripted reads to direct reads, exercise queued reads
and inspect the RESP3 verbatim frame tags. Standalone tests compare disabled
cluster errors against Redis.

Validation passes: 201 Rust tests (one ignored), Clippy with warnings denied,
formatting, the PostgreSQL extension build, 22,024 RESP3/journal checks including
crash recovery, and the three-shard RESP3/journal suite. These checks ran on
macOS ARM64; no new Linux performance comparison or container build was run.

### Lua logging and compatibility version fields

Lua now exposes redis.log, LOG_DEBUG/VERBOSE/NOTICE/WARNING, REDIS_VERSION and
REDIS_VERSION_NUM. The version constants identify the pinned 8.2.11 API target;
they do not certify full feature compatibility. Logging follows native argument
count/type errors, numeric level coercion, truncation of fractional levels,
string/number message coercion, skipped non-coercible values, argument-position
spacing, C-string termination and zero Lua return values. The API is a protected
C function, like the other Redis helpers.

Notice and warning messages are written as bytes to the embedding process's
stderr, reaching the PostgreSQL log in the integration deployment. Debug and
verbose messages are filtered at the default notice threshold. Output includes
an extension-specific severity prefix rather than a Redis process/timestamp
prefix. Write failures are non-fatal. Message assembly is bounded at 1 MiB;
CONFIG-based verbosity selection remains pending. Logging is an external side
effect and is not rolled back if subsequent script commands fail.

The native helper capture grows from 294 to 346 cases, including log errors,
coercion, return counts, constants and table protection. Live tests compare the
actual log message bytes in disposable Redis/PostgreSQL logs, including binary
content, filtered severities and NUL truncation.

Validation passes: 202 Rust tests (one ignored), Clippy with warnings denied,
formatting, the PostgreSQL extension build and 22,030 RESP3/journal checks with
crash recovery and actual log-file comparisons. This validation ran on macOS
ARM64; no new Linux performance comparison or container build was performed.

### Script kill eligibility and interruption state

A per-invocation controller now tracks idle, running, write-dirty and killed
states. The Lua host bridge marks a script write-dirty after command policy
validation and before routing/execution, using the native command write flag.
This intentionally includes no-op writes and commands that subsequently fail
with wrong-type or syntax errors. Policy-rejected commands do not dirty the
script. Kill requests and the first write use one atomic transition: an accepted
kill prevents any later write dispatch. Duplicate accepted kills remain OK;
idle and write-dirty states produce native NOTBUSY and UNKILLABLE replies.

Interpreter polling observes kill state separately from server shutdown and
resource limits. Kills remain sticky across protected calls and coroutines.
Invocation completion atomically closes the kill-versus-successful-return race;
unwind cleanup clears running state and nested runs cannot reset it. The
controller contains no Lua handles or engine references.

A disposable native Redis capture supplies 16 kill-eligibility cases, using
finite scripts and a short busy threshold. Cases cover reads, no-op writes,
wrong-type and malformed writes, unknown/wrong-arity commands and read-only
policy. Rust tests additionally exercise concurrent kill/write and kill/finish
races, protected loops, suppression of post-kill writes and unwind recovery.

This is internal lifecycle integration, not externally callable SCRIPT KILL.
Network busy-mode servicing, native busy timing, final killed-script error
context, function-versus-eval kill distinctions and replication-source rules
remain pending. The server still applies its documented hard instruction/time
bounds. The next stage must service only permitted control traffic while Lua
runs, without re-entering the borrowed engine or permitting other data commands
between script writes; it must preserve blocked clients, pending replies and
connection protocol state. Full long-running-script compatibility is unproven.

Validation passes: 207 Rust tests (one ignored), all 16 native eligibility cases,
Clippy with warnings denied, formatting, the PostgreSQL extension build and
22,030 RESP3/journal regression checks with crash recovery. Testing was on
macOS ARM64; there is no new Linux performance or container-build evidence.

### Busy-script command admission and buffered controls

An internal busy admission path validates command/subcommand arity before
applying native allow_busy metadata for the supported catalog. Ordinary data
commands are rejected before transaction queueing. Rejection marks an open
transaction dirty; rejected EXEC clears the queue and watches and returns the
native EXECABORT wording, including when no transaction was open. Permitted
controls still pass through ordinary handlers: SCRIPT KILL, HELLO and UNWATCH
must be queued inside MULTI rather than executed immediately.

The buffered processor preserves incomplete RESP/inline requests and already
encoded replies while connection protocol changes. It stops after QUIT, bounds
each batch at 64 requests, enforces the output budget and never gives data
commands to its permitted-control callback. A subsequent poll can resume an
unfinished pipeline without treating a partial frame as a protocol error.

The native reference now includes 46 requests in 10 busy-script sequences,
covering argument-validation precedence, MULTI/DISCARD/WATCH/UNWATCH, EXEC
rejection, RESET, invalid HELLO requests and queued SCRIPT KILL/HELLO. Additional
buffer tests cover RESP3 negotiation, reset to RESP2, fragmented frames, batch
limits and post-QUIT requests.

This code is not yet connected to the live polling loop. SCRIPT KILL remains
unadvertised and the existing hard execution bounds remain in effect. Busy
control servicing must still be wired to interpreter polling with safe handling
of borrowed engine state, WATCH, blocked clients and accepted connections.
These tests do not establish end-to-end long-running-script compatibility.

Validation passes: 210 Rust tests (one ignored), Clippy with warnings denied,
formatting and the PostgreSQL extension build. The disposable native captures
also pass. No live PostgreSQL network suite was rerun for this internal-only
admission path. Validation remains macOS ARM64, with no new performance claim.

### Cooperative interpreter service bridge

Interpreter polling can now invoke a scheduled host service after a busy
threshold, at a bounded repeat interval. Each invocation resets the threshold;
missed intervals do not accumulate work. The callback must not enter Lua or keep
references into Lua's stack. Its network adapter remains responsible for bounded
per-poll work and permitted-command admission.

The C callback boundary catches service I/O failures and Rust panics and stores
them in the active poll context. Lua is interrupted only after that callback
returns. The hook is removed before an I/O error is returned or a Rust panic is
resumed, preventing Rust unwinding through Lua C frames. A sticky interruption
cannot call the service again or replace the original failure. Shutdown and
existing execution bounds are checked before servicing and again afterward.

Watchdog-protected subprocess probes exercise accepted kills, service errors,
service panics, shutdown and normal continuation through protected Lua loops and
coroutines. They also verify reuse of the same VM and invocation controller.
Engine-level tests verify rollback on Rust panic, admission of prior successful
writes on ordinary service error, and rejection of kills after a write. Scheduler
tests cover the busy threshold, repeat interval and per-invocation reset.

The live session still supplies no service callback. Wiring the connection loop,
WATCH handling and lifecycle replies is still required before SCRIPT KILL/BUSY
can be advertised. Hard execution limits remain active; this increment does not
claim native long-running-script compatibility.

An additional watchdog case verifies that a service I/O failure following an
accepted kill is propagated rather than masked by the killed state. Validation
passes: 215 Rust tests (one ignored), formatting and the PostgreSQL extension
build. The live RESP3/journal regression run passed 22,030 checks with service
callbacks disabled; enabled callbacks are covered by the watchdog and engine
unit tests, not yet by a live socket-service test. Verification is macOS ARM64,
with no new Linux performance or container-build evidence.
Clippy also passes with warnings denied after the failure-precedence fix.

### Servicing controls against the active script engine

The execution adapter now supports an engine-aware service callback. Lua command
dispatch and service callbacks borrow the same staged engine through checked
borrows; the command borrow ends before Lua reply conversion or polling. Service
work does not clone stale data or open a second checkpoint. Scripts inside EXEC
continue using the enclosing transaction's checkpoint and persistence admission.
Supplying two competing service callbacks is rejected.

Transaction control/queue preparation is separated from EXEC admission and no
longer requires borrowing the persistence sink or Lua session. Busy control
handlers reuse it for WATCH, MULTI, DISCARD and queueing, while HELLO/RESET/QUIT
and SCRIPT KILL use their connection/controller state. The serviced session API
passes the active engine, kill controller and script clock to this handler.
Ordinary commands outside transactions still avoid a clock read in the
transaction-dispatch fast path.

Two additional native Redis captures verify WATCH registered during a busy
script: writes preceding WATCH do not invalidate it, but subsequent writes do.
Session/buffer integration tests compare the resulting EXEC replies to those
captures, exercise accepted and queued kills while the owner session remains
borrowed, and verify one outer EXEC admission with correct rejection rollback.

The socket loop still invokes the ordinary session API with no service callback.
These are enabled-service integration tests within the Rust server/engine, not
live TCP BUSY/SCRIPT KILL support. The polling loop, connection ownership and
external killed-script reply formatting remain to be wired and verified before
removing the existing hard execution limits or advertising SCRIPT KILL.

Validation passes: 218 Rust tests (one ignored), the native kill/busy/WATCH
captures, Clippy with warnings denied, formatting, the PostgreSQL extension
build, 22,030 live RESP3/journal checks with crash recovery, and the three-shard
RESP3/journal suite. Validation remains macOS ARM64; no new Linux performance
comparison or container build was run.

## Live TCP script controls (2026-11-11)

This supersedes the internal-only status above. Network EVAL/EVALSHA and their
read-only variants now service other connections after a five-second busy
threshold, including scripts inside EXEC. New connections are accepted; supported
control commands remain available while ordinary data commands receive BUSY.
SCRIPT KILL is advertised and returns OK before a write attempt, UNKILLABLE after
an admitted write attempt, and NOTBUSY when idle. Queued kills obey MULTI/DISCARD
semantics. Fragmented requests, pipelined RESET/protocol changes and ASKING
consumption preserve connection state. Prior pending mutations are handed to the
persistence sink before entering EVAL/EXEC.

Serviced network executions no longer have a hard instruction/time cutoff.
Internal execution without servicing retains bounded limits. The Lua VM remains
capped at 16 MiB, and native parsing/library calls are not preempted mid-call.
Killed-script replies now include Redis's SHA/source/line suffix (see the later
error-location increment). Broader blocked
command coverage, fairness and replica kill semantics need further differential
coverage. SHUTDOWN NOSAVE remains unsupported despite being
named in Redis's standard BUSY text. SCRIPT DEBUG, Functions and the other
scripting gaps remain pending; Streams and Pub/Sub remain excluded.

Live verification passes 22,103 checks in each of RESP2/direct and RESP3/journal,
including TCP busy/kill, new connections, scripts inside EXEC, write refusal and
PostgreSQL crash recovery. The three-shard RESP3/journal suite also passes.
Validation is macOS ARM64; these checks do not establish Linux ARM64 performance
parity or full Redis compatibility.

## Blocked clients across busy scripts (2026-11-11)

Live differential tests found and fixed a wake-up ordering mismatch. When a
script produced a list value but ran past a waiting BLPOP's deadline, Flaro
returned a timeout and left the value in the list. Redis instead delivered the
value after the script finished: command-produced ready keys are handled before
the next blocked-client timeout sweep. Ready collections now take precedence
over elapsed blocking deadlines in this path.

The regression compares an ordinary killed script, a killed script inside EXEC,
and an unkillable script that writes a list value. It verifies that waiting
connections receive no reply during busy execution, expired waits without ready
data return null afterward, available data reaches its waiter, and a pipelined
ECHO resumes in order. Both RESP2/direct and RESP3/journal pass 22,109 checks,
including persistence and crash recovery. All 219 Rust tests pass (one ignored),
as do Clippy, formatting and the PostgreSQL extension build. This increment was
verified on macOS ARM64; other blocking families and scheduling combinations
still need broader coverage.

## WATCH expiry during busy Lua (2026-11-11)

Busy control commands now observe current wall-clock time while the active Lua
script retains its frozen execution time. Registering WATCH during servicing
does not run hash-field expiration against the script's dataset. This preserves
values that the script must still see after their real-time deadline passes.

Four additional Redis 8.2.11 captures cover whole-key and hash-field expiry,
with and without a subsequent script write. They force lazy expiration before
EXEC to avoid depending on background expiry scheduling. They also expose a
native corner case: an observer registered after whole-key expiry ignores
overwrites while that same physical key remains present, until deletion and
recreation. Per-observer state now represents that behavior and belongs to the
transaction version snapshot, so rejected persistence admission restores it.
Only keys with expired-at-registration observers enter the extra refresh index;
ordinary commands do not scan all watched keys.

Rust tests cover the four captured outcomes, frozen Lua reads, observer state
rollback and deletion/recreation. Live TCP tests exercise the same cases through
the real busy timer in both protocol versions. Full compatibility remains
unfinished, including broader hash-field expiry scheduling and cluster routing
combinations.

Validation passes: 222 Rust tests (one ignored), 22,141 live checks each for
RESP2/direct and RESP3/journal, including PostgreSQL persistence and crash
recovery, Clippy with warnings denied, formatting and the extension build.
These checks ran on macOS ARM64 and do not establish Linux performance parity.

## Killed-script error locations (2026-11-11)

SCRIPT KILL errors now include the script SHA, source and line. The interpreter
records the last forced-unwind location so protected calls report the surviving
caller as Redis does. The host callback copies frame metadata without calling
Lua; all Lua stack inspection happens in C before entering that callback.
Private helpers are skipped by function identity during interruption, while
ordinary errors inside the error-fields helper retain their native location.
The service-failure and panic paths retain precedence over kill formatting.

Eight native error captures cover plain and multiline loops, nested functions,
pcall/xpcall, dynamically loaded code, coroutine.wrap, and source names containing
CR/LF/NUL. Reusing the same Lua session after each kill verifies location reset.
The live TCP controls now assert the complete killed error, including its SHA
and line, both directly and inside EXEC.

The capture also records a separate non-error result: Redis can return null when
coroutine.resume catches a child kill and the parent finishes before another
hook. This was a compatibility gap in the shared interruption flag and is
addressed by the subsequent coroutine increment below. It was not counted among
the eight matching error cases. Functions, SCRIPT DEBUG and the other previously
listed gaps remain open.

Validation passes: 223 Rust tests (one ignored), 22,141 live checks each for
RESP2/direct and RESP3/journal with exact TCP killed-error assertions and crash
recovery, the PostgreSQL extension build, Clippy and formatting. Validation ran
on macOS ARM64; no new Linux performance comparison was run.

## Coroutine SCRIPT KILL semantics (2026-11-11)

Serviced scripts now deliver SCRIPT KILL through per-thread Lua hooks. The
interrupted coroutine switches to a line hook, while its parent retains its
instruction-count hook. This matches Redis's captured outcomes when a parent
catches a child kill: it can return null, return the child's error object, read
data, or write data before its own hook runs. A parent that keeps looping is
still interrupted, as verified by the subprocess watchdog. Hard instruction
limits, shutdown cancellation and service failures retain VM-wide interruption.

The lifecycle tracks a write made after a pending kill, so another kill request
returns UNKILLABLE while the original request remains pending. Successful Lua
returns are preserved rather than replaced solely because a kill was accepted.
Post-kill writes still use the ordinary atomic persistence admission path: a
rejection returns MISCONF and rolls back the data. Live recovery checks confirm
that an admitted post-kill write survives PostgreSQL crash/restart.

All twelve captured kill outcomes now match (eight errors and four non-error
returns). Validation passes 225 Rust tests (one ignored), 22,153 live checks each
for RESP2/direct and RESP3/journal, the extension build, Clippy and formatting.
These are macOS ARM64 checks, not a new Linux performance comparison. Broader
scripting and Redis compatibility work remains open; Streams and Pub/Sub remain
excluded.

## Lua default-user ACL probing (2026-11-11)

`redis.acl_check_cmd()` now supports the current unrestricted default user.
It performs Redis Lua argument conversion, command/subcommand lookup and arity
validation, raises native errors through the existing C error boundary, and
returns a Lua boolean without executing or marking the probed command as a
write. EVAL_RO may therefore probe a write command successfully, and commands
forbidden inside scripts may still be checked for permission.

A separate generated catalog covers the standard Redis 8.2.11 command identities
and arities, including commands outside Flaro's executable subset. Sentinel-only
and experimental commands are excluded from that standard catalog. The native
capture includes 1,858 results covering the catalog, missing/extra arguments,
unknown names/subcommands, binary names, numeric conversion and invalid Lua
argument types. TCP checks also verify uncaught error locations and absence of
data changes under both EVAL and EVAL_RO.

This does not implement configurable users or ACL enforcement. The probe's
positive result describes permission for the unrestricted default user, not
command availability in the extension. Custom-user restrictions and dynamically
loaded module commands remain pending along with the broader compatibility work.

Validation passes: 226 Rust tests (one ignored), 22,174 live checks each for
RESP2/direct and RESP3/journal with PostgreSQL crash recovery, the extension build,
Clippy and formatting. These checks ran on macOS ARM64; no new Linux performance
comparison was run.

## Deprecated replication helper and inactive debugger helpers (2026-11-11)

`redis.replicate_commands()` now matches Redis 8.2's unconditional true-valued
no-op, including extra arguments and calls after a write. It does not change
persistence admission or replication settings. Normal execution also supports
`redis.debug()` with zero return values and `redis.breakpoint()` with one false
return value. Both ignore their arguments without invoking string conversion.
Interactive SCRIPT DEBUG sessions remain unimplemented.

The native helper capture grew from 346 to 442 cases, covering argument types,
exact return counts, C-function identity and read-only protection. Live EVAL and
EVAL_RO checks compare both protocols, while a write bracketed by
replicate_commands calls is checked through PostgreSQL crash recovery.

Validation passes: 226 Rust tests (one ignored), 22,184 live checks each for
RESP2/direct and RESP3/journal, the extension build, Clippy and formatting.
Twenty stopped disposable PGDATA directories were removed after checking that
no server PID file remained and pg_ctl reported them stopped; logs and result
files were retained. Validation remains macOS ARM64, with no new Linux benchmark.

## Function library input and registration foundation (2026-11-11)

Internal Function input parsing now covers FUNCTION LOAD options and library
metadata, including repeated REPLACE, quoted metadata, binary input, validation
order and source line preservation. Registration argument parsing supports both
positional and named arguments, descriptions and the five native function flags.
This is internal groundwork: FUNCTION and FCALL are not advertised or executable
through the extension yet.

The disposable Redis 8.2.11 reference capture contains 90 library-input cases and
58 registration cases. Tests compare exact wire errors and successful registration
names, binary descriptions and flags. The capture uses binary-safe RESP framing;
it does not stringify byte arguments. Valid library-input fixtures use simple
registration bodies, and the parser test does not claim to test Lua compilation.

Remaining Function work includes the restricted loading environment, atomic
library publication and replacement, PostgreSQL persistence and restart recovery,
FCALL/FCALL_RO execution, and the Function management commands. Streams and Pub/Sub
remain outside the requested compatibility scope.

Validation passes: 228 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. No new live PostgreSQL integration run
or Linux performance comparison was performed for this internal-only change.

## Staged Function loading (2026-11-11)

The internal loader now compiles libraries with Redis's `user_function` source
name and executes them in a frozen loading environment. That environment exposes
registration, logging and version information. It rejects ordinary runtime
globals and commands during loading. Registrations accumulate privately, reject
duplicate names and become unavailable for further registration after the load
finishes. Failed loads never return staged functions; successful loads retain
callbacks and a private path for installing the runtime API later.

The loader preserves raw Lua error objects through a protected C boundary and
uses the existing host interruption mechanism with a 500 ms loading deadline.
Reference captures add 24 loading cases, including compilation errors, missing
globals, read-only API tables, duplicate registration and an infinite loop. The
loader also runs the existing 58 registration captures, checks recovery after
failure, and rejects a retained registration closure invoked after loading.

This remains internal: atomic publication across libraries, replacement,
PostgreSQL persistence, FCALL execution and wire-level Function management remain
pending. No Function commands are advertised by this change.

Validation passes: 229 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. No new TCP/PostgreSQL integration or
Linux performance run was performed for this internal loader.

## Atomic Function registry (2026-11-11)

The internal owner-thread registry stages a replacement before changing the
active library. Metadata errors, compilation failures, empty libraries,
cross-library function collisions and rejected mutation admission preserve the
existing callbacks, source and Lua upvalues. Successful replacement removes the
old function names; deletion and clearing also wait for admission before changing
the registry. The admission hook is groundwork for persistence, not yet a live
PostgreSQL write path.

A stateful Redis 8.2.11 capture checks 26 operations, comparing replies, retained
library source, function names and counter state after replacement failures.
It established that function lookup and cross-library collision detection are
case-insensitive, while library names and registrations inside one library are
case-sensitive. The dispatch index normalizes names while library metadata keeps
both original spellings. Redis accepts `f` and `F` within one library, with the
dispatch winner depending on its hash iteration order; the internal registry
chooses the first spelling in byte order. An additional loader capture verifies
that these differently cased registrations are accepted.
Injected admission failures also verify that failed loads are not retried and
that deletion/clearing cannot remove the old library when admission fails.

Wire-level FUNCTION commands, FCALL execution and PostgreSQL library persistence
remain pending. The registry is not advertised as client-visible support.

Validation passes: 232 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. No new TCP/PostgreSQL recovery tests or
Linux performance comparison were run for this internal registry.

## Function source catalog recovery (2026-11-11)

The registry can now export a catalog containing library names and original
source bytes without Lua handles. That catalog is safe to pass between threads.
Internal recovery builds a fresh VM, validates each stored name against its source
metadata and loads every library before replacing the active registry. Duplicate
libraries, cross-library function collisions, malformed source, empty libraries
and mismatched stored names leave the existing callbacks and their state intact.

Successful recovery recompiles sources, resetting ephemeral Lua upvalues; it does
not serialize callback state. An empty catalog clears the registry. Tests cover
successful recovery after dropping the original VM, failure after partial
staging, preserved counters after failures and recovery after those failures.

This is an internal catalog operation. PostgreSQL tables and journal integration,
startup recovery wiring and Redis FUNCTION DUMP/RESTORE payload handling remain
pending, as do client-visible FUNCTION/FCALL commands.

Validation passes: 234 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. These are internal recovery tests;
they do not yet establish PostgreSQL crash recovery for Function libraries.

## Function dump binary interoperability (2026-11-11)

The internal registry can export Redis FUNCTION DUMP records with the native RDB
version-12 footer and CRC64. A corresponding bounded decoder accepts raw and LZF
library strings using the existing RDB reader. It rejects invalid checksums,
unsupported versions, non-function records, the pre-GA Function format and broken
string payloads. Compilation and registry publication remain separate steps.

Six native Redis 8.2.11 exchanges cover empty, short, multiple, compressed and
large library catalogs. Redis successfully restores independently encoded dumps;
the Rust encoder produces those same bytes, and the decoder reads native dumps
back into original source bytes. Eleven native malformed-payload captures verify
error replies, with additional truncated-input checks in Rust.

This implements the binary format, not the FUNCTION RESTORE command or its
APPEND/REPLACE/FLUSH policies. PostgreSQL persistence and live FUNCTION/FCALL
dispatch remain pending.

Validation passes: 235 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64, plus the native Redis dump exchanges.
No new PostgreSQL crash-recovery or Linux benchmark run was performed.

## Atomic Function restore policies (2026-11-11)

The internal registry now implements APPEND, REPLACE and FLUSH for native Function
dump payloads. It validates the checksum first, then decodes and compiles records
in sequence to preserve error precedence. Incoming libraries share the owner's VM
but remain outside its active catalog until all conflicts and mutation admission
succeed. Replacing multiple libraries can exchange their function names. Unchanged
libraries retain their existing callbacks and upvalues; rejected admission changes
neither the old catalog nor callback state.

Twenty-nine native Redis captures cover all policies, empty payloads, name
collisions, duplicate libraries within a dump, case-insensitive policy options,
argument errors, invalid policy versus checksum precedence and an early compiler
error followed by a bad record. When two existing libraries conflict, Redis may
report either name according to its dictionary order; the test accepts only those
two valid error replies and still checks that both old counters remain intact.
Restore disables the normal FUNCTION LOAD 500 ms timer, matching Redis's RDB path.

These operations still need PostgreSQL persistence admission and live command
dispatch. Client-visible FUNCTION/FCALL support remains pending.

Validation passes: 237 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64, plus the native restore-policy captures.
No new PostgreSQL crash-recovery or Linux performance run was performed.

## FCALL preparation (2026-11-11)

The internal registry now prepares FCALL and FCALL_RO invocations. Unlike EVAL,
function lookup precedes key-count parsing, and invalid counts use Redis's
`Bad number of keys provided` error. Preparation retains the registered callback
and original function name, divides binary arguments into keys and ordinary
arguments, rejects write-capable functions invoked through FCALL_RO, and checks
the no-cluster flag when cluster mode is selected.

The prepared invocation exposes read-only, allow-oom, allow-stale and cross-slot
flags for the execution adapter. Functions do not inherit EVAL's legacy cross-slot
permission. Two hundred twenty native Redis 8.2.11 captures cover arity, missing
functions, mixed-case names, embedded NUL bytes, strict key-count parsing and
read-only rejection. Successful cases call the registered callback with separate
key/argument tables and compare its binary response with Redis. Local checks cover
flag propagation and no-cluster rejection.

These tests do not yet exercise redis.call inside FCALL. Host command dispatch,
cluster key routing, write admission, busy handling and the client-facing commands
remain to be connected, along with PostgreSQL Function persistence.

Validation passes: 238 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64, plus 220 native FCALL captures. No new
live PostgreSQL Function execution or Linux benchmark run was performed.

## Function runtime command bridge (2026-11-11)

Registered callbacks now execute through the shared Lua command bridge and reply
conversion. Function VMs omit EVAL's KEYS/ARGV globals and deprecated debugger
helpers; each call receives separate mutable key and argument tables. Callback
environments switch from the restricted loading API to the frozen runtime API
only after successful staging. EVAL and Functions keep separate VMs.

Sixty-eight native Redis execution captures compare reads, writes, redis.pcall,
read-only write rejection, RESP selection, hashing, status replies, missing globals,
unknown commands, prohibited nested EVAL, and Lua error locations. They also verify
that a normal Lua error preserves writes performed earlier in the function. A
repeated-call test verifies RESP reset and replacement of scoped command handlers
after errors. The protected C runner now accepts callback parameters while retaining
the existing no-argument EVAL path.

This connects the internal Function runtime to host command dispatch. It does not
yet connect FCALL to the network scheduler, whole-invocation persistence admission,
cluster key routing or FUNCTION KILL. PostgreSQL library persistence is also pending.

Validation passes: 240 Rust tests (one ignored), Clippy, formatting, the PostgreSQL
extension build and 22,184 live checks each for RESP2/direct and RESP3/journal,
including PostgreSQL crash recovery. The live suites verify existing behavior
after the shared-runner change; Function execution itself is covered by the 68
internal native-reference cases. Validation remains macOS ARM64, without a new
Linux performance comparison.

## Function mutation admission (2026-11-11)

The standalone internal Function adapter now uses the same engine checkpoint and
admission routine as EVAL. Each invocation submits final key values once, even
when the callback writes a key repeatedly. Admission rejection restores cache
contents without replaying Lua. Callback upvalues remain advanced, so a later
explicit invocation observes the next counter value rather than an implicit retry.
Ordinary Lua errors still commit prior writes when admission succeeds.

Functions executing inside an existing engine transaction share its checkpoint
and admission callback. Tests verify both acceptance and rejection of that outer
transaction, coalesced mutations, restored original values, retained writes after
Lua errors, and read-only calls that require no mutation submission. Metadata and
TIME commands use the existing script host dispatcher.

This is cache-mutation admission only. Function library catalog persistence,
cluster routing, scheduler integration, FUNCTION KILL and client-visible dispatch
remain pending.

Validation passes: 243 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. No additional live PostgreSQL or Linux
benchmark run was performed for this adapter change.

## Function cluster routing (2026-11-11)

The internal Function execution adapter now routes declared keys before invoking
Lua and checks commands issued inside callbacks through the existing cluster
routing layer. Functions default to one slot, while allow-cross-slot-keys permits
access to multiple locally owned slots. It does not permit access to remote keys
or bypass the same-slot requirement for declared keys and multi-key commands.
The no-cluster flag is checked before execution. Cluster metadata commands inside
callbacks use the existing read-command dispatcher.

Eighty-seven new cases captured from two native Redis 8.2.11 cluster nodes cover
local and remote keys, CROSSSLOT, MOVED/ASK redirects, migration/import states,
ASKING, undeclared keys during migration, read-only failures, and cluster metadata
calls under both Lua RESP modes. Their exact replies match the internal Function
adapter. The original EVAL cluster captures remain in the suite.

Validation passes: 244 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. These routing tests do not yet expose
FCALL over TCP. Scheduler integration, Function library persistence and FUNCTION
KILL remain pending; no new Linux benchmark was run.

## Serviced Function execution (2026-11-11)

The internal Function adapter can now run cooperative service callbacks at Lua
polling boundaries. Commands and service callbacks borrow the same staged engine
without overlapping mutable references. The adapter rejects simultaneous nested
service registrations and uses the existing Function routing and read-only checks.

Tests verify that service callbacks see staged Function writes while persistence
admission remains deferred, including when a Function runs inside an outer
transaction. Acceptance and rejection each submit one coalesced batch. Additional
tests inject a service I/O error and a panic, then reuse the VM: an I/O error
preserves earlier writes when subsequent admission succeeds, while unwinding rolls
back the engine checkpoint.
Neither path replays the callback or leaves polling/lifecycle state stuck. Lua
upvalues are intentionally not rolled back with cache data.

This adds the scheduler-facing execution path, not its TCP integration. Network
busy admission, FUNCTION KILL, library persistence and client-visible Function
commands remain pending.

Validation passes: 247 Rust tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. No new TCP Function execution or Linux
performance run was performed for this internal service path.

## Function kill lifecycle (2026-11-11)

The shared lifecycle controller now records whether the active invocation is EVAL
or a registered Function in the same atomic state as its write/kill status.
FUNCTION KILL rejects an active EVAL, SCRIPT KILL rejects an active Function, and
both preserve Redis's UNKILLABLE precedence once a write command was attempted.
Idle replies remain NOTBUSY. Surviving coroutine parents can still write after a
child receives a kill, after which the invocation becomes unkillable.

Native Redis 8.2.11 captures verify eight command/type/write combinations, sixteen
Function write-attempt eligibility cases and six killed coroutine/error outcomes.
Redis still uses `Script killed by user with SCRIPT KILL...` in the Lua error for
a Function killed by FUNCTION KILL; the implementation preserves that native text.
The tests also verify data written by a surviving parent and lifecycle reset
between invocations.

This implements the controller and runtime behavior. FUNCTION KILL still needs
the Function network handler and busy-command dispatcher; client-visible Function
commands and PostgreSQL library persistence remain pending.

Validation passes: 250 Rust tests (one ignored), Clippy, formatting, the PostgreSQL
extension build and 22,184 live RESP3/journal regression checks including existing
SCRIPT KILL behavior and crash recovery. Function kill outcomes themselves use the
native-reference core tests; TCP Function commands are not yet enabled. Validation
remains macOS ARM64, without a new Linux performance comparison.

## Function catalog storage and startup recovery (2026-11-11)

The PostgreSQL worker now creates a private, WAL-logged
`cache_store.function_libraries` table in both direct and journal modes. A binary
catalog channel separates the network thread's Lua registry from PostgreSQL SPI.
The worker's save handler uses synchronous commit and acknowledges only after the
transaction finishes. A missing acknowledgement poisons the writer, preventing
later writes from treating an uncertain commit as a known failure.

Startup reads the optional catalog and restores its libraries before opening the
client listener. Invalid catalogs fail startup; an empty catalog preserves lazy
Function VM initialization. The initial live tests caught an empty-result SPI
error; the read now uses a scalar subquery that returns SQL NULL for no catalog.

Validation: 253 core tests pass (one ignored), Clippy, formatting and extension
build pass. Disposable PostgreSQL tests pass in both direct and journal modes,
checking logged storage, absence of public table privileges, crash recovery,
corrupt-catalog listener rejection and successful startup after repair.

These integration tests seed catalog rows through SQL. They do not yet verify
client-issued FUNCTION LOAD commits: Function management, FCALL, busy controls
and transactional catalog admission still require network integration. An
uncertain catalog commit must also stop serving and reload before that integration
can be exposed safely. All validation here is macOS ARM64; no new Linux benchmark
was run. Streams and Pub/Sub remain outside the requested compatibility scope.

## Function management admission (2026-11-11)

The owner-thread registry now has a common management dispatcher for LOAD,
DELETE, FLUSH, RESTORE and DUMP. Every successful mutation admits a serialized
copy of the complete prospective catalog before publishing it. This includes
untouched libraries, replacements and the empty catalog after a flush. Rejected
admission preserves the previous sources and callbacks; it does not rerun the
library initializer. DUMP does not invoke persistence admission.

The session adapter connects this admission to the PostgreSQL catalog channel.
A disconnected writer before admission returns MISCONF while preserving the
live catalog. A missing acknowledgement after admission requests server shutdown
and rejects subsequent management reads as well as writes, because the stored
catalog may already have changed. This is an internal adapter: the network
dispatcher still needs to close the active connection immediately on this path,
and FCALL must observe the same fatal state before its TCP integration is enabled.

Native Redis 8.2.11 captures verify 94 management requests, including exact error
text, binary/NUL arguments, option validation, dump bytes and the function's
availability after each command. Additional tests check rejected and accepted
complete-catalog admission, recovery of every admitted snapshot, lost
acknowledgements and refusal to return a potentially stale catalog.

Validation passes: 256 core tests (one ignored), Clippy, formatting and the
PostgreSQL extension build. Tests are on macOS ARM64. Function network dispatch,
LIST/STATS/HELP, transactional catalog admission and client-issued persistence
integration tests remain pending; this change does not advertise TCP Function
support or claim a new performance result.

## Function library discovery (2026-11-11)

The registry management dispatcher now implements FUNCTION LIST, including
LIBRARYNAME's case-insensitive byte glob matching and WITHCODE. Replies retain
library and function names, binary or absent descriptions, all five registration
flags and the original library source. RESP3 uses maps and flag sets; RESP2 uses
the corresponding array forms. Discovery never requests persistence admission.

Native Redis 8.2.11 captures cover 312 replies across both protocols: empty and
populated catalogs, binary descriptions, numeric description coercion, every
registration flag, case-insensitive patterns, escaped characters, bracket ranges,
NUL handling, missing options and duplicate options. Each reply is compared byte
for byte. The fixtures use at most one library/function per catalog so randomized
Redis dictionary iteration cannot create spurious ordering differences.

All 257 core tests pass (one ignored), along with Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. These are registry-level tests, not a claim
of client-facing FUNCTION LIST availability: the Function TCP dispatcher and
transactional persistence integration remain pending, as do STATS/HELP and busy
Function controls. Streams and Pub/Sub remain excluded.

## Function session execution (2026-11-11)

The shared client session now routes FCALL and FCALL_RO to its registered Function
runtime, using the same engine admission, cluster context, cancellation limits
and busy-service callback plumbing as EVAL. EVAL's lazy runtime and the Function
registry remain separate. Function calls reject an uncertain catalog before
looking up or executing a callback.

Single-command and EXEC persistence-retry guards now classify Function calls as
non-replayable invocations alongside EVAL. A rejected data batch may roll back
keys but cannot roll back Lua upvalues, so an invocation must return the rejection
instead of being invisibly retried.

Session tests verify one admission for coalesced writes, unchanged keys after
rejection, callback counters advancing exactly once per explicit invocation,
read-only enforcement, mixed EVAL/Function execution, lazy initialization and
catalog uncertainty. A service test kills a running Function through FUNCTION
control, rejects SCRIPT KILL for that invocation, and then reuses both runtimes.

The full core suite passes 260 tests (one ignored). This integrates the session
execution boundary; TCP Function dispatch, busy network handling, command
advertisement and transactional catalog persistence remain pending.

Clippy, formatting and the PostgreSQL extension build pass. The five session
tests were also rerun after adding the uncertain-catalog execution assertion.
All 22,184 live RESP3/journal regression checks pass, including the existing EVAL
controls and PostgreSQL crash recovery. This verifies existing TCP behavior after
the shared execution change, not TCP Function support. Validation is macOS ARM64;
no new Linux performance comparison was run.

## Function-aware busy responses (2026-11-11)

The lifecycle controller supplies the busy response for the active invocation.
Socket servicing carries that response into command admission and EXECABORT:
EVAL names SCRIPT KILL, while a Function names FUNCTION KILL. Allowed controls,
transaction queueing, protocol changes and completion bookkeeping continue
through the existing handlers. The control executor now has a FUNCTION KILL
branch that invokes the Function-specific lifecycle operation.

A session-driven test exercises PING/MULTI/PING/EXEC during both kinds of
invocation, checks every encoded reply and transaction cleanup, then cancels the
invocation through the control executor. The complete core suite passes 261
tests (one ignored); Clippy, formatting and the extension build also pass.

FUNCTION KILL's command-catalog admission is still pending. The test deliberately
calls its executor after testing busy admission separately; it does not claim
that FUNCTION KILL is reachable over TCP. Function command advertisement,
transactional catalog persistence and the remaining network integration are
still required before client-facing Function support is complete.

All 22,184 live RESP3/journal regression checks pass after the socket change,
including EVAL busy controls and PostgreSQL crash recovery. Function busy behavior
is covered at the session/control layer; live TCP Function tests remain pending.
These checks ran on macOS ARM64, without a new Linux performance benchmark.

## Transactional Function catalog checkpoint (2026-11-11)

The Function registry now provides a scoped catalog transaction. Management
commands operate on the staged catalog, and Function calls within the scope see
those changes immediately. Commit supplies one final serialized catalog (or None
when no catalog command mutated it) to the caller's admission function.

Dropping the scope, rejecting admission or unwinding a panic restores the previous
library map and function ownership index. The checkpoint retains original Lua
callback handles instead of recompiling library sources, preserving upvalues and
avoiding initializer replay. Function execution itself is not undone: counters in
surviving callbacks keep their changes, consistent with the existing no-replay
rule. Engine data rollback remains the responsibility of the EXEC coordinator.

Tests cover replacement, deletion, flush, restore, calls against staged libraries,
rejected final admission, successful final admission, failed commands without
catalog changes, and panic cleanup. They distinguish a recompiled counter from
the original retained callback after rollback.

Validation passes: 263 core tests (one ignored), Clippy, formatting and the
PostgreSQL extension build on macOS ARM64. The checkpoint is not yet connected to
EXEC: catalog and key/value batches still need a shared atomic persistence path.
No new TCP Function support or Linux benchmark is claimed by this internal change.

## Combined data/catalog storage transaction (2026-11-11)

The PostgreSQL storage API now accepts an optional Function catalog alongside an
ordered PendingWrites batch. Direct storage updates data, its sequence checkpoint
and the catalog within the same transaction. Journal storage updates the catalog
only in the transaction whose data append succeeds; a capacity retry never writes
the catalog separately. Catalog-only writes use a synchronous transaction without
advancing the data sequence. Existing data-only callers pass no catalog.

The catalog SQL helper now runs inside its caller's transaction. It does not open
an independent nested transaction or acknowledge a commit; acknowledgement remains
the worker's responsibility after the enclosing transaction returns.

This provides the storage primitive, not the ordered EXEC handoff. The coordinator
must still fence earlier queued writes, submit its data and catalog together and
stop serving if commit acknowledgement is uncertain. Combined client-issued EXEC
crash/failure tests remain pending until that path is connected.

Validation passes: extension Clippy and build with journal support, default-feature
compilation, formatting, and 22,184 live checks each in RESP2/direct and
RESP3/journal modes, including PostgreSQL crash recovery. The live suites exercise
the existing data-only callers of the revised storage API; they do not yet prove
combined catalog/data EXEC recovery. Validation remains macOS ARM64.

## Ordered combined-commit handoff (2026-11-11)

The persistence sink can now reserve a data batch for a synchronous Function
catalog commit after its existing barrier has captured and committed earlier
writes. The combined batch travels in the catalog request, outside the ordinary
coalescing queue. Its reservation remains held through database commit, and the
sink advances its accepted sequence only after acknowledgement. A rejected
handoff releases the reservation without advancing the sequence.

The PostgreSQL worker checks that a combined batch immediately follows the
committed sequence, invokes the combined storage transaction, publishes the new
committed sequence, releases its reservation and then acknowledges. Catalog-only
requests do not consume a data sequence. Both the normal worker loop and shutdown
drain service this request type.

Tests cover FIFO and coalescing queues, refusal before the earlier-write barrier,
batch order and payload identity, reservation lifetime, disconnected writers,
memory-limit rejection, sequence exhaustion and catalog-only commits. The full
core suite passed 265 tests (one ignored); all three handoff tests passed again
after adding the limit/exhaustion case. Core and extension Clippy, formatting and
the journal-enabled extension build pass on macOS ARM64.

The EXEC coordinator still must invoke the barrier on the pre-transaction engine,
connect its catalog checkpoint to this handoff and stop serving on uncertain
acknowledgement. No combined client-issued transaction has been crash-tested yet;
Function TCP advertisement and end-to-end compatibility remain incomplete.

## Session catalog transaction scope (2026-11-11)

The session now exposes a scoped catalog transaction while retaining its existing
EVAL/Function execution and busy-service paths. Library management inside the
scope stages changes without sending catalog saves. Commit passes the final
catalog and writer to the coordinator's admission callback; rejection or panic
restores the original callback handles and clears staging state. Successful
commit retains the staged catalog. A lost acknowledgement poisons the writer and
requests server shutdown on scope exit.

Nested catalog transactions and startup-style VM replacement during a transaction
are rejected. Tests exercise staged replacement and calls, mixed EVAL/Function
execution, unchanged callback counters after rollback, deferred persistence,
uncertain acknowledgement, panic cleanup and reuse of the session afterward.

The full core suite passed 268 tests (one ignored) before adding the dedicated
panic-cleanup test. The server EXEC loop is not connected yet. In particular,
engine admission currently skips batches with no changed keys; catalog-only EXEC
needs an explicit final admission path before the coordinator can safely use this
scope. TCP Function support and combined transaction crash tests remain pending.

All three session-transaction tests pass after adding panic cleanup, along with
Clippy, formatting and the journal-enabled PostgreSQL extension build. Validation
is macOS ARM64; no new live Function or Linux performance result is claimed.

## Final admission for catalog-only transactions (2026-11-11)

The engine now offers an explicit final-admission transaction mode. It invokes
the coordinator once even when no keys changed, allowing a Function catalog-only
transaction to make its commit decision. Existing callers retain the ordinary
mode, which does not submit empty/read-only transactions. Both modes share the
same key coalescing, readiness ordering and rollback implementation.

A composed engine/session test exercises accepted and rejected catalog-only and
mixed catalog/data transactions. It verifies one final admission, the final value
after repeated writes, Function visibility, and SCRIPT LOAD cache rollback. This
tests the actual session checkpoint together with the engine checkpoint, rather
than treating the two rollback mechanisms independently.

All 270 core tests pass (one ignored). The server EXEC coordinator still needs
to select and connect this mode to the ordered combined-commit handoff. This is
not yet a client-visible Function transaction or a PostgreSQL crash-recovery test.

Clippy, formatting and the journal-enabled extension build also pass on macOS
ARM64. No additional live or Linux performance result is claimed for this step.

## Function-aware EXEC coordinator (2026-11-11)

EXEC now uses the session catalog scope for queued FUNCTION commands and routes
FCALL/FCALL_RO through the normal serviced invocation path. Before staging a
persistent catalog transaction it waits for earlier accepted data writes. Final
admission sends catalog changes and the coalesced key batch through the ordered
combined-commit handoff; catalog-only changes still reach admission. Transactions
without catalog changes retain the ordinary write-behind data path.

Admission rejection restores keys, libraries and staged connection state. Catalog
transactions are never invisibly retried. Uncertain acknowledgement requests
shutdown; the client loop aborts that connection before encoding a result and the
server stops processing remaining ready clients. Busy servicing executes against
the already-borrowed session to avoid re-entering its RefCell during EXEC.

Coordinator tests inject queues independently of command advertisement. They
verify catalog-only and mixed commits, the earlier-write barrier, combined payload
and sequence, recovered library execution, connection metadata, disconnected and
uncertain writers, reservation cleanup and oversized-batch rejection. All 273
core tests pass (one ignored); Clippy, formatting and the extension build pass.

The client command catalog and ordinary FUNCTION/FCALL dispatch are still pending,
including cluster key metadata and the remaining Function control commands.
These tests use a simulated database worker; combined PostgreSQL crash tests must
follow TCP integration before end-to-end Function compatibility can be claimed.

The live RESP3/journal suite passes all 22,184 existing differential/contract,
transaction, scripting and PostgreSQL recovery checks after the coordinator
change. This validates existing advertised commands; Function TCP tests remain
pending. All checks ran on macOS ARM64, without a new Linux performance result.

## Client-visible Function subset and atomic PostgreSQL recovery (2026-11-11)

FUNCTION LOAD/DELETE/FLUSH/DUMP/RESTORE/LIST/KILL and FCALL/FCALL_RO are now wired
to ordinary client dispatch and the command catalog. Generated metadata includes
Redis flags, categories, documentation and key specifications. FCALL key discovery
and fallback key flags now participate in COMMAND GETKEYS/GETKEYSANDFLAGS and
cluster routing. FUNCTION subcommand arity validation also applies during MULTI
queueing and busy admission. FUNCTION STATS and HELP remain pending.

Ordinary library mutations wait for earlier data writes and acknowledge after
their catalog commit. FCALL uses serviced execution, and FUNCTION KILL is now
reachable through the busy-command gate. An uncertain catalog acknowledgement
closes the active connection and stops further serving until worker recovery.

Live tests pass in RESP2/direct and RESP3/journal modes, each checking 250 captured
native Redis management/discovery responses. They then exercise standalone LOAD,
combined LOAD/FCALL EXEC, catalog-only FLUSH EXEC, RESTORE and DELETE across
immediate PostgreSQL restarts. They verify both saved libraries and key values,
earlier-write ordering, live FUNCTION KILL and the SCRIPT KILL mismatch reply.

A temporary PostgreSQL check constraint deliberately rejects the catalog UPSERT
after the combined data update/append. Both modes close the connection without a
successful EXEC reply, recover the prior libraries and keys, and retain that state
after another database crash. PostgreSQL logs confirm the injected constraint
caused the failure. Startup rejection and repair of a corrupt stored catalog also
pass. These are now real database recovery checks, not simulated worker results.

All 274 core tests pass (one ignored), along with Clippy, formatting and the
extension build. Live cluster Function testing, STATS/HELP and other outstanding
Redis compatibility work remain; Streams and Pub/Sub remain excluded. Validation
is macOS ARM64, without a new Linux performance comparison.

The full live RESP3/journal regression suite also passes 22,236 checks with the
expanded command catalog, covering existing commands, scripting, transactions
and PostgreSQL recovery after Function commands were enabled.

## FUNCTION HELP, including Lua callers (2026-11-11)

FUNCTION HELP is now advertised and returns the Redis 8.2.11 reference help text,
generated from the same pinned source as command metadata. It preserves native
status-string array replies, case handling and arity errors. The reference text
mentions STATS, which remains an implementation gap rather than being removed
from the help response.

Unlike the other management commands, Redis permits HELP inside Lua. The shared
Lua dispatch path now serves it without re-entering the Function registry or
requesting persistence admission. Native captures verify EVAL, EVAL_RO, FCALL and
FCALL_RO return the same help response. Unit tests check both wire encodings.

All 275 core tests pass (one ignored), plus Clippy, formatting and the extension
build. Live RESP2/direct and RESP3/journal tests each pass 260 native Function wire
checks, along with HELP queueing, invalid-arity EXEC abort, busy rejection, Function
cancellation and the existing atomic recovery/failure scenarios. Validation is
macOS ARM64; STATS, live cluster Function checks and wider Redis compatibility
remain pending. Streams and Pub/Sub remain outside scope.

### FUNCTION STATS (2026-12-02)

Implemented idle and running Function statistics, including RESP2 arrays and RESP3
maps, canonical registered names, original binary command arguments, elapsed
milliseconds, and library/function counts. Counts include case-distinct registered
functions and are maintained across replacement, restore, flush and transaction
rollback. Command metadata exposes Redis's NOSCRIPT and ALLOW_BUSY flags.

Busy clients read a separate snapshot without borrowing the active Lua runtime.
The snapshot is allocated only when a long-running Function first services other
clients and is cleared on normal return or unwinding. EVAL reports its SCRIPT
KILL BUSY error; MULTI queues STATS through the existing transaction machinery.

Validation: native Redis 8.2.11 fixtures cover idle results and invalid arity;
live RESP2/direct and RESP3/journal suites each passed 266 native wire checks,
active name/argument/duration checks, busy transaction queueing, cancellation,
combined catalog/data recovery and forced database rollback. Core tests also
exercise observation cleanup during unwinding and EVAL rejection. No new Linux
ARM64 performance comparison was run for this change. Full Redis compatibility
remains incomplete; Streams and Pub/Sub remain outside the requested scope.

### Live Function cluster validation and STABLE cancellation (2026-12-02)

Added `scripts/function_cluster_integration.py`: two disposable PostgreSQL shards
replay all 87 native Redis 8.2.11 Function cluster fixtures over TCP. Both
RESP2/direct and RESP3/journal profiles pass. Additional checks cover redis-py
FCALL/FCALL_RO routing, pipelines, same-slot EXEC, node-local catalog deployment,
and crash recovery of data, libraries and canceled migration markers.

The run exposed a cluster compatibility gap: SETSLOT STABLE rejected active
migration markers. It now clears local importing/migrating markers durably without
changing ownership or rolling back moved keys. Pending key-transfer recovery
records still prevent slot-state changes with TRYAGAIN. The existing three-shard
resharding/crash suites pass in both profiles; the direct suite explicitly checks
this guard before and after a source crash. Fixed its existing GEOHASH assertion
to account for redis-py's RESP2 string decoding versus RESP3 bytes.

Validation: 277 core tests passed, one ignored; Clippy, formatting, extension build
and whitespace checks pass. No Linux ARM64 performance comparison was run.

`FLUSHDB`/`FLUSHALL` remain unimplemented and are explicit next compatibility work.
The new fixture harness uses KEYS/DEL only to reset its isolated test datasets;
this does not count as support for flush commands. Redis cluster-bus/elections,
replication, ACLs and other previously documented gaps remain. Streams and Pub/Sub
are excluded by request.

### FLUSHDB and FLUSHALL (2026-12-02)

Implemented both commands for the supported database 0, with default/SYNC/ASYNC
modes and Redis option parsing, including case and C-string option handling.
Flushes delete all physically resident entries through one atomic write-behind
admission. Rejected admission restores data, key/expiry indexes and WATCH state;
EXEC rollback is covered. Existing keys invalidate watches, absent keys do not.
Function libraries and cached scripts survive. Lua calls work and read-only Lua
execution rejects these write commands. ASYNC reclaims detached values through the
existing worker after admission/transaction commit.

Each standalone live profile passed 276 comparisons with native Redis 8.2.11:
RESP2/direct and RESP3/journal. Cases cover all five data types, WATCH, EXEC,
Lua, option errors, preservation of libraries/scripts and crash recovery after
committed flushing followed by new writes. Cluster flushes are node-local and
refuse to discard a pending key-transfer record; the guard covers direct commands,
Lua dispatch and the EXEC precheck. The three-shard journal regression passed
with direct/Lua guard checks before and after source restart.

Remaining limitations: only database 0 exists; ASYNC's value reclamation is off
thread, but tombstone preparation remains O(N), with the existing atomic batch
size/backlog limits. SYNC does not turn write-behind into synchronous durability.
A dedicated database-clear persistence record and constant-time detachment remain
performance work. Streams and Pub/Sub are still excluded, and full compatibility
and Redis-level performance are not established.

Final validation for this change: 278 core tests passed, one ignored; Clippy,
formatting, extension build and whitespace checks passed. The direct cluster
regression additionally verified that a raw FLUSHDB clears only its serving node
and redis-py FLUSHALL clears all primaries. No Linux ARM64 benchmark was run.

### CLIENT REPLY ON/OFF/SKIP (2026-12-02)

Implemented connection-local reply control and command discovery/validation.
OFF suppresses replies while commands continue executing; ON restores replies and
acknowledges itself; SKIP suppresses its own reply and the next command's response.
RESET, blocked-command completion, suppressed errors and pipelined commands share
the connection state. Lua callers are rejected by native NOSCRIPT metadata.

EXEC preserves Redis's reply behavior: SKIP advances once after the outer EXEC,
not between its queued commands. Raw array headers and partially suppressed
transaction responses match native Redis, including ON within an otherwise
suppressed transaction. Reply state is staged with other connection metadata;
persistence admission failure does not publish speculative OFF/SKIP changes.
Protocol errors and optional I/O diagnostics also honor reply suppression.

Validation: 34 native Redis 8.2.11 raw-wire scenarios passed for each of RESP2/direct
and RESP3/journal, plus suppressed malformed-input checks. The latter compare the
absence of emitted bytes, not EOF timing (native Redis can defer close-after-reply
when no output was queued). Both profiles also passed 266 Function wire fixtures
and catalog/data recovery checks. The core suite passed 279 tests, one ignored,
including rejected/retried transaction admission; Clippy, formatting, extension
build and whitespace checks passed. No new Linux ARM64 performance benchmark was
run. Remaining ACL, multi-database, replication, cluster-bus and other documented
compatibility gaps remain; Streams and Pub/Sub stay excluded.

### Default-user AUTH compatibility (2026-12-02)

Implemented standalone AUTH for the current unrestricted default/nopass profile,
sharing username validation with HELLO AUTH. The username/password form accepts
the exact binary username `default`; passwords are unrestricted because that user
is nopass. Password-only AUTH returns Redis's no-password-configured error.
Unknown, case-distinct and NUL-suffixed usernames are rejected. Redis internal
connection authentication never grants privileges; there is no cluster-bus secret
or native internal connection protocol in this implementation.

AUTH is advertised with native arity and NOSCRIPT/ALLOW_BUSY metadata. Normal,
EXEC and busy-script paths use the same handler, and AUTH remains queued inside
MULTI even while a Function is running. Failure leaves the existing default-user
connection usable. Redis 8.2.11's addAuthErrReply behavior is preserved: the generic
credential error is omitted when earlier output is pending, including EXEC's
array header. Tests compare raw bytes for this version-specific behavior.

Validation: each of RESP2/direct and RESP3/journal passed 37 native AUTH scenarios,
34 reply-control scenarios, 266 Function fixtures and persistence/recovery checks.
Real redis-py connections with username/password succeeded in both protocols;
a RedisCluster client authenticated to both shards while passing 87 native
Function cluster fixtures, routing/pipeline/EXEC and crash-recovery checks.
280 core tests passed, one ignored; Clippy, formatting, extension build and
whitespace checks passed. No new Linux ARM64 benchmark was run.

This is protocol compatibility for the existing default/nopass user, not password
enforcement. Configurable credentials, ACL users/permissions, TLS, multiple
databases, replication and the other documented gaps remain unfinished. Streams
and Pub/Sub remain excluded by request.

### ACL key-rule foundation (2026-12-02)

Added an internal per-selector key-permission model with `~`, `%R~`, `%W~`,
`%RW~`/`%WR~`, `allkeys` and `resetkeys`. Updates stage all modifiers before
publication, preserving the previous policy on any failure. Repeated identical
patterns merge permissions; distinct matching patterns cannot combine permissions
for one read/write access. Pattern matching is binary and uses the existing
compiled Redis glob implementation. Native formatting, invalid pattern handling,
allkeys precedence and accepted C-string/truncated option cases are covered.

Added shared access discovery using existing per-command/per-key metadata, so
permission decisions account for SET GET, BITFIELD operations, source/destination
keys and script-declared keys. This method checks key access only; command
validation/command permissions remain separate responsibilities.

Captured 75 ACL SETUSER key-rule updates and 4,650 ACL DRYRUN decisions from native
Redis 8.2.11. All comparisons pass, including invalid updates retaining prior
permissions. The full core suite passed 281 tests, one ignored; Clippy, formatting
and whitespace checks passed.

This is an internal foundation, not listener ACL enforcement. Configurable users,
password storage, command/category rules, multiple selectors, ACL persistence,
connection identity/revocation and enforcement on normal/EXEC/Lua/busy paths still
need implementation and validation before restricted users can be exposed. Prefix
access used by CLIENT TRACKING and runtime indirect-key checks are also pending.
The listener remains the unrestricted default/nopass profile documented above.

### ACL command rules and selector isolation (2026-12-02)

Added an internal command-policy model using a captured Redis 8.2.11 catalog of
397 command/subcommand identities and native ACL categories. It supports ordered
command/category grants and denials, allcommands/nocommands, parent-container
rules, explicit subcommands and Redis's legacy allowed-first-argument mechanism.
Atomic updates retain the previous policy on unknown rules or syntax errors.
NO_AUTH commands retain Redis's permission bypass. Container lookup is cached so
request checks do not scan the entire command catalog.

Added selector composition: one selector must grant both the command and all key
accesses. Separate selectors cannot contribute partial grants to a single command.
Mixed command/key rule updates are staged together and roll back on any invalid
modifier. Selector argument-group parsing and user lifecycle remain separate work.

Validation: 78 native ACL SETUSER updates and 2,496 DRYRUN command decisions match,
plus 8 selector policies/64 native decisions and an atomic mixed-rule rollback
regression. Earlier 75 key-rule updates/4,650 key-access comparisons still pass.
The full core suite passed 284 tests, one ignored; Clippy, formatting and whitespace
checks passed.

These primitives remain internal. User/password management, selector-group parsing,
canonical ACL rule serialization, extension-specific command permissions, ACL
persistence and enforcement across normal/EXEC/Lua/busy paths must be completed
before restricted users are exposed. The listener remains the default/nopass
profile. Full Redis compatibility and Linux ARM64 performance parity remain
unproven; Streams and Pub/Sub remain excluded.

### ACL user/password state and selector parsing (2026-12-02)

Added an internal staged user model with on/off, nopass/resetpass, plaintext and
hashed password addition/removal, duplicate suppression, reset, payload-sanitizing
flags, selector groups and clearselectors. Passwords are retained only as the
SHA-256 digests used by Redis, using pinned RustCrypto sha2 0.10.9 and ctutils
0.4.7 for digest comparison. Dependencies resolved from the local cache; the
existing Rust 1.92 deployment toolchain satisfies their requirements.

All modifiers stage together before publication. A missing password removal,
invalid hash, invalid selector rule or unmatched selector group preserves the
previous credentials, flags and permissions. Authentication respects on/off and
nopass; permission probing remains independent of on/off, matching native Redis's
behavior for existing connections. Live connection identity/revocation is still
registry/enforcement work.

Selector groups can span arguments and use Redis quoting/escaping. Native empty
and malformed-quote outcomes are captured. Fixed shared argument splitting to
recognize embedded LF separators needed by ACL groups; ordinary inline framing
still ends at LF.

Validation: 64 native Redis 8.2.11 user updates, 448 authentication outcomes and
512 permission decisions match, including binary passwords, native password hash
values, invalid updates, selector counts and whitespace cases. The full core suite
passed 285 tests, one ignored; Clippy, formatting, PostgreSQL extension build and
whitespace checks passed. No new Linux ARM64 benchmark was run.

This model remains internal. User registry/management replies, canonical rule
serialization, durable ACL storage, extension-command permissions and enforcement
across normal/EXEC/Lua/busy paths must be completed before restricted users are
exposed. The listener still uses the unrestricted default/nopass profile. Streams
and Pub/Sub remain excluded, and full compatibility remains unfinished.

### ACL registry and principal lifecycle (2026-12-02)

Added an internal owner-thread user registry with binary username validation,
sorted enumeration, default-user protection, authentication and staged updates.
Creation, updates and deletion publish only after an admission callback accepts the
prospective registry. Invalid rules, rejected admission and callback unwinding
leave the live registry untouched. Deleting only absent users needs no admission.

Connections receive opaque identities. Updating a user retains that identity and
uses the latest permissions; switching off a user prevents new authentication
without implicitly revoking existing connections, matching Redis. Deleting a user
revokes its identity, and recreating the same name cannot grant access to an old
principal. Default automatic authentication requires both enabled and nopass.
Actual socket disconnection will be connected with listener enforcement.

Validation: 29 native Redis 8.2.11 registry/connection lifecycle events match,
including binary/invalid usernames, protected batch deletion, duplicate deletion,
existing-client permission updates, disabled-user authentication, native EOF after
deletion and recreation. Additional tests cover admission rejection, unwinding,
default authentication changes and no publication on invalid user creation.
The full core suite passed 289 tests, one ignored; Clippy, formatting and whitespace
checks passed.

Registry admission is not yet durable ACL storage. Management command replies,
canonical rule serialization, persistence and normal/EXEC/Lua/busy enforcement
remain to be connected before restricted users are exposed. The listener still
uses its existing default/nopass profile. Full compatibility and performance parity
remain unfinished; Streams and Pub/Sub stay excluded.

### ACL snapshot recovery (2026-12-02)

Added an internal versioned JSON catalog with an explicit Redis 8.2.11 command
catalog identifier. It stores password hashes, effective command grants (including
legacy first-argument permissions), key patterns, flags and ordered selectors.
It never stores plaintext passwords or live principal identities. This format is
not a Redis ACL file or a canonical ACL LIST representation.

Recovery validates the complete catalog before replacing state. Invalid names,
duplicate users, missing default user, unknown versions/fields, invalid password
hashes, contradictory nopass credentials, invalid command grants and noncanonical
key rules are rejected. Failure preserves current users and principal identities;
success creates fresh identities for startup recovery. Live ACL LOAD needs its own
identity-preserving semantics. Wildcard patterns retain their distinction from the
allkeys flag, including later rule-update behavior.

Existing native user fixtures now run authentication and permission comparisons
after serialization/recovery; command fixtures similarly verify recovered grants.
Additional tests exercise corrupt/truncated catalogs, atomic replacement, principal
invalidation and wildcard semantics. PostgreSQL ACL storage and listener enforcement
remain pending; this change does not expose restricted users on the wire. Streams
and Pub/Sub remain outside scope.

Validation: the full core suite passed 291 tests (one ignored), including recovered
ACL policies checked against 2,496 native command decisions and 448 authentication /
512 user permission outcomes. Clippy with warnings denied, formatting and whitespace
checks passed. No live listener, PostgreSQL restart or performance claim is made by
these internal recovery tests.

### Durable ACL catalog boundary and startup gate (2026-12-02)

ACL updates now have a commit-acknowledged registry wrapper. It serializes the
prospective catalog, waits for acknowledgement, and only then publishes user
changes or deletions. A disconnected writer leaves state unchanged; loss of an
acknowledgement marks the writer uncertain and prevents further updates. The
existing Function transport now supports a catalog label, preserving its previous
behavior while providing ACL-specific failure diagnostics.

PostgreSQL creates `cache_store.acl_catalog` as an ordinary WAL-logged table,
revokes PUBLIC privileges, and loads it before starting the network listener.
The worker services ACL save requests during normal operation and shutdown;
transactions use synchronous_commit=on and acknowledge only after commit. Cache
write-behind does not weaken this metadata durability requirement.

Startup restores and validates the catalog before binding the port. Until all
listener execution paths enforce ACL permissions, only the exact unrestricted
default policy is accepted; any other persisted policy refuses startup. This is a
temporary fail-closed integration gate, not support for live restricted users.
ACL management commands, normal/EXEC/Lua/busy enforcement and canonical Redis ACL
replies remain pending. The SQL injection in the integration test exercises startup
recovery, not an ACL wire API or the PostgreSQL save-request path.

Validation: 293 core tests passed (one ignored), including acknowledged update and
delete recovery, old-principal invalidation, disconnected-writer rejection and
uncertain-commit poisoning. The PostgreSQL extension built; core Clippy with
warnings denied, formatting and whitespace checks passed. The isolated direct-mode
PostgreSQL test verified table durability/privileges, crash recovery, corrupt and
restricted policy rejection without opening the port, and repaired startup.
The same PostgreSQL integration checks passed with journal persistence enabled.

### Invocation-scoped Lua ACL enforcement (2026-12-02)

The Lua runtime now accepts an immutable invocation policy through its execution
context. Both EVAL/cached scripts and registered Functions check command and key
permissions before host dispatch. Permission probes use the same scoped policy
without executing the command. The scoped callback is removed after the invocation;
reusing a VM under another policy does not retain the previous user's permissions.
A session authorization entry point passes the caller's policy through both script
and Function execution, including the serviced execution path.

Checks retain Redis's ordering: command/arity/NOSCRIPT validation, ACL permission,
then read-only write restrictions. Denied commands do not reach the engine or mark
the invocation as having written. Error messages distinguish command denial from
key denial, with selector grants kept separate. Existing public session entry points
still use the unrestricted default profile until listener authentication supplies
policies; the persisted restricted-policy startup gate remains active.

Captured 288 native Redis 8.2.11 comparisons covering six policies, selectors,
read/write key grants, cross-selector multi-key rejection, command and key errors,
NO_AUTH permission probes, protected calls, EVAL/EVAL_RO and FCALL/FCALL_RO. These
comparisons passed with shared runtimes and an unrestricted invocation between
restricted cases. A session test also exercises EVALSHA policy replacement and
ensures rejected writes never reach persistence admission. This is internal Lua
enforcement, not yet live socket ACL enforcement; dynamic indirect-key access and
native command key metadata outside the executable subset still require auditing.

Validation: the full core suite passed 295 tests (one ignored), including all 288
native restricted-user Lua comparisons and session-level cached-script admission
checks. Clippy with warnings denied, formatting and whitespace checks passed.

### Connection authentication and dispatch ACL integration (2026-12-02)

Connections now hold an opaque authenticated principal and consult the current
shared registry for permissions. AUTH and HELLO AUTH support the registry's users;
failed authentication preserves the current identity, and RESET reevaluates default
automatic authentication. Off users cannot authenticate anew, while existing
principals follow updated permissions. Transaction shadows clone the principal
state rather than sharing mutable login state.

Normal command dispatch, transaction queueing, EXEC execution and busy-script
controls now check permissions. EXEC rechecks every queued command, including after
queued AUTH changes the shadow identity, and uses Redis's changed-ACL error for a
command that is no longer permitted. A denied command at queue time dirties the
transaction; denial of EXEC itself aborts the queue. Each Lua invocation receives
the executing principal's current policy, including Functions inside EXEC. Known
unrestricted users have a permission fast path; command validation still runs.

The default-profile listener now uses the shared ACL connection state. The startup
gate still rejects restricted stored catalogs: indirect key access (notably SORT
BY/GET), complete revocation/disconnection semantics and management commands need
completion before exposing restricted users. PGFLARO extension commands temporarily
remain available only under the exact unrestricted default catalog; they need
explicit command/category ACL metadata rather than inheriting guessed native rules.

Tests cover AUTH/HELLO/RESET, failed-login identity preservation, permission changes
on an existing connection, off-user behavior, queued AUTH, EXEC rechecks, queue-time
rejection, EXEC denial, and ACL admission of SCRIPT KILL while busy. Existing native
Lua fixtures continue to exercise nested command permissions.

Validation: 298 core tests passed (one ignored); the extension build, Clippy with
warnings denied, formatting and whitespace checks passed. Live PostgreSQL suites
passed in RESP2/direct and RESP3/journal modes, each covering 266 native Function
wire fixtures, 37 AUTH scenarios and 34 CLIENT REPLY scenarios, plus combined and
catalog-only EXEC recovery, forced database rollback, live FUNCTION KILL, crash
recovery and invalid-catalog startup refusal. These live tests verify the existing
default profile; restricted-policy network testing remains behind the startup gate.

### SORT indirect-key ACL checks (2026-12-02)

SORT and SORT_RO now require unrestricted read access for BY patterns containing
`*` and for every GET option, including GET `#` and constant GET patterns. One
selector must authorize the complete explicit command and provide unrestricted
read access. Grants from separate selectors cannot be combined. Unrestricted read
means allkeys or an exact `*` pattern with read permission; a semantically broad
pattern such as `**` does not satisfy Redis's special check.

The parser checks these restrictions in option order, preserving earlier syntax or
LIMIT errors and rejecting a forbidden BY even if a later BY overwrites it. A
constant BY does not require unrestricted reads. NUL-terminated option/pattern
semantics follow Redis. Checks run during normal dispatch, EXEC execution and Lua
calls; ACL probes remain command/key permission checks and do not run SORT's option
validation. Denial prevents SORT STORE from mutating its destination.

Captured and replayed 1,260 native Redis 8.2.11 cases across ten policies, SORT and
SORT_RO, direct execution, Lua calls and permission probes. Comparisons include
wire replies and destination type/contents. An additional transaction test checks
that the command queues normally but returns its execution error at EXEC without
persistence admission. Combined cluster-routing/ACL error precedence still needs
its own audit; these native cases run in standalone mode. The restricted-policy
startup gate remains until the remaining ACL integration requirements are met.

Validation: 300 core tests passed (one ignored), including the 1,260 native SORT
ACL comparisons and EXEC destination-preservation test. The PostgreSQL extension
built successfully; Clippy with warnings denied, formatting and whitespace checks
passed. No new network restriction or performance claim is made by this milestone.

### Live ACL inspection commands (2026-12-02)

Added ACL WHOAMI, USERS and CAT, with native arity/subcommand validation and
COMMAND metadata/categories generated from Redis 8.2.11. WHOAMI uses the connection's
current identity, including a queued AUTH inside EXEC; USERS returns sorted binary
usernames. CAT exposes the native category names and lists executable commands in
a requested category, rather than advertising unsupported commands from the broader
permission model. Category matching is case-insensitive and follows Redis's
NUL-terminated argument behavior; unknown-category errors preserve native truncation
and newline sanitization. These commands retain their native NOSCRIPT and busy
restrictions and are themselves subject to ACL command permissions.

Validation: 300 core tests passed (one ignored); the extension build, Clippy with
warnings denied, formatting and whitespace checks passed. The isolated RESP2 live
comparison checked 15 command/error/Lua cases, all 21 categories under three
spellings, queued AUTH/WHOAMI/USERS, and command discovery against native Redis.
Restricted-profile management and removal of the startup gate remain pending.
The same live inspection/category/transaction/discovery comparisons also passed in
RESP3. No restricted-user network support or performance parity is claimed yet.

### ACL GENPASS (2026-12-02)

Added ACL GENPASS with a 256-bit default, accepted range 1–4096 bits, and Redis's
round-up to whole hexadecimal characters. Canonical signed-integer parsing,
overflow/range errors and extra-argument errors follow native Redis. Generation
uses pinned getrandom 0.4.3 (already present in the workspace lockfile) to obtain
operating-system entropy. Entropy failure returns an error without a fallback or
partial password. Collection sampling's keyed-hash RNG is not used for credentials.

The command is available in ordinary dispatch and EXEC, advertises native COMMAND
metadata and categories, and retains NOSCRIPT and busy restrictions. Core tests
exercise every valid bit count, malformed inputs without consuming entropy, an
injected entropy failure and the actual OS-backed default-length path. Live
inspection comparisons now include GENPASS errors, output lengths/alphabet,
transaction execution and updated command discovery; random values themselves are
not compared across servers. User-management commands remain pending.

Validation: 301 core tests passed (one ignored), the extension built, and Clippy
with warnings denied, formatting and whitespace checks passed. Updated live native
comparisons passed in both RESP2 and RESP3, including 30 fixed command/error cases,
14 GENPASS length choices, category membership and EXEC generation.

### ACL DRYRUN (2026-12-02)

Added ACL DRYRUN for the executable command catalog. User lookup precedes command
lookup and arity validation. A permitted request returns simple OK; a permission
denial is a bulk string with the denied command or key, rather than a NOPERM error.
Across selectors, key denials take priority over command denials, with the last
relevant first-denied key selected as Redis does. Disabled users can still have
their permissions inspected. No command is executed, no runtime option validation
is performed, and no catalog or data changes occur. This distinction includes SORT
indirect-read restrictions, which apply during execution but not DRYRUN.

The exact unrestricted default profile retains its temporary permission for
PGFLARO commands, and DRYRUN mirrors that listener rule after validating command
identity and arity. Other profiles remain denied pending extension ACL metadata.
Native Redis commands absent from this server return Command not found, consistent
with introspecting the executable subset rather than pretending they can execute.

Captured 280 native decisions covering selector combinations, verbose key errors,
binary keys, disabled users, unknown users/commands, subcommands and arity. Tests
also verify extension-command default-profile behavior. The full core suite passed
303 tests (one ignored), and Clippy with warnings denied passed.

A live comparison exposed a native Redis 8.2.11 malformed-name inconsistency:
commandTableDictType uses SDS-length hashing but strcasecmp equality (server.c),
so a known command/subcommand followed by NUL can occasionally match on a hash
bucket collision. This server consistently rejects those malformed identities.
The live harness tests deterministic rejection separately rather than treating
native hash-seed-dependent acceptance as a stable expected result. This remains
an explicit edge-case compatibility difference.

Final live comparisons passed in RESP2 and RESP3, including ordinary and EXEC
DRYRUN non-mutation checks, command discovery, the existing inspection/GENPASS
cases, and the default-profile PGFLARO probe. The extension build, formatting and
whitespace checks passed. User-management commands and the restricted-profile
startup gate remain pending.

### ACL GETUSER and retained command rules (2026-12-02)

Added live ACL GETUSER with flags, password hashes, command-rule descriptions, key
patterns, channels metadata and ordered selectors. Missing users return null.
RESP2 uses the corresponding arrays; RESP3 uses a map with a set for flags and maps
for selectors. Native COMMAND metadata, NOSCRIPT behavior and command permissions
apply. Channel metadata preserves the built-in default user's allchannels flag;
this does not add Pub/Sub commands or channel-rule management, which remain outside
scope together with Streams.

Command policies now retain Redis's ordered category/command rules and its separate
future-command baseline flag. Replacing a parent rule removes its retained child
rules; aliases for allcommands/nocommands reset the history. Description generation
preserves native ordering instead of reconstructing text from effective grants.
Recovery replays the retained rules and rejects a mismatch with the stored command
and first-argument permissions, baseline flag or normalized history.

The private ACL snapshot schema is now version 2, including retained command rules
and selector channel metadata. Version 1 is rejected at startup: it did not retain
sufficient information to reconstruct native descriptions and future-command
semantics faithfully. No automatic migration of that unreleased internal format is
provided; cache-entry and Function persistence formats are unchanged.

Validation: 78 native command descriptions and 2,496 command decisions match after
recovery; 64 complete native GETUSER replies match alongside existing authentication
and permission fixtures. Corrupt-history tests cover changed baselines, contradictory
grants and duplicate retained rules. The full core suite passed 304 tests (one
ignored), Clippy with warnings denied, formatting and whitespace checks passed, and
the PostgreSQL extension built. Live GETUSER/inspection comparisons passed in RESP2
and RESP3. Journal-mode PostgreSQL recovery verified version-2 crash recovery,
rejection of malformed, version-1 and restricted catalogs, and repaired startup.
ACL mutation commands and removal of the restricted-policy startup gate are still
pending.

### ACL LIST (2026-12-02)

Added ACL LIST configuration lines using the retained command history. Lines
include binary usernames, native flag order, password hashes, key patterns,
channels metadata and ordered parenthesized selectors. Users are returned in raw
binary-name order. Plaintext passwords are never included. The existing snapshot
format preserves everything used by the description, so recovery retains LIST
output without reconstructing or reordering command rules.

Native COMMAND metadata, admin/category permissions, NOSCRIPT behavior and EXEC
handling are connected. Native fixture generation now captures complete LIST lines
for all 64 user-update cases alongside GETUSER replies, authentication and permission
checks. An additional registry test covers empty/binary usernames, ordering, absence
of plaintext passwords and identical listing after recovery. Channel metadata does
not add Pub/Sub functionality; Streams and Pub/Sub remain excluded.

Validation: 305 core tests passed (one ignored), including all 64 native LIST
configuration lines and binary-name/recovery checks. The PostgreSQL extension
built; Clippy with warnings denied, formatting and whitespace checks passed. Live
LIST/inspection comparisons passed in RESP2 and RESP3, including ordinary calls,
EXEC, error replies, Lua rejection and command discovery. Mutation commands and
removal of the restricted-policy startup gate remain unfinished.

### ACL mutation validation replies (2026-12-02)

SETUSER staging now retains both the error kind and the exact failed modifier.
Split selector arguments are merged before validation, and an unmatched selector
reports its original opening argument. The durable store has native reply adapters
for SETUSER and DELUSER: successful updates return OK, deletions return the number
of users removed, protected default-user batches are rejected atomically, and
validation errors preserve Redis's wording, C-string truncation and newline
sanitization. Existing callers that need only the error kind retain that interface.

Reply construction remains behind the commit-before-publication boundary. Invalid
updates do not create users or change credentials, rules, selectors or identities;
writer admission failure returns MISCONF and does not publish. These internal
mutation adapters are not yet exposed as wire commands. Transaction/catalog
integration and complete connection revocation still need completion before the
restricted-policy startup gate can be removed.

Native fixture generation now records exact SETUSER replies for 64 user updates,
75 key-rule updates and 78 command-rule updates, plus SETUSER/DELUSER replies in the
29-event registry lifecycle sequence. Tests replay those replies and verify catalog
preservation after every rejected rule update, sorted usernames after registry
mutations, protected batch deletion and duplicate deletion counts.

Validation: 308 core tests passed (one ignored), Clippy passed with warnings denied,
and the PostgreSQL extension built with `journal-prototype`. Formatting and
whitespace checks passed. No new wire commands were enabled in this step.


### Combined ACL and Function persistence handoff (2026-12-02)

The synchronous Function catalog handoff can now include an ACL snapshot alongside
its cache-data batch. Both snapshots are written in the same PostgreSQL transaction
as the data checkpoint, with a single acknowledgement after commit. Catalog-only
updates use one transaction without advancing the data sequence. The journal path
writes both catalogs only on the successful append attempt, so capacity retries
cannot publish ACL changes ahead of data. Ordinary standalone ACL persistence keeps
its existing acknowledgement boundary.

Tests cover binary snapshots, combined catalog-only and data-bearing handoffs,
sequence and reservation accounting, and poisoning the writer after an uncertain
commit to prevent replay. This is backend preparation: the EXEC coordinator still
needs ACL staging/publication and the wire mutation commands remain unavailable.
End-to-end mixed ACL/Function/data crash testing must follow that integration.

Validation: 310 core tests passed (one ignored), Clippy with warnings denied and
formatting/whitespace checks passed, and the extension built with journal support.
Existing live Function persistence tests passed in direct RESP2 and journal RESP3:
266 native Function fixtures each, combined data/Function EXEC recovery, forced
rollback, live KILL, catalog crash recovery and invalid-catalog startup rejection.
These regressions do not yet exercise mixed ACL mutations on the wire.


### Transaction-local ACL staging (2026-12-02)

An internal ACL transaction scope now clones the current registry while preserving
opaque identities for existing users. Its connection evaluates speculative rules
and AUTH against that private state. Failed admission or dropping the scope leaves
live credentials, permissions and identities unchanged. Successful admission
publishes the registry and returns a connection attached to live policy with the
transaction's selected identity.

Registry revision tokens distinguish delete/recreate operations even when their
serialized bytes are identical, preserving revocation of old connections. They
also prevent a stale speculative scope from overwriting a newer catalog. Uncertain
ACL persistence rejects new scopes. Multiple staged changes produce one snapshot
for the existing commit callback; no-op deletions produce no ACL snapshot. The
callback still runs for unchanged ACLs so it can commit other transaction writes.

This scope is not yet connected to the EXEC coordinator. Wire SETUSER/DELUSER,
combined coordinator publication, full client revocation and restricted-profile
startup remain pending. No additional Redis command is advertised by this step.

Validation: the full core suite passed 315 tests (one ignored). After adding the
lost-acknowledgement case, all six ACL transaction tests passed. Clippy with
warnings denied, extension build with journal support, formatting and whitespace
checks passed. The public wire surface is unchanged; no new live protocol test
was needed for this internal scope.


### ACL staging connected to EXEC (2026-12-02)

The EXEC coordinator now creates an ACL scope for mutation-bearing queues and uses
its private connection for permission checks, queued authentication and inspection.
After successful final admission, the selected identity is attached to the live
registry. Rejected admission rolls back ACL rules, Function changes, key writes and
connection state, without automatically replaying the mutation-bearing queue.

ACL-only transactions use the ACL writer for an ordered data/catalog commit;
mixed Function/ACL mutations use one Function-writer handoff carrying both catalog
snapshots and the data batch. The ACL worker now supports that ordered data batch
in direct and journal storage, with sequence advancement and acknowledgement only
after commit. Uncertain ACL acknowledgement requests listener shutdown. Read-only
ACL queues do not create a speculative scope or add a persistence barrier.

Coordinator tests inject queues directly because public SETUSER/DELUSER command
metadata is still intentionally absent. They check ACL/data and mixed-catalog
success, rejected admission rollback (including AUTH and Functions), and permission
changes affecting later commands in the same EXEC. Full revocation handling and
live wire mutation/crash tests are still required before enabling configurable
users and removing the restricted-profile startup gate.

Validation: the final full core suite passed 319 tests (one ignored). Clippy with
warnings denied, the journal-enabled extension build, formatting and whitespace
checks passed. Existing live persistence regressions passed in direct RESP2 and
journal RESP3, including 266 native Function fixtures per mode, transaction crash
recovery, forced SQL rollback, AUTH, CLIENT REPLY and catalog startup validation.
Mixed ACL mutation queues were exercised in coordinator tests, not on the wire.


### Deleted-user socket cleanup (2026-12-02)

The network owner now checks the published ACL registry revision before processing
socket events and before flushing replies. A changed revision triggers removal of
all clients whose opaque user identity was deleted, including idle sockets and
blocked waiters. Removal clears blocked-client and deferred-work registrations,
drops pending input/output, and deregisters the socket. Unchanged revisions avoid
the client scan. Pipelined processing rechecks revocation between commands, and
busy Lua socket servicing checks it before both ordinary and blocked-client paths.

The new loopback socket test covers idle and blocked users, buffered replies,
deferred cleanup, deletion followed by recreation, and survival of unrelated
clients. It also checks Redis's distinction between disabling future logins and
deleting an authenticated identity: SETUSER off does not disconnect existing
clients. Native references are ACLFreeUserAndKillClients in acl.c and
deauthenticateAndCloseClient in networking.c from Redis 8.2.11.

Public SETUSER/DELUSER metadata and restricted-profile startup remain disabled.
Self-deletion inside EXEC, live mutation persistence/recovery and the remaining
ACL enforcement audit still need validation before enabling them.

Validation: 320 core tests passed (one ignored), including real loopback socket
closure and buffered-output rejection. Clippy with warnings denied, journal-enabled
extension build, formatting and whitespace checks passed. Live RESP2 ACL inspection
comparisons and RESP3 journal Function/persistence regressions passed, including
live FUNCTION KILL, transaction rollback/recovery and catalog startup validation.


### Redis self-deletion inside EXEC (2026-12-02)

Native Redis continues executing queued commands after ACL DELUSER removes the
calling user. It switches the client to the default user's policy, clears its
authentication, emits the DELUSER result, suppresses subsequent replies and closes
after flushing the bytes already generated. This can leave an intentionally partial
RESP array on the wire even though later writes commit. Re-authentication within
the remaining queue does not cancel the scheduled close.

The coordinator now preserves that behavior: authentication state is separate from
the policy used for remaining EXEC checks, reply suppression survives queued AUTH,
and the network closes after flushing the partial response. Admission failure still
rolls back the speculative close and identity together with catalog/data changes.
The normal deleted-user sweep continues to discard other clients' buffered output.

Twelve native Redis 8.2.11 fixtures cover both RESP versions, first/last deletion,
subsequent AUTH, default-user SET denial, a disabled default user and recreation of
the deleted name. Tests compare exact partial reply bytes and committed key values.
Public ACL mutations remain unadvertised pending live wire/recovery validation.

Validation: all 12 native cases matched and the full core suite passed 321 tests
(one ignored). Clippy with warnings denied, journal-enabled extension build,
formatting and whitespace checks passed. Live direct RESP2 and journal RESP3
regressions passed, including native Function, AUTH and CLIENT REPLY comparisons,
combined transaction recovery, SQL rollback, busy KILL and catalog startup checks.
The self-deletion mutation itself is covered at the coordinator layer until its
public command metadata is enabled.


### Public durable ACL mutations and restricted recovery (2026-12-02)

ACL SETUSER and DELUSER are now advertised with native command metadata and execute
through the durable store. Standalone mutations wait for earlier data writes before
committing their catalog update. Uncertain acknowledgement stops the listener.
Normal self-deletion sends its result then closes; EXEC preserves native partial
responses while completing the remaining commands under the appropriate policy.

The startup restriction on valid user policies is removed. Persisted passwords,
command/category rules, key permissions and selectors load before accepting clients;
invalid or legacy catalog formats still prevent startup. The exact-bootstrap-policy
check remains only for PGFLARO extension commands, which lack explicit ACL grants.
ACLs are local to each shard, and TLS plus remaining ACL administration are pending.

Live tests in direct RESP2 and journal RESP3 cover restricted redis-py authentication,
key/write denial, Lua checks, atomic invalid-rule rejection, disabled-login behavior,
idle/blocked disconnection, all six protocol-specific native self-deletion cases,
and mixed ACL/Function/data EXEC crash recovery. A forced ACL SQL constraint failure
after Function/data work verifies rollback of all three. Password-protected default
users survive restart; AUTH, HELLO AUTH and RESET do not bypass that password.

Validation: 321 core tests passed (one ignored), Clippy with warnings denied and the
journal-enabled extension build passed. Formatting and whitespace checks passed.
The expanded live mutation tests passed in both modes, native RESP3 ACL metadata
comparisons passed, and journal recovery rejected corrupt/legacy catalogs. No Linux
ARM64 performance comparison was rerun for these ACL changes.


### Live native ACL fixture matrix (2026-12-02)

The public mutation integration harness now replays all 217 native SETUSER cases
both as ordinary commands and inside EXEC, comparing exact reply bytes. It also
compares GETUSER/LIST descriptions, checks failed updates leave the complete user
unchanged, and replays 17 registry mutation batches with binary usernames,
protected default-user deletion and duplicate counts. These checks run through
PostgreSQL persistence rather than only the in-memory registry adapters.

The same harness tests native permission decisions through ACL DRYRUN and password
authentication through AUTH. SELECT remains unimplemented and DRYRUN therefore
rejects it; 156 native SELECT permission cases are explicitly recorded as a known
compatibility gap, checked for the current rejection, and excluded from the parity
count. Every other fixture decision must match native Redis.

Validation passed in direct RESP2 and journal RESP3: 434 mutation replies, 17 registry
batches, 7,502 supported permission decisions and 448 authentications per protocol.
Both runs also passed revocation, native self-deletion, mixed-catalog crash recovery,
forced SQL rollback and protected-default restart checks. Python compilation and
whitespace checks passed. Rust source was unchanged in this increment.


### ACL HELP and unconfigured file administration (2026-12-02)

ACL HELP now returns the native Redis 8.2.11 help array with command metadata.
Unlike the other implemented ACL administration commands, native HELP is permitted
inside Lua, so EVAL/EVAL_RO and FCALL/FCALL_RO dispatch it after normal ACL and
argument validation. Ordinary calls and EXEC use the same reply constructor.

ACL LOAD and ACL SAVE now return Redis's exact no-ACL-file-configured error.
There is no external ACL file setting; SETUSER/DELUSER remain synchronously durable
in PostgreSQL. These replies do not implement file import/export or CONFIG REWRITE.
Native HELP text is retained even where it mentions pending functionality such as
ACL LOG; README documents that help text is not the support matrix.

Live comparisons cover both protocols, command discovery/categories, mixed case,
arity errors, ordinary calls, EXEC, EVAL/EVAL_RO, and Function HELP calls. LOAD/SAVE
retain native NOSCRIPT metadata and reject script invocation before file handling.

Validation: live native comparisons passed in RESP2 and RESP3, including restricted
users granted HELP, Function invocation, and permission revocation for direct/Lua
calls. The core suite passed 321 tests (one ignored); Clippy with warnings denied,
journal-enabled extension build, Python compilation, formatting and whitespace
checks passed. External-file import/export and ACL LOG remain unfinished.


### ACL log storage and reply primitives (2026-12-02)

An internal bounded ACL log now implements Redis's ten-record grouping search,
60-second inclusive time window, move-to-front updates, original creation time/ID
retention and replacement of the latest client information. New records receive
monotonic IDs that survive LOG RESET; zero retention clears on the next event.
The default capacity is 128. Records remain volatile and separate from durable
user policies. Contexts distinguish ordinary commands, MULTI, Lua and modules.

The reply adapter emits the ten native fields, binary object/user/client-info
values, floating age-seconds and RESP2/RESP3 map encoding. Count parsing supports
negative counts as empty results and Redis's C-string RESET spelling behavior.
Native fixtures cover 28 grouping/context/retention/reset events and nine argument
replies. Deterministic tests cover the exact time boundary and clock reversal.

This module is not yet advertised as ACL LOG: authentication, permission and Lua
failure reporting plus accurate client-info construction still need integration.

Validation: all four new log tests passed against the native fixtures and boundary
cases. Clippy with warnings denied, Python compilation and whitespace checks
passed. No public command or listener behavior changed in this increment.


### ACL failure recording integration (2026-12-02)

Each ACL store now owns a volatile shared log. Speculative EXEC stores share that
log rather than cloning or persisting it, so audit records survive permission/data
rollback. Recovery starts a fresh log. Failed AUTH/HELLO authentication records the
attempted binary username and original command spelling without a password field;
successful authentication produces no record.

Command/key permission denials record their object and ordinary/MULTI context.
EXEC rechecks record once rather than duplicating the ordinary-path entry. Lua
execution policies carry an audit handle and record execution denials as Lua;
ACL DRYRUN and redis.acl_check_cmd remain side-effect-free. NOAUTH due to missing
authentication is not misclassified as an ACL permission failure. An explicit EXEC
state bit preserves authentication context after the queued transaction is taken.

ACL LOG remains private. The network still needs accurate client-info snapshots,
remaining failure-path auditing and live record comparisons before advertisement.

Validation: 329 full-suite tests passed (one ignored), followed by the additional
EXEC authentication-context test. Clippy with warnings denied, journal-enabled
extension build, formatting and whitespace checks passed. The RESP3/journal live
suite passed 434 mutation replies, 17 registry batches, 7,502 permission decisions,
448 authentication cases and its revocation/crash-recovery/SQL-rollback checks.


### ACL audit client identity snapshots (2026-12-02)

Connection setup now captures the real peer/local socket addresses and descriptor;
read activity and polling state feed audit snapshots. Denial records include the
client ID, name, age/idle time, protocol, library identity, authenticated username,
command identity, transaction count, watch count and supported connection flags.
Client name/library attributes follow native C-string display semantics while
binary usernames remain intact. EXEC preserves its original queue count and uses
its outer command identity for client-info, including queued AUTH failures.

Successful authorization checks do not format or allocate client-info strings.
Normal and EXEC denials render lazily; Lua receives an immutable invocation snapshot.
AUTH/HELLO capture information before changing identity or negotiated protocol.
No command argument values or passwords are copied into client-info.

ACL LOG is still private: buffer/resource and command/network counters, remaining
connection flags and live full-record comparisons remain to complete. Known fields
are measured from this implementation; missing measurements are not fabricated.

Validation: 333 core tests passed (one ignored), including binary/C-string client
attributes, EXEC parent identity/queue count and lazy rendering. Clippy with
warnings denied, the journal-enabled extension build, formatting and whitespace
checks passed. Live RESP2/direct ACL comparisons passed 434 mutation replies,
17 registry batches, 7,502 permission decisions, 448 authentications and the
revocation/transaction/crash-recovery/SQL-rollback scenarios.


### ACL client transport measurements (2026-12-02)

Audit snapshots now carry measured input/output byte totals, input-buffer length
and spare capacity, output-buffer capacity, pending unsent bytes and observed peak
pending output. Successful socket reads/writes alone advance byte totals; deferred
commands, parsing retries, empty flushes and WouldBlock do not count bytes again.
The ordinary and Lua busy-service read paths use the same accounting methods.

Buffer state refreshes between pipelined commands and after writes, including
partial writes. This server uses one contiguous output buffer, so its extra reply
list length/memory fields are zero; capacity describes the actual Rust buffer,
not a fabricated Redis allocator size. Existing counters survive connection RESET.

A real loopback test fragments an AUTH request during busy servicing, checks the
recorded input size and zero pre-flush output total, reads the emitted error, then
checks empty/retried I/O does not change totals. Password data is absent from the
client-info snapshot. Command counts, total-memory accounting and remaining flags
still need completion before ACL LOG is advertised.

Validation: 334 core tests passed (one ignored); Clippy with warnings denied,
journal-enabled extension build, formatting and whitespace checks passed. Live
RESP3/journal regressions passed native Function/AUTH/CLIENT REPLY comparisons,
FUNCTION KILL busy servicing, combined transaction recovery, forced SQL rollback
and catalog startup checks. ACL LOG remains unadvertised.

### ACL argument and queued-command accounting (2026-12-02)

Audit snapshots now report `argv-mem` from argument byte lengths and `multi-mem`
from queued argument bytes plus one pointer per argument, matching Redis's field
semantics. Queue totals update incrementally and remain available throughout EXEC;
completed execution clears the saved total. Admission limits keep their existing
separate accounting. During EXEC, `argv-mem` remains the outer EXEC's four bytes,
including queued AUTH failures and Lua permission failures.

Four captured Redis 8.2.11 cases cover binary arguments, a denial with an existing
queue, queued authentication failure and a Lua denial during EXEC. The regression
uses actual transaction admission/execution and checks the resulting audit records.
Allocator totals, command counts and remaining flags still need completion before
public ACL LOG support is advertised.

Validation: 335 core tests passed (one ignored), including all four native memory
fixtures; Clippy with warnings denied, the journal-enabled extension build,
formatting and whitespace checks passed. Socket tests required loopback access;
the sandboxed run's two socket-permission failures passed in the authorized rerun.

### ACL client execution counters (2026-12-02)

Client audit snapshots now include `tot-cmds`. A connection-owned counter is shared
with EXEC shadows and nested Lua/Function execution. Completed commands advance
it, including execution errors; unknown commands, arity/ACL admission rejections,
queued commands and commands still blocked do not. Nested script commands count
individually, and the outer invocation counts after completion. RESET preserves
the counter. Lua audit records refresh the counter at the denial rather than
retaining its value from invocation entry.

Ordinary execution, GET fast paths, busy-script controls, blocking timeouts and
EXEC use this accounting. Cluster routing rejection precedes counting. Deferred
EXEC admission restores the counter before retry, so internal persistence
backpressure does not count the same queue repeatedly. Queued ACL permission
rechecks skip rejected commands while counting EXEC itself.

A Redis 8.2.11 fixture captures 39 sequential commands and five audit snapshots.
The production connection dispatcher matches those counts across ordinary and
runtime errors, failed AUTH, Lua, Functions, MULTI/EXEC/DISCARD, a blocking timeout,
ACL changes inside EXEC and RESET. The backlog retry regression also checks that
the successful retry counts each queued command only once.

ACL LOG is still unadvertised: total-memory accounting, remaining client flags and
complete record comparisons remain unfinished. Streams and Pub/Sub remain outside
this project's requested compatibility scope.

Validation: 336 core tests passed (one ignored); Clippy with warnings denied,
the journal-enabled PostgreSQL extension build, formatting and whitespace checks
passed. Native fixture generation and production dispatcher socket tests ran with
authorized loopback access. No new Linux ARM64 performance comparison was run.

### Invalid transaction queue retention (2026-12-02)

Native Redis inspection while working on client flags exposed a queue mismatch:
after a transaction becomes invalid, valid commands still receive QUEUED but Redis
does not retain them. Queue admission now follows that behavior for validation/ACL
failures and published WATCH invalidation. Existing queued commands and their
memory totals remain intact. Validation, authorization and cluster routing still
run before the no-storage path, preserving subsequent error responses.

WATCH now exposes published-change detection separately from EXEC's logical
expiration check. A deadline passing alone must not stop retaining queued commands;
physical expiration or another published mutation does. This preserves the
existing transaction rollback behavior for speculative writes.

The native dispatcher fixture now covers 55 sequential commands and compares queue
length, queued argument memory, QUEUED replies, execution counts and audit counts.
A queue-limit regression submits 5,000 valid commands after rejection and verifies
that the queue stays empty, does not consume additional quota, and EXEC still
returns EXECABORT. A separate expiration regression distinguishes deadline passage
from physical deletion.

Client flag work remains pending. Native ordinary WATCH invalidation immediately
removes all watched-key registrations, whereas FLUSH invalidation retains them;
matching `flags=d` and the `watch` field requires preserving this distinction.
Total-memory accounting and full ACL LOG record comparisons also remain unfinished.

The expiration regression also covers a reaped key whose WATCH version did not
advance: an observer from before expiry detects the removed entry, while an
observer registered after expiry stays clean until recreation changes the key.

Validation: 337 core tests passed (one ignored), including the 55-step native
comparison, queue-limit and physical-expiration regressions. Clippy with warnings
denied, the journal-enabled extension build, formatting and whitespace checks
passed. No new Linux ARM64 benchmark was run.

### WATCH invalidation flags in ACL audit snapshots (2026-12-02)

ACL audit snapshots now include Redis's `d` flag for published WATCH invalidation,
ordered after `x`/`b` and before close-after-reply. Normal connection dispatch and
busy-script socket servicing refresh the observation before authorization. Clearing
WATCH state through UNWATCH, DISCARD, EXEC or RESET also clears its cached flag.
The cache derives from current engine versions rather than an irreversible latch,
so rolled-back speculative changes cannot permanently dirty this metadata.

Invocation policies retain WATCH observations and refresh after nested engine
commands in Lua and Functions. A Lua write followed by an ACL denial therefore
reports the new dirty flag instead of the invocation-entry snapshot. Successful
commands do not format audit strings.

The native Redis 8.2.11 fixture now checks 80 command steps and 14 audit records,
covering `N`, `d`, `x` and `xd`, ordinary writes, FLUSHDB, clearing controls and a
Lua mutation before an ACL denial. All 337 core tests passed (one ignored), as did
Clippy with warnings denied, the journal-enabled extension build, formatting and
whitespace checks.

ACL LOG remains unadvertised. The visible watched-key count still needs to match
Redis's distinction between ordinary invalidation (which removes registrations)
and FLUSH invalidation (which retains them). Total-memory accounting and complete
record comparisons also remain pending. No fresh Linux ARM64 benchmark was run.

### Watched-key counts after invalidation (2026-12-02)

Client audit records now distinguish logical WATCH detachment from FLUSH
invalidation. Ordinary key changes report zero registrations for that client;
FLUSHDB/FLUSHALL retain the watched-key count while setting the dirty flag. A
per-key revision records the most recent ordinary change, so a later FLUSH cannot
hide an earlier detachment and a later ordinary write detaches FLUSH-retained
registrations. The metadata is part of existing rollback snapshots.

Normal and busy connection snapshots derive their count from this observation.
Lua/Function policies refresh it after nested commands, alongside flags and command
counts. Internal version tokens remain available until WATCH state is cleared so
transaction invalidation and speculative rollback retain their existing behavior.

The Redis 8.2.11 differential fixture now covers 92 command steps and 18 audit
snapshots, including multiple watched keys and both write/FLUSH orderings. Engine
regressions cover both FLUSH commands, rejected transaction admission and observers
registered before versus after key expiration. ACL LOG remains unadvertised while
total-memory accounting and complete record comparisons are pending.

Validation: 339 core tests passed (one ignored), including the expanded native
fixture and new mutation-order/rollback regressions. Clippy with warnings denied,
the journal-enabled extension build, formatting and whitespace checks passed.
No new Linux ARM64 performance benchmark was run.

### Client memory totals in ACL audit records (2026-12-02)

Client-info snapshots now include `tot-mem`. This is an implementation-specific
estimate of client-local storage, not a promise of Redis allocator byte parity.
It includes the connection structure, input/output capacities, spilled argument
references, inline-decoding payload/header estimates, queued Vec allocations,
client metadata, WATCH/unblock map storage estimates and blocked-client key
storage. Shared database/catalog/Lua storage and kernel socket buffers are excluded;
allocator rounding, reference-count bookkeeping and hash-table control bytes are
not fabricated. Inline decode lengths underestimate spare allocation capacity.

RESP argument payloads borrow the input buffer and are counted once. Inline input
owns a decoded copy and accounts for that additional storage. EXEC preserves queued
allocation totals while running, and completion clears the saved total. Failed
queue admission and DISCARD do not retain argument allocations. The estimate counts
actual retained WATCH bookkeeping even when Redis-visible registrations are zero.

Regression tests cover large RESP versus inline payloads, queue disposal and
post-rejection accounting. The native fixture now verifies every client-info field
name and its order across 18 audit records, alongside the existing value checks in
92 command steps. Memory values are checked against this implementation's buffer
sizes rather than compared numerically to Redis's allocator measurements.

ACL LOG remains unadvertised pending complete-record value comparisons and the
remaining audit-path checks. No fresh Linux ARM64 performance measurement was run.

Validation: 341 core tests passed (one ignored). Clippy with warnings denied passed
after replacing a manual slice-size calculation with `size_of_val`; the final
journal-enabled extension build, formatting and whitespace checks also passed.

### Complete ACL record comparisons (2026-12-02)

The production-dispatcher fixture now compares complete audit records against
Redis 8.2.11 across 111 command steps and 26 records. Exact comparisons cover record
field order, entry IDs, grouped counts, reason/context/object/username bytes and
stable client-info values (identity name, flags, database/subscription counts,
transaction/watch/argument counters, events, command, user, protocol, library
metadata, I/O thread and executed-command totals). Socket addresses/descriptors,
clock values, transport totals and allocation measurements are validated by type,
shape and applicable invariants rather than equated between separate processes.

Coverage includes grouped Lua denials, direct and Lua key denials, EXEC permission
changes, failed AUTH/HELLO authentication, mixed-case AUTH, and RESP2/RESP3 client
state. Native negative controls confirm that permission probes and SORT option
permission errors do not produce audit records. AUTH's special internal-connection
rejection and password-only AUTH against a nopass default user also produce no
record, while failed HELLO AUTH for that username does.

ACL LOG is still unadvertised. The next step is public command metadata/dispatch
and live PostgreSQL RESP2/RESP3 validation, including restricted-user access and
reset behavior. The broader compatibility goal remains incomplete.

Validation: all 341 core tests passed (one ignored), including the final expanded
fixture. Clippy with warnings denied, formatting and whitespace checks passed.
This increment changes test coverage only; no fresh performance benchmark was run.

### Public ACL LOG (2026-12-02)

ACL LOG is now advertised and dispatched on the RESP listener, with Redis 8.2.11
arity, flags, categories and command documentation. It supports optional count
limits and RESET, default ten-entry replies, 128 retained events, native grouping
and entry-ID behavior. RESP2 emits flat entry arrays and bulk-string ages; RESP3
emits maps and double ages. Access is governed by ACL command grants and the native
administrative category. NOSCRIPT rejects it in Lua/Functions, and EXEC supports
reading/resetting the log.

Live PostgreSQL/native Redis comparisons cover command discovery, restricted-user
reads/resets, command/key/auth/Lua/MULTI records, grouped events, retention limits,
invalid arguments and RESET preserving the next ID. PostgreSQL crash/restart
checks verify volatile audit reset and durable ACL-user recovery. The log remains
local to each worker and is not a PostgreSQL audit table; its retention limit is
currently fixed because CONFIG is not implemented. Client memory totals remain
implementation-specific estimates.

Validation: all 341 core tests passed (one ignored), strict Clippy and the
journal-enabled extension build passed, and live RESP2/direct plus RESP3/journal
comparisons passed. Both modes also passed redis-py ACL LOG/reset parsing and
PostgreSQL crash/recovery checks. RESP3/direct wire comparisons passed separately.
Formatting and whitespace checks passed. No fresh Linux ARM64 benchmark was run.

### CLIENT INFO (2026-12-02)

CLIENT INFO now returns current-connection diagnostics with Redis 8.2.11 metadata,
arity, ACL categories and NOSCRIPT restrictions. Replies contain the native-ordered
client-info fields plus the trailing newline: RESP2 uses a bulk string and RESP3
uses a `txt` verbatim string. It uses the connection/audit accounting already in
place, including EXEC command/queue state, WATCH invalidation and memory estimates.

Live comparisons cover field order and stable values, the connection's ID,
command counters, metadata set by SETNAME/SETINFO, nested EXEC replies, RESET's
preserved library metadata, explicit `+client|info` grants and revocation, invalid
arity and script rejection. redis-py's client_info() parsing is checked separately.
Resource sizes remain implementation-specific estimates; CLIENT LIST, tracking,
additional client controls and complexity/performance parity remain separate work.

Validation: 341 core tests passed (one ignored), strict Clippy and the
journal-enabled extension build passed. Live RESP2/direct and RESP3/journal
comparisons passed for CLIENT INFO and the existing ACL suite, including redis-py
parsing and ACL crash/recovery checks. Formatting and whitespace checks passed.
No new Linux ARM64 performance benchmark was run.

### CLIENT LIST filter semantics (2026-12-02)

Added a private CLIENT LIST selector covering unfiltered creation order, TYPE and
ID queries. TYPE accepts normal/master/replica/slave/pubsub, including Redis's
C-string token behavior. ID parsing uses strict signed 64-bit syntax and preserves
request order and duplicates, skipping IDs not found in the registry. TYPE and ID
cannot be combined. Error bytes preserve binary type names and normalize CR/LF
as native Redis does.

Thirty-four Redis 8.2.11 cases verify selection order and exact errors. A separate
regression ensures ID selection uses the supplied indexed lookup without walking
all connections, while TYPE selection walks creation order without ID lookups.

CLIENT LIST is not advertised yet. The selector is intentionally staged before
network registry integration. Remaining work includes indexed live connections,
idle/blocked command snapshots, the detached EXEC owner, socket cleanup and live
RESP2/RESP3/client-library comparisons. The full Redis compatibility goal remains
active and incomplete.

Validation: 343 core tests passed (one ignored), strict Clippy, formatting and
whitespace checks passed. No public command or performance claim is added by this
private selector increment.

### Live client registry (2026-12-02)

The socket registry now maintains a Redis client-ID index alongside socket-token
ownership. ID lookup uses a B-tree; creation-order iteration merges the temporarily
detached executing client without sorting or duplicating it. Accept, disconnect,
busy-script socket handling and ACL revocation use the same registry, so removals
update both indexes. Index removal executes in release builds as well as debug
builds.

Regression coverage checks replacement, temporary detachment and reinsertion,
retention, final removal and revoked idle/blocked clients. The full core suite
passed 344 tests (one ignored); strict Clippy passed. CLIENT LIST remains private:
idle/blocked command metadata, dispatcher integration, EXEC owner snapshots and
live RESP2/RESP3 comparisons are still required. No new performance result is
claimed.

### Idle and blocked last-command metadata (2026-12-02)

Connections retain the resolved command identity at protocol admission. This
matches Redis's lookup-before-validation behavior: arity and ACL failures update
the name, unknown commands clear it to NULL, and empty frames preserve it. Idle
snapshots use that retained identity without storing request arguments or secrets.
Active EXEC snapshots continue to report the outer EXEC command.

The native command-counter fixture now records the idle command name after all
111 steps, including queued commands, Lua, authentication errors and RESET. A
separate observation holds native BLPOP blocked until CLIENT LIST has read its
command name, then unblocks it; the production dispatcher checks that same name
while waiting. Remaining CLIENT LIST work includes retained argument/resource
accounting for blocked clients and public dispatcher/EXEC integration.

### Retained client argument accounting (2026-12-02)

Client snapshots retain the parsed argument byte count while a command is blocked
or deferred, and clear it when the command is consumed. Normal and busy-script
dispatch both clear completed commands. Temporary parser allocations are no
longer charged after their containers drop, even when the wire frame remains in
the input buffer for retry. The retained command identity survives this cleanup.

The native fixture checks idle argv-mem across 111 command steps and blocked
BLPOP argument bytes. Native observation holds BLPOP with timeout zero and
normalizes only that timeout's byte length to the local short-timeout fixture.
The production dispatcher verifies both retained bytes while waiting and cleared
bytes after completion. All 344 core tests passed (one ignored), as did strict
Clippy, formatting and whitespace checks. Public CLIENT LIST dispatcher/EXEC
integration and live client-library comparisons remain pending. No OCI builds
were started and no new performance measurement is claimed.

### Public CLIENT LIST (2026-12-02)

CLIENT LIST is now advertised with Redis 8.2.11 command metadata, ACL categories
and NOSCRIPT restrictions. Normal and EXEC dispatch include the detached owner
alongside local peers. Unfiltered and TYPE listings follow connection creation
order; ID listings preserve argument order and duplicates and omit absent IDs.
RESP2 returns a bulk string and RESP3 a txt verbatim string, including trailing
newlines per connection. INFO and LIST share the native-ordered diagnostic fields.

Peer snapshots refresh socket buffers, blocking state and WATCH state. ACL
DELUSER inside EXEC is evaluated against the staged catalog: a revoked peer stays
visible as asynchronously closing (flag A, user default) until socket cleanup,
matching native Redis. This observation does not publish uncommitted ACL changes.

Live RESP2/direct and RESP3/journal comparisons passed for current and idle peers,
ID/type filters, duplicate IDs, empty selections, errors, EXEC owner state,
blocked-client disconnects, explicit ACL grants/revocation, NOSCRIPT and redis-py
client_list parsing. Tests also cover the intermediate ACL deletion snapshot and
eventual peer removal. Memory figures remain implementation-specific estimates;
tracking, additional client controls and full Redis compatibility remain pending.
No OCI build or fresh performance benchmark was run.

### CLIENT LIST traversal cost (2026-12-02)

All-client and normal-type listings now walk the ordered registry once and render
each row directly, merging the detached owner at its creation-order position.
They no longer allocate two intermediate ID vectors or perform a B-tree lookup
for every row. Registry iteration uses expected constant-time socket-token
lookups, giving expected linear traversal cost before formatting the output.
ID requests render directly from their parsed ID list, preserving duplicates;
each requested ID still uses a logarithmic B-tree lookup. Unsupported connection
types produce an empty listing without scanning peers.

Registry lifecycle tests now exercise the same mutable ordered iterator used by
the public command. The live RESP3/journal differential suite passed, including
filters, EXEC, blocked disconnects, ACL deletion snapshots and redis-py parsing.
This is a structural complexity improvement, not a new measured throughput claim.

### CLIENT KILL filter parsing (2026-12-02)

Added private parsing for legacy address syntax and ID, TYPE, USER, ADDR, LADDR,
SKIPME and MAXAGE filters. Repeated filters use their last value, but every
occurrence is validated in order. ID and MAXAGE have distinct Redis error rules;
type aliases, C-string option/address handling and binary user lookup follow the
pinned reference. Legacy syntax permits self-selection, whereas modern syntax
defaults to SKIPME YES. User existence is checked through a supplied catalog
lookup so eventual EXEC dispatch can use its staged ACL catalog.

Sixty-four native Redis cases capture exact wire errors and accepted no-match
filters. Additional tests check resulting repeated-option values and user-lookup
precedence, including embedded NUL bytes. CLIENT KILL is not advertised yet.
Peer matching, immediate socket termination, self-close-after-reply, transaction
behavior, blocked-client cleanup and real-client comparisons remain required.

### CLIENT KILL candidate selection (2026-12-02)

Added private candidate matching for the parsed filters. ID, type, peer address,
local address, user identity, SKIPME and MAXAGE constraints are intersected.
User matching is delegated to the catalog so eventual dispatch can distinguish
deleted/recreated identities rather than comparing usernames alone. MAXAGE uses
the difference between separately truncated creation/current seconds, including
the exact boundary; it does not round the elapsed millisecond duration.

The native fixture now includes 21 actual connection-termination scenarios in
addition to 64 parser cases. Each scenario records connection attributes, killed
IDs and the raw reply. Tests verify self-selection defaults and overrides,
legacy self-kills, repeated filters, user/type/address intersections and nonmatches.
Deterministic unit coverage adds second-boundary and stale-identity cases.
CLIENT KILL remains private pending production socket and EXEC integration.

### CLIENT KILL socket handler (2026-12-02)

Added a private handler over the live network registry. It validates all filters
before acting, drops matched peers and their pending output, and removes their
blocked-client and deferred-work registrations. Socket removal updates both
registry indexes and polling registrations. Self-selection returns a separate
close-after-reply decision so the dispatcher can enqueue the response first.

User selection consults the caller's ACL catalog, including staged EXEC state.
A peer whose user was deleted/recreated matches default while waiting for cleanup,
not the new same-named identity. Tests verify that reading staged identity state
does not publish or mutate the live peer's authentication.

Loopback socket tests cover idle and blocked peer termination, output discard,
surviving peers, both registry indexes, blocked/deferred cleanup, self-selection
and invalid-filter rejection without effects. Public command dispatch and EXEC
response ordering/rollback interactions still require integration and validation;
CLIENT KILL remains unadvertised. No OCI build was started.

### Public CLIENT KILL (2026-12-02)

CLIENT KILL is now advertised with native Redis 8.2.11 arity, metadata, ACL
categories and NOSCRIPT restrictions. Normal and EXEC dispatch support legacy
address syntax and ID/TYPE/USER/ADDR/LADDR/SKIPME/MAXAGE filters. Peers close
immediately without flushing pending replies, including blocked peers. The caller
receives its kill reply before closing. Inside EXEC, later commands still execute
but their replies are suppressed after self-kill, matching native wire behavior.
Queued kills do not run after DISCARD.

Transactions containing CLIENT KILL are not automatically replayed after failed
persistence admission. Socket termination cannot be rolled back; a self-close
decision survives admission rejection. The PostgreSQL-specific failure behavior
is documented rather than claiming rollback of an already closed connection.

Validation: 352 core tests passed (one ignored), strict Clippy and the extension
build passed. Live RESP2/direct and RESP3/journal comparisons passed for metadata,
errors, filters, actual peer/self close, blocked cleanup, DISCARD, EXEC side
effects and partial replies, ACL grants/revocation, NOSCRIPT and redis-py's legacy
and filtered kill APIs. Unit regressions verify persistence rejection does not
restore the queue for replay. Formatting and whitespace checks passed. No OCI
build or fresh benchmark was run; full Redis compatibility remains incomplete.

### CLIENT PAUSE timing state (2026-12-02)

Added private pause request parsing and timing state. Timeout parsing distinguishes
invalid integers, negative values and deadline overflow; mode validation precedes
timeout validation. ALL is the default, WRITE/ALL accept native case and C-string
semantics, and timeout zero means no new delay rather than an infinite pause.
Overlapping requests preserve the longest deadline and strongest mode. A zero
ALL request can strengthen an existing WRITE pause without shortening its end.
Expiration clears the pause at its exact deadline; UNPAUSE clears it explicitly.

Forty-four native cases compare exact success/error replies. State tests cover
overlap, zero timeout, expiry boundaries and overflow boundaries. PAUSE/UNPAUSE
remain unadvertised until command admission, transaction timing, postponed-client
cleanup and expiration behavior are integrated. WRITE pause must also suppress
active/passive expiration; simply delaying write commands is insufficient.
No OCI build or new performance benchmark was run.

### Paused expiration visibility and retention (2026-12-02)

Added an engine expiration-pause flag, still awaiting server admission wiring.
While set, active key/hash-field cleanup leaves physical entries and accounting
unchanged. Expired keys still read as missing. Hashes with only expired fields
remain resident: EXISTS/TYPE see the hash, HLEN counts retained fields, HGET and
HGETALL hide expired fields, HSCAN filters them, and field TTL inspection returns
missing-field values. HRANDFIELD can return a retained expired field, matching
Redis's paused-expiration behavior. SORT hash-field lookups also honor deadlines.
Clearing the flag permits normal cleanup; stored deadlines are never shifted.

Hash reads filter fields directly without cloning or cleaning a temporary hash.
The native pause fixture generator now verifies 12 visibility observations,
retained DBSIZE/HLEN and cleanup after UNPAUSE. Engine tests check those results,
unchanged resident snapshots and memory usage during reads, and reclamation after
unpause. This does not yet expose CLIENT PAUSE/UNPAUSE: admission, postponed-client
handling and EXEC timing remain pending. No OCI build was started.

### WRITE-pause command classification (2026-12-02)

Added private command classification for pause admission. Generated metadata now
retains Redis's internal WRITE/MAY_REPLICATE property separately from public
COMMAND flags. EVAL-family inspection uses cached flags or the shebang without
compiling or executing Lua. Function calls inspect registered function flags.
Known definitions can override the static flags even for *_RO calls; missing
definitions, invalid shebangs and legacy scripts retain their command defaults.

Thirty-five live native cases observe whether WRITE pause actually blocks each
request, including ordinary reads/writes, SORT versus SORT_RO, management calls,
cached and uncached scripts, invalid Lua, missing definitions and Functions.
Tests compare the private classifier and ALL/WRITE/expired pause decisions against
those observations. Public pause admission still requires queue-time transaction
flags, pending-command retention and scheduler/EXEC integration. No OCI builds or
new performance benchmarks were run.

### Transaction pause classification (2026-12-02)

Transactions now accumulate the write classification when each command is
retained in the queue. Later Function replacement or SCRIPT FLUSH does not
reclassify that queue. Four native Redis observations cover both directions of
Function replacement and cached script removal, including EVALSHA_RO with a
write-flagged definition. Regression tests exercise the normal transaction
handler and verify that discarded queues reset the flag, read commands cannot
clear it, and commands omitted from invalidated queues cannot set it.

This supplies queue metadata for pause admission; CLIENT PAUSE/UNPAUSE remain
unadvertised until pending-client handling and scheduler/EXEC timing are wired.

### Paused command retention (2026-12-02)

The server now carries private pause state through its normal network dispatcher.
Its admission gate retains the command frame and remaining pipeline without
executing or incrementing counters. EXEC consults queue-time flags. Paused
clients report blocked transport state, remain distinct from CLIENT UNBLOCK's
collection waiters, and are preserved during Lua busy servicing. Socket closure
and ACL revocation still remove these clients; normal deferred servicing resumes
them after expiry or unpause. The event loop updates the expiration-pause flag
before periodic cleanup, and command admission refreshes it before execution.

Production-dispatch tests cover a read before a paused write, repeated retries,
one-time pipeline resumption, paused EXEC, ALL-mode reads and disconnects.
CLIENT PAUSE/UNPAUSE are still not publicly registered: request dispatch and
transaction-side pause timing remain outstanding. Deferred paused clients
currently share the one-millisecond retry loop with persistence backpressure.

### Public CLIENT PAUSE and UNPAUSE (2026-12-02)

Registered both commands with native command metadata, ACL categories and
NOSCRIPT behavior. Normal dispatch applies pause requests immediately; EXEC
stages them, permits its remaining commands to run, and publishes the resulting
pause only after persistence admission succeeds. Failed/deferred admission
restores expiration state and does not leak a pause that would block the retry.
UNPAUSE inside the same transaction can cancel a queued pause.

Live comparisons against Redis 8.2.11 cover RESP2/direct persistence and
RESP3/journal persistence: timeout/mode errors, command metadata, NOSCRIPT,
WRITE-mode pipeline retention, CLIENT UNBLOCK exclusion, transaction pauses,
ALL-mode expiry and physical-versus-logical hash-field expiration. Additional
checks cover explicit ACL grants and a dispatcher regression injects full
persistence backpressure before retrying a pause-and-write transaction.
These commands affect only the local shard and pause state is not persisted.
The one-millisecond deferred retry loop remains; no fresh performance claim is
made, and no OCI builds were started.

### CLIENT HELP discovery (2026-12-02)

Added CLIENT HELP with help text generated from the pinned Redis 8.2.11 source,
native metadata and ACL categories. Unlike most client administration commands,
HELP is allowed in Lua and Functions; its script dispatch returns the same help
array as ordinary requests and EXEC. The native reference text mentions client
features not yet implemented here; COMMAND INFO remains the implementation
inventory.

Live RESP2/direct and RESP3/journal comparisons verify exact help replies,
case handling, arity errors, COMMAND INFO, EXEC, EVAL, EVAL_RO and FCALL_RO.
The full core suite passed (361 tests, one ignored), as did strict Clippy and
format checks. No OCI builds or performance benchmarks were run.

### Access metadata groundwork (2026-12-02)

Captured 220 native Redis 8.2.11 observations across string/hash/list/set/zset
commands, LRU/LFU policies and CLIENT NO-TOUCH modes. Each case restores an
explicit idle-time or frequency baseline before one command and records the
source and destination metadata afterward. The deterministic LFU configuration
uses log factor zero and disables decay; another 256 observations cover every
counter value, including saturation.

The observations rule out touching on every internal engine lookup or only on
successful mutations. EXISTS, TYPE, expiry inspection, key scans and WATCH leave
metadata unchanged; DUMP and collection reads touch. A failed SET NX and a
wrong-type HGET touch too, while an arity rejection does not. NO-TOUCH suppresses
ordinary accesses and overwrites, but explicit TOUCH overrides it even from Lua.
RENAME and COPY create destination metadata with a fresh clock/default LFU count.

Added a private packed 24-bit access primitive with Redis's LRU clock wrapping,
LFU decay without mutation on inspection, probabilistic increments and saturation.
Its tests use native counter observations and the source's wrap/probability
boundaries. Storage integration, exact lookup hooks, transaction rollback,
RESTORE metadata, OBJECT dispatch and connection NO-TOUCH state remain pending;
these commands are not advertised as newly supported by this groundwork.

### Resident access metadata and TOUCH (2026-12-02)

Cached entries now keep access state in a resident wrapper, separate from the
Entry values sent through persistence mutations. Reads of metadata therefore
need no database writes. Existing-object replacement and hash-field cleanup
preserve the clock; deletion removes it with the entry, and new entries start
with the current execution clock/default LFU count. Recovery and incoming key
migration supply their current time when installing entries.

Transaction undo snapshots the resident wrapper, including access metadata.
Explicit touching lookups record their original state without changing WATCH
versions or adding persistence mutations. This allows a rejected transaction to
restore access counts before retrying. TOUCH now uses this path, including
duplicate-key visits; ordinary internal get/scan/routing paths remain unchanged.
Tests cover native TOUCH observations, access-only transactions, rejected
transactions containing access/write/unlink operations, deletion/recreation and
expiration cleanup.

Ordinary command lookup hooks, RESTORE IDLETIME/FREQ, OBJECT replies, LFU policy
configuration and CLIENT NO-TOUCH are still pending. LRU is the runtime default;
LFU state and transitions are exercised privately until configuration is wired.

### String-read access hooks (2026-12-02)

GET (including the direct network encoder), MGET, STRLEN, GETRANGE/SUBSTR and
DUMP now update resident access metadata at their lookup points. GET's type
check and encoding share one lookup. MGET's response-size preflight remains
non-touching, while each actual result lookup—including repeated keys—touches
once. Range parsing errors return before touching a key. EXISTS, TYPE, expiry
inspection and database scans continue using non-touching internal lookups.

Access-only transaction undo now records key/clock pairs separately from value
snapshots. Resident clocks use owner-thread interior mutation, letting read
handlers retain references without cloning values. Rollback reapplies access
snapshots after restoring values; tests cover reads before deletion/recreation,
reads after replacement, and newly created keys. Metadata writes do not affect
WATCH or persistence mutations. Native observations cover both access policies
and the private no-touch setting, with frequency-count tests for fast GET and
repeated MGET keys.

Collection and remaining write-command lookup hooks, public NO-TOUCH state,
OBJECT dispatch, RESTORE metadata and LFU policy configuration remain pending.

### Hash, scan and random-selection access hooks (2026-12-02)

Hash operations through the common collection dispatcher now touch resident
metadata, as does the in-place HSET path. HSCAN/SSCAN/ZSCAN and collection random
selection use touching lookups; global SCAN remains non-touching. Invalid scan
cursors fail before lookup, whereas invalid scan options touch an existing key.
Hash field/value pair arity and HINCRBY increment parsing now precede lookup and
type checking, matching newly captured native errors. Invalid stored numeric
hash values still touch the key before returning their runtime error.

Expanded native access fixtures to 248 command observations. Regression tests
compare metadata and errors for hash commands, collection scans and random hash
field selection under both policies and the private no-touch setting. Failed
hash persistence admission restores the prior access clock in both generic and
in-place paths, preventing frequency increments on retries; random set-pop
admission also restores its access checkpoint.

Other collection/write lookup paths, hash-field-expiration commands and
HINCRBYFLOAT still need access hooks. Public OBJECT, CLIENT NO-TOUCH, RESTORE
metadata and LFU configuration remain pending. No OCI builds were started.

### List lookup ordering and access counts (2026-12-02)

Single-key list commands and LMOVE/RPOPLPUSH now update access metadata, including
the optimized LSET path. Native observations distinguish index parsing after
lookup (LINDEX/LSET) from parsing before lookup (LRANGE/LTRIM/LREM and counted
pops). Missing keys short-circuit LINDEX/LSET before index parsing. Counted pop
parse errors now use Redis's positive-count error message.

The fixture corpus now contains 332 native command observations, including
invalid list arguments, absent keys and same-key moves. Same-key moves perform
two accesses; a missing source does not touch the destination. Rejected move
admission restores both keys' access checkpoints, and rejected in-place LSET
restores its clock before retry. Tests verify these cases and compare the
ordinary list paths under both policies and the private no-touch setting.

Blocking probes, multi-pop, set/zset and other write lookup hooks remain to be
completed before public access metadata commands can be advertised. No OCI
builds or performance benchmarks were run.

### Set membership, mutations and moves (2026-12-02)

Single-key set commands and SMOVE now update resident access metadata. The
optimized SADD/SREM paths count no-op commands but leave access untouched when
falling back to generic final-member deletion. Failed persistence admission
restores metadata before retrying. SMOVE looks up both keys before checking
whether the source exists, unlike LMOVE; same-key moves count two accesses even
when the requested member is absent.

Native fixtures now include 364 command observations. The expanded comparison
covers set membership, no-op writes and moves under both access policies and
the private no-touch setting. Regression coverage also checks optimized no-ops,
rejected SADD/SMOVE admission and final-member fallback. Set algebra and
intersection-cardinality access paths, sorted sets, blocking probes and other
remaining hooks are still pending, as are public OBJECT/NO-TOUCH commands.

### Set algebra and cardinality access metadata (2026-12-02)

Set union/intersection/difference and SINTERCARD now touch each source lookup,
including repeated inputs and inputs after a missing set. Store variants also
touch an existing destination when replacing it with a nonempty result, including
destinations that are also sources. Empty-result deletion avoids an extra
destination lookup. Store commands checkpoint distinct inputs and the destination
before execution, restoring their clocks on rejected persistence admission.

The native fixture corpus now has 416 observations. It covers repeated inputs,
missing-input cases, cardinality options and store/input overlap under both
policies and the private no-touch setting. These probes also caught and corrected
SINTERCARD's invalid-LIMIT error text. The retry regression checks two repeated
source lookups plus the overlapping destination lookup after successful retry.
Sorted sets and other remaining lookup hooks, public OBJECT/NO-TOUCH commands,
RESTORE metadata and LFU configuration are still pending. No OCI builds started.

### Sorted-set range validation (2026-12-02)

Sorted-set count, range, range-removal, and pop commands now validate bounds,
indices, options, and counts before key lookup, matching Redis 8.2.11. Invalid
score bounds report `ERR min or max is not a float`; invalid pop counts report
`ERR value is out of range, must be positive`. Regression coverage includes
missing keys and keys of the wrong type. Native access fixtures now contain
492 observations, including additional sorted-set cases. Sorted-set access
metadata hooks and ZADD option validation remain pending; these fixtures are
not yet evidence of complete sorted-set access-metadata parity.

### Single-key sorted-set access metadata (2026-12-02)

The common sorted-set command path now updates resident access metadata after
argument validation. ZADD validates all scores before lookup and reports native
errors for conflicting NX/XX/GT/LT options and multi-pair INCR. Single-item
ZINCRBY also updates metadata on no-op and NaN-result paths; failed mutation
admission restores the previous metadata so a retry counts once. The native
LRU/LFU/NO-TOUCH fixture test now includes all recorded single-key sorted-set
cases. Sorted-set algebra, range-store and multi-pop access behavior still need
separate auditing. Public OBJECT and CLIENT NO-TOUCH remain pending.

### Multi-key sorted-set access metadata (2026-12-02)

ZUNION, ZINTER, ZDIFF, ZINTERCARD and their store variants now count input
lookups, including duplicate inputs, before optional-argument validation as
Redis does. Invalid ZINTERCARD LIMIT values use the native error. Nonempty
store results count a destination lookup; empty-result deletion does not.
ZRANGESTORE validates ranges before source lookup and then tracks source and
nonempty-result destination accesses. Rejected persistence admission restores
all affected metadata, including overlapping source/destination keys. The native
fixture corpus contains 548 access observations. Multi-pop and blocking probes,
other command families, and public OBJECT/NO-TOUCH integration remain pending.

### Multi-pop access metadata (2026-12-02)

LMPOP and ZMPOP now track candidate lookups after validating options, including
wrong-type candidates. Searching stops at the first eligible key, so later keys
and duplicate names after that candidate are not accessed. Rejected persistence
admission restores prior access metadata. Native fixtures include surviving
multi-element collections, deletion of one-element collections, wrong types,
and invalid counts; the corpus now has 588 observations. Tests additionally
check that failed admission preserves complete resident entries and that a
successful retry increments the selected key once while leaving later keys
untouched. Blocking-pop probes remain a separate pending audit.

The native blocking implementation needs special handling: Redis 8.2.11
`blockingGenericZpopCommand` looks up the selected sorted set and then calls
`genericZpopCommand`, which performs another lookup. The list blocking path
pops directly after its initial lookup. A shared probe must therefore avoid
counting list accesses twice while preserving the sorted-set double lookup.

### Immediate blocking collection access (2026-12-02)

Immediate BLPOP/BRPOP/BLMPOP execution counts the selected list once, while
BZPOPMIN/BZPOPMAX/BZMPOP count the selected sorted set twice, matching the native
probe followed by generic pop. Wrong-type probes count once. BLMOVE and
BRPOPLPUSH count their initial source probe before the ordinary move lookups;
an overlapping source/destination therefore counts three times. Admission
rejection restores the initial source metadata as well as the delegated
operation's rollback; wrong-type errors retain native lookup side effects.
The native corpus contains 640 access observations. These checks cover
immediate execution, not the full socket wake-up lifecycle; wake-up-specific
access counts and public NO-TOUCH integration still need verification.

### String replacement access metadata (2026-12-02)

GETDEL, GETSET, SETNX, MSETNX and SETRANGE now track native key accesses.
GETSET counts the read and subsequent overwrite lookup; GETDEL and SETRANGE
count one lookup. Invalid range offsets are rejected before lookup, while
wrong-type errors retain the lookup's effect. MSETNX stops its existence scan
at the first existing key and, on success, counts duplicate keys created by
earlier pairs despite applying values atomically. Rejected persistence
admission restores existing-key metadata for replacement and deletion paths.
Native fixtures now contain 692 observations, including wrong-type strings
operations and duplicate MSETNX destinations. SET/GETEX, numeric string writes,
bitmap operations and other remaining lookup paths still need auditing.

### SET and GETEX access metadata (2026-12-02)

Plain SET, SETEX, PSETEX, extended SET options and GETEX now update access
metadata in native order. SET GET counts its read plus the write lookup unless
the read fails with WRONGTYPE; failed NX conditions retain their lookup effects.
SET validates expiry values before lookup, while GETEX performs lookup/type
checking before validating expiry values. Failed persistence admission restores
metadata, including both SET GET accesses. The native corpus now contains 760
observations. Numeric writes, MSET, bitmap and other remaining command families
still need access auditing; OBJECT/NO-TOUCH remain private groundwork.

### Numeric and append access metadata (2026-12-02)

INCR/DECR/INCRBY/DECRBY and APPEND now count native lookups, retaining access
side effects for stored-value validation and arithmetic overflow errors.
INCRBY/DECRBY validate increments before key type, including DECRBY's minimum
signed-integer rejection. INCRBYFLOAT looks up the key before validating its
increment; HINCRBYFLOAT validates the increment first, then looks up the hash.
Both floating paths now count accesses. Admission rejection restores metadata
for integer, floating and append writes, including no-op increments/appends.
The native fixture corpus contains 824 observations. This does not complete
MSET, bitmap, hash-field expiry, or the other outstanding access hooks.

### MSET access metadata (2026-12-02)

MSET shares atomic pair handling with MSETNX and now counts each access to an
existing key, including duplicate pairs. Newly created keys start at the native
initial metadata and receive accesses for later duplicate pairs. Counters are
updated only after successful admission; failed admission and transaction
rollback preserve complete resident entries. Invalid pair counts return native
MSET/MSETNX arity errors. The fixture corpus now contains 844 observations.
Bitmap, key-management and other outstanding access hooks remain pending.

### Bitmap access metadata (2026-12-02)

GETBIT, SETBIT, BITCOUNT, BITPOS, BITFIELD and BITFIELD_RO now update access
metadata after their argument validation. Valid no-op SETBIT/BITFIELD operations
still count accesses; malformed arguments do not. BITOP counts source lookups
including duplicates and the destination lookup for nonempty results, with no
extra destination access for empty-result deletion. Admission rejection restores
all affected metadata, including overlapping source/destination keys. The native
corpus now contains 1,020 observations across LRU/LFU and NO-TOUCH modes. This
remains internal groundwork; public OBJECT/NO-TOUCH and other lookup families
are still pending.

### Expiry, rename and copy access metadata (2026-12-02)

Expiry updates and PERSIST now count key lookups, including conditions that
prevent a write; expiry inspection commands remain non-touching. RENAME,
RENAMENX and COPY count source/destination lookups in native order. Successful
RENAME/COPY creates fresh destination access metadata even when replacing an
existing key; failed conditions retain lookup effects without resetting it.
Admission failure restores source and destination metadata, and transaction
rollback restores the previous values and counters after destination reset.
The native corpus contains 1,072 observations. Multi-database COPY remains
unsupported; these changes address access metadata within database 0 only.

### RESTORE access options (2026-12-02)

RESTORE now applies IDLETIME to LRU metadata and FREQ to LFU metadata after
successful admission. Replacement creates fresh metadata before applying the
policy-relevant option; repeated same-kind options use the final value. The
native signed scaling, 24-bit clock wrap and maximum signed IDLETIME case are
covered by captured fixtures. Existing-target lookup occurs before TTL/payload
validation, preserving native access effects on BUSYKEY and validation errors;
option-parse failures occur before lookup. Admission rejection and transaction
rollback restore prior values and metadata. The native corpus now contains
1,136 observations. Access metadata remains process-local rather than part of
PostgreSQL persistence records; public OBJECT and LFU configuration are pending.

### HyperLogLog and LCS access metadata (2026-12-02)

LCS now counts both input lookups before type and option validation, including
repeated names. PFADD, PFCOUNT, PFMERGE and PFDEBUG now track native lookups.
Multi-key HLL operations count each input once; PFMERGE additionally counts its
final destination lookup after validating all inputs. PFDEBUG conversion and
PFCOUNT cache writes restore metadata if engine admission fails, as do PFADD
and PFMERGE writes. Native validation failures retain their lookup side effects.
The native corpus now contains 1,228 observations. Other lookup families and
public OBJECT/NO-TOUCH integration remain outstanding.

### Geospatial access metadata (2026-12-02)

GEOPOS, GEOHASH and GEODIST now count their source lookup. GEOSEARCH and legacy
radius variants count source lookup before parsing search options, while
GEODIST validates units before lookup. GEOADD inherits the sorted-set access
path after coordinate validation. Nonempty stored searches count destination
lookup; empty-result deletion does not. Admission failure restores source and
destination metadata, including overlapping keys. The native corpus contains
1,312 observations. Public OBJECT/NO-TOUCH integration and remaining lookup
families are still outstanding.

### SORT access metadata (2026-12-02)

SORT/SORT_RO now track source and BY/GET pattern lookups, including repeated
references and hash-field patterns. STORE additionally tracks a nonempty-result
destination lookup. Failed STORE admission restores every dynamically accessed
key, including source/destination overlap; transaction rollback is also covered.
Numeric conversion errors are now reported after loading all BY values, as in
Redis, so later pattern lookups still occur. Native fixtures include reads,
stores, empty-result deletion and conversion errors, bringing the corpus to
1,364 observations. Hash-field expiry paths and public OBJECT/NO-TOUCH work
remain pending.

### Hash-field expiry access metadata (2026-12-02)

Hash-field expiry queries, setters and HPERSIST now count their hash lookup,
including native validation-error paths. HSETEX validates options before lookup;
HGETEX looks up the hash first. Failed write admission restores the previous
access metadata, including field removal and expiry removal. Local verification
passed 389 core tests (one ignored) and Clippy with warnings denied.

The native corpus also covers option words in ZINCRBY's increment position.
ZINCRBY now shares ZADD's option parsing before score validation, matching native
syntax errors without touching the key. The corpus contains 1,568 observations.
Public OBJECT/NO-TOUCH integration remains outstanding; these internal hooks do
not establish full Redis compatibility or current performance parity.


### CLIENT NO-TOUCH (2026-12-02)

Added CLIENT NO-TOUCH ON/OFF with native option parsing, arity errors, command
metadata/ACL categories and NOSCRIPT classification. CLIENT INFO/LIST expose the
T flag, and RESET clears the setting. Each pipeline command installs its client's
setting, while dispatch restores the previous engine context on return, including
nested servicing of other clients. EXEC uses its staged connection state for each
command and publishes it only after write admission; rejection rolls back access
metadata and the connection setting. Explicit TOUCH bypasses suppression.

Local tests cover independent clients, the RESP2 GET fast path, Lua read inheritance,
pipelined RESET, option errors, flags, and deferred EXEC retry. Native Redis 8.2.11
checks confirmed option parsing (including NUL termination), error preservation,
flags, RESET and rejection from Lua. Public OBJECT inspection, configurable LFU
policy and eviction remain outstanding. No OCI builds or new performance runs were
started for this change.


### OBJECT access inspection (2026-12-02)

Added OBJECT IDLETIME, FREQ and HELP to command discovery, validation, ACL
categories, Lua policy and engine execution. Inspection never touches access
metadata, and missing or expired keys return null before checking the policy.
FREQ computes decayed frequency without storing it under the internal LFU policy;
the public default remains LRU, so FREQ returns the native policy error for a
present key. Configurable LFU and eviction remain outstanding.

OBJECT is the first implemented command container with key-bearing subcommands.
Its key positions now participate in cluster routing, ACL key checks and COMMAND
GETKEYS/GETKEYSANDFLAGS. Tests cover missing/expired objects, non-mutating reads,
LFU decay, native policy errors, subcommand key discovery, cluster redirects and
RESP3/Lua dispatch. The native access corpus now contains 1,576 observations.
HELP reproduces the native text; ENCODING and REFCOUNT still need implementation
and are not advertised by COMMAND INFO.


### OBJECT REFCOUNT (2026-12-02)

Added OBJECT REFCOUNT with native command metadata, cluster key routing, Lua
classification and non-touching inspection. Each live resident object has one
owning dictionary entry; immutable payload sharing by persistence, COPY and
transaction snapshots does not add references to that resident. Missing or expired
keys return null. This matches Redis 8.2's distinct kvobj ownership for the supported
value types, rather than exposing internal Rust Arc counts.

The native comparison corpus now contains 1,720 observations, including REFCOUNT
on supported types, small/integer and large strings, copied hashes/strings, missing
keys, LRU/LFU policies and NO-TOUCH modes. Local tests also hold persistence and COPY
snapshots across transaction execution and check public RESP3 dispatch. OBJECT
ENCODING, configurable eviction and the broader remaining compatibility work are
still pending.

### Live OBJECT/NO-TOUCH extension verification (2026-12-02)

Added scripts/object_compatibility.py to the real PostgreSQL inspection runner.
The Redis 8.2.11 comparison checks OBJECT subcommand discovery/key flags, missing
keys and errors, native HELP, FREQ policy errors, REFCOUNT, idle clocks, independent
connections, Lua reads, ordered EXEC suppression changes, WATCH stability,
pipelined RESET and ACL command/key restrictions. Both RESP2/direct persistence
and RESP3/journal persistence passed against the locally built pgrx extension.

The same runs verify crash recovery after an explicit durability barrier: values
and ACL users survive, while resident access clocks reset. The barrier is the
existing durable ACL update path, which drains preceding data writes; PGFLARO.STATS
is currently unavailable once custom ACL users exist. The initial harness tried
that restricted stats endpoint and was corrected before the successful runs.

Successful logs: .local/object-live-resp2-final.log and
.local/object-live-resp3-final.log. Disposable servers were stopped by the runner.
This verifies the current documented volatile access-metadata behavior, not Redis
RDB metadata preservation, eviction support, or performance parity. No OCI builds
or remote benchmarks were started.

### Blocking wake-up access verification (2026-12-02)

The live OBJECT comparison now tests all eight blocking collection commands after
an actual socket wait, with CLIENT NO-TOUCH both enabled and disabled. BLMOVE and
BRPOPLPUSH cover successful moves, wrong-type destinations, TIMEOUT/ERROR unblock,
natural timeout and a retained pipeline read. Waiting and cancellation leave the
destination clock untouched; resumed lookups and the next pipelined command use
the blocked client's suppression setting.

BLPOP, BRPOP, BLMPOP, BZPOPMIN, BZPOPMAX and BZMPOP are awakened by RESTORE of an
aged, two-element collection. The remaining element makes the source clock
observable after the pop. Each protocol executes 32 scenarios against both the
extension and native Redis 8.2.11. RESP2/direct and RESP3/journal runs passed,
alongside the existing crash-recovery and client/ACL checks. No engine adjustment
was needed. Logs: .local/object-blocking-full-resp2.log and
.local/object-blocking-full-resp3.log. OBJECT ENCODING, eviction policy and other
previously listed compatibility gaps remain outstanding.

### CLIENT NO-EVICT connection state (2026-12-02)

Added CLIENT NO-EVICT ON/OFF with native option/arity errors, ADMIN/NOSCRIPT
command metadata, ACL categories and per-connection state. CLIENT INFO/LIST show
the e flag before T when both exemptions are enabled. RESET clears both flags.
EXEC stages changes until persistence admission succeeds, and DISCARD drops them.
The flag does not bypass explicit CLIENT KILL or existing output limits.

This implements connection-state compatibility under the current no-client-eviction
configuration. maxmemory-clients accounting, victim selection and eviction are
still unimplemented; this increment must not be reported as implementing that
mechanism. The stored flag is groundwork for that remaining requirement.

Verification: 398 core tests passed (one ignored), Clippy with warnings denied,
format/diff checks, and the local pgrx extension build. Native Redis 8.2.11 live
comparisons passed for RESP2/direct persistence and RESP3/journal persistence,
including errors, combined flags, RESET, EXEC/DISCARD, ACL grants/revocation,
NOSCRIPT and explicit kill. Existing inspection, blocking wake-up and crash-recovery
checks passed in those runs. Logs: .local/client-no-evict-resp2.log and
.local/client-no-evict-resp3.log. No OCI builds or benchmarks were started.

### Client-memory eviction index groundwork (2026-12-02)

Added a private client-memory index with Redis's 19 logarithmic size buckets,
FIFO order within each bucket, stable order for same-bucket updates, tail insertion
when changing buckets, and expected O(1) membership updates/removal. Selection
starts with the highest occupied bucket and triggers when accounted memory is
at or above the limit. Exempt entries remain in accounting but not candidate
lists; the caller supplies last measured usage, including native refresh/exemption
rules. The index handles disconnects and exhaustion of eligible candidates.

The limit model supports byte budgets and percentages, uses Redis's double-based
percentage calculation, applies the 128 KiB floor, and disables percentage-based
eviction when maxmemory is zero. An isolated C harness compiles the unmodified
Redis 8.2.11 getMemUsageBucket/getClientEvictionLimit functions to capture 190
bucket boundaries and 70 limits. A separate ordered model verifies 20,000 mixed
membership updates. All 401 core tests passed (one ignored), along with Clippy,
formatting and diff checks.

This is tested groundwork, not active client eviction. The network loop still
does not call the index; runtime CONFIG parsing/staging, registry accounting,
refreshing candidates before disconnect, blocked-client cleanup, and live pressure
comparisons remain required. The module's temporary dead-code allowance reflects
that pending integration. No OCI builds or benchmarks were started.

### Eviction registry ownership and disconnect groundwork (2026-12-02)

The client registry now optionally maintains the eviction index using the same
client-local allocation estimate as CLIENT INFO. Insertion/replacement, retention
and permanent removal update the index. Normal and Lua-busy socket servicing refresh
tracked memory after buffer changes. The default registry keeps tracking disabled.

Temporary command detachment now has an explicit method: it preserves accounting
and bucket order while removing the owner from socket/ID lookup maps. Candidate
selection skips detached owners without changing their order. The private pressure
handler refreshes each candidate, honors new exemptions or reduced allocations,
and closes selected sockets without flushing pending output. It also removes
blocked-client and deferred-work registrations. Runtime CONFIG staging, inclusion
of the active owner when enabling tracking, loop enforcement points, eviction
statistics and live configured-pressure comparisons remain outstanding.

Validation: 404 core tests passed (one ignored), Clippy with warnings denied,
formatting and diff checks. New real-socket tests verify detach/reinsert order,
replacement/retention accounting, EOF without queued replies, blocked/deferred
cleanup, exempt-client survival, and candidate refresh after shrink/exemption.
The broad index dead-code allowance was replaced with allowances only on the
still-unwired runtime control APIs. Client eviction is not publicly enabled yet.
No OCI builds or remote benchmarks were started.

### maxmemory-clients numeric parsing groundwork (2026-12-02)

Added parsing and canonical CONFIG value formatting for the private client-memory
limit model. Native fixtures cover byte suffixes, percentages, leading zeros,
signed/whitespace/malformed forms, embedded NUL, the 128-byte digit buffer boundary,
unsigned overflow and wrapped values. Redis attempts C-string memory parsing
before length-aware percentage parsing; some overflowing unsigned byte inputs
therefore become valid percentages after signed conversion. The implementation
preserves that observed behavior rather than using strict Rust integer parsing.

A small C shim preserves host strtoull behavior, including ERANGE acceptance and
empty-input EINVAL behavior. The 152 native Redis 8.2.11 fixtures carry their OS
provenance; empty/unit-only observations are compared only on the captured OS.
Linux ARM64 fixtures for those libc-dependent cases still need regeneration when
Linux testing resumes. Invalid values leave the prior stored limit unchanged in
the parser test. Runtime CONFIG dispatch/staging and eviction-loop enforcement
remain pending; this does not enable public client-memory limits yet.

Validation: 405 core tests passed (one ignored), Clippy with warnings denied,
format/diff checks, Python compilation and the local pgrx extension build. Logs:
.local/client-limit-parser-final-unit.log, .local/client-limit-parser-final-clippy.log,
and .local/client-limit-parser-extension.log. No OCI builds or remote benchmarks
were started.

### Authenticated cluster migration (2026-12-03)

MIGRATE now accepts AUTH and AUTH2, authenticating the destination before sending
an import or an expired-transfer FINISH fence. Repeated options preserve Redis's
username behavior: AUTH after AUTH2 replaces the password and retains the user.
Credentials are ephemeral and are not serialized into durable transfer intents;
retries must supply them again. A rejected AUTH cannot send an import frame.

Registered PGFLARO commands now accept explicit, durable, revocable ACL grants.
Destination transfer users need +pgflaro.import and +pgflaro.finish; imports also
check write-key permissions. Native +@all does not implicitly grant these
extension commands. The exact initial default ACL profile retains bootstrap
access. These extension-specific rules do not claim native module ACL parity.

Validation: 423 core tests passed (one ignored), Clippy with warnings denied,
formatting, Python compilation and diff checks. Local PostgreSQL integration
passed with RESP2/direct persistence and RESP3/journal persistence, including
wrong passwords, missing authentication, scoped keys, revoked grants, multi-key
COPY/REPLACE, destination restart, and authenticated expired-transfer recovery.
Six authentication cases also passed against Redis 8.2.11 in the native RESP3
cluster suite (64 total routing/transaction/authentication cases). The broader
RESP3 ACL inspection suite passed. Logs: .local/migrate-auth-unit.log,
.local/migrate-auth-clippy.log, .local/migrate-auth-direct.log,
.local/migrate-auth-native.log and .local/migrate-auth-acl.log.

Remaining migration gaps include native Redis RDB transfer interoperability,
credential support in the resharding CLI, execution inside Lua/EXEC, and batch
performance verification. No OCI builds or remote benchmarks were started.

### Authenticated resharding controller (2026-12-03)

The resharding CLI accepts --credentials-file, a separate JSON object mapping
shard IDs to password and optional username. Controller connections authenticate
per shard, and both ordinary MIGRATE calls and pending-transfer retries receive
the destination's AUTH/AUTH2 credentials. Invalid mappings are rejected before
connections; all endpoint identities and logins are checked before slot changes.
Passwords are not placed in bootstrap configuration or CLI argument values.

Local three-shard checks cover different named-user passwords on each shard,
password-only destination authentication, incorrect-login rejection, recovery of
an uncertain pending transfer after destination restart, idempotent completion,
and CLI credential-file loading. These checks extend the existing RESP2/direct
and RESP3/journal cluster integration suite. TLS and native Redis RDB transfer
interoperability remain incomplete. No OCI builds or benchmarks were started.

### CONFIG RESETSTAT (2026-12-03)

Implemented CONFIG RESETSTAT for the cumulative statistics currently exposed by
INFO: processed commands, received/rejected connections, evicted clients, and
network input/output bytes. Live connection counts, runtime configuration, data,
and operating-system CPU totals are preserved. Command metadata, ACL categories,
arity errors and NOSCRIPT behavior use the pinned Redis catalog.

Counters retain lifetime values internally with a reporting baseline. This keeps
EXEC's command-count rollback independent of reset publication and adds no lock
to normal counter increments. EXEC stages the baseline: later INFO commands in
the transaction see the reset, but persistence deferral does not publish it.

Native Redis 8.2.11 comparisons passed under RESP2/direct persistence and
RESP3/journal persistence, covering standalone reset, exact command/network-byte
counts, live connection preservation, error replies, Lua rejection, DISCARD and
INFO after a reset inside EXEC. The persistence-admission unit test also checks
that deferred EXEC preserves the old connection statistic and successful retry
publishes the reset. This does not add missing INFO fields/sections or CONFIG
REWRITE. No OCI builds or benchmarks were started.

Validation completed: 423 core tests passed (one ignored), Clippy with warnings
denied, formatting and diff checks, extension build and both native integration
runs. Logs: .local/resetstat-unit.log, .local/resetstat-clippy.log,
.local/resetstat-extension.log and .local/resetstat-native{2,3}.log. All disposable
PostgreSQL servers used by these integration checks were confirmed stopped.

### INFO server identity and uptime (2026-12-03)

INFO SERVER now reports arch_bits, process_id, run_id, tcp_port,
server_time_usec, uptime_in_seconds and uptime_in_days alongside redis_mode.
The run ID belongs to the serving listener lifetime, survives INFO context clones,
Lua, EXEC and CONFIG RESETSTAT, and changes when PostgreSQL restarts its serving
worker. Uptime uses a monotonic clock; server_time_usec reports wall-clock time.
No Redis version or build identity is fabricated.

Local native Redis comparisons verify field formats, endpoint port, wall-clock
units, day conversion, stable identity through RESETSTAT/Lua/EXEC, and changed
process/run identity after PostgreSQL crash recovery. Broader INFO sections remain
incomplete. No OCI builds or benchmarks were started.
