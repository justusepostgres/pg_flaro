# pg_flaro Lua source pin

Derived from crates.io lua-src 551.0.2 (MIT). Only the Lua 5.1.5 source tree used
by this workspace is included; requesting other interpreter versions fails.
Upstream Rust build logic and Lua license notices are retained.

Local changes implement host-controlled read-only tables: a zero-initialized
field in Table, assignment/raw assignment/metatable guards, and the host-only
lua_pgflaro_freeze API. The error text matches Redis 8.2.11. This enforcement is
in the VM and C API, so rawset, table operations and ordinary assignments obey
the same restriction. There is deliberately no script-visible unfreeze API.

The workspace patch pins these sources for mlua's vendored build. Do not replace
this with stock lua-src without retaining the protections and running the Lua
sandbox tests. This is not the full Redis Lua fork: additional runtime libraries,
random behavior and other Redis-specific patches still need audit. The parser
always accepts source text rather than undumping bytecode, including calls made
through load/loadstring.

Bundled lua_bit.c from Redis 8.2.11 deps/lua/src; upstream SHA-256
`78e10247b33d0db026cbe906d19b4bd3636840f195a63e93ce08c5dee9fb578a`. The original MIT
license notice remains in the file.

Bundled lua_struct.c from Redis 8.2.11 deps/lua/src; upstream SHA-256
`57bc18e91a747a846ba76c070d9213452283c0ed9e652861ee7fabf87d590878`. The original MIT
license notice remains in the file.

Bit rotate operations mask the complementary shift count to avoid C undefined
behavior for zero/32-bit rotations while preserving Redis results.

Bundled lua_cmsgpack.c from Redis 8.2.11 deps/lua/src; upstream SHA-256
`0d2fd82fb47fc247a0e6f0a287f5429e81b7eb6735665e8d851bfb109961640d`. Its original
MIT license notice is retained. Packing buffers use Lua-owned userdata anchored
on the stack instead of direct allocator calls; failed growth, encoding errors
and final string-allocation errors cannot leak external buffers or dereference
NULL. Growth temporarily retains both userdata allocations and counts against
our VM limit. Decoding is bounded to 128 nested values to protect the C stack.
These memory/depth limits are implementation policies, not Redis resource parity.

Bundled lua_cjson.c from Redis 8.2.11 deps/lua/src; upstream SHA-256
`20bcf34ee652800d41d769847022315d2e04beffb5c3070b8321f0e7f69d0054`; original license notices retained.

Bundled strbuf.c from Redis 8.2.11 deps/lua/src; upstream SHA-256
`46f386f1640d436a1fe03b4150e6be5751114e9f5de007ef231774e06ac95ebd`; original license notices retained.

Bundled strbuf.h from Redis 8.2.11 deps/lua/src; upstream SHA-256
`830ab40b6da9ae6aa2d53452720be83b1e1ff7f02899739a1b1b288e15182362`; original license notices retained.

Bundled fpconv.c from Redis 8.2.11 deps/lua/src; upstream SHA-256
`29f80d82e6356f2110eb2721cdcaad4dd49f80463774334d747ffd882c4c05df`; original license notices retained.

Bundled fpconv.h from Redis 8.2.11 deps/lua/src; upstream SHA-256
`61cb0f044e1dfccfcda0908b9330da250d386454e95acda4bf78b2188fc64070`; original license notices retained.

CJSON buffers are Lua-owned userdata retained through configuration/scratch
userdata environments. Each call rebinds its buffer context to the active Lua
thread; no saved stack index or dead coroutine is used for persistent buffers.
Explicit frees clear the environment reference, and GC handles all error paths.
External malloc/realloc, abort-on-allocation-failure and buffer finalizers have
been removed. Number-conversion scratch memory also uses Lua userdata; decimal
locale state is thread-local. Unsupported locales and size overflow raise Lua
errors instead of aborting. Encode/decode recursion is capped at 128 levels even
when the CJSON configuration requests a higher limit. These memory/depth policies
differ from Redis resource limits; ordinary configuration/format behavior is
covered by native fixtures, including coroutine use and buffer mode changes.

pgflaro_random.c replaces the platform-dependent Lua math generator with the
48-bit linear congruential sequence used by Redis (multiplier 0x5deece66d,
increment 11). State is VM-owned userdata shared by random/randomseed closures,
not process-global C state. It retains draw-before-validation, seed coercion,
interval arithmetic and default state. Overflow in interval width uses explicit
unsigned arithmetic rather than undefined signed C overflow. The Lua argument
conventions derive from the bundled MIT-licensed Lua 5.1 math library.

The VM supports a host-owned polling context shared by all Lua coroutines.
Polling can stop execution; once stopped, every following bytecode dispatch
raises until the host clears the context. Interruption bypasses user xpcall
handlers, including C handlers, so protected calls cannot continue execution or
produce handler side effects after cancellation. The callback returns before
Lua raises, avoiding longjmp across Rust frames. Host install/clear APIs use no
Lua allocation or stack operations; Rust scope cleanup removes pointers on both
normal return and unwinding. Native C library calls are not preempted mid-call.

A host-only argument setter replaces the pre-existing KEYS/ARGV slots after
both arrays have been prepared. It does not allocate or change the global
read-only flag, and applies the normal GC table barriers to both assignments.
Per-call argument arrays are installed after recursive sealing so scripts can
modify their contents without modifying the global bindings.

The base pcall implementation also follows Redis's error-table compatibility
rule: on failure, a string or numeric `err` field replaces the table; otherwise
the field remains an additional result. xpcall retains its normal behavior.
This runs on the native stack rather than allocating an intermediate Lua table
while handling an error. Native Redis fixtures cover trailing nils and error
tables with missing, boolean, numeric and string fields.

pgflaro_errors.c provides host-only protected execution and error capture. A
private registry marks internal wrapper identities without exposing debug APIs.
Error field assignment runs in a trusted Lua helper with Redis-compatible
err_handler_def line locations, preserving error metamethod behavior. C raising
wrappers keep user tail-call frames intact. Full userdata host failures pass
through unchanged for mlua to propagate errors/panics. These APIs are installed
through protected Function::call boundaries and are not script capabilities.
