# Redis numeric command arguments

These unmodified fpconv sources were copied from Redis 8.2.11's `deps/fpconv`.
They carry the Boost Software License 1.0, retained in LICENSE.txt and source
headers. The build renames `fpconv_dtoa` to `pgcache_fpconv_dtoa` to avoid symbol
collisions. This is the allocation-free 24-byte conversion used for numeric Lua
command arguments after Redis's `double2ll` fast path.

SHA-256:

- fpconv_dtoa.c: 38f5d3f52e6c9487eab7c40ecd60f1387e1b19585d917602a3dd48558709814d
- fpconv_dtoa.h: 8aaf2fe7435b148760ebf1f24c1b6a0da204f35eda961e6f5106c7fb3fa4e6c7
- fpconv_powers.h: dc1f5da3d54ee64234384d89fcd567632d87966113aad88b52791196dc6bac66
- LICENSE.txt: c9bff75738922193e67fa726fa225535870d2aa1059f91452c411736284ad566
