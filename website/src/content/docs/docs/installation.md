---
title: Installation
description: Build pg_flaro from source for PostgreSQL 17, 18, and 19, install native ARM64 archives, or deploy with CloudNativePG.
---

## Prerequisites

- **PostgreSQL 17, 18, or 19** with server development headers and `pg_config`
- **Rust 1.99.1+** (with `pgrx` pinned to `0.20.1`; `cargo-pgrx` is **not** required because extension SQL is explicit and maintained manually)
- A C/C++ compiler toolchain (`clang`, `libclang`, and `llvm-ar`) (used by `pgrx` bindings/C macros and the native `long double` arithmetic helper)
- Python 3 (for running integration and differential test suites)

## Build from Source

Clone the repository and build/install against your PostgreSQL 17, 18, or 19 installation (`Makefile` auto-detects the major version from `PG_CONFIG`):

```sh
git clone https://github.com/justusepostgres/pg_flaro.git
cd pg_flaro

cargo test --locked
make build PG_CONFIG=/path/to/postgresql/bin/pg_config
make install PG_CONFIG=/path/to/postgresql/bin/pg_config
```

To target a specific PostgreSQL major version directly with Cargo, pass `--no-default-features --features pg17` (or `pg18`, `pg19`) alongside `PGRX_PG_CONFIG_PATH`.

To include journal-mode persistence (`pg_flaro.journal = on`), pass `FEATURES=journal-prototype`:

```sh
make install FEATURES=journal-prototype PG_CONFIG=/path/to/postgresql/bin/pg_config
```

`make install` copies the shared library (`pg_flaro.so` on Linux, `pg_flaro.dylib` on macOS), control files, and SQL scripts into the target PostgreSQL directories without editing `postgresql.conf` or restarting the server. Use `DESTDIR=/staging/path` to stage files for packaging.

## Native ARM64 Archive

From an extracted native Linux ARM64 archive (verified on Debian 12 with PostgreSQL 17.11; `manifest.json` records file checksums):

```sh
PG_CONFIG=/path/to/postgresql/bin/pg_config
install -m 755 pg_flaro.so "$("$PG_CONFIG" --pkglibdir)/pg_flaro.so"
install -m 644 pg_flaro.control pg_flaro_journal.control \
  pg_flaro--0.1.0.sql pg_flaro_journal--0.1.0.sql \
  "$("$PG_CONFIG" --sharedir)/extension/"
```

The native archive includes journal support. Enable `pg_flaro.journal = on` and create both `pg_flaro` and `pg_flaro_journal` extensions in your database to use journal mode.

:::note
Schema revisions require a fresh installation; in-place upgrades across incompatible schema revisions are not supported yet.
:::

## CloudNativePG & Container Image

Multi-arch (`linux/amd64` and `linux/arm64`) CloudNativePG images for PostgreSQL 17, 18, and 19 are published to GHCR by CI (`ghcr.io/justusepostgres/pg_flaro:17`, `:18`, `:19`, plus versioned tags on releases). The repository also includes the container build and sample cluster manifests under `deploy/cnpg/`:

- [`deploy/cnpg/Dockerfile`](https://github.com/justusepostgres/pg_flaro/blob/main/deploy/cnpg/Dockerfile) — builds both `pg_flaro` and `pg_flaro_journal` from source into a multi-arch (`amd64` + `arm64`) CNPG base image (defaults to PostgreSQL 17; override `PG_MAJOR`, `PG_BUILD_IMAGE`, and `CNPG_BASE_IMAGE` for PostgreSQL 18 or 19).
- [`deploy/cnpg/cluster.yaml`](https://github.com/justusepostgres/pg_flaro/blob/main/deploy/cnpg/cluster.yaml) — two-instance CNPG `Cluster` with `shared_preload_libraries`, journal write-behind GUCs, a `managed.services.additional` primary Service on port `6380` (`selectorType: rw`), and an ingress `NetworkPolicy`.
- [`deploy/cnpg/sharded.yaml`](https://github.com/justusepostgres/pg_flaro/blob/main/deploy/cnpg/sharded.yaml) — three independent CNPG clusters configured for [Redis Cluster Mode](../redis-cluster/) with synchronous replication.

Keep a PostgreSQL-version-prefixed image tag (such as `17.11-0.1.0`) when pinning an immutable digest (`:17.11-0.1.0@sha256:...`), as CNPG validates the PostgreSQL version from the tag. See [`deploy/cnpg/README.md`](https://github.com/justusepostgres/pg_flaro/blob/main/deploy/cnpg/README.md) for planned-promotion results, CNI `NetworkPolicy` isolation notes, and the deployment checklist.

## Non-Persistent Local Development Harness

For rapid protocol testing without PostgreSQL, run the standalone in-memory RESP server:

```sh
cargo run -p pg-flaro-core --bin memory-server -- 6380
```
