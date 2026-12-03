# Build from the repository root:
# PG 17 (default):
# docker build --platform linux/arm64 -f deploy/cnpg/Dockerfile -t REGISTRY/pg-flaro:17.11-0.1.0 .
# PG 18:
# docker build --platform linux/arm64 -f deploy/cnpg/Dockerfile \
#   --build-arg PG_MAJOR=18 \
#   --build-arg PG_BUILD_IMAGE=postgres:18-bookworm \
#   --build-arg CNPG_BASE_IMAGE=ghcr.io/cloudnative-pg/postgresql:18-system-bookworm \
#   -t REGISTRY/pg-flaro:18-0.1.0 .
# PG 19:
# docker build --platform linux/arm64 -f deploy/cnpg/Dockerfile \
#   --build-arg PG_MAJOR=19 \
#   --build-arg PG_BUILD_IMAGE=postgres:19-bookworm \
#   --build-arg CNPG_BASE_IMAGE=ghcr.io/cloudnative-pg/postgresql:19-system-bookworm \
#   -t REGISTRY/pg-flaro:19-0.1.0 .
ARG PG_MAJOR=17
ARG PG_BUILD_IMAGE=postgres:17.11-bookworm
ARG CNPG_BASE_IMAGE=ghcr.io/cloudnative-pg/postgresql:17.11-202610260819-system-bookworm@sha256:9cf9466e674a794aee83693b9c28d8b3103d612a943bf144117a718b97b9d1db
ARG RUST_TOOLCHAIN=1.99.1

FROM ${PG_BUILD_IMAGE} AS build
ARG PG_MAJOR
ARG RUST_TOOLCHAIN
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential clang libclang-dev llvm libssl-dev pkg-config \
    postgresql-server-dev-${PG_MAJOR} curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o /tmp/rustup.sh \
    && sh /tmp/rustup.sh -y --profile minimal --default-toolchain ${RUST_TOOLCHAIN} \
    && rm /tmp/rustup.sh
ENV PATH="/root/.cargo/bin:${PATH}"
WORKDIR /src
COPY Cargo.toml Cargo.lock Makefile ./
COPY crates ./crates
COPY vendor ./vendor
RUN make install FEATURES=journal-prototype \
    PG_CONFIG=/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config DESTDIR=/stage

FROM ${CNPG_BASE_IMAGE}
COPY --from=build /stage/ /
USER 26
