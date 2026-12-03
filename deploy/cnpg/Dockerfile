# Build multi-arch (linux/amd64, linux/arm64) from the repository root:
# PG 17 (default):
# docker buildx build --platform linux/amd64,linux/arm64 -f deploy/cnpg/Dockerfile -t REGISTRY/pg-flaro:17-0.1.0 .
# PG 18:
# docker buildx build --platform linux/amd64,linux/arm64 -f deploy/cnpg/Dockerfile \
#   --build-arg PG_MAJOR=18 \
#   --build-arg PG_BUILD_IMAGE=postgres:18-trixie \
#   --build-arg CNPG_BASE_IMAGE=ghcr.io/cloudnative-pg/postgresql:18-system-trixie \
#   -t REGISTRY/pg-flaro:18-0.1.0 .
# PG 19:
# docker buildx build --platform linux/amd64,linux/arm64 -f deploy/cnpg/Dockerfile \
#   --build-arg PG_MAJOR=19 \
#   --build-arg PG_BUILD_IMAGE=postgres:19-trixie \
#   --build-arg CNPG_BASE_IMAGE=ghcr.io/cloudnative-pg/postgresql:19-system-trixie \
#   -t REGISTRY/pg-flaro:19-0.1.0 .
ARG PG_MAJOR=17
ARG PG_BUILD_IMAGE=postgres:17-bookworm
ARG CNPG_BASE_IMAGE=ghcr.io/cloudnative-pg/postgresql:17.12-system-bookworm
ARG RUST_TOOLCHAIN=1.99.1

FROM ${PG_BUILD_IMAGE} AS build
ARG PG_MAJOR
ARG RUST_TOOLCHAIN
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential clang libclang-dev llvm libicu-dev libssl-dev pkg-config \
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
