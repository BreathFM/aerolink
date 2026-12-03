FROM rust:1-bookworm AS chef

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*
RUN cargo install cargo-chef --locked --version ^0.1

WORKDIR /app


# Only the dependency list goes into the recipe, so the dependency layer below stays cached until
# Cargo.toml or Cargo.lock change. Cache mounts would not survive on CI runners, image layers in the
# GitHub Actions cache do.
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo chef prepare --recipe-path recipe.json


FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json \
    && cargo chef cook --release --locked --tests --recipe-path recipe.json

COPY Cargo.toml Cargo.lock ./
COPY src ./src

# Releases are tagged without a version commit on main; the tag's version is injected here
# so the version endpoints and the startup log report it.
ARG VERSION=
RUN if [ -n "$VERSION" ]; then \
      sed -i "0,/^version = \".*\"/s//version = \"$VERSION\"/" Cargo.toml \
      && sed -i "/^name = \"aerolink\"\$/{n;s/^version = \".*\"/version = \"$VERSION\"/}" Cargo.lock; \
    fi

RUN cargo build --release --locked


FROM builder AS test
RUN cargo test --release --locked


FROM debian:bookworm-slim

LABEL org.opencontainers.image.description="Lavalink-v4-compatible audio node in Rust"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --no-create-home appuser

COPY --from=builder /app/target/release/aerolink /usr/local/bin/aerolink

USER appuser
EXPOSE 2333

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD ["aerolink", "healthcheck"]

ENTRYPOINT ["aerolink"]
