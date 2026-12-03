FROM rust:1-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY Cargo.toml Cargo.lock* ./
COPY src ./src

# Releases are tagged without a version commit on main; the tag's version is injected here
# so the version endpoints and the startup log report it.
ARG VERSION=
RUN if [ -n "$VERSION" ]; then \
      sed -i "0,/^version = \".*\"/s//version = \"$VERSION\"/" Cargo.toml \
      && sed -i "/^name = \"aerolink\"\$/{n;s/^version = \".*\"/version = \"$VERSION\"/}" Cargo.lock; \
    fi

# The cargo registry and target/ live in BuildKit cache mounts: dependencies are
# reused between builds (and between the builder/test stages).
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release \
    && cp target/release/aerolink /usr/local/bin/aerolink


FROM builder AS test
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo test --release


FROM debian:bookworm-slim

LABEL org.opencontainers.image.description="Lavalink-v4-compatible audio node (Rust) (Lavalink-v4-kompatibel, Rust)"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --no-create-home appuser

COPY --from=builder /usr/local/bin/aerolink /usr/local/bin/aerolink

USER appuser
EXPOSE 2333

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD curl -fsS http://127.0.0.1:2333/v4/health || exit 1

ENTRYPOINT ["aerolink"]
