# Getting started

aerolink is a single container. You need Docker (or Rust, if you prefer to build it yourself) and a password.

## Run with Docker

```bash
export NODE_PASSWORD=<random password>   # required, there is no default
docker run -e NODE_PASSWORD --ulimit rtprio=10 --ulimit nice=30 -p 2333:2333 ghcr.io/breathfm/aerolink:latest
```

Check that it is up:

```bash
curl http://localhost:2333/v4/health   # 200 = accepts players
```

## Run with Docker Compose

```yaml
services:
  aerolink:
    image: ghcr.io/breathfm/aerolink:latest
    restart: unless-stopped
    environment:
      NODE_PASSWORD: ${AEROLINK_PASSWORD:?set me}   # required, no default
      # ALLOWED_HOSTS: stream.example.com           # only if the stream host resolves internally
    ulimits:
      rtprio: 10   # lets the audio threads run with real-time priority (AUDIO_PRIORITY)
      nice: 30     # fallback: nice -10 if real-time is not possible
    ports:
      - "2333:2333"
```

::: tip Pin a version in production
`latest` is the newest stable release, `main` the newest unreleased build. Use an exact tag such as `1.0.0` for production, see [Docker images](/reference/docker).
:::

## Build from source

```bash
cargo run --release
```

This needs `cmake` and a C compiler for the Opus library. To build the image yourself:

```bash
docker build -t aerolink .           # image
docker build --target test .         # unit tests only
```

## Next steps

- [Connect your bot](/guide/connect) to the node
- [Run it alongside Lavalink](/guide/lavalink) if you also need YouTube and filters
- Review the [configuration](/guide/configuration) options
