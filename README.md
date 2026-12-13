# aerolink

[![Docker image](https://github.com/BreathFM/aerolink/actions/workflows/docker.yml/badge.svg)](https://github.com/BreathFM/aerolink/actions/workflows/docker.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-4ccdc9.svg)](LICENSE)

📖 **Documentation: https://breathfm.github.io/aerolink/**

Audio node in Rust for Discord radio bots. It speaks the Lavalink v4 protocol (the part radio bots need), so it is a
drop-in replacement: in your bot only the node URI and password change. Your existing client keeps working unchanged,
including reconnect, resume and node failover.

## Highlights

- **Radio-first.** Built for 24/7 stations: one upstream connection per stream, no matter how many servers listen.
- **Cheap to run.** Opus passthrough, a single shared MP3/AAC → Opus conversion and one encode per volume level instead of one per guild.
- **Gapless.** Track changes on chained Ogg streams (AzuraCast, Liquidsoap) do not interrupt playback.
- **Drop-in.** Lavalink v4 REST and WebSocket protocol, including resume, so existing clients just need a new URI.
- **Operable.** Health endpoint, drain mode for maintenance, diagnostics and capacity-aware stats.
- **Small.** One static Rust binary in a slim Debian image, runs as a non-root user.

## How it works

```mermaid
flowchart LR
    S["Icecast / AzuraCast<br/>stream"] -->|"one HTTP connection per URL"| H
    subgraph aerolink
        H["Hub<br/>(Ogg pages, gapless joins)"]
        T["Shared transcoder<br/>MP3/AAC/FLAC → Opus"]
        V["Volume variants<br/>(one per level)"]
        H --> T --> V
    end
    V -->|"Opus passthrough"| G1["Guild A"]
    V --> G2["Guild B"]
    V --> G3["Guild C"]
    B["Your bot<br/>(Lavalink v4 client)"] <-->|"REST + WebSocket"| aerolink
```

## What is different from Lavalink

- **One stream per URL and node.** All guilds that listen to the same station share a single HTTP connection. The Ogg
  container is distributed page by page; late joiners get the headers and join at the next clean page boundary.
- **Chained Ogg streams (track changes) without a gap.** AzuraCast/Liquidsoap appends a new logical Ogg stream for every
  track. Symphonia ends the track at that boundary, so the bot would have to restart it. The hub joins the streams into one
  continuous stream (same serial, headers of the following stream dropped, granule position continued, EOS flag removed).
- **MP3/AAC/FLAC are converted to Opus once per stream** (decode, high-quality resampling to 48 kHz, Opus encoder) and then
  passed through to all guilds like an Opus mount. Without this, every guild would decode, resample and encode on its own.
  The conversion was verified against a real MP3 mount: waveform correlation 0.99 with the original, identical spectral
  peaks, level within ±0.2 dB. If a format cannot be converted, the stream is distributed raw (players decode on their own).
  Can be disabled with `SHARED_TRANSCODE=false`. Measured CPU cost: about 1.4 % of one core per converted stream (FFT
  resampler instead of sinc: 4.1 % → 1.4 %), independent of the number of guilds. Opus mounts need only about 0.8 % in
  passthrough.
- **Volume variants.** Bots usually start guilds at a volume below 100, but Opus passthrough only applies at 100 %. Instead of
  every player decoding, scaling and encoding on its own, there is **one** variant per stream and volume level: decode,
  amplify and encode once, then pass through to all guilds with that level. Levels are quantized in 0.5 dB steps (inaudible),
  so volumes like 50 and 51 share a variant. Volume changes silently switch the player to the matching variant (no track-end
  event). Measured: −12.01 dB for an expected −12.00 dB, correlation 0.996. For converted streams the variants take the
  decoded audio straight from the converter and only encode, and the base stream pauses while no guild plays it directly
  (four volumes on one station: about 40 % less CPU). Can be disabled with `VOLUME_VARIANTS=false`
  (Songbird then scales per player).
- **Voice channel bitrate.** The client can pick the mount that matches the channel bitrate (smallest mount that reaches it;
  Opus on a tie) and append `#br=<kbit/s>` to the URL if the mount is above it. The node then encodes that variant only at
  the channel bitrate (e.g. 64 instead of 128 kbit/s), which saves upload bandwidth per guild. The fragment is never sent to the
  stream server; a target bitrate at or above `OPUS_BITRATE` is ignored (it would not help).
- **Steady playout.** Every station is played from one buffer that sits `STREAM_CUSHION_MS` (4 s) behind live and hands
  out audio in exact real time: never faster, never slower. Source stalls up to that long are not heard; the burst that
  follows only refills the buffer. After a longer stall the station goes on at the same distance to live, and whatever
  the source sends beyond `MAX_LATENCY_MS` (7.5 s) is cut inside the gap. There are no pauses to refill.
- **Players never hold up Discord.** Songbird reads up to 16 guilds on one thread. A player keeps a reserve of 100 ms;
  should it run dry, it gets 20 ms of silence at once instead of blocking the other guilds, and plays on seamlessly.
- **Capacity in the stats.** `stats.cpu.cores` and `memory.reservable` are the container (cgroup) limits. A client can
  distribute new players accordingly, e.g. `weight = sqrt(cores × RAM in GiB)`: a node with 3 cores / 4 GB gets about 2.4× as
  many players as one with 1 core / 2 GB. If a node fails, the others take over everything.
- **Opus passthrough.** For Ogg Opus mounts (48 kHz, stereo) at volume 100, Songbird hands the Opus packets to Discord
  without decoding, resampling or re-encoding. This is lossless and the cheapest path. At volume ≠ 100 or for non-Opus sources
  each guild decodes, scales and re-encodes.
- **Drain mode for maintenance.** `POST /v4/admin/drain` rejects new players and reports full load to the client so new
  players go to other nodes; running ones stay. `POST /v4/admin/undrain` reverts it.
- **`GET /v4/health`** without authentication for Docker health checks and load balancers: `200` = accepts players,
  `503` = drain mode.
- **Resume** with buffered events (up to 512), like Lavalink.
- Rust/Songbird with DAVE support (Discord's end-to-end encryption for voice).

## Quick start

```
export NODE_PASSWORD=<random password>   # required, no default
docker run -e NODE_PASSWORD --ulimit rtprio=10 --ulimit nice=30 -p 2333:2333 ghcr.io/breathfm/aerolink:latest
```

Or without Docker: `cargo run --release` (needs `cmake` and a C compiler for the Opus library).

| Variable | Default | Meaning |
|---|---|---|
| `NODE_PASSWORD` | – (required) | Password for REST and WebSocket |
| `NODE_BIND` | `0.0.0.0:2333` | Listen address |
| `PLAYER_UPDATE_INTERVAL_SECONDS` | `5` | Interval of `playerUpdate` messages |
| `STATS_INTERVAL_SECONDS` | `60` | Interval of `stats` messages |
| `TRACK_STUCK_THRESHOLD_MS` | `10000` | Silence from upstream before `TrackStuckEvent` is sent |
| `OPUS_BITRATE` | `128000` | Bitrate when re-encoding is needed (also for the MP3→Opus conversion) |
| `STREAM_CUSHION_MS` | `4000` | Distance to the live position every stream is played at. Source stalls up to this long stay inaudible; after a longer one the stream continues where the source is, without a pause to refill. `0` = no buffer (only for testing) |
| `AUDIO_PRIORITY` | `realtime` | Scheduling priority of the node's threads: `realtime` (falls back to `high`), `high` (nice −10, only helps within the same container) or `normal`. Keeps other busy programs from delaying the audio; needs `ulimits: {rtprio: 10, nice: 30}` in Docker, otherwise a warning is logged |
| `OPUS_COMPLEXITY` | `5` | Opus encoder complexity 0–10; each step above costs noticeably more CPU (7 needs about a third more than 5) for a barely audible improvement; 4 needs about a quarter less than 5 |
| `IDLE_INGEST_TIMEOUT_SECONDS` | `15` | Close the upstream connection when nobody listens anymore |
| `VOLUME_VARIANTS` | `true` | Amplify/encode once per volume level and distribute via passthrough |
| `MAX_VARIANTS_PER_STREAM` | `16` | Volume variants per stream at most; further volumes share the nearest one |
| `SHARED_TRANSCODE` | `true` | Convert MP3/AAC/FLAC to Opus once per stream |
| `MAX_LATENCY_MS` | `7500` | Upper limit of the distance to live: more queued audio (a burst after a long stall) is cut back to `STREAM_CUSHION_MS`, inside the gap |
| `STREAM_WARMUP_MS` | `0` | Discard audio right after connecting (see Latency, burst) |
| `ALLOWED_HOSTS` | empty | Comma-separated host names that may resolve to internal addresses (e.g. `stream.example.com` if the name resolves internally on your server) |
| `ALLOW_PRIVATE_HOSTS` | `false` | Disable SSRF protection entirely (not recommended, prefer `ALLOWED_HOSTS`) |
| `RUST_LOG` | `info,songbird=warn` | Log level |

## Usage

### 1. Run the node

```yaml
# docker-compose.yml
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

GitHub Actions builds the image on every push to `main` and publishes it to GHCR
(tags: `latest` for the newest release, `x.y.z`, `main`, `sha-<commit>`). Check it with `curl http://localhost:2333/v4/health` (returns `200`).

### 2. Connect your bot

aerolink speaks the Lavalink v4 protocol. Any Lavalink v4 client connects as it would to a normal Lavalink server;
only the URI and password change:

| Setting | Value |
|---|---|
| Host / URI | `http://aerolink:2333` (or `ws://…`, depending on the client) |
| Password | the value of `NODE_PASSWORD` |
| Path | `/v4/websocket` (default) |

Tested with the Java [lavalink-client](https://github.com/lavalink-devs/lavalink-client). Other v4 clients
(e.g. Lavalink4J, Shoukaku, Wavelink) should work as long as they only use the features listed below; there are no tests for them yet.

```java
// lavalink-client (Java)
client.addNode(new NodeOptions.Builder()
        .setName("aerolink")
        .setServerUri("http://aerolink:2333")
        .setPassword(System.getenv("AEROLINK_PASSWORD"))
        .build());
```

Playback: load a stream via `/v4/loadtracks?identifier=https://…` and give the `encoded` value to the player, just like with
Lavalink. Reconnect, resume and node switching of the client work unchanged.

### 3. Run alongside Lavalink

aerolink does not have to replace Lavalink completely. Register both nodes in the same client and split the work:

- **aerolink** for radio / Icecast / AzuraCast streams (`http(s)`): one upstream per URL, Opus passthrough, shared transcoding.
- **Lavalink** for everything aerolink cannot do: YouTube & co. (plugins), seek, filters.

The client distributes new players by load. To keep radio streams on aerolink, select the node explicitly for those tracks
in your bot (e.g. via a preferred node) instead of letting the client choose freely. If a node fails, the client switches to another one as usual.

### 4. Maintenance

```
curl -X POST -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/admin/drain     # no new players
curl -X POST -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/admin/undrain   # accept players again
curl -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/stats                   # load, players, capacity
```

### 5. Build it yourself

```
docker build -t aerolink .                 # image
docker build --target test .               # unit tests only
cargo run --release                        # without Docker (needs cmake + a C compiler)
```

## What is supported

Loading (`/v4/loadtracks`) works for `http(s)` streams only. Player: `track`, `volume`, `paused`, `voice`, `noReplace`;
events: `TrackStart/End/Exception/Stuck`, `WebSocketClosed`; plus `info`, `stats`, `decodetrack`, sessions including resume.
**Not** supported: filters (ignored), seek, YouTube & co., plugins, `POST /v4/decodetracks`.
The track encoding (`encoded`) is a format of its own and is not interchangeable with Lavalink tracks.

## Latency and dropouts (measured on a real AzuraCast stream)

- The source delivers Ogg pages of **about 1 s**. This gives a base latency of about 1 s, independent of the player.
- Icecast sends a **burst** of about 1.1 s of already played data on connect. It acts as a natural buffer; with
  `STREAM_WARMUP_MS=1500` it is discarded (about 1.1 s less latency, but no cushion anymore).
- The source delivers **irregularly**: in 150 s there were repeated gaps of 2–3 s between pages, followed by bursts. Without a
  buffer the simulation showed about 0.45 s of silence, with a 0.5 s cushion none. The likely cause was high CPU load on the
  AzuraCast server itself.
- `GET /v4/diagnostics` counts dropouts (player had to wait for data = audible silence) and skipped audio.
- Timer lateness (20 ms clock) on the test server stayed below 6 ms even during a CPU-heavy JVM start-up, so bot start-up is not
  the cause of stuttering.

## Test status

Verified (automated or by smoke test against a real stream):
- Ogg parsing, renumbering and CRC (unit tests)
- A late joiner parses the shared Opus stream and reads packets; the stream is fetched only once
  (`TEST_STREAM_URL=… cargo test late_joiner -- --ignored`)
- REST, WebSocket (`ready`, `playerUpdate`, events), resume, drain, health, auth, SSRF protection

**Not verified yet** (needs a real bot in a voice channel):
- The voice connection to Discord including DAVE
- Whether Opus passthrough takes effect in practice
- Interplay with the Java client in the bot (reconnect, node switching)
- The statements about CPU, RAM and sound quality. There are no measurements; before switching, run one node alongside
  Lavalink with a few test guilds and compare CPU/RSS (`GET /v4/stats`, `docker stats`).

## REST API

All routes except `/v4/health` require the `Authorization: <NODE_PASSWORD>` header.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v4/health` | Health check without auth: `200` accepts players, `503` drain mode |
| `GET` | `/version` | Node version |
| `GET` | `/v4/info` | Node info |
| `GET` | `/v4/stats` | CPU, memory, players, capacity |
| `GET` | `/v4/diagnostics` | Dropout and skipped-audio counters |
| `GET` | `/v4/loadtracks?identifier=<url>` | Resolve an `http(s)` stream |
| `GET` | `/v4/decodetrack?encodedTrack=<track>` | Decode a track |
| `GET` | `/v4/websocket` | Events, `playerUpdate` and `stats` |
| `PATCH` | `/v4/sessions/{session}` | Configure resuming |
| `GET` | `/v4/sessions/{session}/players` | List players |
| `GET` `PATCH` `DELETE` | `/v4/sessions/{session}/players/{guild}` | Read, update or destroy a player |
| `POST` | `/v4/admin/drain` | Reject new players |
| `POST` | `/v4/admin/undrain` | Accept players again |

## Docker image tags

Images are published to [`ghcr.io/breathfm/aerolink`](https://github.com/orgs/BreathFM/packages/container/package/aerolink).

| Tag | Meaning |
|---|---|
| `latest` | Latest stable release |
| `1.2.3` | Exact release, immutable, recommended for production |
| `1.2` | Latest patch release of a minor version |
| `1` | Latest release of a major version (from 1.0 on) |
| `main` | Latest build of `main`, not released yet |
| `sha-<commit>` | Build of one specific commit on `main` |

## Releasing

Releases are created from GitHub Actions, similar to `nx release`; no local tooling is needed.

1. Merge your changes into `main` through a pull request with a [Conventional Commit](https://www.conventionalcommits.org) title (`feat: …`, `fix: …`, `docs: …`, `perf: …`, `refactor: …`, `chore: …`). Pull requests are squash merged, so the title is the commit message.
2. Open **Actions → Release → Run workflow** and pick `patch`, `minor` or `major`. Choose `custom` and enter a version to set it exactly (e.g. `1.0.0`). Tick *prerelease* for a pre-release.
3. The workflow then:
   - calculates the next version from the latest `v*` tag,
   - runs the tests, builds the image and pushes `X.Y.Z`, `X.Y`, `X` and `latest` to GHCR with a build-provenance attestation
     (a pre-release, e.g. `custom` with `1.1.0-rc.1`, gets only its exact tag),
   - only then creates the annotated tag `vX.Y.Z` (no commit; `main` is protected and the version is injected into the image
     build), so a failed build leaves no tag behind,
   - creates the GitHub release.

The release notes are generated from the commits since the previous tag (via [git-cliff](https://git-cliff.org), configured in `cliff.toml`), like `nx release`: grouped into features, fixes, performance, refactors, docs and chores, each with its pull request and author, followed by **New contributors** (first pull request ships in this release) and a **Thank you** list, plus the `docker pull` command. There is no `CHANGELOG.md` file; the releases page is the changelog.

Image builds use the GitHub Actions cache, shared between pull requests, `main` and releases. Pushing a `v*` tag by hand also builds and publishes the image, but does not create a release.
Every push to `main` publishes `main` and `sha-<commit>`; `latest` only moves with a stable release.
Pull requests only run the tests. Dependabot keeps crates, actions (pinned by commit SHA), the base images and the docs
dependencies up to date.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Container exits right away with `NODE_PASSWORD is not set` | The password is required; set `NODE_PASSWORD`. |
| `Host could not be resolved` or a blocked host when loading a stream | The SSRF protection rejects hosts that resolve to private addresses. Add the host to `ALLOWED_HOSTS`. |
| Client gets `401` | `Authorization` header or client password does not match `NODE_PASSWORD`. |
| New players land on another node | The node is in drain mode (`/v4/health` returns `503`); call `POST /v4/admin/undrain`. |
| Short audible gaps | Check `GET /v4/diagnostics` and the log for `Source stalled`. Stalls longer than `STREAM_CUSHION_MS` are audible; raise it (up to about 6000). `Player had no audio` without a stalled source points to a CPU at its limit. |
| Stutter while other programs keep the CPU busy | Look for `Audio threads run with realtime priority` at startup. If a warning about the audio priority shows instead, add `ulimits: {rtprio: 10, nice: 30}` to the container (the image runs as a normal user, so `cap_add: [SYS_NICE]` alone does not help). |
| Audio runs too far behind live | Lower `STREAM_CUSHION_MS` (and `MAX_LATENCY_MS`); this makes longer source stalls audible. |

## Contributing

Issues and pull requests are welcome. `main` is protected: changes need one approval and a passing build, and are squash merged. Please use a Conventional Commit title (it feeds the release notes) and make sure the
tests pass: `docker build --target test .` or `cargo test`. CI runs the same tests on every pull request.

## License

[MIT](LICENSE)
