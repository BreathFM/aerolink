# aerolink

[![Docker image](https://github.com/BreathFM/aerolink/actions/workflows/docker.yml/badge.svg)](https://github.com/BreathFM/aerolink/actions/workflows/docker.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-4ccdc9.svg)](LICENSE)

**A Lavalink replacement built for Discord radio bots.** It plays 24/7 internet radio (Icecast, AzuraCast, any `http(s)`
stream) to many servers at once and does the audio work once per station instead of once per guild. It speaks the
Lavalink v4 protocol, so your bot keeps its client: only the node URI and password change.

📖 **Documentation: https://breathfm.github.io/aerolink/**

## Why use it

Lavalink treats every guild as its own player: 200 guilds listening to 20 stations mean 200 connections to the stream
server and 200 decoders and encoders running the same audio. aerolink shares the work per station:

| | Lavalink | aerolink |
|---|---|---|
| Connections to the stream server | one per guild | **one per station** |
| MP3/AAC → Opus conversion | one per guild | **one per station** (~1.2 % of a core) |
| Guilds at a lower volume (e.g. 50 %) | encoded per guild | **one encode per volume level**, shared |

On top of that:

- **No dropouts from shaky sources.** Every station plays from a steady buffer 4 s behind live, in exact real time.
  Stalls of the stream server up to 4 s are not heard, and playback never speeds up or slows down.
- **Gapless track changes** on chained Ogg streams (AzuraCast, Liquidsoap).
- **Opus stations at 100 % go straight through** to Discord, without decoding or re-encoding.
- **No stutter under load.** The audio threads run with real-time priority, so other busy programs on the server do
  not delay them.

Measured: 200 guilds on 20 stations at three volume levels ran on **a single CPU core** (about two thirds of it) for
two minutes without a single dropout, also with another program at full load on the same core.

**Use it** for radio streams. **Keep Lavalink** for YouTube, Spotify, search, seeking and filters. Both can run side by
side in the same client ([how](https://breathfm.github.io/aerolink/guide/lavalink)).

## Quick start

```yaml
# docker-compose.yml
services:
  aerolink:
    image: ghcr.io/breathfm/aerolink:latest
    restart: unless-stopped
    environment:
      NODE_PASSWORD: ${AEROLINK_PASSWORD:?set me}   # required
    ulimits:
      rtprio: 10   # real-time priority for the audio threads
      nice: 30
    ports:
      - "2333:2333"
```

```
docker compose up -d
curl http://localhost:2333/v4/health   # 200 = ready
```

The log should show `Audio threads run with realtime priority`. Then point your Lavalink v4 client at the node:

| Setting | Value |
|---|---|
| URI | `http://aerolink:2333` |
| Password | the value of `NODE_PASSWORD` |

Load a station with `/v4/loadtracks?identifier=https://…` and play it like any Lavalink track. Reconnect, resume and
node failover keep working.

## How it works

```mermaid
flowchart LR
    S["Radio stream<br/>(Icecast / AzuraCast)"] -->|"one connection<br/>per station"| P
    subgraph aerolink
        P["Steady buffer<br/>4 s behind live"] --> T["MP3/AAC → Opus<br/>once per station"]
        T --> V["One encode<br/>per volume level"]
    end
    V -->|"Opus passthrough"| G1["Guild A"]
    V --> G2["Guild B"]
    V --> G3["Guild C"]
```

More: [how it works](https://breathfm.github.io/aerolink/guide/how-it-works) ·
[configuration](https://breathfm.github.io/aerolink/guide/configuration) ·
[operations and troubleshooting](https://breathfm.github.io/aerolink/guide/operations) ·
[REST API](https://breathfm.github.io/aerolink/reference/rest-api)

## What it does not do

Only `http(s)` streams: no YouTube & co., plugins, filters or seeking. Use Lavalink for those
([full list](https://breathfm.github.io/aerolink/reference/supported)). Tracks encoded by aerolink are not
interchangeable with Lavalink tracks.

## Contributing

Issues and pull requests are welcome. See the [contributing guide](https://breathfm.github.io/aerolink/contributing/)
and [how releases work](https://breathfm.github.io/aerolink/contributing/releasing).

## License

[MIT](LICENSE)
