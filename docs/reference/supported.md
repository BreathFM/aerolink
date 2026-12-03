# Supported features

## Supported

- Loading (`/v4/loadtracks`) for `http(s)` streams
- Player fields: `track`, `volume`, `paused`, `voice`, `noReplace`
- Events: `TrackStartEvent`, `TrackEndEvent`, `TrackExceptionEvent`, `TrackStuckEvent`, `WebSocketClosedEvent`
- `info`, `stats`, `decodetrack`
- Sessions including resume
- Rust and Songbird with DAVE support (Discord's end-to-end encryption for voice)

## Not supported

- Filters (accepted and ignored)
- Seek
- YouTube and other plugin sources
- Plugins
- `POST /v4/decodetracks`

The track encoding (`encoded`) is a format of its own and is not interchangeable with Lavalink tracks.

::: tip Need something on this list?
Run Lavalink next to aerolink and use each node for what it does best, see [Run alongside Lavalink](/guide/lavalink).
:::
