# REST API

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

`/v4/diagnostics` and the `/v4/admin/*` routes are aerolink additions; everything else follows the Lavalink v4 protocol.

## Resume

Sessions can be resumed after a WebSocket drop. aerolink buffers up to 512 events for a resuming client, like Lavalink.
