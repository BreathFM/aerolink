# Configuration

aerolink is configured with environment variables only. An unset or empty variable uses its default; a value that does
not parse (or an interval of `0`) stops the node at startup with an error instead of being replaced silently.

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
| `VOLUME_VARIANTS` | `true` | Amplify and encode once per volume level and distribute via passthrough |
| `MAX_VARIANTS_PER_STREAM` | `16` | Volume variants per stream at most; further volumes share the nearest one |
| `SHARED_TRANSCODE` | `true` | Convert MP3/AAC/FLAC to Opus once per stream |
| `MAX_LATENCY_MS` | `7500` | Upper limit of the distance to live: more queued audio (a burst after a long stall) is cut back to `STREAM_CUSHION_MS`, inside the gap |
| `STREAM_WARMUP_MS` | `0` | Discard audio right after connecting (drops the Icecast burst) |
| `ALLOWED_HOSTS` | empty | Comma-separated host names that may resolve to internal addresses |
| `ALLOW_PRIVATE_HOSTS` | `false` | Disable SSRF protection entirely (not recommended) |
| `RUST_LOG` | `info,songbird=warn` | Log level |

## SSRF protection

Clients can ask the node to load any `http(s)` URL. To keep that from reaching internal services (loopback, private
networks, cloud metadata), hosts that resolve to private addresses are rejected. If your stream host legitimately resolves
to an internal address on your server, allow it explicitly:

```bash
ALLOWED_HOSTS=stream.example.com
```

`ALLOW_PRIVATE_HOSTS=true` switches the protection off completely and is not recommended.
