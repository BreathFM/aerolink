# Operations

## Health

`GET /v4/health` needs no authentication, so Docker health checks and load balancers can use it.
`200` means the node accepts players, `503` means drain mode. The official image already ships a health check.

## Drain mode

For maintenance, stop new players from landing on a node without touching running ones:

```bash
curl -X POST -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/admin/drain     # no new players
curl -X POST -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/admin/undrain   # accept players again
```

In drain mode the node reports full load to the client, so new players go to other nodes. Running players stay.

## Stats and diagnostics

```bash
curl -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/stats          # load, players, capacity
curl -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/diagnostics    # dropouts and skipped audio
```

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Container exits right away with `NODE_PASSWORD is not set` | The password is required; set `NODE_PASSWORD`. |
| `Host could not be resolved` or a blocked host when loading a stream | The SSRF protection rejects hosts that resolve to private addresses. Add the host to `ALLOWED_HOSTS`. |
| Client gets `401` | The `Authorization` header or client password does not match `NODE_PASSWORD`. |
| New players land on another node | The node is in drain mode (`/v4/health` returns `503`); call `POST /v4/admin/undrain`. |
| Short audible gaps | Check `GET /v4/diagnostics` and the log for `Source stalled`. Stalls longer than `STREAM_CUSHION_MS` are audible; raise it (up to about 6000). `Player had no audio` without a stalled source points to a CPU at its limit. |
| Audio runs too far behind live | Lower `STREAM_CUSHION_MS` (and `MAX_LATENCY_MS`); this makes longer source stalls audible. |
