# Docker images

Images are published to [`ghcr.io/breathfm/aerolink`](https://github.com/orgs/BreathFM/packages/container/package/aerolink)
by GitHub Actions, with a build provenance attestation.

| Tag | Meaning |
|---|---|
| `latest` | Latest stable release |
| `1.2.3` | Exact release, immutable, recommended for production |
| `1.2` | Latest patch release of a minor version |
| `1` | Latest release of a major version (from 1.0 on) |
| `main` | Latest build of `main`, not released yet |
| `sha-<commit>` | Build of one specific commit on `main` |

The image is based on `debian:bookworm-slim`, runs as a non-root user, exposes port `2333` and includes a health check
against `/v4/health` (`aerolink healthcheck`, so the image needs no curl). On `docker stop` (SIGTERM) the node stops
accepting players, leaves its voice channels so clients can move their players elsewhere, and exits within 5 seconds.

```bash
docker pull ghcr.io/breathfm/aerolink:1.0.0
```
