# Docker images

Images are published to [`ghcr.io/breathfm/aerolink`](https://github.com/orgs/BreathFM/packages/container/package/aerolink)
by GitHub Actions, with a build provenance attestation.

| Tag | Meaning |
|---|---|
| `latest` | Latest build of `main` or the latest release |
| `1.2.3` | Exact release, immutable, recommended for production |
| `1.2` | Latest patch release of a minor version |
| `sha-<commit>` | Build of one specific commit on `main` |

The image is based on `debian:bookworm-slim`, runs as a non-root user, exposes port `2333` and includes a health check
against `/v4/health`.

```bash
docker pull ghcr.io/breathfm/aerolink:1.0.0
```
