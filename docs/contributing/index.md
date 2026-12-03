# Contributing

Issues and pull requests are welcome at [BreathFM/aerolink](https://github.com/BreathFM/aerolink).

## Pull requests

- `main` is protected: changes go through a pull request that needs one approval and a passing `build` check.
- Pull requests are **squash merged**, so the pull request title becomes the commit message on `main`.
- Use a [Conventional Commit](https://www.conventionalcommits.org) title (`feat: …`, `fix: …`, `docs: …`, `perf: …`,
  `refactor: …`, `chore: …`). The release notes are generated from these titles.

## Development

```bash
cargo test                     # needs cmake and a C compiler
docker build --target test .   # the same tests in Docker, as CI runs them
```

## Docs

The documentation lives in `docs/` and uses [VitePress](https://vitepress.dev).

```bash
cd docs
npm ci
npm run dev
```

It is deployed to GitHub Pages whenever `docs/` changes on `main`.

## First contribution

New contributors are welcomed by name in the release notes of the release that ships their first pull request.
