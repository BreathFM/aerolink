# Releasing

Releases are created from GitHub Actions, similar to `nx release`; no local tooling is needed.

1. Merge your changes into `main` with Conventional Commit titles.
2. Open **Actions → Release → Run workflow** and pick `patch`, `minor` or `major`. Choose `custom` and enter a version to set it
   exactly (for example `1.0.0`). Tick *prerelease* for a pre-release.
3. The workflow then:
   - calculates the next version from the latest `v*` tag,
   - creates the annotated tag `vX.Y.Z` on `main` (no commit: `main` is protected, the version is injected into the image build),
   - runs the tests, builds the image and pushes `X.Y.Z`, `X.Y` and `latest` to GHCR with a build provenance attestation,
   - creates the GitHub release.

## Release notes

The notes are generated from the commit messages since the previous tag with [git-cliff](https://git-cliff.org), the same
way `nx release` writes a changelog. They contain:

- the changes grouped into **Features**, **Fixes**, **Performance**, **Refactors**, **Documentation** and **Chores**, each with
  its scope, pull request and author,
- **New contributors**: everyone whose first pull request ships in this release,
- **Thank you**: all contributors of the release,
- the `docker pull` command for the exact version.

There is no `CHANGELOG.md` file; the [releases page](https://github.com/BreathFM/aerolink/releases) is the changelog.

## Caching

Image builds use the GitHub Actions cache (`type=gha`) shared between pull requests, `main` and releases, so unchanged
dependency layers are not rebuilt. The docs build caches npm packages.
