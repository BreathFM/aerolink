# Releasing

Releases are created from GitHub Actions, similar to `nx release`; no local tooling is needed.

1. Merge your changes into `main` with Conventional Commit titles.
2. Open **Actions → Release → Run workflow** and pick `patch`, `minor` or `major`. Choose `custom` and enter a version to set it
   exactly (for example `1.0.0`). Tick *prerelease* for a pre-release.
3. The workflow then:
   - calculates the next version from the latest `v*` tag,
   - runs the tests, builds the image and pushes `X.Y.Z`, `X.Y`, `X` and `latest` to GHCR with a build provenance attestation
     (a pre-release, for example `custom` with `1.1.0-rc.1`, gets only its exact tag),
   - only then creates the annotated tag `vX.Y.Z` (no commit: `main` is protected, the version is injected into the image
     build), so a failed build leaves no tag behind,
   - creates the GitHub release.

## Release notes

The notes are generated from the commit messages since the previous tag with [git-cliff](https://git-cliff.org), the same
way `nx release` writes a changelog. They contain:

- the changes grouped into **Features**, **Fixes**, **Performance**, **Refactors**, **Documentation** and **Chores**, each with
  its scope, pull request and author,
- **New contributors**: everyone whose first pull request ships in this release,
- **Thank you**: all contributors of the release (bots are left out),
- the `docker pull` command for the exact version.

There is no `CHANGELOG.md` file; the [releases page](https://github.com/BreathFM/aerolink/releases) is the changelog.

## Caching

Image builds use the GitHub Actions cache (`type=gha`) shared between pull requests, `main` and releases, so unchanged
dependency layers are not rebuilt. The docs build caches npm packages.
