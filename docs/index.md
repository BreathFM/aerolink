---
layout: home

hero:
  name: aerolink
  text: Audio node for Discord radio bots
  tagline: A Lavalink v4 compatible node written in Rust. One upstream stream per URL, shared across every server.
  image:
    src: /logo.svg
    alt: aerolink
  actions:
    - theme: brand
      text: Get started
      link: /guide/getting-started
    - theme: alt
      text: How it works
      link: /guide/how-it-works
    - theme: alt
      text: GitHub
      link: https://github.com/BreathFM/aerolink

features:
  - icon: 📡
    title: One stream per URL
    details: All guilds that listen to the same station share a single HTTP connection to your stream server.
  - icon: 🔁
    title: Gapless track changes
    details: Chained Ogg streams from AzuraCast and Liquidsoap are joined, so a new track never restarts playback.
  - icon: ⚡
    title: Opus passthrough
    details: MP3, AAC and FLAC are converted to Opus once per stream and handed to every guild without re-encoding.
  - icon: 🔌
    title: Drop-in for Lavalink v4
    details: Existing clients only need a new URI and password. Reconnect, resume and node failover keep working.
  - icon: 🛠️
    title: Built to operate
    details: Health endpoint, drain mode, diagnostics and container-aware capacity stats.
  - icon: 🐳
    title: Ready-made image
    details: Published to GHCR from GitHub Actions on every release, with a build provenance attestation.
---
