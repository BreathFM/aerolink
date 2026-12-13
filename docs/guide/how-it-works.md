# How it works

```text
 Icecast / AzuraCast stream
            │  one HTTP connection per URL
            ▼
 ┌──────────────────────────── aerolink ────────────────────────────┐
 │  Hub  ──►  Shared transcoder  ──►  Volume variants (one / level)  │
 │  Ogg pages   MP3/AAC/FLAC → Opus                                  │
 └───────────────────────────────┬───────────────────────────────────┘
                                 │ Opus passthrough
                 ┌───────────────┼───────────────┐
              Guild A         Guild B         Guild C

 Your bot (Lavalink v4 client) ◄── REST + WebSocket ──► aerolink
```

## One stream per URL and node

All guilds that listen to the same station share a single HTTP connection. The Ogg container is distributed page by page;
late joiners get the headers and join at the next clean page boundary.

## Gapless track changes

AzuraCast and Liquidsoap append a new logical Ogg stream for every track. Symphonia ends the track at that boundary, so the
bot would have to restart it. The hub joins the streams into one continuous stream: same serial, headers of the following
stream dropped, granule position continued, EOS flag removed.

## Shared transcoding

MP3, AAC and FLAC are converted to Opus once per stream (decode, high-quality resampling to 48 kHz, Opus encoder) and then
passed through to all guilds like an Opus mount. Without this, every guild would decode, resample and encode on its own.

- Verified against a real MP3 mount: waveform correlation 0.99 with the original, identical spectral peaks, level within ±0.2 dB.
- Measured CPU cost: about 1.4 % of one core per converted stream, independent of the number of guilds. Opus mounts need only about 0.8 % in passthrough.
- If a format cannot be converted, the stream is distributed raw and players decode on their own. Disable with `SHARED_TRANSCODE=false`.

## Volume variants

Bots usually start guilds at a volume below 100, but Opus passthrough only applies at 100 %. Instead of every player decoding,
scaling and encoding on its own, there is **one** variant per stream and volume level: decode, amplify and encode once, then
pass through to all guilds with that level.

Levels are quantized in 0.5 dB steps (inaudible), so volumes like 50 and 51 share a variant. A volume change silently
switches the player to the matching variant without a track-end event. Disable with `VOLUME_VARIANTS=false`.

For a converted stream (MP3, AAC, FLAC) the converter hands its decoded audio straight to every variant, so a variant only
encodes: no second decoding, and the sound goes through lossy encoding only once. The base stream itself is only encoded
while a guild plays it directly; when all guilds are on variants it pauses. With four volumes on one station that is about
40 % less CPU than decoding the base stream again for every variant. A variant of an Opus upstream still decodes it.

Each variant costs an encoder thread, so a stream has at most `MAX_VARIANTS_PER_STREAM` of them. Beyond that a player
shares the nearest existing variant. A difference of up to 1 dB is left alone; a larger one the player applies itself,
which takes it off passthrough: Songbird then decodes and encodes again for that guild alone, which costs about twice a
whole variant. A variant is cheaper than even one such guild, hence the default of 16.

A voice channel bitrate below `OPUS_BITRATE` (`#br=64` and the like) also needs a variant, even at 100 % volume. If most
channels run at the Discord default of 64 kbps, `OPUS_BITRATE=64000` saves that second encoding: the base stream then
already matches and goes straight to the players.

## Steady playout

Sources deliver unevenly: many send seconds of audio at once and then nothing for a while. Each station therefore has
one buffer, its playout, in front of everything else. For a converted stream it holds the compressed source packets
ahead of the decoder; for an Opus upstream the Ogg pages. Everything behind it (base stream, volume variants, players)
runs at its pace and has no buffer of its own.

- At the start the playout waits until `STREAM_CUSHION_MS` (default 4 s) has arrived, then hands out the audio in exact
  real time. The station then plays 4 s behind live, and a stall of up to 4 s only empties the buffer: nothing is heard,
  and the burst that follows fills it up again.
- A longer stall is a gap. Once audio is back the playout waits for half the cushion, then drops whatever is queued
  beyond the cushion and plays on 4 s behind live again. The jump falls into the gap that was heard anyway.
- If more than `MAX_LATENCY_MS` (7.5 s) ever piles up, it is cut back to the cushion.

Playback speed never changes, and there is no pause to refill a buffer: the distance to live stays between 2 and 7.5 s
over any running time.

A player keeps a reserve of 100 ms of pages. Songbird reads every guild of a mixer thread (up to 16) on that same
thread, so a player that waited for a late page would hold up all the others. A player whose reserve ran dry therefore
gets 20 ms of Opus silence at once and plays on as soon as the reserve is back; sequence numbers and granule positions
are shifted so the demuxer sees one continuous stream. A player that fell behind (its mixer did not read for a while)
skips back to its reserve the same way.

## Upstream reconnect

If a live stream that was already playing breaks off (read error, stall, the server closes the connection), the node
reconnects up to three times with a backoff of 1, 2 and 4 seconds. The players stay subscribed and continue once data
arrives again. A connection that held for a minute resets the counter.

## Priority under load

Every 20 ms each guild needs its next packet. When other programs keep the CPUs busy, a normal thread can wait several
milliseconds to run after its timer fired, and those waits become audible stutter in Discord even though there is CPU
time left overall. At startup the node therefore gives all its threads (converter, variants and Songbird's mixers, which
send the packets) real-time priority (`AUDIO_PRIORITY=realtime`, round robin at priority 10). They then run as soon as
they wake up, before every normal process and across containers; they only need a fraction of a core, so the other
programs barely notice. The kernel keeps 5 % of every second for normal processes in any case.

In Docker the image runs as a normal user, which may use real-time scheduling only up to the container's `rtprio`
limit. It therefore needs `ulimits: {rtprio: 10, nice: 30}` (`--ulimit rtprio=10 --ulimit nice=30`); `cap_add:
[SYS_NICE]` alone does not reach a non-root process. Without the limits the node falls back to nice −10, which needs
the `nice` limit, and otherwise logs a warning. A higher nice value alone would not help against other containers: the
kernel first splits the CPU between containers and only then by nice within each.

## Capacity

`stats.cpu.cores` and `memory.reservable` are the container (cgroup) limits. A client can distribute players accordingly,
for example with `weight = sqrt(cores × RAM in GiB)`: a node with 3 cores and 4 GB gets about 2.4× as many players as one
with 1 core and 2 GB.

## Latency and dropouts

Measured on a real AzuraCast stream:

- The source delivers Ogg pages of about 1 s, so the base latency is about 1 s, independent of the player.
- Icecast sends a burst of about 1.1 s of already played data on connect. It acts as a natural buffer; `STREAM_WARMUP_MS=1500` discards it (about 1.1 s less latency, no cushion).
- The source delivers irregularly: gaps of 2–3 s followed by bursts. Without a buffer the simulation showed about 0.45 s of silence, with a 0.5 s cushion none.
- `GET /v4/diagnostics` counts dropouts and skipped audio.

## Test status

**Verified:** Ogg parsing, renumbering and CRC (unit tests); a late joiner parsing the shared Opus stream with the stream fetched
only once; REST, WebSocket, resume, drain, health, auth and SSRF protection.

**Not verified yet** (needs a real bot in a voice channel): the voice connection to Discord including DAVE, whether Opus
passthrough takes effect in practice, the interplay with the Java client (reconnect, node switching), and the CPU, RAM and
sound-quality figures under real load.
