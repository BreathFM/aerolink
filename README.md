# aerolink

Audio-Node in Rust für Discord-Radio-Bots. Er spricht das Lavalink-v4-Protokoll (den Teil, den Radio-Bots brauchen), ist also ein
Drop-in-Ersatz: Im Bot ändert sich nur die Node-URI und das Passwort, der bestehende Client mit Reconnect, Resume,
Node-Wechsel und `LAVALINK_PREFERRED_NODES` arbeitet unverändert weiter.

## Was anders ist als bei Lavalink

- **Ein Stream pro URL und Node.** Alle Guilds, die denselben Sender hören, teilen sich eine einzige HTTP-Verbindung. Der
  Ogg-Container wird seitenweise verteilt; wer später dazukommt, bekommt die Header und steigt an der nächsten sauberen
  Seitengrenze ein.
- **Verkettete Ogg-Streams (Titelwechsel) ohne Lücke.** AzuraCast/Liquidsoap hängt bei jedem Titel einen neuen logischen Ogg-Stream an.
  Symphonia beendet den Track an dieser Grenze, der Bot müsste ihn neu starten. Der Hub fügt die Streams zu einem durchgehenden
  zusammen (gleiche Serial, Header des Folgestreams verworfen, Granule fortlaufend, EOS-Flag entfernt).
- **MP3/AAC/FLAC werden einmal pro Stream nach Opus umgewandelt** (Dekodieren, hochwertiges Resampling auf 48 kHz, Opus-Encoder)
  und danach wie ein Opus-Mount per Passthrough an alle Guilds verteilt. Ohne das würde jede Guild selbst dekodieren, resamplen
  und enkodieren. Die Umwandlung wurde gegen den echten MP3-Mount geprüft: Wellenform-Korrelation 0,99 zum Original, gleiche
  Spektralspitzen, Pegel ±0,2 dB. Lässt sich ein Format nicht umwandeln, wird der Stream roh verteilt (Player dekodieren selbst).
  Abschaltbar mit `SHARED_TRANSCODE=false`. CPU-Bedarf gemessen: etwa 1,4 % eines Kerns pro umgewandeltem Stream (FFT-Resampler statt
  Sinc: 4,1 % → 1,4 %), unabhängig von der Zahl der Guilds. Opus-Mounts brauchen im Passthrough dagegen nur etwa 0,8 %.
- **Lautstärke-Varianten.** Der Bot startet Guilds standardmäßig mit Lautstärke 25 (Dashboard: 1–100), der Opus-Passthrough greift aber
  nur bei 100 %. Statt dass jeder Player selbst dekodiert, skaliert und enkodiert, gibt es pro Stream und Lautstärkestufe **eine**
  Variante: einmal dekodieren, verstärken, enkodieren, danach Passthrough an alle Guilds mit dieser Stufe. Die Stufen sind in
  0,5-dB-Schritten quantisiert (nicht hörbar), Lautstärken wie 50 und 51 teilen sich eine Variante. Änderungen der Lautstärke wechseln
  den Player still auf die passende Variante (kein Track-Ende-Event). Gemessen: −12,01 dB bei erwarteten −12,00 dB, Korrelation 0,996.
  Abschaltbar mit `VOLUME_VARIANTS=false` (dann skaliert Songbird pro Player).
- **Bitrate des Voice-Channels.** Der Bot wählt den Mount passend zur Channel-Bitrate (kleinster Mount, der sie erreicht; bei
  Gleichstand Opus) und hängt `#br=<kbit/s>` an die URL, wenn der Mount darüber liegt. Der Node enkodiert diese Variante nur mit
  der Channel-Bitrate (z. B. 64 statt 128 kbit/s), das spart Upload-Bandbreite pro Guild. Das Fragment wird nie an den
  Stream-Server gesendet; eine Ziel-Bitrate ab `OPUS_BITRATE` wird ignoriert (bringt nichts).
- **Fester Puffer (Cushion).** Von Node selbst erzeugte Streams (Lautstärke-Varianten, MP3-Umwandlung) werden um `STREAM_CUSHION_MS`
  verzögert und danach gleichmäßig im 20-ms-Takt ausgegeben. Das fängt die Unregelmäßigkeiten der Quelle ab; ohne Puffer wurde jede
  verspätete Quellseite zur hörbaren Pause (im Test alle 1–2 s 35–312 ms). `0` schaltet den Puffer ab.
- **Latenzgrenze pro Player.** Staut sich nach einem Aussetzer Audio an, springt die Wiedergabe auf den Live-Stand
  (`MAX_LATENCY_MS`), statt dauerhaft hinterherzulaufen.
- **Kapazität in den Stats.** `stats.cpu.cores` und `memory.reservable` sind die Limits des Containers (cgroup). Der Bot verteilt neue
  Player danach: `gewicht = sqrt(kerne × RAM in GiB)`, ein Node mit 3 Kernen/4 GB bekommt etwa 2,4× so viele Player wie einer mit
  1 Kern/2 GB. Fällt ein Node aus, übernehmen die übrigen alles.
- **Opus-Passthrough.** Bei Ogg-Opus-Mounts (48 kHz, Stereo) und Lautstärke 100 reicht Songbird die Opus-Pakete ohne
  Decoding, Resampling und Re-Encoding an Discord durch. Das ist verlustfrei und der günstigste Pfad.
  Bei Lautstärke ≠ 100 oder Nicht-Opus-Quellen wird pro Guild dekodiert, skaliert und neu enkodiert.
- **Drain-Modus für Wartung.** `POST /v4/admin/drain` lehnt neue Player ab und meldet dem Client volle Last, damit neue
  Player auf andere Nodes gehen; laufende bleiben bestehen. `POST /v4/admin/undrain` hebt das auf.
- **`GET /v4/health`** ohne Authentifizierung für Docker-Healthchecks und Load-Balancer: `200` = nimmt Player an,
  `503` = Drain-Modus.
- **Resume** mit gepufferten Events (bis 512), wie bei Lavalink.
- Rust/Songbird mit DAVE-Unterstützung (Discords Ende-zu-Ende-Verschlüsselung für Voice).

## Starten

```
export NODE_PASSWORD=<zufälliges Passwort>   # Pflicht, kein Default
docker run -e NODE_PASSWORD=... -p 2333:2333 ghcr.io/breathfm/aerolink:latest
```

Oder ohne Docker: `cargo run --release` (benötigt `cmake` und einen C-Compiler für die Opus-Bibliothek).

| Variable | Default | Bedeutung |
|---|---|---|
| `NODE_PASSWORD` | – (Pflicht) | Passwort für REST und WebSocket |
| `NODE_BIND` | `0.0.0.0:2333` | Adresse |
| `PLAYER_UPDATE_INTERVAL_SECONDS` | `5` | Takt der `playerUpdate`-Nachrichten |
| `STATS_INTERVAL_SECONDS` | `60` | Takt der `stats`-Nachrichten |
| `TRACK_STUCK_THRESHOLD_MS` | `10000` | Stille vom Upstream, bevor `TrackStuckEvent` kommt |
| `OPUS_BITRATE` | `128000` | Bitrate, wenn neu enkodiert werden muss (auch für die MP3→Opus-Umwandlung) |
| `STREAM_CUSHION_MS` | `500` | Fester Vorlauf der vom Node erzeugten Streams gegen Quell-Jitter; `0` = kein Puffer |
| `OPUS_COMPLEXITY` | `7` | Opus-Encoder-Komplexität 0–10; höher kostet CPU, bringt ab etwa 6 kaum hörbare Verbesserung |
| `IDLE_INGEST_TIMEOUT_SECONDS` | `15` | Upstream-Verbindung schließen, wenn niemand mehr zuhört |
| `VOLUME_VARIANTS` | `true` | Pro Lautstärkestufe einmal verstärken/enkodieren und per Passthrough verteilen |
| `SHARED_TRANSCODE` | `true` | MP3/AAC/FLAC einmal pro Stream nach Opus umwandeln |
| `MAX_LATENCY_MS` | `6000` | Obergrenze für gepuffertes Audio pro Player, darüber wird auf den Live-Stand übersprungen |
| `STREAM_WARMUP_MS` | `0` | Audio direkt nach dem Verbinden verwerfen (siehe unten, Burst) |
| `ALLOWED_HOSTS` | leer | Kommagetrennte Hostnamen, die auf interne Adressen zeigen dürfen (z. B. `stream.breathfm.de`, wenn der Name auf dem Server intern auflöst) |
| `ALLOW_PRIVATE_HOSTS` | `false` | SSRF-Schutz komplett abschalten (nicht empfohlen, besser `ALLOWED_HOSTS`) |
| `RUST_LOG` | `info,songbird=warn` | Log-Level |

Im Bot (`bot.env`): Node wie einen Lavalink-Node eintragen, z. B. `LAVALINK_NODE_SERVER1_URI=http://aerolink:2333` und
`LAVALINK_NODE_SERVER1_PASSWORD=<NODE_PASSWORD>`. Zum Vergleich kann der Node parallel zu Lavalink als zweite Node laufen.

## Verwendung

### 1. Node starten

```yaml
# docker-compose.yml
services:
  aerolink:
    image: ghcr.io/breathfm/aerolink:latest
    restart: unless-stopped
    environment:
      NODE_PASSWORD: ${AEROLINK_PASSWORD:?setzen}   # Pflicht, kein Default
      # ALLOWED_HOSTS: stream.example.com           # nur nötig, wenn der Stream-Host intern auflöst
    ports:
      - "2333:2333"
```

Das Image wird bei jedem Push auf `master` von GitHub Actions gebaut und nach GHCR veröffentlicht
(Tags: `latest`, `x.y.z` bei Releases, `sha-<commit>`). Prüfen: `curl http://localhost:2333/v4/health` liefert `200`.

### 2. Bot verbinden

aerolink spricht das Lavalink-v4-Protokoll. Jeder Lavalink-v4-Client verbindet sich wie mit einem normalen Lavalink-Server,
du änderst nur URI und Passwort:

| Einstellung | Wert |
|---|---|
| Host / URI | `http://aerolink:2333` (bzw. `ws://…` je nach Client) |
| Passwort | der Wert von `NODE_PASSWORD` |
| Pfad | `/v4/websocket` (Standard) |

Getestet mit dem Java-[lavalink-client](https://github.com/lavalink-devs/lavalink-client). Andere v4-Clients
(z. B. Lavalink4J, Shoukaku, Wavelink) sollten funktionieren, solange sie nur die unten genannten Funktionen nutzen. Dafür gibt es noch keine Tests.

```java
// lavalink-client (Java)
client.addNode(new NodeOptions.Builder()
        .setName("aerolink")
        .setServerUri("http://aerolink:2333")
        .setPassword(System.getenv("AEROLINK_PASSWORD"))
        .build());
```

Wiedergabe: einen Stream per `/v4/loadtracks?identifier=https://…` laden und den `encoded`-Wert dem Player geben,
wie bei Lavalink. Reconnect, Resume und Node-Wechsel des Clients laufen unverändert.

### 3. Zusammen mit Lavalink betreiben

aerolink muss Lavalink nicht komplett ersetzen. Du kannst beide Nodes im selben Client eintragen und die Aufgaben aufteilen:

- **aerolink** für Radio-/Icecast-/AzuraCast-Streams (`http(s)`): ein Upstream pro URL, Opus-Passthrough, geteilte Transcodierung.
- **Lavalink** für alles, was aerolink nicht kann: YouTube & Co. (Plugins), Seek, Filter.

Der Client verteilt neue Player nach Last. Um Radio-Streams auf aerolink zu halten, reicht es, in deinem Bot für diese Tracks
den Node gezielt auszuwählen (z. B. per bevorzugtem Node), statt den Client frei verteilen zu lassen. Fällt ein Node aus,
wechselt der Client wie gewohnt auf einen anderen.

### 4. Wartung

```
curl -X POST -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/admin/drain     # keine neuen Player mehr
curl -X POST -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/admin/undrain   # wieder aufnehmen
curl -H "Authorization: $NODE_PASSWORD" http://aerolink:2333/v4/stats                   # Last, Player, Kapazität
```

### 5. Selbst bauen

```
docker build -t aerolink .                 # Image
docker build --target test .               # nur Unit-Tests
cargo run --release                        # ohne Docker (cmake + C-Compiler nötig)
```

## Was unterstützt wird

Laden (`/v4/loadtracks`) nur für `http(s)`-Streams. Player: `track`, `volume`, `paused`, `voice`, `noReplace`; Events:
`TrackStart/End/Exception/Stuck`, `WebSocketClosed`; außerdem `info`, `stats`, `decodetrack`, Sessions inkl. Resume.
**Nicht** unterstützt: Filter (werden ignoriert), Seek, YouTube & Co., Plugins, `POST /v4/decodetracks`.
Die Track-Kodierung (`encoded`) ist eigenes Format und nicht mit Lavalink-Tracks austauschbar.

## Latenz und Aussetzer (gemessen am Stream `2010s`)

- Die Quelle liefert Ogg-Seiten von **ca. 1 s**. Daraus folgt eine Grundlatenz von etwa 1 s, unabhängig vom Player.
- Icecast schickt beim Verbinden einen **Burst** von etwa 1,1 s bereits gespielter Daten. Er wirkt als natürlicher Puffer;
  mit `STREAM_WARMUP_MS=1500` wird er verworfen (ca. 1,1 s weniger Latenz, dafür kein Polster mehr).
- Die Quelle liefert **unregelmäßig**: Zwischen den Seiten lagen in 150 s mehrfach 2–3 s, danach kam der Nachschub in Bündeln.
  Ohne Puffer ergab die Simulation etwa 0,45 s Stille, mit 0,5 s Polster keine. Ursache war vermutlich die hohe CPU-Last des
  AzuraCast-Servers selbst.
- `GET /v4/diagnostics` zählt Aussetzer (Player musste auf Daten warten = hörbare Stille) und übersprungenes Audio.
- Die Timer-Verspätung (20-ms-Takt) auf dem Testserver blieb auch während des CPU-intensiven Java-Starts unter 6 ms; der Bot-Start
  ist damit nicht die Ursache für Stottern.

## Teststand

Geprüft (automatisiert bzw. per Smoketest gegen den echten Stream `stream.breathfm.de`):
- Ogg-Zerlegung, Neu-Nummerierung und CRC (Unit-Tests)
- Ein später dazukommender Abonnent parst den geteilten Opus-Stream und liest Pakete; der Stream wird nur einmal geladen
  (`TEST_STREAM_URL=… cargo test late_joiner -- --ignored`)
- REST, WebSocket (`ready`, `playerUpdate`, Events), Resume, Drain, Health, Auth, SSRF-Schutz

**Noch nicht geprüft** (braucht einen echten Bot im Voice-Channel):
- Die Voice-Verbindung zu Discord inkl. DAVE
- Ob der Opus-Passthrough in der Praxis greift
- Das Zusammenspiel mit dem Java-Client im Bot (Reconnect, Node-Wechsel)
- Die Aussagen zu CPU, RAM und Klang. Es gibt keine Messwerte; vor einem Umstieg am besten einen Node parallel zu
  Lavalink mit einigen Test-Guilds betreiben und CPU/RSS (`GET /v4/stats`, `docker stats`) vergleichen.
