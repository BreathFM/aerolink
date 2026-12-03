use std::{env, net::SocketAddr, str::FromStr, time::Duration};

/// Konfiguration ausschließlich über Umgebungsvariablen. Das Passwort hat bewusst keinen Default.
#[derive(Clone)]
pub struct Config {
    pub bind: SocketAddr,
    pub password: String,
    pub player_update_interval: Duration,
    pub stats_interval: Duration,
    pub track_stuck_threshold: Duration,
    pub opus_bitrate: i32,
    pub opus_complexity: i32,
    pub idle_ingest_timeout: Duration,
    pub allow_private_hosts: bool,
    /// Hostnamen, die auch auf interne Adressen zeigen dürfen (z. B. der eigene Stream-Host).
    pub allowed_hosts: Vec<String>,
    /// MP3/AAC-Streams einmal pro Stream nach Opus umwandeln, damit alle Guilds Opus-Passthrough nutzen können.
    pub shared_transcode: bool,
    /// Pro Lautstärkestufe einmal dekodieren/enkodieren und per Passthrough verteilen, statt in jedem Player.
    pub volume_variants: bool,
    /// Audio, das direkt nach dem Verbindungsaufbau verworfen wird (Icecast schickt einen Burst bereits gespielter Daten).
    pub stream_warmup: Duration,
    /// Obergrenze für gepuffertes Audio pro Abonnent; darüber wird auf den Live-Stand übersprungen.
    pub max_latency: Duration,
    /// Fester Puffer für Streams, die der Node selbst erzeugt (Varianten, Umwandlung): fängt Unregelmäßigkeiten der Quelle ab.
    pub stream_cushion: Duration,
}

fn var<T: FromStr>(name: &str, default: T) -> T {
    env::var(name).ok().and_then(|v| v.trim().parse().ok()).unwrap_or(default)
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let password = env::var("NODE_PASSWORD").unwrap_or_default();
        if password.trim().is_empty() {
            return Err("NODE_PASSWORD ist nicht gesetzt".into());
        }

        Ok(Self {
            bind: var("NODE_BIND", "0.0.0.0:2333".parse().expect("gültiger Default")),
            password,
            player_update_interval: Duration::from_secs(var("PLAYER_UPDATE_INTERVAL_SECONDS", 5)),
            stats_interval: Duration::from_secs(var("STATS_INTERVAL_SECONDS", 60)),
            track_stuck_threshold: Duration::from_millis(var("TRACK_STUCK_THRESHOLD_MS", 10_000)),
            opus_bitrate: var("OPUS_BITRATE", 128_000),
            opus_complexity: var("OPUS_COMPLEXITY", 7),
            idle_ingest_timeout: Duration::from_secs(var("IDLE_INGEST_TIMEOUT_SECONDS", 15)),
            allow_private_hosts: var("ALLOW_PRIVATE_HOSTS", false),
            shared_transcode: var("SHARED_TRANSCODE", true),
            volume_variants: var("VOLUME_VARIANTS", true),
            stream_warmup: Duration::from_millis(var("STREAM_WARMUP_MS", 0)),
            max_latency: Duration::from_millis(var("MAX_LATENCY_MS", 6000)),
            stream_cushion: Duration::from_millis(var("STREAM_CUSHION_MS", 500)),
            allowed_hosts: env::var("ALLOWED_HOSTS")
                .unwrap_or_default()
                .split(',')
                .map(|h| h.trim().to_lowercase())
                .filter(|h| !h.is_empty())
                .collect(),
        })
    }
}
