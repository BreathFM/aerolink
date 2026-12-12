use std::{env, net::SocketAddr, str::FromStr, time::Duration};

/// Configuration comes from environment variables only. There is deliberately no default password.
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
    /// Host names that may also resolve to internal addresses (e.g. your own stream host).
    pub allowed_hosts: Vec<String>,
    /// Convert MP3/AAC streams to Opus once per stream so all guilds can use Opus passthrough.
    pub shared_transcode: bool,
    /// Decode/encode once per volume level and pass through, instead of once per player.
    pub volume_variants: bool,
    /// Volume variants per stream at most; further volumes share the nearest one.
    pub max_variants_per_stream: usize,
    /// A volume this close (dB) to a running variant shares it instead of starting its own.
    pub volume_merge_db: f32,
    /// Audio dropped right after connecting (Icecast sends a burst of already played data).
    pub stream_warmup: Duration,
    /// Upper limit of buffered audio per subscriber; beyond it playback skips to the live position.
    pub max_latency: Duration,
    /// Fixed buffer for streams the node generates itself (variants, conversion): absorbs source irregularities.
    pub stream_cushion: Duration,
}

/// Reads a variable. An unset or empty one gives the default; a value that does not parse is an error instead of
/// being replaced silently, so a typo does not go unnoticed.
fn var<T: FromStr>(name: &str, default: T) -> Result<T, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => {
            value.trim().parse().map_err(|_| format!("{name} has an invalid value: {value:?}"))
        }
        _ => Ok(default),
    }
}

/// Like `var`, for intervals that must not be 0 (a zero interval makes the timer panic).
fn positive(name: &str, default: u64) -> Result<u64, String> {
    match var(name, default)? {
        0 => Err(format!("{name} must be greater than 0")),
        value => Ok(value),
    }
}

impl Config {
    /// `volume_merge_db` in variant steps (0.5 dB each).
    pub fn volume_merge_steps(&self) -> i32 {
        (self.volume_merge_db / 0.5).round() as i32
    }

    pub fn from_env() -> Result<Self, String> {
        let password = env::var("NODE_PASSWORD").unwrap_or_default();
        if password.trim().is_empty() {
            return Err("NODE_PASSWORD is not set".into());
        }

        Ok(Self {
            bind: var("NODE_BIND", "0.0.0.0:2333".parse().expect("valid default"))?,
            password,
            player_update_interval: Duration::from_secs(positive("PLAYER_UPDATE_INTERVAL_SECONDS", 5)?),
            stats_interval: Duration::from_secs(positive("STATS_INTERVAL_SECONDS", 60)?),
            track_stuck_threshold: Duration::from_millis(var("TRACK_STUCK_THRESHOLD_MS", 10_000)?),
            opus_bitrate: var("OPUS_BITRATE", 128_000)?,
            opus_complexity: var("OPUS_COMPLEXITY", 5)?,
            idle_ingest_timeout: Duration::from_secs(var("IDLE_INGEST_TIMEOUT_SECONDS", 15)?),
            allow_private_hosts: var("ALLOW_PRIVATE_HOSTS", false)?,
            shared_transcode: var("SHARED_TRANSCODE", true)?,
            volume_variants: var("VOLUME_VARIANTS", true)?,
            max_variants_per_stream: var("MAX_VARIANTS_PER_STREAM", 16)?,
            volume_merge_db: match var("VOLUME_MERGE_DB", 1.0f32)? {
                db if (0.0..=6.0).contains(&db) => db,
                db => return Err(format!("VOLUME_MERGE_DB must be between 0 and 6, got {db}")),
            },
            stream_warmup: Duration::from_millis(var("STREAM_WARMUP_MS", 0)?),
            max_latency: Duration::from_millis(var("MAX_LATENCY_MS", 6000)?),
            stream_cushion: Duration::from_millis(var("STREAM_CUSHION_MS", 2000)?),
            allowed_hosts: env::var("ALLOWED_HOSTS")
                .unwrap_or_default()
                .split(',')
                .map(|h| h.trim().to_lowercase())
                .filter(|h| !h.is_empty())
                .collect(),
        })
    }
}
