//! JSON-Typen des Lavalink-v4-Protokolls (nur der Teil, den Clients wie `lavalink-client` benötigen).

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};

/// Streams haben bei Lavalink die maximale Länge.
pub const STREAM_LENGTH: i64 = i64::MAX;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackInfo {
    pub identifier: String,
    pub is_seekable: bool,
    pub author: String,
    pub length: i64,
    pub is_stream: bool,
    pub position: i64,
    pub title: String,
    pub uri: Option<String>,
    pub artwork_url: Option<String>,
    pub isrc: Option<String>,
    pub source_name: String,
}

impl TrackInfo {
    pub fn stream(url: &str, title: Option<String>, author: Option<String>) -> Self {
        Self {
            identifier: url.to_string(),
            is_seekable: false,
            author: author.unwrap_or_else(|| "Unknown".into()),
            length: STREAM_LENGTH,
            is_stream: true,
            position: 0,
            title: title.unwrap_or_else(|| "Unknown".into()),
            uri: Some(url.to_string()),
            artwork_url: None,
            isrc: None,
            source_name: "http".into(),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Encoded {
    info: TrackInfo,
}

pub fn encode_track(info: &TrackInfo) -> String {
    let json = serde_json::to_vec(&Encoded { info: info.clone() }).expect("serialisierbar");
    STANDARD.encode(json)
}

pub fn decode_track(encoded: &str) -> Option<TrackInfo> {
    let bytes = STANDARD.decode(encoded).ok()?;
    serde_json::from_slice::<Encoded>(&bytes).ok().map(|e| e.info)
}

pub fn track_json(info: &TrackInfo) -> Value {
    json!({
        "encoded": encode_track(info),
        "info": info,
        "pluginInfo": {},
        "userData": {},
    })
}

fn double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateTrack {
    /// `Some(None)` bedeutet `"encoded": null` und stoppt die Wiedergabe.
    #[serde(default, deserialize_with = "double_option")]
    pub encoded: Option<Option<String>>,
    pub identifier: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoiceState {
    pub token: String,
    pub endpoint: String,
    pub session_id: String,
    pub channel_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerUpdate {
    pub track: Option<UpdateTrack>,
    pub volume: Option<u32>,
    pub paused: Option<bool>,
    pub voice: Option<VoiceState>,
    pub filters: Option<Value>,
    pub position: Option<i64>,
    pub end_time: Option<Value>,
}

#[derive(Debug, Deserialize)]
pub struct SessionUpdate {
    pub resuming: Option<bool>,
    pub timeout: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndReason {
    Finished,
    LoadFailed,
    Stopped,
    Replaced,
    Cleanup,
}

impl EndReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Finished => "finished",
            Self::LoadFailed => "loadFailed",
            Self::Stopped => "stopped",
            Self::Replaced => "replaced",
            Self::Cleanup => "cleanup",
        }
    }
}

pub fn event(kind: &str, guild_id: u64, extra: Value) -> String {
    let mut value = json!({ "op": "event", "type": kind, "guildId": guild_id.to_string() });
    if let (Some(base), Value::Object(extra)) = (value.as_object_mut(), extra) {
        base.extend(extra);
    }
    value.to_string()
}

/// Zerlegt eine Stream-URL mit optionalem Fragment `#br=<kbps>` (Bitrate des Voice-Channels, vom Bot angehängt).
/// Das Fragment wird nie an den Stream-Server gesendet; der Node nutzt es, um die Variante mit dieser Bitrate zu enkodieren.
pub fn split_stream_url(uri: &str) -> (String, u32) {
    match uri.split_once('#') {
        Some((base, fragment)) => {
            let kbps = fragment
                .split('&')
                .find_map(|pair| pair.strip_prefix("br="))
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(0);
            (base.to_string(), kbps)
        }
        None => (uri.to_string(), 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_bitrate_fragment_from_stream_url() {
        assert_eq!(split_stream_url("https://x/y.opus#br=64"), ("https://x/y.opus".to_string(), 64));
        assert_eq!(split_stream_url("https://x/y.mp3"), ("https://x/y.mp3".to_string(), 0));
        assert_eq!(split_stream_url("https://x/y#foo=1&br=96"), ("https://x/y".to_string(), 96));
        assert_eq!(split_stream_url("https://x/y#br=abc"), ("https://x/y".to_string(), 0));
    }
}
