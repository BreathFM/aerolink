use std::{
    num::NonZeroU64,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering},
        Arc, Weak,
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use serde_json::{json, Value};
use songbird::{
    driver::{Bitrate, Driver},
    events::{context_data::DisconnectReason, CoreEvent, Event, EventContext, EventHandler, TrackEvent},
    id::{ChannelId, GuildId, UserId},
    input::{AudioStream, Input, LiveInput},
    tracks::{PlayMode, Track, TrackHandle},
    Config as DriverConfig, ConnectionInfo,
};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::{
    config::Config,
    hub::{Monitor, StreamHub, Subscription, Variant},
    transcode,
    protocol::{decode_track, split_stream_url, event, track_json, EndReason, PlayerUpdate, TrackInfo, VoiceState},
    session::Session,
};

#[derive(Debug)]
pub struct ApiError {
    pub status: u16,
    pub message: String,
}

impl ApiError {
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self { status: 400, message: message.into() }
    }
}

const REASON_NONE: u8 = 255;

/// The track that is currently playing, with everything needed for events and monitoring.
struct Active {
    info: TrackInfo,
    handle: TrackHandle,
    monitor: Monitor,
    /// Set before stopping so the end event reports the right reason.
    reason: Arc<AtomicU8>,
    ended: Arc<AtomicBool>,
    stuck_reported: bool,
    started: Instant,
    /// Form of the stream this player wants (volume level and target bitrate; default = base stream).
    variant: Variant,
    /// Form it actually gets. Differs from `variant` when the stream has reached its variant limit; the rest of the
    /// gain is then applied in the player.
    served: Variant,
    /// Voice channel bitrate requested by the bot in kbit/s (0 = none).
    target_kbps: u32,
}

struct Inner {
    driver: Driver,
    track: Option<Active>,
    volume: u32,
    paused: bool,
    voice: Option<(String, String, String)>,
    channel_id: String,
}

pub struct Player {
    pub guild_id: u64,
    user_id: u64,
    session: Weak<Session>,
    hub: Arc<StreamHub>,
    cfg: Arc<Config>,
    connected: Arc<AtomicBool>,
    /// Set when the voice connection failed or Discord closed it. The same voice state must then be applied again
    /// instead of being skipped as unchanged, otherwise the player stays disconnected for good.
    voice_stale: Arc<AtomicBool>,
    /// Incremented for every connect attempt; results of superseded attempts are ignored.
    voice_attempt: Arc<AtomicU64>,
    /// Serializes updates. Subscribing to a stream can take seconds; it runs under this lock only, so GET requests and
    /// `playerUpdate` (which need `inner`) are not held up by it.
    updates: Mutex<()>,
    destroyed: AtomicBool,
    inner: Mutex<Inner>,
}

impl Player {
    pub fn new(
        guild_id: u64,
        user_id: u64,
        session: Weak<Session>,
        hub: Arc<StreamHub>,
        cfg: Arc<Config>,
        scheduler: songbird::driver::Scheduler,
    ) -> Arc<Self> {
        let mut driver = Driver::new(DriverConfig::default().scheduler(scheduler));
        driver.set_bitrate(Bitrate::Bits(cfg.opus_bitrate));

        let player = Arc::new(Self {
            guild_id,
            user_id,
            session,
            hub,
            cfg,
            connected: Arc::new(AtomicBool::new(false)),
            voice_stale: Arc::new(AtomicBool::new(false)),
            voice_attempt: Arc::new(AtomicU64::new(0)),
            updates: Mutex::new(()),
            destroyed: AtomicBool::new(false),
            inner: Mutex::new(Inner { driver, track: None, volume: 100, paused: false, voice: None, channel_id: "0".into() }),
        });
        player.register_driver_events();
        player
    }

    fn register_driver_events(self: &Arc<Self>) {
        // Nobody else holds the lock while it is being created.
        if let Ok(mut inner) = self.inner.try_lock() {
            for kind in [CoreEvent::DriverConnect, CoreEvent::DriverReconnect, CoreEvent::DriverDisconnect] {
                inner.driver.add_global_event(Event::Core(kind), DriverEvents { player: Arc::downgrade(self) });
            }
        }
    }

    fn emit(&self, message: String) {
        if let Some(session) = self.session.upgrade() {
            session.emit(message);
        }
    }

    pub async fn apply(self: &Arc<Self>, update: PlayerUpdate, no_replace: bool) -> Result<(), ApiError> {
        if update.filters.as_ref().is_some_and(|f| f.as_object().is_some_and(|o| !o.is_empty())) {
            debug!(guild = self.guild_id, "Filters are not supported by this node and are ignored");
        }

        let _updates = self.updates.lock().await;

        if let Some(voice) = update.voice {
            let mut inner = self.inner.lock().await;
            self.connect_voice(&mut inner, voice)?;
        }

        if let Some(volume) = update.volume {
            if volume > 1000 {
                return Err(ApiError::bad_request("volume must be between 0 and 1000"));
            }
            let switch_to = {
                let mut inner = self.inner.lock().await;
                inner.volume = volume;
                match inner.track.as_ref().map(|active| (active.variant, active.target_kbps)) {
                    // Different volume level: switch to the matching variant (silently, without events)
                    Some((current, kbps)) if current != self.variant_for(volume, kbps) => Some(self.variant_for(volume, kbps)),
                    Some(_) => {
                        if let Some(active) = &inner.track {
                            let _ = active.handle.set_volume(self.songbird_volume(volume, active.variant, active.served));
                        }
                        None
                    }
                    None => None,
                }
            };
            if let Some(variant) = switch_to {
                self.switch_variant(variant).await;
            }
        }

        if let Some(paused) = update.paused {
            let mut inner = self.inner.lock().await;
            inner.paused = paused;
            if let Some(active) = &inner.track {
                let _ = if paused { active.handle.pause() } else { active.handle.play() };
            }
        }

        if let Some(track) = update.track {
            let target = match (track.encoded, track.identifier) {
                (Some(Some(encoded)), _) => {
                    Some(decode_track(&encoded).ok_or_else(|| ApiError::bad_request("encoded is invalid"))?)
                }
                (Some(None), _) => None,
                (None, Some(identifier)) => Some(TrackInfo::stream(&identifier, None, None)),
                (None, None) => return Ok(()),
            };

            match target {
                None => {
                    let mut inner = self.inner.lock().await;
                    self.stop_track(&mut inner, EndReason::Stopped);
                }
                Some(info) => {
                    if no_replace && self.inner.lock().await.track.is_some() {
                        return Ok(());
                    }
                    self.start_track(info).await;
                }
            }
        }

        Ok(())
    }

    fn connect_voice(self: &Arc<Self>, inner: &mut Inner, voice: VoiceState) -> Result<(), ApiError> {
        let key = (voice.token.clone(), voice.endpoint.clone(), voice.session_id.clone());
        if inner.voice.as_ref() == Some(&key) && !self.voice_stale.load(Ordering::SeqCst) {
            return Ok(());
        }
        if voice.endpoint.is_empty() || voice.token.is_empty() || voice.session_id.is_empty() {
            return Err(ApiError::bad_request("voice requires token, endpoint and sessionId"));
        }

        let nz = |id: u64| NonZeroU64::new(id).ok_or_else(|| ApiError::bad_request("ID must not be 0"));
        let channel = voice
            .channel_id
            .as_deref()
            .and_then(|c| c.parse::<u64>().ok())
            .unwrap_or(1);
        let info = ConnectionInfo {
            channel_id: ChannelId::from(nz(channel)?),
            endpoint: voice.endpoint,
            guild_id: GuildId::from(nz(self.guild_id)?),
            session_id: voice.session_id,
            token: voice.token,
            user_id: UserId::from(nz(self.user_id)?),
        };

        inner.voice = Some(key);
        inner.channel_id = channel.to_string();
        self.voice_stale.store(false, Ordering::SeqCst);
        let attempt = self.voice_attempt.fetch_add(1, Ordering::SeqCst) + 1;
        let connect = inner.driver.connect(info);
        let player = Arc::downgrade(self);
        tokio::spawn(async move {
            if let Err(e) = connect.await {
                let Some(player) = player.upgrade() else { return };
                // A newer voice state replaced this attempt; its failure says nothing about the current connection.
                if player.voice_attempt.load(Ordering::SeqCst) != attempt {
                    return;
                }
                warn!(guild = player.guild_id, "Voice connection failed: {e}");
                player.voice_stale.store(true, Ordering::SeqCst);
                player.connected.store(false, Ordering::Relaxed);
                player.emit(event(
                    "WebSocketClosedEvent",
                    player.guild_id,
                    json!({ "code": 4000, "reason": e.to_string(), "byRemote": false }),
                ));
            }
        });
        Ok(())
    }

    fn stop_track(&self, inner: &mut Inner, reason: EndReason) {
        if let Some(active) = inner.track.take() {
            active.reason.store(reason as u8, Ordering::SeqCst);
            // We report the end event ourselves: Songbird's mixer does not run without a voice connection and would never send it.
            // Like Lavalink, destroying a player ends its track silently (no TrackEndEvent with `cleanup`).
            let silent = reason == EndReason::Cleanup;
            if !active.ended.swap(true, Ordering::SeqCst) && !silent {
                self.emit(event(
                    "TrackEndEvent",
                    self.guild_id,
                    json!({ "track": track_json(&active.info), "reason": reason.as_str() }),
                ));
            }
            let _ = active.handle.stop();
        }
        inner.driver.stop();
    }

    /// Form of the stream this player should subscribe to. All players with (almost) the same volume and the same
    /// channel bitrate share one variant, which is decoded, amplified and encoded once.
    fn variant_for(&self, volume: u32, target_kbps: u32) -> Variant {
        let step = if self.cfg.volume_variants { transcode::gain_step(volume) } else { 0 };
        // A target bitrate higher than the base stream's is pointless (it would only re-encode for nothing)
        let useful = target_kbps > 0 && (target_kbps as i64 * 1000) < self.cfg.opus_bitrate as i64;
        Variant { step, kbps: if useful { target_kbps } else { 0 } }
    }

    /// Volume in the Songbird track: for variants the gain is already in the stream (1.0 allows passthrough). If the
    /// player got a nearby variant instead of its own, only the difference is applied here.
    fn songbird_volume(&self, volume: u32, wanted: Variant, served: Variant) -> f32 {
        track_volume(self.cfg.volume_variants, self.cfg.volume_merge_steps().max(PASSTHROUGH_TOLERANCE), volume, wanted, served)
    }

    /// Starts playback of a subscribed stream in the Songbird driver and attaches the track events.
    fn launch(
        self: &Arc<Self>,
        inner: &mut Inner,
        info: TrackInfo,
        sub: Subscription,
        (variant, served): (Variant, Variant),
        target_kbps: u32,
    ) -> Active {
        let Subscription { source, monitor } = sub;
        let input = Input::Live(LiveInput::Raw(AudioStream { input: Box::new(source) }), None);
        let volume = self.songbird_volume(inner.volume, variant, served);
        if volume != 1.0 {
            info!(guild = self.guild_id, volume = inner.volume, "Volume applied by the player: no passthrough, Songbird encodes this guild on its own");
        }
        let mut track = Track::new(input).volume(volume);
        if inner.paused {
            track = track.pause();
        }
        let handle = inner.driver.play_only(track);

        let reason = Arc::new(AtomicU8::new(REASON_NONE));
        let ended = Arc::new(AtomicBool::new(false));
        let handler = TrackEvents {
            player: Arc::downgrade(self),
            info: info.clone(),
            reason: reason.clone(),
            ended: ended.clone(),
        };
        let _ = handle.add_event(Event::Track(TrackEvent::End), handler.clone());
        let _ = handle.add_event(Event::Track(TrackEvent::Error), handler);

        Active { info, handle, monitor, reason, ended, stuck_reported: false, started: Instant::now(), variant, served, target_kbps }
    }

    /// Subscribes to the stream without holding `inner`; the previous track keeps playing until the new one is ready.
    async fn start_track(self: &Arc<Self>, info: TrackInfo) {
        let Some(url) = info.uri.clone() else {
            let mut inner = self.inner.lock().await;
            self.stop_track(&mut inner, EndReason::Replaced);
            self.fail_track(&info, "Track has no URI");
            return;
        };

        // The bot can append the voice channel bitrate to the URL as a fragment `#br=<kbps>`
        let (url, target_kbps) = split_stream_url(&url);
        let volume = self.inner.lock().await.volume;
        let variant = self.variant_for(volume, target_kbps);
        let served = self.hub.resolve_variant(&url, variant, None);
        let subscribed = self.hub.subscribe(&url, served, true).await;

        let mut inner = self.inner.lock().await;
        if self.destroyed.load(Ordering::SeqCst) {
            return;
        }
        self.stop_track(&mut inner, EndReason::Replaced);
        let sub = match subscribed {
            Ok(sub) => sub,
            Err(message) => {
                self.fail_track(&info, &message);
                return;
            }
        };
        // The volume may have changed while subscribing; the next volume update moves it to the right variant.
        let active = self.launch(&mut inner, info.clone(), sub, (variant, served), target_kbps);
        info!(guild = self.guild_id, volume = inner.volume, step = variant.step, kbps = variant.kbps, "Track started");
        self.emit(event("TrackStartEvent", self.guild_id, json!({ "track": track_json(&info) })));
        inner.track = Some(active);
    }

    /// Switches to the matching variant when the volume changes, without reporting a track end to the client.
    async fn switch_variant(self: &Arc<Self>, variant: Variant) {
        let (url, target_kbps, ended, leaving) = {
            let inner = self.inner.lock().await;
            let Some(active) = inner.track.as_ref() else { return };
            let Some(uri) = active.info.uri.as_deref() else { return };
            (split_stream_url(uri).0, active.target_kbps, active.ended.clone(), active.served)
        };
        let served = self.hub.resolve_variant(&url, variant, Some(leaving));
        let sub = match self.hub.subscribe(&url, served, true).await {
            Ok(sub) => sub,
            Err(message) => {
                warn!(guild = self.guild_id, "Switching variant failed: {message}");
                return;
            }
        };
        let mut inner = self.inner.lock().await;
        // The track ended or was replaced in the meantime: the new subscription is not needed anymore
        if !inner.track.as_ref().is_some_and(|active| Arc::ptr_eq(&active.ended, &ended)) {
            return;
        }
        let Some(old) = inner.track.take() else { return };
        old.ended.store(true, Ordering::SeqCst);
        let _ = old.handle.stop();
        let mut active = self.launch(&mut inner, old.info.clone(), sub, (variant, served), target_kbps);
        // Same track for the client: keep the position running instead of jumping back to 0
        active.started = old.started;
        inner.track = Some(active);
    }

    fn fail_track(&self, info: &TrackInfo, message: &str) {
        warn!(guild = self.guild_id, "Could not start track: {message}");
        let track = track_json(info);
        self.emit(event("TrackStartEvent", self.guild_id, json!({ "track": track.clone() })));
        self.emit(event(
            "TrackExceptionEvent",
            self.guild_id,
            json!({
                "track": track.clone(),
                "exception": { "message": message, "severity": "common", "cause": message, "causeStackTrace": "" },
            }),
        ));
        self.emit(event(
            "TrackEndEvent",
            self.guild_id,
            json!({ "track": track, "reason": EndReason::LoadFailed.as_str() }),
        ));
    }

    /// Called periodically: reports stuck streams and returns the state for `playerUpdate`.
    pub async fn tick(&self) -> Value {
        let (handle, started, current, stuck_threshold_hit) = {
            let mut inner = self.inner.lock().await;
            let threshold = self.cfg.track_stuck_threshold;
            let stuck = inner
                .track
                .as_mut()
                .map(|active| {
                    let silent = active.monitor.silence() > threshold;
                    let hit = !active.stuck_reported && silent;
                    // Report again if the stream recovers and later gets stuck once more
                    active.stuck_reported = silent;
                    hit
                })
                .unwrap_or(false);
            let current = inner.track.as_ref().map(|t| t.info.clone());
            (
                inner.track.as_ref().map(|t| t.handle.clone()),
                inner.track.as_ref().map(|t| t.started),
                current,
                stuck,
            )
        };

        if stuck_threshold_hit {
            if let Some(info) = &current {
                self.emit(event(
                    "TrackStuckEvent",
                    self.guild_id,
                    json!({
                        "track": track_json(info),
                        "thresholdMs": self.cfg.track_stuck_threshold.as_millis() as u64,
                    }),
                ));
            }
        }

        let elapsed = started.map(|s| s.elapsed().as_millis() as u64).unwrap_or(0);
        let connected = self.connected.load(Ordering::Relaxed);
        // Songbird's mixer only runs with a voice connection; asking it without one would just wait for the timeout.
        let position = match handle {
            Some(handle) if connected => match tokio::time::timeout(Duration::from_millis(200), handle.get_info()).await {
                Ok(Ok(state)) => state.position.as_millis() as u64,
                _ => elapsed,
            },
            Some(_) => elapsed,
            None => 0,
        };

        json!({
            "op": "playerUpdate",
            "guildId": self.guild_id.to_string(),
            "state": {
                "time": unix_ms(),
                "position": position,
                "connected": connected,
                "ping": -1,
            },
        })
    }

    pub async fn snapshot(&self) -> Value {
        let (track, volume, paused, voice, channel_id) = {
            let inner = self.inner.lock().await;
            (
                inner.track.as_ref().map(|t| track_json(&t.info)),
                inner.volume,
                inner.paused,
                inner.voice.clone(),
                inner.channel_id.clone(),
            )
        };
        let state = self.tick_state().await;
        json!({
            "guildId": self.guild_id.to_string(),
            "track": track,
            "volume": volume,
            "paused": paused,
            "state": state,
            "voice": {
                "token": voice.as_ref().map(|v| v.0.clone()).unwrap_or_default(),
                "endpoint": voice.as_ref().map(|v| v.1.clone()).unwrap_or_default(),
                "sessionId": voice.as_ref().map(|v| v.2.clone()).unwrap_or_default(),
                "channelId": channel_id,
            },
            "filters": {},
        })
    }

    async fn tick_state(&self) -> Value {
        let mut update = self.tick().await;
        update["state"].take()
    }

    pub fn is_playing(&self) -> bool {
        self.inner.try_lock().map(|i| i.track.is_some() && !i.paused).unwrap_or(true)
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    pub async fn destroy(&self) {
        self.destroyed.store(true, Ordering::SeqCst);
        let mut inner = self.inner.lock().await;
        self.stop_track(&mut inner, EndReason::Cleanup);
        inner.driver.leave();
    }
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Clone)]
struct TrackEvents {
    player: Weak<Player>,
    info: TrackInfo,
    reason: Arc<AtomicU8>,
    ended: Arc<AtomicBool>,
}

#[async_trait]
impl EventHandler for TrackEvents {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        let EventContext::Track(tracks) = ctx else { return None };
        let player = self.player.upgrade()?;

        let mut reason = match self.reason.load(Ordering::SeqCst) {
            r if r == EndReason::Stopped as u8 => EndReason::Stopped,
            r if r == EndReason::Replaced as u8 => EndReason::Replaced,
            r if r == EndReason::Cleanup as u8 => EndReason::Cleanup,
            _ => EndReason::Finished,
        };

        if let Some((state, _)) = tracks.first() {
            if let PlayMode::Errored(error) = &state.playing {
                if reason == EndReason::Finished {
                    reason = EndReason::LoadFailed;
                    let message = error.to_string();
                    player.emit(event(
                        "TrackExceptionEvent",
                        player.guild_id,
                        json!({
                            "track": track_json(&self.info),
                            "exception": { "message": message, "severity": "suspicious", "cause": message, "causeStackTrace": "" },
                        }),
                    ));
                }
            }
        }

        if !self.ended.swap(true, Ordering::SeqCst) {
            player.emit(event(
                "TrackEndEvent",
                player.guild_id,
                json!({ "track": track_json(&self.info), "reason": reason.as_str() }),
            ));
            // The track ended on its own (stream gone or error): free the slot so the client can start a new one,
            // also with `noReplace`, and GET no longer reports a dead track.
            if matches!(reason, EndReason::Finished | EndReason::LoadFailed) {
                let mut inner = player.inner.lock().await;
                if inner.track.as_ref().is_some_and(|active| Arc::ptr_eq(&active.ended, &self.ended)) {
                    inner.track = None;
                }
            }
        }
        None
    }
}

struct DriverEvents {
    player: Weak<Player>,
}

#[async_trait]
impl EventHandler for DriverEvents {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        let player = self.player.upgrade()?;
        match ctx {
            EventContext::DriverConnect(_) | EventContext::DriverReconnect(_) => {
                player.connected.store(true, Ordering::Relaxed);
                player.voice_stale.store(false, Ordering::SeqCst);
                info!(guild = player.guild_id, "Voice connected");
            }
            EventContext::DriverDisconnect(data) => {
                // `Requested` comes from our own connect/leave: a replaced connection must not mark the new one as
                // disconnected, and on leave the player is going away anyway.
                if matches!(data.reason, Some(DisconnectReason::Requested)) {
                    return None;
                }
                player.connected.store(false, Ordering::Relaxed);
                player.voice_stale.store(true, Ordering::SeqCst);
                info!(guild = player.guild_id, reason = ?data.reason, "Voice disconnected");
                if let Some(reason) = data.reason {
                    let (code, by_remote) = match reason {
                        DisconnectReason::WsClosed(Some(code)) => (code as u16, true),
                        DisconnectReason::WsClosed(None) => (4000, true),
                        DisconnectReason::Requested => return None,
                        _ => (4000, false),
                    };
                    player.emit(event(
                        "WebSocketClosedEvent",
                        player.guild_id,
                        json!({ "code": code, "reason": format!("{reason:?}"), "byRemote": by_remote }),
                    ));
                }
            }
            _ => {}
        }
        None
    }
}

/// A volume difference to the served variant of up to this many steps (1 dB, or `VOLUME_MERGE_DB` if larger) is left
/// alone. Applying it would take the
/// player off passthrough: Songbird would then decode and encode again for this guild alone, at full complexity and on
/// the mixer thread it shares with up to 15 other guilds. That costs about twice a whole variant, for a step most
/// listeners cannot hear.
const PASSTHROUGH_TOLERANCE: i32 = 2;

/// Volume in the Songbird track; 1.0 keeps the player on passthrough.
fn track_volume(volume_variants: bool, tolerance: i32, volume: u32, wanted: Variant, served: Variant) -> f32 {
    if volume_variants && volume != 0 {
        let rest = wanted.step - served.step;
        if rest.abs() <= tolerance {
            1.0
        } else {
            transcode::gain_for_step(rest)
        }
    } else {
        volume as f32 / 100.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_volume_differences_keep_passthrough() {
        let v = |step| Variant { step, kbps: 64 };
        assert_eq!(track_volume(true, 2, 50, v(-12), v(-12)), 1.0);
        assert_eq!(track_volume(true, 2, 50, v(-12), v(-10)), 1.0, "1 dB off stays on passthrough");
        assert_eq!(track_volume(true, 2, 50, v(-12), v(-14)), 1.0);
        let rest = track_volume(true, 2, 50, v(-12), v(-6));
        assert!((rest - transcode::gain_for_step(-6)).abs() < 1e-6, "a larger difference is applied");
        assert_eq!(track_volume(false, 2, 50, v(0), v(0)), 0.5, "without variants Songbird applies the volume");
        assert_eq!(track_volume(true, 4, 20, v(-28), v(-24)), 1.0, "a merged volume stays on passthrough");
    }
}
