use std::{
    num::NonZeroU64,
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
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

/// Der aktuell laufende Track samt allem, was für Events und Überwachung nötig ist.
struct Active {
    info: TrackInfo,
    handle: TrackHandle,
    monitor: Monitor,
    /// Wird vor dem Beenden gesetzt, damit das End-Event den richtigen Grund meldet.
    reason: Arc<AtomicU8>,
    ended: Arc<AtomicBool>,
    stuck_reported: bool,
    started: Instant,
    /// Abonnierte Ausprägung des Streams (Lautstärkestufe und Ziel-Bitrate; Standard = Basisstream).
    variant: Variant,
    /// Vom Bot angeforderte Bitrate des Voice-Channels in kbit/s (0 = keine).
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
            inner: Mutex::new(Inner { driver, track: None, volume: 100, paused: false, voice: None, channel_id: "0".into() }),
        });
        player.register_driver_events();
        player
    }

    fn register_driver_events(self: &Arc<Self>) {
        // Beim Anlegen hält sonst niemand den Lock.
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
            debug!(guild = self.guild_id, "Filter werden von diesem Node nicht unterstützt und ignoriert");
        }

        let mut inner = self.inner.lock().await;

        if let Some(voice) = update.voice {
            self.connect_voice(&mut inner, voice)?;
        }

        if let Some(volume) = update.volume {
            if volume > 1000 {
                return Err(ApiError::bad_request("volume muss zwischen 0 und 1000 liegen"));
            }
            inner.volume = volume;
            let target = inner.track.as_ref().map(|active| (active.variant, active.target_kbps));
            match target {
                // Andere Lautstärkestufe: auf die passende Variante wechseln (still, ohne Events)
                Some((current, kbps)) if current != self.variant_for(volume, kbps) => {
                    self.switch_variant(&mut inner, self.variant_for(volume, kbps)).await
                }
                Some(_) => {
                    if let Some(active) = &inner.track {
                        let _ = active.handle.set_volume(self.songbird_volume(volume));
                    }
                }
                None => {}
            }
        }

        if let Some(paused) = update.paused {
            inner.paused = paused;
            if let Some(active) = &inner.track {
                let _ = if paused { active.handle.pause() } else { active.handle.play() };
            }
        }

        if let Some(track) = update.track {
            let target = match (track.encoded, track.identifier) {
                (Some(Some(encoded)), _) => {
                    Some(decode_track(&encoded).ok_or_else(|| ApiError::bad_request("encoded ist ungültig"))?)
                }
                (Some(None), _) => None,
                (None, Some(identifier)) => Some(TrackInfo::stream(&identifier, None, None)),
                (None, None) => return Ok(()),
            };

            match target {
                None => self.stop_track(&mut inner, EndReason::Stopped),
                Some(info) => {
                    if no_replace && inner.track.is_some() {
                        return Ok(());
                    }
                    self.stop_track(&mut inner, EndReason::Replaced);
                    self.start_track(&mut inner, info).await;
                }
            }
        }

        Ok(())
    }

    fn connect_voice(self: &Arc<Self>, inner: &mut Inner, voice: VoiceState) -> Result<(), ApiError> {
        let key = (voice.token.clone(), voice.endpoint.clone(), voice.session_id.clone());
        if inner.voice.as_ref() == Some(&key) {
            return Ok(());
        }
        if voice.endpoint.is_empty() || voice.token.is_empty() || voice.session_id.is_empty() {
            return Err(ApiError::bad_request("voice benötigt token, endpoint und sessionId"));
        }

        let nz = |id: u64| NonZeroU64::new(id).ok_or_else(|| ApiError::bad_request("ID darf nicht 0 sein"));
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
        let connect = inner.driver.connect(info);
        let player = Arc::downgrade(self);
        tokio::spawn(async move {
            if let Err(e) = connect.await {
                warn!("Voice-Verbindung fehlgeschlagen: {e}");
                if let Some(player) = player.upgrade() {
                    player.connected.store(false, Ordering::Relaxed);
                    player.emit(event(
                        "WebSocketClosedEvent",
                        player.guild_id,
                        json!({ "code": 4000, "reason": e.to_string(), "byRemote": false }),
                    ));
                }
            }
        });
        Ok(())
    }

    fn stop_track(&self, inner: &mut Inner, reason: EndReason) {
        if let Some(active) = inner.track.take() {
            active.reason.store(reason as u8, Ordering::SeqCst);
            // Das End-Event melden wir selbst: Songbirds Mixer läuft ohne Voice-Verbindung nicht und würde es nie senden.
            if !active.ended.swap(true, Ordering::SeqCst) {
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

    /// Ausprägung des Streams, den dieser Player abonnieren soll. Alle Player mit (nahezu) gleicher Lautstärke und gleicher
    /// Channel-Bitrate teilen sich dieselbe Variante, die einmal dekodiert, verstärkt und enkodiert wird.
    fn variant_for(&self, volume: u32, target_kbps: u32) -> Variant {
        let step = if self.cfg.volume_variants { transcode::gain_step(volume) } else { 0 };
        // Eine höhere Ziel-Bitrate als die des Basisstreams bringt nichts (nur eine sinnlose Neuenkodierung)
        let useful = target_kbps > 0 && (target_kbps as i64 * 1000) < self.cfg.opus_bitrate as i64;
        Variant { step, kbps: if useful { target_kbps } else { 0 } }
    }

    /// Lautstärke im Songbird-Track: Bei Varianten steckt die Verstärkung schon im Stream (1.0 erlaubt Passthrough).
    fn songbird_volume(&self, volume: u32) -> f32 {
        if self.cfg.volume_variants && volume != 0 {
            1.0
        } else {
            volume as f32 / 100.0
        }
    }

    /// Startet die Wiedergabe eines abonnierten Streams im Songbird-Driver und hängt die Track-Events an.
    fn launch(self: &Arc<Self>, inner: &mut Inner, info: TrackInfo, sub: Subscription, variant: Variant, target_kbps: u32) -> Active {
        let Subscription { source, monitor } = sub;
        let input = Input::Live(LiveInput::Raw(AudioStream { input: Box::new(source) }), None);
        let mut track = Track::new(input).volume(self.songbird_volume(inner.volume));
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

        Active { info, handle, monitor, reason, ended, stuck_reported: false, started: Instant::now(), variant, target_kbps }
    }

    async fn start_track(self: &Arc<Self>, inner: &mut Inner, info: TrackInfo) {
        let Some(url) = info.uri.clone() else {
            self.fail_track(&info, "Track hat keine URI");
            return;
        };

        // Der Bot kann die Bitrate des Voice-Channels als Fragment `#br=<kbps>` an die URL hängen
        let (url, target_kbps) = split_stream_url(&url);
        let variant = self.variant_for(inner.volume, target_kbps);
        let sub = match self.hub.subscribe(&url, variant, true).await {
            Ok(sub) => sub,
            Err(message) => {
                self.fail_track(&info, &message);
                return;
            }
        };

        let active = self.launch(inner, info.clone(), sub, variant, target_kbps);
        info!(guild = self.guild_id, volume = inner.volume, step = variant.step, kbps = variant.kbps, "Track gestartet");
        self.emit(event("TrackStartEvent", self.guild_id, json!({ "track": track_json(&info) })));
        inner.track = Some(active);
    }

    /// Wechselt bei geänderter Lautstärke auf die passende Variante, ohne dem Client ein Track-Ende zu melden.
    async fn switch_variant(self: &Arc<Self>, inner: &mut Inner, variant: Variant) {
        let Some((url, target_kbps)) = inner
            .track
            .as_ref()
            .and_then(|active| active.info.uri.as_deref().map(|uri| (split_stream_url(uri).0, active.target_kbps)))
        else {
            return;
        };
        let sub = match self.hub.subscribe(&url, variant, true).await {
            Ok(sub) => sub,
            Err(message) => {
                warn!(guild = self.guild_id, "Wechsel der Variante fehlgeschlagen: {message}");
                return;
            }
        };
        let Some(old) = inner.track.take() else { return };
        old.ended.store(true, Ordering::SeqCst);
        let _ = old.handle.stop();
        let active = self.launch(inner, old.info.clone(), sub, variant, target_kbps);
        inner.track = Some(active);
    }

    fn fail_track(&self, info: &TrackInfo, message: &str) {
        warn!(guild = self.guild_id, "Track konnte nicht gestartet werden: {message}");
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

    /// Wird periodisch aufgerufen: meldet hängende Streams und liefert den Stand für `playerUpdate`.
    pub async fn tick(&self) -> Value {
        let (handle, started, current, stuck_threshold_hit) = {
            let mut inner = self.inner.lock().await;
            let threshold = self.cfg.track_stuck_threshold;
            let stuck = inner
                .track
                .as_mut()
                .map(|active| {
                    let hit = !active.stuck_reported && active.monitor.silence() > threshold;
                    if hit {
                        active.stuck_reported = true;
                    }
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

        let position = match handle {
            Some(handle) => match tokio::time::timeout(Duration::from_millis(500), handle.get_info()).await {
                Ok(Ok(state)) => state.position.as_millis() as u64,
                _ => started.map(|s| s.elapsed().as_millis() as u64).unwrap_or(0),
            },
            None => 0,
        };

        json!({
            "op": "playerUpdate",
            "guildId": self.guild_id.to_string(),
            "state": {
                "time": unix_ms(),
                "position": position,
                "connected": self.connected.load(Ordering::Relaxed),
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
                info!(guild = player.guild_id, "Voice verbunden");
            }
            EventContext::DriverDisconnect(data) => {
                player.connected.store(false, Ordering::Relaxed);
                info!(guild = player.guild_id, reason = ?data.reason, "Voice getrennt");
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
