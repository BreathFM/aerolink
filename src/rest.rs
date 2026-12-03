//! REST and WebSocket interface following the Lavalink v4 protocol, plus a few operational endpoints
//! (`/v4/health`, `/v4/admin/drain`) that clients and load balancers use to detect availability.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{
        rejection::JsonRejection,
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, Request, State,
    },
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
    Json, Router,
};
use dashmap::DashMap;
use rand::{distributions::Alphanumeric, Rng};
use serde_json::{json, Value};
use subtle::ConstantTimeEq;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::{
    player::{ApiError, Player},
    protocol::{decode_track, track_json, PlayerUpdate, SessionUpdate, TrackInfo},
    session::Session,
    AppState,
};

const PROBE_CACHE_TTL: Duration = Duration::from_secs(30);

pub fn router(state: Arc<AppState>) -> Router {
    let protected = Router::new()
        .route("/version", get(version))
        .route("/v4/info", get(info_route))
        .route("/v4/stats", get(stats_route))
        .route("/v4/diagnostics", get(diagnostics))
        .route("/v4/loadtracks", get(load_tracks))
        .route("/v4/decodetrack", get(decode_track_route))
        .route("/v4/sessions/{session}", patch(update_session))
        .route("/v4/sessions/{session}/players", get(list_players))
        .route(
            "/v4/sessions/{session}/players/{guild}",
            get(get_player).patch(update_player).delete(destroy_player),
        )
        .route("/v4/admin/drain", post(drain))
        .route("/v4/admin/undrain", post(undrain))
        .route("/v4/websocket", get(websocket))
        .layer(middleware::from_fn_with_state(state.clone(), authorize));

    Router::new().route("/v4/health", get(health)).merge(protected).with_state(state)
}

async fn authorize(State(state): State<Arc<AppState>>, request: Request, next: Next) -> Response {
    let provided = request
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .as_bytes();
    let expected = state.cfg.password.as_bytes();
    if provided.len() == expected.len() && bool::from(provided.ct_eq(expected)) {
        let started = Instant::now();
        let label = format!("{} {}", request.method(), request.uri().path());
        let response = next.run(request).await;
        tracing::debug!(request = %label, status = response.status().as_u16(), took_ms = started.elapsed().as_millis() as u64);
        response
    } else {
        error_response(StatusCode::UNAUTHORIZED, "Unauthorized", request.uri().path())
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn error_response(status: StatusCode, message: &str, path: &str) -> Response {
    let body = json!({
        "timestamp": now_ms(),
        "status": status.as_u16(),
        "error": status.canonical_reason().unwrap_or("Error"),
        "message": message,
        "path": path,
    });
    (status, Json(body)).into_response()
}

fn api_error(error: ApiError, path: &str) -> Response {
    let status = StatusCode::from_u16(error.status).unwrap_or(StatusCode::BAD_REQUEST);
    error_response(status, &error.message, path)
}

async fn version() -> &'static str {
    concat!("aerolink ", env!("CARGO_PKG_VERSION"))
}

async fn info_route() -> Json<Value> {
    let version = env!("CARGO_PKG_VERSION");
    let mut parts = version.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
    let (major, minor, patch) =
        (parts.next().unwrap_or(0), parts.next().unwrap_or(0), parts.next().unwrap_or(0));
    Json(json!({
        "version": { "semver": version, "major": major, "minor": minor, "patch": patch, "preRelease": null, "build": null },
        "buildTime": 0,
        "git": { "branch": "unknown", "commit": "unknown", "commitTime": 0 },
        "jvm": "n/a (Rust)",
        "lavaplayer": "n/a (Songbird)",
        "sourceManagers": ["http"],
        "filters": [],
        "plugins": [],
    }))
}

pub fn stats_json(state: &AppState) -> Value {
    let (players, playing) = state.player_counts();
    let (cpu, rss, cores) = state.process_usage();
    // The client weights nodes by `cpu.cores` and `memory.reservable`; both are the container limits.
    let limit = state.memory_limit().max(rss);
    let draining = state.draining.load(Ordering::Relaxed);
    // In drain mode we report full load so the client's load balancer puts new players on other nodes.
    let load = if draining { 1.0 } else { cpu as f64 };
    json!({
        "op": "stats",
        "players": players,
        "playingPlayers": playing,
        "uptime": state.started.elapsed().as_millis() as u64,
        "memory": { "free": limit - rss, "used": rss, "allocated": limit, "reservable": limit },
        "cpu": { "cores": cores, "systemLoad": load, "lavalinkLoad": load },
        "frameStats": null,
    })
}

/// Playback quality metrics: dropouts (a player had to wait for data) and skipped audio.
async fn diagnostics(State(state): State<Arc<AppState>>) -> Json<Value> {
    let d = &state.hub.diagnostics;
    let (players, playing) = state.player_counts();
    Json(json!({
        "players": players,
        "playingPlayers": playing,
        "activeStreams": state.hub.active_streams(),
        "variantStreams": state.hub.variant_streams(),
        "underruns": d.underruns.load(Ordering::Relaxed),
        "underrunTotalMs": d.underrun_ms.load(Ordering::Relaxed),
        "longestUnderrunMs": d.longest_underrun_ms.load(Ordering::Relaxed),
        "skippedMs": d.skipped_ms.load(Ordering::Relaxed),
        "uptimeMs": state.started.elapsed().as_millis() as u64,
    }))
}

async fn stats_route(State(state): State<Arc<AppState>>) -> Json<Value> {
    let mut stats = stats_json(&state);
    if let Some(obj) = stats.as_object_mut() {
        obj.remove("op");
    }
    Json(stats)
}

/// No authentication, so Docker health checks and load balancers can use it.
/// Deliberately reveals only the state: 200 = accepts players, 503 = drain mode.
async fn health(State(state): State<Arc<AppState>>) -> Response {
    let draining = state.draining.load(Ordering::Relaxed);
    let (players, _) = state.player_counts();
    let status = if draining { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK };
    (
        status,
        Json(json!({
            "status": if draining { "draining" } else { "up" },
            "players": players,
            "uptimeMs": state.started.elapsed().as_millis() as u64,
        })),
    )
        .into_response()
}

async fn drain(State(state): State<Arc<AppState>>) -> Json<Value> {
    state.draining.store(true, Ordering::Relaxed);
    info!("Drain mode enabled");
    Json(json!({ "draining": true }))
}

async fn undrain(State(state): State<Arc<AppState>>) -> Json<Value> {
    state.draining.store(false, Ordering::Relaxed);
    info!("Drain mode disabled");
    Json(json!({ "draining": false }))
}

// ---------------------------------------------------------------------------------------------
// Loading tracks

fn probe_cache() -> &'static DashMap<String, (Instant, TrackInfo)> {
    static CACHE: std::sync::OnceLock<DashMap<String, (Instant, TrackInfo)>> = std::sync::OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

async fn load_tracks(State(state): State<Arc<AppState>>, Query(q): Query<HashMap<String, String>>) -> Json<Value> {
    let identifier = q.get("identifier").map(|s| s.trim().to_string()).unwrap_or_default();

    if !(identifier.starts_with("http://") || identifier.starts_with("https://")) {
        return Json(json!({ "loadType": "empty", "data": {} }));
    }

    if let Some(entry) = probe_cache().get(&identifier) {
        if entry.0.elapsed() < PROBE_CACHE_TTL {
            return Json(json!({ "loadType": "track", "data": track_json(&entry.1) }));
        }
    }

    match probe(&state, &identifier).await {
        Ok(info) => {
            probe_cache().retain(|_, v| v.0.elapsed() < PROBE_CACHE_TTL);
            probe_cache().insert(identifier, (Instant::now(), info.clone()));
            Json(json!({ "loadType": "track", "data": track_json(&info) }))
        }
        Err(message) => Json(json!({
            "loadType": "error",
            "data": { "message": message, "severity": "common", "cause": message, "causeStackTrace": "" },
        })),
    }
}

async fn probe(state: &AppState, url: &str) -> Result<TrackInfo, String> {
    let (request_url, _) = crate::protocol::split_stream_url(url);
    state.hub.validate_url(&request_url).await?;
    let response = state
        .hub
        .client()
        .get(&request_url)
        .header("Icy-MetaData", "0")
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| format!("Connection failed: {e}"))?;
    if !response.status().is_success() {
        return Err(format!("Stream responded with HTTP {}", response.status()));
    }
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    Ok(TrackInfo::stream(url, header("icy-name"), header("icy-description")))
}

async fn decode_track_route(Query(q): Query<HashMap<String, String>>) -> Response {
    let encoded = q.get("encodedTrack").map(String::as_str).unwrap_or_default();
    match decode_track(encoded) {
        Some(info) => Json(track_json(&info)).into_response(),
        None => error_response(StatusCode::BAD_REQUEST, "encodedTrack is invalid", "/v4/decodetrack"),
    }
}

// ---------------------------------------------------------------------------------------------
// Sessions and players

fn find_session(state: &AppState, id: &str) -> Option<Arc<Session>> {
    state.sessions.get(id).map(|s| s.value().clone())
}

async fn update_session(
    State(state): State<Arc<AppState>>,
    Path(session_id): Path<String>,
    body: Result<Json<SessionUpdate>, JsonRejection>,
) -> Response {
    let path = format!("/v4/sessions/{session_id}");
    let Json(body) = match body {
        Ok(body) => body,
        Err(e) => return error_response(StatusCode::BAD_REQUEST, &e.body_text(), &path),
    };
    let Some(session) = find_session(&state, &session_id) else {
        return error_response(StatusCode::NOT_FOUND, "Session not found", &path);
    };
    if let Some(resuming) = body.resuming {
        session.resuming.store(resuming, Ordering::Relaxed);
    }
    if let Some(timeout) = body.timeout {
        session.resume_timeout_secs.store(timeout.min(3600), Ordering::Relaxed);
    }
    Json(json!({
        "resuming": session.resuming.load(Ordering::Relaxed),
        "timeout": session.resume_timeout_secs.load(Ordering::Relaxed),
    }))
    .into_response()
}

async fn list_players(State(state): State<Arc<AppState>>, Path(session_id): Path<String>) -> Response {
    let Some(session) = find_session(&state, &session_id) else {
        return error_response(StatusCode::NOT_FOUND, "Session not found", "/v4/sessions");
    };
    let players: Vec<Arc<Player>> = session.players.iter().map(|p| p.value().clone()).collect();
    let out = futures_util::future::join_all(players.iter().map(|p| p.snapshot())).await;
    Json(out).into_response()
}

async fn get_player(State(state): State<Arc<AppState>>, Path((session_id, guild)): Path<(String, u64)>) -> Response {
    let path = format!("/v4/sessions/{session_id}/players/{guild}");
    let Some(session) = find_session(&state, &session_id) else {
        return error_response(StatusCode::NOT_FOUND, "Session not found", &path);
    };
    let player = session.players.get(&guild).map(|p| p.value().clone());
    match player {
        Some(player) => Json(player.snapshot().await).into_response(),
        None => error_response(StatusCode::NOT_FOUND, "Player not found", &path),
    }
}

async fn update_player(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild)): Path<(String, u64)>,
    Query(q): Query<HashMap<String, String>>,
    body: Result<Json<PlayerUpdate>, JsonRejection>,
) -> Response {
    let path = format!("/v4/sessions/{session_id}/players/{guild}");
    let Json(body) = match body {
        Ok(body) => body,
        Err(e) => return error_response(StatusCode::BAD_REQUEST, &e.body_text(), &path),
    };
    let Some(session) = find_session(&state, &session_id) else {
        return error_response(StatusCode::NOT_FOUND, "Session not found", &path);
    };

    let existing = session.players.get(&guild).map(|p| p.value().clone());
    let player = match existing {
        Some(player) => player,
        None => {
            if state.draining.load(Ordering::Relaxed) {
                return error_response(StatusCode::SERVICE_UNAVAILABLE, "Node does not accept new players", &path);
            }
            let player = Player::new(
                guild,
                session.user_id,
                Arc::downgrade(&session),
                state.hub.clone(),
                state.cfg.clone(),
                state.scheduler(),
            );
            session.players.entry(guild).or_insert(player).value().clone()
        }
    };

    let no_replace = q.get("noReplace").is_some_and(|v| v == "true");
    match player.apply(body, no_replace).await {
        Ok(()) => Json(player.snapshot().await).into_response(),
        Err(e) => api_error(e, &path),
    }
}

async fn destroy_player(State(state): State<Arc<AppState>>, Path((session_id, guild)): Path<(String, u64)>) -> Response {
    let path = format!("/v4/sessions/{session_id}/players/{guild}");
    let Some(session) = find_session(&state, &session_id) else {
        return error_response(StatusCode::NOT_FOUND, "Session not found", &path);
    };
    if let Some((_, player)) = session.players.remove(&guild) {
        player.destroy().await;
    }
    StatusCode::NO_CONTENT.into_response()
}

// ---------------------------------------------------------------------------------------------
// WebSocket

async fn websocket(State(state): State<Arc<AppState>>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let user_id = headers.get("user-id").and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<u64>().ok());
    let Some(user_id) = user_id else {
        return error_response(StatusCode::BAD_REQUEST, "User-Id header is missing or invalid", "/v4/websocket");
    };
    let resume_id = headers.get("session-id").and_then(|v| v.to_str().ok()).map(str::to_string);
    let client = headers.get("client-name").and_then(|v| v.to_str().ok()).unwrap_or("unknown").to_string();

    if state.draining.load(Ordering::Relaxed) && resume_id.as_deref().and_then(|id| find_session(&state, id)).is_none() {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Node does not accept new sessions", "/v4/websocket");
    }

    ws.on_upgrade(move |socket| run_socket(state, socket, user_id, resume_id, client))
}

fn new_session_id() -> String {
    rand::thread_rng().sample_iter(&Alphanumeric).take(16).map(char::from).collect::<String>().to_lowercase()
}

async fn run_socket(state: Arc<AppState>, mut socket: WebSocket, user_id: u64, resume_id: Option<String>, client: String) {
    // A session that still looks attached is taken over as well: a client only resumes after it lost its socket, so
    // the old one is half-open. Refusing would create a second session with a second driver on the same voice session.
    let resumed_session = resume_id
        .as_deref()
        .and_then(|id| find_session(&state, id))
        .filter(|s| s.user_id == user_id);
    let resumed = resumed_session.is_some();
    let session = resumed_session.unwrap_or_else(|| {
        let session = Session::new(new_session_id(), user_id);
        state.sessions.insert(session.id.clone(), session.clone());
        session
    });
    info!(session = %session.id, resumed, %client, "Client connected");

    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let _ = tx.send(json!({ "op": "ready", "resumed": resumed, "sessionId": session.id }).to_string());
    // The client's load balancer rates nodes by their stats; like Lavalink we send them right after `ready`.
    let _ = tx.send(stats_json(&state).to_string());
    let generation = session.attach(tx);

    let mut player_tick = tokio::time::interval(state.cfg.player_update_interval);
    let mut stats_tick = tokio::time::interval(state.cfg.stats_interval);
    player_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    player_tick.tick().await;
    stats_tick.tick().await;
    let ticking = Arc::new(AtomicBool::new(false));
    let mut undelivered = Vec::new();

    loop {
        tokio::select! {
            incoming = socket.recv() => match incoming {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                Some(Ok(_)) => {}
            },
            outgoing = rx.recv() => match outgoing {
                Some(text) => {
                    if let Err(e) = socket.send(Message::Text(text.clone().into())).await {
                        warn!(session = %session.id, "Sending failed: {e}");
                        undelivered.push(text);
                        break;
                    }
                }
                // The sender was replaced by a resuming socket
                None => break,
            },
            _ = player_tick.tick() => {
                // Skip a round while the previous one is still running, instead of piling up tasks
                if !ticking.swap(true, Ordering::SeqCst) {
                    let players: Vec<Arc<Player>> = session.players.iter().map(|p| p.value().clone()).collect();
                    let session = session.clone();
                    let ticking = ticking.clone();
                    tokio::spawn(async move {
                        let updates = futures_util::future::join_all(players.iter().map(|p| p.tick())).await;
                        for update in updates {
                            session.emit(update.to_string());
                        }
                        ticking.store(false, Ordering::SeqCst);
                    });
                }
            }
            _ = stats_tick.tick() => session.emit(stats_json(&state).to_string()),
        }
    }

    // Events already queued for this socket are not lost; they are replayed on resume
    rx.close();
    while let Ok(text) = rx.try_recv() {
        undelivered.push(text);
    }
    if !session.detach(generation, undelivered) {
        info!(session = %session.id, "Socket replaced by a resumed connection");
        return;
    }
    let resuming = session.resuming.load(Ordering::Relaxed);
    let timeout = Duration::from_secs(session.resume_timeout_secs.load(Ordering::Relaxed));
    if resuming && !timeout.is_zero() {
        info!(session = %session.id, "Connection lost, waiting {}s for resume", timeout.as_secs());
        tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            // Checked and removed in one step, so a resume cannot slip in between
            let expired = state
                .sessions
                .remove_if(&session.id, |_, s| s.generation.load(Ordering::SeqCst) == generation && !s.is_attached());
            if expired.is_some() {
                warn!(session = %session.id, "Resume timeout expired, cleaning up session");
                session.destroy().await;
            }
        });
    } else {
        info!(session = %session.id, "Client disconnected, cleaning up session");
        state.sessions.remove(&session.id);
        session.destroy().await;
    }
}
