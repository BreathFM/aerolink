// Die Send-Prüfung für die verschachtelten Futures (Player -> Hub -> Variante -> Hub) braucht mehr als das Standardlimit.
#![recursion_limit = "512"]

mod config;
mod hub;
mod player;
mod protocol;
mod rest;
mod session;
mod transcode;

use std::{
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use dashmap::DashMap;
use parking_lot::Mutex;
use songbird::driver::Scheduler;
use sysinfo::{Pid, ProcessesToUpdate, System};
use tracing::{error, info};

use crate::{config::Config, hub::StreamHub, session::Session};

pub struct AppState {
    pub cfg: Arc<Config>,
    pub hub: Arc<StreamHub>,
    pub sessions: DashMap<String, Arc<Session>>,
    /// Songbirds Scheduler tickt dauerhaft im 20-ms-Takt; wir legen ihn erst an, wenn der erste Player entsteht.
    scheduler: OnceLock<Scheduler>,
    pub started: Instant,
    /// Im Drain-Modus nimmt der Node keine neuen Player an; laufende Player bleiben bestehen.
    pub draining: AtomicBool,
    pub system: Mutex<System>,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,songbird=warn")),
        )
        .init();

    let cfg = match Config::from_env() {
        Ok(cfg) => Arc::new(cfg),
        Err(e) => {
            error!("Ungültige Konfiguration: {e}");
            std::process::exit(2);
        }
    };

    let state = Arc::new(AppState {
        hub: StreamHub::new(cfg.clone()),
        cfg: cfg.clone(),
        sessions: DashMap::new(),
        scheduler: OnceLock::new(),
        started: Instant::now(),
        draining: AtomicBool::new(false),
        system: Mutex::new(System::new()),
    });

    let app = rest::router(state.clone());
    let listener = match tokio::net::TcpListener::bind(cfg.bind).await {
        Ok(l) => l,
        Err(e) => {
            error!("Konnte {} nicht binden: {e}", cfg.bind);
            std::process::exit(1);
        }
    };
    info!("aerolink {} lauscht auf {}", env!("CARGO_PKG_VERSION"), cfg.bind);

    let shutdown_state = state.clone();
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            info!("Beende Node …");
            shutdown_state.draining.store(true, Ordering::Relaxed);
            shutdown_state.hub.shutdown();
        })
        .await;
    if let Err(e) = result {
        error!("Server beendet mit Fehler: {e}");
    }
}

impl AppState {
    pub fn scheduler(&self) -> Scheduler {
        self.scheduler.get_or_init(Scheduler::default).clone()
    }

    pub fn player_counts(&self) -> (usize, usize) {
        let mut total = 0;
        let mut playing = 0;
        for session in self.sessions.iter() {
            for player in session.players.iter() {
                total += 1;
                if player.is_playing() {
                    playing += 1;
                }
            }
        }
        (total, playing)
    }

    /// Prozess-CPU als Anteil der verfügbaren Kerne (0.0–1.0), RSS in Bytes und Kernanzahl.
    pub fn process_usage(&self) -> (f32, u64, usize) {
        let pid = Pid::from_u32(std::process::id());
        let mut sys = self.system.lock();
        sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
        let cores = capacity_cores();
        sys.process(pid)
            .map(|p| ((p.cpu_usage() / 100.0 / cores as f32).clamp(0.0, 1.0), p.memory(), cores))
            .unwrap_or((0.0, 0, cores))
    }

    /// Arbeitsspeicher-Limit des Containers in Bytes (Host-RAM, wenn kein Limit gesetzt ist).
    pub fn memory_limit(&self) -> u64 {
        let host_total = {
            let mut sys = self.system.lock();
            sys.refresh_memory();
            sys.total_memory()
        };
        cgroup_memory_limit().map_or(host_total, |limit| limit.min(host_total.max(1)))
    }
}

/// Anzahl der Kerne, die dieser Prozess nutzen darf (berücksichtigt CPU-Limits von Containern).
fn capacity_cores() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
}

fn cgroup_memory_limit() -> Option<u64> {
    ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"]
        .iter()
        .find_map(|path| std::fs::read_to_string(path).ok())
        .and_then(|raw| raw.trim().parse::<u64>().ok())
}
