// The Send check for the nested futures (player -> hub -> variant -> hub) needs more than the default limit.
#![recursion_limit = "512"]

mod config;
mod hub;
mod player;
mod playout;
mod priority;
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
use tracing::{error, info, warn};

use crate::{config::Config, hub::StreamHub, session::Session};

pub struct AppState {
    pub cfg: Arc<Config>,
    pub hub: Arc<StreamHub>,
    pub sessions: DashMap<String, Arc<Session>>,
    /// Songbird's scheduler ticks every 20 ms for as long as it exists, so we only create it when the first player appears.
    scheduler: OnceLock<Scheduler>,
    pub started: Instant,
    /// In drain mode the node accepts no new players; running players stay.
    pub draining: AtomicBool,
    pub system: Mutex<System>,
}

// Long-running node with many small buffers (pages, packets): mimalloc keeps fragmentation and RSS growth lower
// than the glibc allocator.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const SHUTDOWN_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

/// Ctrl-C and SIGTERM. `docker stop` sends SIGTERM; as PID 1 without a handler the process would ignore it and be
/// killed after the grace period without draining.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

/// `aerolink healthcheck`: used by the Docker HEALTHCHECK, so the image needs no curl. Asks the local node's health
/// endpoint and exits with 0 when it answers 200.
fn healthcheck() -> ! {
    use std::io::{Read, Write};
    let port = std::env::var("NODE_BIND")
        .ok()
        .and_then(|bind| bind.trim().parse::<std::net::SocketAddr>().ok())
        .map_or(2333, |addr| addr.port());
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let timeout = std::time::Duration::from_secs(3);
    let healthy = std::net::TcpStream::connect_timeout(&addr, timeout)
        .and_then(|mut stream| {
            stream.set_read_timeout(Some(timeout))?;
            stream.write_all(b"GET /v4/health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")?;
            let mut head = [0u8; 12];
            stream.read_exact(&mut head)?;
            Ok(head.starts_with(b"HTTP/1.1 200"))
        })
        .unwrap_or(false);
    std::process::exit(if healthy { 0 } else { 1 });
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        healthcheck();
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,songbird=warn")),
        )
        .init();

    let cfg = match Config::from_env() {
        Ok(cfg) => Arc::new(cfg),
        Err(e) => {
            error!("Invalid configuration: {e}");
            std::process::exit(2);
        }
    };

    // Before any other thread exists, so all of them inherit it
    match priority::apply(cfg.audio_priority) {
        Ok(priority::AudioPriority::Normal) => {}
        Ok(reached) => info!("Audio threads run with {reached} priority"),
        Err(e) => warn!(
            "Audio priority: {e}. Other busy programs can delay the audio; in Docker add `ulimits: {{rtprio: 10, nice: 30}}`"
        ),
    }

    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("failed to start the runtime");
    runtime.block_on(serve(cfg));
}

async fn serve(cfg: Arc<Config>) {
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
            error!("Could not bind {}: {e}", cfg.bind);
            std::process::exit(1);
        }
    };
    info!("aerolink {} listening on {}", env!("CARGO_PKG_VERSION"), cfg.bind);

    let shutdown_state = state.clone();
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            info!("Shutting down node ...");
            shutdown_state.draining.store(true, Ordering::Relaxed);
            // Leave the voice channels so clients notice right away and move their players to another node
            let sessions: Vec<Arc<Session>> = shutdown_state.sessions.iter().map(|s| s.value().clone()).collect();
            for session in sessions {
                session.destroy().await;
            }
            shutdown_state.hub.shutdown();
            // Open Lavalink WebSockets would keep the graceful shutdown waiting forever
            tokio::spawn(async {
                tokio::time::sleep(SHUTDOWN_DEADLINE).await;
                info!("Shutdown deadline reached, exiting");
                std::process::exit(0);
            });
        })
        .await;
    if let Err(e) = result {
        error!("Server exited with error: {e}");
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

    /// Process CPU as a share of the available cores (0.0-1.0), RSS in bytes and core count.
    pub fn process_usage(&self) -> (f32, u64, usize) {
        let pid = Pid::from_u32(std::process::id());
        let mut sys = self.system.lock();
        sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
        let cores = capacity_cores();
        sys.process(pid)
            .map(|p| ((p.cpu_usage() / 100.0 / cores as f32).clamp(0.0, 1.0), p.memory(), cores))
            .unwrap_or((0.0, 0, cores))
    }

    /// Memory limit of the container in bytes (host RAM if no limit is set).
    pub fn memory_limit(&self) -> u64 {
        let host_total = {
            let mut sys = self.system.lock();
            sys.refresh_memory();
            sys.total_memory()
        };
        cgroup_memory_limit().map_or(host_total, |limit| limit.min(host_total.max(1)))
    }
}

/// Number of cores this process may use (respects container CPU limits).
fn capacity_cores() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
}

fn cgroup_memory_limit() -> Option<u64> {
    ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"]
        .iter()
        .find_map(|path| std::fs::read_to_string(path).ok())
        .and_then(|raw| raw.trim().parse::<u64>().ok())
}
