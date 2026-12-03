use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::player::Player;

const MAX_PENDING_EVENTS: usize = 512;

/// Eine Client-Sitzung. Überlebt einen WebSocket-Abbruch, wenn der Client Resuming aktiviert hat.
pub struct Session {
    pub id: String,
    pub user_id: u64,
    pub players: DashMap<u64, Arc<Player>>,
    pub resuming: AtomicBool,
    pub resume_timeout_secs: AtomicU64,
    /// Erhöht sich bei jedem (Re-)Connect; veraltete Resume-Timer erkennen daran, dass sie überholt wurden.
    pub generation: AtomicU64,
    ws: Mutex<Option<mpsc::UnboundedSender<String>>>,
    pending: Mutex<VecDeque<String>>,
}

impl Session {
    pub fn new(id: String, user_id: u64) -> Arc<Self> {
        Arc::new(Self {
            id,
            user_id,
            players: DashMap::new(),
            resuming: AtomicBool::new(false),
            resume_timeout_secs: AtomicU64::new(60),
            generation: AtomicU64::new(0),
            ws: Mutex::new(None),
            pending: Mutex::new(VecDeque::new()),
        })
    }

    pub fn is_attached(&self) -> bool {
        self.ws.lock().as_ref().is_some_and(|tx| !tx.is_closed())
    }

    /// Verbindet einen WebSocket mit der Sitzung und liefert verpasste Events nach.
    pub fn attach(&self, tx: mpsc::UnboundedSender<String>) -> u64 {
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        let mut pending = self.pending.lock();
        let mut ws = self.ws.lock();
        for message in pending.drain(..) {
            let _ = tx.send(message);
        }
        *ws = Some(tx);
        generation
    }

    pub fn detach(&self) {
        *self.ws.lock() = None;
    }

    pub fn emit(&self, message: String) {
        if let Some(tx) = self.ws.lock().as_ref() {
            if tx.send(message.clone()).is_ok() {
                return;
            }
        }
        if self.resuming.load(Ordering::Relaxed) {
            let mut pending = self.pending.lock();
            if pending.len() >= MAX_PENDING_EVENTS {
                pending.pop_front();
            }
            pending.push_back(message);
        }
    }

    pub async fn destroy(&self) {
        let players: Vec<Arc<Player>> = self.players.iter().map(|p| p.value().clone()).collect();
        self.players.clear();
        for player in players {
            player.destroy().await;
        }
    }
}
