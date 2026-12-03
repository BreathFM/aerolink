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

/// A client session. Survives a WebSocket drop if the client enabled resuming.
pub struct Session {
    pub id: String,
    pub user_id: u64,
    pub players: DashMap<u64, Arc<Player>>,
    pub resuming: AtomicBool,
    pub resume_timeout_secs: AtomicU64,
    /// Incremented on every (re)connect; stale resume timers use it to notice they have been superseded.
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

    /// Attaches a WebSocket to the session and replays missed events. A socket that is still attached (for example a
    /// half-open connection the client already gave up on) is replaced; its loop ends when its sender is dropped.
    ///
    /// Lock order everywhere: `pending`, then `ws`. Holding both makes attach, detach and emit atomic with respect to
    /// each other, so no event lands in `pending` after it was replayed.
    pub fn attach(&self, tx: mpsc::UnboundedSender<String>) -> u64 {
        let mut pending = self.pending.lock();
        let mut ws = self.ws.lock();
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        for message in pending.drain(..) {
            let _ = tx.send(message);
        }
        *ws = Some(tx);
        generation
    }

    /// Detaches the socket of `generation`, unless a newer socket took over already (then `false`). Messages that
    /// could not be delivered over it are kept for the resume, in their original order.
    pub fn detach(&self, generation: u64, undelivered: Vec<String>) -> bool {
        let mut pending = self.pending.lock();
        let mut ws = self.ws.lock();
        if self.generation.load(Ordering::SeqCst) != generation {
            return false;
        }
        *ws = None;
        if self.resuming.load(Ordering::Relaxed) {
            for message in undelivered.into_iter().rev() {
                pending.push_front(message);
            }
            while pending.len() > MAX_PENDING_EVENTS {
                pending.pop_front();
            }
        }
        true
    }

    pub fn emit(&self, message: String) {
        let mut pending = self.pending.lock();
        let ws = self.ws.lock();
        let message = match ws.as_ref() {
            Some(tx) => match tx.send(message) {
                Ok(()) => return,
                Err(mpsc::error::SendError(message)) => message,
            },
            None => message,
        };
        drop(ws);
        if self.resuming.load(Ordering::Relaxed) {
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
