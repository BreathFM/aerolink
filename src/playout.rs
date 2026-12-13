//! Real-time playout of a live source with a steady distance to the live position.
//!
//! The source delivers irregularly: in bursts, with gaps, and after a stall often with the missing audio all at once.
//! The playout keeps what arrived in a queue and hands it out in exact real time, so playback never runs faster or
//! slower. The queue is the distance to live; it is kept around `target`:
//!
//! - At the start it fills up to `target` first (the Icecast burst on connect usually does that at once).
//! - When the source stalls longer than the queue lasts, the gap is unavoidable. Playback resumes as soon as `refill`
//!   is queued again, so the next hiccup is covered once more. Nothing is held back beyond that: there is no extra
//!   pause.
//! - A burst after a stall (the source sends what it owes) would leave the queue larger than before. The excess above
//!   `target` is dropped right at the end of the gap, where the cut falls into the silence that was audible anyway.
//! - Above `high` (a source whose clock runs fast, or a burst without a gap) the queue is cut back to `target` at once.
//!
//! Items are whatever is cheap to keep: compressed packets or Ogg pages, each with its length in samples at 48 kHz.
//! Items without length (headers) go out immediately.

use std::{
    collections::VecDeque,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};

use tracing::{info, warn};

use crate::hub::Diagnostics;

const RATE: u64 = 48_000;
/// After a stall the queue is only trimmed when it holds clearly more than `target`; less is normal unevenness.
const TRIM_SLACK: Duration = Duration::from_millis(1000);
/// Being this far behind schedule means the thread itself was held up (e.g. the machine was suspended); the schedule
/// restarts from now instead of handing out everything at once.
const RESYNC_AFTER: Duration = Duration::from_millis(1000);

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub target: Duration,
    pub refill: Duration,
    pub high: Duration,
}

impl Limits {
    /// Distance to live `target`; never more than `max`.
    pub fn new(target: Duration, max: Duration) -> Self {
        let high = max.max(target + TRIM_SLACK * 2);
        Self {
            target,
            refill: target / 2,
            high,
        }
    }
}

/// What to do with the next item.
pub enum Next<T> {
    /// Play it: it is due now.
    Play(T),
    /// Dropped to get back to the target distance. Decoders should still see it to keep their state.
    Drop(T),
}

pub struct Playout<T> {
    rx: flume::Receiver<(T, u64)>,
    queue: VecDeque<(T, u64)>,
    /// Samples queued.
    queued: u64,
    limits: Limits,
    playing: bool,
    /// Whether the queue ran dry since playback started: the next start may trim the burst that follows a stall.
    after_gap: bool,
    gap_since: Option<Instant>,
    next_due: Instant,
    /// Samples still to drop to get back to `target`.
    trim: u64,
    ended: bool,
    diagnostics: Option<Arc<Diagnostics>>,
    label: String,
}

fn samples(d: Duration) -> u64 {
    d.as_micros() as u64 * RATE / 1_000_000
}

fn duration(samples: u64) -> Duration {
    Duration::from_micros(samples * 1_000_000 / RATE)
}

impl<T> Playout<T> {
    pub fn new(
        rx: flume::Receiver<(T, u64)>,
        limits: Limits,
        diagnostics: Option<Arc<Diagnostics>>,
        label: String,
    ) -> Self {
        Self {
            rx,
            queue: VecDeque::new(),
            queued: 0,
            limits,
            playing: false,
            after_gap: false,
            gap_since: None,
            next_due: Instant::now(),
            trim: 0,
            ended: false,
            diagnostics,
            label,
        }
    }

    fn take(&mut self, item: (T, u64)) {
        self.queued += item.1;
        self.queue.push_back(item);
    }

    fn drain(&mut self) {
        while let Ok(item) = self.rx.try_recv() {
            self.take(item);
        }
    }

    /// Waits for input up to `timeout`.
    fn wait_input(&mut self, timeout: Duration) {
        match self.rx.recv_timeout(timeout) {
            Ok(item) => self.take(item),
            Err(flume::RecvTimeoutError::Disconnected) => self.ended = true,
            Err(flume::RecvTimeoutError::Timeout) => {}
        }
    }

    /// Plans to drop what exceeds `target`.
    fn plan_trim(&mut self) {
        let target = samples(self.limits.target);
        self.trim = self.queued.saturating_sub(target);
    }

    /// Queued audio (distance to live in front of the player).
    #[cfg(test)]
    fn queued(&self) -> Duration {
        duration(self.queued)
    }

    /// The next item: blocks until it is due. `None` once the source ended and everything went out.
    pub fn next(&mut self) -> Option<Next<T>> {
        loop {
            self.drain();

            // Items without length (headers) never wait
            if self.queue.front().is_some_and(|(_, len)| *len == 0) {
                let (item, _) = self.queue.pop_front().expect("front exists");
                return Some(Next::Play(item));
            }

            // Dropping to get back to the target distance takes no time
            if self.trim > 0 {
                if let Some((item, len)) = self.queue.pop_front() {
                    self.queued -= len;
                    self.trim = self.trim.saturating_sub(len);
                    if let Some(d) = &self.diagnostics {
                        d.skipped_ms.fetch_add(len * 1000 / RATE, Ordering::Relaxed);
                    }
                    return Some(Next::Drop(item));
                }
                self.trim = 0;
            }

            if !self.playing {
                let start_at = if self.after_gap {
                    self.limits.refill
                } else {
                    self.limits.target
                };
                if self.queued >= samples(start_at) || (self.ended && !self.queue.is_empty()) {
                    self.playing = true;
                    self.next_due = Instant::now();
                    if let Some(since) = self.gap_since.take() {
                        warn!(stream = %self.label, "Source stalled: {} ms without audio", since.elapsed().as_millis());
                    }
                    // A burst at the start or after a stall: cut it here, before anything (more) is heard
                    if self.queued > samples(self.limits.target + TRIM_SLACK) {
                        info!(
                            stream = %self.label,
                            "Dropping {} ms of {} the source sent at once, to stay {} ms behind live",
                            duration(self.queued - samples(self.limits.target)).as_millis(),
                            if self.after_gap { "the audio it owed after a stall" } else { "the burst" },
                            self.limits.target.as_millis()
                        );
                        self.plan_trim();
                    }
                    continue;
                }
                if self.ended {
                    return None;
                }
                self.wait_input(Duration::from_millis(100));
                continue;
            }

            let Some(len) = self.queue.front().map(|(_, len)| *len) else {
                if self.ended {
                    return None;
                }
                // Ran dry: the source stalled longer than the queue lasted
                self.playing = false;
                self.after_gap = true;
                self.gap_since = Some(Instant::now());
                continue;
            };

            if self.queued > samples(self.limits.high) {
                warn!(
                    stream = %self.label,
                    "{} ms queued, more than the {} ms allowed: dropping back to {} ms behind live",
                    duration(self.queued).as_millis(),
                    self.limits.high.as_millis(),
                    self.limits.target.as_millis()
                );
                self.plan_trim();
                continue;
            }

            let now = Instant::now();
            if self.next_due > now {
                std::thread::sleep(self.next_due - now);
                // More may have arrived while sleeping; the item at the front stays the same
                self.drain();
            } else if now - self.next_due > RESYNC_AFTER {
                self.next_due = now;
            }
            let (item, _) = self.queue.pop_front().expect("front exists");
            self.queued -= len;
            self.next_due += duration(len);
            return Some(Next::Play(item));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FRAME: u64 = 960;

    fn limits() -> Limits {
        Limits::new(Duration::from_millis(200), Duration::from_millis(1000))
    }

    /// Reads everything that is due within `window` and returns (played, dropped) counts.
    fn run_for(playout: &mut Playout<u32>, window: Duration) -> (Vec<(u32, Instant)>, usize) {
        let until = Instant::now() + window;
        let (mut played, mut dropped) = (Vec::new(), 0);
        while Instant::now() < until {
            match playout.next() {
                Some(Next::Play(i)) => played.push((i, Instant::now())),
                Some(Next::Drop(_)) => dropped += 1,
                None => break,
            }
        }
        (played, dropped)
    }

    #[test]
    fn plays_in_real_time_after_filling_to_the_target() {
        let (tx, rx) = flume::unbounded();
        let mut playout = Playout::new(rx, limits(), None, "test".into());
        for i in 0..30u32 {
            tx.send((i, FRAME)).unwrap();
        }
        drop(tx);
        let start = Instant::now();
        let (played, dropped) = run_for(&mut playout, Duration::from_secs(2));
        // 30 frames = 600 ms: above the 200 ms target, but within the slack, so nothing is dropped
        assert_eq!(dropped, 0);
        assert_eq!(played.len(), 30);
        let took = played.last().unwrap().1 - start;
        assert!(
            took >= Duration::from_millis(560) && took < Duration::from_millis(700),
            "not real time: {took:?}"
        );
    }

    #[test]
    fn burst_after_a_stall_is_cut_inside_the_gap() {
        let (tx, rx) = flume::unbounded();
        let limits = Limits {
            target: Duration::from_millis(200),
            refill: Duration::from_millis(100),
            high: Duration::from_secs(5),
        };
        let mut playout = Playout::new(rx, limits, None, "test".into());
        for i in 0..10u32 {
            tx.send((i, FRAME)).unwrap();
        }
        let (played, _) = run_for(&mut playout, Duration::from_millis(150));
        assert!(!played.is_empty());
        // The source stalls, then sends 2 s at once
        let sender = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(400));
            for i in 100..200u32 {
                tx.send((i, FRAME)).unwrap();
            }
            std::thread::sleep(Duration::from_millis(600));
        });
        let (played, dropped) = run_for(&mut playout, Duration::from_millis(900));
        sender.join().unwrap();
        // Back at the 200 ms target: the oldest part of the burst was dropped, the newest plays
        assert!(dropped >= 75, "dropped {dropped}");
        assert!(
            played.iter().any(|(i, _)| *i >= 190),
            "the newest audio must play"
        );
        assert!(
            playout.queued() <= Duration::from_millis(260),
            "queued {:?}",
            playout.queued()
        );
    }

    #[test]
    fn a_short_stall_within_the_queue_is_not_noticed() {
        let (tx, rx) = flume::unbounded();
        let mut playout = Playout::new(rx, limits(), None, "test".into());
        let sender = std::thread::spawn(move || {
            // Real time, but with a 150 ms hole (less than the 200 ms queue) and the audio arriving late afterwards
            for i in 0..40u32 {
                if i == 15 {
                    std::thread::sleep(Duration::from_millis(150));
                } else {
                    std::thread::sleep(Duration::from_millis(if i > 15 && i < 23 {
                        0
                    } else {
                        20
                    }));
                }
                tx.send((i, FRAME)).unwrap();
            }
        });
        let (played, dropped) = run_for(&mut playout, Duration::from_millis(1200));
        sender.join().unwrap();
        assert_eq!(dropped, 0);
        let longest = played.windows(2).map(|w| w[1].1 - w[0].1).max().unwrap();
        assert!(
            longest < Duration::from_millis(45),
            "audible gap of {longest:?}"
        );
    }

    #[test]
    fn far_too_much_queued_is_cut_back_to_the_target() {
        let (tx, rx) = flume::unbounded();
        let limits = Limits {
            target: Duration::from_millis(200),
            refill: Duration::from_millis(100),
            high: Duration::from_secs(1),
        };
        let mut playout = Playout::new(rx, limits, None, "test".into());
        tx.send((0, FRAME)).unwrap();
        // 12 frames reach the target, start, then 80 frames (1.6 s) more arrive while playing
        for i in 1..12u32 {
            tx.send((i, FRAME)).unwrap();
        }
        let _ = run_for(&mut playout, Duration::from_millis(30));
        for i in 100..180u32 {
            tx.send((i, FRAME)).unwrap();
        }
        let (_, dropped) = run_for(&mut playout, Duration::from_millis(60));
        assert!(dropped > 60, "dropped {dropped}");
        assert!(playout.queued() <= Duration::from_millis(220));
    }

    #[test]
    fn headers_pass_at_once_and_the_end_flushes() {
        let (tx, rx) = flume::unbounded();
        let mut playout = Playout::new(rx, limits(), None, "test".into());
        tx.send((1, 0)).unwrap();
        tx.send((2, FRAME)).unwrap();
        drop(tx);
        assert!(matches!(playout.next(), Some(Next::Play(1))));
        assert!(
            matches!(playout.next(), Some(Next::Play(2))),
            "a short source still plays out"
        );
        assert!(playout.next().is_none());
    }
}
