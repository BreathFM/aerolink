//! Fetches each radio stream once per node and distributes it to all subscribers (guilds).
//!
//! Ogg streams (e.g. Opus) are split into pages so that late joiners first get the header pages and then the audio
//! from the next clean page boundary.
//! Nothing is decoded here: that happens per player in Songbird (or is skipped entirely with Opus passthrough).

use std::{
    collections::HashMap,
    net::IpAddr,
    io::{self, Read, Seek, SeekFrom},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use bytes::{Buf, Bytes, BytesMut};
use futures_util::StreamExt;
use parking_lot::Mutex;
use symphonia::core::io::MediaSource;
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::{config::Config, transcode};

const SUB_QUEUE_CAPACITY: usize = 1024;
const STALL_TIMEOUT: Duration = Duration::from_secs(15);
/// Longest audio duration a single Ogg page can plausibly contain (30 s at 48 kHz).
const MAX_PLAUSIBLE_PAGE_SAMPLES: u64 = 30 * 48_000;
/// Waiting at least this long counts as a dropout.
const UNDERRUN_THRESHOLD_MS: u64 = 30;
/// Reserve a player keeps (samples). The pages arrive on a steady 20 ms clock and Songbird reads on its own; this much
/// lead covers the difference between the two clocks and short delays of a thread.
const PLAYER_PREBUFFER: u64 = 100 * 48;
/// More than this queued for a player (its mixer stopped reading, e.g. while paused) is dropped back to the reserve.
const PLAYER_MAX_QUEUED: u64 = 1500 * 48;
/// Opus packet of 20 ms digital silence (CELT, the same Songbird sends for silence).
const SILENT_OPUS_FRAME: [u8; 3] = [0xF8, 0xFF, 0xFE];
const READY_TIMEOUT: Duration = Duration::from_secs(10);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
/// Reconnects in a row before the stream is given up (backoff 1, 2, 4 s).
const MAX_RECONNECTS: u32 = 3;
/// A connection that held this long counts as healthy again and resets the reconnect counter.
const RECONNECT_RESET_AFTER: Duration = Duration::from_secs(60);
/// How long a URL whose format could not be converted is distributed raw before conversion is tried again.
const TRANSCODE_FAILED_TTL: Duration = Duration::from_secs(600);

enum Ingest {
    /// Ended normally (no subscribers left, file finished, shutdown).
    Finished,
    /// The connection broke; reconnecting may help.
    Dropped(String),
}

#[derive(Clone, Debug)]
enum Ready {
    Pending,
    Ok,
    Failed(String),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Unknown,
    Ogg,
    Raw,
}

/// Subtracts without going below zero.
fn sub_saturating(counter: &AtomicU64, amount: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    while let Err(actual) = counter.compare_exchange_weak(
        current,
        current.saturating_sub(amount),
        Ordering::Relaxed,
        Ordering::Relaxed,
    ) {
        current = actual;
    }
}

/// A chunk of data for a subscriber; `samples` is the audio length (at 48 kHz), 0 for headers and raw data.
struct Chunk {
    data: Bytes,
    samples: u64,
}

struct Sub {
    tx: flume::Sender<Chunk>,
    /// Audio (in samples) that is queued and not read yet.
    queued: Arc<AtomicU64>,
    joined: bool,
}

impl Sub {
    /// Returns `false` if the subscriber should be removed (gone or too slow).
    fn push(&mut self, data: Bytes, samples: u64) -> bool {
        // Count first, then send: otherwise the reader could subtract the chunk before it has been counted.
        self.queued.fetch_add(samples, Ordering::Relaxed);
        let sent = self.tx.try_send(Chunk { data, samples }).is_ok();
        if !sent {
            sub_saturating(&self.queued, samples);
        }
        sent
    }

    /// All subscribers share the same page bytes. A late joiner sees a jump in the page sequence after the headers;
    /// the Ogg reader only drops a partial packet there, and joiners always start on a page without one.
    fn push_page(&mut self, page: &OggPage, samples: u64) -> bool {
        self.push(page.data.clone(), samples)
    }
}

struct State {
    subs: Vec<Sub>,
    mode: Mode,
    headers: Vec<OggPage>,
    collecting_headers: bool,
    closed: bool,
    chain: Chain,
    /// Granule of the last audio page seen (for the length of the next page).
    last_data_granule: Option<u64>,
    /// Time of the first audio page; everything until `stream_warmup` after it is dropped.
    first_data: Option<Instant>,
    /// Page sequence of the distributed stream, assigned once per page for all subscribers.
    next_seq: u32,
    /// Real-time playout of an Ogg upstream; its pages go through it before they are distributed.
    playout: Option<flume::Sender<(Bytes, u64)>>,
    /// Serial and granule of the last page handed to the playout, for the length of the next one.
    feed_last: Option<(u32, u64)>,
}

impl State {
    /// Audio length of an upstream page (samples at 48 kHz) from the granule positions; 0 for headers and pages
    /// whose length cannot be told (e.g. the first page after joining a stream midway).
    fn feed_length(&mut self, page: &OggPage) -> u64 {
        if page.granule == 0 || page.granule == u64::MAX {
            return 0;
        }
        let len = match self.feed_last {
            Some((serial, last)) if serial == page.serial => page.granule.saturating_sub(last),
            // First page of a stream that starts at zero (a track change in a chained stream)
            _ if page.granule <= MAX_PLAUSIBLE_PAGE_SAMPLES / 10 => page.granule,
            _ => 0,
        };
        self.feed_last = Some((page.serial, page.granule));
        if len > MAX_PLAUSIBLE_PAGE_SAMPLES {
            0
        } else {
            len
        }
    }
}

/// Header pages kept for late joiners. Opus needs two; more only come from a broken upstream.
const MAX_HEADER_PAGES: usize = 8;

/// The converted base stream, only encoded while a player reads it directly.
struct BaseOutput {
    shared: Arc<Shared>,
}

impl transcode::Output for BaseOutput {
    fn wanted(&self) -> bool {
        // While the base is not encoded, nothing is pushed that would notice a player that left
        let mut state = self.shared.state.lock();
        state.subs.retain(|s| !s.tx.is_disconnected());
        !state.subs.is_empty()
    }

    fn emit(&mut self, page: Bytes) -> bool {
        self.shared.push_synth(page)
    }
}

/// State for joining chained Ogg streams (a new logical stream for every track change) into a single one.
#[derive(Default)]
struct Chain {
    /// Serial under which all pages go to the subscribers.
    canon_serial: Option<u32>,
    /// Serial of the logical stream currently being read.
    cur_serial: u32,
    head: Option<OpusHead>,
    /// Skip the header pages of the following stream until the first audio arrives.
    skipping_headers: bool,
    /// The offset is only computed at the first audio page of the following stream, because some sources continue the granule
    /// count on a new track instead of starting at zero.
    pending_rebase: bool,
    granule_offset: u64,
    last_granule: u64,
    /// How often a following stream was appended seamlessly (for tests and diagnostics).
    switches: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct OpusHead {
    channels: u8,
    family: u8,
    rate: u32,
    pre_skip: u16,
}

pub struct Shared {
    url: String,
    state: Mutex<State>,
    ready: watch::Sender<Ready>,
    /// Time (ms since hub start) of the last upstream data chunk received.
    last_data_ms: Arc<AtomicU64>,
    epoch: Instant,
    /// Set by the transcoder thread when it ends; the ingest then ends as well.
    transcoder_done: AtomicBool,
    /// Whether the transcoder has delivered audio yet (otherwise an error counts as "format not supported").
    transcoder_emitted: AtomicBool,
    /// Whether this base stream is converted here; its volume variants then take the decoded audio from `taps`.
    transcoding: AtomicBool,
    taps: transcode::Taps,
    warmup: Duration,
}

/// Which form of a stream a player gets: volume level (0.5 dB steps) and target bitrate in kbit/s.
/// `Variant::default()` is the unchanged base stream.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default, Debug)]
pub struct Variant {
    pub step: i32,
    pub kbps: u32,
}

impl Variant {
    pub fn is_base(self) -> bool {
        self.step == 0 && self.kbps == 0
    }
}

/// Counter for playback dropouts; a player that has to wait for data produces audible silence.
#[derive(Default)]
pub struct Diagnostics {
    pub underruns: AtomicU64,
    pub underrun_ms: AtomicU64,
    pub longest_underrun_ms: AtomicU64,
    pub skipped_ms: AtomicU64,
}

pub struct StreamHub {
    client: reqwest::Client,
    cfg: Arc<Config>,
    /// Key: (URL, volume level). Level 0 is the base stream, other levels are variants of it.
    streams: Mutex<HashMap<(String, Variant), Arc<Shared>>>,
    epoch: Instant,
    shutting_down: AtomicBool,
    /// Streams that could not be converted; they are distributed raw to the players from then on.
    transcode_failed: Mutex<HashMap<String, Instant>>,
    pub diagnostics: Arc<Diagnostics>,
}

/// Reading half of a subscription, which Songbird/Symphonia reads like a file.
pub struct StreamSource {
    rx: flume::Receiver<Chunk>,
    queued: Arc<AtomicU64>,
    /// Upper limit of buffered audio in samples; 0 = unlimited.
    max_queued: u64,
    current: Bytes,
    diagnostics: Arc<Diagnostics>,
    /// Internal readers (volume variants) normally wait for the next page; that is not audible silence.
    count_underruns: bool,
    /// Whether audio has arrived yet. Waiting for the first audio page after joining is startup, not a dropout.
    playing: bool,
    /// For an Ogg stream: keeps the page numbering continuous, and for a player inserts silence (see [`Feed`]).
    feed: Option<Feed>,
    /// A player: once playing it never waits but gets silence (see [`Feed`]). Internal readers wait for the next page.
    never_wait: bool,
}

/// How a reader gets Ogg Opus pages.
///
/// Every reader joins a running stream: after the two header pages it gets the current audio page, whose number is far
/// ahead. The pages are therefore numbered per reader, so the demuxer sees no gap from the first page on.
///
/// Songbird reads every player of a mixer thread (up to 16 guilds) on that same thread. A player that waits for a late
/// page therefore holds up all the others, on other stations too. Once playing, a player never waits: when its reserve
/// ran out it gets a page of silence instead and plays on once the reserve is back. The pages it gets stay one
/// continuous Ogg stream (sequence numbers and granule positions are shifted around inserted and dropped pages), so
/// the demuxer sees neither gaps nor jumps.
#[derive(Default)]
struct Feed {
    serial: u32,
    /// Sequence number and granule position of the last page handed out.
    last_seq: u32,
    last_granule: u64,
    /// Added to the granule positions of incoming pages: samples of silence inserted minus samples dropped.
    granule_shift: i64,
    /// Waiting for the reserve to fill again (startup or after a gap); silence goes out meanwhile.
    filling: bool,
    gap_since: Option<Instant>,
}

impl Feed {
    /// Numbers an incoming page right after the last one, applies the granule shift and remembers where the stream
    /// stands.
    fn pass(&mut self, data: Bytes) -> Bytes {
        if data.len() < 27 || &data[..4] != b"OggS" {
            return data;
        }
        let serial = u32::from_le_bytes(data[14..18].try_into().expect("4 bytes"));
        let original = u32::from_le_bytes(data[18..22].try_into().expect("4 bytes"));
        let new_stream = data[5] & 0x02 != 0 || serial != self.serial;
        if new_stream {
            // A new logical stream starts its own numbering
            self.serial = serial;
            self.granule_shift = 0;
        }
        let seq = if new_stream { original } else { self.last_seq.wrapping_add(1) };
        let granule = u64::from_le_bytes(data[6..14].try_into().expect("8 bytes"));
        let shifted =
            if granule == u64::MAX || granule == 0 { granule } else { granule.wrapping_add_signed(self.granule_shift) };
        self.last_seq = seq;
        if granule != u64::MAX && granule != 0 {
            self.last_granule = shifted;
        }
        if seq == original && self.granule_shift == 0 {
            return data;
        }
        let mut page = data.to_vec();
        page[6..14].copy_from_slice(&shifted.to_le_bytes());
        page[18..22].copy_from_slice(&seq.to_le_bytes());
        page[22..26].fill(0);
        let crc = ogg_crc(&page);
        page[22..26].copy_from_slice(&crc.to_le_bytes());
        Bytes::from(page)
    }

    /// 20 ms of silence as the next page of the stream.
    fn silence(&mut self) -> Bytes {
        self.last_seq = self.last_seq.wrapping_add(1);
        self.last_granule += 960;
        self.granule_shift += 960;
        let mut page = b"OggS".to_vec();
        page.extend_from_slice(&[0, 0]);
        page.extend_from_slice(&self.last_granule.to_le_bytes());
        page.extend_from_slice(&self.serial.to_le_bytes());
        page.extend_from_slice(&self.last_seq.to_le_bytes());
        page.extend_from_slice(&[0; 4]);
        page.extend_from_slice(&[1, SILENT_OPUS_FRAME.len() as u8]);
        page.extend_from_slice(&SILENT_OPUS_FRAME);
        let crc = ogg_crc(&page);
        page[22..26].copy_from_slice(&crc.to_le_bytes());
        Bytes::from(page)
    }

    /// An audio page is left out: the following pages close the gap in time (the numbering continues anyway).
    fn dropped(&mut self, samples: u64) {
        self.granule_shift -= samples as i64;
    }
}

impl StreamSource {
    /// Skips older pages when too much audio has piled up (e.g. a blocked mixer). Without it playback would lag behind
    /// the live position forever. Headers are never skipped.
    fn trim_backlog(&mut self, limit: u64, keep: u64) {
        if limit == 0 || self.queued.load(Ordering::Relaxed) <= limit {
            return;
        }
        let mut skipped = 0u64;
        while self.queued.load(Ordering::Relaxed) > keep {
            match self.rx.try_recv() {
                Ok(chunk) if chunk.samples > 0 => {
                    sub_saturating(&self.queued, chunk.samples);
                    skipped += chunk.samples;
                    if let Some(feed) = self.feed.as_mut() {
                        feed.dropped(chunk.samples);
                    }
                }
                Ok(chunk) => {
                    self.current = match self.feed.as_mut() {
                        Some(feed) => feed.pass(chunk.data),
                        None => chunk.data,
                    };
                    break;
                }
                Err(_) => break,
            }
        }
        if skipped > 0 {
            self.diagnostics.skipped_ms.fetch_add(skipped / 48, Ordering::Relaxed);
            warn!("Player fell behind: skipped {} ms of audio to get back to the live position", skipped / 48);
        }
    }

    /// Next page for a player that is playing; never waits. `None` once the stream ended.
    fn next_page(&mut self) -> Option<Bytes> {
        let feed = self.feed.as_mut().expect("player on Ogg Opus");
        if feed.filling {
            if self.queued.load(Ordering::Relaxed) < PLAYER_PREBUFFER {
                if self.rx.is_disconnected() && self.rx.is_empty() {
                    return None;
                }
                return Some(feed.silence());
            }
            feed.filling = false;
            if let Some(since) = feed.gap_since.take() {
                let ms = since.elapsed().as_millis() as u64;
                self.diagnostics.underrun_ms.fetch_add(ms, Ordering::Relaxed);
                self.diagnostics.longest_underrun_ms.fetch_max(ms, Ordering::Relaxed);
                warn!("Player had no audio for {ms} ms (played silence)");
            }
        }
        self.trim_backlog(PLAYER_MAX_QUEUED, PLAYER_PREBUFFER);
        if !self.current.is_empty() {
            return Some(std::mem::take(&mut self.current));
        }
        let feed = self.feed.as_mut().expect("player on Ogg Opus");
        match self.rx.try_recv() {
            Ok(chunk) => {
                sub_saturating(&self.queued, chunk.samples);
                Some(feed.pass(chunk.data))
            }
            Err(flume::TryRecvError::Empty) => {
                // The reserve ran out: silence until it is back, instead of holding up the mixer thread
                feed.filling = true;
                feed.gap_since = Some(Instant::now());
                self.diagnostics.underruns.fetch_add(1, Ordering::Relaxed);
                Some(feed.silence())
            }
            Err(flume::TryRecvError::Disconnected) => None,
        }
    }

    /// Waits for the next chunk (startup, raw streams and internal readers).
    fn wait_chunk(&mut self) -> io::Result<bool> {
        // Anyone who has to wait here has played everything that was available: that is audible silence.
        let waiting_since = self.rx.is_empty().then(Instant::now);
        let received = self.rx.recv_timeout(STALL_TIMEOUT + Duration::from_secs(5));
        if let Some(since) = waiting_since {
            let waited = since.elapsed().as_millis() as u64;
            if self.count_underruns && self.playing && waited >= UNDERRUN_THRESHOLD_MS && received.is_ok() {
                self.diagnostics.underruns.fetch_add(1, Ordering::Relaxed);
                self.diagnostics.underrun_ms.fetch_add(waited, Ordering::Relaxed);
                self.diagnostics.longest_underrun_ms.fetch_max(waited, Ordering::Relaxed);
                warn!("Player waited {waited} ms for audio data (audible silence)");
            }
        }
        match received {
            Ok(chunk) => {
                let first_audio = !self.playing && chunk.samples > 0;
                self.playing |= chunk.samples > 0;
                sub_saturating(&self.queued, chunk.samples);
                self.current = match self.feed.as_mut() {
                    Some(feed) => feed.pass(chunk.data),
                    None => chunk.data,
                };
                if first_audio && self.never_wait {
                    // Startup (Songbird prepares the track on its own thread): build the reserve before playing
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while self.queued.load(Ordering::Relaxed) < PLAYER_PREBUFFER && Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
                Ok(true)
            }
            Err(flume::RecvTimeoutError::Disconnected) => Ok(false),
            Err(flume::RecvTimeoutError::Timeout) => {
                Err(io::Error::new(io::ErrorKind::TimedOut, "Stream delivers no data"))
            }
        }
    }
}

impl Read for StreamSource {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.current.is_empty() {
            if self.never_wait && self.playing {
                match self.next_page() {
                    Some(page) => self.current = page,
                    None => return Ok(0),
                }
            } else {
                self.trim_backlog(self.max_queued, self.max_queued);
                while self.current.is_empty() {
                    if !self.wait_chunk()? {
                        return Ok(0);
                    }
                }
            }
        }
        let n = buf.len().min(self.current.len());
        buf[..n].copy_from_slice(&self.current[..n]);
        self.current.advance(n);
        Ok(n)
    }
}

impl Seek for StreamSource {
    fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "Live streams are not seekable"))
    }
}

impl MediaSource for StreamSource {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}

/// Songbird is still built on symphonia 0.5 and reads the players' streams through its version of the trait; the node's
/// own converters use the current one above.
impl songbird::input::core::io::MediaSource for StreamSource {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}

/// Watches whether the upstream still delivers data (independent of the reading half).
pub struct Monitor {
    last_data_ms: Arc<AtomicU64>,
    epoch: Instant,
}

pub struct Subscription {
    pub source: StreamSource,
    pub monitor: Monitor,
}

impl Monitor {
    /// How long nothing has arrived from the upstream.
    pub fn silence(&self) -> Duration {
        let now = self.epoch.elapsed().as_millis() as u64;
        Duration::from_millis(now.saturating_sub(self.last_data_ms.load(Ordering::Relaxed)))
    }
}

impl StreamHub {
    pub fn new(cfg: Arc<Config>) -> Arc<Self> {
        let client = reqwest::Client::builder()
            .user_agent("aerolink/0.1")
            .connect_timeout(Duration::from_secs(8))
            .redirect(reqwest::redirect::Policy::custom({
                let allow_private = cfg.allow_private_hosts;
                let allowed_hosts = cfg.allowed_hosts.clone();
                move |attempt| {
                    let host = attempt.url().host_str().unwrap_or_default().to_lowercase();
                    // Host names are checked by the resolver at connect time; literal addresses never reach it.
                    let blocked = !allow_private
                        && !allowed_hosts.contains(&host)
                        && literal_ip(&host).is_some_and(is_blocked_ip);
                    if attempt.previous().len() >= 3 || blocked {
                        attempt.stop()
                    } else {
                        attempt.follow()
                    }
                }
            }))
            .dns_resolver(Arc::new(GuardedResolver {
                allow_private: cfg.allow_private_hosts,
                allowed_hosts: cfg.allowed_hosts.clone(),
            }))
            .build()
            .expect("failed to build HTTP client");
        Arc::new(Self {
            client,
            cfg,
            streams: Mutex::new(HashMap::new()),
            epoch: Instant::now(),
            shutting_down: AtomicBool::new(false),
            transcode_failed: Mutex::new(HashMap::new()),
            diagnostics: Arc::new(Diagnostics::default()),
        })
    }

    /// Distance to live of everything the node paces itself.
    pub fn playout_limits(&self) -> crate::playout::Limits {
        crate::playout::Limits::new(self.cfg.stream_cushion, self.cfg.max_latency)
    }

    pub fn client(&self) -> &reqwest::Client {
        &self.client
    }

    #[cfg(test)]
    fn chain_switches(&self, url: &str) -> u32 {
        self.streams.lock().get(&(url.to_string(), Variant::default())).map_or(0, |s| s.state.lock().chain.switches)
    }

    /// Number of volume variants currently running.
    /// Whether conversion failed for this URL recently, so it is distributed raw instead.
    fn transcode_failed(&self, url: &str) -> bool {
        let mut failed = self.transcode_failed.lock();
        failed.retain(|_, at| at.elapsed() < TRANSCODE_FAILED_TTL);
        failed.contains_key(url)
    }

    /// The variant a player gets for `wanted`. Every variant costs a decoder and an encoder thread, so their number per
    /// stream is limited. Beyond the limit the player shares the nearest existing variant with the same bitrate (or the
    /// base stream) and applies the remaining gain itself.
    pub fn resolve_variant(&self, url: &str, wanted: Variant) -> Variant {
        if wanted.is_base() {
            return wanted;
        }
        let streams = self.streams.lock();
        let running: Vec<Variant> = streams
            .iter()
            .filter(|((u, v), shared)| u == url && !v.is_base() && !shared.state.lock().closed)
            .map(|((_, v), _)| *v)
            .collect();
        if running.contains(&wanted) || running.len() < self.cfg.max_variants_per_stream {
            return wanted;
        }
        running
            .into_iter()
            .filter(|v| v.kbps == wanted.kbps)
            .min_by_key(|v| (v.step - wanted.step).abs())
            .unwrap_or_default()
    }

    pub fn variant_streams(&self) -> usize {
        self.streams.lock().keys().filter(|(_, variant)| !variant.is_base()).count()
    }

    pub fn active_streams(&self) -> usize {
        self.streams.lock().len()
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Relaxed);
    }

    /// Prevents clients from pointing the node at internal services (loopback, private networks, metadata).
    pub async fn validate_url(&self, url: &str) -> Result<(), String> {
        let parsed = reqwest::Url::parse(url).map_err(|_| "Invalid URL".to_string())?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err("Only http and https are supported".into());
        }
        if self.cfg.allow_private_hosts {
            return Ok(());
        }
        let host = parsed.host_str().ok_or_else(|| "URL has no host".to_string())?;
        if self.cfg.allowed_hosts.iter().any(|allowed| allowed.eq_ignore_ascii_case(host)) {
            return Ok(());
        }
        if let Some(ip) = literal_ip(host) {
            return if is_blocked_ip(ip) { Err("Host points to an internal address".into()) } else { Ok(()) };
        }
        let port = parsed.port_or_known_default().unwrap_or(80);
        let addrs = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| format!("Host could not be resolved: {e}"))?;
        for addr in addrs {
            if is_blocked_ip(addr.ip()) {
                return Err("Host points to an internal address".into());
            }
        }
        Ok(())
    }

    /// `player`: whether a player (audible playback) is reading; internal readers do not count for the dropout diagnostics.
    pub async fn subscribe(self: &Arc<Self>, url: &str, variant: Variant, player: bool) -> Result<Subscription, String> {
        self.validate_url(url).await?;
        for attempt in 0..2 {
            let shared = self.get_or_start(url, variant);
            let mut rx = shared.ready.subscribe();
            let wait = async {
                loop {
                    match rx.borrow_and_update().clone() {
                        Ready::Ok => return Ok(()),
                        Ready::Failed(e) => return Err(e),
                        Ready::Pending => {}
                    }
                    if rx.changed().await.is_err() {
                        return Err("Stream ended".to_string());
                    }
                }
            };
            match tokio::time::timeout(READY_TIMEOUT, wait).await {
                Err(_) => return Err("Timed out connecting to the stream".into()),
                // The format could not be converted: the next attempt distributes it raw, so the first caller gets
                // the stream as well instead of an error.
                Ok(Err(_)) if variant.is_base() && attempt == 0 && self.transcode_failed(url) => continue,
                Ok(Err(e)) => return Err(e),
                Ok(Ok(())) => {}
            }

            if let Some((rx, queued, ogg)) = shared.add_subscriber() {
                let max_queued = self.cfg.max_latency.as_millis() as u64 * 48;
                return Ok(Subscription {
                    source: StreamSource {
                        rx,
                        queued,
                        max_queued,
                        current: Bytes::new(),
                        diagnostics: self.diagnostics.clone(),
                        count_underruns: player,
                        playing: false,
                        feed: ogg.then(Feed::default),
                        never_wait: player && ogg,
                    },
                    monitor: Monitor { last_data_ms: shared.last_data_ms.clone(), epoch: shared.epoch },
                });
            }
        }
        Err("Could not subscribe to the stream".into())
    }

    fn get_or_start(self: &Arc<Self>, url: &str, variant: Variant) -> Arc<Shared> {
        let mut streams = self.streams.lock();
        if let Some(existing) = streams.get(&(url.to_string(), variant)) {
            if !existing.state.lock().closed {
                return existing.clone();
            }
        }

        let (ready, _) = watch::channel(Ready::Pending);
        let shared = Arc::new(Shared {
            url: url.to_string(),
            state: Mutex::new(State {
                subs: Vec::new(),
                mode: Mode::Unknown,
                headers: Vec::new(),
                collecting_headers: false,
                closed: false,
                chain: Chain::default(),
                last_data_granule: None,
                first_data: None,
                next_seq: 0,
                playout: None,
                feed_last: None,
            }),
            ready,
            last_data_ms: Arc::new(AtomicU64::new(self.epoch.elapsed().as_millis() as u64)),
            epoch: self.epoch,
            transcoder_done: AtomicBool::new(false),
            transcoder_emitted: AtomicBool::new(false),
            transcoding: AtomicBool::new(false),
            taps: transcode::Taps::default(),
            warmup: self.cfg.stream_warmup,
        });
        streams.insert((url.to_string(), variant), shared.clone());

        let hub = self.clone();
        let task_shared = shared.clone();
        tokio::spawn(async move {
            let result = if variant.is_base() { task_shared.run(&hub).await } else { task_shared.run_variant(&hub, variant).await };
            if let Err(e) = &result {
                warn!(url = %task_shared.url, ?variant, "Stream ended: {e}");
            }
            task_shared.close(result.err());
            let mut streams = hub.streams.lock();
            let key = (task_shared.url.clone(), variant);
            if streams.get(&key).is_some_and(|s| Arc::ptr_eq(s, &task_shared)) {
                streams.remove(&key);
            }
        });

        shared
    }
}

impl Shared {
    fn close(&self, error: Option<String>) {
        let mut state = self.state.lock();
        state.closed = true;
        state.subs.clear();
        // Ends the playout thread
        state.playout = None;
        drop(state);
        self.ready.send_if_modified(|r| {
            if matches!(r, Ready::Pending) {
                *r = Ready::Failed(error.unwrap_or_else(|| "Stream ended".into()));
                true
            } else {
                false
            }
        });
    }

    /// The receiving end, its queue counter and whether the stream is made of Ogg pages.
    fn add_subscriber(&self) -> Option<(flume::Receiver<Chunk>, Arc<AtomicU64>, bool)> {
        let mut state = self.state.lock();
        if state.closed {
            return None;
        }
        let (tx, rx) = flume::bounded(SUB_QUEUE_CAPACITY);
        let queued = Arc::new(AtomicU64::new(0));
        let mut sub = Sub { tx, queued: queued.clone(), joined: state.mode != Mode::Ogg };
        if state.mode == Mode::Ogg {
            for header in &state.headers {
                if !sub.push_page(header, 0) {
                    return None;
                }
            }
        }
        let ogg = state.mode == Mode::Ogg;
        state.subs.push(sub);
        Some((rx, queued, ogg))
    }

    /// Reads the upstream and distributes it. A live stream that breaks off after it was running is reconnected a few
    /// times with backoff, keeping all subscribers: otherwise every guild on this station would lose its track at once.
    async fn run(self: &Arc<Self>, hub: &Arc<StreamHub>) -> Result<(), String> {
        let mut transcoder_tx: Option<flume::Sender<Bytes>> = None;
        let mut failures = 0u32;
        loop {
            let connected_at = Instant::now();
            let error = match self.ingest(hub, &mut transcoder_tx).await {
                Ok(Ingest::Finished) => return Ok(()),
                Ok(Ingest::Dropped(reason)) => reason,
                Err(e) => return Err(e),
            };
            // Only a stream that already played is worth reconnecting; a broken URL fails right away.
            let was_ready = matches!(*self.ready.borrow(), Ready::Ok);
            let has_subs = !self.state.lock().subs.is_empty() || !self.taps.is_empty();
            if connected_at.elapsed() >= RECONNECT_RESET_AFTER {
                failures = 0;
            }
            failures += 1;
            if !was_ready || !has_subs || failures > MAX_RECONNECTS || hub.shutting_down.load(Ordering::Relaxed) {
                return Err(error);
            }
            let delay = Duration::from_secs(1 << (failures - 1));
            warn!(url = %self.url, attempt = failures, "Upstream dropped ({error}), reconnecting in {delay:?}");
            tokio::time::sleep(delay).await;
        }
    }

    /// One connection to the upstream. `Dropped` means the connection broke and may be retried.
    async fn ingest(
        self: &Arc<Self>,
        hub: &Arc<StreamHub>,
        transcoder_tx: &mut Option<flume::Sender<Bytes>>,
    ) -> Result<Ingest, String> {
        // Without a deadline a server that accepts the connection but never answers would block this URL for good:
        // the stream stays registered and every new subscriber runs into its ready timeout.
        let request = hub.client.get(&self.url).header("Icy-MetaData", "0").send();
        let response = match tokio::time::timeout(RESPONSE_TIMEOUT, request).await {
            Err(_) => return Ok(Ingest::Dropped("Timed out waiting for the stream's response".into())),
            Ok(Err(e)) => return Ok(Ingest::Dropped(format!("Connection failed: {e}"))),
            Ok(Ok(response)) => response,
        };
        if !response.status().is_success() {
            let error = format!("Stream responded with HTTP {}", response.status());
            // Server errors are often temporary (restart of the stream server), client errors are not
            return if response.status().is_server_error() { Ok(Ingest::Dropped(error)) } else { Err(error) };
        }
        // Live streams have no length. A file with a length simply ends and must not be fetched again.
        let live = response.content_length().is_none();

        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let first_connect = matches!(self.state.lock().mode, Mode::Unknown) && transcoder_tx.is_none();
        if first_connect {
            let transcode = hub.cfg.shared_transcode
                && transcode::is_transcodable(&content_type)
                && !hub.transcode_failed(&self.url);
            info!(url = %self.url, %content_type, transcode, "Ingest started");
            if transcode {
                *transcoder_tx = Some(self.start_transcoder(hub));
            }
        } else {
            let transcoding = transcoder_tx.is_some();
            if transcoding != (hub.cfg.shared_transcode && transcode::is_transcodable(&content_type)) {
                return Err(format!("Stream format changed on reconnect ({content_type})"));
            }
            info!(url = %self.url, "Upstream reconnected");
        }

        let mut stream = response.bytes_stream();
        // A partial page from the previous connection would corrupt the first page of this one
        let mut buf = BytesMut::new();
        let mut empty_since: Option<Instant> = None;

        loop {
            if hub.shutting_down.load(Ordering::Relaxed) {
                return Ok(Ingest::Finished);
            }
            if self.transcoder_done.load(Ordering::Relaxed) {
                return Err("Conversion ended".into());
            }
            let chunk = match tokio::time::timeout(STALL_TIMEOUT, stream.next()).await {
                Err(_) => return Ok(Ingest::Dropped("Upstream stopped delivering data".into())),
                Ok(None) if live => return Ok(Ingest::Dropped("Upstream closed the connection".into())),
                Ok(None) => return Ok(Ingest::Finished),
                Ok(Some(Err(e))) => return Ok(Ingest::Dropped(format!("Read error: {e}"))),
                Ok(Some(Ok(chunk))) => chunk,
            };
            self.last_data_ms.store(self.epoch.elapsed().as_millis() as u64, Ordering::Relaxed);

            match transcoder_tx.as_ref() {
                Some(tx) => {
                    if tx.send_async(chunk).await.is_err() {
                        return Err("Conversion ended".into());
                    }
                }
                None => {
                    if self.handle_chunk(hub, &mut buf, chunk)? && !matches!(*self.ready.borrow(), Ready::Ok) {
                        self.ready.send_replace(Ready::Ok);
                    }
                }
            }

            let has_subs = !self.state.lock().subs.is_empty() || !self.taps.is_empty();
            if has_subs {
                empty_since = None;
            } else if empty_since.get_or_insert_with(Instant::now).elapsed() > hub.cfg.idle_ingest_timeout {
                debug!(url = %self.url, "No subscribers left, ending ingest");
                return Ok(Ingest::Finished);
            }
        }
    }

    /// Volume variant: fed by the base stream (shared with all other players), applies the gain and encodes once more.
    /// All players with this volume get the result via passthrough. A converted base stream hands over its decoded
    /// audio; an Opus upstream is decoded here.
    async fn run_variant(self: &Arc<Self>, hub: &Arc<StreamHub>, variant: Variant) -> Result<(), String> {
        let base = hub.subscribe(&self.url, Variant::default(), false).await?;
        info!(url = %self.url, step = variant.step, kbps = variant.kbps, "Variant started ({:+.1} dB)", variant.step as f32 * 0.5);

        {
            let mut state = self.state.lock();
            state.mode = Mode::Ogg;
            state.collecting_headers = true;
        }
        let shared = self.clone();
        // Variant matched to the voice channel bitrate: do not send more than the channel accepts
        let bitrate = if variant.kbps > 0 {
            (variant.kbps as i32 * 1000).max(16_000)
        } else {
            hub.cfg.opus_bitrate
        };
        let complexity = hub.cfg.opus_complexity;
        let gain = transcode::gain_for_step(variant.step);
        let settings = transcode::Settings { bitrate, complexity };
        let base_shared = hub.streams.lock().get(&(self.url.clone(), Variant::default())).cloned();
        let spawned = match base_shared.filter(|b| b.transcoding.load(Ordering::Relaxed)) {
            // Converted here: take the decoded audio straight from the converter instead of decoding its Opus again.
            // The frames arrive in real time from the converter's playout; each goes out as soon as it is encoded.
            Some(base_shared) => {
                drop(base);
                let (tx, rx) = flume::bounded(SUB_QUEUE_CAPACITY);
                base_shared.taps.add(tx);
                std::thread::Builder::new().name("variant".into()).spawn(move || {
                    let result =
                        catch_panic(|| transcode::run_pcm_gain(rx, settings, gain, |page| shared.push_synth(page)));
                    if let Err(e) = result {
                        warn!(url = %shared.url, "Variant ended: {e}");
                    }
                    shared.transcoder_done.store(true, Ordering::Relaxed);
                })
            }
            // An Opus upstream: decode its pages (they arrive in real time from the base stream's playout), apply the
            // gain, encode again.
            None => std::thread::Builder::new().name("variant".into()).spawn(move || {
                let result = catch_panic(|| {
                    transcode::run_opus_gain(base.source, settings, gain, |page| shared.push_synth(page))
                });
                if let Err(e) = result {
                    warn!(url = %shared.url, "Variant ended: {e}");
                }
                shared.transcoder_done.store(true, Ordering::Relaxed);
            }),
        };
        spawned.map_err(|e| format!("Could not start thread: {e}"))?;

        let mut empty_since: Option<Instant> = None;
        loop {
            if hub.shutting_down.load(Ordering::Relaxed) || self.transcoder_done.load(Ordering::Relaxed) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            let has_subs = !self.state.lock().subs.is_empty();
            if has_subs {
                empty_since = None;
            } else if empty_since.get_or_insert_with(Instant::now).elapsed() > hub.cfg.idle_ingest_timeout {
                debug!(url = %self.url, ?variant, "No subscribers left, ending variant");
                return Ok(());
            }
        }
    }

    /// Starts the transcoder thread and returns the channel the ingest uses to hand it the raw data.
    fn start_transcoder(self: &Arc<Self>, hub: &Arc<StreamHub>) -> flume::Sender<Bytes> {
        {
            let mut state = self.state.lock();
            state.mode = Mode::Ogg;
            state.collecting_headers = true;
        }

        // The converter reads ahead into its playout as fast as data arrives, so this rarely holds more than a chunk
        let (tx, rx) = flume::bounded::<Bytes>(1024);
        let shared = self.clone();
        let hub = hub.clone();
        let (bitrate, complexity) = (hub.cfg.opus_bitrate, hub.cfg.opus_complexity);
        let pacing = transcode::Pacing {
            limits: hub.playout_limits(),
            diagnostics: hub.diagnostics.clone(),
            label: self.url.clone(),
        };
        self.transcoding.store(true, Ordering::Relaxed);
        let spawned = std::thread::Builder::new().name("transcode".into()).spawn(move || {
            let out = BaseOutput { shared: shared.clone() };
            let result = catch_panic(|| {
                transcode::run(rx, transcode::Settings { bitrate, complexity }, Some(pacing), Some(&shared.taps), out)
            });
            match result {
                Ok(()) => {}
                Err(e) => {
                    warn!(url = %shared.url, "Conversion failed: {e}");
                    if !shared.transcoder_emitted.load(Ordering::Relaxed) {
                        // Format could not be converted: distribute raw on the next attempt
                        hub.transcode_failed.lock().insert(shared.url.clone(), Instant::now());
                    }
                }
            }
            shared.transcoder_done.store(true, Ordering::Relaxed);
        });
        if let Err(e) = spawned {
            warn!("Transcoder-Could not start thread: {e}");
            self.transcoder_done.store(true, Ordering::Relaxed);
        }
        tx
    }

    /// Starts the real-time playout of an Ogg upstream and returns the channel the ingest hands it the pages through.
    fn start_playout(self: &Arc<Self>, hub: &Arc<StreamHub>) -> flume::Sender<(Bytes, u64)> {
        let (tx, rx) = flume::unbounded();
        let shared = self.clone();
        let limits = hub.playout_limits();
        let diagnostics = hub.diagnostics.clone();
        let spawned = std::thread::Builder::new().name("playout".into()).spawn(move || {
            let mut playout = crate::playout::Playout::new(rx, limits, Some(diagnostics), shared.url.clone());
            while let Some(next) = playout.next() {
                let delivered = match next {
                    crate::playout::Next::Play(page) => shared.route_synth(page, true),
                    crate::playout::Next::Drop(page) => shared.route_synth(page, false),
                };
                if !delivered {
                    break;
                }
            }
        });
        if let Err(e) = spawned {
            warn!("Playout: could not start thread: {e}");
        }
        tx
    }

    /// Accepts an Ogg page produced by the node (converter, variant, playout) and distributes it like a page of an
    /// Opus stream.
    fn push_synth(&self, data: Bytes) -> bool {
        self.route_synth(data, true)
    }

    /// `deliver = false`: a page the playout dropped. It still counts for the stream's numbering and timing, so the
    /// next page does not look like it contained the whole gap.
    fn route_synth(&self, data: Bytes, deliver: bool) -> bool {
        self.last_data_ms.store(self.epoch.elapsed().as_millis() as u64, Ordering::Relaxed);
        let mut state = self.state.lock();
        if state.closed {
            return false;
        }
        let mut buf = BytesMut::from(data);
        while let Ok(Some(page)) = OggPage::take(&mut buf) {
            Self::route_page(&mut state, page, self.warmup, deliver);
        }
        let ready = !state.collecting_headers;
        drop(state);

        if ready {
            self.transcoder_emitted.store(true, Ordering::Relaxed);
            if !matches!(*self.ready.borrow(), Ready::Ok) {
                self.ready.send_replace(Ready::Ok);
            }
        }
        true
    }

    /// Returns `true` as soon as new subscribers can be served sensibly.
    fn handle_chunk(self: &Arc<Self>, hub: &Arc<StreamHub>, buf: &mut BytesMut, chunk: Bytes) -> Result<bool, String> {
        let mut state = self.state.lock();
        buf.extend_from_slice(&chunk);

        if state.mode == Mode::Unknown {
            if buf.len() < 4 {
                return Ok(false);
            }
            if &buf[..4] == b"OggS" {
                state.mode = Mode::Ogg;
                state.collecting_headers = true;
                if !hub.cfg.stream_cushion.is_zero() {
                    state.playout = Some(self.start_playout(hub));
                }
            } else {
                state.mode = Mode::Raw;
            }
        }

        match state.mode {
            Mode::Raw => {
                let data = buf.split().freeze();
                state.subs.retain_mut(|s| s.push(data.clone(), 0));
                Ok(true)
            }
            Mode::Ogg => {
                while let Some(page) = OggPage::take(buf)? {
                    match state.playout.clone() {
                        Some(playout) => {
                            let len = state.feed_length(&page);
                            if playout.send((page.data, len)).is_err() {
                                return Err("Playout ended".into());
                            }
                        }
                        None => Self::route_page(&mut state, page, self.warmup, true),
                    }
                }
                Ok(!state.collecting_headers)
            }
            Mode::Unknown => Ok(false),
        }
    }

    /// Joins chained Opus streams seamlessly. Otherwise Symphonia ends the track at every chain boundary and
    /// the bot would have to restart the stream on every track change (audible gap).
    fn normalize(state: &mut State, page: OggPage) -> Option<(OggPage, u32, u64)> {
        let chain = &mut state.chain;
        let Some(canon) = chain.canon_serial else {
            chain.canon_serial = Some(page.serial);
            chain.cur_serial = page.serial;
            chain.head = page.opus_head();
            chain.last_granule = page.granule;
            let (serial, granule) = (page.serial, page.granule);
            return Some((page, serial, granule));
        };

        if page.serial != chain.cur_serial {
            if !page.is_bos() {
                return None; // page of an unknown stream
            }
            return match (chain.head, page.opus_head()) {
                (Some(a), Some(b)) if a.channels == b.channels && a.family == b.family && a.rate == b.rate => {
                    chain.cur_serial = page.serial;
                    chain.skipping_headers = true;
                    chain.pending_rebase = true;
                    chain.switches += 1;
                    None
                }
                _ => {
                    // Other format: cannot be joined, behaves as without normalization (client restarts).
                    *chain = Chain { canon_serial: Some(page.serial), cur_serial: page.serial, head: page.opus_head(), ..Chain::default() };
                    let (serial, granule) = (page.serial, page.granule);
                    Some((page, serial, granule))
                }
            };
        }

        if chain.skipping_headers {
            if page.granule == 0 {
                return None;
            }
            chain.skipping_headers = false;
        }
        if chain.pending_rebase && page.granule != u64::MAX {
            // The following stream continues from the last position. Its first page normally starts the track, so its
            // own samples count on top; a page from the middle of a stream (huge granule) is attached without length.
            chain.granule_offset = if page.granule <= MAX_PLAUSIBLE_PAGE_SAMPLES {
                chain.last_granule
            } else {
                chain.last_granule.wrapping_sub(page.granule)
            };
            chain.pending_rebase = false;
        }

        let granule = if page.granule == u64::MAX { u64::MAX } else { page.granule.wrapping_add(chain.granule_offset) };
        if granule != u64::MAX {
            chain.last_granule = granule;
        }
        Some((page, canon, granule))
    }

    fn route_page(state: &mut State, page: OggPage, warmup: Duration, deliver: bool) {
        let Some((page, serial, granule)) = Self::normalize(state, page) else {
            return;
        };
        if page.is_bos() {
            // New logical stream (e.g. after a metadata change): collect the headers again.
            state.headers.clear();
            state.collecting_headers = true;
            state.next_seq = 0;
        }
        if !deliver {
            // Dropped by the playout: only its position counts, so the next page's length stays right
            if granule != u64::MAX && granule != 0 {
                state.last_data_granule = Some(granule);
            }
            return;
        }
        let page = page.rewritten(serial, granule, state.next_seq);
        state.next_seq = state.next_seq.wrapping_add(1);

        if state.collecting_headers && page.granule == 0 {
            if state.headers.len() >= MAX_HEADER_PAGES {
                return;
            }
            state.headers.push(page.clone());
            // Late joiners get the headers known so far when they join, everyone else gets them here.
            state.subs.retain_mut(|s| s.push_page(&page, 0));
            return;
        }

        // Page length from the granule difference to the previous audio page
        let mut samples = match (state.last_data_granule, page.granule) {
            (_, u64::MAX) => 0,
            (Some(prev), g) => g.saturating_sub(prev),
            (None, _) => 0,
        };
        // A page never contains minutes of audio; such a jump would be a counting error (e.g. at a chain boundary) and
        // would trigger the latency limit. Better to pass it on without a length and log the situation.
        if samples > MAX_PLAUSIBLE_PAGE_SAMPLES {
            warn!(
                previous = ?state.last_data_granule,
                granule = page.granule,
                serial = page.serial,
                samples,
                "Implausible page length, counted as 0"
            );
            samples = 0;
        }
        if page.granule != u64::MAX {
            state.last_data_granule = Some(page.granule);
        }

        // Optional: drop the burst right after connecting (the first seconds are already played data)
        if !warmup.is_zero() {
            let first = *state.first_data.get_or_insert_with(Instant::now);
            if first.elapsed() < warmup {
                return;
            }
        }
        state.collecting_headers = false;

        let clean_start = !page.is_continued();
        state.subs.retain_mut(|s| {
            if !s.joined {
                if !clean_start {
                    return true;
                }
                s.joined = true;
            }
            s.push_page(&page, samples)
        });
    }
}

#[derive(Clone)]
struct OggPage {
    data: Bytes,
    serial: u32,
    granule: u64,
}

impl OggPage {
    fn is_bos(&self) -> bool {
        self.data[5] & 0x02 != 0
    }

    fn is_continued(&self) -> bool {
        self.data[5] & 0x01 != 0
    }

    fn payload(&self) -> &[u8] {
        let segments = self.data[26] as usize;
        &self.data[(27 + segments).min(self.data.len())..]
    }

    /// Reads the OpusHead if this page contains it as its first packet.
    fn opus_head(&self) -> Option<OpusHead> {
        let p = self.payload();
        (p.len() >= 19 && &p[..8] == b"OpusHead").then(|| OpusHead {
            channels: p[9],
            pre_skip: u16::from_le_bytes([p[10], p[11]]),
            rate: u32::from_le_bytes([p[12], p[13], p[14], p[15]]),
            family: p[18],
        })
    }

    /// Copy with a new serial and granule position; the EOS flag is dropped because the stream continues.
    /// The page as it is distributed: canonical serial, joined granule, stream sequence, no end-of-stream flag.
    /// Pages the node generated itself usually match already and are passed on without a copy.
    fn rewritten(&self, serial: u32, granule: u64, seq: u32) -> OggPage {
        let d = &self.data;
        if d[5] & 0x04 == 0
            && d[6..14] == granule.to_le_bytes()
            && d[14..18] == serial.to_le_bytes()
            && d[18..22] == seq.to_le_bytes()
        {
            return OggPage { data: self.data.clone(), serial, granule };
        }
        let mut out = self.data.to_vec();
        out[5] &= !0x04;
        out[6..14].copy_from_slice(&granule.to_le_bytes());
        out[14..18].copy_from_slice(&serial.to_le_bytes());
        out[18..22].copy_from_slice(&seq.to_le_bytes());
        out[22..26].fill(0);
        let crc = ogg_crc(&out);
        out[22..26].copy_from_slice(&crc.to_le_bytes());
        OggPage { data: Bytes::from(out), serial, granule }
    }

    /// Takes the next complete page from the buffer; resynchronizes on garbage.
    fn take(buf: &mut BytesMut) -> Result<Option<OggPage>, String> {
        loop {
            match find_capture(buf) {
                None => {
                    // The last 3 bytes could be the start of "OggS".
                    let keep = buf.len().min(3);
                    let drop = buf.len() - keep;
                    buf.advance(drop);
                    return Ok(None);
                }
                Some(pos) if pos > 0 => buf.advance(pos),
                Some(_) => {}
            }

            if buf.len() < 27 {
                return Ok(None);
            }
            // "OggS" can also appear inside audio data. A real page has version 0 and a matching checksum; anything
            // else is skipped and the search continues behind it.
            if buf[4] != 0 {
                buf.advance(1);
                continue;
            }
            let segments = buf[26] as usize;
            if buf.len() < 27 + segments {
                return Ok(None);
            }
            let payload: usize = buf[27..27 + segments].iter().map(|&b| b as usize).sum();
            let total = 27 + segments + payload;
            if buf.len() < total {
                return Ok(None);
            }
            let stored = u32::from_le_bytes(buf[22..26].try_into().expect("4 Bytes"));
            let mut check = buf[..total].to_vec();
            check[22..26].fill(0);
            if ogg_crc(&check) != stored {
                buf.advance(1);
                continue;
            }

            let data = buf.split_to(total).freeze();
            let granule = u64::from_le_bytes(data[6..14].try_into().expect("8 Bytes"));
            let serial = u32::from_le_bytes(data[14..18].try_into().expect("4 Bytes"));
            return Ok(Some(OggPage { data, serial, granule }));
        }
    }

    /// Copy with a new page number and matching checksum.
    #[cfg(test)]
    fn with_sequence(&self, seq: u32) -> Bytes {
        self.rewritten(self.serial, self.granule, seq).data
    }
}

/// A panic in a decoder must not leave the stream registered without a converter: the ingest only notices the end
/// through `transcoder_done`, which is set after this returns.
fn catch_panic(work: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".into());
        Err(format!("Converter panicked: {message}"))
    })
}

/// Parses a URL host that is a literal address. IPv6 hosts come bracketed (`[::1]`) from the URL.
fn literal_ip(host: &str) -> Option<IpAddr> {
    host.trim_start_matches('[').trim_end_matches(']').parse().ok()
}

fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            a == 0 // "this network", 0.0.0.0/8
                || v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_multicast()
                || a >= 240 // reserved
                || a == 100 && (64..128).contains(&b) // carrier-grade NAT
                || a == 192 && b == 0 && c == 0 // IETF protocol assignments
                || a == 198 && (b & 0xfe) == 18 // benchmarking
        }
        IpAddr::V6(v6) => {
            let seg = v6.segments();
            let embedded_v4 = || std::net::Ipv4Addr::new((seg[6] >> 8) as u8, seg[6] as u8, (seg[7] >> 8) as u8, seg[7] as u8);
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (seg[0] & 0xfe00) == 0xfc00 // unique local
                || (seg[0] & 0xffc0) == 0xfe80 // link local
                || (seg[0] & 0xffc0) == 0xfec0 // site local (deprecated)
                || v6.to_ipv4_mapped().is_some_and(|v4| is_blocked_ip(IpAddr::V4(v4)))
                // IPv4-compatible (::a.b.c.d) and NAT64 (64:ff9b::/96) reach the embedded IPv4 address
                || seg[..6] == [0; 6] && is_blocked_ip(IpAddr::V4(embedded_v4()))
                || seg[..6] == [0x64, 0xff9b, 0, 0, 0, 0] && is_blocked_ip(IpAddr::V4(embedded_v4()))
        }
    }
}

/// Resolver for the stream client that drops internal addresses at connect time. Checking only before the request
/// would leave two gaps: DNS rebinding (the name resolves differently a moment later) and redirects to host names
/// that point inside the network.
struct GuardedResolver {
    allow_private: bool,
    allowed_hosts: Vec<String>,
}

impl reqwest::dns::Resolve for GuardedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_lowercase();
        let unfiltered = self.allow_private || self.allowed_hosts.iter().any(|h| h.eq_ignore_ascii_case(&host));
        Box::pin(async move {
            let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|addr| unfiltered || !is_blocked_ip(addr.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(format!("{host} resolves only to internal addresses").into());
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

fn find_capture(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"OggS")
}

pub(crate) fn ogg_crc(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, entry) in t.iter_mut().enumerate() {
            let mut r = (i as u32) << 24;
            for _ in 0..8 {
                r = if r & 0x8000_0000 != 0 { (r << 1) ^ 0x04C1_1DB7 } else { r << 1 };
            }
            *entry = r;
        }
        t
    });
    data.iter().fold(0u32, |crc, &b| (crc << 8) ^ table[((crc >> 24) as u8 ^ b) as usize])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(seq: u32, granule: u64, flags: u8, payload: &[u8]) -> Vec<u8> {
        let mut p = b"OggS".to_vec();
        p.push(0);
        p.push(flags);
        p.extend_from_slice(&granule.to_le_bytes());
        p.extend_from_slice(&7u32.to_le_bytes());
        p.extend_from_slice(&seq.to_le_bytes());
        p.extend_from_slice(&[0; 4]);
        p.push(1);
        p.push(payload.len() as u8);
        p.extend_from_slice(payload);
        let crc = ogg_crc(&p);
        p[22..26].copy_from_slice(&crc.to_le_bytes());
        p
    }

    #[test]
    fn crc_roundtrip_is_stable_after_resequence() {
        let original = page(5, 960, 0, b"audio");
        let mut buf = BytesMut::from(&original[..]);
        let parsed = OggPage::take(&mut buf).unwrap().unwrap();
        assert_eq!(parsed.data.as_ref(), original.as_slice());

        let rewritten = parsed.with_sequence(5);
        assert_eq!(rewritten.as_ref(), original.as_slice());

        let moved = parsed.with_sequence(2);
        assert_eq!(&moved[18..22], &2u32.to_le_bytes());
        let mut check = moved.to_vec();
        let stored = u32::from_le_bytes(check[22..26].try_into().unwrap());
        check[22..26].fill(0);
        assert_eq!(ogg_crc(&check), stored);
    }

    #[test]
    fn splits_pages_and_resyncs_after_garbage() {
        let mut data = b"xx".to_vec();
        data.extend(page(0, 0, 0x02, b"OpusHead"));
        data.extend(page(1, 0, 0, b"OpusTags"));
        let mut buf = BytesMut::from(&data[..]);

        let first = OggPage::take(&mut buf).unwrap().unwrap();
        assert!(first.is_bos());
        let second = OggPage::take(&mut buf).unwrap().unwrap();
        assert!(!second.is_bos());
        assert!(OggPage::take(&mut buf).unwrap().is_none());
    }

    fn opus_head_page(serial: u32, seq: u32, pre_skip: u16) -> Vec<u8> {
        let mut head = b"OpusHead".to_vec();
        head.extend_from_slice(&[1, 2]);
        head.extend_from_slice(&pre_skip.to_le_bytes());
        head.extend_from_slice(&48_000u32.to_le_bytes());
        head.extend_from_slice(&[0, 0, 0]);
        let mut p = page(seq, 0, 0x02, &head);
        p[14..18].copy_from_slice(&serial.to_le_bytes());
        p[22..26].fill(0);
        let crc = ogg_crc(&p);
        p[22..26].copy_from_slice(&crc.to_le_bytes());
        p
    }

    fn with_serial(mut p: Vec<u8>, serial: u32) -> Vec<u8> {
        p[14..18].copy_from_slice(&serial.to_le_bytes());
        p[22..26].fill(0);
        let crc = ogg_crc(&p);
        p[22..26].copy_from_slice(&crc.to_le_bytes());
        p
    }

    fn page_of(bytes: &[u8]) -> OggPage {
        OggPage::take(&mut BytesMut::from(bytes)).unwrap().unwrap()
    }

    fn new_state() -> State {
        State {
            subs: Vec::new(),
            mode: Mode::Ogg,
            headers: Vec::new(),
            collecting_headers: true,
            closed: false,
            chain: Chain::default(),
            last_data_granule: None,
            first_data: None,
            next_seq: 0,
            playout: None,
            feed_last: None,
        }
    }

    #[test]
    fn chained_opus_streams_become_one_continuous_stream() {
        let mut state = new_state();
        let mut out: Vec<OggPage> = Vec::new();
        let feed = |state: &mut State, bytes: Vec<u8>, out: &mut Vec<OggPage>| {
            if let Some((p, serial, granule)) = Shared::normalize(state, page_of(&bytes)) {
                out.push(p.rewritten(serial, granule, out.len() as u32));
            }
        };

        // Stream A: headers, two audio pages, last page with EOS
        feed(&mut state, opus_head_page(1, 0, 312), &mut out);
        feed(&mut state, with_serial(page(1, 0, 0, b"OpusTags"), 1), &mut out);
        feed(&mut state, with_serial(page(2, 9_000, 0, b"aaaa"), 1), &mut out);
        feed(&mut state, with_serial(page(3, 10_000, 0x04, b"bbbb"), 1), &mut out);
        // Stream B (new serial, granule starts again at pre-skip)
        feed(&mut state, opus_head_page(2, 0, 312), &mut out);
        feed(&mut state, with_serial(page(1, 0, 0, b"OpusTags"), 2), &mut out);
        feed(&mut state, with_serial(page(2, 312 + 960, 0, b"cccc"), 2), &mut out);
        feed(&mut state, with_serial(page(3, 312 + 1920, 0, b"dddd"), 2), &mut out);

        assert_eq!(out.len(), 6, "Headers of stream B must be dropped");
        assert!(out.iter().all(|p| p.serial == 1), "a single serial");
        assert_eq!(out.iter().filter(|p| p.is_bos()).count(), 1, "only one BOS");
        assert!(out.iter().all(|p| p.data[5] & 0x04 == 0), "no EOS");
        let granules: Vec<u64> = out.iter().skip(2).map(|p| p.granule).collect();
        // B's first page plays its full 312 + 960 samples on top (no second pre-skip inside one stream)
        assert_eq!(granules, vec![9_000, 10_000, 10_000 + 1272, 10_000 + 2232], "granules keep counting");
        for p in &out {
            let mut check = p.data.to_vec();
            let stored = u32::from_le_bytes(check[22..26].try_into().unwrap());
            check[22..26].fill(0);
            assert_eq!(ogg_crc(&check), stored, "CRC valid");
        }
    }

    #[test]
    fn chained_stream_that_continues_the_granule_count_is_not_doubled() {
        // Some sources continue the count on a new track (granule does not start at 0)
        let mut state = new_state();
        let mut out: Vec<OggPage> = Vec::new();
        let feed = |state: &mut State, bytes: Vec<u8>, out: &mut Vec<OggPage>| {
            if let Some((p, serial, granule)) = Shared::normalize(state, page_of(&bytes)) {
                out.push(p.rewritten(serial, granule, out.len() as u32));
            }
        };
        feed(&mut state, opus_head_page(1, 0, 312), &mut out);
        feed(&mut state, with_serial(page(1, 0, 0, b"OpusTags"), 1), &mut out);
        feed(&mut state, with_serial(page(2, 654_000_000, 0, b"aaaa"), 1), &mut out);
        feed(&mut state, with_serial(page(3, 654_048_000, 0x04, b"bbbb"), 1), &mut out);
        feed(&mut state, opus_head_page(2, 0, 312), &mut out);
        feed(&mut state, with_serial(page(1, 0, 0, b"OpusTags"), 2), &mut out);
        feed(&mut state, with_serial(page(2, 654_096_000, 0, b"cccc"), 2), &mut out);
        feed(&mut state, with_serial(page(3, 654_144_000, 0, b"dddd"), 2), &mut out);

        let granules: Vec<u64> = out.iter().skip(2).map(|p| p.granule).collect();
        assert_eq!(granules, vec![654_000_000, 654_048_000, 654_048_000, 654_096_000], "no duplication");
        assert!(granules.windows(2).all(|w| w[1] >= w[0]), "monotonic");
    }

    #[test]
    fn incompatible_chain_is_passed_through_unchanged() {
        let mut state = new_state();
        let first = Shared::normalize(&mut state, page_of(&opus_head_page(1, 0, 312)));
        assert!(first.is_some());
        // Another format (Vorbis) must not be merged
        let vorbis = with_serial(page(0, 0, 0x02, b"\x01vorbis-header"), 9);
        let (out, _, _) = Shared::normalize(&mut state, page_of(&vorbis)).expect("passed through");
        assert_eq!(out.serial, 9);
        assert!(out.is_bos());
    }

    #[test]
    fn backlog_beyond_max_latency_is_skipped_but_headers_are_kept() {
        let (tx, rx) = flume::bounded(16);
        let queued = Arc::new(AtomicU64::new(0));
        let mut sub = Sub { tx, queued: queued.clone(), joined: true };
        assert!(sub.push(Bytes::from_static(b"HEAD"), 0));
        for i in 0..5u8 {
            assert!(sub.push(Bytes::from(vec![i; 4]), 48_000)); // 1 s of audio each
        }
        let mut src = StreamSource {
            rx,
            queued,
            max_queued: 2 * 48_000,
            current: Bytes::new(),
            diagnostics: Arc::new(Diagnostics::default()),
            count_underruns: true,
            playing: true,
            feed: None,
            never_wait: false,
        };

        let mut buf = [0u8; 16];
        let n = src.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"HEAD", "headers are never skipped");
        // 5 s are queued, 2 s are allowed: the 3 oldest pages are dropped
        let n = src.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], &[3, 3, 3, 3]);
    }

    #[test]
    fn queue_counter_never_underflows() {
        let counter = AtomicU64::new(10);
        sub_saturating(&counter, 25);
        assert_eq!(counter.load(Ordering::Relaxed), 0, "no underflow");

        // Many chunks back and forth: in the end the counter is exactly 0
        let (tx, rx) = flume::bounded(4096);
        let queued = Arc::new(AtomicU64::new(0));
        let mut sub = Sub { tx, queued: queued.clone(), joined: true };
        let mut src = StreamSource {
            rx,
            queued: queued.clone(),
            max_queued: 6 * 48_000,
            current: Bytes::new(),
            diagnostics: Arc::new(Diagnostics::default()),
            count_underruns: true,
            playing: true,
            feed: None,
            never_wait: false,
        };
        let mut buf = [0u8; 8];
        for _ in 0..1000 {
            assert!(sub.push(Bytes::from_static(b"page"), 960));
            assert_eq!(src.read(&mut buf).unwrap(), 4);
        }
        assert_eq!(queued.load(Ordering::Relaxed), 0);
        assert_eq!(src.diagnostics.skipped_ms.load(Ordering::Relaxed), 0, "nothing skipped");
    }

    /// A player on Ogg Opus that already plays, fed through `sub`.
    fn player() -> (Sub, StreamSource) {
        let (tx, rx) = flume::bounded(4096);
        let queued = Arc::new(AtomicU64::new(0));
        let sub = Sub { tx, queued: queued.clone(), joined: true };
        let src = StreamSource {
            rx,
            queued,
            max_queued: 0,
            current: Bytes::new(),
            diagnostics: Arc::new(Diagnostics::default()),
            count_underruns: true,
            playing: true,
            feed: Some(Feed::default()),
            never_wait: true,
        };
        (sub, src)
    }

    /// Reads one whole page and returns (sequence, granule, packet), checking the CRC.
    fn read_page(src: &mut StreamSource) -> (u32, u64, Vec<u8>) {
        let mut buf = [0u8; 512];
        let n = src.read(&mut buf).unwrap();
        let page = page_of(&buf[..n]);
        let d = &page.data;
        let seq = u32::from_le_bytes(d[18..22].try_into().unwrap());
        (seq, page.granule, d[27 + d[26] as usize..].to_vec())
    }

    #[test]
    fn a_player_gets_silence_instead_of_waiting_and_the_stream_stays_continuous() {
        let (mut sub, mut src) = player();
        for i in 0..6u32 {
            assert!(sub.push(Bytes::from(page(i, (i as u64 + 1) * 960, 0, b"music")), 960));
        }
        for i in 0..6u32 {
            assert_eq!(read_page(&mut src), (i, (i as u64 + 1) * 960, b"music".to_vec()));
        }

        // Nothing queued: the read returns at once with a page of silence that continues the stream
        let start = Instant::now();
        assert_eq!(read_page(&mut src), (6, 7 * 960, SILENT_OPUS_FRAME.to_vec()));
        assert_eq!(read_page(&mut src), (7, 8 * 960, SILENT_OPUS_FRAME.to_vec()));
        assert!(start.elapsed() < Duration::from_millis(10), "a player must never wait");

        // Less than the reserve came back: still silence; then the reserve is full and the music goes on seamlessly
        assert!(sub.push(Bytes::from(page(6, 7 * 960, 0, b"music")), 960));
        assert_eq!(read_page(&mut src).2, SILENT_OPUS_FRAME.to_vec());
        for i in 7..12u32 {
            assert!(sub.push(Bytes::from(page(i, (i as u64 + 1) * 960, 0, b"music")), 960));
        }
        assert_eq!(
            read_page(&mut src),
            (9, 10 * 960, b"music".to_vec()),
            "numbering continues after the 3 inserted pages"
        );
        assert_eq!(read_page(&mut src), (10, 11 * 960, b"music".to_vec()));
        assert_eq!(src.diagnostics.underruns.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_late_joiner_gets_its_pages_numbered_without_a_gap() {
        let (mut sub, mut src) = player();
        src.playing = false;
        assert!(sub.push(Bytes::from(page(0, 0, 0x02, b"OpusHead")), 0));
        assert!(sub.push(Bytes::from(page(1, 0, 0, b"OpusTags")), 0));
        // The stream has been running for a while: the next audio page is number 500
        for i in 0..6u32 {
            assert!(sub.push(Bytes::from(page(500 + i, (5000 + i as u64) * 960, 0, b"music")), 960));
        }
        assert_eq!(read_page(&mut src).0, 0);
        assert_eq!(read_page(&mut src).0, 1);
        assert_eq!(read_page(&mut src), (2, 5000 * 960, b"music".to_vec()), "audio follows the headers directly");
        assert_eq!(read_page(&mut src), (3, 5001 * 960, b"music".to_vec()));
    }

    #[test]
    fn a_player_that_fell_behind_skips_to_its_reserve_without_a_gap_in_numbering() {
        let (mut sub, mut src) = player();
        assert!(sub.push(Bytes::from(page(0, 960, 0, &[0])), 960));
        assert_eq!(read_page(&mut src), (0, 960, vec![0u8]));
        // 2 s queued (the mixer did not read, e.g. paused): more than allowed
        for i in 1..=100u32 {
            assert!(sub.push(Bytes::from(page(i, (i as u64 + 1) * 960, 0, &[i as u8])), 960));
        }
        let (seq, granule, packet) = read_page(&mut src);
        assert_eq!(packet, vec![96u8], "back to the 100 ms reserve: the newest 5 pages are left");
        assert_eq!((seq, granule), (1, 2 * 960), "the stream continues where it was");
        assert_eq!(read_page(&mut src), (2, 3 * 960, vec![97u8]));
        assert_eq!(src.diagnostics.skipped_ms.load(Ordering::Relaxed), 95 * 20);
    }

    #[test]
    fn blocks_internal_addresses() {
        for host in [
            "127.0.0.1", "10.1.0.4", "0.1.2.3", "224.0.0.1", "198.18.0.1", "[::1]", "[fd00::1]", "[fe80::1]",
            "[::ffff:127.0.0.1]", "[::7f00:1]", "[64:ff9b::a01:4]",
        ] {
            let ip = literal_ip(host).unwrap_or_else(|| panic!("{host} is a literal"));
            assert!(is_blocked_ip(ip), "{host} must be blocked");
        }
        for host in ["1.1.1.1", "[2606:4700::1111]", "[64:ff9b::101:101]"] {
            assert!(!is_blocked_ip(literal_ip(host).unwrap()), "{host} is public");
        }
        assert!(literal_ip("stream.example.org").is_none());
    }

    #[test]
    fn partial_page_waits_for_more_data() {
        let full = page(3, 960, 0, b"audio-data");
        let mut buf = BytesMut::from(&full[..full.len() - 3]);
        assert!(OggPage::take(&mut buf).unwrap().is_none());
        buf.extend_from_slice(&full[full.len() - 3..]);
        assert!(OggPage::take(&mut buf).unwrap().is_some());
    }

    /// Network test against a real stream: `TEST_STREAM_URL=... cargo test -- --ignored`.
    /// A late joiner must be able to parse the container cleanly and read Opus packets.
    #[tokio::test]
    #[ignore]
    async fn late_joiner_parses_live_stream() {
        use songbird::input::{codecs::{get_codec_registry, get_probe}, AudioStream, Input, LiveInput};
        use songbird::input::core::codecs::CODEC_TYPE_OPUS;

        let url = std::env::var("TEST_STREAM_URL").expect("TEST_STREAM_URL setzen");
        let cfg = Arc::new(Config {
            bind: "127.0.0.1:0".parse().unwrap(),
            password: "test".into(),
            player_update_interval: Duration::from_secs(5),
            stats_interval: Duration::from_secs(60),
            track_stuck_threshold: Duration::from_secs(10),
            opus_bitrate: 128_000,
            opus_complexity: 7,
            idle_ingest_timeout: Duration::from_secs(5),
            allow_private_hosts: false,
            allowed_hosts: Vec::new(),
            shared_transcode: true,
            volume_variants: true,
            max_variants_per_stream: 8,
            stream_warmup: Duration::ZERO,
            max_latency: Duration::from_secs(6),
            stream_cushion: Duration::ZERO,
            audio_priority: crate::priority::AudioPriority::Normal,
        });
        let hub = StreamHub::new(cfg);

        let first = hub.subscribe(&url, Variant::default(), true).await.expect("erster Abonnent");
        tokio::time::sleep(Duration::from_secs(3)).await;
        let second = hub.subscribe(&url, Variant::default(), true).await.expect("late subscriber");
        assert_eq!(hub.active_streams(), 1, "stream must be shared");

        for (name, sub) in [("first", first), ("second", second)] {
            let input = Input::Live(LiveInput::Raw(AudioStream { input: Box::new(sub.source) }), None);
            let LiveInput::Parsed(mut parsed) = tokio::task::spawn_blocking(move || {
                match input {
                    Input::Live(live, _) => live.promote(get_codec_registry(), get_probe()),
                    _ => unreachable!(),
                }
            })
            .await
            .unwrap()
            .unwrap_or_else(|e| panic!("{name}: parsing failed: {e}")) else {
                panic!("{name}: not parsed")
            };
            let codec = parsed.decoder.codec_params().codec;
            assert_eq!(codec, CODEC_TYPE_OPUS, "{name}: erwartet Opus");

            let packets = tokio::task::spawn_blocking(move || {
                let mut count = 0;
                while count < 100 {
                    parsed.format.next_packet().expect("Paket lesbar");
                    count += 1;
                }
                count
            })
            .await
            .unwrap();
            assert_eq!(packets, 100, "{name}");
        }
    }

    /// Network test: players on several volumes of a converted stream all hear audio at their level, the variants take
    /// the converter's decoded audio, and the base stream nobody reads is not encoded.
    /// `TEST_STREAM_URL=<mp3 stream> cargo test variants_of_a_converted_stream -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn variants_of_a_converted_stream_are_audible() {
        use songbird::input::core::audio::{AudioBufferRef, Signal};
        use songbird::input::{codecs::{get_codec_registry, get_probe}, AudioStream, Input, LiveInput};

        let url = std::env::var("TEST_STREAM_URL").expect("TEST_STREAM_URL setzen");
        let cfg = Arc::new(Config {
            bind: "127.0.0.1:0".parse().unwrap(),
            password: "test".into(),
            player_update_interval: Duration::from_secs(5),
            stats_interval: Duration::from_secs(60),
            track_stuck_threshold: Duration::from_secs(10),
            opus_bitrate: 128_000,
            opus_complexity: 5,
            idle_ingest_timeout: Duration::from_secs(5),
            allow_private_hosts: false,
            allowed_hosts: Vec::new(),
            shared_transcode: true,
            volume_variants: true,
            max_variants_per_stream: 8,
            stream_warmup: Duration::ZERO,
            max_latency: Duration::from_secs(6),
            stream_cushion: Duration::from_secs(2),
            audio_priority: crate::priority::AudioPriority::Normal,
        });
        let hub = StreamHub::new(cfg);
        let variants = [Variant { step: 0, kbps: 64 }, Variant { step: -12, kbps: 64 }, Variant { step: -24, kbps: 64 }];
        let mut players = Vec::new();
        for variant in variants {
            players.push((variant, hub.subscribe(&url, variant, true).await.expect("subscribe")));
        }
        let base = hub.streams.lock().get(&(url.clone(), Variant::default())).cloned().expect("base stream");
        assert!(base.transcoding.load(Ordering::Relaxed), "a test MP3/AAC stream is needed");

        let mut peaks = Vec::new();
        for (variant, sub) in players {
            let input = Input::Live(LiveInput::Raw(AudioStream { input: Box::new(sub.source) }), None);
            let peak = tokio::task::spawn_blocking(move || {
                let Input::Live(live, _) = input else { unreachable!() };
                let LiveInput::Parsed(mut parsed) = live.promote(get_codec_registry(), get_probe()).expect("parse") else {
                    panic!("not parsed")
                };
                let mut peak = 0f32;
                for _ in 0..250 {
                    let packet = parsed.format.next_packet().expect("packet");
                    if let Ok(AudioBufferRef::F32(buf)) = parsed.decoder.decode(&packet) {
                        peak = buf.chan(0).iter().fold(peak, |m, s| m.max(s.abs()));
                    }
                }
                peak
            })
            .await
            .unwrap();
            println!("step {:>3}: peak {peak:.3}", variant.step);
            peaks.push(peak);
        }
        assert!(peaks[0] > 0.05, "silence on the loudest variant");
        // -6 dB per 12 steps; music changes in between, so only roughly
        assert!(peaks[1] < peaks[0] && peaks[2] < peaks[1], "levels do not follow the volume: {peaks:?}");
        let base_pages = base.state.lock().next_seq;
        println!("base stream pages while only variants listened: {base_pages}");
        assert!(base_pages < 20, "base stream was encoded although nobody read it");

        // A guild at 100 % on a 128 kbps channel joins: the base stream is encoded again and plays
        let sub = hub.subscribe(&url, Variant::default(), true).await.expect("base subscriber");
        let input = Input::Live(LiveInput::Raw(AudioStream { input: Box::new(sub.source) }), None);
        let peak = tokio::task::spawn_blocking(move || {
            let Input::Live(live, _) = input else { unreachable!() };
            let LiveInput::Parsed(mut parsed) = live.promote(get_codec_registry(), get_probe()).expect("parse") else {
                panic!("not parsed")
            };
            let mut peak = 0f32;
            for _ in 0..150 {
                let packet = parsed.format.next_packet().expect("packet");
                if let Ok(AudioBufferRef::F32(buf)) = parsed.decoder.decode(&packet) {
                    peak = buf.chan(0).iter().fold(peak, |m, s| m.max(s.abs()));
                }
            }
            peak
        })
        .await
        .unwrap();
        println!("base after resuming: peak {peak:.3}");
        assert!(peak > 0.05, "silence on the resumed base stream");
    }

    /// Network test: a subscriber reads about 50 s in a row and must get through track changes (chained Ogg streams)
    /// without errors and with monotonically increasing timestamps.
    #[tokio::test]
    #[ignore]
    async fn survives_chain_boundaries() {
        use songbird::input::{codecs::{get_codec_registry, get_probe}, AudioStream, Input, LiveInput};

        let url = std::env::var("TEST_STREAM_URL").expect("TEST_STREAM_URL setzen");
        let cfg = Arc::new(Config {
            bind: "127.0.0.1:0".parse().unwrap(),
            password: "test".into(),
            player_update_interval: Duration::from_secs(5),
            stats_interval: Duration::from_secs(60),
            track_stuck_threshold: Duration::from_secs(10),
            opus_bitrate: 128_000,
            opus_complexity: 7,
            idle_ingest_timeout: Duration::from_secs(5),
            allow_private_hosts: false,
            allowed_hosts: Vec::new(),
            shared_transcode: true,
            volume_variants: true,
            max_variants_per_stream: 8,
            stream_warmup: Duration::ZERO,
            max_latency: Duration::from_secs(6),
            stream_cushion: Duration::ZERO,
            audio_priority: crate::priority::AudioPriority::Normal,
        });
        let hub = StreamHub::new(cfg);
        let sub = hub.subscribe(&url, Variant::default(), true).await.expect("Abonnent");
        let input = Input::Live(LiveInput::Raw(AudioStream { input: Box::new(sub.source) }), None);
        let LiveInput::Parsed(mut parsed) = tokio::task::spawn_blocking(move || match input {
            Input::Live(live, _) => live.promote(get_codec_registry(), get_probe()),
            _ => unreachable!(),
        })
        .await
        .unwrap()
        .expect("Parsen") else {
            panic!("not parsed")
        };

        let (packets, last_ts) = tokio::task::spawn_blocking(move || {
            let mut last = 0u64;
            let mut count = 0usize;
            let deadline = Instant::now() + Duration::from_secs(std::env::var("TEST_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(50));
            while Instant::now() < deadline {
                let packet = parsed.format.next_packet().unwrap_or_else(|e| panic!("Paket {count}: {e}"));
                assert!(packet.ts() >= last, "timestamp went backwards at packet {count}: {} < {last}", packet.ts());
                last = packet.ts();
                count += 1;
            }
            (count, last)
        })
        .await
        .unwrap();

        let switches = hub.chain_switches(&url);
        println!("Pakete: {packets}, letzter Zeitstempel: {last_ts}, nahtlose Kettenwechsel: {switches}");
        assert!(packets > 2000, "erwartet ca. 2500 Pakete in 50 s, gelesen: {packets}");
    }

    /// Writes the bytes a subscriber receives into the file `TEST_DUMP` for `TEST_SECONDS` seconds
    /// (for listening to or analyzing with external tools).
    #[tokio::test]
    #[ignore]
    async fn dump_stream() {
        let url = std::env::var("TEST_STREAM_URL").expect("TEST_STREAM_URL setzen");
        let path = std::env::var("TEST_DUMP").expect("TEST_DUMP setzen");
        let seconds: u64 = std::env::var("TEST_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(12);
        let cfg = Arc::new(Config {
            bind: "127.0.0.1:0".parse().unwrap(),
            password: "test".into(),
            player_update_interval: Duration::from_secs(5),
            stats_interval: Duration::from_secs(60),
            track_stuck_threshold: Duration::from_secs(10),
            opus_bitrate: 128_000,
            opus_complexity: 7,
            idle_ingest_timeout: Duration::from_secs(5),
            allow_private_hosts: false,
            allowed_hosts: Vec::new(),
            shared_transcode: true,
            volume_variants: true,
            max_variants_per_stream: 8,
            stream_warmup: Duration::ZERO,
            max_latency: Duration::from_secs(6),
            stream_cushion: Duration::ZERO,
            audio_priority: crate::priority::AudioPriority::Normal,
        });
        let hub = StreamHub::new(cfg);
        let step: i32 = std::env::var("TEST_STEP").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        let kbps: u32 = std::env::var("TEST_KBPS").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        let sub = hub.subscribe(&url, Variant { step, kbps }, true).await.expect("Abonnent");
        // For comparison, record the base stream at the same time
        let base = hub.subscribe(&url, Variant::default(), true).await.expect("Basis");
        println!("aktive Streams: {} (davon Varianten: {})", hub.active_streams(), hub.variant_streams());
        let record = |mut source: StreamSource| {
            tokio::task::spawn_blocking(move || {
                let mut data = Vec::new();
                let mut buf = [0u8; 8192];
                let deadline = Instant::now() + Duration::from_secs(seconds);
                while Instant::now() < deadline {
                    let n = source.read(&mut buf).expect("lesbar");
                    if n == 0 {
                        break;
                    }
                    data.extend_from_slice(&buf[..n]);
                }
                data
            })
        };
        let (variant_task, base_task) = (record(sub.source), record(base.source));
        let out = variant_task.await.unwrap();
        std::fs::write(format!("{path}.base"), base_task.await.unwrap()).unwrap();
        std::fs::write(&path, &out).unwrap();
        println!("{} bytes written; skipped: {} ms, dropouts: {} ({} ms)", out.len(), hub.diagnostics.skipped_ms.load(Ordering::Relaxed), hub.diagnostics.underruns.load(Ordering::Relaxed), hub.diagnostics.underrun_ms.load(Ordering::Relaxed));
    }

}
