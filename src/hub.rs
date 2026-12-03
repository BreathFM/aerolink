//! Lädt jeden Radio-Stream nur einmal pro Node und verteilt ihn an alle Abonnenten (Guilds).
//!
//! Bei Ogg-Streams (z. B. Opus) wird der Container seitenweise zerlegt, damit spät dazukommende Abonnenten
//! zuerst die Header-Seiten und danach ab der nächsten sauberen Seitengrenze die Audiodaten bekommen.
//! Dekodiert wird hier nichts: Das passiert (bzw. entfällt bei Opus-Passthrough) pro Player in Songbird.

use std::{
    collections::{HashMap, HashSet},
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
/// Längste Audiodauer, die eine einzelne Ogg-Seite plausibel enthalten kann (30 s bei 48 kHz).
const MAX_PLAUSIBLE_PAGE_SAMPLES: u64 = 30 * 48_000;
/// Ab dieser Wartezeit zählt es als Aussetzer.
const UNDERRUN_THRESHOLD_MS: u64 = 30;
const READY_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PAGE_SIZE: usize = 27 + 255 + 255 * 255;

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

/// Zieht ab, ohne unter null zu laufen.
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

/// Ein Stück Daten für einen Abonnenten; `samples` ist die Audiolänge (bei 48 kHz), 0 bei Headern und Rohdaten.
struct Chunk {
    data: Bytes,
    samples: u64,
}

struct Sub {
    tx: flume::Sender<Chunk>,
    /// Audio (in Samples), das in der Warteschlange liegt und noch nicht gelesen wurde.
    queued: Arc<AtomicU64>,
    joined: bool,
    seqs: HashMap<u32, u32>,
}

impl Sub {
    /// Gibt `false` zurück, wenn der Abonnent entfernt werden soll (weg oder zu langsam).
    fn push(&mut self, data: Bytes, samples: u64) -> bool {
        // Zuerst zählen, dann senden: Sonst könnte der Leser das Stück schon abziehen, bevor es gezählt ist.
        self.queued.fetch_add(samples, Ordering::Relaxed);
        let sent = self.tx.try_send(Chunk { data, samples }).is_ok();
        if !sent {
            sub_saturating(&self.queued, samples);
        }
        sent
    }

    fn push_page(&mut self, page: &OggPage, samples: u64) -> bool {
        let seq = self.seqs.entry(page.serial).or_insert(0);
        let data = page.with_sequence(*seq);
        *seq = seq.wrapping_add(1);
        self.push(data, samples)
    }
}

struct State {
    subs: Vec<Sub>,
    mode: Mode,
    headers: Vec<OggPage>,
    collecting_headers: bool,
    closed: bool,
    chain: Chain,
    /// Granule der zuletzt gesehenen Audioseite (für die Länge der nächsten Seite).
    last_data_granule: Option<u64>,
    /// Zeitpunkt der ersten Audioseite; bis `stream_warmup` danach wird verworfen.
    first_data: Option<Instant>,
}

/// Gibt die vom Node erzeugten 20-ms-Seiten gleichmäßig im Echtzeit-Takt aus, mit einem festen Vorlauf (`cushion`).
/// Ohne das kommen die Seiten stoßweise (eine Quellseite = ca. 1 s Audio auf einmal) und der Player hat keine Reserve:
/// Eine verspätete Quellseite wird dann sofort zur hörbaren Pause. Mit Vorlauf überbrückt der Puffer Verspätungen bis zur
/// Größe des Polsters. Kommt trotzdem etwas zu spät, wird der Takt nachgeführt und das Polster baut sich durch den Nachschub
/// von selbst wieder auf.
struct Pacer {
    cushion: Duration,
    anchor: Option<Instant>,
    offset: Duration,
}

impl Pacer {
    fn new(cushion: Duration) -> Self {
        Self { cushion, anchor: None, offset: Duration::ZERO }
    }

    /// Blockiert bis zum Ausgabezeitpunkt der Seite. Header (Granule 0) gehen sofort raus.
    fn wait(&mut self, page: &Bytes) {
        if page.len() < 14 || u64::from_le_bytes(page[6..14].try_into().expect("8 Bytes")) == 0 {
            return;
        }
        let now = Instant::now();
        let anchor = *self.anchor.get_or_insert(now + self.cushion);
        let due = anchor + self.offset;
        if due > now {
            // Jede Seite zu ihrem Zeitpunkt ausgeben. Gebündelte Ausgabe (mehrere Seiten auf einmal, dann ca. 80 ms Pause) spart
            // zwar Wakeups, lässt den Mixer des Players aber blockieren und im Block nachholen: Im Test ergab das bei jedem
            // Bündel ca. 77 ms Wartezeit (5001 Aussetzer in 6 Minuten), mit einem Schlaf pro Seite dagegen keinen einzigen.
            std::thread::sleep(due - now);
        } else if due < now {
            // Zu spät: Takt um die Verspätung verschieben, ohne zusätzliche Pause einzulegen
            self.anchor = Some(anchor + (now - due));
        }
        self.offset += Duration::from_millis(20);
    }
}

/// Zustand zum Zusammenfügen verketteter Ogg-Streams (neuer logischer Stream bei jedem Titelwechsel) zu einem einzigen.
#[derive(Default)]
struct Chain {
    /// Serial, unter der alle Seiten an die Abonnenten gehen.
    canon_serial: Option<u32>,
    /// Serial des logischen Streams, der gerade gelesen wird.
    cur_serial: u32,
    head: Option<OpusHead>,
    /// Header-Seiten des folgenden Streams überspringen, bis die ersten Audiodaten kommen.
    skipping_headers: bool,
    /// Der Offset wird erst an der ersten Audioseite des Folgestreams berechnet, weil manche Quellen die Granule-Zählung
    /// beim neuen Titel fortsetzen statt bei null zu beginnen.
    pending_rebase: bool,
    granule_offset: u64,
    last_granule: u64,
    /// Wie oft ein folgender Stream nahtlos angehängt wurde (für Tests und Diagnose).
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
    /// Zeitpunkt (ms seit Hub-Start) des letzten empfangenen Upstream-Datenpakets.
    last_data_ms: Arc<AtomicU64>,
    epoch: Instant,
    /// Wird vom Transcoder-Thread gesetzt, wenn er endet; der Ingest beendet sich dann ebenfalls.
    transcoder_done: AtomicBool,
    /// Ob der Transcoder schon Audiodaten geliefert hat (sonst gilt ein Fehler als "Format nicht unterstützt").
    transcoder_emitted: AtomicBool,
    warmup: Duration,
}

/// Welche Ausprägung eines Streams ein Player bekommt: Lautstärkestufe (0,5-dB-Schritte) und Ziel-Bitrate in kbit/s.
/// `Variant::default()` ist der unveränderte Basisstream.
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

/// Zähler für Wiedergabe-Aussetzer; ein Player, der auf Daten warten muss, erzeugt hörbare Stille.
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
    /// Schlüssel: (URL, Lautstärkestufe). Stufe 0 ist der Basisstream, andere Stufen sind Varianten davon.
    streams: Mutex<HashMap<(String, Variant), Arc<Shared>>>,
    epoch: Instant,
    shutting_down: AtomicBool,
    /// Streams, die sich nicht umwandeln ließen; sie werden danach roh an die Player verteilt.
    transcode_failed: Mutex<HashSet<String>>,
    pub diagnostics: Arc<Diagnostics>,
}

/// Lesender Teil eines Abonnements, den Songbird/Symphonia wie eine Datei liest.
pub struct StreamSource {
    rx: flume::Receiver<Chunk>,
    queued: Arc<AtomicU64>,
    /// Obergrenze für gepuffertes Audio in Samples; 0 = unbegrenzt.
    max_queued: u64,
    current: Bytes,
    diagnostics: Arc<Diagnostics>,
    /// Interne Leser (Lautstärke-Varianten) warten normal auf die nächste Seite; das ist keine hörbare Stille.
    count_underruns: bool,
}

impl StreamSource {
    /// Überspringt ältere Seiten, wenn sich zu viel Audio angestaut hat (z. B. nach einem Aussetzer des Upstreams oder
    /// einem blockierten Mixer). Ohne das würde die Wiedergabe dauerhaft hinter dem Live-Stand herlaufen.
    fn trim_backlog(&mut self) {
        if self.max_queued == 0 {
            return;
        }
        let mut skipped = 0u64;
        while self.queued.load(Ordering::Relaxed) > self.max_queued {
            match self.rx.try_recv() {
                Ok(chunk) if chunk.samples > 0 => {
                    sub_saturating(&self.queued, chunk.samples);
                    skipped += chunk.samples;
                }
                Ok(chunk) => {
                    // Header niemals überspringen
                    self.current = chunk.data;
                    break;
                }
                Err(_) => break,
            }
        }
        if skipped > 0 {
            self.diagnostics.skipped_ms.fetch_add(skipped * 1000 / 48_000, Ordering::Relaxed);
            warn!("Latenzgrenze erreicht: {} ms Audio übersprungen, Wiedergabe springt auf den Live-Stand", skipped * 1000 / 48_000);
        }
    }
}

impl Read for StreamSource {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.current.is_empty() {
            self.trim_backlog();
        }
        while self.current.is_empty() {
            // Wer hier warten muss, hat alles gespielt, was da war: Das ist hörbare Stille.
            let waiting_since = self.rx.is_empty().then(Instant::now);
            let received = self.rx.recv_timeout(STALL_TIMEOUT + Duration::from_secs(5));
            if let Some(since) = waiting_since {
                let waited = since.elapsed().as_millis() as u64;
                if self.count_underruns && waited >= UNDERRUN_THRESHOLD_MS && received.is_ok() {
                    self.diagnostics.underruns.fetch_add(1, Ordering::Relaxed);
                    self.diagnostics.underrun_ms.fetch_add(waited, Ordering::Relaxed);
                    self.diagnostics.longest_underrun_ms.fetch_max(waited, Ordering::Relaxed);
                    warn!("Player musste {waited} ms auf Audiodaten warten (hörbare Stille)");
                }
            }
            match received {
                Ok(chunk) => {
                    sub_saturating(&self.queued, chunk.samples);
                    self.current = chunk.data;
                }
                Err(flume::RecvTimeoutError::Disconnected) => return Ok(0),
                Err(flume::RecvTimeoutError::Timeout) => {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "Stream liefert keine Daten"))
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
        Err(io::Error::new(io::ErrorKind::Unsupported, "Live-Streams sind nicht durchsuchbar"))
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

/// Beobachtet, ob der Upstream noch Daten liefert (unabhängig vom lesenden Teil).
pub struct Monitor {
    last_data_ms: Arc<AtomicU64>,
    epoch: Instant,
}

pub struct Subscription {
    pub source: StreamSource,
    pub monitor: Monitor,
}

impl Monitor {
    /// Wie lange vom Upstream nichts mehr kam.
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
                    let blocked = !allow_private
                        && !allowed_hosts.contains(&host)
                        && host.parse::<IpAddr>().is_ok_and(is_blocked_ip);
                    if attempt.previous().len() >= 3 || blocked {
                        attempt.stop()
                    } else {
                        attempt.follow()
                    }
                }
            }))
            .build()
            .expect("HTTP-Client konnte nicht erstellt werden");
        Arc::new(Self {
            client,
            cfg,
            streams: Mutex::new(HashMap::new()),
            epoch: Instant::now(),
            shutting_down: AtomicBool::new(false),
            transcode_failed: Mutex::new(HashSet::new()),
            diagnostics: Arc::new(Diagnostics::default()),
        })
    }

    pub fn client(&self) -> &reqwest::Client {
        &self.client
    }

    #[cfg(test)]
    fn chain_switches(&self, url: &str) -> u32 {
        self.streams.lock().get(&(url.to_string(), Variant::default())).map_or(0, |s| s.state.lock().chain.switches)
    }

    /// Anzahl der Lautstärke-Varianten, die gerade laufen.
    pub fn variant_streams(&self) -> usize {
        self.streams.lock().keys().filter(|(_, variant)| !variant.is_base()).count()
    }

    pub fn active_streams(&self) -> usize {
        self.streams.lock().len()
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Relaxed);
    }

    /// Schützt davor, dass Clients den Node auf interne Dienste (Loopback, Private Netze, Metadaten) zeigen lassen.
    pub async fn validate_url(&self, url: &str) -> Result<(), String> {
        let parsed = reqwest::Url::parse(url).map_err(|_| "Ungültige URL".to_string())?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err("Nur http und https werden unterstützt".into());
        }
        if self.cfg.allow_private_hosts {
            return Ok(());
        }
        let host = parsed.host_str().ok_or_else(|| "URL ohne Host".to_string())?;
        if self.cfg.allowed_hosts.iter().any(|allowed| allowed.eq_ignore_ascii_case(host)) {
            return Ok(());
        }
        let port = parsed.port_or_known_default().unwrap_or(80);
        let addrs = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| format!("Host nicht auflösbar: {e}"))?;
        for addr in addrs {
            if is_blocked_ip(addr.ip()) {
                return Err("Host zeigt auf eine interne Adresse".into());
            }
        }
        Ok(())
    }

    /// `player`: ob ein Player (hörbare Wiedergabe) liest; interne Leser zählen nicht für die Aussetzer-Diagnose.
    pub async fn subscribe(self: &Arc<Self>, url: &str, variant: Variant, player: bool) -> Result<Subscription, String> {
        self.validate_url(url).await?;
        for _ in 0..2 {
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
                        return Err("Stream wurde beendet".to_string());
                    }
                }
            };
            match tokio::time::timeout(READY_TIMEOUT, wait).await {
                Err(_) => return Err("Zeitüberschreitung beim Verbinden mit dem Stream".into()),
                Ok(Err(e)) => return Err(e),
                Ok(Ok(())) => {}
            }

            if let Some((rx, queued)) = shared.add_subscriber() {
                let max_queued = self.cfg.max_latency.as_millis() as u64 * 48;
                return Ok(Subscription {
                    source: StreamSource {
                        rx,
                        queued,
                        max_queued,
                        current: Bytes::new(),
                        diagnostics: self.diagnostics.clone(),
                        count_underruns: player,
                    },
                    monitor: Monitor { last_data_ms: shared.last_data_ms.clone(), epoch: shared.epoch },
                });
            }
        }
        Err("Stream konnte nicht abonniert werden".into())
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
            }),
            ready,
            last_data_ms: Arc::new(AtomicU64::new(self.epoch.elapsed().as_millis() as u64)),
            epoch: self.epoch,
            transcoder_done: AtomicBool::new(false),
            transcoder_emitted: AtomicBool::new(false),
            warmup: self.cfg.stream_warmup,
        });
        streams.insert((url.to_string(), variant), shared.clone());

        let hub = self.clone();
        let task_shared = shared.clone();
        tokio::spawn(async move {
            let result = if variant.is_base() { task_shared.run(&hub).await } else { task_shared.run_variant(&hub, variant).await };
            if let Err(e) = &result {
                warn!(url = %task_shared.url, ?variant, "Stream beendet: {e}");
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
        drop(state);
        self.ready.send_if_modified(|r| {
            if matches!(r, Ready::Pending) {
                *r = Ready::Failed(error.unwrap_or_else(|| "Stream wurde beendet".into()));
                true
            } else {
                false
            }
        });
    }

    fn add_subscriber(&self) -> Option<(flume::Receiver<Chunk>, Arc<AtomicU64>)> {
        let mut state = self.state.lock();
        if state.closed {
            return None;
        }
        let (tx, rx) = flume::bounded(SUB_QUEUE_CAPACITY);
        let queued = Arc::new(AtomicU64::new(0));
        let mut sub = Sub { tx, queued: queued.clone(), joined: state.mode != Mode::Ogg, seqs: HashMap::new() };
        if state.mode == Mode::Ogg {
            for header in &state.headers {
                if !sub.push_page(header, 0) {
                    return None;
                }
            }
        }
        state.subs.push(sub);
        Some((rx, queued))
    }

    async fn run(self: &Arc<Self>, hub: &Arc<StreamHub>) -> Result<(), String> {
        let response = hub
            .client
            .get(&self.url)
            .header("Icy-MetaData", "0")
            .send()
            .await
            .map_err(|e| format!("Verbindung fehlgeschlagen: {e}"))?;
        if !response.status().is_success() {
            return Err(format!("Stream antwortet mit HTTP {}", response.status()));
        }

        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let transcode = hub.cfg.shared_transcode
            && transcode::is_transcodable(&content_type)
            && !hub.transcode_failed.lock().contains(&self.url);
        info!(url = %self.url, %content_type, transcode, "Ingest gestartet");

        let transcoder_tx = transcode.then(|| self.start_transcoder(hub));

        let mut stream = response.bytes_stream();
        let mut buf = BytesMut::new();
        let mut empty_since: Option<Instant> = None;

        loop {
            if hub.shutting_down.load(Ordering::Relaxed) {
                return Ok(());
            }
            if self.transcoder_done.load(Ordering::Relaxed) {
                return Err("Umwandlung beendet".into());
            }
            let chunk = match tokio::time::timeout(STALL_TIMEOUT, stream.next()).await {
                Err(_) => return Err("Upstream liefert keine Daten mehr".into()),
                Ok(None) => return Ok(()),
                Ok(Some(Err(e))) => return Err(format!("Lesefehler: {e}")),
                Ok(Some(Ok(chunk))) => chunk,
            };
            self.last_data_ms.store(self.epoch.elapsed().as_millis() as u64, Ordering::Relaxed);

            match &transcoder_tx {
                Some(tx) => {
                    if tx.send_async(chunk).await.is_err() {
                        return Err("Umwandlung beendet".into());
                    }
                }
                None => {
                    if self.handle_chunk(&mut buf, chunk)? && !matches!(*self.ready.borrow(), Ready::Ok) {
                        self.ready.send_replace(Ready::Ok);
                    }
                }
            }

            let has_subs = !self.state.lock().subs.is_empty();
            if has_subs {
                empty_since = None;
            } else if empty_since.get_or_insert_with(Instant::now).elapsed() > hub.cfg.idle_ingest_timeout {
                debug!(url = %self.url, "Keine Abonnenten mehr, beende Ingest");
                return Ok(());
            }
        }
    }

    /// Lautstärke-Variante: speist sich aus dem Basisstream (der sich mit allen anderen Playern geteilt wird), wendet die
    /// Verstärkung an und enkodiert einmal neu. Alle Player mit dieser Lautstärke bekommen das Ergebnis per Passthrough.
    async fn run_variant(self: &Arc<Self>, hub: &Arc<StreamHub>, variant: Variant) -> Result<(), String> {
        let base = hub.subscribe(&self.url, Variant::default(), false).await?;
        info!(url = %self.url, step = variant.step, kbps = variant.kbps, "Variante gestartet ({:+.1} dB)", variant.step as f32 * 0.5);

        {
            let mut state = self.state.lock();
            state.mode = Mode::Ogg;
            state.collecting_headers = true;
        }
        let shared = self.clone();
        // Auf die Bitrate des Voice-Channels abgestimmte Variante: nicht mehr senden, als der Channel annimmt
        let bitrate = if variant.kbps > 0 {
            (variant.kbps as i32 * 1000).max(16_000)
        } else {
            hub.cfg.opus_bitrate
        };
        let complexity = hub.cfg.opus_complexity;
        let cushion = hub.cfg.stream_cushion;
        let gain = transcode::gain_for_step(variant.step);
        let spawned = std::thread::Builder::new().name("variant".into()).spawn(move || {
            let mut pacer = Pacer::new(cushion);
            let result = transcode::run_opus_gain(base.source, transcode::Settings { bitrate, complexity }, gain, |page| {
                pacer.wait(&page);
                shared.push_synth(page)
            });
            if let Err(e) = result {
                warn!(url = %shared.url, "Variante beendet: {e}");
            }
            shared.transcoder_done.store(true, Ordering::Relaxed);
        });
        spawned.map_err(|e| format!("Thread konnte nicht gestartet werden: {e}"))?;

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
                debug!(url = %self.url, ?variant, "Keine Abonnenten mehr, beende Variante");
                return Ok(());
            }
        }
    }

    /// Startet den Transcoder-Thread und liefert den Kanal, über den der Ingest ihm die Rohdaten gibt.
    fn start_transcoder(self: &Arc<Self>, hub: &Arc<StreamHub>) -> flume::Sender<Bytes> {
        {
            let mut state = self.state.lock();
            state.mode = Mode::Ogg;
            state.collecting_headers = true;
        }

        let (tx, rx) = flume::bounded::<Bytes>(256);
        let shared = self.clone();
        let hub = hub.clone();
        let (bitrate, complexity) = (hub.cfg.opus_bitrate, hub.cfg.opus_complexity);
        let cushion = hub.cfg.stream_cushion;
        let spawned = std::thread::Builder::new().name("transcode".into()).spawn(move || {
            let mut pacer = Pacer::new(cushion);
            let result = transcode::run(rx, transcode::Settings { bitrate, complexity }, |page| {
                pacer.wait(&page);
                shared.push_synth(page)
            });
            match result {
                Ok(()) => {}
                Err(e) => {
                    warn!(url = %shared.url, "Umwandlung fehlgeschlagen: {e}");
                    if !shared.transcoder_emitted.load(Ordering::Relaxed) {
                        // Format ließ sich nicht umwandeln: beim nächsten Versuch roh verteilen
                        hub.transcode_failed.lock().insert(shared.url.clone());
                    }
                }
            }
            shared.transcoder_done.store(true, Ordering::Relaxed);
        });
        if let Err(e) = spawned {
            warn!("Transcoder-Thread konnte nicht gestartet werden: {e}");
            self.transcoder_done.store(true, Ordering::Relaxed);
        }
        tx
    }

    /// Nimmt eine vom Transcoder erzeugte Ogg-Seite entgegen und verteilt sie wie eine Seite eines Opus-Streams.
    fn push_synth(&self, data: Bytes) -> bool {
        self.last_data_ms.store(self.epoch.elapsed().as_millis() as u64, Ordering::Relaxed);
        let mut state = self.state.lock();
        if state.closed {
            return false;
        }
        let mut buf = BytesMut::from(&data[..]);
        while let Ok(Some(page)) = OggPage::take(&mut buf) {
            Self::route_page(&mut state, page, self.warmup);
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

    /// Gibt `true` zurück, sobald neue Abonnenten sinnvoll bedient werden können.
    fn handle_chunk(&self, buf: &mut BytesMut, chunk: Bytes) -> Result<bool, String> {
        let mut state = self.state.lock();
        buf.extend_from_slice(&chunk);

        if state.mode == Mode::Unknown {
            if buf.len() < 4 {
                return Ok(false);
            }
            if &buf[..4] == b"OggS" {
                state.mode = Mode::Ogg;
                state.collecting_headers = true;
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
                    Self::route_page(&mut state, page, self.warmup);
                }
                Ok(!state.collecting_headers)
            }
            Mode::Unknown => Ok(false),
        }
    }

    /// Fügt verkettete Opus-Streams nahtlos zusammen. Symphonia beendet den Track sonst an jeder Kettengrenze,
    /// der Bot müsste den Stream bei jedem Titelwechsel neu starten (hörbare Lücke).
    fn normalize(state: &mut State, page: OggPage) -> Option<OggPage> {
        let chain = &mut state.chain;
        let Some(canon) = chain.canon_serial else {
            chain.canon_serial = Some(page.serial);
            chain.cur_serial = page.serial;
            chain.head = page.opus_head();
            chain.last_granule = page.granule;
            return Some(page.rewritten(page.serial, page.granule));
        };

        if page.serial != chain.cur_serial {
            if !page.is_bos() {
                return None; // Seite eines unbekannten Streams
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
                    // Anderes Format: nicht zusammenfügbar, Verhalten wie ohne Normalisierung (Client startet neu).
                    *chain = Chain { canon_serial: Some(page.serial), cur_serial: page.serial, head: page.opus_head(), ..Chain::default() };
                    Some(page)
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
            // Diese erste Audioseite des Folgestreams soll direkt an die letzte Position anschließen
            chain.granule_offset = chain.last_granule.wrapping_sub(page.granule);
            chain.pending_rebase = false;
        }

        let granule = if page.granule == u64::MAX { u64::MAX } else { page.granule.wrapping_add(chain.granule_offset) };
        if granule != u64::MAX {
            chain.last_granule = granule;
        }
        Some(page.rewritten(canon, granule))
    }

    fn route_page(state: &mut State, page: OggPage, warmup: Duration) {
        let Some(page) = Self::normalize(state, page) else { return };
        if page.is_bos() {
            // Neuer logischer Stream (z. B. nach einem Metadaten-Wechsel): Header neu sammeln.
            state.headers.clear();
            state.collecting_headers = true;
        }

        if state.collecting_headers && page.granule == 0 {
            state.headers.push(page.clone());
            // Spät dazukommende Abonnenten bekommen die bis dahin bekannten Header beim Beitritt, alle weiteren hier.
            state.subs.retain_mut(|s| s.push_page(&page, 0));
            return;
        }

        // Länge der Seite aus dem Granule-Unterschied zur vorherigen Audioseite
        let mut samples = match (state.last_data_granule, page.granule) {
            (_, u64::MAX) => 0,
            (Some(prev), g) => g.saturating_sub(prev),
            (None, _) => 0,
        };
        // Eine Seite enthält nie Minuten an Audio; ein solcher Sprung wäre ein Zählfehler (z. B. an einer Kettengrenze) und
        // würde die Latenzgrenze auslösen. Dann lieber ohne Längenangabe weiterreichen und die Lage protokollieren.
        if samples > MAX_PLAUSIBLE_PAGE_SAMPLES {
            warn!(
                previous = ?state.last_data_granule,
                granule = page.granule,
                serial = page.serial,
                samples,
                "Unplausible Seitenlänge, wird als 0 gezählt"
            );
            samples = 0;
        }
        if page.granule != u64::MAX {
            state.last_data_granule = Some(page.granule);
        }

        // Optional: den Burst direkt nach dem Verbinden verwerfen (die ersten Sekunden sind bereits gespielte Daten)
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

    /// Liest den OpusHead, wenn diese Seite ihn als erstes Paket enthält.
    fn opus_head(&self) -> Option<OpusHead> {
        let p = self.payload();
        (p.len() >= 19 && &p[..8] == b"OpusHead").then(|| OpusHead {
            channels: p[9],
            pre_skip: u16::from_le_bytes([p[10], p[11]]),
            rate: u32::from_le_bytes([p[12], p[13], p[14], p[15]]),
            family: p[18],
        })
    }

    /// Kopie mit neuer Serial und Granule-Position; das EOS-Flag entfällt, weil der Stream weiterläuft.
    fn rewritten(&self, serial: u32, granule: u64) -> OggPage {
        let mut out = self.data.to_vec();
        out[5] &= !0x04;
        out[6..14].copy_from_slice(&granule.to_le_bytes());
        out[14..18].copy_from_slice(&serial.to_le_bytes());
        out[22..26].fill(0);
        let crc = ogg_crc(&out);
        out[22..26].copy_from_slice(&crc.to_le_bytes());
        OggPage { data: Bytes::from(out), serial, granule }
    }

    /// Entnimmt die nächste vollständige Seite aus dem Puffer; synchronisiert bei Datenmüll neu.
    fn take(buf: &mut BytesMut) -> Result<Option<OggPage>, String> {
        loop {
            match find_capture(buf) {
                None => {
                    // Die letzten 3 Bytes könnten der Anfang von "OggS" sein.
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
            let segments = buf[26] as usize;
            if buf.len() < 27 + segments {
                return Ok(None);
            }
            let payload: usize = buf[27..27 + segments].iter().map(|&b| b as usize).sum();
            let total = 27 + segments + payload;
            if total > MAX_PAGE_SIZE {
                return Err("Ungültige Ogg-Seite".into());
            }
            if buf.len() < total {
                return Ok(None);
            }

            let data = buf.split_to(total).freeze();
            let granule = u64::from_le_bytes(data[6..14].try_into().expect("8 Bytes"));
            let serial = u32::from_le_bytes(data[14..18].try_into().expect("4 Bytes"));
            return Ok(Some(OggPage { data, serial, granule }));
        }
    }

    /// Kopie mit neuer Seitennummer und passender Prüfsumme (jeder Abonnent zählt für sich ab dem Beitritt).
    fn with_sequence(&self, seq: u32) -> Bytes {
        let mut out = self.data.to_vec();
        out[18..22].copy_from_slice(&seq.to_le_bytes());
        out[22..26].fill(0);
        let crc = ogg_crc(&out);
        out[22..26].copy_from_slice(&crc.to_le_bytes());
        Bytes::from(out)
    }
}

fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.octets()[0] == 100 && (64..128).contains(&v4.octets()[1])
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6.to_ipv4_mapped().is_some_and(|v4| is_blocked_ip(IpAddr::V4(v4)))
        }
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
        }
    }

    #[test]
    fn chained_opus_streams_become_one_continuous_stream() {
        let mut state = new_state();
        let mut out: Vec<OggPage> = Vec::new();
        let feed = |state: &mut State, bytes: Vec<u8>, out: &mut Vec<OggPage>| {
            if let Some(p) = Shared::normalize(state, page_of(&bytes)) {
                out.push(p);
            }
        };

        // Stream A: Header, zwei Audioseiten, letzte Seite mit EOS
        feed(&mut state, opus_head_page(1, 0, 312), &mut out);
        feed(&mut state, with_serial(page(1, 0, 0, b"OpusTags"), 1), &mut out);
        feed(&mut state, with_serial(page(2, 9_000, 0, b"aaaa"), 1), &mut out);
        feed(&mut state, with_serial(page(3, 10_000, 0x04, b"bbbb"), 1), &mut out);
        // Stream B (neue Serial, Granule beginnt wieder bei Pre-Skip)
        feed(&mut state, opus_head_page(2, 0, 312), &mut out);
        feed(&mut state, with_serial(page(1, 0, 0, b"OpusTags"), 2), &mut out);
        feed(&mut state, with_serial(page(2, 312 + 960, 0, b"cccc"), 2), &mut out);
        feed(&mut state, with_serial(page(3, 312 + 1920, 0, b"dddd"), 2), &mut out);

        assert_eq!(out.len(), 6, "Header von Stream B müssen entfallen");
        assert!(out.iter().all(|p| p.serial == 1), "eine einzige Serial");
        assert_eq!(out.iter().filter(|p| p.is_bos()).count(), 1, "nur ein BOS");
        assert!(out.iter().all(|p| p.data[5] & 0x04 == 0), "kein EOS");
        let granules: Vec<u64> = out.iter().skip(2).map(|p| p.granule).collect();
        assert_eq!(granules, vec![9_000, 10_000, 10_000, 10_000 + 960], "Granule laufen weiter");
        for p in &out {
            let mut check = p.data.to_vec();
            let stored = u32::from_le_bytes(check[22..26].try_into().unwrap());
            check[22..26].fill(0);
            assert_eq!(ogg_crc(&check), stored, "CRC gültig");
        }
    }

    #[test]
    fn chained_stream_that_continues_the_granule_count_is_not_doubled() {
        // Manche Quellen setzen die Zählung beim neuen Titel fort (Granule beginnt nicht bei 0)
        let mut state = new_state();
        let mut out: Vec<OggPage> = Vec::new();
        let feed = |state: &mut State, bytes: Vec<u8>, out: &mut Vec<OggPage>| {
            if let Some(p) = Shared::normalize(state, page_of(&bytes)) {
                out.push(p);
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
        assert_eq!(granules, vec![654_000_000, 654_048_000, 654_048_000, 654_096_000], "keine Verdopplung");
        assert!(granules.windows(2).all(|w| w[1] >= w[0]), "monoton");
    }

    #[test]
    fn incompatible_chain_is_passed_through_unchanged() {
        let mut state = new_state();
        let first = Shared::normalize(&mut state, page_of(&opus_head_page(1, 0, 312)));
        assert!(first.is_some());
        // Anderes Format (Vorbis) darf nicht verschmolzen werden
        let vorbis = with_serial(page(0, 0, 0x02, b"\x01vorbis-header"), 9);
        let out = Shared::normalize(&mut state, page_of(&vorbis)).expect("wird durchgereicht");
        assert_eq!(out.serial, 9);
        assert!(out.is_bos());
    }

    #[test]
    fn backlog_beyond_max_latency_is_skipped_but_headers_are_kept() {
        let (tx, rx) = flume::bounded(16);
        let queued = Arc::new(AtomicU64::new(0));
        let mut sub = Sub { tx, queued: queued.clone(), joined: true, seqs: HashMap::new() };
        assert!(sub.push(Bytes::from_static(b"HEAD"), 0));
        for i in 0..5u8 {
            assert!(sub.push(Bytes::from(vec![i; 4]), 48_000)); // je 1 s Audio
        }
        let mut src = StreamSource {
            rx,
            queued,
            max_queued: 2 * 48_000,
            current: Bytes::new(),
            diagnostics: Arc::new(Diagnostics::default()),
            count_underruns: true,
        };

        let mut buf = [0u8; 16];
        let n = src.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"HEAD", "Header werden nie übersprungen");
        // 5 s liegen an, erlaubt sind 2 s: die 3 ältesten Seiten entfallen
        let n = src.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], &[3, 3, 3, 3]);
    }

    #[test]
    fn queue_counter_never_underflows() {
        let counter = AtomicU64::new(10);
        sub_saturating(&counter, 25);
        assert_eq!(counter.load(Ordering::Relaxed), 0, "kein Überlauf nach unten");

        // Viele Stücke hin und her: am Ende ist der Zähler genau 0
        let (tx, rx) = flume::bounded(4096);
        let queued = Arc::new(AtomicU64::new(0));
        let mut sub = Sub { tx, queued: queued.clone(), joined: true, seqs: HashMap::new() };
        let mut src = StreamSource {
            rx,
            queued: queued.clone(),
            max_queued: 6 * 48_000,
            current: Bytes::new(),
            diagnostics: Arc::new(Diagnostics::default()),
            count_underruns: true,
        };
        let mut buf = [0u8; 8];
        for _ in 0..1000 {
            assert!(sub.push(Bytes::from_static(b"page"), 960));
            src.read(&mut buf).unwrap();
        }
        assert_eq!(queued.load(Ordering::Relaxed), 0);
        assert_eq!(src.diagnostics.skipped_ms.load(Ordering::Relaxed), 0, "nichts übersprungen");
    }

    #[test]
    fn pacer_delays_audio_by_cushion_then_runs_in_real_time() {
        let audio = |g: u64| {
            let mut p = vec![0u8; 30];
            p[6..14].copy_from_slice(&g.to_le_bytes());
            Bytes::from(p)
        };
        let mut pacer = Pacer::new(Duration::from_millis(120));

        let start = Instant::now();
        pacer.wait(&audio(0)); // Header: sofort
        assert!(start.elapsed() < Duration::from_millis(30), "Header dürfen nicht warten");

        // 6 Audioseiten auf einmal angeliefert (Stoß): Ausgabe erst nach 120 ms, dann alle 20 ms
        let start = Instant::now();
        for g in 1..=6u64 {
            pacer.wait(&audio(g * 960));
        }
        let took = start.elapsed();
        let expected = Duration::from_millis(120 + 5 * 20);
        assert!(took >= expected - Duration::from_millis(10), "Vorlauf und Takt fehlen: {took:?}");
        assert!(took < Duration::from_millis(120 + 5 * 20 + 120), "zu langsam: {took:?}");

        // Kommt eine Seite zu spät, wird nicht zusätzlich gewartet, der Takt wird nachgeführt
        std::thread::sleep(Duration::from_millis(200));
        let late = Instant::now();
        pacer.wait(&audio(7 * 960));
        assert!(late.elapsed() < Duration::from_millis(30), "verspätete Seite darf nicht noch warten");
    }

    #[test]
    fn partial_page_waits_for_more_data() {
        let full = page(3, 960, 0, b"audio-data");
        let mut buf = BytesMut::from(&full[..full.len() - 3]);
        assert!(OggPage::take(&mut buf).unwrap().is_none());
        buf.extend_from_slice(&full[full.len() - 3..]);
        assert!(OggPage::take(&mut buf).unwrap().is_some());
    }

    /// Netzwerktest gegen einen echten Stream: `TEST_STREAM_URL=... cargo test -- --ignored`.
    /// Ein später dazukommender Abonnent muss den Container sauber parsen und Opus-Pakete lesen können.
    #[tokio::test]
    #[ignore]
    async fn late_joiner_parses_live_stream() {
        use songbird::input::{codecs::{get_codec_registry, get_probe}, AudioStream, Input, LiveInput};
        use symphonia::core::codecs::CODEC_TYPE_OPUS;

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
            stream_warmup: Duration::ZERO,
            max_latency: Duration::from_secs(6),
            stream_cushion: Duration::ZERO,
        });
        let hub = StreamHub::new(cfg);

        let first = hub.subscribe(&url, Variant::default(), true).await.expect("erster Abonnent");
        tokio::time::sleep(Duration::from_secs(3)).await;
        let second = hub.subscribe(&url, Variant::default(), true).await.expect("später Abonnent");
        assert_eq!(hub.active_streams(), 1, "Stream muss geteilt werden");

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
            .unwrap_or_else(|e| panic!("{name}: Parsen fehlgeschlagen: {e}")) else {
                panic!("{name}: nicht geparst")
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

    /// Netzwerktest: Ein Abonnent liest rund 50 s am Stück und muss dabei Titelwechsel (verkettete Ogg-Streams)
    /// ohne Fehler und mit monoton steigenden Zeitstempeln überstehen.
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
            stream_warmup: Duration::ZERO,
            max_latency: Duration::from_secs(6),
            stream_cushion: Duration::ZERO,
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
            panic!("nicht geparst")
        };

        let (packets, last_ts) = tokio::task::spawn_blocking(move || {
            let mut last = 0u64;
            let mut count = 0usize;
            let deadline = Instant::now() + Duration::from_secs(std::env::var("TEST_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(50));
            while Instant::now() < deadline {
                let packet = parsed.format.next_packet().unwrap_or_else(|e| panic!("Paket {count}: {e}"));
                assert!(packet.ts() >= last, "Zeitstempel rückwärts bei Paket {count}: {} < {last}", packet.ts());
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

    /// Schreibt die Bytes, die ein Abonnent erhält, für `TEST_SECONDS` Sekunden in die Datei `TEST_DUMP`
    /// (zum Anhören/Analysieren mit externen Werkzeugen).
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
            stream_warmup: Duration::ZERO,
            max_latency: Duration::from_secs(6),
            stream_cushion: Duration::ZERO,
        });
        let hub = StreamHub::new(cfg);
        let step: i32 = std::env::var("TEST_STEP").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        let kbps: u32 = std::env::var("TEST_KBPS").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        let sub = hub.subscribe(&url, Variant { step, kbps }, true).await.expect("Abonnent");
        // Zum Vergleich gleichzeitig den Basisstream aufnehmen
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
        println!("{} Bytes geschrieben; übersprungen: {} ms, Aussetzer: {} ({} ms)", out.len(), hub.diagnostics.skipped_ms.load(Ordering::Relaxed), hub.diagnostics.underruns.load(Ordering::Relaxed), hub.diagnostics.underrun_ms.load(Ordering::Relaxed));
    }
}
