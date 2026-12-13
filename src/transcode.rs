//! Converts MP3/AAC streams to Ogg Opus (48 kHz, stereo) once per stream.
//!
//! Without this step every player (every guild) would have to decode the stream, resample it to 48 kHz and encode it
//! again. With it this happens once per stream, and the resulting packets go to all guilds via passthrough, like an
//! Opus mount. The sound matches the previous path (decode, re-encode), except that the resampler can run in high
//! quality because it only runs once.

use std::{
    io::{self, Read, Seek, SeekFrom},
    sync::Arc,
    time::Duration,
};

use bytes::{Buf, Bytes};
use parking_lot::Mutex;
use tracing::debug;
use opus2::{Application, Bitrate, Channels, Encoder};
use rubato::{FftFixedInOut, Resampler};
use symphonia::core::{
    codecs::{
        audio::{AudioDecoder, AudioDecoderOptions},
        CodecParameters,
    },
    errors::Error as SymphoniaError,
    formats::{probe::Hint, FormatOptions, FormatReader, TrackType},
    io::{MediaSource, MediaSourceStream},
    meta::MetadataOptions,
    packet::Packet,
};

const TARGET_RATE: u32 = 48_000;
/// 20 ms at 48 kHz.
const FRAME_SAMPLES: usize = 960;
const RESAMPLE_CHUNK: usize = 1024;
const MAX_PACKET: usize = 4000;
const READ_TIMEOUT: Duration = Duration::from_secs(20);
/// Broken packets in a row before the conversion gives up. Single broken frames are normal on live streams after
/// connection problems; a long run means the data is not what the decoder expects.
const MAX_CONSECUTIVE_ERRORS: u32 = 250;

/// Blocking reader over the data chunks delivered by the ingest.
struct ChannelReader {
    rx: flume::Receiver<Bytes>,
    current: Bytes,
}

impl Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.current.is_empty() {
            match self.rx.recv_timeout(READ_TIMEOUT) {
                Ok(chunk) => self.current = chunk,
                Err(flume::RecvTimeoutError::Disconnected) => return Ok(0),
                Err(flume::RecvTimeoutError::Timeout) => {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "no data from the upstream"))
                }
            }
        }
        let n = buf.len().min(self.current.len());
        buf[..n].copy_from_slice(&self.current[..n]);
        self.current.advance(n);
        Ok(n)
    }
}

impl Seek for ChannelReader {
    fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "Live stream"))
    }
}

impl MediaSource for ChannelReader {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}

/// Whether the content type points to a format we can convert here.
pub fn is_transcodable(content_type: &str) -> bool {
    let ct = content_type.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    matches!(
        ct.as_str(),
        "audio/mpeg" | "audio/mp3" | "audio/aac" | "audio/aacp" | "audio/x-aac" | "audio/mp4" | "audio/flac" | "audio/x-flac"
    )
}

/// Produces Ogg pages with one Opus packet each (lowest latency).
struct OggWriter {
    serial: u32,
    sequence: u32,
}

impl OggWriter {
    fn page(&mut self, flags: u8, granule: u64, packet: &[u8]) -> Bytes {
        let mut segments = vec![255u8; packet.len() / 255];
        segments.push((packet.len() % 255) as u8);

        let mut out = Vec::with_capacity(27 + segments.len() + packet.len());
        out.extend_from_slice(b"OggS");
        out.push(0);
        out.push(flags);
        out.extend_from_slice(&granule.to_le_bytes());
        out.extend_from_slice(&self.serial.to_le_bytes());
        out.extend_from_slice(&self.sequence.to_le_bytes());
        out.extend_from_slice(&[0; 4]);
        out.push(segments.len() as u8);
        out.extend_from_slice(&segments);
        out.extend_from_slice(packet);
        let crc = crate::hub::ogg_crc(&out);
        out[22..26].copy_from_slice(&crc.to_le_bytes());
        self.sequence += 1;
        Bytes::from(out)
    }
}

fn opus_head(pre_skip: u16) -> Vec<u8> {
    let mut head = b"OpusHead".to_vec();
    head.extend_from_slice(&[1, 2]);
    head.extend_from_slice(&pre_skip.to_le_bytes());
    head.extend_from_slice(&TARGET_RATE.to_le_bytes());
    head.extend_from_slice(&0i16.to_le_bytes());
    head.push(0);
    head
}

fn opus_tags() -> Vec<u8> {
    let vendor = b"aerolink";
    let mut tags = b"OpusTags".to_vec();
    tags.extend_from_slice(&(vendor.len() as u32).to_le_bytes());
    tags.extend_from_slice(vendor);
    tags.extend_from_slice(&0u32.to_le_bytes());
    tags
}

pub struct Settings {
    pub bitrate: i32,
    /// Opus complexity 0-10; above about 6 CPU usage rises noticeably while the sound barely improves.
    pub complexity: i32,
}

/// Front half: PCM (any rate, any channel count) -> 48 kHz stereo frames of 20 ms, interleaved.
struct Frames {
    resampler: Option<FftFixedInOut<f32>>,
    resampled: Vec<Vec<f32>>,
    source_rate: u32,
    in_ch: [Vec<f32>; 2],
    out_ch: [Vec<f32>; 2],
    frame: Vec<f32>,
}

impl Frames {
    fn new() -> Self {
        Self {
            resampler: None,
            resampled: Vec::new(),
            source_rate: 0,
            in_ch: [Vec::new(), Vec::new()],
            out_ch: [Vec::new(), Vec::new()],
            frame: vec![0f32; FRAME_SAMPLES * 2],
        }
    }

    /// Accepts interleaved PCM and hands every complete frame to `each`. `false` from `each` stops and is returned.
    fn push(
        &mut self,
        samples: &[f32],
        channels: usize,
        rate: u32,
        mut each: impl FnMut(&[f32]) -> Result<bool, String>,
    ) -> Result<bool, String> {
        if rate != self.source_rate {
            // First data, or the station switched its sample rate (e.g. for an ad break): set up a matching resampler.
            // The few samples still waiting for the old one (under 25 ms) are dropped.
            if self.source_rate != 0 {
                debug!(from = self.source_rate, to = rate, "Source sample rate changed");
            }
            self.source_rate = rate;
            self.in_ch[0].clear();
            self.in_ch[1].clear();
            self.resampler = None;
            if rate != TARGET_RATE {
                // FFT based: very accurate for fixed ratios like 44.1 -> 48 kHz and much cheaper than sinc interpolation
                let resampler = FftFixedInOut::<f32>::new(rate as usize, TARGET_RATE as usize, RESAMPLE_CHUNK, 2)
                    .map_err(|e| format!("Resampler: {e}"))?;
                self.resampled = resampler.output_buffer_allocate(true);
                self.resampler = Some(resampler);
            }
        }

        for frame in samples.chunks_exact(channels) {
            let (left, right) = downmix(frame);
            self.in_ch[0].push(left);
            self.in_ch[1].push(right);
        }

        match self.resampler.as_mut() {
            Some(resampler) => {
                let mut consumed = 0;
                while self.in_ch[0].len() - consumed >= resampler.input_frames_next() {
                    let n = resampler.input_frames_next();
                    let input = [&self.in_ch[0][consumed..consumed + n], &self.in_ch[1][consumed..consumed + n]];
                    let (_, written) = resampler
                        .process_into_buffer(&input, &mut self.resampled, None)
                        .map_err(|e| format!("Resampler: {e}"))?;
                    self.out_ch[0].extend_from_slice(&self.resampled[0][..written]);
                    self.out_ch[1].extend_from_slice(&self.resampled[1][..written]);
                    consumed += n;
                }
                self.in_ch[0].drain(..consumed);
                self.in_ch[1].drain(..consumed);
            }
            None => {
                self.out_ch[0].append(&mut self.in_ch[0]);
                self.out_ch[1].append(&mut self.in_ch[1]);
            }
        }

        let mut offset = 0;
        let mut go_on = true;
        while go_on && self.out_ch[0].len() - offset >= FRAME_SAMPLES {
            for i in 0..FRAME_SAMPLES {
                self.frame[i * 2] = self.out_ch[0][offset + i];
                self.frame[i * 2 + 1] = self.out_ch[1][offset + i];
            }
            offset += FRAME_SAMPLES;
            go_on = each(&self.frame)?;
        }
        self.out_ch[0].drain(..offset);
        self.out_ch[1].drain(..offset);
        Ok(go_on)
    }
}

/// Back half: 20 ms frame -> gain -> Opus -> Ogg page. One per output stream.
struct OpusOut {
    encoder: Encoder,
    writer: OggWriter,
    gain: f32,
    pcm: Vec<f32>,
    packet_buf: Vec<u8>,
    granule: u64,
}

impl OpusOut {
    /// Creates the encoder and sends the two header pages. `None` if nobody is listening anymore.
    fn new(settings: &Settings, gain: f32, emit: &mut impl FnMut(Bytes) -> bool) -> Result<Option<Self>, String> {
        let mut encoder = Encoder::new(TARGET_RATE, Channels::Stereo, Application::Audio).map_err(|e| e.to_string())?;
        encoder.set_bitrate(Bitrate::Bits(settings.bitrate)).map_err(|e| e.to_string())?;
        encoder.set_complexity(settings.complexity.clamp(0, 10)).map_err(|e| e.to_string())?;
        let pre_skip = encoder.get_lookahead().unwrap_or(312).max(0) as u16;

        let mut writer = OggWriter { serial: rand::random(), sequence: 0 };
        if !emit(writer.page(0x02, 0, &opus_head(pre_skip))) || !emit(writer.page(0, 0, &opus_tags())) {
            return Ok(None);
        }
        Ok(Some(Self {
            encoder,
            writer,
            gain,
            pcm: vec![0f32; FRAME_SAMPLES * 2],
            packet_buf: vec![0u8; MAX_PACKET],
            granule: pre_skip as u64,
        }))
    }

    /// Encodes one interleaved stereo frame of 20 ms into an Ogg page.
    fn encode(&mut self, frame: &[f32]) -> Result<Bytes, String> {
        for (out, sample) in self.pcm.iter_mut().zip(frame) {
            *out = limit(sample * self.gain);
        }
        let len = self
            .encoder
            .encode_float(&self.pcm, &mut self.packet_buf)
            .map_err(|e| format!("Opus encoder: {e}"))?;
        self.granule += FRAME_SAMPLES as u64;
        Ok(self.writer.page(0, self.granule, &self.packet_buf[..len]))
    }

    /// Forgets the audio before a pause in encoding, so the first frame after it does not lean on stale audio.
    fn reset(&mut self) {
        let _ = self.encoder.reset_state();
    }
}

/// A converted 20 ms frame (48 kHz stereo, interleaved) as volume variants receive it.
pub type PcmFrame = Arc<[f32]>;

/// Volume variants fed straight from the converter's decoded audio: they skip decoding the base stream's Opus again,
/// and their sound is encoded only once.
#[derive(Default)]
pub struct Taps(Mutex<Vec<flume::Sender<PcmFrame>>>);

impl Taps {
    pub fn add(&self, tx: flume::Sender<PcmFrame>) {
        self.0.lock().push(tx);
    }

    pub fn is_empty(&self) -> bool {
        self.0.lock().is_empty()
    }

    fn send(&self, frame: &[f32]) {
        let mut taps = self.0.lock();
        if taps.is_empty() {
            return;
        }
        let frame: PcmFrame = Arc::from(frame);
        taps.retain(|tx| match tx.try_send(frame.clone()) {
            Ok(()) => true,
            // A variant that fell many seconds behind loses this frame instead of holding up the station
            Err(flume::TrySendError::Full(_)) => {
                debug!("Variant is behind, dropped a frame for it");
                true
            }
            Err(flume::TrySendError::Disconnected(_)) => false,
        });
    }
}

/// Where the converter delivers the base stream.
pub trait Output {
    /// Whether anyone reads the base stream itself. If not, its encoding pauses (volume variants still get the audio).
    fn wanted(&self) -> bool {
        true
    }
    /// Delivers an Ogg page. `false` = nobody is listening anymore; the conversion then ends.
    fn emit(&mut self, page: Bytes) -> bool;
}

impl<F: FnMut(Bytes) -> bool> Output for F {
    fn emit(&mut self, page: Bytes) -> bool {
        self(page)
    }
}

/// Reduces a frame to stereo. Surround sources (Symphonia order FL, FR, FC, LFE, RL, RR, ...) keep their center and
/// rear channels instead of losing them.
fn downmix(frame: &[f32]) -> (f32, f32) {
    match frame.len() {
        1 => (frame[0], frame[0]),
        2 => (frame[0], frame[1]),
        n => {
            const SIDE: f32 = std::f32::consts::FRAC_1_SQRT_2;
            let center = frame[2] * SIDE;
            let (rear_l, rear_r) = if n >= 6 { (frame[4] * SIDE, frame[5] * SIDE) } else { (0.0, 0.0) };
            let norm = if n >= 6 { 1.0 / (1.0 + 2.0 * SIDE) } else { 1.0 / (1.0 + SIDE) };
            ((frame[0] + center + rear_l) * norm, (frame[1] + center + rear_r) * norm)
        }
    }
}

/// Keeps samples within full scale. Up to the knee the signal passes unchanged; above it, it is bent softly towards
/// 1.0 instead of being cut off, which would distort audibly when the volume is raised above 100 %.
fn limit(sample: f32) -> f32 {
    const KNEE: f32 = 0.9;
    if !sample.is_finite() {
        return 0.0;
    }
    let magnitude = sample.abs();
    if magnitude <= KNEE {
        sample
    } else {
        let bent = KNEE + (1.0 - KNEE) * ((magnitude - KNEE) / (1.0 - KNEE)).tanh();
        bent.copysign(sample)
    }
}

/// Detects the container of a live source and opens a reader for it.
fn open(source: impl MediaSource + 'static) -> Result<Box<dyn FormatReader>, String> {
    let source = MediaSourceStream::new(Box::new(source), Default::default());
    symphonia::default::get_probe()
        .probe(&Hint::new(), source, FormatOptions::default(), MetadataOptions::default())
        .map_err(|e| format!("Format not recognized: {e}"))
}

/// Reads the next packet of the stream; `None` at its end. Single broken frames are skipped.
fn read_packet(format: &mut Box<dyn FormatReader>, errors: &mut u32) -> Result<Option<Packet>, String> {
    loop {
        return match format.next_packet() {
            Ok(Some(p)) => Ok(Some(p)),
            Ok(None) => Ok(None),
            Err(SymphoniaError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
            Err(SymphoniaError::ResetRequired) => Err("Format changed".into()),
            // The demuxer resyncs on the next frame header; a broken frame must not end the whole stream
            Err(SymphoniaError::DecodeError(e)) => {
                *errors += 1;
                if *errors > MAX_CONSECUTIVE_ERRORS {
                    return Err(format!("Too many broken frames in a row: {e}"));
                }
                continue;
            }
            Err(e) => Err(format!("Read error: {e}")),
        };
    }
}

/// Decodes packets and hands the converted frames to the base stream and the volume variants.
struct Converter<'a, O: Output> {
    decoder: Box<dyn AudioDecoder>,
    frames: Frames,
    base: OpusOut,
    /// The base stream is encoded until it has delivered audio (that makes it ready), then only while someone reads it
    base_started: bool,
    base_paused: bool,
    samples: Vec<f32>,
    errors: u32,
    taps: Option<&'a Taps>,
    out: O,
}

impl<O: Output> Converter<'_, O> {
    /// Decodes a packet; `play` = pass the audio on. Dropped packets are decoded too, so the decoder keeps its state.
    /// `false` = nobody is listening anymore.
    fn packet(&mut self, packet: &Packet, play: bool) -> Result<bool, String> {
        let decoded = match self.decoder.decode(packet) {
            Ok(d) => d,
            // Skip individual broken frames (happens on live streams after connection problems)
            Err(SymphoniaError::DecodeError(e)) => {
                self.errors += 1;
                if self.errors > MAX_CONSECUTIVE_ERRORS {
                    return Err(format!("Too many broken frames in a row: {e}"));
                }
                return Ok(true);
            }
            Err(e) => return Err(format!("Decode error: {e}")),
        };
        self.errors = 0;
        let spec = decoded.spec().clone();
        let channels = spec.channels().count();
        if channels == 0 || !play {
            return Ok(true);
        }
        decoded.copy_to_vec_interleaved(&mut self.samples);
        let Self { frames, base, base_started, base_paused, samples, taps, out, .. } = self;
        frames.push(samples, channels, spec.rate(), |frame| {
            if let Some(taps) = taps {
                taps.send(frame);
            }
            if *base_started && !out.wanted() {
                *base_paused = true;
                return Ok(true);
            }
            if *base_paused {
                base.reset();
                *base_paused = false;
            }
            *base_started = true;
            Ok(out.emit(base.encode(frame)?))
        })
    }
}

/// How a converted stream is paced: `None` converts as fast as the input arrives (tests, files).
pub struct Pacing {
    pub limits: crate::playout::Limits,
    pub diagnostics: Arc<crate::hub::Diagnostics>,
    pub label: String,
}

/// Reads an MP3/AAC/FLAC stream from `rx`, converts it and hands every finished Ogg page to `out` and every frame to
/// `taps` (volume variants). With `pacing` the audio goes out in real time at a steady distance to the live position:
/// the compressed packets wait in a [`crate::playout::Playout`] (a few KB per second of audio), and each one is decoded
/// and encoded when it is due. `out` returns `false` if nobody is listening anymore; the conversion then ends.
/// Runs blocking and belongs on its own thread.
pub fn run(
    rx: flume::Receiver<Bytes>,
    settings: Settings,
    pacing: Option<Pacing>,
    taps: Option<&Taps>,
    mut out: impl Output,
) -> Result<(), String> {
    let mut format = open(ChannelReader { rx, current: Bytes::new() })?;
    let track = format.first_track(TrackType::Audio).ok_or("no audio track")?;
    let track_id = track.id;
    let time_base = track.time_base;
    let Some(CodecParameters::Audio(params)) = track.codec_params.clone() else {
        return Err("Codec not supported: no audio codec parameters".into());
    };
    let decoder = symphonia::default::get_codecs()
        .make_audio_decoder(&params, &AudioDecoderOptions::default())
        .map_err(|e| format!("Codec not supported: {e}"))?;
    let Some(base) = OpusOut::new(&settings, 1.0, &mut |page| out.emit(page))? else {
        return Ok(());
    };
    let mut converter = Converter {
        decoder,
        frames: Frames::new(),
        base,
        base_started: false,
        base_paused: false,
        samples: Vec::new(),
        errors: 0,
        taps,
        out,
    };
    let mut read_errors = 0u32;

    let Some(pacing) = pacing else {
        while let Some(packet) = read_packet(&mut format, &mut read_errors)? {
            if packet.track_id == track_id && !converter.packet(&packet, true)? {
                return Ok(());
            }
        }
        return Ok(());
    };

    // Length of a packet at 48 kHz, for the playout's clock
    let rate = params.sample_rate.unwrap_or(44_100).max(1) as u64;
    let length = move |packet: &Packet| -> u64 {
        let dur = packet.dur.get();
        match time_base {
            Some(tb) => dur * tb.numer.get() as u64 * 48_000 / tb.denom.get() as u64,
            None => dur * 48_000 / rate,
        }
    };

    std::thread::scope(|scope| {
        let (tx, packets) = flume::bounded::<(Packet, u64)>(8192);
        // Reads ahead as far as the input goes, so the playout always sees what has arrived
        let reader = scope.spawn(move || -> Result<(), String> {
            // Packets without a length get the last known one (AAC/MP3 packets all have the same)
            let mut last_len = 1152 * 48_000 / rate;
            while let Some(packet) = read_packet(&mut format, &mut read_errors)? {
                if packet.track_id != track_id {
                    continue;
                }
                let len = match length(&packet) {
                    0 => last_len,
                    len => {
                        last_len = len;
                        len
                    }
                };
                if tx.send((packet, len)).is_err() {
                    break;
                }
            }
            Ok(())
        });

        let mut playout = crate::playout::Playout::new(packets, pacing.limits, Some(pacing.diagnostics), pacing.label);
        let mut result = Ok(());
        while let Some(next) = playout.next() {
            let (packet, play) = match next {
                crate::playout::Next::Play(p) => (p, true),
                crate::playout::Next::Drop(p) => (p, false),
            };
            match converter.packet(&packet, play) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            }
        }
        // Lets the reader stop at its next packet
        drop(playout);
        let read = reader.join().unwrap_or_else(|_| Err("reader thread panicked".into()));
        result.and(read)
    })
}

/// Volume variant: reads an Ogg Opus stream, applies `gain` and encodes again. This way all guilds with the same volume
/// get the same result via passthrough instead of each decoding and encoding on its own.
pub fn run_opus_gain(
    source: impl MediaSource + 'static,
    settings: Settings,
    gain: f32,
    mut emit: impl FnMut(Bytes) -> bool,
) -> Result<(), String> {
    let mut format = open(source)?;
    let track_id = format.first_track(TrackType::Audio).ok_or("no audio track")?.id;

    let mut decoder = opus2::Decoder::new(TARGET_RATE, Channels::Stereo).map_err(|e| e.to_string())?;
    let Some(mut encoder) = OpusOut::new(&settings, gain, &mut emit)? else {
        return Ok(());
    };
    let mut frames = Frames::new();
    // An Opus packet contains at most 120 ms
    let mut pcm = vec![0f32; 5760 * 2];

    loop {
        let packet = match format.next_packet() {
            Ok(Some(p)) => p,
            Ok(None) => return Ok(()),
            Err(SymphoniaError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(SymphoniaError::ResetRequired) => return Err("Format changed".into()),
            Err(e) => return Err(format!("Read error: {e}")),
        };
        if packet.track_id != track_id {
            continue;
        }
        let decoded = match decoder.decode_float(&packet.data, &mut pcm, false) {
            Ok(n) => n,
            // Broken packet: let the decoder conceal the loss (20 ms) instead of leaving a gap in the timeline
            Err(_) => match decoder.decode_float(&[], &mut pcm[..FRAME_SAMPLES * 2], false) {
                Ok(n) => n,
                Err(_) => continue,
            },
        };
        if !frames.push(&pcm[..decoded * 2], 2, TARGET_RATE, |frame| Ok(emit(encoder.encode(frame)?)))? {
            return Ok(());
        }
    }
}

/// Volume variant of a converted stream: takes the converter's frames, applies `gain` and encodes once.
pub fn run_pcm_gain(
    rx: flume::Receiver<PcmFrame>,
    settings: Settings,
    gain: f32,
    mut emit: impl FnMut(Bytes) -> bool,
) -> Result<(), String> {
    let Some(mut encoder) = OpusOut::new(&settings, gain, &mut emit)? else {
        return Ok(());
    };
    // Ends when the converter ends (it drops the sender)
    while let Ok(frame) = rx.recv() {
        if !emit(encoder.encode(&frame)?) {
            break;
        }
    }
    Ok(())
}

/// Volume (0-1000 %, 100 = unchanged) -> level in 0.5 dB steps. Level 0 means unchanged.
/// The quantization lets many guilds with similar volume share one variant.
pub fn gain_step(volume_percent: u32) -> i32 {
    if volume_percent == 100 || volume_percent == 0 {
        return 0;
    }
    let db = 20.0 * (volume_percent as f64 / 100.0).log10();
    (db / 0.5).round() as i32
}

pub fn gain_for_step(step: i32) -> f32 {
    10f32.powf(step as f32 * 0.5 / 20.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn gain_steps_group_similar_volumes_and_keep_100_untouched() {
        assert_eq!(gain_step(100), 0);
        assert_eq!(gain_step(25), gain_step(25));
        // 25 % = -12.04 dB -> level -24 (-12.0 dB)
        assert_eq!(gain_step(25), -24);
        assert!((gain_for_step(-24) - 0.2512).abs() < 0.001);
        // Volumes less than 0.25 dB apart share a level
        assert_eq!(gain_step(50), gain_step(51));
        // clearly different ones get different levels
        assert_ne!(gain_step(25), gain_step(40));
        assert_eq!(gain_step(0), 0, "volume 0 is handled in the player");
        assert!(gain_step(200) > 0, "gain above 100 % gives positive levels");
    }

    #[test]
    fn limiter_is_transparent_below_the_knee_and_never_exceeds_full_scale() {
        assert_eq!(limit(0.5), 0.5);
        assert_eq!(limit(-0.9), -0.9);
        for x in [0.95f32, 1.0, 2.0, 10.0] {
            let y = limit(x);
            assert!(y > 0.9 && y <= 1.0, "{x} -> {y}");
            assert_eq!(limit(-x), -y);
        }
        assert!(limit(1.5) > limit(1.2), "monotonic");
        assert_eq!(limit(f32::NAN), 0.0);
    }

    #[test]
    fn downmix_keeps_center_and_mono() {
        assert_eq!(downmix(&[0.3]), (0.3, 0.3));
        assert_eq!(downmix(&[0.1, 0.2]), (0.1, 0.2));
        let (l, r) = downmix(&[0.0, 0.0, 1.0, 0.0, 0.0, 0.0]);
        assert!(l > 0.2 && (l - r).abs() < 1e-6, "center goes to both sides");
    }

    #[test]
    fn recognises_transcodable_content_types() {
        assert!(is_transcodable("audio/mpeg"));
        assert!(is_transcodable("audio/aacp; charset=utf-8"));
        assert!(!is_transcodable("audio/ogg"));
        assert!(!is_transcodable("text/html"));
    }

    #[test]
    fn writer_builds_valid_pages_with_long_packets() {
        let mut writer = OggWriter { serial: 7, sequence: 0 };
        let packet = vec![1u8; 600];
        let page = writer.page(0, 960, &packet);
        // 600 bytes = 2 full segments + remainder 90 => 3 segments
        assert_eq!(page[26], 3);
        assert_eq!(&page[27..30], &[255, 255, 90]);
        let mut check = page.to_vec();
        let stored = u32::from_le_bytes(check[22..26].try_into().unwrap());
        check[22..26].fill(0);
        assert_eq!(crate::hub::ogg_crc(&check), stored);
    }

    /// 16-bit stereo WAV with a 440 Hz tone.
    fn sine_wav(rate: u32, seconds: u32) -> Vec<u8> {
        let frames = rate * seconds;
        let mut pcm = Vec::with_capacity(frames as usize * 4);
        for i in 0..frames {
            let sample = ((i as f32 * 440.0 * std::f32::consts::TAU / rate as f32).sin() * 8_000.0) as i16;
            pcm.extend_from_slice(&sample.to_le_bytes());
            pcm.extend_from_slice(&sample.to_le_bytes());
        }
        let mut wav = b"RIFF".to_vec();
        wav.extend_from_slice(&(36 + pcm.len() as u32).to_le_bytes());
        wav.extend_from_slice(b"WAVEfmt ");
        wav.extend_from_slice(&16u32.to_le_bytes());
        wav.extend_from_slice(&1u16.to_le_bytes()); // PCM
        wav.extend_from_slice(&2u16.to_le_bytes());
        wav.extend_from_slice(&rate.to_le_bytes());
        wav.extend_from_slice(&(rate * 4).to_le_bytes());
        wav.extend_from_slice(&4u16.to_le_bytes());
        wav.extend_from_slice(&16u16.to_le_bytes());
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&(pcm.len() as u32).to_le_bytes());
        wav.extend_from_slice(&pcm);
        wav
    }

    /// In-memory source for the variant path.
    struct Memory(std::io::Cursor<Vec<u8>>);

    impl Read for Memory {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.0.read(buf)
        }
    }

    impl Seek for Memory {
        fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
            Err(io::Error::new(io::ErrorKind::Unsupported, "live"))
        }
    }

    impl MediaSource for Memory {
        fn is_seekable(&self) -> bool {
            false
        }

        fn byte_len(&self) -> Option<u64> {
            None
        }
    }

    #[test]
    fn converts_a_stream_and_a_volume_variant_end_to_end() {
        let (tx, rx) = flume::bounded(1024);
        for chunk in sine_wav(44_100, 2).chunks(4096) {
            tx.send(Bytes::copy_from_slice(chunk)).unwrap();
        }
        drop(tx);

        let settings = || Settings { bitrate: 128_000, complexity: 5 };
        let mut ogg = Vec::new();
        let mut pages = 0;
        run(rx, settings(), None, None, |page: Bytes| {
            ogg.extend_from_slice(&page);
            pages += 1;
            true
        })
        .unwrap();
        // 2 header pages and one page per 20 ms; the resampler keeps back less than one chunk
        assert!((95..=102).contains(&pages), "{pages} pages");

        // songbird has to recognise the result with its own probe, or every track fails after 1 MiB of probing
        {
            use songbird::input::{
                codecs::get_probe,
                core::{formats::FormatOptions, io::MediaSourceStream, meta::MetadataOptions, probe::Hint},
            };
            let mss = MediaSourceStream::new(Box::new(std::io::Cursor::new(ogg.clone())), Default::default());
            let probed = get_probe().format(&Hint::new(), mss, &FormatOptions::default(), &MetadataOptions::default());
            assert!(probed.is_ok(), "songbird cannot read the Ogg Opus stream");
        }

        // The result feeds a volume variant: decode, -6 dB, encode again
        let mut variant_pages = 0;
        let mut loudest = 0f32;
        let mut decoder = opus2::Decoder::new(TARGET_RATE, Channels::Stereo).unwrap();
        let mut pcm = vec![0f32; 5760 * 2];
        run_opus_gain(Memory(std::io::Cursor::new(ogg)), settings(), gain_for_step(-12), |page| {
            variant_pages += 1;
            let payload = &page[27 + page[26] as usize..];
            if variant_pages > 2 {
                let n = decoder.decode_float(payload, &mut pcm, false).unwrap();
                loudest = pcm[..n * 2].iter().fold(loudest, |m, s| m.max(s.abs()));
            }
            true
        })
        .unwrap();
        assert!(variant_pages + 2 >= pages, "variant lost audio: {variant_pages} of {pages} pages");
        // The tone peaks at 8000 / 32768 = 0.24; at -6 dB about 0.12
        assert!((0.09..0.16).contains(&loudest), "peak {loudest}");
    }

    #[test]
    fn variants_get_the_decoded_audio_and_an_unread_base_pauses() {
        let (tx, rx) = flume::bounded(1024);
        for chunk in sine_wav(44_100, 2).chunks(4096) {
            tx.send(Bytes::copy_from_slice(chunk)).unwrap();
        }
        drop(tx);

        /// A base stream nobody reads (all guilds are on variants), but that one player joins midway
        struct Base {
            pages: Arc<std::sync::atomic::AtomicUsize>,
            asked: std::cell::Cell<usize>,
        }
        impl Output for Base {
            fn wanted(&self) -> bool {
                self.asked.set(self.asked.get() + 1);
                (61..=80).contains(&self.asked.get())
            }
            fn emit(&mut self, _: Bytes) -> bool {
                self.pages.fetch_add(1, Ordering::Relaxed);
                true
            }
        }
        let base_pages = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let taps = Taps::default();
        let (vtx, vrx) = flume::bounded(1024);
        taps.add(vtx);
        let settings = || Settings { bitrate: 64_000, complexity: 5 };
        run(rx, settings(), None, Some(&taps), Base { pages: base_pages.clone(), asked: Default::default() }).unwrap();
        drop(taps);
        // 2 headers, the first audio page (makes the stream ready) and the 20 frames while someone listened
        assert_eq!(base_pages.load(Ordering::Relaxed), 2 + 1 + 20);

        let mut decoder = opus2::Decoder::new(TARGET_RATE, Channels::Stereo).unwrap();
        let mut pcm = vec![0f32; 5760 * 2];
        let (mut pages, mut loudest) = (0, 0f32);
        run_pcm_gain(vrx, settings(), gain_for_step(-12), |page| {
            pages += 1;
            if pages > 2 {
                let n = decoder.decode_float(&page[27 + page[26] as usize..], &mut pcm, false).unwrap();
                loudest = pcm[..n * 2].iter().fold(loudest, |m, s| m.max(s.abs()));
            }
            true
        })
        .unwrap();
        // The variant got every frame although the base was mostly not encoded
        assert!((95..=102).contains(&pages), "{pages} pages");
        // The tone peaks at 0.24; at -6 dB about 0.12
        assert!((0.09..0.16).contains(&loudest), "peak {loudest}");
    }

    /// Benchmark: `TEST_MP3=/path/file.mp3 cargo test --release bench_transcode -- --ignored --nocapture`
    /// Shows how many CPU seconds the conversion needs per second of audio.
    #[test]
    #[ignore]
    fn bench_transcode() {
        let path = std::env::var("TEST_MP3").expect("TEST_MP3 setzen");
        let data = Bytes::from(std::fs::read(path).unwrap());
        let (tx, rx) = flume::bounded(4096);
        for chunk in data.chunks(4096) {
            tx.send(Bytes::copy_from_slice(chunk)).unwrap();
        }
        drop(tx);

        let started = std::time::Instant::now();
        let mut pages = 0u64;
        run(rx, Settings { bitrate: 128_000, complexity: std::env::var("TEST_COMPLEXITY").ok().and_then(|v| v.parse().ok()).unwrap_or(10) }, None, None, |_: Bytes| {
            pages += 1;
            true
        })
        .unwrap();
        let cpu = started.elapsed().as_secs_f64();
        let audio = (pages.saturating_sub(2)) as f64 * 0.02;
        println!("{audio:.1} s of audio in {cpu:.3} s => {:.2}% of one core in real time", cpu / audio * 100.0);
    }
}

