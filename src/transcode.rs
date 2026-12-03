//! Converts MP3/AAC streams to Ogg Opus (48 kHz, stereo) once per stream.
//!
//! Without this step every player (every guild) would have to decode the stream, resample it to 48 kHz and encode it
//! again. With it this happens once per stream, and the resulting packets go to all guilds via passthrough, like an
//! Opus mount. The sound matches the previous path (decode, re-encode), except that the resampler can run in high
//! quality because it only runs once.

use std::{
    io::{self, Read, Seek, SeekFrom},
    time::Duration,
};

use bytes::{Buf, Bytes};
use opus2::{Application, Bitrate, Channels, Encoder};
use rubato::{FftFixedInOut, Resampler};
use symphonia::core::{
    audio::SampleBuffer,
    codecs::DecoderOptions,
    errors::Error as SymphoniaError,
    formats::FormatOptions,
    io::{MediaSource, MediaSourceStream},
    meta::MetadataOptions,
    probe::Hint,
};

const TARGET_RATE: u32 = 48_000;
/// 20 ms at 48 kHz.
const FRAME_SAMPLES: usize = 960;
const RESAMPLE_CHUNK: usize = 1024;
const MAX_PACKET: usize = 4000;
const READ_TIMEOUT: Duration = Duration::from_secs(20);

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
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "keine Daten vom Upstream"))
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
        Err(io::Error::new(io::ErrorKind::Unsupported, "Live-Stream"))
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

/// Shared back half: PCM (any rate) -> gain -> 48 kHz -> Opus -> Ogg pages.
struct Pipeline {
    encoder: Encoder,
    writer: OggWriter,
    resampler: Option<FftFixedInOut<f32>>,
    source_rate: u32,
    gain: f32,
    in_ch: [Vec<f32>; 2],
    out_ch: [Vec<f32>; 2],
    pcm: Vec<f32>,
    packet_buf: Vec<u8>,
    granule: u64,
}

impl Pipeline {
    /// Creates the pipeline and sends the two header pages. `None` if nobody is listening anymore.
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
            resampler: None,
            source_rate: 0,
            gain,
            in_ch: [Vec::new(), Vec::new()],
            out_ch: [Vec::new(), Vec::new()],
            pcm: vec![0f32; FRAME_SAMPLES * 2],
            packet_buf: vec![0u8; MAX_PACKET],
            granule: pre_skip as u64,
        }))
    }

    /// Accepts interleaved PCM. `false` = nobody is listening anymore.
    fn push(
        &mut self,
        samples: &[f32],
        channels: usize,
        rate: u32,
        emit: &mut impl FnMut(Bytes) -> bool,
    ) -> Result<bool, String> {
        if self.source_rate == 0 {
            self.source_rate = rate;
            if rate != TARGET_RATE {
                // FFT based: very accurate for fixed ratios like 44.1 -> 48 kHz and much cheaper than sinc interpolation
                self.resampler = Some(
                    FftFixedInOut::<f32>::new(rate as usize, TARGET_RATE as usize, RESAMPLE_CHUNK, 2)
                        .map_err(|e| format!("Resampler: {e}"))?,
                );
            }
        } else if rate != self.source_rate {
            return Err("Sample rate changed".into());
        }

        for frame in samples.chunks_exact(channels) {
            self.in_ch[0].push(frame[0]);
            self.in_ch[1].push(if channels > 1 { frame[1] } else { frame[0] });
        }

        match self.resampler.as_mut() {
            Some(resampler) => {
                while self.in_ch[0].len() >= resampler.input_frames_next() {
                    let n = resampler.input_frames_next();
                    let input = [&self.in_ch[0][..n], &self.in_ch[1][..n]];
                    let out = resampler.process(&input, None).map_err(|e| format!("Resampler: {e}"))?;
                    self.out_ch[0].extend_from_slice(&out[0]);
                    self.out_ch[1].extend_from_slice(&out[1]);
                    self.in_ch[0].drain(..n);
                    self.in_ch[1].drain(..n);
                }
            }
            None => {
                self.out_ch[0].append(&mut self.in_ch[0]);
                self.out_ch[1].append(&mut self.in_ch[1]);
            }
        }

        while self.out_ch[0].len() >= FRAME_SAMPLES {
            for i in 0..FRAME_SAMPLES {
                self.pcm[i * 2] = (self.out_ch[0][i] * self.gain).clamp(-1.0, 1.0);
                self.pcm[i * 2 + 1] = (self.out_ch[1][i] * self.gain).clamp(-1.0, 1.0);
            }
            self.out_ch[0].drain(..FRAME_SAMPLES);
            self.out_ch[1].drain(..FRAME_SAMPLES);

            let len = self
                .encoder
                .encode_float(&self.pcm, &mut self.packet_buf)
                .map_err(|e| format!("Opus-Encoder: {e}"))?;
            self.granule += FRAME_SAMPLES as u64;
            if !emit(self.writer.page(0, self.granule, &self.packet_buf[..len])) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Reads an MP3/AAC/FLAC stream from `rx`, converts it and hands every finished Ogg page to `emit`.
/// `emit` returns `false` if nobody is listening anymore; the conversion then ends.
/// Runs blocking and belongs on its own thread.
pub fn run(rx: flume::Receiver<Bytes>, settings: Settings, mut emit: impl FnMut(Bytes) -> bool) -> Result<(), String> {
    let source = MediaSourceStream::new(Box::new(ChannelReader { rx, current: Bytes::new() }), Default::default());
    let probed = symphonia::default::get_probe()
        .format(&Hint::new(), source, &FormatOptions::default(), &MetadataOptions::default())
        .map_err(|e| format!("Format not recognized: {e}"))?;
    let mut format = probed.format;
    let track = format.default_track().ok_or("kein Audio-Track")?.clone();
    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|e| format!("Codec not supported: {e}"))?;

    let Some(mut pipeline) = Pipeline::new(&settings, 1.0, &mut emit)? else { return Ok(()) };
    let mut sample_buf: Option<SampleBuffer<f32>> = None;

    loop {
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymphoniaError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(SymphoniaError::ResetRequired) => return Err("Format changed".into()),
            Err(e) => return Err(format!("Lesefehler: {e}")),
        };
        if packet.track_id() != track.id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(d) => d,
            // Skip individual broken frames (happens on live streams after connection problems)
            Err(SymphoniaError::DecodeError(_)) => continue,
            Err(e) => return Err(format!("Dekodierfehler: {e}")),
        };

        let spec = *decoded.spec();
        let channels = spec.channels.count();
        if channels == 0 {
            continue;
        }
        let buf = sample_buf.get_or_insert_with(|| SampleBuffer::<f32>::new(decoded.capacity() as u64, spec));
        if (buf.capacity() as u64) < decoded.frames() as u64 * channels as u64 {
            *buf = SampleBuffer::<f32>::new(decoded.capacity() as u64, spec);
        }
        buf.copy_interleaved_ref(decoded);
        if !pipeline.push(buf.samples(), channels, spec.rate, &mut emit)? {
            return Ok(());
        }
    }
}

/// Volume variant: reads an Ogg Opus stream, applies `gain` and encodes again. This way all guilds with the same volume
/// get the same result via passthrough instead of each decoding and encoding on its own.
pub fn run_opus_gain(
    source: impl MediaSource + 'static,
    settings: Settings,
    gain: f32,
    mut emit: impl FnMut(Bytes) -> bool,
) -> Result<(), String> {
    let source = MediaSourceStream::new(Box::new(source), Default::default());
    let probed = symphonia::default::get_probe()
        .format(&Hint::new(), source, &FormatOptions::default(), &MetadataOptions::default())
        .map_err(|e| format!("Format not recognized: {e}"))?;
    let mut format = probed.format;
    let track_id = format.default_track().ok_or("kein Audio-Track")?.id;

    let mut decoder = opus2::Decoder::new(TARGET_RATE, Channels::Stereo).map_err(|e| e.to_string())?;
    let Some(mut pipeline) = Pipeline::new(&settings, gain, &mut emit)? else { return Ok(()) };
    // An Opus packet contains at most 120 ms
    let mut pcm = vec![0f32; 5760 * 2];

    loop {
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymphoniaError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(SymphoniaError::ResetRequired) => return Err("Format changed".into()),
            Err(e) => return Err(format!("Lesefehler: {e}")),
        };
        if packet.track_id() != track_id {
            continue;
        }
        let frames = match decoder.decode_float(packet.buf(), &mut pcm, false) {
            Ok(n) => n,
            Err(_) => continue, // skip broken packet
        };
        if !pipeline.push(&pcm[..frames * 2], 2, TARGET_RATE, &mut emit)? {
            return Ok(());
        }
    }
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
        run(rx, Settings { bitrate: 128_000, complexity: std::env::var("TEST_COMPLEXITY").ok().and_then(|v| v.parse().ok()).unwrap_or(10) }, |_| {
            pages += 1;
            true
        })
        .unwrap();
        let cpu = started.elapsed().as_secs_f64();
        let audio = (pages.saturating_sub(2)) as f64 * 0.02;
        println!("{audio:.1} s Audio in {cpu:.3} s => {:.2}% eines Kerns bei Echtzeit-Betrieb", cpu / audio * 100.0);
    }
}
