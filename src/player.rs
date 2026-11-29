//! Plays one track at a time into the snapserver.
//!
//! A decoder thread per track fills a small buffer; the pacer thread empties it into the
//! sink 20 ms at a time against absolute deadlines on the monotonic clock, because a socket
//! (unlike a sound card) does not pull audio at the playback rate.

use std::collections::VecDeque;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use symphonia::core::audio::SampleBuffer;
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::{SeekMode, SeekTo};
use symphonia::core::io::MediaSourceStream;
use symphonia::core::units::Time;

use crate::sink::Sink;
use crate::tidal::Codec;

pub const RATE: u64 = 44100;
const CHANNELS: usize = 2;
const TICK: Duration = Duration::from_millis(20);
const CHUNK_SAMPLES: usize = (RATE as usize / 50) * CHANNELS;
/// Decoded audio held ahead of playback.
const RING_SAMPLES: usize = RATE as usize * CHANNELS * 4;
/// Audio needed before playback starts or resumes.
const READY_SAMPLES: usize = RATE as usize * CHANNELS / 2;
/// Silence is sent for this long after a track goes away while playing, so that the
/// snapserver does not see the source stop between two tracks.
const LINGER: Duration = Duration::from_secs(3);
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);
const MAX_LAG: Duration = Duration::from_millis(200);

#[derive(Clone, Debug, PartialEq)]
pub enum PlayerCmd {
    Load { seq: u32, url: String, codec: Codec, start_ms: u64 },
    SetPlaying(bool),
    Seek(u64),
    Stop,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum PlayerState {
    Idle,
    Playing,
    Paused,
    Buffering,
}

impl PlayerState {
    pub fn name(self) -> &'static str {
        match self {
            Self::Idle => "IDLE",
            Self::Playing => "PLAYING",
            Self::Paused => "PAUSED",
            Self::Buffering => "BUFFERING",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum PlayerEvent {
    State(PlayerState),
    /// Position in milliseconds.
    Progress(u64),
    Completed,
    Error { skip: bool, description: String },
}

#[derive(Default)]
struct RingState {
    samples: VecDeque<i16>,
    finished: bool,
    error: Option<(bool, String)>,
    cancelled: bool,
    /// The frame the decoder actually started at, once it knows.
    base_frame: Option<u64>,
}

/// Decoded audio between a decoder and the pacer.
#[derive(Default)]
pub struct Ring {
    state: Mutex<RingState>,
    space: Condvar,
}

impl Ring {
    /// Blocks while the buffer is full. False: the track was dropped, stop decoding.
    pub fn push(&self, samples: &[i16]) -> bool {
        let mut state = self.state.lock().unwrap();
        for part in samples.chunks(CHUNK_SAMPLES) {
            while !state.cancelled && state.samples.len() + part.len() > RING_SAMPLES {
                state = self.space.wait(state).unwrap();
            }
            if state.cancelled {
                return false;
            }
            state.samples.extend(part);
        }
        true
    }
    pub fn set_base_frame(&self, frame: u64) {
        self.state.lock().unwrap().base_frame = Some(frame);
    }
    pub fn finish(&self) {
        self.state.lock().unwrap().finished = true;
    }
    pub fn fail(&self, skip: bool, description: String) {
        self.state.lock().unwrap().error = Some((skip, description));
    }
    fn cancel(&self) {
        self.state.lock().unwrap().cancelled = true;
        self.space.notify_all();
    }
    pub fn cancelled(&self) -> bool {
        self.state.lock().unwrap().cancelled
    }
}

/// Starts whatever fills the ring for a track: (url, codec, start in ms, ring).
pub type StartDecoder = Box<dyn Fn(String, Codec, u64, Arc<Ring>) + Send>;

pub fn http_decoder() -> StartDecoder {
    Box::new(|url, codec, start_ms, ring| {
        std::thread::Builder::new()
            .name("decode".into())
            .spawn(move || {
                if let Err((skip, description)) = decode(&url, codec, start_ms, &ring) {
                    ring.fail(skip, description);
                }
            })
            .expect("cannot start a thread");
    })
}

/// Err: (whether the next track is worth trying, what went wrong).
fn decode(url: &str, codec: Codec, start_ms: u64, ring: &Ring) -> Result<(), (bool, String)> {
    let source = crate::source::HttpSource::open(url).map_err(|e| (false, format!("cannot open the stream: {e}")))?;
    decode_source(Box::new(source), codec, start_ms, ring)
}

fn decode_source(
    source: Box<dyn symphonia::core::io::MediaSource>,
    codec: Codec,
    start_ms: u64,
    ring: &Ring,
) -> Result<(), (bool, String)> {
    let fatal = |what: &str, e: &dyn std::fmt::Display| (false, format!("{what}: {e}"));
    let stream = MediaSourceStream::new(source, Default::default());
    let mut hint = symphonia::core::probe::Hint::new();
    hint.with_extension(match codec {
        Codec::Flac => "flac",
        Codec::Aac => "mp4",
    });
    let mut format = symphonia::default::get_probe()
        .format(&hint, stream, &Default::default(), &Default::default())
        .map_err(|e| (true, format!("unrecognised stream: {e}")))?
        .format;
    let track = format.default_track().ok_or((true, "no audio track".to_owned()))?;
    let track_id = track.id;
    let params = track.codec_params.clone();
    let rate = params.sample_rate.unwrap_or(0) as u64;
    let channels = params.channels.map(|c| c.count()).unwrap_or(CHANNELS);
    if rate != RATE || channels != CHANNELS {
        return Err((true, format!("only {RATE} Hz stereo is played; this track is {rate} Hz, {channels} channels")));
    }
    let mut decoder = symphonia::default::get_codecs()
        .make(&params, &Default::default())
        .map_err(|e| (true, format!("no decoder: {e}")))?;

    let mut skip_frames = 0u64;
    let start_frame = start_ms * RATE / 1000;
    if start_ms > 0 {
        let time = Time::from(start_ms as f64 / 1000.0);
        match format.seek(SeekMode::Accurate, SeekTo::Time { time, track_id: Some(track_id) }) {
            // The format lands on a packet boundary at or before the target.
            Ok(to) if params.time_base.is_some_and(|tb| tb.denom as u64 == RATE && tb.numer == 1) => {
                skip_frames = to.required_ts.saturating_sub(to.actual_ts);
            }
            Ok(_) => {}
            Err(e) => return Err(fatal("cannot seek", &e)),
        }
        decoder.reset();
    }
    ring.set_base_frame(start_frame);

    let mut samples: Option<SampleBuffer<i16>> = None;
    loop {
        if ring.cancelled() {
            return Ok(());
        }
        let packet = match format.next_packet() {
            Ok(packet) => packet,
            Err(SymphoniaError::IoError(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(fatal("stream read failed", &e)),
        };
        if packet.track_id() != track_id {
            continue;
        }
        let decoded = match decoder.decode(&packet) {
            Ok(decoded) => decoded,
            Err(SymphoniaError::DecodeError(e)) => {
                tracing::warn!("skipping an undecodable packet: {e}");
                continue;
            }
            Err(e) => return Err(fatal("decoding failed", &e)),
        };
        let spec = *decoded.spec();
        if spec.rate as u64 != RATE || spec.channels.count() != CHANNELS {
            return Err((true, format!("only {RATE} Hz stereo is played; this track decodes to {} Hz", spec.rate)));
        }
        let buffer = samples.get_or_insert_with(|| SampleBuffer::new(decoded.capacity() as u64, spec));
        if buffer.capacity() < decoded.frames() * CHANNELS {
            *buffer = SampleBuffer::new(decoded.capacity() as u64, spec);
        }
        buffer.copy_interleaved_ref(decoded);
        let mut pcm = buffer.samples();
        if skip_frames > 0 {
            let drop = (skip_frames as usize * CHANNELS).min(pcm.len());
            skip_frames -= (drop / CHANNELS) as u64;
            pcm = &pcm[drop..];
        }
        if !ring.push(pcm) {
            return Ok(());
        }
    }
    ring.finish();
    Ok(())
}

struct Current {
    seq: u32,
    url: String,
    codec: Codec,
    ring: Arc<Ring>,
    /// Where this decoder was asked to start, and how much has been played since.
    start_frame: u64,
    played_frames: u64,
    buffering: bool,
}

impl Current {
    fn position_ms(&self) -> u64 {
        let base = self.ring.state.lock().unwrap().base_frame.unwrap_or(self.start_frame);
        (base + self.played_frames) * 1000 / RATE
    }
}

struct Pacer<E: Fn(u32, PlayerEvent)> {
    sink: Sink,
    emit: E,
    start_decoder: StartDecoder,
    playing: bool,
    current: Option<Current>,
    linger_until: Instant,
    deadline: Option<Instant>,
    last_progress: Instant,
}

impl<E: Fn(u32, PlayerEvent)> Pacer<E> {
    fn drop_current(&mut self) {
        if let Some(current) = self.current.take() {
            current.ring.cancel();
            self.linger_until = Instant::now() + LINGER;
        }
    }

    fn start(&mut self, seq: u32, url: String, codec: Codec, start_ms: u64) {
        let ring = Arc::new(Ring::default());
        (self.start_decoder)(url.clone(), codec, start_ms, ring.clone());
        self.current =
            Some(Current { seq, url, codec, ring, start_frame: start_ms * RATE / 1000, played_frames: 0, buffering: true });
        self.report_state();
    }

    fn report_state(&self) {
        if let Some(current) = &self.current {
            let state = match (self.playing, current.buffering) {
                (false, _) => PlayerState::Paused,
                (true, true) => PlayerState::Buffering,
                (true, false) => PlayerState::Playing,
            };
            (self.emit)(current.seq, PlayerEvent::Progress(current.position_ms()));
            (self.emit)(current.seq, PlayerEvent::State(state));
        }
    }

    fn command(&mut self, command: PlayerCmd) {
        match command {
            PlayerCmd::Load { seq, url, codec, start_ms } => {
                self.drop_current();
                self.start(seq, url, codec, start_ms);
            }
            PlayerCmd::SetPlaying(playing) => {
                if self.playing != playing {
                    self.playing = playing;
                    if let Some(current) = &mut self.current {
                        current.buffering = true;
                    }
                    self.report_state();
                }
            }
            PlayerCmd::Seek(ms) => {
                if let Some(old) = self.current.take() {
                    old.ring.cancel();
                    self.start(old.seq, old.url, old.codec, ms);
                }
            }
            PlayerCmd::Stop => self.drop_current(),
        }
    }

    /// Whether the sink should be connected and fed.
    fn audible(&self) -> bool {
        self.playing && (self.current.is_some() || Instant::now() < self.linger_until)
    }

    fn tick(&mut self) {
        let mut chunk = [0i16; CHUNK_SAMPLES];
        let mut ended = None;
        if let Some(current) = &mut self.current {
            let mut ring = current.ring.state.lock().unwrap();
            if let Some((skip, description)) = ring.error.take() {
                ended = Some(PlayerEvent::Error { skip, description });
            } else {
                if current.buffering && (ring.samples.len() >= READY_SAMPLES || ring.finished) {
                    current.buffering = false;
                    (self.emit)(current.seq, PlayerEvent::State(PlayerState::Playing));
                }
                if !current.buffering {
                    let n = ring.samples.len().min(CHUNK_SAMPLES);
                    for (out, sample) in chunk.iter_mut().zip(ring.samples.drain(..n)) {
                        *out = sample;
                    }
                    current.played_frames += (n / CHANNELS) as u64;
                    current.ring.space.notify_all();
                    if n < CHUNK_SAMPLES {
                        if ring.finished {
                            ended = Some(PlayerEvent::Completed);
                        } else {
                            current.buffering = true;
                            (self.emit)(current.seq, PlayerEvent::State(PlayerState::Buffering));
                        }
                    }
                }
            }
            drop(ring);
            if ended.is_some() || (!current.buffering && self.last_progress.elapsed() >= PROGRESS_INTERVAL) {
                self.last_progress = Instant::now();
                (self.emit)(current.seq, PlayerEvent::Progress(current.position_ms()));
            }
        }
        let mut bytes = [0u8; CHUNK_SAMPLES * 2];
        for (out, sample) in bytes.chunks_exact_mut(2).zip(chunk) {
            out.copy_from_slice(&sample.to_le_bytes());
        }
        self.sink.write(&bytes);
        if let Some(event) = ended {
            let seq = self.current.as_ref().unwrap().seq;
            self.drop_current();
            (self.emit)(seq, event);
        }
    }

    fn run(mut self, commands: Receiver<PlayerCmd>) {
        loop {
            if !self.audible() {
                self.sink.close();
                self.deadline = None;
                match commands.recv() {
                    Ok(command) => self.command(command),
                    Err(_) => return,
                }
                continue;
            }
            let deadline = *self.deadline.get_or_insert_with(Instant::now);
            match commands.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(command) => self.command(command),
                Err(RecvTimeoutError::Disconnected) => return,
                Err(RecvTimeoutError::Timeout) => {
                    self.tick();
                    let now = Instant::now();
                    let next = deadline + TICK;
                    // After a stall, start a new schedule instead of sending a burst.
                    self.deadline = Some(if now > next + MAX_LAG { now } else { next });
                }
            }
        }
    }
}

/// Starts the pacer thread. `emit` is called from it with (track sequence number, event).
pub fn spawn(
    sink_address: String,
    start_decoder: StartDecoder,
    emit: impl Fn(u32, PlayerEvent) + Send + 'static,
) -> Sender<PlayerCmd> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("pacer".into())
        .spawn(move || {
            Pacer {
                sink: Sink::new(sink_address),
                emit,
                start_decoder,
                playing: false,
                current: None,
                linger_until: Instant::now(),
                deadline: None,
                last_progress: Instant::now(),
            }
            .run(rx)
        })
        .expect("cannot start a thread");
    tx
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;
    use std::sync::mpsc::channel;

    /// A decoder that produces `seconds` of a counting ramp, so gaps and repeats show.
    fn ramp_decoder(seconds: f64) -> StartDecoder {
        Box::new(move |_, _, start_ms, ring| {
            std::thread::spawn(move || {
                ring.set_base_frame(start_ms * RATE / 1000);
                let frames = (seconds * RATE as f64) as u64;
                let mut pcm = Vec::new();
                for frame in start_ms * RATE / 1000..frames {
                    let value = (frame % 30000) as i16 + 1;
                    pcm.extend([value, value]);
                }
                if ring.push(&pcm) {
                    ring.finish();
                }
            });
        })
    }

    fn load(seq: u32, start_ms: u64) -> PlayerCmd {
        PlayerCmd::Load { seq, url: String::new(), codec: Codec::Flac, start_ms }
    }

    fn read_frames(stream: &mut std::net::TcpStream, frames: usize) -> Vec<i16> {
        let mut bytes = vec![0u8; frames * 4];
        stream.read_exact(&mut bytes).unwrap();
        bytes.chunks_exact(4).map(|f| i16::from_le_bytes([f[0], f[1]])).collect()
    }

    #[test]
    fn plays_a_track_in_order_at_the_playback_rate_and_lingers_after_it() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (events_tx, events) = channel();
        let player = spawn(listener.local_addr().unwrap().to_string(), ramp_decoder(1.5), move |seq, event| {
            events_tx.send((seq, event)).unwrap();
        });
        player.send(PlayerCmd::SetPlaying(true)).unwrap();
        player.send(load(7, 0)).unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        let started = Instant::now();

        // Skip the silence sent while buffering, then expect the ramp without a break.
        let mut frames = read_frames(&mut stream, 4410);
        while frames.iter().all(|&s| s == 0) {
            frames = read_frames(&mut stream, 882);
        }
        let first = frames.iter().position(|&s| s != 0).unwrap();
        let mut expected = frames[first];
        frames.drain(..first);
        let mut seen = 0usize;
        let total = (1.5 * RATE as f64) as usize;
        loop {
            for &sample in &frames {
                assert_eq!(sample, expected, "audio broke at frame {seen}");
                expected = if expected == 30000 { 1 } else { expected + 1 };
                seen += 1;
            }
            if seen >= total - 882 {
                break;
            }
            frames = read_frames(&mut stream, 882.min(total - seen));
        }
        let elapsed = started.elapsed().as_secs_f64();
        assert!((1.2..2.2).contains(&elapsed), "1.5 s of audio took {elapsed:.2} s");

        let seen: Vec<_> = std::iter::from_fn(|| events.recv_timeout(Duration::from_secs(2)).ok())
            .take_while(|(_, e)| *e != PlayerEvent::Completed)
            .collect();
        assert!(seen.iter().all(|(seq, _)| *seq == 7));
        assert!(seen.contains(&(7, PlayerEvent::State(PlayerState::Buffering))));
        assert!(seen.contains(&(7, PlayerEvent::State(PlayerState::Playing))));
        assert!(matches!(seen.last(), Some((_, PlayerEvent::Progress(ms))) if (1400..=1500).contains(ms)), "{seen:?}");

        // Still connected, silent, after the track; gone once the linger is over.
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let after = Instant::now();
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).unwrap();
        let tail = rest.len().saturating_sub(4 * RATE as usize);
        assert!(rest[tail..].iter().all(|&b| b == 0));
        let lingered = after.elapsed().as_secs_f64();
        assert!((2.0..4.0).contains(&lingered), "lingered {lingered:.2} s");
    }

    #[test]
    fn pause_disconnects_and_play_resumes_where_it_stopped() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (events_tx, events) = channel();
        let player = spawn(listener.local_addr().unwrap().to_string(), ramp_decoder(20.0), move |_, event| {
            events_tx.send(event).unwrap();
        });
        player.send(load(1, 0)).unwrap();
        assert_eq!(events.recv().unwrap(), PlayerEvent::Progress(0));
        assert_eq!(events.recv().unwrap(), PlayerEvent::State(PlayerState::Paused));
        listener.set_nonblocking(true).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert!(listener.accept().is_err(), "connected while paused");
        listener.set_nonblocking(false).unwrap();

        player.send(PlayerCmd::SetPlaying(true)).unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        let mut last = 0;
        while last < 8000 {
            last = *read_frames(&mut stream, 882).last().unwrap();
        }
        player.send(PlayerCmd::SetPlaying(false)).unwrap();
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).unwrap();
        if rest.len() >= 4 {
            last = i16::from_le_bytes([rest[rest.len() - 4], rest[rest.len() - 3]]);
        }
        let mut paused_at = 0;
        loop {
            match events.recv().unwrap() {
                PlayerEvent::Progress(ms) => paused_at = ms,
                PlayerEvent::State(PlayerState::Paused) => break,
                _ => {}
            }
        }
        assert_eq!(paused_at, last as u64 * 1000 / RATE);

        player.send(PlayerCmd::SetPlaying(true)).unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        let mut frames = read_frames(&mut stream, 882);
        while frames.iter().all(|&s| s == 0) {
            frames = read_frames(&mut stream, 882);
        }
        assert_eq!(*frames.iter().find(|&&s| s != 0).unwrap(), last + 1, "resumed elsewhere");
    }

    #[test]
    fn seek_restarts_the_decoder_at_the_target() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let player = spawn(listener.local_addr().unwrap().to_string(), ramp_decoder(20.0), |_, _| {});
        player.send(PlayerCmd::SetPlaying(true)).unwrap();
        player.send(load(1, 0)).unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        read_frames(&mut stream, 4410);
        player.send(PlayerCmd::Seek(500)).unwrap();
        // 500 ms is frame 22050, which the ramp numbers 22051.
        loop {
            let sample = read_frames(&mut stream, 1)[0];
            if sample == 22051 {
                break;
            }
            assert!(sample < 22051, "played past the target without landing on it");
        }
    }

    /// Decodes a fixture (a 441 Hz tone, one second) and returns the left channel.
    fn decode_fixture(name: &str, codec: Codec, start_ms: u64) -> Result<Vec<i16>, (bool, String)> {
        let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
        let ring = Ring::default();
        decode_source(Box::new(std::fs::File::open(path).unwrap()), codec, start_ms, &ring)?;
        let state = ring.state.lock().unwrap();
        assert!(state.finished);
        assert_eq!(state.base_frame, Some(start_ms * RATE / 1000));
        Ok(state.samples.iter().copied().step_by(2).collect())
    }

    /// Upward zero crossings: one per cycle of the tone.
    fn cycles(samples: &[i16]) -> usize {
        samples.windows(2).filter(|w| w[0] < 0 && w[1] >= 0).count()
    }

    #[test]
    fn decodes_flac_exactly() {
        let left = decode_fixture("tone.flac", Codec::Flac, 0).unwrap();
        assert_eq!(left.len(), RATE as usize);
        assert!((440..=442).contains(&cycles(&left)), "{} cycles", cycles(&left));
        assert!(left.iter().any(|s| s.unsigned_abs() > 1000), "silent");

        // 441 Hz at 44100 Hz repeats every 100 frames, so a seek lands on the same wave.
        let seeked = decode_fixture("tone.flac", Codec::Flac, 500).unwrap();
        assert_eq!(seeked.len(), RATE as usize / 2);
        assert_eq!(seeked[..1000], left[22050..23050]);
    }

    #[test]
    fn decodes_aac_lc_from_mp4() {
        let left = decode_fixture("tone.m4a", Codec::Aac, 0).unwrap();
        // The encoder pads the start and end by a few frames of 1024 samples.
        let frames = left.len() as i64;
        assert!((frames - RATE as i64).abs() <= 4096, "{frames} frames");
        let cycles = cycles(&left[4096..40000]);
        let expected = (40000 - 4096) * 441 / RATE as usize;
        assert!(cycles.abs_diff(expected) <= 2, "{cycles} cycles, expected {expected}: wrong pitch or rate");
        assert!(left[4096..40000].iter().any(|s| s.unsigned_abs() > 1000), "silent");

        let seeked = decode_fixture("tone.m4a", Codec::Aac, 500).unwrap();
        assert!((seeked.len() as i64 - frames / 2).abs() <= 4096, "{} frames after seeking to the middle", seeked.len());
    }

    #[test]
    fn refuses_other_sample_rates_and_asks_to_skip() {
        let (skip, description) = decode_fixture("tone48k.flac", Codec::Flac, 0).unwrap_err();
        assert!(skip);
        assert!(description.contains("48000"), "{description}");
    }

    #[test]
    fn a_decoder_error_is_reported_with_its_track() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (events_tx, events) = channel();
        let failing: StartDecoder = Box::new(|_, _, _, ring| ring.fail(true, "not stereo".into()));
        let player = spawn(listener.local_addr().unwrap().to_string(), failing, move |seq, event| {
            events_tx.send((seq, event)).unwrap();
        });
        player.send(PlayerCmd::SetPlaying(true)).unwrap();
        player.send(load(3, 0)).unwrap();
        let error = std::iter::from_fn(|| events.recv_timeout(Duration::from_secs(2)).ok())
            .find(|(_, e)| matches!(e, PlayerEvent::Error { .. }));
        assert_eq!(error, Some((3, PlayerEvent::Error { skip: true, description: "not stereo".into() })));
    }
}
