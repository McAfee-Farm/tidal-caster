//! The receiver's state: who is connected, the session, the queue and what is playing.
//!
//! Everything here runs on one task. `handle` takes one event and returns what should
//! happen because of it; nothing in this file touches a socket, the network or the audio,
//! which is what lets the tests drive it with recorded conversations.
//!
//! The behaviour follows tidal-connect-ng, which the TIDAL app is known to work with.

use std::collections::{HashMap, VecDeque};

use serde_json::{Value, json};

use crate::player::{PlayerCmd, PlayerEvent, PlayerState};
use crate::queue::{Item, Repeat, Report, Window};
use crate::tidal::{HttpRequest, ResolveError, ServerInfo, Track};

pub type Sock = u32;

pub enum Event {
    Open(Sock),
    Packet(Sock, Value),
    Closed(Sock),
    QueueHttp { id: u32, status: u16, body: String },
    Resolved { seq: u32, result: Result<Track, ResolveError> },
    Player { seq: u32, event: PlayerEvent },
    /// A command from this side (MQTT), not from the app.
    Local(LocalCommand),
}

/// What can be asked of the receiver other than by the app. The receiver acts on it as
/// if the app had asked, and tells the app what has changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalCommand {
    Play,
    Pause,
    Stop,
    Next,
    Previous,
}

/// What is playing, for showing elsewhere (MQTT).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct NowPlaying {
    /// "idle", "playing", "paused" or "buffering".
    pub state: &'static str,
    pub title: String,
    pub artists: Vec<String>,
    pub album: String,
    /// URL of the album art, the largest there is.
    pub image: String,
    pub duration_ms: u64,
    pub position_ms: u64,
    /// Whether an app has a session.
    pub casting: bool,
}

impl NowPlaying {
    /// Equal but for the position, which changes all the time while playing.
    fn same_apart_from_position(&self, other: &Self) -> bool {
        Self { position_ms: 0, ..self.clone() } == Self { position_ms: 0, ..other.clone() }
    }
}

#[derive(Debug, PartialEq)]
pub enum Action {
    Send(Sock, Value),
    Close(Sock),
    QueueHttp { id: u32, request: HttpRequest },
    Resolve { seq: u32, server: ServerInfo, media_id: String },
    Player(PlayerCmd),
    /// What is playing has changed (other than the position alone).
    NowPlaying(NowPlaying),
}

// Result codes of notifyRequestResult.
const OK: i32 = 0;
const NO_MORE_ITEMS: i32 = 1001;
const ILLEGAL_STATE: i32 = 1002;
const SUPERSEDED: i32 = 1003;
const CANCELLED: i32 = 1004;
const ILLEGAL_REPORT: i32 = 1099;
// Error codes of notifySessionError.
const NO_SESSION: i32 = 1101;
const INVALID_SESSION_ID: i32 = 1102;

const MAX_WINDOW: u32 = 20;
const MAX_DELETE_RETRIES: u32 = 3;
/// Commands a socket may send, and be sent, before it has a session.
const UNGATED: [&str; 4] = ["startSession", "resumeSession", "endSession", "notifySessionError"];

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or("")
}

fn integer(v: &Value, key: &str) -> i64 {
    v[key].as_i64().or_else(|| v[key].as_f64().map(|f| f as i64)).unwrap_or(0)
}

/// Who asked for something, to answer with notifyRequestResult.
#[derive(Clone, Debug)]
struct Request {
    sock: Sock,
    id: Value,
}

struct Session {
    id: String,
    credential: String,
    sockets: Vec<Sock>,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Playback {
    Idle,
    /// Looking the track up at TIDAL.
    Preparing,
    Started,
    Completed,
    Stopped,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Wanted {
    None,
    Play,
    Pause,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum QueueState {
    Idle,
    Loading,
    Loaded,
    /// Playing from one window while the next loads.
    Moving,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Loader {
    Idle,
    Loading,
    SetRepeat,
    SetShuffle,
}

#[derive(Clone, Debug)]
enum Pending {
    Navigate { forward: bool, request: Option<Request> },
    Ended { seq: u32 },
}

enum Change {
    Shuffle(bool),
    Repeat(Repeat),
}

struct QueueServer {
    url: String,
    headers: Vec<(String, String)>,
}

impl QueueServer {
    fn from_json(j: &Value) -> Self {
        let auth = &j["authInfo"];
        let mut headers = Vec::new();
        let token = text(&auth["oauthServerInfo"]["authInfo"]["oauthParameters"], "accessToken");
        if !text(auth, "headerAuth").is_empty() {
            headers.push(("Authorization".to_owned(), text(auth, "headerAuth").to_owned()));
        } else if !token.is_empty() {
            headers.push(("Authorization".to_owned(), format!("Bearer {token}")));
        }
        for field in j["httpHeaderFields"].as_array().into_iter().flatten().filter_map(Value::as_str) {
            if let Some((name, value)) = field.split_once(':') {
                headers.push((name.trim().to_owned(), value.trim().to_owned()));
            }
        }
        Self { url: text(j, "serverUrl").to_owned(), headers }
    }
}

pub struct Control {
    out: Vec<Action>,
    /// Every open socket and whether it is still gated (has no session yet).
    sockets: Vec<(Sock, bool)>,
    session: Option<Session>,
    volume: (f64, bool),

    playback: Playback,
    wanted: Wanted,
    /// The sequence number of the track being played; 0 when none. Answers about any
    /// other number are about a track that has been replaced.
    playing_seq: u32,
    media: Value,
    pending_seek: u64,
    progress: u64,
    duration: u64,
    player_state: PlayerState,
    content_server: Option<ServerInfo>,

    queue: QueueState,
    queue_seq: u32,
    active: Option<Window>,
    loading: Option<Window>,
    load_request: Option<Request>,
    load_sock: Sock,
    pending: VecDeque<Pending>,
    reload_on_server_info: bool,
    token_expired: bool,
    delete_requested: bool,
    queue_server: Option<QueueServer>,
    loader: Loader,
    loader_task: u32,
    next_http_id: u32,
    deletes: HashMap<u32, (String, String, u32)>,
    /// The last `Action::NowPlaying` handed out.
    now_playing: NowPlaying,
}

impl Control {
    pub fn new() -> Self {
        let mut control = Self {
            out: Vec::new(),
            sockets: Vec::new(),
            session: None,
            volume: (0.2, false),
            playback: Playback::Idle,
            wanted: Wanted::None,
            playing_seq: 0,
            media: Value::Null,
            pending_seek: 0,
            progress: 0,
            duration: 0,
            player_state: PlayerState::Idle,
            content_server: None,
            queue: QueueState::Idle,
            queue_seq: 0,
            active: None,
            loading: None,
            load_request: None,
            load_sock: 0,
            pending: VecDeque::new(),
            reload_on_server_info: false,
            token_expired: false,
            delete_requested: false,
            queue_server: None,
            loader: Loader::Idle,
            loader_task: 0,
            next_http_id: 0,
            deletes: HashMap::new(),
            now_playing: NowPlaying::default(),
        };
        control.now_playing = control.current_now_playing();
        control
    }

    pub fn handle(&mut self, event: Event) -> Vec<Action> {
        match event {
            Event::Open(sock) => self.sockets.push((sock, true)),
            Event::Packet(sock, packet) => self.packet(sock, &packet),
            Event::Closed(sock) => {
                self.sockets.retain(|(s, _)| *s != sock);
                // The session outlives its sockets: the phone may come back and resume.
                if let Some(session) = &mut self.session {
                    session.sockets.retain(|s| *s != sock);
                }
            }
            Event::QueueHttp { id, status, body } => self.queue_response(id, status, &body),
            Event::Resolved { seq, result } => self.resolved(seq, result),
            Event::Player { seq, event } => self.player_event(seq, event),
            Event::Local(command) => self.local(command),
        }
        let now = self.current_now_playing();
        if !now.same_apart_from_position(&self.now_playing) {
            self.now_playing = now.clone();
            self.out.push(Action::NowPlaying(now));
        }
        std::mem::take(&mut self.out)
    }

    fn local(&mut self, command: LocalCommand) {
        if self.session.is_none() || self.queue == QueueState::Idle {
            return tracing::debug!(?command, "ignored: nothing is being cast");
        }
        tracing::info!(?command, "local command");
        match command {
            LocalCommand::Play => self.play(&None),
            LocalCommand::Pause => self.pause(&None),
            LocalCommand::Stop => {
                // Paused first: a stop on its own leaves the wish to play standing, and
                // the state would read as buffering with nothing to buffer.
                self.pause(&None);
                self.stop(&None);
            }
            LocalCommand::Next => self.navigate(None, true),
            LocalCommand::Previous => self.navigate(None, false),
        }
    }

    fn current_now_playing(&self) -> NowPlaying {
        let state = self.player_status();
        let metadata = &self.media["metadata"];
        let images = &metadata["images"];
        let image = ["high", "medium", "low"].iter().map(|size| text(&images[*size], "url")).find(|url| !url.is_empty());
        let idle = state == PlayerState::Idle;
        NowPlaying {
            state: match state {
                PlayerState::Idle => "idle",
                PlayerState::Playing => "playing",
                PlayerState::Paused => "paused",
                PlayerState::Buffering => "buffering",
            },
            title: text(metadata, "title").to_owned(),
            artists: metadata["artists"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from).collect(),
            album: text(metadata, "albumTitle").to_owned(),
            image: image.unwrap_or("").to_owned(),
            duration_ms: if idle { 0 } else { self.duration },
            position_ms: if idle { 0 } else { self.progress },
            casting: self.session.is_some(),
        }
    }

    // --- Sending ---------------------------------------------------------------------

    fn may_receive(gated: bool, packet: &Value) -> bool {
        !gated || UNGATED.contains(&text(packet, "command"))
    }

    fn unicast(&mut self, sock: Sock, packet: Value) {
        if self.sockets.iter().any(|(s, gated)| *s == sock && Self::may_receive(*gated, &packet)) {
            self.out.push(Action::Send(sock, packet));
        }
    }

    fn multicast(&mut self, packet: Value) {
        for (sock, gated) in &self.sockets {
            if Self::may_receive(*gated, &packet) {
                self.out.push(Action::Send(*sock, packet.clone()));
            }
        }
    }

    fn result(&mut self, request: &Option<Request>, code: i32) {
        if let Some(Request { sock, id }) = request {
            if id.is_number() {
                self.unicast(*sock, json!({"command": "notifyRequestResult", "requestId": id, "resultCode": code}));
            }
        }
    }

    // --- Incoming commands -------------------------------------------------------------

    fn packet(&mut self, sock: Sock, packet: &Value) {
        let command = text(packet, "command");
        match self.sockets.iter().find(|(s, _)| *s == sock) {
            None => return,
            Some((_, true)) if !UNGATED.contains(&command) => {
                tracing::info!(sock, command, "ignored: the socket has no session");
                return;
            }
            _ => {}
        }
        tracing::debug!(sock, command, "received");
        let request = Some(Request { sock, id: packet["requestId"].clone() });
        match command {
            "startSession" => self.start_session(sock, packet),
            "resumeSession" => self.resume_session(sock, packet),
            "endSession" => self.end_session(sock, packet),
            "play" => self.play(&request),
            "pause" => self.pause(&request),
            "stop" => self.stop(&request),
            "seek" => self.seek(&request, packet),
            "next" => self.navigate(request, true),
            "previous" => self.navigate(request, false),
            "loadCloudQueue" => self.load_queue(request, packet),
            "updateServerInfo" => self.update_server_info(&request, packet),
            "selectQueueItem" => self.select_item(request, packet),
            "setRepeatMode" => {
                let mode = Repeat::from_name(text(packet, "repeatMode"));
                self.change_order(request, Change::Repeat(mode));
            }
            "setShuffle" => {
                let shuffle = packet["shuffle"].as_bool().unwrap_or(false);
                self.change_order(request, Change::Shuffle(shuffle));
            }
            "refreshQueue" => self.refresh_queue(request),
            "setVolume" | "setMute" => {
                // Not applied to anything: room volume belongs to Snapcast.
                if command == "setVolume" {
                    self.volume.0 = packet["level"].as_f64().unwrap_or(self.volume.0);
                    self.volume.1 &= self.volume.0 <= 0.0;
                } else {
                    self.volume.1 = packet["mute"].as_bool().unwrap_or(false);
                }
                self.notify_device_status();
                self.result(&request, OK);
            }
            "loadLocalQueue" | "respondQueueItems" => {
                // A queue kept on the phone. The app has only ever been seen to use cloud
                // queues; if this shows up in a log, it needs implementing.
                tracing::warn!(command, "local queues are not supported");
                self.result(&request, ILLEGAL_STATE);
            }
            "loadMedia" => {}
            other => tracing::warn!(command = other, "unknown command"),
        }
    }

    // --- Session ------------------------------------------------------------------------

    fn new_session(&mut self, sock: Sock, credential: &str) {
        let id = rand::random::<u32>().to_string();
        self.session = Some(Session { id, credential: credential.to_owned(), sockets: vec![sock] });
    }

    fn admit(&mut self, sock: Sock) {
        for (s, gated) in &mut self.sockets {
            if *s == sock {
                *gated = false;
            }
        }
        if let Some(session) = &mut self.session {
            if !session.sockets.contains(&sock) {
                session.sockets.push(sock);
            }
        }
    }

    fn session_id(&self) -> String {
        self.session.as_ref().map(|s| s.id.clone()).unwrap_or_default()
    }

    fn notify_started(&mut self, sock: Sock, joined: bool) {
        self.admit(sock);
        let packet = json!({"command": "notifySessionStarted", "sessionId": self.session_id(), "joined": joined});
        self.unicast(sock, packet);
    }

    fn notify_ended_and_close(&mut self, sock: Sock, suspended: bool) {
        let packet = json!({"command": "notifySessionEnded", "sessionId": self.session_id(), "suspended": suspended});
        self.unicast(sock, packet);
        // Nothing more for it while the close is on its way.
        for (s, gated) in &mut self.sockets {
            if *s == sock {
                *gated = true;
            }
        }
        self.out.push(Action::Close(sock));
    }

    fn session_error(&mut self, sock: Sock, command: &str, code: i32) {
        self.unicast(sock, json!({"command": "notifySessionError", "requestedCommand": command, "errorCode": code}));
        self.out.push(Action::Close(sock));
    }

    fn notify_device_status(&mut self) {
        let (level, mute) = self.volume;
        self.multicast(json!({"command": "notifyDeviceStatusChanged",
            "volume": {"level": if mute { 0.0 } else { level }, "mute": mute}}));
    }

    /// Tells a socket that has just joined what is going on.
    fn notify_everything(&mut self) {
        let window = match self.queue {
            QueueState::Idle => None,
            QueueState::Loading => self.loading.as_ref(),
            _ => self.active.as_ref(),
        };
        if let Some(info) = window.map(Window::info) {
            self.multicast(json!({"command": "notifyQueueChanged", "queueInfo": info}));
            self.notify_media_changed();
            self.notify_status();
        }
        self.notify_device_status();
    }

    fn start_session(&mut self, sock: Sock, packet: &Value) {
        let credential = text(packet, "sessionCredential");
        tracing::info!(sock, app = text(packet, "appName"), "startSession");
        match &self.session {
            None => {
                self.new_session(sock, credential);
                self.notify_started(sock, false);
                self.notify_device_status();
            }
            Some(session) if session.credential == credential => {
                self.notify_started(sock, true);
                self.notify_everything();
            }
            Some(session) => {
                // Another account or phone takes over.
                let old = session.sockets.clone();
                self.purge_queue();
                for s in old {
                    self.notify_ended_and_close(s, false);
                }
                self.new_session(sock, credential);
                self.notify_started(sock, false);
            }
        }
    }

    fn resume_session(&mut self, sock: Sock, packet: &Value) {
        let id = text(packet, "sessionId");
        tracing::info!(sock, "resumeSession");
        match &self.session {
            None => self.session_error(sock, "resumeSession", NO_SESSION),
            Some(session) if session.id == id => {
                self.admit(sock);
                self.unicast(sock, json!({"command": "notifySessionResumed", "sessionId": id}));
                self.notify_everything();
            }
            Some(_) => self.session_error(sock, "resumeSession", INVALID_SESSION_ID),
        }
    }

    fn end_session(&mut self, sock: Sock, packet: &Value) {
        let stop_casting = packet["stopCasting"].as_bool().unwrap_or(false);
        tracing::info!(sock, stop_casting, "endSession");
        match &mut self.session {
            None => self.session_error(sock, "endSession", NO_SESSION),
            Some(session) if session.id != text(packet, "sessionId") => {
                self.session_error(sock, "endSession", INVALID_SESSION_ID)
            }
            Some(session) if stop_casting => {
                let all = session.sockets.clone();
                self.purge_queue();
                for s in all {
                    self.notify_ended_and_close(s, false);
                }
                self.session = None;
            }
            Some(session) => {
                // The phone leaves; the music goes on.
                session.sockets.retain(|s| *s != sock);
                self.notify_ended_and_close(sock, true);
            }
        }
    }

    // --- Playback -----------------------------------------------------------------------

    /// The state the app is told about, and that `NowPlaying` carries.
    fn player_status(&self) -> PlayerState {
        match self.playback {
            Playback::Idle => PlayerState::Idle,
            Playback::Started => self.player_state,
            Playback::Completed => PlayerState::Paused,
            Playback::Preparing | Playback::Stopped if self.wanted == Wanted::Play => PlayerState::Buffering,
            Playback::Preparing | Playback::Stopped => PlayerState::Paused,
        }
    }

    fn notify_status(&mut self) {
        let status = self.player_status();
        let state = status.name();
        let (progress, duration) = if status == PlayerState::Idle { (0, 0) } else { (self.progress, self.duration) };
        self.multicast(json!({"command": "notifyPlayerStatusChanged", "playerState": state,
            "progress": progress, "duration": duration}));
    }

    fn notify_media_changed(&mut self) {
        if !self.media.is_null() {
            self.multicast(json!({"command": "notifyMediaChanged", "mediaInfo": self.media}));
        }
    }

    fn notify_playback_error(&mut self) {
        self.multicast(json!({"command": "notifyPlaybackError", "errorCode": 1301}));
    }

    fn set_wanted(&mut self, request: &Option<Request>, wanted: Wanted) {
        if self.playback == Playback::Idle {
            return self.result(request, ILLEGAL_STATE);
        }
        if self.wanted != wanted {
            self.wanted = wanted;
            self.out.push(Action::Player(PlayerCmd::SetPlaying(wanted == Wanted::Play)));
            // When a track is loaded the player reports the change itself.
            if self.playback != Playback::Started {
                self.notify_status();
            }
        }
        self.result(request, OK);
    }

    fn play(&mut self, request: &Option<Request>) {
        self.set_wanted(request, Wanted::Play);
    }

    fn pause(&mut self, request: &Option<Request>) {
        self.set_wanted(request, Wanted::Pause);
    }

    fn stop(&mut self, request: &Option<Request>) {
        if self.playback == Playback::Idle {
            return self.result(request, ILLEGAL_STATE);
        }
        if self.playback != Playback::Stopped {
            self.playing_seq = 0;
            self.playback = Playback::Stopped;
            self.out.push(Action::Player(PlayerCmd::Stop));
            self.notify_status();
            self.media = Value::Null;
            self.pending_seek = 0;
        }
        self.result(request, OK);
    }

    fn seek(&mut self, request: &Option<Request>, packet: &Value) {
        let position = integer(packet, "position").max(0) as u64;
        match self.playback {
            Playback::Started | Playback::Completed => self.out.push(Action::Player(PlayerCmd::Seek(position))),
            Playback::Preparing => self.pending_seek = position,
            _ => return self.result(request, ILLEGAL_STATE),
        }
        // Stored at once, so that a status sent before the player reports again does not
        // move the app's bar back.
        self.progress = position;
        self.result(request, OK);
    }

    fn reset_playback(&mut self) {
        if self.playback == Playback::Idle {
            return;
        }
        self.playback = Playback::Idle;
        self.wanted = Wanted::None;
        self.playing_seq = 0;
        self.out.push(Action::Player(PlayerCmd::Stop));
        self.out.push(Action::Player(PlayerCmd::SetPlaying(false)));
        self.media = Value::Null;
        self.pending_seek = 0;
        self.player_state = PlayerState::Idle;
        self.progress = 0;
        self.duration = 0;
        self.content_server = None;
        self.notify_status();
    }

    fn set_media(&mut self, seq: u32, media: Value, position: u64) {
        self.playing_seq = seq;
        if matches!(self.playback, Playback::Preparing | Playback::Started) {
            self.out.push(Action::Player(PlayerCmd::Stop));
        }
        let (Some(server), Some(media_id), true) =
            (self.content_server.clone(), media["mediaId"].as_str(), media["metadata"].is_object())
        else {
            return self.notify_playback_error();
        };
        let media_id = media_id.to_owned();
        self.pending_seek = position;
        self.progress = position;
        self.duration = integer(&media["metadata"], "duration").max(0) as u64;
        self.media = media;
        self.notify_media_changed();
        self.playback = Playback::Preparing;
        if self.wanted == Wanted::None {
            self.wanted = Wanted::Pause;
        }
        self.notify_status();
        self.out.push(Action::Resolve { seq, server, media_id });
    }

    fn resolved(&mut self, seq: u32, result: Result<Track, ResolveError>) {
        if self.playback != Playback::Preparing || seq != self.playing_seq {
            return tracing::debug!(seq, "answer about a track that has been replaced");
        }
        match result {
            Ok(track) => {
                self.playback = Playback::Started;
                self.player_state = if self.wanted == Wanted::Play { PlayerState::Buffering } else { PlayerState::Paused };
                self.media["customData"] = Value::String(track.custom_data);
                self.notify_media_changed();
                let start_ms = std::mem::take(&mut self.pending_seek);
                self.out.push(Action::Player(PlayerCmd::Load { seq, url: track.url, codec: track.codec, start_ms }));
            }
            Err(error) if error.skip => {
                tracing::warn!(reason = %error.body, "track skipped");
                self.navigate(None, true);
            }
            Err(error) => {
                self.stop(&None);
                let mut details = json!({"subCode": error.status});
                if !error.body.is_empty() {
                    details["description"] = Value::String(error.body);
                }
                self.multicast(json!({"command": "notifyContentServerError", "errorCode": 1012, "details": details}));
                // The app answers with updateServerInfo, and the track is tried again.
                self.token_expired = true;
            }
        }
    }

    fn player_event(&mut self, seq: u32, event: PlayerEvent) {
        if self.playback != Playback::Started || seq != self.playing_seq {
            return;
        }
        match event {
            PlayerEvent::State(state) => {
                self.player_state = state;
                self.notify_status();
            }
            PlayerEvent::Progress(position) => {
                self.progress = position;
                if self.player_state == PlayerState::Playing {
                    self.notify_status();
                }
            }
            PlayerEvent::Completed => {
                self.playing_seq = 0;
                self.playback = Playback::Completed;
                self.notify_status();
                self.media_ended(seq);
            }
            PlayerEvent::Error { skip: true, description } => {
                tracing::warn!(reason = %description, "track skipped");
                self.navigate(None, true);
            }
            PlayerEvent::Error { description, .. } => {
                tracing::error!("playback failed: {description}");
                self.stop(&None);
                self.notify_playback_error();
            }
        }
    }

    // --- Queue ----------------------------------------------------------------------------

    fn send_queue_request(&mut self, mut request: HttpRequest) -> u32 {
        self.next_http_id += 1;
        if let Some(server) = &self.queue_server {
            request.url = format!("{}/{}", server.url, request.url);
            request.headers.splice(0..0, server.headers.iter().cloned());
        }
        self.out.push(Action::QueueHttp { id: self.next_http_id, request });
        self.next_http_id
    }

    fn window_request(window: &Window) -> HttpRequest {
        HttpRequest {
            method: "GET",
            url: format!("{}/window", window.queue_id),
            query: vec![
                ("itemid".to_owned(), window.current.item_id.clone()),
                ("beforesize".to_owned(), window.max_before.to_string()),
                ("aftersize".to_owned(), window.max_after.to_string()),
            ],
            ..Default::default()
        }
    }

    fn cancel_loader(&mut self) {
        self.loader = Loader::Idle;
        self.loader_task = 0;
    }

    /// Fetches the items of `self.loading`, after telling the queue server about a change
    /// of order when there is one.
    fn load_window(&mut self, change: Option<Change>) {
        self.cancel_loader();
        let Some(window) = &self.loading else { return };
        if self.queue_server.is_none() {
            return tracing::error!("no queue server to load the queue from");
        }
        let json_header = vec![("Content-Type".to_owned(), "application/json".to_owned())];
        let (state, request) = match change {
            None => (Loader::Loading, Self::window_request(window)),
            Some(Change::Repeat(mode)) => (
                Loader::SetRepeat,
                HttpRequest {
                    method: "PUT",
                    url: format!("{}/repeatmode", window.queue_id),
                    headers: json_header,
                    body: Some(json!({"repeat_mode": mode.name().to_lowercase()}).to_string()),
                    ..Default::default()
                },
            ),
            Some(Change::Shuffle(shuffle)) => (
                Loader::SetShuffle,
                HttpRequest {
                    method: "PUT",
                    url: format!("{}/shuffle", window.queue_id),
                    headers: json_header,
                    body: Some(json!({"shuffle": shuffle}).to_string()),
                    ..Default::default()
                },
            ),
        };
        self.loader = state;
        self.loader_task = self.send_queue_request(request);
    }

    /// Removes a played one-shot ("active") item from the queue at the server.
    fn delete_item(&mut self, queue_id: String, item_id: String, retry: u32) {
        let id = self.send_queue_request(HttpRequest {
            method: "DELETE",
            url: format!("{queue_id}/items/before"),
            query: vec![("itemid".to_owned(), item_id.clone()), ("onlyactives".to_owned(), "true".to_owned())],
            headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
            ..Default::default()
        });
        self.deletes.insert(id, (queue_id, item_id, retry));
    }

    fn notify_items_changed(&mut self, reason: &str) {
        let window = if reason == "ITEM_DELETED" { self.active.as_ref().or(self.loading.as_ref()) } else { self.loading.as_ref() };
        if let Some(info) = window.map(Window::info) {
            self.multicast(json!({"command": "notifyQueueItemsChanged", "reason": reason, "queueInfo": info}));
        }
    }

    fn queue_response(&mut self, id: u32, status: u16, body: &str) {
        let success = status == 200 || status == 204;
        if let Some((queue_id, item_id, retry)) = self.deletes.remove(&id) {
            if success {
                if self.deletes.is_empty() {
                    self.notify_items_changed("ITEM_DELETED");
                }
            } else if retry < MAX_DELETE_RETRIES {
                tracing::warn!(status, "removing a played item from the queue failed, trying again");
                self.delete_item(queue_id, item_id, retry + 1);
            }
            return;
        }
        if id != self.loader_task {
            return tracing::debug!(id, "answer to a queue request that has been replaced");
        }
        if !success {
            self.cancel_loader();
            return self.load_error(status, body);
        }
        match self.loader {
            Loader::SetRepeat | Loader::SetShuffle => {
                let reason = if self.loader == Loader::SetRepeat { "REPEAT_MODE_CHANGED" } else { "SHUFFLE_CHANGED" };
                if let Some(window) = &mut self.loading {
                    window.items_changed = true;
                }
                self.load_window(None);
                self.notify_items_changed(reason);
            }
            Loader::Loading => {
                self.cancel_loader();
                let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                let (Some(items), Some(window)) = (parsed["items"].as_array(), &mut self.loading) else {
                    tracing::error!("the queue server's answer holds no items");
                    return self.load_error(status, body);
                };
                let items = items.iter().map(Item::from_cloud).collect();
                let head = parsed["includes_head"].as_bool().unwrap_or(false);
                let tail = parsed["includes_tail"].as_bool().unwrap_or(false);
                window.store(items, head, tail);
                self.window_loaded();
            }
            Loader::Idle => {}
        }
    }

    fn load_error(&mut self, status: u16, body: &str) {
        let refresh_token = status == 401;
        let sock = self.load_sock;
        if refresh_token {
            // The app answers with updateServerInfo, and the load is tried again.
            self.reload_on_server_info = true;
        } else {
            // tidal-connect-ng does this for 400, 404 and 500 and otherwise waits for ever.
            tracing::error!(status, "the queue could not be loaded");
            self.clear_queue();
            self.queue = QueueState::Idle;
        }
        let packet = if status == 0 {
            json!({"command": "notifyQueueServerError", "errorCode": 1011})
        } else {
            json!({"command": "notifyQueueServerError", "errorCode": 1012,
                "details": {"subCode": status, "description": body}})
        };
        if refresh_token { self.unicast(sock, packet) } else { self.multicast(packet) }
    }

    fn window_loaded(&mut self) {
        if self.loading.is_none() || !matches!(self.queue, QueueState::Loading | QueueState::Moving) {
            return;
        }
        self.active = self.loading.take();
        if self.queue == QueueState::Loading {
            let request = self.load_request.take();
            self.result(&request, OK);
        }
        self.queue = QueueState::Loaded;
        self.handle_pending();
    }

    fn cancel_pending(&mut self) {
        for pending in std::mem::take(&mut self.pending) {
            if let Pending::Navigate { request, .. } = pending {
                self.result(&request, ILLEGAL_STATE);
            }
        }
    }

    fn clear_queue(&mut self) {
        self.reset_playback();
        self.cancel_loader();
        self.queue_server = None;
        if self.loading.is_some() {
            let request = self.load_request.take();
            self.result(&request, SUPERSEDED);
        }
        self.load_request = None;
        self.cancel_pending();
        self.active = None;
        self.loading = None;
        self.reload_on_server_info = false;
        self.token_expired = false;
        self.delete_requested = false;
    }

    fn purge_queue(&mut self) {
        self.clear_queue();
        self.queue = QueueState::Idle;
    }

    fn play_item(&mut self, media: Value, position: u64) {
        self.queue_seq += 1;
        if std::mem::take(&mut self.delete_requested) {
            if let Some(queue_id) = self.active.as_ref().or(self.loading.as_ref()).map(|w| w.queue_id.clone()) {
                self.delete_item(queue_id, text(&media, "itemId").to_owned(), 0);
            }
        }
        self.set_media(self.queue_seq, media, position);
    }

    fn save_load_request(&mut self, request: Option<Request>) {
        self.load_sock = request.as_ref().map_or(0, |r| r.sock);
        self.load_request = request;
    }

    fn load_queue(&mut self, request: Option<Request>, packet: &Value) {
        self.queue = QueueState::Loading;
        self.queue_seq += 1;
        self.reset_playback();
        self.cancel_loader();
        self.queue_server = None;
        let previous = self.load_request.take();
        self.result(&previous, CANCELLED);
        self.cancel_pending();
        self.active = None;
        self.loading = None;
        self.reload_on_server_info = false;
        self.token_expired = false;
        self.delete_requested = false;

        if !packet["contentServerInfo"].is_null() {
            self.content_server = Some(ServerInfo::from_json(&packet["contentServerInfo"]));
        }
        let current = &packet["currentMediaInfo"];
        self.play_item(current.clone(), integer(packet, "position").max(0) as u64);
        if packet["autoplay"].as_bool().unwrap_or(false) {
            self.play(&None);
        }
        self.save_load_request(request);

        let info = &packet["queueInfo"];
        let size = |key: &str| info[key].as_i64().map_or(MAX_WINDOW, |n| (n.max(0) as u32).min(MAX_WINDOW));
        let window = Window::new(
            text(info, "queueId").to_owned(),
            Repeat::from_name(text(info, "repeatMode")),
            info["shuffled"].as_bool().unwrap_or(false),
            size("maxBeforeSize"),
            size("maxAfterSize"),
            Item::from_app(current),
        );
        tracing::info!(repeat = window.repeat.name(), shuffled = window.shuffled, "queue loaded by the app");
        self.multicast(json!({"command": "notifyQueueChanged", "queueInfo": window.info()}));
        self.loading = Some(window);
        self.notify_items_changed("REPEAT_MODE_CHANGED");
        self.notify_items_changed("SHUFFLE_CHANGED");
        if !packet["queueServerInfo"].is_null() {
            self.queue_server = Some(QueueServer::from_json(&packet["queueServerInfo"]));
        }
        self.load_window(None);
    }

    /// Loads the window around the current item while playing on from the active one.
    fn start_moving(&mut self) {
        self.queue = QueueState::Moving;
        self.loading = self.active.as_ref().map(|w| w.successor(None));
        self.load_window(None);
    }

    fn step(&mut self, forward: bool) -> (Option<Item>, Report) {
        let Some(window) = &mut self.active else { return (None, Report::NotLoaded) };
        if forward {
            let (item, report, delete) = window.next();
            self.delete_requested |= delete;
            (item, report)
        } else {
            window.previous()
        }
    }

    /// next and previous, from the app (`request`) or because a track cannot be played.
    fn navigate(&mut self, request: Option<Request>, forward: bool) {
        match self.queue {
            QueueState::Idle => self.result(&request, ILLEGAL_STATE),
            QueueState::Loading => {
                self.stop(&None);
                self.pending.push_back(Pending::Navigate { forward, request });
            }
            QueueState::Loaded => {
                let (item, report) = self.step(forward);
                if let Some(item) = item {
                    self.play_item(item.media, 0);
                }
                if report == Report::OkPrefetch {
                    self.start_moving();
                }
                self.result(&request, OK);
            }
            QueueState::Moving => {
                let (item, report) = self.step(forward);
                if let Some(item) = item {
                    self.play_item(item.media, 0);
                }
                let edge = if forward { Report::End } else { Report::Begin };
                if report == Report::Exhausted {
                    self.stop(&None);
                    self.pending.push_back(Pending::Navigate { forward, request });
                } else if matches!(report, Report::Ok | Report::OkPrefetch) || report == edge {
                    self.result(&request, OK);
                } else {
                    self.result(&request, Self::report_code(report));
                }
            }
        }
    }

    fn report_code(report: Report) -> i32 {
        match report {
            Report::Ok | Report::OkPrefetch => OK,
            Report::Begin | Report::End => NO_MORE_ITEMS,
            Report::NotLoaded => ILLEGAL_STATE,
            _ => ILLEGAL_REPORT,
        }
    }

    fn media_ended(&mut self, seq: u32) {
        if self.queue_seq < seq {
            return;
        }
        match self.queue {
            QueueState::Idle => {}
            QueueState::Loading => self.pending.push_back(Pending::Ended { seq }),
            QueueState::Loaded => {
                let (item, report) = self.step(true);
                if let Some(item) = item {
                    self.play_item(item.media, 0);
                }
                if report == Report::OkPrefetch {
                    self.start_moving();
                }
            }
            QueueState::Moving => {
                let (item, report) = self.step(true);
                match item {
                    Some(item) => self.play_item(item.media, 0),
                    None if report == Report::Exhausted => self.pending.push_back(Pending::Ended { seq }),
                    None => {}
                }
            }
        }
    }

    /// What was asked for while the window was loading.
    fn handle_pending(&mut self) {
        let mut play = None;
        while let Some(pending) = self.pending.front().cloned() {
            let (item, report, request) = match pending {
                Pending::Navigate { forward, request } => {
                    let (item, report) = self.step(forward);
                    (item, report, request)
                }
                // About a track that has since been replaced, by the app or by an earlier entry.
                Pending::Ended { seq } if seq != self.queue_seq || play.is_some() => {
                    self.pending.pop_front();
                    continue;
                }
                Pending::Ended { .. } => {
                    let (item, report) = self.step(true);
                    (item, report, None)
                }
            };
            if item.is_some() {
                play = item;
            }
            if report == Report::Exhausted {
                // Still outside the window: load the next one and come back.
                return self.start_moving();
            }
            self.result(&request, Self::report_code(report));
            self.pending.pop_front();
        }
        if let Some(item) = play {
            self.play_item(item.media, 0);
        }
    }

    fn select_item(&mut self, request: Option<Request>, packet: &Value) {
        if self.queue == QueueState::Idle {
            return self.result(&request, ILLEGAL_STATE);
        }
        let media = packet["mediaInfo"].clone();
        let item_id = text(&media, "itemId").to_owned();
        self.play_item(media.clone(), 0);

        let was_loading = self.queue == QueueState::Loading;
        if matches!(self.queue, QueueState::Loading | QueueState::Moving) {
            self.cancel_loader();
            if was_loading {
                let previous = self.load_request.take();
                self.result(&previous, SUPERSEDED);
            } else {
                self.loading = None;
            }
            self.cancel_pending();
        }
        if !was_loading {
            if let Some(window) = &mut self.active {
                let (found, report, delete) = window.select(&item_id);
                self.delete_requested |= delete;
                if found {
                    if std::mem::take(&mut self.delete_requested) {
                        let queue_id = window.queue_id.clone();
                        self.delete_item(queue_id, item_id, 0);
                    }
                    self.queue = QueueState::Loaded;
                    self.result(&request, OK);
                    if report == Report::OkPrefetch {
                        self.start_moving();
                    }
                    return;
                }
            }
        }
        // Not in the window: load one around the item, and answer when it is there.
        self.queue = QueueState::Loading;
        self.save_load_request(request);
        let selected = Item::from_app(&media);
        self.loading = self.active.take().or(self.loading.take()).map(|w| w.successor(Some(selected)));
        if let (true, Some(window)) = (std::mem::take(&mut self.delete_requested), &self.loading) {
            let queue_id = window.queue_id.clone();
            self.delete_item(queue_id, item_id, 0);
        }
        self.load_window(None);
    }

    /// Replaces whatever window there is with a new one around the current item.
    fn begin_reload(&mut self, request: Option<Request>, superseded_code: i32) {
        if self.queue == QueueState::Loading {
            self.cancel_loader();
            let previous = self.load_request.take();
            self.result(&previous, superseded_code);
            self.cancel_pending();
            self.loading = self.loading.take().map(|w| w.successor(None));
        } else {
            if self.queue == QueueState::Moving {
                self.cancel_loader();
                self.cancel_pending();
            }
            self.queue = QueueState::Loading;
            self.loading = self.active.take().map(|w| w.successor(None));
        }
        self.save_load_request(request);
    }

    fn refresh_queue(&mut self, request: Option<Request>) {
        if self.queue == QueueState::Idle {
            return self.result(&request, ILLEGAL_STATE);
        }
        self.begin_reload(request, SUPERSEDED);
        self.notify_items_changed("REFRESH_REQUESTED");
        self.load_window(None);
    }

    fn change_order(&mut self, request: Option<Request>, change: Change) {
        if self.queue == QueueState::Idle {
            return self.result(&request, ILLEGAL_STATE);
        }
        if self.queue != QueueState::Loading {
            let unchanged = self.active.as_ref().is_some_and(|w| match change {
                Change::Shuffle(shuffle) => w.shuffled == shuffle,
                Change::Repeat(mode) => w.repeat == mode,
            });
            if unchanged {
                return self.result(&request, OK);
            }
        }
        // A change that the server has already taken counts as done.
        let done = self.loading.as_ref().is_some_and(|w| w.items_changed);
        self.begin_reload(request, if done { OK } else { SUPERSEDED });
        if let Some(window) = &mut self.loading {
            match change {
                Change::Shuffle(shuffle) => window.shuffled = shuffle,
                Change::Repeat(mode) => window.repeat = mode,
            }
        }
        self.load_window(Some(change));
    }

    fn update_server_info(&mut self, request: &Option<Request>, packet: &Value) {
        if self.queue == QueueState::Idle {
            return self.result(request, ILLEGAL_STATE);
        }
        if !packet["queueServerInfo"].is_null() {
            self.queue_server = Some(QueueServer::from_json(&packet["queueServerInfo"]));
            if std::mem::take(&mut self.reload_on_server_info) && self.loading.is_some() {
                self.load_window(None);
            }
        }
        if !packet["contentServerInfo"].is_null() {
            self.content_server = Some(ServerInfo::from_json(&packet["contentServerInfo"]));
            if std::mem::take(&mut self.token_expired) {
                tracing::info!("new token from the app, trying the track again");
                if let Some(media) = self.active.as_ref().or(self.loading.as_ref()).map(|w| w.current.media.clone()) {
                    self.play_item(media, 0);
                }
            }
        }
        self.result(request, OK);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tidal::Codec;

    fn media(n: u32) -> Value {
        json!({"itemId": format!("i{n}"), "mediaId": format!("m{n}"), "mediaType": 0,
            "metadata": {"title": format!("Track {n}"), "duration": 200000}})
    }

    fn cloud_item(n: u32) -> Value {
        json!({"id": format!("i{n}"), "media_id": format!("m{n}"), "type": "track",
            "display_info": {"title": format!("Track {n}"), "duration_ms": 200000}})
    }

    fn window_body(items: std::ops::RangeInclusive<u32>, head: bool, tail: bool) -> String {
        json!({"items": items.map(cloud_item).collect::<Vec<_>>(), "includes_head": head, "includes_tail": tail}).to_string()
    }

    fn load_packet(current: u32, autoplay: bool) -> Value {
        json!({"command": "loadCloudQueue", "requestId": 1, "autoplay": autoplay, "position": 0,
            "currentMediaInfo": media(current),
            "queueInfo": {"queueId": "Q", "repeatMode": "OFF", "shuffled": false, "maxBeforeSize": 10, "maxAfterSize": 10},
            "queueServerInfo": {"serverUrl": "https://queue.example/queues", "authInfo": {"headerAuth": "Bearer QT"}},
            "contentServerInfo": {"serverUrl": "https://api.example/v1", "authInfo": {"headerAuth": "Bearer CT",
                "oauthServerInfo": {"serverUrl": "https://auth.example"}}}})
    }

    fn track() -> Track {
        Track { url: "https://cdn.example/a.flac".into(), codec: Codec::Flac, custom_data: "{}".into() }
    }

    struct Rig {
        control: Control,
        log: Vec<Action>,
        now_playing: Vec<NowPlaying>,
    }

    impl Rig {
        fn new() -> Self {
            Self { control: Control::new(), log: Vec::new(), now_playing: Vec::new() }
        }
        fn feed(&mut self, event: Event) {
            for action in self.control.handle(event) {
                match action {
                    Action::NowPlaying(now) => self.now_playing.push(now),
                    other => self.log.push(other),
                }
            }
        }
        /// The `Action::NowPlaying`s since the last call.
        fn now_playing(&mut self) -> Vec<NowPlaying> {
            std::mem::take(&mut self.now_playing)
        }
        fn app(&mut self, sock: Sock, packet: Value) {
            self.feed(Event::Packet(sock, packet));
        }
        /// What was sent to `sock` since the last call, as "command" or "command:detail".
        fn sent(&mut self, sock: Sock) -> Vec<String> {
            let mut names = Vec::new();
            self.log.retain(|action| match action {
                Action::Send(to, packet) if *to == sock => {
                    let command = text(packet, "command");
                    names.push(match command {
                        "notifyPlayerStatusChanged" => format!("status:{}", text(packet, "playerState")),
                        "notifyRequestResult" => format!("result:{}:{}", packet["requestId"], packet["resultCode"]),
                        "notifyMediaChanged" => format!("media:{}", text(&packet["mediaInfo"], "itemId")),
                        "notifyQueueItemsChanged" => format!("items:{}", text(packet, "reason")),
                        other => other.to_owned(),
                    });
                    false
                }
                _ => true,
            });
            names
        }
        /// Everything else that was asked for since the last call.
        fn effects(&mut self) -> Vec<Action> {
            let (sends, effects) = std::mem::take(&mut self.log).into_iter().partition(|a| matches!(a, Action::Send(..)));
            self.log = sends;
            effects
        }
        fn connected() -> Self {
            let mut rig = Self::new();
            rig.feed(Event::Open(1));
            rig.app(1, json!({"command": "startSession", "appId": "tidal", "appName": "TIDAL", "sessionCredential": "c"}));
            assert_eq!(rig.sent(1), ["notifySessionStarted", "notifyDeviceStatusChanged"]);
            rig
        }
        /// Connected, a queue of tracks 1..=8 loaded at `current`, playing.
        fn playing(current: u32) -> Self {
            let mut rig = Self::connected();
            rig.app(1, load_packet(current, true));
            let effects = rig.effects();
            let id = effects.iter().find_map(|a| match a {
                Action::QueueHttp { id, .. } => Some(*id),
                _ => None,
            });
            rig.feed(Event::QueueHttp { id: id.unwrap(), status: 200, body: window_body(1..=8, true, true) });
            let seq = rig.control.playing_seq;
            rig.feed(Event::Resolved { seq, result: Ok(track()) });
            rig.feed(Event::Player { seq, event: PlayerEvent::State(PlayerState::Playing) });
            rig.log.clear();
            rig.now_playing.clear();
            rig
        }
        fn resolve_request(&mut self) -> (u32, String) {
            let found = self.log.iter().rev().find_map(|a| match a {
                Action::Resolve { seq, media_id, .. } => Some((*seq, media_id.clone())),
                _ => None,
            });
            found.expect("no track was looked up")
        }
    }

    #[test]
    fn a_socket_is_ignored_until_it_has_a_session() {
        let mut rig = Rig::new();
        rig.feed(Event::Open(1));
        rig.app(1, json!({"command": "play", "requestId": 1}));
        assert!(rig.effects().is_empty());
        rig.app(1, json!({"command": "resumeSession", "sessionId": "x"}));
        assert_eq!(rig.sent(1), ["notifySessionError"]);
        assert_eq!(rig.effects(), [Action::Close(1)]);
    }

    #[test]
    fn play_without_a_queue_is_an_illegal_state() {
        let mut rig = Rig::connected();
        rig.app(1, json!({"command": "play", "requestId": 5}));
        assert_eq!(rig.sent(1), ["result:5:1002"]);
        rig.app(1, json!({"command": "setVolume", "requestId": 6, "level": 0.5}));
        assert_eq!(rig.sent(1), ["notifyDeviceStatusChanged", "result:6:0"]);
    }

    #[test]
    fn loading_a_queue_looks_up_the_track_and_plays_it() {
        let mut rig = Rig::connected();
        rig.app(1, load_packet(3, true));
        assert_eq!(
            rig.sent(1),
            ["media:i3", "status:PAUSED", "status:BUFFERING", "notifyQueueChanged", "items:REPEAT_MODE_CHANGED", "items:SHUFFLE_CHANGED"]
        );
        let effects = rig.effects();
        let Action::Resolve { seq, server, media_id } = &effects[0] else { panic!("{effects:?}") };
        assert_eq!((media_id.as_str(), server.app_token.as_str()), ("m3", "CT"));
        assert_eq!(effects[1], Action::Player(PlayerCmd::SetPlaying(true)));
        let Action::QueueHttp { id, request } = &effects[2] else { panic!("{effects:?}") };
        assert_eq!(request.url, "https://queue.example/queues/Q/window");
        assert_eq!(request.headers, [("Authorization".to_owned(), "Bearer QT".to_owned())]);
        assert_eq!(request.query[0], ("itemid".to_owned(), "i3".to_owned()));
        let (seq, id) = (*seq, *id);

        rig.feed(Event::QueueHttp { id, status: 200, body: window_body(1..=8, true, true) });
        assert_eq!(rig.sent(1), ["result:1:0"]);

        rig.feed(Event::Resolved { seq, result: Ok(track()) });
        assert_eq!(rig.sent(1), ["media:i3"]);
        let load = PlayerCmd::Load { seq, url: "https://cdn.example/a.flac".into(), codec: Codec::Flac, start_ms: 0 };
        assert_eq!(rig.effects(), [Action::Player(load)]);

        rig.feed(Event::Player { seq, event: PlayerEvent::State(PlayerState::Buffering) });
        rig.feed(Event::Player { seq, event: PlayerEvent::State(PlayerState::Playing) });
        rig.feed(Event::Player { seq, event: PlayerEvent::Progress(500) });
        rig.feed(Event::Player { seq: seq + 9, event: PlayerEvent::Progress(900) });
        assert_eq!(rig.sent(1), ["status:BUFFERING", "status:PLAYING", "status:PLAYING"]);
    }

    #[test]
    fn the_end_of_a_track_starts_the_next_one() {
        let mut rig = Rig::playing(3);
        let seq = rig.control.playing_seq;
        rig.feed(Event::Player { seq, event: PlayerEvent::Completed });
        assert_eq!(rig.sent(1), ["status:PAUSED", "media:i4", "status:BUFFERING"]);
        let (next_seq, media_id) = rig.resolve_request();
        assert_eq!(media_id, "m4");
        assert!(next_seq > seq);
        // The player is not told to stop: it goes on sending silence until the next track.
        assert!(!rig.effects().contains(&Action::Player(PlayerCmd::Stop)));
    }

    #[test]
    fn the_last_track_ends_paused() {
        let mut rig = Rig::playing(8);
        let seq = rig.control.playing_seq;
        rig.feed(Event::Player { seq, event: PlayerEvent::Completed });
        assert_eq!(rig.sent(1), ["status:PAUSED"]);
        assert!(rig.effects().is_empty());
        rig.app(1, json!({"command": "next", "requestId": 2}));
        assert_eq!(rig.sent(1), ["result:2:0"]);
    }

    #[test]
    fn next_previous_pause_and_seek() {
        let mut rig = Rig::playing(3);
        rig.app(1, json!({"command": "next", "requestId": 2}));
        assert_eq!(rig.sent(1), ["media:i4", "status:BUFFERING", "result:2:0"]);
        assert_eq!(rig.resolve_request().1, "m4");
        assert_eq!(rig.effects()[0], Action::Player(PlayerCmd::Stop));

        rig.app(1, json!({"command": "seek", "requestId": 3, "position": 30000}));
        assert_eq!(rig.sent(1), ["result:3:0"]);
        let seq = rig.control.playing_seq;
        rig.feed(Event::Resolved { seq, result: Ok(track()) });
        let effects = rig.effects();
        assert!(matches!(effects[0], Action::Player(PlayerCmd::Load { start_ms: 30000, .. })), "{effects:?}");

        rig.app(1, json!({"command": "pause", "requestId": 4}));
        assert_eq!(rig.effects(), [Action::Player(PlayerCmd::SetPlaying(false))]);
        rig.feed(Event::Player { seq, event: PlayerEvent::State(PlayerState::Paused) });
        assert_eq!(rig.sent(1), ["media:i4", "result:4:0", "status:PAUSED"]);

        rig.app(1, json!({"command": "previous", "requestId": 5}));
        rig.app(1, json!({"command": "previous", "requestId": 6}));
        assert_eq!(rig.sent(1), ["media:i3", "status:PAUSED", "result:5:0", "media:i2", "status:PAUSED", "result:6:0"]);
    }

    #[test]
    fn nearing_the_edge_of_the_window_loads_the_next_one() {
        let mut rig = Rig::connected();
        rig.app(1, load_packet(3, true));
        let id = rig.effects().iter().find_map(|a| match a {
            Action::QueueHttp { id, .. } => Some(*id),
            _ => None,
        });
        // Items 1..=8 of a longer queue: after item 4 fewer than five remain.
        rig.feed(Event::QueueHttp { id: id.unwrap(), status: 200, body: window_body(1..=8, true, false) });
        rig.app(1, json!({"command": "next", "requestId": 2}));
        let effects = rig.effects();
        let fetch = effects.iter().find_map(|a| match a {
            Action::QueueHttp { id, request } => Some((*id, request.query[0].1.clone())),
            _ => None,
        });
        let (id, around) = fetch.expect("no window was fetched");
        assert_eq!(around, "i4");
        rig.feed(Event::QueueHttp { id, status: 200, body: window_body(1..=14, true, true) });
        for request_id in 3..=12 {
            rig.app(1, json!({"command": "next", "requestId": request_id}));
        }
        assert_eq!(rig.resolve_request().1, "m14");
    }

    #[test]
    fn an_unplayable_track_is_skipped_and_a_refused_token_asks_the_app() {
        let mut rig = Rig::playing(3);
        rig.app(1, json!({"command": "next", "requestId": 2}));
        let seq = rig.control.playing_seq;
        rig.sent(1);
        rig.feed(Event::Resolved { seq, result: Err(ResolveError { status: 401, body: "{}".into(), skip: true }) });
        assert_eq!(rig.sent(1), ["media:i5", "status:BUFFERING"]);

        let seq = rig.control.playing_seq;
        rig.feed(Event::Resolved { seq, result: Err(ResolveError { status: 401, body: "no".into(), skip: false }) });
        assert_eq!(rig.sent(1), ["status:BUFFERING", "notifyContentServerError"]);
        rig.effects();
        let mut fresh = load_packet(5, true)["contentServerInfo"].clone();
        fresh["authInfo"]["headerAuth"] = json!("Bearer NEW");
        rig.app(1, json!({"command": "updateServerInfo", "requestId": 9, "contentServerInfo": fresh}));
        assert_eq!(rig.sent(1), ["media:i5", "status:BUFFERING", "result:9:0"]);
        let effects = rig.effects();
        assert!(matches!(&effects[0], Action::Resolve { server, media_id, .. } if server.app_token == "NEW" && media_id == "m5"));
    }

    #[test]
    fn a_queue_that_cannot_be_loaded_is_reported_and_dropped() {
        let mut rig = Rig::connected();
        rig.app(1, load_packet(3, true));
        rig.sent(1);
        let id = rig.effects().iter().find_map(|a| match a {
            Action::QueueHttp { id, .. } => Some(*id),
            _ => None,
        });
        rig.feed(Event::QueueHttp { id: id.unwrap(), status: 0, body: "timed out".into() });
        assert_eq!(rig.sent(1), ["status:IDLE", "result:1:1003", "notifyQueueServerError"]);
        rig.app(1, json!({"command": "play", "requestId": 2}));
        assert_eq!(rig.sent(1), ["result:2:1002"]);
    }

    #[test]
    fn shuffle_tells_the_queue_server_then_reloads() {
        let mut rig = Rig::playing(3);
        rig.app(1, json!({"command": "setShuffle", "requestId": 2, "shuffle": true}));
        let effects = rig.effects();
        let Action::QueueHttp { id, request } = &effects[0] else { panic!("{effects:?}") };
        assert_eq!((request.method, request.url.as_str()), ("PUT", "https://queue.example/queues/Q/shuffle"));
        assert_eq!(request.body.as_deref(), Some(r#"{"shuffle":true}"#));
        rig.feed(Event::QueueHttp { id: *id, status: 204, body: String::new() });
        assert_eq!(rig.sent(1), ["items:SHUFFLE_CHANGED"]);
        let effects = rig.effects();
        let Action::QueueHttp { id, request } = &effects[0] else { panic!("{effects:?}") };
        assert_eq!(request.method, "GET");
        rig.feed(Event::QueueHttp { id: *id, status: 200, body: window_body(1..=8, true, true) });
        assert_eq!(rig.sent(1), ["result:2:0"]);
        // The track that is playing goes on.
        assert!(rig.effects().is_empty());
    }

    #[test]
    fn a_second_phone_with_the_same_account_joins_and_leaving_keeps_the_music() {
        let mut rig = Rig::playing(3);
        rig.sent(1);
        rig.feed(Event::Open(2));
        rig.app(2, json!({"command": "startSession", "appId": "tidal", "sessionCredential": "c"}));
        assert_eq!(
            rig.sent(2),
            ["notifySessionStarted", "notifyQueueChanged", "media:i3", "status:PLAYING", "notifyDeviceStatusChanged"]
        );
        let session = rig.control.session_id();
        rig.app(2, json!({"command": "endSession", "sessionId": session, "stopCasting": false}));
        assert_eq!(rig.sent(2), ["notifySessionEnded"]);
        assert_eq!(rig.effects(), [Action::Close(2)]);
        rig.feed(Event::Closed(2));
        rig.feed(Event::Closed(1));

        // Both gone: the session waits to be resumed.
        rig.feed(Event::Open(3));
        rig.app(3, json!({"command": "resumeSession", "sessionId": session}));
        assert_eq!(
            rig.sent(3),
            ["notifySessionResumed", "notifyQueueChanged", "media:i3", "status:PLAYING", "notifyDeviceStatusChanged"]
        );
    }

    #[test]
    fn another_account_takes_over_and_stopping_ends_everything() {
        let mut rig = Rig::playing(3);
        rig.sent(1);
        rig.feed(Event::Open(2));
        rig.app(2, json!({"command": "startSession", "appId": "tidal", "sessionCredential": "other"}));
        assert_eq!(rig.sent(1), ["status:IDLE", "notifySessionEnded"]);
        assert_eq!(rig.sent(2), ["notifySessionStarted"]);
        assert_eq!(
            rig.effects(),
            [Action::Player(PlayerCmd::Stop), Action::Player(PlayerCmd::SetPlaying(false)), Action::Close(1)]
        );
        let session = rig.control.session_id();
        rig.app(2, json!({"command": "endSession", "sessionId": session, "stopCasting": true}));
        assert_eq!(rig.sent(2), ["notifySessionEnded"]);
        assert!(rig.control.session.is_none());
    }

    #[test]
    fn a_local_pause_pauses_and_tells_the_app() {
        let mut rig = Rig::playing(3);
        rig.feed(Event::Local(LocalCommand::Pause));
        assert_eq!(rig.effects(), [Action::Player(PlayerCmd::SetPlaying(false))]);
        assert!(rig.sent(1).is_empty());
        let seq = rig.control.playing_seq;
        rig.feed(Event::Player { seq, event: PlayerEvent::State(PlayerState::Paused) });
        assert_eq!(rig.sent(1), ["status:PAUSED"]);
        let now = rig.now_playing();
        assert_eq!(now.len(), 1);
        assert_eq!((now[0].state, now[0].title.as_str(), now[0].casting), ("paused", "Track 3", true));

        rig.feed(Event::Local(LocalCommand::Play));
        assert_eq!(rig.effects(), [Action::Player(PlayerCmd::SetPlaying(true))]);
    }

    #[test]
    fn a_local_next_plays_the_next_item_and_tells_the_app() {
        let mut rig = Rig::playing(3);
        rig.feed(Event::Local(LocalCommand::Next));
        assert_eq!(rig.sent(1), ["media:i4", "status:BUFFERING"]);
        assert_eq!(rig.resolve_request().1, "m4");
        assert_eq!(rig.effects()[0], Action::Player(PlayerCmd::Stop));
        let now = rig.now_playing();
        assert_eq!((now.len(), now[0].state, now[0].title.as_str()), (1, "buffering", "Track 4"));

        rig.feed(Event::Local(LocalCommand::Previous));
        assert_eq!(rig.sent(1), ["media:i3", "status:BUFFERING"]);
        rig.feed(Event::Local(LocalCommand::Stop));
        assert_eq!(rig.sent(1), ["status:PAUSED", "status:PAUSED"]);
        assert_eq!(rig.now_playing().last().unwrap().state, "paused");
        assert_eq!(rig.effects().last(), Some(&Action::Player(PlayerCmd::Stop)));
    }

    #[test]
    fn local_commands_do_nothing_without_a_session_or_a_queue() {
        let mut rig = Rig::new();
        for command in [LocalCommand::Play, LocalCommand::Pause, LocalCommand::Stop, LocalCommand::Next, LocalCommand::Previous] {
            rig.feed(Event::Local(command));
        }
        assert!(rig.log.is_empty());
        assert!(rig.now_playing().is_empty());

        let mut rig = Rig::connected();
        rig.now_playing();
        for command in [LocalCommand::Play, LocalCommand::Pause, LocalCommand::Stop, LocalCommand::Next, LocalCommand::Previous] {
            rig.feed(Event::Local(command));
        }
        assert!(rig.log.is_empty());
        assert!(rig.now_playing().is_empty());
    }

    #[test]
    fn progress_alone_does_not_repeat_now_playing() {
        let mut rig = Rig::playing(3);
        let seq = rig.control.playing_seq;
        for position in [500, 1000, 1500] {
            rig.feed(Event::Player { seq, event: PlayerEvent::Progress(position) });
        }
        assert_eq!(rig.sent(1), ["status:PLAYING", "status:PLAYING", "status:PLAYING"]);
        assert!(rig.now_playing().is_empty());
        rig.feed(Event::Player { seq, event: PlayerEvent::State(PlayerState::Paused) });
        let now = rig.now_playing();
        assert_eq!((now.len(), now[0].state, now[0].position_ms), (1, "paused", 1500));
    }

    #[test]
    fn now_playing_carries_what_the_app_sent_about_the_track() {
        let mut rig = Rig::connected();
        assert_eq!(rig.now_playing(), [NowPlaying { state: "idle", casting: true, ..Default::default() }]);
        let mut packet = load_packet(3, false);
        packet["currentMediaInfo"]["metadata"] = json!({"title": "Song", "artists": ["A", "B"], "albumTitle": "Album",
            "duration": 215000, "images": {"medium": {"url": "https://img.example/m.jpg"}, "low": {"url": "https://img.example/l.jpg"}}});
        rig.app(1, packet);
        let now = rig.now_playing();
        assert_eq!(
            now,
            [NowPlaying {
                state: "paused",
                title: "Song".into(),
                artists: vec!["A".into(), "B".into()],
                album: "Album".into(),
                image: "https://img.example/m.jpg".into(),
                duration_ms: 215000,
                position_ms: 0,
                casting: true,
            }]
        );
    }

    #[test]
    fn now_playing_returns_to_idle_when_casting_stops() {
        let mut rig = Rig::playing(3);
        let session = rig.control.session_id();
        rig.app(1, json!({"command": "endSession", "sessionId": session, "stopCasting": true}));
        assert_eq!(rig.now_playing(), [NowPlaying { state: "idle", ..Default::default() }]);
    }
}
