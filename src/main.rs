//! TIDAL Connect receiver that plays into a snapserver TCP source.
//!
//! Advertises over mDNS, accepts the app's TLS WebSockets and feeds what they send to the
//! control state machine, whose actions go out to the sockets, the TIDAL cloud and the player.

mod control;
mod device_id;
mod mdns;
mod mqtt;
mod player;
mod queue;
mod sink;
mod source;
mod tidal;

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};

#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Name shown in the TIDAL app's device list
    #[arg(short = 'f', long, env = "TIDAL_CASTER_FRIENDLY_NAME", default_value = "TidalConnect")]
    friendly_name: String,
    /// Model name, also the start of the mDNS instance name. Default: the friendly name
    #[arg(short = 'm', long, env = "TIDAL_CASTER_MODEL_NAME")]
    model_name: Option<String>,
    /// Port the app connects to
    #[arg(short = 'p', long, env = "TIDAL_CASTER_WEBSOCKET_PORT", default_value_t = 2019)]
    websocket_port: u16,
    /// Device certificate and private key, one PEM file
    #[arg(long, env = "TIDAL_CASTER_CERTIFICATE_PATH")]
    tc_certificate_path: PathBuf,
    /// The device id is derived from the first line of this file
    #[arg(long, env = "TIDAL_CASTER_MACHINE_ID_PATH", default_value = "/etc/machine-id")]
    machine_id_path: PathBuf,
    /// Mixed into the device id; a different value makes this a different device to the app
    #[arg(long, env = "TIDAL_CASTER_ADDITIONAL_SEED", default_value = "")]
    additional_seed: String,
    /// Address to advertise; repeatable, or comma-separated. Default: every address of
    /// every interface
    #[arg(long, env = "TIDAL_CASTER_ADVERTISE_ADDRESS", value_delimiter = ',')]
    advertise_address: Vec<IpAddr>,
    /// Snapserver TCP source to play into
    #[arg(long, env = "TIDAL_CASTER_SNAPCAST_SINK", value_name = "host:port")]
    snapcast_sink: String,
    /// TIDAL client id used to resolve tracks
    #[arg(long, env = "TIDAL_CASTER_CLIENT_ID")]
    clientid: String,
    /// trace, debug, info, warn or error
    #[arg(long, env = "TIDAL_CASTER_LOG_LEVEL", default_value = "info")]
    log_level: tracing::Level,
    /// MQTT broker, mqtt://[user:password@]host[:port] or mqtts://...; without it, no MQTT
    #[arg(long, env = "TIDAL_CASTER_MQTT_URL", value_name = "url", hide_env_values = true)]
    mqtt_url: Option<String>,
    /// Prefix of the MQTT topics
    #[arg(long, env = "TIDAL_CASTER_MQTT_TOPIC", default_value = "tidal-caster", value_name = "prefix")]
    mqtt_topic: String,
    /// Home Assistant discovery prefix; empty for no discovery
    #[arg(long, env = "TIDAL_CASTER_MQTT_DISCOVERY_PREFIX", default_value = "homeassistant", value_name = "prefix")]
    mqtt_discovery_prefix: String,
    /// Device name in Home Assistant, which entity ids are made from. Default: "TIDAL "
    /// and the friendly name
    #[arg(long, env = "TIDAL_CASTER_MQTT_DEVICE_NAME")]
    mqtt_device_name: Option<String>,
}

const ENV_PREFIX: &str = "TIDAL_CASTER_";
/// The one variable whose empty value means something (no discovery).
const MEANINGFUL_WHEN_EMPTY: &str = "TIDAL_CASTER_MQTT_DISCOVERY_PREFIX";

/// Variables that are set but empty, as an env file leaves them when a value is blanked
/// out. They are to count as not set.
fn empty_variables(vars: impl Iterator<Item = (String, String)>) -> Vec<String> {
    vars.filter(|(name, value)| name.starts_with(ENV_PREFIX) && name != MEANINGFUL_WHEN_EMPTY && value.is_empty())
        .map(|(name, _)| name)
        .collect()
}

impl Args {
    /// Fills in what depends on other settings or on names from earlier versions.
    fn finish(mut self, legacy_mqtt_url: Option<String>) -> Self {
        // 0.3.0 read the broker from MQTT_URL.
        self.mqtt_url = self.mqtt_url.or(legacy_mqtt_url).filter(|url| !url.is_empty());
        self.model_name.get_or_insert_with(|| self.friendly_name.clone());
        self
    }
}

enum Out {
    Text(String),
    Close,
}

type Registry = Arc<Mutex<HashMap<control::Sock, UnboundedSender<Out>>>>;

/// Everything a connection needs to talk to the control task.
#[derive(Clone)]
struct Hub {
    events: UnboundedSender<control::Event>,
    registry: Registry,
    next_sock: Arc<AtomicU32>,
}

fn command_of(packet: &Value) -> &str {
    packet.get("command").and_then(Value::as_str).unwrap_or("")
}

async fn control_loop(
    mut events_rx: UnboundedReceiver<control::Event>,
    events_tx: UnboundedSender<control::Event>,
    registry: Registry,
    player: std::sync::mpsc::Sender<player::PlayerCmd>,
    http: Arc<dyn tidal::Http>,
    resolver: Arc<tidal::Resolver>,
    mqtt: Option<Arc<mqtt::Mqtt>>,
) {
    use control::{Action, Event};
    let mut control = control::Control::new();
    while let Some(event) = events_rx.recv().await {
        for action in control.handle(event) {
            match action {
                Action::Send(sock, value) => {
                    tracing::debug!(sock, command = command_of(&value), "send");
                    if let Some(out) = registry.lock().unwrap().get(&sock) {
                        let _ = out.send(Out::Text(value.to_string()));
                    }
                }
                Action::Close(sock) => {
                    if let Some(out) = registry.lock().unwrap().get(&sock) {
                        let _ = out.send(Out::Close);
                    }
                }
                Action::QueueHttp { id, request } => {
                    let http = http.clone();
                    let events = events_tx.clone();
                    tokio::task::spawn_blocking(move || {
                        let response = http.send(&request);
                        let _ = events.send(Event::QueueHttp { id, status: response.status, body: response.body });
                    });
                }
                Action::Resolve { seq, server, media_id } => {
                    let resolver = resolver.clone();
                    let events = events_tx.clone();
                    tokio::task::spawn_blocking(move || {
                        let result = resolver.resolve(&server, &media_id);
                        let _ = events.send(Event::Resolved { seq, result });
                    });
                }
                Action::Player(cmd) => {
                    if player.send(cmd).is_err() {
                        tracing::error!("the player has stopped");
                    }
                }
                Action::NowPlaying(now) => {
                    tracing::debug!(state = now.state, title = %now.title, "now playing");
                    if let Some(mqtt) = &mqtt {
                        mqtt.publish_state(now);
                    }
                }
            }
        }
    }
}

fn tls_acceptor(pem: &Path) -> anyhow::Result<TlsAcceptor> {
    let read = || -> anyhow::Result<_> {
        Ok(std::io::BufReader::new(
            std::fs::File::open(pem).with_context(|| format!("cannot open {}", pem.display()))?,
        ))
    };
    let certs = rustls_pemfile::certs(&mut read()?).collect::<Result<Vec<_>, _>>()?;
    anyhow::ensure!(!certs.is_empty(), "{} holds no certificate", pem.display());
    let key = rustls_pemfile::private_key(&mut read()?)?
        .with_context(|| format!("{} holds no private key", pem.display()))?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("the certificate and private key do not go together")?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

async fn serve(stream: TcpStream, peer: SocketAddr, acceptor: TlsAcceptor, hub: Hub) -> anyhow::Result<()> {
    let tls = acceptor.accept(stream).await.context("TLS handshake failed")?;
    {
        let (_, session) = tls.get_ref();
        tracing::info!(%peer, version = ?session.protocol_version(),
            suite = ?session.negotiated_cipher_suite().map(|s| s.suite()),
            alpn = ?session.alpn_protocol().map(String::from_utf8_lossy),
            sni = ?session.server_name(), "TLS established");
    }
    let log_request = |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
        let headers: Vec<String> = request
            .headers()
            .iter()
            .map(|(name, value)| format!("{name}: {}", value.to_str().unwrap_or("<binary>")))
            .collect();
        tracing::info!(%peer, uri = %request.uri(), ?headers, "WebSocket upgrade");
        Ok(response)
    };
    let ws = tokio_tungstenite::accept_hdr_async(tls, log_request).await.context("WebSocket handshake failed")?;

    let sock = hub.next_sock.fetch_add(1, Ordering::Relaxed);
    let (out_tx, mut out_rx) = tokio::sync::mpsc::unbounded_channel();
    hub.registry.lock().unwrap().insert(sock, out_tx);
    let _ = hub.events.send(control::Event::Open(sock));
    tracing::info!(%peer, sock, "WebSocket open");

    let (mut write, mut read) = ws.split();
    let mut ping = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(30), Duration::from_secs(30));
    let mut last_received = Instant::now();
    let reason = loop {
        tokio::select! {
            incoming = read.next() => {
                last_received = Instant::now();
                match incoming {
                    Some(Ok(Message::Text(text))) => match serde_json::from_str::<Value>(text.as_str()) {
                        Ok(packet) => {
                            tracing::debug!(sock, command = command_of(&packet), "received");
                            let _ = hub.events.send(control::Event::Packet(sock, packet));
                        }
                        Err(e) => tracing::warn!(sock, "received text that is not JSON: {e}"),
                    },
                    Some(Ok(Message::Close(frame))) => break format!("closed by the app: {frame:?}"),
                    Some(Ok(other)) => tracing::trace!(sock, kind = ?other, "ignored frame"),
                    Some(Err(e)) => break format!("read failed: {e}"),
                    None => break "the app went away".to_string(),
                }
            }
            out = out_rx.recv() => match out {
                Some(Out::Text(text)) => {
                    if let Err(e) = write.send(Message::text(text)).await {
                        break format!("write failed: {e}");
                    }
                }
                Some(Out::Close) | None => {
                    let _ = write.send(Message::Close(None)).await;
                    break "closed by us".to_string();
                }
            },
            _ = ping.tick() => {
                if last_received.elapsed() > Duration::from_secs(45) {
                    let _ = write.send(Message::Close(None)).await;
                    break "nothing received for 45 s".to_string();
                }
                if let Err(e) = write.send(Message::Ping(Default::default())).await {
                    break format!("ping failed: {e}");
                }
            }
        }
    };
    hub.registry.lock().unwrap().remove(&sock);
    let _ = hub.events.send(control::Event::Closed(sock));
    // A peer that drops TCP without a TLS close_notify ends up in `read failed`; that is how
    // the app usually leaves, so it is not a warning.
    tracing::info!(%peer, sock, reason, "WebSocket closed");
    Ok(())
}

fn main() -> anyhow::Result<()> {
    // Before any thread exists: the environment may only be changed single-threaded.
    for name in empty_variables(std::env::vars()) {
        unsafe { std::env::remove_var(name) };
    }
    let args = Args::parse().finish(std::env::var("MQTT_URL").ok());
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run(args))
}

async fn run(args: Args) -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_target(false).with_max_level(args.log_level).init();

    let acceptor = tls_acceptor(&args.tc_certificate_path)?;
    let machine_id = device_id::read_machine_id(&args.machine_id_path)?;
    let device_id = device_id::device_id(&machine_id, &args.additional_seed);
    tracing::info!(%device_id, "device id");

    let (events_tx, events_rx) = tokio::sync::mpsc::unbounded_channel::<control::Event>();
    let mqtt = match args.mqtt_url.as_deref().filter(|url| !url.is_empty()) {
        None => None,
        Some(url) => {
            let url = mqtt::parse_url(url).context("--mqtt-url")?;
            tracing::info!(broker = ?url, topic = args.mqtt_topic, "MQTT");
            let topics = mqtt::Topics {
                prefix: args.mqtt_topic.clone(),
                discovery_prefix: args.mqtt_discovery_prefix.clone(),
                device_id: device_id.clone(),
                device_name: args.mqtt_device_name.clone().unwrap_or_else(|| format!("TIDAL {}", args.friendly_name)),
            };
            Some(Arc::new(mqtt::start(&url, topics, events_tx.clone())?))
        }
    };
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let player = {
        let events_tx = events_tx.clone();
        player::spawn(args.snapcast_sink.clone(), player::http_decoder(), move |seq, event| {
            let _ = events_tx.send(control::Event::Player { seq, event });
        })
    };
    let http: Arc<dyn tidal::Http> = Arc::new(tidal::UreqHttp::new());
    let resolver = Arc::new(tidal::Resolver::new(http.clone(), args.clientid.clone()));
    tokio::spawn(control_loop(events_rx, events_tx.clone(), registry.clone(), player, http, resolver, mqtt.clone()));
    let hub = Hub { events: events_tx, registry, next_sock: Arc::new(AtomicU32::new(1)) };

    let listener = TcpListener::bind(("0.0.0.0", args.websocket_port))
        .await
        .with_context(|| format!("cannot listen on port {}", args.websocket_port))?;
    tracing::info!(port = args.websocket_port, "listening");

    let _mdns = mdns::Mdns::advertise(&mdns::Advertisement {
        model_name: args.model_name.unwrap_or_default(),
        friendly_name: args.friendly_name,
        device_id,
        port: args.websocket_port,
        addresses: args.advertise_address,
    })?;

    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let acceptor = acceptor.clone();
                let hub = hub.clone();
                tokio::spawn(async move {
                    tracing::info!(%peer, "connection");
                    match serve(stream, peer, acceptor, hub).await {
                        Ok(()) => tracing::info!(%peer, "connection ended"),
                        Err(e) => tracing::warn!(%peer, "connection ended: {e:#}"),
                    }
                });
            }
            _ = terminate.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    tracing::info!("stopping");
    if let Some(mqtt) = mqtt {
        mqtt.stop().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const REQUIRED: [&str; 7] =
        ["tidal-caster", "--snapcast-sink", "s:1", "--tc-certificate-path", "/c.pem", "--clientid", "id"];

    // One test: the environment belongs to the whole process.
    #[test]
    fn every_setting_can_come_from_the_environment_and_flags_win() {
        let set = |name: &str, value: &str| unsafe { std::env::set_var(name, value) };
        set("TIDAL_CASTER_SNAPCAST_SINK", "127.0.0.1:4955");
        set("TIDAL_CASTER_CERTIFICATE_PATH", "/run/device.pem");
        set("TIDAL_CASTER_CLIENT_ID", "client");
        set("TIDAL_CASTER_FRIENDLY_NAME", "Kitchen");
        set("TIDAL_CASTER_WEBSOCKET_PORT", "2020");
        set("TIDAL_CASTER_ADVERTISE_ADDRESS", "192.0.2.1,2001:db8::1");
        set("TIDAL_CASTER_LOG_LEVEL", "debug");
        set("TIDAL_CASTER_MQTT_URL", "mqtt://broker.example");
        set("TIDAL_CASTER_MQTT_DISCOVERY_PREFIX", "");

        let args = Args::try_parse_from(["tidal-caster"]).unwrap().finish(Some("mqtt://old.example".into()));
        assert_eq!(args.snapcast_sink, "127.0.0.1:4955");
        assert_eq!(args.tc_certificate_path, PathBuf::from("/run/device.pem"));
        assert_eq!((args.clientid.as_str(), args.friendly_name.as_str(), args.websocket_port), ("client", "Kitchen", 2020));
        assert_eq!(args.model_name.as_deref(), Some("Kitchen"), "the model name follows the friendly name");
        assert_eq!(args.advertise_address, ["192.0.2.1".parse::<IpAddr>().unwrap(), "2001:db8::1".parse().unwrap()]);
        assert_eq!(args.log_level, tracing::Level::DEBUG);
        assert_eq!(args.mqtt_url.as_deref(), Some("mqtt://broker.example"), "the new name wins over MQTT_URL");
        assert_eq!(args.mqtt_discovery_prefix, "", "an empty discovery prefix is a setting");
        assert_eq!(args.mqtt_topic, "tidal-caster");

        let args = Args::try_parse_from(["tidal-caster", "--friendly-name", "Hall", "--model-name", "M", "-p", "1"])
            .unwrap()
            .finish(None);
        assert_eq!((args.friendly_name.as_str(), args.model_name.as_deref(), args.websocket_port), ("Hall", Some("M"), 1));

        for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with(ENV_PREFIX)) {
            unsafe { std::env::remove_var(name) };
        }
        assert!(Args::try_parse_from(["tidal-caster"]).is_err(), "three settings are required");
        let args = Args::try_parse_from(REQUIRED).unwrap();
        assert_eq!(args.mqtt_url, None);
        assert_eq!(args.finish(Some("mqtt://old.example".into())).mqtt_url.as_deref(), Some("mqtt://old.example"));
        assert_eq!(Args::try_parse_from(REQUIRED).unwrap().finish(Some(String::new())).mqtt_url, None);
    }

    #[test]
    fn blank_variables_count_as_not_set_except_the_discovery_prefix() {
        let vars = [
            ("TIDAL_CASTER_MQTT_URL", ""),
            ("TIDAL_CASTER_FRIENDLY_NAME", "x"),
            ("TIDAL_CASTER_MQTT_DISCOVERY_PREFIX", ""),
            ("OTHER", ""),
        ];
        let empty = empty_variables(vars.iter().map(|(n, v)| (n.to_string(), v.to_string())));
        assert_eq!(empty, ["TIDAL_CASTER_MQTT_URL"]);
    }
}
