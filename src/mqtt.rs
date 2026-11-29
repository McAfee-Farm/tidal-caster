//! Optional MQTT interface: what is playing goes out, play/pause/next/... come in, and Home
//! Assistant is told about both through MQTT discovery.
//!
//! Everything but `start` and the tasks it spawns is pure, and tested below.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use rumqttc::{AsyncClient, Event, LastWill, MqttOptions, Packet, QoS, TlsConfiguration, Transport};
use serde_json::{Value, json};
use tokio::sync::{Notify, watch};
use tokio::sync::mpsc::UnboundedSender;

use crate::control::{self, LocalCommand, NowPlaying};

const RECONNECT_DELAY: Duration = Duration::from_secs(5);

/// The broker, from `mqtt[s]://[user[:password]@]host[:port]`.
#[derive(Clone, PartialEq)]
pub struct BrokerUrl {
    pub host: String,
    pub port: u16,
    pub user: Option<String>,
    pub password: Option<String>,
    pub tls: bool,
}

/// Without the password, so that it can be logged.
impl std::fmt::Debug for BrokerUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}://{}:{}", if self.tls { "mqtts" } else { "mqtt" }, self.host, self.port)
    }
}

fn percent_decode(s: &str) -> anyhow::Result<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3).context("a % in the URL is not followed by two hex digits")?;
            out.push(u8::from_str_radix(hex, 16).context("a % in the URL is not followed by two hex digits")?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).context("the URL's user or password is not UTF-8")
}

pub fn parse_url(url: &str) -> anyhow::Result<BrokerUrl> {
    let Some((scheme, rest)) = url.split_once("://") else {
        bail!("the MQTT URL must start with mqtt:// or mqtts://");
    };
    let tls = match scheme.to_ascii_lowercase().as_str() {
        "mqtt" | "tcp" => false,
        "mqtts" | "ssl" => true,
        other => bail!("unsupported MQTT URL scheme {other:?}: use mqtt:// or mqtts://"),
    };
    let authority = match rest.split_once(['/', '?', '#']) {
        Some((authority, tail)) if tail.is_empty() || tail == "/" => authority,
        Some(_) => bail!("the MQTT URL must not have a path or query"),
        None => rest,
    };
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((userinfo, hostport)) => (Some(userinfo), hostport),
        None => (None, authority),
    };
    let (user, password) = match userinfo {
        None => (None, None),
        Some(userinfo) => match userinfo.split_once(':') {
            Some((user, password)) => (Some(percent_decode(user)?), Some(percent_decode(password)?)),
            None => (Some(percent_decode(userinfo)?), None),
        },
    };
    let (host, port) = if let Some(bracketed) = hostport.strip_prefix('[') {
        let (host, after) = bracketed.split_once(']').context("the MQTT URL has an unclosed [")?;
        (host, after.strip_prefix(':'))
    } else {
        match hostport.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (hostport, None),
        }
    };
    if host.is_empty() {
        bail!("the MQTT URL has no host");
    }
    let port = match port {
        Some(port) => port.parse().with_context(|| format!("the MQTT URL's port {port:?} is not a number"))?,
        None if tls => 8883,
        None => 1883,
    };
    Ok(BrokerUrl { host: host.to_owned(), port, user, password, tls })
}

pub fn parse_command(payload: &[u8]) -> Option<LocalCommand> {
    let text = std::str::from_utf8(payload).ok()?.trim().to_ascii_lowercase();
    Some(match text.as_str() {
        "play" => LocalCommand::Play,
        "pause" => LocalCommand::Pause,
        "stop" => LocalCommand::Stop,
        "next" => LocalCommand::Next,
        "previous" => LocalCommand::Previous,
        _ => return None,
    })
}

/// `time` as RFC 3339 in UTC, to the second.
pub fn rfc3339(time: SystemTime) -> String {
    let secs = time.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let (days, rem) = ((secs / 86400) as i64, secs % 86400);
    // Howard Hinnant's civil_from_days.
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z", rem / 3600, rem / 60 % 60, rem % 60)
}

pub fn state_payload(now: &NowPlaying, at: SystemTime) -> String {
    json!({
        "state": now.state,
        "title": now.title,
        "artist": now.artists.join(", "),
        "album": now.album,
        "image": now.image,
        "duration": now.duration_ms / 1000,
        "position": now.position_ms / 1000,
        "position_updated_at": rfc3339(at),
        "casting": now.casting,
    })
    .to_string()
}

/// Where things are published, and as what device.
#[derive(Clone, Debug)]
pub struct Topics {
    pub prefix: String,
    /// Empty: no discovery.
    pub discovery_prefix: String,
    pub device_id: String,
    pub device_name: String,
}

impl Topics {
    fn availability(&self) -> String {
        format!("{}/availability", self.prefix)
    }
    fn state(&self) -> String {
        format!("{}/state", self.prefix)
    }
    fn command(&self) -> String {
        format!("{}/command", self.prefix)
    }
}

/// Home Assistant discovery configurations: (topic, JSON), to be published retained.
pub fn discovery(topics: &Topics) -> Vec<(String, String)> {
    if topics.discovery_prefix.is_empty() {
        return Vec::new();
    }
    let id = &topics.device_id;
    let device = json!({
        "identifiers": [format!("tidal-caster-{id}")],
        "name": topics.device_name,
        "model": "tidal-caster",
        "sw_version": env!("CARGO_PKG_VERSION"),
    });
    let entity = |component: &str, object: &str, name: &str, extra: Value| {
        let mut config = json!({
            "name": name,
            "unique_id": format!("tidal-caster-{id}-{object}"),
            "availability_topic": topics.availability(),
            "device": device,
        });
        config.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        (format!("{}/{component}/{id}/{object}/config", topics.discovery_prefix), config.to_string())
    };
    let mut configs = vec![
        entity("sensor", "state", "State", json!({
            "state_topic": topics.state(),
            "value_template": "{{ value_json.state }}",
            "json_attributes_topic": topics.state(),
            "icon": "mdi:music",
        })),
        entity("sensor", "title", "Title", json!({
            "state_topic": topics.state(),
            "value_template": "{{ value_json.title }}",
            "icon": "mdi:music-note",
        })),
    ];
    for (command, name, icon) in [
        ("play", "Play", "mdi:play"),
        ("pause", "Pause", "mdi:pause"),
        ("next", "Next", "mdi:skip-next"),
        ("previous", "Previous", "mdi:skip-previous"),
        ("stop", "Stop", "mdi:stop"),
    ] {
        configs.push(entity("button", command, name, json!({
            "command_topic": topics.command(),
            "payload_press": command,
            "icon": icon,
        })));
    }
    configs
}

fn tls_config() -> anyhow::Result<TlsConfiguration> {
    let roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConfiguration::Rustls(Arc::new(config)))
}

/// The running MQTT connection.
pub struct Mqtt {
    client: AsyncClient,
    state: watch::Sender<NowPlaying>,
    topics: Topics,
    poller: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Mqtt {
    /// What is playing now; published at once when connected, and again on every reconnect.
    pub fn publish_state(&self, now: NowPlaying) {
        self.state.send_replace(now);
    }

    /// Says `offline` and disconnects, waiting a little for it to go out.
    pub async fn stop(&self) {
        let _ = self.client.publish(self.topics.availability(), QoS::AtLeastOnce, true, "offline").await;
        let _ = self.client.disconnect().await;
        let poller = self.poller.lock().unwrap().take();
        if let Some(poller) = poller {
            let _ = tokio::time::timeout(Duration::from_secs(2), poller).await;
        }
    }
}

/// Connects (and reconnects, for ever) in the background. Commands go to `events`.
pub fn start(url: &BrokerUrl, topics: Topics, events: UnboundedSender<control::Event>) -> anyhow::Result<Mqtt> {
    let mut options = MqttOptions::new(format!("tidal-caster-{}", topics.device_id), url.host.clone(), url.port);
    options.set_keep_alive(Duration::from_secs(30));
    options.set_max_packet_size(64 * 1024, 64 * 1024);
    options.set_last_will(LastWill::new(topics.availability(), "offline", QoS::AtLeastOnce, true));
    if let Some(user) = &url.user {
        options.set_credentials(user.clone(), url.password.clone().unwrap_or_default());
    }
    if url.tls {
        options.set_transport(Transport::tls_with_config(tls_config()?));
    }
    let (client, mut eventloop) = AsyncClient::new(options, 64);
    let (state, mut state_rx) = watch::channel(NowPlaying { state: "idle", ..Default::default() });
    let connected = Arc::new(Notify::new());

    // Polls the connection, which is what makes it go, and hands commands on.
    let poller = {
        let connected = connected.clone();
        let command_topic = topics.command();
        let broker = format!("{url:?}");
        tokio::spawn(async move {
            let mut up = false;
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        tracing::info!(broker, "MQTT connected");
                        up = true;
                        connected.notify_one();
                    }
                    Ok(Event::Incoming(Packet::Publish(publish))) if publish.topic == command_topic => {
                        if publish.retain {
                            tracing::debug!("ignored a retained MQTT command");
                        } else if let Some(command) = parse_command(&publish.payload) {
                            let _ = events.send(control::Event::Local(command));
                        } else {
                            tracing::warn!(payload = %String::from_utf8_lossy(&publish.payload), "unknown MQTT command");
                        }
                    }
                    Ok(Event::Outgoing(rumqttc::Outgoing::Disconnect)) => break,
                    Ok(_) => {}
                    Err(e) => {
                        if up {
                            tracing::warn!(broker, "MQTT connection lost: {e}");
                        } else {
                            tracing::warn!(broker, "MQTT connection failed: {e}");
                        }
                        up = false;
                        tokio::time::sleep(RECONNECT_DELAY).await;
                    }
                }
            }
        })
    };

    // Publishes: everything on (re)connect, the state when it changes.
    {
        let client = client.clone();
        let topics = topics.clone();
        tokio::spawn(async move {
            let publish = |topic: String, payload: String| {
                let client = client.clone();
                async move {
                    if let Err(e) = client.publish(topic, QoS::AtLeastOnce, true, payload).await {
                        tracing::warn!("MQTT publish failed: {e}");
                    }
                }
            };
            loop {
                tokio::select! {
                    _ = connected.notified() => {
                        publish(topics.availability(), "online".to_owned()).await;
                        for (topic, config) in discovery(&topics) {
                            publish(topic, config).await;
                        }
                        let now = state_rx.borrow_and_update().clone();
                        publish(topics.state(), state_payload(&now, SystemTime::now())).await;
                        if let Err(e) = client.subscribe(topics.command(), QoS::AtLeastOnce).await {
                            tracing::warn!("MQTT subscribe failed: {e}");
                        }
                    }
                    changed = state_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        let now = state_rx.borrow_and_update().clone();
                        publish(topics.state(), state_payload(&now, SystemTime::now())).await;
                    }
                }
            }
        });
    }
    Ok(Mqtt { client, state, topics, poller: std::sync::Mutex::new(Some(poller)) })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topics() -> Topics {
        Topics {
            prefix: "tc".into(),
            discovery_prefix: "homeassistant".into(),
            device_id: "abc123".into(),
            device_name: "Living room".into(),
        }
    }

    #[test]
    fn urls() {
        let url = parse_url("mqtt://user:pa%40ss@broker.example:1884").unwrap();
        assert_eq!((url.host.as_str(), url.port, url.tls), ("broker.example", 1884, false));
        assert_eq!((url.user.as_deref(), url.password.as_deref()), (Some("user"), Some("pa@ss")));
        assert_eq!(format!("{url:?}"), "mqtt://broker.example:1884");

        let url = parse_url("mqtts://broker.example/").unwrap();
        assert_eq!((url.port, url.tls, url.user, url.password), (8883, true, None, None));
        let url = parse_url("mqtt://user@[2001:db8::1]").unwrap();
        assert_eq!((url.host.as_str(), url.port, url.user.as_deref()), ("2001:db8::1", 1883, Some("user")));
        let url = parse_url("mqtt://u:p:q@[2001:db8::1]:1885").unwrap();
        assert_eq!((url.host.as_str(), url.port, url.password.as_deref()), ("2001:db8::1", 1885, Some("p:q")));

        for bad in ["http://broker.example", "broker.example:1883", "mqtt://", "mqtt://h:x", "mqtt://h/topic", "mqtt://u:%zz@h"] {
            assert!(parse_url(bad).is_err(), "{bad}");
        }
        let error = parse_url("ws://broker.example").unwrap_err().to_string();
        assert!(error.contains("mqtt://"), "{error}");
    }

    #[test]
    fn commands() {
        assert_eq!(parse_command(b"pause"), Some(LocalCommand::Pause));
        assert_eq!(parse_command(b"  Next\n"), Some(LocalCommand::Next));
        assert_eq!(parse_command(b"PREVIOUS"), Some(LocalCommand::Previous));
        assert_eq!(parse_command(b"play"), Some(LocalCommand::Play));
        assert_eq!(parse_command(b"stop"), Some(LocalCommand::Stop));
        assert_eq!(parse_command(b"volume_up"), None);
        assert_eq!(parse_command(&[0xff, 0xfe]), None);
    }

    #[test]
    fn timestamps() {
        let at = |secs| rfc3339(UNIX_EPOCH + Duration::from_secs(secs));
        assert_eq!(at(0), "1970-01-01T00:00:00Z");
        assert_eq!(at(951782400), "2000-02-29T00:00:00Z");
        assert_eq!(at(1709251199), "2024-02-29T23:59:59Z");
        assert_eq!(at(1735689600), "2025-01-01T00:00:00Z");
        assert_eq!(at(4107542400), "2100-03-01T00:00:00Z");
        assert_eq!(at(1795913345), "2026-11-29T00:49:05Z");
        assert_eq!(at(253402300799), "9999-12-31T23:59:59Z");
    }

    #[test]
    fn state() {
        let now = NowPlaying {
            state: "playing",
            title: "Song".into(),
            artists: vec!["A".into(), "B".into()],
            album: "Album".into(),
            image: "https://img.example/h.jpg".into(),
            duration_ms: 215999,
            position_ms: 61500,
            casting: true,
        };
        let payload: Value = serde_json::from_str(&state_payload(&now, UNIX_EPOCH + Duration::from_secs(1735689600))).unwrap();
        assert_eq!(
            payload,
            json!({"state": "playing", "title": "Song", "artist": "A, B", "album": "Album",
                "image": "https://img.example/h.jpg", "duration": 215, "position": 61,
                "position_updated_at": "2025-01-01T00:00:00Z", "casting": true})
        );
    }

    #[test]
    fn discovery_configs() {
        let configs = discovery(&topics());
        let names: Vec<&str> = configs.iter().map(|(topic, _)| topic.as_str()).collect();
        assert_eq!(
            names,
            [
                "homeassistant/sensor/abc123/state/config",
                "homeassistant/sensor/abc123/title/config",
                "homeassistant/button/abc123/play/config",
                "homeassistant/button/abc123/pause/config",
                "homeassistant/button/abc123/next/config",
                "homeassistant/button/abc123/previous/config",
                "homeassistant/button/abc123/stop/config",
            ]
        );
        let configs: Vec<Value> = configs.iter().map(|(_, json)| serde_json::from_str(json).unwrap()).collect();
        for config in &configs {
            assert_eq!(config["availability_topic"], "tc/availability");
            assert_eq!(config["device"]["identifiers"], json!(["tidal-caster-abc123"]));
            assert_eq!(config["device"]["name"], "Living room");
        }
        let unique: Vec<&str> = configs.iter().map(|c| c["unique_id"].as_str().unwrap()).collect();
        assert_eq!(unique[0], "tidal-caster-abc123-state");
        assert_eq!(unique[3], "tidal-caster-abc123-pause");
        let mut deduplicated = unique.clone();
        deduplicated.sort();
        deduplicated.dedup();
        assert_eq!(deduplicated.len(), unique.len());

        assert_eq!(configs[0]["state_topic"], "tc/state");
        assert_eq!(configs[0]["json_attributes_topic"], "tc/state");
        assert_eq!(configs[0]["value_template"], "{{ value_json.state }}");
        assert_eq!(configs[1]["value_template"], "{{ value_json.title }}");
        for (config, command) in configs[2..].iter().zip(["play", "pause", "next", "previous", "stop"]) {
            assert_eq!(config["command_topic"], "tc/command");
            assert_eq!(config["payload_press"], command);
            assert_eq!(parse_command(config["payload_press"].as_str().unwrap().as_bytes()), Some(match command {
                "play" => LocalCommand::Play,
                "pause" => LocalCommand::Pause,
                "next" => LocalCommand::Next,
                "previous" => LocalCommand::Previous,
                _ => LocalCommand::Stop,
            }));
        }

        assert!(discovery(&Topics { discovery_prefix: String::new(), ..topics() }).is_empty());
    }

    /// Against a real broker: `MQTT_TEST_URL=mqtt://127.0.0.1:1883 cargo test -- --ignored`.
    #[tokio::test]
    #[ignore]
    async fn against_a_broker() {
        let url = parse_url(&std::env::var("MQTT_TEST_URL").unwrap_or("mqtt://127.0.0.1:1883".into())).unwrap();
        let prefix = format!("tc-test-{}", rand::random::<u32>());
        let topics = Topics { prefix: prefix.clone(), discovery_prefix: format!("{prefix}-ha"), ..topics() };

        // An observer, subscribed before the receiver connects.
        let mut options = MqttOptions::new(format!("{prefix}-observer"), url.host.clone(), url.port);
        options.set_max_packet_size(64 * 1024, 64 * 1024);
        let (observer, mut observer_loop) = AsyncClient::new(options, 16);
        observer.subscribe(format!("{prefix}/#"), QoS::AtLeastOnce).await.unwrap();
        observer.subscribe(format!("{prefix}-ha/#"), QoS::AtLeastOnce).await.unwrap();
        let (seen_tx, mut seen) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                match observer_loop.poll().await {
                    Ok(Event::Incoming(Packet::Publish(p))) => {
                        let _ = seen_tx.send((p.topic, p.retain, String::from_utf8_lossy(&p.payload).into_owned()));
                    }
                    Ok(_) => {}
                    Err(e) => panic!("observer: {e}"),
                }
            }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;

        let (events_tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        let mqtt = start(&url, topics.clone(), events_tx).unwrap();
        let mut next = async || tokio::time::timeout(Duration::from_secs(5), seen.recv()).await.unwrap().unwrap();

        assert_eq!(next().await, (format!("{prefix}/availability"), false, "online".to_owned()));
        for (topic, config) in discovery(&topics) {
            assert_eq!(next().await, (topic, false, config));
        }
        let (topic, _, state) = next().await;
        assert_eq!(topic, format!("{prefix}/state"));
        assert_eq!(serde_json::from_str::<Value>(&state).unwrap()["state"], "idle");

        mqtt.publish_state(NowPlaying { state: "playing", title: "Song".into(), casting: true, ..Default::default() });
        let (topic, _, state) = next().await;
        assert_eq!(topic, format!("{prefix}/state"));
        let state: Value = serde_json::from_str(&state).unwrap();
        assert_eq!((state["state"].as_str(), state["title"].as_str()), (Some("playing"), Some("Song")));

        observer.publish(topics.command(), QoS::AtLeastOnce, false, " Pause ").await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv()).await.unwrap().unwrap();
        assert!(matches!(event, control::Event::Local(LocalCommand::Pause)));
        let _ = next().await; // the command itself, seen by the observer

        mqtt.stop().await;
        assert_eq!(next().await, (format!("{prefix}/availability"), false, "offline".to_owned()));

        // What a newcomer finds: retained availability, discovery and state.
        let mut options = MqttOptions::new(format!("{prefix}-late"), url.host.clone(), url.port);
        options.set_max_packet_size(64 * 1024, 64 * 1024);
        let (late, mut late_loop) = AsyncClient::new(options, 16);
        late.subscribe(format!("{prefix}/#"), QoS::AtLeastOnce).await.unwrap();
        late.subscribe(format!("{prefix}-ha/#"), QoS::AtLeastOnce).await.unwrap();
        let mut retained = std::collections::BTreeMap::new();
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(Event::Incoming(Packet::Publish(p))) = late_loop.poll().await {
                    assert!(p.retain, "{}", p.topic);
                    retained.insert(p.topic, String::from_utf8_lossy(&p.payload).into_owned());
                }
            }
        })
        .await;
        assert_eq!(retained.get(&format!("{prefix}/availability")).map(String::as_str), Some("offline"));
        assert!(retained[&format!("{prefix}/state")].contains("\"Song\""));
        assert_eq!(retained.keys().filter(|t| t.starts_with(&format!("{prefix}-ha/"))).count(), 7);
        assert!(!retained.contains_key(&topics.command()));

        // Clean up the retained messages.
        for topic in retained.keys() {
            late.publish(topic.clone(), QoS::AtLeastOnce, true, Vec::new()).await.unwrap();
        }
        let _ = tokio::time::timeout(Duration::from_secs(1), async { loop { let _ = late_loop.poll().await; } }).await;
    }
}
