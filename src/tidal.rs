//! TIDAL's HTTP side: exchanging the app's token for one this device may stream with, and
//! turning a track id into a stream URL.

use std::sync::Mutex;
use std::time::Duration;

use base64::Engine;
use serde_json::Value;

pub const USER_AGENT: &str = "TidalConnect/1.1.3";

#[derive(Clone, Debug, PartialEq, Default)]
pub struct HttpRequest {
    pub method: &'static str,
    pub url: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Option<String>,
    pub form: Option<Vec<(String, String)>>,
}

/// `status` 0: the request never got an answer; `body` then holds the reason.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
}

pub trait Http: Send + Sync {
    fn send(&self, request: &HttpRequest) -> HttpResponse;
}

pub struct UreqHttp {
    agent: ureq::Agent,
}

impl UreqHttp {
    pub fn new() -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(15)))
            .user_agent(USER_AGENT)
            .build()
            .new_agent();
        Self { agent }
    }

    fn once(&self, r: &HttpRequest) -> Result<HttpResponse, ureq::Error> {
        macro_rules! decorate {
            ($b:expr) => {{
                let mut b = $b;
                for (k, v) in &r.query {
                    b = b.query(k, v);
                }
                for (k, v) in &r.headers {
                    b = b.header(k.as_str(), v.as_str());
                }
                b
            }};
        }
        let mut response = match r.method {
            "GET" => decorate!(self.agent.get(&r.url)).call()?,
            "DELETE" => decorate!(self.agent.delete(&r.url)).call()?,
            method => {
                let b = decorate!(if method == "PUT" { self.agent.put(&r.url) } else { self.agent.post(&r.url) });
                match &r.form {
                    Some(form) => b.send_form(form.iter().map(|(k, v)| (k.as_str(), v.as_str())))?,
                    None => b.send(r.body.as_deref().unwrap_or(""))?,
                }
            }
        };
        let status = response.status().as_u16();
        let body = response.body_mut().read_to_string().unwrap_or_default();
        Ok(HttpResponse { status, body })
    }
}

impl Http for UreqHttp {
    /// Tries three times when the server cannot be reached; an HTTP status is an answer.
    fn send(&self, request: &HttpRequest) -> HttpResponse {
        let mut reason = String::new();
        for attempt in 0..3 {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(500));
            }
            match self.once(request) {
                Ok(response) => return response,
                Err(e) => reason = e.to_string(),
            }
        }
        HttpResponse { status: 0, body: reason }
    }
}

/// The `contentServerInfo` the app sends with a queue: where to resolve tracks and with
/// which token.
#[derive(Clone, PartialEq, Default)]
pub struct ServerInfo {
    pub server_url: String,
    pub app_token: String,
    pub oauth_url: String,
    pub form: Vec<(String, String)>,
    pub query: Vec<(String, String)>,
}

impl std::fmt::Debug for ServerInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the token.
        write!(f, "ServerInfo({})", self.server_url)
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn lower_keyed(v: &Value) -> Vec<(String, String)> {
    v.as_object()
        .map(|o| o.iter().map(|(k, v)| (k.to_lowercase(), text(v))).collect())
        .unwrap_or_default()
}

impl ServerInfo {
    pub fn from_json(j: &Value) -> Self {
        let auth = &j["authInfo"];
        let oauth = &auth["oauthServerInfo"];
        let header = auth["headerAuth"].as_str().unwrap_or("");
        let app_token = match header.find("Bearer ") {
            Some(at) => header[at + 7..].to_owned(),
            None if !header.is_empty() => header.to_owned(),
            None => text(&oauth["authInfo"]["oauthParameters"]["accessToken"]),
        };
        Self {
            server_url: text(&j["serverUrl"]),
            app_token,
            oauth_url: text(&oauth["serverUrl"]),
            form: lower_keyed(&oauth["formParameters"]),
            query: lower_keyed(&j["queryParameters"]),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Codec {
    Flac,
    Aac,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Track {
    pub url: String,
    pub codec: Codec,
    /// `{"audioMode":…,"audioQuality":…}` as text; the app shows the quality from it.
    pub custom_data: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResolveError {
    pub status: u16,
    pub body: String,
    /// This track cannot be played but the next one might: move on instead of stopping.
    pub skip: bool,
}

fn sub_status(body: &str) -> Option<i64> {
    let j: Value = serde_json::from_str(body).ok()?;
    j.get("sub_status").or_else(|| j.get("subStatus"))?.as_i64()
}

pub struct Resolver {
    http: std::sync::Arc<dyn Http>,
    client_id: String,
    /// (app token, the stream token it was exchanged for)
    switched: Mutex<Option<(String, String)>>,
}

impl Resolver {
    pub fn new(http: std::sync::Arc<dyn Http>, client_id: String) -> Self {
        Self { http, client_id, switched: Mutex::new(None) }
    }

    fn switch_token(&self, si: &ServerInfo) -> Result<String, ResolveError> {
        let mut form = vec![
            ("access_token".to_owned(), si.app_token.clone()),
            ("client_id".to_owned(), self.client_id.clone()),
        ];
        for (k, v) in &si.form {
            if !form.iter().any(|(have, _)| have == k) {
                form.push((k.clone(), v.clone()));
            }
        }
        let response = self.http.send(&HttpRequest {
            method: "POST",
            url: si.oauth_url.clone(),
            form: Some(form),
            ..Default::default()
        });
        if response.status != 200 {
            tracing::warn!(status = response.status, "token switch refused");
            return Err(ResolveError { status: response.status, body: response.body, skip: false });
        }
        let token = serde_json::from_str::<Value>(&response.body)
            .ok()
            .and_then(|j| j["access_token"].as_str().map(str::to_owned))
            .ok_or_else(|| ResolveError { status: 99, body: "token response without access_token".into(), skip: false })?;
        *self.switched.lock().unwrap() = Some((si.app_token.clone(), token.clone()));
        Ok(token)
    }

    fn playback_info(&self, si: &ServerInfo, token: &str, media_id: &str) -> HttpResponse {
        let mut query = vec![
            ("assetpresentation".to_owned(), "FULL".to_owned()),
            ("playbackmode".to_owned(), "STREAM".to_owned()),
        ];
        for (k, v) in &si.query {
            if query.iter().any(|(have, _)| have == k) {
                continue;
            }
            let upper = k == "audioquality" || k == "audiomode";
            query.push((k.clone(), if upper { v.to_uppercase() } else { v.clone() }));
        }
        self.http.send(&HttpRequest {
            method: "GET",
            url: format!("{}/tracks/{media_id}/playbackinfopostpaywall", si.server_url),
            query,
            headers: vec![("authorization".to_owned(), format!("Bearer {token}"))],
            ..Default::default()
        })
    }

    pub fn resolve(&self, si: &ServerInfo, media_id: &str) -> Result<Track, ResolveError> {
        if si.app_token.is_empty() {
            return Err(ResolveError { status: 99, body: "the app sent no access token".into(), skip: false });
        }
        let cached = self.switched.lock().unwrap().clone().filter(|(app, _)| *app == si.app_token).map(|(_, t)| t);
        let was_cached = cached.is_some();
        let token = match cached {
            Some(token) => token,
            None => self.switch_token(si)?,
        };
        let mut response = self.playback_info(si, &token, media_id);
        if response.status == 401 && was_cached {
            // TIDAL withdraws a stream token when the account plays somewhere else.
            tracing::info!("cached stream token refused (HTTP 401), switching the token again");
            *self.switched.lock().unwrap() = None;
            let token = self.switch_token(si)?;
            response = self.playback_info(si, &token, media_id);
        }
        if response.status != 200 {
            let sub = sub_status(&response.body);
            let client_error = (400..500).contains(&response.status);
            if client_error && matches!(sub, Some(11001..=11003)) {
                *self.switched.lock().unwrap() = None;
            }
            tracing::warn!(status = response.status, ?sub, media_id, "playbackinfo refused");
            let skip = client_error && matches!(sub, Some(4005 | 4007));
            return Err(ResolveError { status: response.status, body: response.body, skip });
        }
        parse_playback_info(&response.body)
    }
}

pub fn parse_playback_info(body: &str) -> Result<Track, ResolveError> {
    let unusable = |why: &str| ResolveError { status: 99, body: why.to_owned(), skip: true };
    let j: Value = serde_json::from_str(body).map_err(|_| unusable("playbackinfo is not JSON"))?;
    let manifest = j["manifest"].as_str().ok_or_else(|| unusable("playbackinfo without a manifest"))?;
    tracing::info!(track = %j["trackId"], quality = %j["audioQuality"], mode = %j["audioMode"],
        mime = %j["manifestMimeType"], "playbackinfo");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(manifest.trim())
        .map_err(|_| unusable("manifest is not base64"))?;
    // Anything but the JSON manifest (DASH, for hi-res) is not something this plays.
    let m: Value = serde_json::from_slice(&decoded).map_err(|_| unusable("unsupported manifest type"))?;
    let codec = match m["codecs"].as_str().unwrap_or("") {
        "flac" => Codec::Flac,
        "mp4a.40.2" => Codec::Aac,
        other => return Err(unusable(&format!("unsupported codec {other:?}"))),
    };
    if !matches!(m["encryptionType"].as_str(), None | Some("NONE")) {
        return Err(unusable("encrypted stream"));
    }
    let url = m["urls"][0].as_str().ok_or_else(|| unusable("manifest without a URL"))?.to_owned();
    let custom_data = serde_json::json!({
        "audioMode": j["audioMode"].as_str().unwrap_or(""),
        "audioQuality": j["audioQuality"].as_str().unwrap_or(""),
    })
    .to_string();
    Ok(Track { url, codec, custom_data })
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::sync::Arc;

    /// Answers requests from a script, in order, and records them.
    #[derive(Default)]
    pub struct Scripted {
        pub answers: Mutex<Vec<HttpResponse>>,
        pub seen: Mutex<Vec<HttpRequest>>,
    }

    impl Http for Scripted {
        fn send(&self, request: &HttpRequest) -> HttpResponse {
            self.seen.lock().unwrap().push(request.clone());
            self.answers.lock().unwrap().remove(0)
        }
    }

    fn ok(body: String) -> HttpResponse {
        HttpResponse { status: 200, body }
    }

    pub fn playback_info(codecs: &str) -> String {
        let manifest = serde_json::json!({"mimeType": "audio/flac", "codecs": codecs, "encryptionType": "NONE",
            "urls": ["https://cdn.example/track.flac"]});
        serde_json::json!({"trackId": 1, "audioMode": "STEREO", "audioQuality": "LOSSLESS",
            "manifestMimeType": "application/vnd.tidal.bts",
            "manifest": base64::engine::general_purpose::STANDARD.encode(manifest.to_string())})
        .to_string()
    }

    fn server_info() -> ServerInfo {
        ServerInfo::from_json(&serde_json::json!({
            "serverUrl": "https://api.example/v1",
            "authInfo": {"headerAuth": "Bearer APP", "oauthServerInfo": {
                "serverUrl": "https://auth.example/token",
                "formParameters": {"grant_type": "switch_client", "scope": "r_usr"}}},
            "queryParameters": {"audioQuality": "lossless"}}))
    }

    #[test]
    fn switches_the_token_then_resolves_and_reuses_the_token() {
        let http = Arc::new(Scripted::default());
        *http.answers.lock().unwrap() =
            vec![ok(r#"{"access_token":"STREAM"}"#.into()), ok(playback_info("flac")), ok(playback_info("mp4a.40.2"))];
        let resolver = Resolver::new(http.clone(), "CLIENT".into());

        let track = resolver.resolve(&server_info(), "42").unwrap();
        assert_eq!(track.url, "https://cdn.example/track.flac");
        assert_eq!(track.codec, Codec::Flac);
        assert_eq!(track.custom_data, r#"{"audioMode":"STEREO","audioQuality":"LOSSLESS"}"#);
        assert_eq!(resolver.resolve(&server_info(), "43").unwrap().codec, Codec::Aac);

        let seen = http.seen.lock().unwrap();
        assert_eq!(seen.len(), 3, "one switch, two lookups");
        let form = seen[0].form.as_ref().unwrap();
        for pair in [("access_token", "APP"), ("client_id", "CLIENT"), ("grant_type", "switch_client"), ("scope", "r_usr")] {
            assert!(form.contains(&(pair.0.to_owned(), pair.1.to_owned())), "{pair:?}");
        }
        assert_eq!(seen[1].url, "https://api.example/v1/tracks/42/playbackinfopostpaywall");
        assert_eq!(seen[1].headers, vec![("authorization".to_owned(), "Bearer STREAM".to_owned())]);
        assert!(seen[1].query.contains(&("audioquality".to_owned(), "LOSSLESS".to_owned())));
        assert!(seen[1].query.contains(&("playbackmode".to_owned(), "STREAM".to_owned())));
    }

    #[test]
    fn a_refused_cached_token_is_switched_again_once() {
        let http = Arc::new(Scripted::default());
        let refused = HttpResponse { status: 401, body: r#"{"status":401,"subStatus":4006}"#.into() };
        *http.answers.lock().unwrap() = vec![
            ok(r#"{"access_token":"ONE"}"#.into()),
            ok(playback_info("flac")),
            refused.clone(),
            ok(r#"{"access_token":"TWO"}"#.into()),
            ok(playback_info("flac")),
            // A token that was just switched and is refused is not retried.
            refused.clone(),
            ok(r#"{"access_token":"THREE"}"#.into()),
            refused,
        ];
        let resolver = Resolver::new(http.clone(), "CLIENT".into());
        resolver.resolve(&server_info(), "1").unwrap();
        resolver.resolve(&server_info(), "2").unwrap();
        let error = resolver.resolve(&server_info(), "3").unwrap_err();
        assert_eq!((error.status, error.skip), (401, false));
        assert!(http.answers.lock().unwrap().is_empty());
        assert_eq!(http.seen.lock().unwrap()[4].headers[0].1, "Bearer TWO");
    }

    #[test]
    fn a_new_app_token_is_switched_afresh() {
        let http = Arc::new(Scripted::default());
        *http.answers.lock().unwrap() = vec![
            ok(r#"{"access_token":"ONE"}"#.into()),
            ok(playback_info("flac")),
            ok(r#"{"access_token":"TWO"}"#.into()),
            ok(playback_info("flac")),
        ];
        let resolver = Resolver::new(http.clone(), "CLIENT".into());
        resolver.resolve(&server_info(), "1").unwrap();
        let mut other = server_info();
        other.app_token = "APP2".into();
        resolver.resolve(&other, "1").unwrap();
        assert_eq!(http.seen.lock().unwrap()[3].headers[0].1, "Bearer TWO");
    }

    #[test]
    fn unplayable_tracks_are_skipped() {
        let http = Arc::new(Scripted::default());
        *http.answers.lock().unwrap() = vec![
            ok(r#"{"access_token":"ONE"}"#.into()),
            HttpResponse { status: 401, body: r#"{"status":401,"subStatus":4005}"#.into() },
            ok(playback_info("mp4a.40.5")),
            ok(serde_json::json!({"manifest": base64::engine::general_purpose::STANDARD.encode("<MPD/>")}).to_string()),
            HttpResponse { status: 500, body: String::new() },
        ];
        let resolver = Resolver::new(http, "CLIENT".into());
        assert!(resolver.resolve(&server_info(), "1").unwrap_err().skip, "not available");
        assert!(resolver.resolve(&server_info(), "2").unwrap_err().skip, "HE-AAC");
        assert!(resolver.resolve(&server_info(), "3").unwrap_err().skip, "DASH");
        assert!(!resolver.resolve(&server_info(), "4").unwrap_err().skip, "server error");
    }

    #[test]
    fn the_token_comes_from_the_oauth_parameters_without_a_header() {
        let si = ServerInfo::from_json(&serde_json::json!({"serverUrl": "u", "authInfo": {"oauthServerInfo":
            {"authInfo": {"oauthParameters": {"accessToken": "T"}}}}}));
        assert_eq!(si.app_token, "T");
        assert_eq!(format!("{si:?}"), "ServerInfo(u)");
    }
}
