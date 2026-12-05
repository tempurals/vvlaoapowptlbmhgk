//! Server-brokered voice sessions: the models this server can start, and the provider calls that return a WebRTC
//! SDP answer or a WebSocket ephemeral token.
//!
//! The engine list mirrors `@opencode/ai`'s realtime engines. Offered models are the configured `realtime` models of
//! the provider that would start them; a provider without a credential is left out rather than listed unavailable.

use axum::Json;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{App, Shared};

const OPENAI_BASE_URL: &str = "https://api.openai.com/v1";
const XAI_BASE_URL: &str = "https://api.x.ai/v1";
const GOOGLE_BASE_URL: &str = "https://generativelanguage.googleapis.com/v1beta";
const GOOGLE_WS_URL: &str = "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContentConstrained";

const OPENAI_LIVE: &str = "openai-live";
const OPENAI_REALTIME: &str = "openai-realtime";
const XAI_REALTIME: &str = "xai-realtime";
const GEMINI_LIVE: &str = "gemini-live";

struct Engine {
    id: &'static str,
    provider: &'static str,
    /// The models.dev API this engine speaks, which decides the catalog voices it offers.
    api: &'static str,
    transports: &'static [&'static str],
}

const ENGINES: &[Engine] = &[
    Engine { id: OPENAI_LIVE, provider: "openai", api: "live", transports: &["webrtc"] },
    Engine { id: OPENAI_REALTIME, provider: "openai", api: "realtime", transports: &["webrtc", "websocket"] },
    Engine { id: XAI_REALTIME, provider: "xai", api: "realtime", transports: &["websocket"] },
    Engine { id: GEMINI_LIVE, provider: "google", api: "bidi-generate-content", transports: &["websocket"] },
];

/// One offered voice model: the engine that starts it, the provider whose credential does, and the configured model.
struct Offer {
    engine: &'static Engine,
    provider: String,
    model: String,
    name: String,
    /// The credential that starts the session; `None` lists the model unavailable.
    key: Option<String>,
    base_url: Option<String>,
    headers: Vec<(String, String)>,
}

/// A credential resolved for a provider: the token to send, where the engine starts, and any extra headers.
#[derive(Clone)]
pub(crate) struct Access {
    token: String,
    base_url: Option<String>,
    headers: Vec<(String, String)>,
}

/// `ExperimentalVoiceModelsOutput`.
pub(crate) async fn models(app: &App) -> Value {
    let offers = offers(app).await;
    let list: Vec<Value> = offers
        .iter()
        .map(|offer| {
            json!({
                "model": offer.model,
                "name": offer.name,
                "engine": offer.engine.id,
                "provider": offer.provider,
                "transports": offer.engine.transports,
                "available": offer.key.is_some(),
            })
        })
        .collect();
    let default = list.iter().find(|model| model["available"] == json!(true)).map(|model| model["model"].clone());
    let mut data = json!({ "models": list });
    if let Some(default) = default {
        data["default"] = default;
    }
    json!({ "data": data })
}

/// `POST /api/experimental/voice/session`: starts a session with the server's credential and returns its transport.
pub(crate) async fn session(app: &Shared, input: &Value) -> Response {
    let Some(model) = input.get("model").and_then(Value::as_str) else {
        return failure(Failure::Invalid("model is required".to_string()));
    };
    let Some(transport) = input.get("transport").filter(|transport| transport.is_object()) else {
        return failure(Failure::Invalid("transport is required".to_string()));
    };
    let Some(kind) = transport.get("type").and_then(Value::as_str) else {
        return failure(Failure::Invalid("transport.type is required".to_string()));
    };
    let offers = offers(app).await;
    let Some(offer) = offers.iter().find(|offer| offer.model == model) else {
        let listed = offers.iter().map(|offer| offer.model.as_str()).collect::<Vec<_>>().join(", ");
        let listed = if listed.is_empty() { "none".to_string() } else { listed };
        return failure(Failure::Invalid(format!("Unsupported voice model: {model}. This server lists {listed}.")));
    };
    if !offer.engine.transports.contains(&kind) {
        return failure(Failure::Invalid(format!(
            "{model} only supports {} transport",
            offer.engine.transports.join(", ")
        )));
    }
    if offer.key.is_none() {
        return failure(Failure::Unavailable {
            message: missing_key_message(offer.engine.id).to_string(),
            service: Some(offer.engine.provider.to_string()),
        });
    }
    if kind == "webrtc" && transport.get("sdp").and_then(Value::as_str).is_none() {
        return failure(Failure::Invalid("transport.sdp is required".to_string()));
    }
    let session = input.get("session").filter(|session| session.is_object()).cloned().unwrap_or_else(|| json!({}));
    let started = match offer.engine.id {
        OPENAI_LIVE => {
            let base = if offer.provider == "opencode" {
                offer.base_url.clone().unwrap_or_else(|| OPENAI_BASE_URL.to_string())
            } else {
                OPENAI_BASE_URL.to_string()
            };
            live(app, offer, &session, transport, &base).await
        }
        OPENAI_REALTIME if kind == "websocket" => {
            client_secret(
                app,
                offer,
                OPENAI_BASE_URL,
                Some(&session),
                Some(json!({
                    "anchor": "created_at",
                    "seconds": 60,
                })),
            )
            .await
        }
        OPENAI_REALTIME => realtime_call(app, offer, transport, &session, OPENAI_BASE_URL).await,
        XAI_REALTIME => client_secret(app, offer, XAI_BASE_URL, None, None).await,
        GEMINI_LIVE => gemini(app, offer, &session, GOOGLE_BASE_URL).await,
        _ => Err(Failure::Invalid(format!("Unsupported voice engine: {}", offer.engine.id))),
    };
    match started {
        Ok(transport) => Json(json!({ "data": { "transport": transport } })).into_response(),
        Err(error) => failure(error),
    }
}

/// Every offered model, in engine order: the configured realtime models of providers with a usable credential, and
/// the models.dev catalog's voices of providers without one, marked unavailable.
async fn offers(app: &App) -> Vec<Offer> {
    let config = app.config();
    let credentials = app.credentials.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    let catalog = { app.models_dev.read().unwrap_or_else(|poison| poison.into_inner()).clone() };
    let catalog = catalog.voices(&app.http).await;
    let mut offers = Vec::new();
    for engine in ENGINES {
        let found = source(&config, &credentials, engine);
        let provider =
            found.as_ref().map(|(provider, _)| provider.clone()).unwrap_or_else(|| engine.provider.to_string());
        let voices: Vec<&opencode_core::models_dev::Voice> = catalog
            .iter()
            .filter(|entry| entry.provider == provider)
            .flat_map(|entry| entry.voices.iter())
            .filter(|voice| voice.api == engine.api)
            .collect();
        match found {
            Some((_, access)) => {
                let Some(configured) = config.provider(&provider) else { continue };
                for model in configured.models.iter().filter(|model| model.model_type == "realtime") {
                    if !voices.is_empty() && !voices.iter().any(|voice| voice.id == model.id) {
                        continue;
                    }
                    offers.push(Offer {
                        engine,
                        provider: provider.clone(),
                        model: model.id.clone(),
                        name: model.name.clone(),
                        key: Some(access.token.clone()),
                        base_url: access.base_url.clone(),
                        headers: access.headers.clone(),
                    });
                }
            }
            None => {
                for voice in voices {
                    offers.push(Offer {
                        engine,
                        provider: provider.clone(),
                        model: voice.id.clone(),
                        name: voice.name.clone(),
                        key: None,
                        base_url: None,
                        headers: Vec::new(),
                    });
                }
            }
        }
    }
    offers
}

fn missing_key_message(engine: &str) -> &'static str {
    match engine {
        OPENAI_LIVE => {
            "GPT-Live needs an OpenAI API key (a stored key or OPENAI_API_KEY) or an OpenCode Console connection on the server. ChatGPT sign-in can't start voice sessions."
        }
        OPENAI_REALTIME => {
            "Voice needs an OpenAI API key on the server (a stored key or OPENAI_API_KEY). ChatGPT sign-in can't start voice sessions."
        }
        XAI_REALTIME => "Voice needs an xAI API key on the server (a stored key or XAI_API_KEY).",
        _ => {
            "Voice needs a Google API key on the server (a stored key, GEMINI_API_KEY, GOOGLE_GENERATIVE_AI_API_KEY, or GOOGLE_API_KEY)."
        }
    }
}

/// The provider that would start an engine: its own configured credential, or OpenCode's hosted GPT-Live.
fn source(config: &opencode_core::Config, credentials: &[Value], engine: &Engine) -> Option<(String, Access)> {
    if let Some(access) = access_for(config, credentials, engine.provider) {
        return Some((engine.provider.to_string(), access));
    }
    if engine.id != OPENAI_LIVE {
        return None;
    }
    access_for(config, credentials, "opencode").map(|access| ("opencode".to_string(), access))
}

/// A provider's API key on its own API, or an OpenCode Console key/sign-in on OpenCode's hosted GPT-Live.
pub(crate) fn access_for(config: &opencode_core::Config, credentials: &[Value], provider: &str) -> Option<Access> {
    let configured = config.provider(provider);
    let active =
        credentials.iter().find(|entry| entry["integrationID"] == json!(provider) && entry["active"] == json!(true));
    if provider == "opencode" {
        let base_url = configured.map(|provider| provider.base_url.clone());
        if let Some(entry) = active {
            let value = &entry["value"];
            let token = match value["type"].as_str() {
                Some("oauth") => value["access"].as_str(),
                _ => value["key"].as_str(),
            }?;
            let mut headers = Vec::new();
            if let Some(org) = value["metadata"]["orgID"].as_str() {
                headers.push(("x-opencode-org-id".to_string(), org.to_string()));
            }
            if let Some(base_url) = base_url {
                return Some(Access { token: token.to_string(), base_url: Some(base_url), headers });
            }
        }
        return configured.and_then(|provider| {
            provider.api_key.clone().map(|token| Access {
                token,
                base_url: Some(provider.base_url.clone()),
                headers: Vec::new(),
            })
        });
    }
    if let Some(entry) = active
        && let Some(token) = entry["value"]["key"].as_str()
    {
        return Some(Access { token: token.to_string(), base_url: None, headers: Vec::new() });
    }
    if let Some(token) = configured.and_then(|provider| provider.api_key.clone()) {
        return Some(Access { token, base_url: None, headers: Vec::new() });
    }
    // Tests must not pick up a developer machine's keys and change which models are offered.
    let names: &[&str] = if cfg!(test) {
        &[]
    } else {
        match provider {
            "openai" => &["OPENAI_API_KEY"],
            "xai" => &["XAI_API_KEY"],
            "google" => &["GEMINI_API_KEY", "GOOGLE_GENERATIVE_AI_API_KEY", "GOOGLE_API_KEY"],
            _ => &[],
        }
    };
    names.iter().find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty())).map(|token| Access {
        token,
        base_url: None,
        headers: Vec::new(),
    })
}

/// Claude-style session bodies: the caller's session fields with the model inserted last.
fn session_body(session: &Value, model: &str) -> Value {
    let mut body = session.as_object().cloned().unwrap_or_else(Map::new);
    body.insert("model".to_string(), json!(model));
    Value::Object(body)
}

/// openai-live: `POST {base}/live/sessions` answers `{transport:{sdp}}`.
async fn live(app: &Shared, offer: &Offer, session: &Value, transport: &Value, base: &str) -> Result<Value, Failure> {
    let body = json!({ "session": session_body(session, &offer.model), "transport": transport });
    let text = request_json(
        app,
        &format!("{}/live/sessions", base.trim_end_matches('/')),
        offer.key.as_deref().unwrap_or_default(),
        None,
        &offer.headers,
        &body,
    )
    .await?;
    let value: Value = serde_json::from_str(&text).map_err(|_| invalid_response(OPENAI_LIVE, &text))?;
    let sdp = value["transport"]["sdp"].as_str().ok_or_else(|| invalid_response(OPENAI_LIVE, &text))?;
    Ok(json!({ "type": "webrtc", "sdp": sdp }))
}

/// openai-realtime over WebRTC: `POST {base}/realtime/calls` with multipart `sdp` and `session` answers raw SDP.
async fn realtime_call(
    app: &Shared,
    offer: &Offer,
    transport: &Value,
    session: &Value,
    base: &str,
) -> Result<Value, Failure> {
    let dcid = transport.get("dcid").and_then(Value::as_u64);
    let query = dcid.map(|dcid| format!("?dcid={dcid}")).unwrap_or_default();
    let sdp = transport["sdp"].as_str().unwrap_or_default();
    let body = multipart(sdp, &session_body(session, &offer.model).to_string());
    let response = opencode_api::transport::fetch(
        app.http
            .post(format!("{}/realtime/calls{query}", base.trim_end_matches('/')))
            .bearer_auth(offer.key.as_deref().unwrap_or_default())
            .header("content-type", format!("multipart/form-data; boundary={MULTIPART_BOUNDARY}"))
            .timeout(Duration::from_secs(60))
            .body(body),
    )
    .await
    .map_err(|error| Failure::Unavailable { message: error.to_string(), service: Some("openai".to_string()) })?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(Failure::Unavailable {
            message: format!("{OPENAI_REALTIME} returned HTTP {status}: {}", truncate(&text)),
            service: Some("openai".to_string()),
        });
    }
    Ok(json!({ "type": "webrtc", "sdp": text }))
}

/// openai-realtime and xai-realtime ephemeral tokens: `POST {base}/realtime/client_secrets`.
async fn client_secret(
    app: &Shared,
    offer: &Offer,
    base: &str,
    session: Option<&Value>,
    expiry: Option<Value>,
) -> Result<Value, Failure> {
    let mut body = Map::new();
    if let Some(expiry) = expiry {
        body.insert("expires_after".to_string(), expiry);
    }
    if let Some(session) = session {
        body.insert("session".to_string(), session_body(session, &offer.model));
    }
    let text = request_json(
        app,
        &format!("{}/realtime/client_secrets", base.trim_end_matches('/')),
        offer.key.as_deref().unwrap_or_default(),
        None,
        &offer.headers,
        &Value::Object(body),
    )
    .await?;
    let value: Value = serde_json::from_str(&text).map_err(|_| invalid_response(offer.engine.id, &text))?;
    let token = value["value"].as_str().ok_or_else(|| invalid_response(offer.engine.id, &text))?;
    let expires_at = value["expires_at"].as_f64().ok_or_else(|| invalid_response(offer.engine.id, &text))?;
    let expires_at = if expires_at.fract() == 0.0 { json!(expires_at as i64) } else { json!(expires_at) };
    let scheme = if base.starts_with("https://") { "wss://" } else { "ws://" };
    let host = base.trim_start_matches("https://").trim_start_matches("http://");
    Ok(json!({
        "type": "websocket",
        "url": format!("{scheme}{host}/realtime?model={}", percent_encode(&offer.model)),
        "token": token,
        "expiresAt": expires_at,
    }))
}

/// gemini-live: `POST {base}/auth_tokens` answers `{name}` for the constrained websocket.
async fn gemini(app: &Shared, offer: &Offer, session: &Value, base: &str) -> Result<Value, Failure> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_millis() as u64).unwrap_or(0);
    let expires_at = now + 60_000;
    let setup = session_body(session, &format!("models/{}", offer.model));
    let body = json!({
        "uses": 1,
        "expireTime": is8601(now + 30 * 60_000),
        "newSessionExpireTime": is8601(expires_at),
        "bidiGenerateContentSetup": setup,
    });
    let url = format!("{}/auth_tokens", base.trim_end_matches('/'));
    let text = request_json(
        app,
        &url,
        offer.key.as_deref().unwrap_or_default(),
        Some("x-goog-api-key"),
        &offer.headers,
        &body,
    )
    .await?;
    let value: Value = serde_json::from_str(&text).map_err(|_| invalid_response(GEMINI_LIVE, &text))?;
    let token = value["name"].as_str().ok_or_else(|| invalid_response(GEMINI_LIVE, &text))?;
    Ok(json!({
        "type": "websocket",
        "url": GOOGLE_WS_URL,
        "token": token,
        "expiresAt": expires_at / 1000,
    }))
}

const MULTIPART_BOUNDARY: &str = "opencode-voice-boundary";

fn multipart(sdp: &str, session: &str) -> Vec<u8> {
    format!(
        "--{MULTIPART_BOUNDARY}\r\nContent-Disposition: form-data; name=\"sdp\"\r\n\r\n{sdp}\r\n--{MULTIPART_BOUNDARY}\r\nContent-Disposition: form-data; name=\"session\"\r\n\r\n{session}\r\n--{MULTIPART_BOUNDARY}--\r\n"
    )
    .into_bytes()
}

async fn request_json(
    app: &Shared,
    url: &str,
    key: &str,
    auth_header: Option<&str>,
    headers: &[(String, String)],
    body: &Value,
) -> Result<String, Failure> {
    let mut request = app.http.post(url).timeout(Duration::from_secs(60));
    for (name, value) in headers {
        request = request.header(name, value);
    }
    request = match auth_header {
        Some(name) => request.header(name, key),
        None => request.bearer_auth(key),
    };
    let response = opencode_api::transport::fetch(request.json(body))
        .await
        .map_err(|error| Failure::Unavailable { message: error.to_string(), service: None })?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(Failure::Unavailable {
            message: format!("voice provider returned HTTP {status}: {}", truncate(&text)),
            service: None,
        });
    }
    Ok(text)
}

fn invalid_response(engine: &str, body: &str) -> Failure {
    Failure::Unavailable {
        message: format!("{engine} returned an invalid response: {}", truncate(body)),
        service: None,
    }
}

fn truncate(text: &str) -> String {
    if text.chars().count() > 300 { text.chars().take(300).collect() } else { text.to_string() }
}

fn percent_encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// `YYYY-MM-DDTHH:MM:SS.mmmZ` for an epoch-millisecond instant.
fn is8601(milliseconds: u64) -> String {
    let seconds = milliseconds / 1000;
    let millis = milliseconds % 1000;
    let days = (seconds / 86_400) as i64;
    let remainder = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = remainder / 3_600;
    let minute = (remainder % 3_600) / 60;
    let second = remainder % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Howard Hinnant's days-to-civil conversion, valid for the epoch range a session uses.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

pub(crate) enum Failure {
    Invalid(String),
    Unavailable { message: String, service: Option<String> },
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        match self {
            Failure::Invalid(message) => (
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({ "_tag": "InvalidRequestError", "message": message })),
            )
                .into_response(),
            Failure::Unavailable { message, service } => {
                let mut body = json!({ "_tag": "ServiceUnavailableError", "message": message });
                if let Some(service) = service {
                    body["service"] = json!(service);
                }
                (axum::http::StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
            }
        }
    }
}

fn failure(error: Failure) -> Response {
    error.into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::post;
    use std::sync::Arc;

    async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (base, task)
    }

    fn offer(engine: &'static Engine, provider: &str, model: &str) -> Offer {
        Offer {
            engine,
            provider: provider.to_string(),
            model: model.to_string(),
            name: model.to_string(),
            key: Some("test-key".to_string()),
            base_url: None,
            headers: Vec::new(),
        }
    }

    #[test]
    fn timestamps_are_iso8601_utc() {
        assert_eq!(is8601(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(is8601(1_760_000_000_000), "2025-10-09T08:53:20.000Z");
        assert_eq!(is8601(951_782_400_123), "2000-02-29T00:00:00.123Z");
    }

    #[test]
    fn model_names_are_percent_encoded_for_the_websocket_url() {
        assert_eq!(percent_encode("gpt-realtime-2.1"), "gpt-realtime-2.1");
        assert_eq!(percent_encode("a/b c"), "a%2Fb%20c");
    }

    #[tokio::test]
    async fn configured_realtime_models_are_offered_by_engine_and_provider() {
        let directory = std::env::temp_dir().join(opencode_core::session::id("voice-models-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let config = opencode_core::Config::from_value(&json!({
            "providers": {
                "openai": {
                    "settings": { "baseURL": OPENAI_BASE_URL, "apiKey": "provider-key" },
                    "models": { "gpt-realtime": { "type": "realtime", "name": "GPT Realtime" } }
                },
                "xai": {
                    "settings": { "baseURL": XAI_BASE_URL, "apiKey": "xai-key" },
                    "models": { "grok-voice": { "type": "realtime", "name": "Grok Voice" } }
                }
            }
        }));
        let app = crate::fixtures::test_app_with(&directory, config);
        *app.models_dev.write().unwrap() = Arc::new(opencode_core::models_dev::Catalog::seeded(Vec::new()));
        let listed = models(&app).await;
        assert_eq!(listed["data"]["default"], "gpt-realtime");
        let entries = listed["data"]["models"].as_array().unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0]["engine"], OPENAI_LIVE);
        assert_eq!(entries[1]["engine"], OPENAI_REALTIME);
        assert_eq!(entries[2]["engine"], XAI_REALTIME);
        assert_eq!(entries[2]["provider"], "xai");
        assert_eq!(entries[2]["transports"], json!(["websocket"]));
        assert_eq!(entries[0]["available"], true);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn routes_offer_models_and_reject_unsupported_transports() {
        let directory = std::env::temp_dir().join(opencode_core::session::id("voice-route-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let config = opencode_core::Config::from_value(&json!({
            "providers": {
                "openai": {
                    "settings": { "baseURL": OPENAI_BASE_URL, "apiKey": "provider-key" },
                    "models": {
                        "gpt-live": { "type": "realtime", "name": "GPT Live" },
                        "gpt-realtime": { "type": "realtime", "name": "GPT Realtime" }
                    }
                }
            }
        }));
        let app = crate::fixtures::test_app_with(&directory, config);
        *app.models_dev.write().unwrap() = Arc::new(opencode_core::models_dev::Catalog::seeded(Vec::new()));
        let (base, task) = serve(crate::router(app.clone())).await;
        let http = opencode_core::provider::client();
        let listed: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/voice/models")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(listed["data"]["default"], "gpt-live");
        assert_eq!(listed["data"]["models"].as_array().unwrap().len(), 4);
        let wrong_transport = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/voice/session"))
                .json(&json!({ "model": "gpt-live", "transport": { "type": "websocket" } })),
        )
        .await
        .unwrap();
        assert_eq!(wrong_transport.status(), axum::http::StatusCode::BAD_REQUEST);
        let body: Value = wrong_transport.json().await.unwrap();
        assert_eq!(body["_tag"], "InvalidRequestError");
        assert!(body["message"].as_str().unwrap().contains("only supports webrtc transport"));
        let unknown = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/voice/session"))
                .json(&json!({ "model": "missing", "transport": { "type": "websocket" } })),
        )
        .await
        .unwrap();
        assert_eq!(unknown.status(), axum::http::StatusCode::BAD_REQUEST);
        let body: Value = unknown.json().await.unwrap();
        assert!(body["message"].as_str().unwrap().contains("Unsupported voice model: missing"));
        task.abort();
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn websocket_sessions_exchange_the_key_for_an_ephemeral_token() {
        let (base, task) = serve(Router::new().route(
            "/realtime/client_secrets",
            post(|headers: axum::http::HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["authorization"], "Bearer test-key");
                assert_eq!(body["expires_after"]["anchor"], "created_at");
                assert_eq!(body["expires_after"]["seconds"], 60);
                assert_eq!(body["session"]["model"], "gpt-realtime-2.1");
                assert_eq!(body["session"]["voice"], "marin");
                Json(json!({ "value": "ek_test", "expires_at": 1_760_000_000 }))
            }),
        ))
        .await;
        let directory = std::env::temp_dir().join(opencode_core::session::id("voice-ws-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let app = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
        let started = client_secret(
            &app,
            &offer(&ENGINES[1], "openai", "gpt-realtime-2.1"),
            &base,
            Some(&json!({ "voice": "marin" })),
            Some(json!({ "anchor": "created_at", "seconds": 60 })),
        )
        .await
        .ok()
        .expect("session");
        assert_eq!(started["type"], "websocket");
        assert_eq!(started["token"], "ek_test");
        assert_eq!(started["expiresAt"], 1_760_000_000);
        assert!(started["url"].as_str().unwrap().ends_with("/realtime?model=gpt-realtime-2.1"));
        task.abort();
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn webrtc_calls_send_multipart_sdp_and_the_session_json() {
        let (base, task) = serve(Router::new().route(
            "/realtime/calls",
            post(|headers: axum::http::HeaderMap, body: String| async move {
                assert_eq!(headers["authorization"], "Bearer test-key");
                assert!(headers["content-type"].to_str().unwrap().starts_with("multipart/form-data; boundary="));
                assert!(body.contains("name=\"sdp\""));
                assert!(body.contains("v=0"));
                assert!(body.contains("name=\"session\""));
                assert!(body.contains("\"voice\":\"marin\""));
                assert!(body.contains("\"model\":\"gpt-realtime\""));
                "answer-sdp".to_string()
            }),
        ))
        .await;
        let directory = std::env::temp_dir().join(opencode_core::session::id("voice-rtc-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let app = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
        let mut started_offer = offer(&ENGINES[1], "openai", "gpt-realtime");
        started_offer.key = Some("test-key".to_string());
        let transport = json!({ "type": "webrtc", "sdp": "v=0", "dcid": 4 });
        let started = realtime_call(&app, &started_offer, &transport, &json!({ "voice": "marin" }), &base)
            .await
            .ok()
            .expect("call");
        assert_eq!(started, json!({ "type": "webrtc", "sdp": "answer-sdp" }));
        task.abort();
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn gemini_exchanges_its_key_for_a_constrained_websocket_token() {
        let (base, task) = serve(Router::new().route(
            "/auth_tokens",
            post(|headers: axum::http::HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["x-goog-api-key"], "test-key");
                assert_eq!(body["uses"], 1);
                assert_eq!(body["bidiGenerateContentSetup"]["model"], "models/gemini-live");
                assert!(body["expireTime"].as_str().unwrap().ends_with('Z'));
                Json(json!({ "name": "auth_tokens/test" }))
            }),
        ))
        .await;
        let directory = std::env::temp_dir().join(opencode_core::session::id("voice-gemini-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let app = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
        let started_offer = offer(&ENGINES[3], "google", "gemini-live");
        let started = gemini(&app, &started_offer, &json!({ "voice": "puck" }), &base).await.ok().expect("session");
        assert_eq!(started["type"], "websocket");
        assert_eq!(started["url"], GOOGLE_WS_URL);
        assert_eq!(started["token"], "auth_tokens/test");
        assert!(started["expiresAt"].as_u64().unwrap() > 1_700_000_000);
        task.abort();
        let _ = std::fs::remove_dir_all(directory);
    }
}

#[cfg(test)]
mod catalog_tests {
    use super::*;
    use std::sync::Arc;

    fn voices(
        provider: &str,
        api: &str,
        id: &str,
        name: &str,
        released: &str,
    ) -> opencode_core::models_dev::ProviderVoices {
        opencode_core::models_dev::ProviderVoices {
            provider: provider.to_string(),
            voices: vec![opencode_core::models_dev::Voice {
                id: id.to_string(),
                name: name.to_string(),
                api: api.to_string(),
                release_date: released.to_string(),
            }],
        }
    }

    #[tokio::test]
    async fn catalog_voices_are_listed_unavailable_when_the_provider_has_no_key() {
        let directory = std::env::temp_dir().join(opencode_core::session::id("voice-catalog-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let app = crate::fixtures::test_app(&directory);
        let catalog = vec![
            voices("openai", "realtime", "gpt-realtime-2.1", "GPT-Realtime-2.1", "2026-02-01"),
            voices("openai", "live", "gpt-live-1", "GPT-Live 1", "2026-03-01"),
            voices("xai", "realtime", "grok-voice-3.0", "Grok Voice 3.0", "2026-01-01"),
            voices("google", "bidi-generate-content", "gemini-3.8-live", "Gemini 3.8 Live", "2026-01-15"),
        ];
        *app.models_dev.write().unwrap() = Arc::new(opencode_core::models_dev::Catalog::seeded(catalog));
        let listed = models(&app).await;
        let entries = listed["data"]["models"].as_array().unwrap();
        let ids: Vec<&str> = entries.iter().map(|entry| entry["model"].as_str().unwrap()).collect();
        assert_eq!(ids, vec!["gpt-live-1", "gpt-realtime-2.1", "grok-voice-3.0", "gemini-3.8-live"]);
        assert!(entries.iter().all(|entry| entry["available"] == false));
        assert!(listed["data"].get("default").is_none());
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn a_provider_key_offers_its_configured_realtime_models_in_catalog_order() {
        let directory = std::env::temp_dir().join(opencode_core::session::id("voice-catalog-key-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let config = opencode_core::Config::from_value(&json!({
            "providers": {
                "openai": {
                    "settings": { "baseURL": OPENAI_BASE_URL, "apiKey": "provider-key" },
                    "models": {
                        "gpt-live-1": { "type": "realtime", "name": "GPT-Live 1" },
                        "gpt-realtime-2.1": { "type": "realtime", "name": "GPT-Realtime-2.1" },
                        "not-voice": { "type": "realtime", "name": "Not Voice" }
                    }
                }
            }
        }));
        let app = crate::fixtures::test_app_with(&directory, config);
        let catalog = vec![
            voices("openai", "realtime", "gpt-realtime-2.1", "GPT-Realtime-2.1", "2026-02-01"),
            voices("openai", "live", "gpt-live-1", "GPT-Live 1", "2026-03-01"),
        ];
        *app.models_dev.write().unwrap() = Arc::new(opencode_core::models_dev::Catalog::seeded(catalog));
        let listed = models(&app).await;
        let entries = listed["data"]["models"].as_array().unwrap();
        let ids: Vec<&str> = entries.iter().map(|entry| entry["model"].as_str().unwrap()).collect();
        assert_eq!(ids, vec!["gpt-live-1", "gpt-realtime-2.1"], "configured models stay in config order");
        assert!(entries.iter().all(|entry| entry["available"] == true));
        assert_eq!(listed["data"]["default"], "gpt-live-1");
        let _ = std::fs::remove_dir_all(directory);
    }
}
