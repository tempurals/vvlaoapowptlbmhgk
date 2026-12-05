//! Google Vertex: its endpoint, and the OAuth credentials it takes.
//!
//! Vertex has no bearer API keys for tuned models and no single host: the URL carries the project and location, and
//! the host depends on the location (`global`, a jurisdictional `eu`/`us` multi-region, or a region). Credentials are
//! an explicit `accessToken`, an Express-mode API key, or Application Default Credentials — a service-account JSON
//! signed into a JWT, or an `authorized_user` JSON refreshed at Google's token endpoint. A token is cached until just
//! before it expires, so a turn does not mint one per request.

use std::sync::{LazyLock, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use serde_json::{Value, json};

use crate::config::Provider;

const SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const TOKEN_URI: &str = "https://oauth2.googleapis.com/token";

/// Vertex is selected by package, name, or endpoint.
pub fn is_vertex(provider: &Provider) -> bool {
    let haystack = format!("{} {} {}", provider.package, provider.name, provider.base_url).to_lowercase();
    haystack.contains("vertex") || haystack.contains("aiplatform.googleapis.com")
}

/// Whether the model is a tuned deployment (`endpoints/{id}`), which serves outside `publishers/google`.
pub fn is_endpoint_model(model: &str) -> bool {
    model.starts_with("endpoints/")
}

/// The project: the setting, then the environment variables Google's SDKs read.
pub fn project(settings: &Value) -> Option<String> {
    setting(settings, "project")
        .or_else(|| std::env::var("GOOGLE_VERTEX_PROJECT").ok())
        .or_else(|| std::env::var("GOOGLE_CLOUD_PROJECT").ok())
        .or_else(|| std::env::var("GCP_PROJECT").ok())
        .or_else(|| std::env::var("GCLOUD_PROJECT").ok())
}

/// The location: the setting, then the environment, then `global`.
pub fn location(settings: &Value) -> String {
    setting(settings, "location")
        .or_else(|| std::env::var("GOOGLE_VERTEX_LOCATION").ok())
        .or_else(|| std::env::var("GOOGLE_CLOUD_LOCATION").ok())
        .or_else(|| std::env::var("VERTEX_LOCATION").ok())
        .unwrap_or_else(|| "global".to_string())
}

fn setting(settings: &Value, key: &str) -> Option<String> {
    settings.get(key).and_then(Value::as_str).map(str::to_string)
}

/// The host a location answers on: `global` on `aiplatform.googleapis.com`, `eu`/`us` on the Regional Endpoint
/// Platform domains, and every other location on its own regional host.
pub fn host(location: &str) -> String {
    match location {
        "global" => "aiplatform.googleapis.com".to_string(),
        "eu" | "us" => format!("aiplatform.{location}.rep.googleapis.com"),
        _ => format!("{location}-aiplatform.googleapis.com"),
    }
}

/// The Express-mode API key, when the settings select Express mode: an explicit `apiKey`, or the environment when
/// neither `project` nor `location` is configured (an explicit one of those selects Google credentials instead).
pub fn api_key(settings: &Value) -> Option<String> {
    if let Some(key) = setting(settings, "apiKey") {
        return Some(key);
    }
    if setting(settings, "accessToken").is_some()
        || settings.get("credentials").is_some()
        || setting(settings, "project").is_some()
        || setting(settings, "location").is_some()
    {
        return None;
    }
    std::env::var("GOOGLE_VERTEX_API_KEY").ok()
}

/// The base URL for a model: the configured one, the Express-mode publisher host, or the project's location host.
pub fn endpoint(settings: &Value, model: &str, api_key: bool) -> Option<String> {
    if let Some(base) = setting(settings, "baseURL") {
        return Some(base.trim_end_matches('/').to_string());
    }
    if api_key {
        return Some("https://aiplatform.googleapis.com/v1/publishers/google".to_string());
    }
    let project = project(settings)?;
    let location = location(settings);
    let suffix = if is_endpoint_model(model) { "" } else { "/publishers/google" };
    Some(format!("https://{}/v1beta1/projects/{project}/locations/{location}{suffix}", host(&location)))
}

/// The token minted from Application Default Credentials, with the instant it stops being used.
#[derive(Clone, Debug)]
struct Cached {
    token: String,
    expires: SystemTime,
}

static TOKENS: LazyLock<Mutex<std::collections::HashMap<String, Cached>>> =
    LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

/// A Vertex access token: the configured one, or one minted from Application Default Credentials.
pub async fn access_token(http: &reqwest::Client, settings: &Value) -> Result<String, String> {
    if let Some(token) = setting(settings, "accessToken") {
        return Ok(token);
    }
    let path =
        credentials_path(settings).ok_or_else(|| "Google Vertex needs an access token or credentials".to_string())?;
    let text = std::fs::read_to_string(&path).map_err(|error| format!("{}: {error}", path.display()))?;
    let document: Value = serde_json::from_str(&text).map_err(|error| format!("{}: {error}", path.display()))?;
    let kind = document.get("type").and_then(Value::as_str).unwrap_or_default();
    let cache_key = format!("{}:{kind}", path.display());
    if let Some(cached) = TOKENS
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(&cache_key)
        .filter(|cached| cached.expires > SystemTime::now())
        .cloned()
    {
        return Ok(cached.token);
    }
    let (token, lifetime) = match kind {
        "service_account" => service_account(http, &document).await?,
        "authorized_user" => authorized_user(http, &document).await?,
        other => return Err(format!("unsupported Google credential type {other:?}")),
    };
    let expires = SystemTime::now() + lifetime.saturating_sub(Duration::from_secs(60));
    TOKENS
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(cache_key, Cached { token: token.clone(), expires });
    Ok(token)
}

/// `GOOGLE_APPLICATION_CREDENTIALS`, else the gcloud well-known file (`CLOUDSDK_CONFIG` overrides its directory).
fn credentials_path(settings: &Value) -> Option<std::path::PathBuf> {
    if let Some(path) = setting(settings, "credentialsFile") {
        return Some(path.into());
    }
    if let Ok(path) = std::env::var("GOOGLE_APPLICATION_CREDENTIALS") {
        return Some(path.into());
    }
    let directory = match std::env::var("CLOUDSDK_CONFIG") {
        Ok(config) if config == "~" => home()?,
        Ok(config) if config.starts_with("~/") => home()?.join(&config[2..]),
        Ok(config) => config.into(),
        Err(_) => home()?.join(".config/gcloud"),
    };
    let file = directory.join("application_default_credentials.json");
    file.exists().then_some(file)
}

fn home() -> Option<std::path::PathBuf> {
    std::env::var("HOME").ok().map(std::path::PathBuf::from)
}

/// A service-account JWT exchanged for an access token at the credential's `token_uri`.
async fn service_account(http: &reqwest::Client, document: &Value) -> Result<(String, Duration), String> {
    let client_email =
        document.get("client_email").and_then(Value::as_str).ok_or("service account has no client_email")?;
    let private_key =
        document.get("private_key").and_then(Value::as_str).ok_or("service account has no private_key")?;
    let token_uri = document.get("token_uri").and_then(Value::as_str).unwrap_or(TOKEN_URI);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_secs()).unwrap_or(0);
    let claims = json!({
        "iss": client_email,
        "scope": SCOPE,
        "aud": token_uri,
        "iat": now,
        "exp": now + 3600,
    });
    let assertion = jwt(private_key, &claims)?;
    let body = form(&[("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"), ("assertion", &assertion)]);
    exchange(http, token_uri, body).await
}

/// An `authorized_user` refresh token exchanged at Google's token endpoint.
async fn authorized_user(http: &reqwest::Client, document: &Value) -> Result<(String, Duration), String> {
    let client_id = document.get("client_id").and_then(Value::as_str).ok_or("authorized user has no client_id")?;
    let client_secret =
        document.get("client_secret").and_then(Value::as_str).ok_or("authorized user has no client_secret")?;
    let refresh_token =
        document.get("refresh_token").and_then(Value::as_str).ok_or("authorized user has no refresh_token")?;
    let token_uri = document.get("token_uri").and_then(Value::as_str).unwrap_or(TOKEN_URI);
    let body = form(&[
        ("grant_type", "refresh_token"),
        ("client_id", client_id),
        ("client_secret", client_secret),
        ("refresh_token", refresh_token),
    ]);
    exchange(http, token_uri, body).await
}

/// Posts a form-encoded grant and reads `access_token`/`expires_in` from the reply.
async fn exchange(http: &reqwest::Client, url: &str, body: String) -> Result<(String, Duration), String> {
    let request = http
        .post(url)
        .header("content-type", "application/x-www-form-urlencoded")
        .header("accept", "application/json")
        .body(body);
    let response = opencode_api::transport::fetch(request).await.map_err(|error| format!("{url}: {error}"))?;
    let status = response.status();
    let bytes = response.bytes().await.map_err(|error| format!("{url}: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "{url}: HTTP {status}: {}",
            String::from_utf8_lossy(&bytes).chars().take(300).collect::<String>()
        ));
    }
    let document: Value = serde_json::from_slice(&bytes).map_err(|error| format!("{url}: {error}"))?;
    let token = document
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .ok_or_else(|| format!("{url}: no access_token"))?
        .to_string();
    let lifetime = document.get("expires_in").and_then(Value::as_u64).unwrap_or(3600);
    Ok((token, Duration::from_secs(lifetime)))
}

fn form(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(key, value)| format!("{}={}", encode_component(key), encode_component(value)))
        .collect::<Vec<_>>()
        .join("&")
}

fn encode_component(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (byte as char).to_string(),
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// `header.claims` signed with RS256, as a service-account assertion. The key is the PEM PKCS#8 block Google issues.
pub fn jwt(private_key_pem: &str, claims: &Value) -> Result<String, String> {
    let der = pem(private_key_pem).ok_or("private_key is not a PEM block")?;
    let key = ring::signature::RsaKeyPair::from_pkcs8(&der).map_err(|error| format!("private_key: {error}"))?;
    let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let header = engine.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = engine.encode(claims.to_string().as_bytes());
    let signing_input = format!("{header}.{claims}");
    let mut signature = vec![0u8; key.public().modulus_len()];
    key.sign(
        &ring::signature::RSA_PKCS1_SHA256,
        &ring::rand::SystemRandom::new(),
        signing_input.as_bytes(),
        &mut signature,
    )
    .map_err(|error| format!("signing failed: {error}"))?;
    Ok(format!("{signing_input}.{}", engine.encode(signature)))
}

/// The DER bytes inside a PEM block, with its line breaks and header removed.
fn pem(text: &str) -> Option<Vec<u8>> {
    let body = text
        .lines()
        .skip_while(|line| !line.starts_with("-----BEGIN"))
        .skip(1)
        .take_while(|line| !line.starts_with("-----END"))
        .collect::<String>();
    base64::engine::general_purpose::STANDARD.decode(body).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hosts_follow_the_location() {
        assert_eq!(host("global"), "aiplatform.googleapis.com");
        assert_eq!(host("eu"), "aiplatform.eu.rep.googleapis.com");
        assert_eq!(host("us"), "aiplatform.us.rep.googleapis.com");
        assert_eq!(host("europe-west4"), "europe-west4-aiplatform.googleapis.com");
    }

    #[test]
    fn endpoints_carry_project_location_and_the_endpoint_suffix() {
        let settings = json!({ "project": "p1", "location": "europe-west4" });
        assert_eq!(
            endpoint(&settings, "gemini-2.5-pro", false).as_deref(),
            Some(
                "https://europe-west4-aiplatform.googleapis.com/v1beta1/projects/p1/locations/europe-west4/publishers/google"
            )
        );
        assert_eq!(
            endpoint(&settings, "endpoints/123", false).as_deref(),
            Some("https://europe-west4-aiplatform.googleapis.com/v1beta1/projects/p1/locations/europe-west4")
        );
        assert_eq!(
            endpoint(&json!({ "apiKey": "k" }), "gemini-2.5-pro", true).as_deref(),
            Some("https://aiplatform.googleapis.com/v1/publishers/google")
        );
        assert_eq!(endpoint(&json!({ "location": "global" }), "m", false), None);
        assert_eq!(
            endpoint(&json!({ "baseURL": "https://proxy.test/v1/" }), "m", false).as_deref(),
            Some("https://proxy.test/v1")
        );
    }

    #[test]
    fn an_explicit_project_or_location_turns_off_the_ambient_api_key() {
        assert_eq!(api_key(&json!({ "apiKey": "explicit" })).as_deref(), Some("explicit"));
        assert_eq!(api_key(&json!({ "project": "p" })), None);
        assert_eq!(api_key(&json!({ "accessToken": "t" })), None);
    }

    #[test]
    fn a_service_account_jwt_is_rs256_and_round_trips_its_claims() {
        // A throwaway 2048-bit key generated with openssl and embedded here; the test never uses it elsewhere.
        let pem = include_str!("../assets/test-service-account-key.pem");
        let claims = json!({ "iss": "sa@p1.iam.gserviceaccount.com", "scope": SCOPE, "aud": TOKEN_URI, "exp": 1 });
        let token = jwt(pem, &claims).unwrap();
        let parts = token.split('.').collect::<Vec<_>>();
        assert_eq!(parts.len(), 3);
        let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        assert_eq!(engine.decode(parts[0]).unwrap(), br#"{"alg":"RS256","typ":"JWT"}"#);
        assert_eq!(serde_json::from_slice::<Value>(&engine.decode(parts[1]).unwrap()).unwrap(), claims);
        assert_eq!(
            engine.decode(parts[2]).unwrap(),
            base64::engine::general_purpose::URL_SAFE_NO_PAD.decode("ZmV56eaftK8Ab217L2X7ZQ83uiayMPxM5Xu-pvnDoAwV0HuU7y_DytVroWP3SlvzjB5vhiYdfXu5ZzTjVbJZGzIxJEymiKMwsiMUAeN6IPDMIOfJsn2DppSl_epXmLX_Hx65aHU0Y38p6Yi0yVSzZ2SwSXe9__YJpfZ-B6Y6YvCufU0DjoSPTbp3bJ3tgHnJDu-jGjWMv5636cKsoWjuMbT-JU25T_2OzfNEYNm5q7a7rMUvqYChz4KFzyEk5pvE-keNkSMEuAHtmzXWGXgi1sne_bUUSHwLEDf5RWQqE6CR6vV9fzuwkeyfm81TIc-r2qgPYXdbhjZc05QeyzIelw").unwrap(),
            "the signature matches node:crypto's RS256 over the same claims"
        );
        assert!(jwt("not a pem", &claims).is_err());
    }

    #[tokio::test]
    async fn authorized_user_credentials_refresh_and_cache_their_token() {
        use axum::routing::post;
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = axum::Router::new().route(
            "/token",
            post(move |body: String| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    assert!(body.contains("grant_type=refresh_token"), "{body}");
                    assert!(body.contains("refresh_token=refresh"), "{body}");
                    axum::Json(json!({ "access_token": "minted", "expires_in": 3600 }))
                }
            }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let directory = std::env::temp_dir().join(format!("vertex-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let file = directory.join("application_default_credentials.json");
        std::fs::write(
            &file,
            json!({
                "type": "authorized_user",
                "client_id": "id",
                "client_secret": "secret",
                "refresh_token": "refresh",
                "token_uri": format!("{base}/token")
            })
            .to_string(),
        )
        .unwrap();
        let settings = json!({ "credentialsFile": file.to_string_lossy() });
        let http = crate::provider::client();
        assert_eq!(access_token(&http, &settings).await.unwrap(), "minted");
        assert_eq!(access_token(&http, &settings).await.unwrap(), "minted");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "the token is cached");
        assert_eq!(access_token(&http, &json!({ "accessToken": "given" })).await.unwrap(), "given");
        TOKENS.lock().unwrap().clear();
        let _ = std::fs::remove_dir_all(&directory);
        task.abort();
    }
}
