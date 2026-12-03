//! Remote MCP OAuth discovery, dynamic client registration, PKCE S256, code exchange, and token refresh.
//!
//! Implements RFC 9728 Protected Resource Metadata probing (and `WWW-Authenticate` `resource_metadata` extraction),
//! RFC 8414 / OIDC Authorization Server Metadata discovery, RFC 7591 Dynamic Client Registration (falling back to
//! `CLIENT_METADATA_URL`), PKCE S256 generation, and OAuth 2.0 `authorization_code` + `refresh_token` grants.

use std::sync::OnceLock;

use base64::Engine;
use ring::digest::{digest, SHA256};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Client ID Metadata Document fallback when a server does not support dynamic client registration.
pub const CLIENT_METADATA_URL: &str = "https://opencode.ai/oauth/opencode/client.json";
const REFRESH_AHEAD_MS: f64 = 30_000.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OAuthConfig {
    pub enabled: bool,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub scope: Option<String>,
    pub redirect_uri: Option<String>,
    pub metadata_url: Option<String>,
}

impl Default for OAuthConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            client_id: None,
            client_secret: None,
            scope: None,
            redirect_uri: None,
            metadata_url: None,
        }
    }
}

impl OAuthConfig {
    pub fn from_value(value: Option<&Value>) -> Self {
        let Some(value) = value else { return Self::default() };
        if value.as_bool() == Some(false) {
            return Self { enabled: false, ..Self::default() };
        }
        let str_field = |key: &str| {
            value
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        };
        Self {
            enabled: true,
            client_id: str_field("clientId").or_else(|| str_field("client_id")),
            client_secret: str_field("clientSecret").or_else(|| str_field("client_secret")),
            scope: str_field("scope"),
            redirect_uri: str_field("redirectUri").or_else(|| str_field("redirect_uri")),
            metadata_url: str_field("authServerMetadataUrl").or_else(|| str_field("auth_server_metadata_url")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OAuthTokens {
    pub access_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AuthServerMetadata {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_endpoint: Option<String>,
    #[serde(default)]
    pub scopes_supported: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DiscoveryState {
    pub resource: String,
    pub authorization_server: String,
    pub metadata: AuthServerMetadata,
    pub resource_scopes: Vec<String>,
}

/// Live OAuth state attached to a remote MCP `Server` so requests carry `Bearer` tokens and auto-refresh on expiry.
#[derive(Clone, Debug, PartialEq)]
pub struct OAuthSession {
    pub tokens: OAuthTokens,
    pub token_endpoint: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
}

impl OAuthSession {
    pub fn is_due_for_refresh(&self) -> bool {
        let Some(expires_at) = self.tokens.expires_at else { return false };
        self.tokens.refresh_token.is_some() && (expires_at - REFRESH_AHEAD_MS) <= crate::session::now()
    }
}

fn http_client() -> reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(crate::provider::client).clone()
}

/// Generates a PKCE `(code_verifier, code_challenge)` pair using S256 (RFC 7636).
pub fn pkce_pair() -> (String, String) {
    let mut entropy = [0u8; 32];
    rand::RngExt::fill(&mut rand::rng(), &mut entropy);
    let verifier = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(entropy);
    let sum = digest(&SHA256, verifier.as_bytes());
    let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sum.as_ref());
    (verifier, challenge)
}

/// Extracts `resource_metadata="..."` from a `WWW-Authenticate` header when present (RFC 9728).
pub fn extract_resource_metadata_url(www_authenticate: Option<&str>) -> Option<String> {
    let header = www_authenticate?;
    let lower = header.to_ascii_lowercase();
    let idx = lower.find("resource_metadata=")?;
    let rest = header[idx + "resource_metadata=".len()..].trim_start();
    if let Some(quoted) = rest.strip_prefix('"') {
        let end = quoted.find('"')?;
        Some(quoted[..end].to_string())
    } else {
        let end = rest.find(|c: char| c == ',' || c.is_whitespace()).unwrap_or(rest.len());
        let val = rest[..end].trim();
        (!val.is_empty()).then(|| val.to_string())
    }
}

async fn fetch_json(http: &reqwest::Client, url: &str) -> Result<Value, String> {
    let response = http
        .get(url)
        .header("accept", "application/json")
        .timeout(std::time::Duration::from_secs(15))
        .send()
        .await
        .map_err(|error| format!("{url}: {error}"))?;
    if !response.status().is_success() {
        return Err(format!("{url}: HTTP {}", response.status()));
    }
    response.json::<Value>().await.map_err(|error| format!("{url}: {error}"))
}

fn origin_of(parsed: &url::Url) -> String {
    let scheme = parsed.scheme();
    let host = parsed.host_str().unwrap_or_default();
    match parsed.port() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    }
}

/// Discovers OAuth protected-resource and authorization-server metadata for `server_url`.
pub async fn discover_oauth(
    http: Option<&reqwest::Client>,
    server_url: &str,
    config: &OAuthConfig,
    www_authenticate: Option<&str>,
) -> Result<DiscoveryState, String> {
    let fallback = http_client();
    let http = http.unwrap_or(&fallback);
    let parsed_server = url::Url::parse(server_url).map_err(|error| format!("invalid MCP url {server_url}: {error}"))?;
    let mut resource = parsed_server.clone();
    resource.set_fragment(None);
    let resource_str = resource.to_string();

    if let Some(metadata_url) = &config.metadata_url {
        let body = fetch_json(http, metadata_url).await?;
        let metadata: AuthServerMetadata = serde_json::from_value(body)
            .map_err(|error| format!("invalid OAuth metadata at {metadata_url}: {error}"))?;
        let auth_server = metadata.issuer.clone();
        return Ok(DiscoveryState {
            resource: resource_str,
            authorization_server: auth_server,
            metadata,
            resource_scopes: Vec::new(),
        });
    }

    let origin = origin_of(&parsed_server);
    let path = parsed_server.path().trim_end_matches('/');
    let mut resource_candidates = Vec::new();
    if let Some(url) = extract_resource_metadata_url(www_authenticate) {
        resource_candidates.push(url);
    }
    if !path.is_empty() {
        resource_candidates.push(format!("{origin}/.well-known/oauth-protected-resource{path}"));
    }
    resource_candidates.push(format!("{origin}/.well-known/oauth-protected-resource"));

    let mut auth_server_url: Option<String> = None;
    let mut resource_scopes: Vec<String> = Vec::new();
    let mut advertised_resource: Option<String> = None;
    for candidate in resource_candidates {
        if let Ok(doc) = fetch_json(http, &candidate).await {
            if let Some(list) = doc.get("authorization_servers").and_then(Value::as_array) {
                if let Some(first) = list.iter().filter_map(Value::as_str).next() {
                    auth_server_url = Some(first.to_string());
                }
            }
            if let Some(scopes) = doc.get("scopes_supported").and_then(Value::as_array) {
                resource_scopes = scopes.iter().filter_map(Value::as_str).map(str::to_string).collect();
            }
            if let Some(res) = doc.get("resource").and_then(Value::as_str) {
                advertised_resource = Some(res.to_string());
            }
            if auth_server_url.is_some() {
                break;
            }
        }
    }

    let auth_base = auth_server_url.unwrap_or_else(|| origin.clone());
    let parsed_auth = url::Url::parse(&auth_base).map_err(|error| format!("invalid auth server {auth_base}: {error}"))?;
    let auth_origin = origin_of(&parsed_auth);
    let auth_path = parsed_auth.path().trim_end_matches('/');
    let mut auth_candidates = Vec::new();
    if !auth_path.is_empty() {
        auth_candidates.push(format!("{auth_origin}/.well-known/oauth-authorization-server{auth_path}"));
        auth_candidates.push(format!("{auth_origin}/.well-known/openid-configuration{auth_path}"));
    }
    auth_candidates.push(format!("{auth_origin}/.well-known/oauth-authorization-server"));
    auth_candidates.push(format!("{auth_origin}/.well-known/openid-configuration"));

    let mut last_error = format!("no OAuth metadata found for {auth_base}");
    for candidate in auth_candidates {
        match fetch_json(http, &candidate).await {
            Ok(doc) => match serde_json::from_value::<AuthServerMetadata>(doc) {
                Ok(metadata) => {
                    return Ok(DiscoveryState {
                        resource: advertised_resource.unwrap_or(resource_str),
                        authorization_server: auth_base,
                        metadata,
                        resource_scopes,
                    });
                }
                Err(error) => last_error = format!("{candidate}: {error}"),
            },
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

/// Resolves or dynamically registers an OAuth client (RFC 7591), falling back to `CLIENT_METADATA_URL`.
pub async fn register_client(
    http: Option<&reqwest::Client>,
    discovery: &DiscoveryState,
    config: &OAuthConfig,
    redirect_uri: &str,
) -> Result<(String, Option<String>), String> {
    if let Some(client_id) = &config.client_id {
        return Ok((client_id.clone(), config.client_secret.clone()));
    }
    let Some(endpoint) = &discovery.metadata.registration_endpoint else {
        return Ok((CLIENT_METADATA_URL.to_string(), None));
    };
    let fallback = http_client();
    let http = http.unwrap_or(&fallback);
    let mut body = json!({
        "client_name": "opencode",
        "client_uri": "https://opencode.ai",
        "redirect_uris": [redirect_uri],
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
        "token_endpoint_auth_method": "none",
    });
    if let Some(scope) = &config.scope {
        body["scope"] = json!(scope);
    }
    let response = http
        .post(endpoint)
        .header("accept", "application/json")
        .json(&body)
        .timeout(std::time::Duration::from_secs(15))
        .send()
        .await
        .map_err(|error| format!("DCR {endpoint}: {error}"))?;
    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(format!("DCR {endpoint}: HTTP {status} {text}"));
    }
    let registered: Value = response.json().await.map_err(|error| format!("DCR {endpoint}: {error}"))?;
    let client_id = registered
        .get("client_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| format!("DCR {endpoint}: missing client_id"))?
        .to_string();
    let client_secret = registered
        .get("client_secret")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok((client_id, client_secret))
}

/// Builds the browser authorization URL with PKCE S256, `state`, and RFC 8707 `resource`.
pub fn authorization_url(
    discovery: &DiscoveryState,
    client_id: &str,
    redirect_uri: &str,
    code_challenge: &str,
    state: &str,
    scope: Option<&str>,
) -> Result<String, String> {
    let mut url = url::Url::parse(&discovery.metadata.authorization_endpoint)
        .map_err(|error| format!("invalid authorization endpoint: {error}"))?;
    {
        let mut query = url.query_pairs_mut();
        query.append_pair("response_type", "code");
        query.append_pair("client_id", client_id);
        query.append_pair("redirect_uri", redirect_uri);
        query.append_pair("code_challenge", code_challenge);
        query.append_pair("code_challenge_method", "S256");
        query.append_pair("state", state);
        query.append_pair("resource", &discovery.resource);
        let chosen_scope = scope.map(str::to_string).or_else(|| {
            if !discovery.resource_scopes.is_empty() {
                Some(discovery.resource_scopes.join(" "))
            } else if !discovery.metadata.scopes_supported.is_empty() {
                Some(discovery.metadata.scopes_supported.join(" "))
            } else {
                None
            }
        });
        if let Some(scope) = chosen_scope.filter(|s| !s.is_empty()) {
            query.append_pair("scope", &scope);
        }
    }
    Ok(url.to_string())
}

fn parse_token_reply(body: Value) -> Result<OAuthTokens, String> {
    let access_token = body
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "token response missing access_token".to_string())?
        .to_string();
    let refresh_token = body
        .get("refresh_token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let expires_at = body
        .get("expires_in")
        .and_then(Value::as_f64)
        .map(|seconds| crate::session::now() + seconds * 1000.0);
    Ok(OAuthTokens {
        access_token,
        refresh_token,
        expires_at,
        token_type: body.get("token_type").and_then(Value::as_str).map(str::to_string),
        scope: body.get("scope").and_then(Value::as_str).map(str::to_string),
    })
}

fn form_encode(pairs: &[(&str, String)]) -> String {
    let mut encoded = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        encoded.append_pair(key, value);
    }
    encoded.finish()
}

/// Exchanges an authorization code + PKCE verifier at `token_endpoint`.
pub async fn exchange_code(
    http: Option<&reqwest::Client>,
    discovery: &DiscoveryState,
    client_id: &str,
    client_secret: Option<&str>,
    code: &str,
    redirect_uri: &str,
    code_verifier: &str,
) -> Result<OAuthTokens, String> {
    let fallback = http_client();
    let http = http.unwrap_or(&fallback);
    let mut form = vec![
        ("grant_type", "authorization_code".to_string()),
        ("code", code.to_string()),
        ("redirect_uri", redirect_uri.to_string()),
        ("client_id", client_id.to_string()),
        ("code_verifier", code_verifier.to_string()),
        ("resource", discovery.resource.clone()),
    ];
    if let Some(secret) = client_secret {
        form.push(("client_secret", secret.to_string()));
    }
    let body = form_encode(&form);
    let response = http
        .post(&discovery.metadata.token_endpoint)
        .header("accept", "application/json")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .timeout(std::time::Duration::from_secs(15))
        .send()
        .await
        .map_err(|error| format!("token exchange: {error}"))?;
    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(format!("token exchange failed ({status}): {text}"));
    }
    let body: Value = response.json().await.map_err(|error| format!("token response: {error}"))?;
    parse_token_reply(body)
}

/// Refreshes an OAuth access token using `refresh_token`.
pub async fn refresh_tokens(
    http: Option<&reqwest::Client>,
    token_endpoint: &str,
    client_id: Option<&str>,
    client_secret: Option<&str>,
    refresh_token: &str,
) -> Result<OAuthTokens, String> {
    let fallback = http_client();
    let http = http.unwrap_or(&fallback);
    let mut form = vec![
        ("grant_type", "refresh_token".to_string()),
        ("refresh_token", refresh_token.to_string()),
    ];
    if let Some(id) = client_id {
        form.push(("client_id", id.to_string()));
    }
    if let Some(secret) = client_secret {
        form.push(("client_secret", secret.to_string()));
    }
    let body = form_encode(&form);
    let response = http
        .post(token_endpoint)
        .header("accept", "application/json")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .timeout(std::time::Duration::from_secs(15))
        .send()
        .await
        .map_err(|error| format!("token refresh: {error}"))?;
    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(format!("token refresh failed ({status}): {text}"));
    }
    let body: Value = response.json().await.map_err(|error| format!("token refresh response: {error}"))?;
    let mut tokens = parse_token_reply(body)?;
    if tokens.refresh_token.is_none() {
        tokens.refresh_token = Some(refresh_token.to_string());
    }
    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_pair_computes_s256_challenge() {
        let (verifier, challenge) = pkce_pair();
        assert!(verifier.len() >= 43);
        let expected = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(digest(&SHA256, verifier.as_bytes()).as_ref());
        assert_eq!(challenge, expected);
    }

    #[test]
    fn extracts_resource_metadata_header() {
        let header = r#"Bearer realm="mcp", resource_metadata="https://mcp.example/.well-known/oauth-protected-resource""#;
        assert_eq!(
            extract_resource_metadata_url(Some(header)).as_deref(),
            Some("https://mcp.example/.well-known/oauth-protected-resource")
        );
        assert!(extract_resource_metadata_url(Some("Bearer realm=\"x\"")).is_none());
    }

    #[tokio::test]
    async fn discovers_registers_exchanges_and_refreshes_oauth_tokens() {
        use axum::extract::{Form, State};
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct OAuthMock {
            base: Arc<Mutex<String>>,
            challenge: Arc<Mutex<Option<String>>>,
        }

        async fn protected_resource(State(mock): State<OAuthMock>) -> Json<Value> {
            let base = mock.base.lock().unwrap().clone();
            Json(json!({
                "resource": format!("{base}/mcp"),
                "authorization_servers": [base],
                "scopes_supported": ["mcp:tools"],
            }))
        }

        async fn auth_metadata(State(mock): State<OAuthMock>) -> Json<Value> {
            let base = mock.base.lock().unwrap().clone();
            Json(json!({
                "issuer": base,
                "authorization_endpoint": format!("{base}/authorize"),
                "token_endpoint": format!("{base}/token"),
                "registration_endpoint": format!("{base}/register"),
                "scopes_supported": ["mcp:tools"],
            }))
        }

        async fn register() -> Json<Value> {
            Json(json!({ "client_id": "dyn_client_1", "client_secret": "dyn_secret" }))
        }

        async fn token(State(mock): State<OAuthMock>, Form(form): Form<Vec<(String, String)>>) -> Json<Value> {
            let map: std::collections::HashMap<_, _> = form.into_iter().collect();
            match map.get("grant_type").map(String::as_str) {
                Some("authorization_code") => {
                    let verifier = map.get("code_verifier").unwrap();
                    let computed = base64::engine::general_purpose::URL_SAFE_NO_PAD
                        .encode(digest(&SHA256, verifier.as_bytes()).as_ref());
                    assert_eq!(Some(computed), *mock.challenge.lock().unwrap());
                    Json(json!({
                        "access_token": "tok_1",
                        "refresh_token": "ref_1",
                        "expires_in": 3600,
                        "token_type": "Bearer"
                    }))
                }
                Some("refresh_token") => {
                    assert_eq!(map.get("refresh_token").map(String::as_str), Some("ref_1"));
                    Json(json!({
                        "access_token": "tok_2",
                        "expires_in": 3600,
                        "token_type": "Bearer"
                    }))
                }
                other => panic!("unexpected grant {other:?}"),
            }
        }

        let mock = OAuthMock::default();
        let router = Router::new()
            .route("/.well-known/oauth-protected-resource/mcp", get(protected_resource))
            .route("/.well-known/oauth-authorization-server", get(auth_metadata))
            .route("/register", post(register))
            .route("/token", post(token))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        *mock.base.lock().unwrap() = base.clone();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let cfg = OAuthConfig::default();
        let discovery = discover_oauth(None, &format!("{base}/mcp"), &cfg, None).await.expect("discover");
        assert_eq!(discovery.metadata.issuer, base);
        let (client_id, client_secret) = register_client(None, &discovery, &cfg, "http://127.0.0.1:9999/cb")
            .await
            .expect("dcr");
        assert_eq!(client_id, "dyn_client_1");

        let (verifier, challenge) = pkce_pair();
        *mock.challenge.lock().unwrap() = Some(challenge.clone());
        let auth_url = authorization_url(
            &discovery,
            &client_id,
            "http://127.0.0.1:9999/cb",
            &challenge,
            "state_1",
            None,
        )
        .expect("auth url");
        assert!(auth_url.contains("code_challenge_method=S256"));
        assert!(auth_url.contains("scope=mcp%3Atools"));

        let tokens = exchange_code(
            None,
            &discovery,
            &client_id,
            client_secret.as_deref(),
            "auth_code_1",
            "http://127.0.0.1:9999/cb",
            &verifier,
        )
        .await
        .expect("exchange");
        assert_eq!(tokens.access_token, "tok_1");
        assert_eq!(tokens.refresh_token.as_deref(), Some("ref_1"));

        let refreshed = refresh_tokens(
            None,
            &discovery.metadata.token_endpoint,
            Some(&client_id),
            client_secret.as_deref(),
            tokens.refresh_token.as_deref().unwrap(),
        )
        .await
        .expect("refresh");
        assert_eq!(refreshed.access_token, "tok_2");
        assert_eq!(refreshed.refresh_token.as_deref(), Some("ref_1"));
    }
}
