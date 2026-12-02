//! The MCP client: local Model Context Protocol servers over stdio and remote servers over streamable HTTP.
//!
//! MCP speaks JSON-RPC 2.0. A local server gets one JSON document per line on its stdin; a remote server gets one
//! `POST` per message and answers with JSON or an SSE stream, keeping the `Mcp-Session-Id` the first reply minted.
//! Every read is bounded by a timeout so a server that hangs cannot hold a turn open, and a local child is killed when
//! the client drops.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;

use serde_json::{json, Value};
use futures_util::StreamExt;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};

pub use crate::mcp_oauth as oauth;

/// How long a request may take before the server is considered broken.
pub const TIMEOUT: Duration = Duration::from_secs(30);

/// One configured server, from the `mcp` section of `opencode.jsonc`.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Server {
    pub name: String,
    /// `command` is the program and its arguments; `command[0]` is the program. Empty for a remote server.
    pub command: Vec<String>,
    pub environment: BTreeMap<String, String>,
    /// `Some` for a remote server (streamable HTTP), `None` for a local one.
    pub url: Option<String>,
    /// Extra headers a remote server's requests carry.
    pub headers: BTreeMap<String, String>,
    /// OAuth configuration for remote servers (`oauth: false` disables OAuth discovery/auth).
    pub oauth: oauth::OAuthConfig,
    /// Active OAuth session tokens, attached once the user authenticates.
    pub auth: Option<oauth::OAuthSession>,
}

/// Failure when connecting an MCP server, preserving `401 Unauthorized` + `WWW-Authenticate` for OAuth.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartError {
    NeedsAuth { message: String, www_authenticate: Option<String> },
    Other(String),
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NeedsAuth { message, .. } | Self::Other(message) => f.write_str(message),
        }
    }
}

impl Server {
    pub fn local(name: impl Into<String>, command: Vec<String>, environment: BTreeMap<String, String>) -> Self {
        Self { name: name.into(), command, environment, ..Self::default() }
    }

    pub fn remote(name: impl Into<String>, url: impl Into<String>, headers: BTreeMap<String, String>) -> Self {
        Self { name: name.into(), url: Some(url.into()), headers, ..Self::default() }
    }

    /// Reads the `mcp` map: `local` entries carry a command, `remote` entries a URL and optional headers.
    pub fn from_config(value: &Value) -> Vec<Self> {
        let Some(map) = value.get("mcp").and_then(Value::as_object) else { return Vec::new() };
        map.iter()
            .filter_map(|(name, entry)| {
                if entry.get("disabled").and_then(Value::as_bool) == Some(true) {
                    return None;
                }
                match entry.get("type").and_then(Value::as_str).unwrap_or("local") {
                    "local" => {
                        let command: Vec<String> = entry
                            .get("command")
                            .and_then(Value::as_array)
                            .map(|parts| parts.iter().filter_map(Value::as_str).map(str::to_string).collect())
                            .unwrap_or_default();
                        if command.is_empty() {
                            return None;
                        }
                        let environment = entry
                            .get("environment")
                            .and_then(Value::as_object)
                            .map(|map| map.iter().filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_string()))).collect())
                            .unwrap_or_default();
                        Some(Self::local(name, command, environment))
                    }
                    "remote" => {
                        let url = entry.get("url").and_then(Value::as_str).filter(|url| !url.is_empty())?;
                        let headers = entry
                            .get("headers")
                            .and_then(Value::as_object)
                            .map(|map| map.iter().filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_string()))).collect())
                            .unwrap_or_default();
                        let mut server = Self::remote(name, url, headers);
                        server.oauth = oauth::OAuthConfig::from_value(entry.get("oauth"));
                        Some(server)
                    }
                    _ => None,
                }
            })
            .collect()
    }
}

/// Where a client's messages go.
enum Transport {
    Stdio { child: Child, stdin: ChildStdin, stdout: BufReader<ChildStdout> },
    Http(HttpTransport),
    Sse(SseTransport),
    Channel {
        outbound: tokio::sync::mpsc::UnboundedSender<String>,
        inbound: tokio::sync::mpsc::UnboundedReceiver<Value>,
    },
}

/// A running server and its JSON-RPC state.
pub struct Client {
    name: String,
    transport: Transport,
    next: i64,
}

impl Client {
    /// Connects the server and runs the `initialize` handshake over its transport.
    pub async fn start(server: &Server) -> Result<Self, String> {
        Self::start_detailed(server).await.map_err(|error| error.to_string())
    }

    /// Connects the server and preserves `NeedsAuth` metadata if the remote server answers `401 Unauthorized`.
    pub async fn start_detailed(server: &Server) -> Result<Self, StartError> {
        let mut client = match &server.url {
            Some(url) => Self {
                name: server.name.clone(),
                transport: Transport::Http(HttpTransport::new(
                    server.name.clone(),
                    url.clone(),
                    server.headers.clone(),
                    server.auth.clone(),
                )),
                next: 0,
            },
            None => {
                if server.command.is_empty() {
                    return Err(StartError::Other(format!("{}: no command", server.name)));
                }
                let mut command = tokio::process::Command::new(&server.command[0]);
                command
                    .args(&server.command[1..])
                    .envs(&server.environment)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .kill_on_drop(true);
                let mut child = command.spawn().map_err(|error| StartError::Other(format!("{}: {error}", server.name)))?;
                let stdin = child.stdin.take().ok_or_else(|| StartError::Other("mcp: no stdin".to_string()))?;
                let stdout = child.stdout.take().ok_or_else(|| StartError::Other("mcp: no stdout".to_string()))?;
                Self {
                    name: server.name.clone(),
                    transport: Transport::Stdio { child, stdin, stdout: BufReader::new(stdout) },
                    next: 0,
                }
            }
        };

        let params = json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": { "name": "opencode", "version": "2.4.3" },
        });
        if let Err(error) = client.request_detailed("initialize", params.clone()).await {
            if let (Some(url), StartError::Other(msg)) = (&server.url, &error) {
                if msg.contains(": 404") || msg.contains(": 405") {
                    let sse = SseTransport::connect(
                        server.name.clone(),
                        url.clone(),
                        server.headers.clone(),
                        server.auth.clone(),
                    )
                    .await?;
                    client.transport = Transport::Sse(sse);
                    client.request_detailed("initialize", params).await?;
                } else {
                    return Err(error);
                }
            } else {
                return Err(error);
            }
        }
        client
            .notify("notifications/initialized", json!({}))
            .await
            .map_err(StartError::Other)?;
        Ok(client)
    }

    /// Attaches a client-hosted MCP server over an arbitrary message channel (such as a WebSocket).
    pub async fn from_channel(
        name: impl Into<String>,
        outbound: tokio::sync::mpsc::UnboundedSender<String>,
        inbound: tokio::sync::mpsc::UnboundedReceiver<Value>,
    ) -> Result<Self, String> {
        let mut client = Self {
            name: name.into(),
            transport: Transport::Channel { outbound, inbound },
            next: 0,
        };
        client
            .request(
                "initialize",
                json!({
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": { "name": "opencode", "version": "2.4.3" },
                }),
            )
            .await?;
        client.notify("notifications/initialized", json!({})).await?;
        Ok(client)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn id(&mut self) -> i64 {
        self.next += 1;
        self.next
    }

    pub async fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        let message = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        match &mut self.transport {
            Transport::Stdio { stdin, .. } => {
                let mut line = message.to_string();
                line.push('\n');
                stdin.write_all(line.as_bytes()).await.map_err(|error| error.to_string())?;
                stdin.flush().await.map_err(|error| error.to_string())
            }
            Transport::Http(http) => http.notify(&message).await,
            Transport::Sse(sse) => sse.notify(&message).await,
            Transport::Channel { outbound, .. } => outbound
                .send(message.to_string())
                .map_err(|_| format!("{}: client channel closed", self.name)),
        }
    }

    /// Sends a request and waits for the reply with its id, skipping notifications and unrelated replies.
    pub async fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.request_detailed(method, params).await.map_err(|error| error.to_string())
    }

    async fn request_detailed(&mut self, method: &str, params: Value) -> Result<Value, StartError> {
        let id = self.id();
        let message = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        match &mut self.transport {
            Transport::Stdio { stdin, stdout, .. } => {
                let mut line = message.to_string();
                line.push('\n');
                stdin
                    .write_all(line.as_bytes())
                    .await
                    .map_err(|error| StartError::Other(error.to_string()))?;
                stdin
                    .flush()
                    .await
                    .map_err(|error| StartError::Other(error.to_string()))?;
                let name = self.name.clone();
                let read = async {
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let read = stdout.read_line(&mut line).await.map_err(|error| error.to_string())?;
                        if read == 0 {
                            return Err(format!("{name}: server closed the pipe"));
                        }
                        let Ok(message) = serde_json::from_str::<Value>(line.trim()) else { continue };
                        if message.get("id").and_then(Value::as_i64) != Some(id) {
                            continue;
                        }
                        return reply(message, &name);
                    }
                };
                tokio::time::timeout(TIMEOUT, read)
                    .await
                    .map_err(|_| StartError::Other(format!("{name}: timed out")))?
                    .map_err(StartError::Other)
            }
            Transport::Http(http) => tokio::time::timeout(TIMEOUT, http.request(message, id))
                .await
                .map_err(|_| StartError::Other(format!("{}: timed out", self.name)))?,
            Transport::Sse(sse) => tokio::time::timeout(TIMEOUT, sse.request(message, id))
                .await
                .map_err(|_| StartError::Other(format!("{}: timed out", self.name)))?,
            Transport::Channel { outbound, inbound } => {
                outbound
                    .send(message.to_string())
                    .map_err(|_| StartError::Other(format!("{}: client channel closed", self.name)))?;
                let name = self.name.clone();
                let read = async {
                    while let Some(message) = inbound.recv().await {
                        if message.get("id").and_then(Value::as_i64) == Some(id) {
                            return reply(message, &name);
                        }
                    }
                    Err(format!("{name}: client channel closed"))
                };
                tokio::time::timeout(TIMEOUT, read)
                    .await
                    .map_err(|_| StartError::Other(format!("{name}: timed out")))?
                    .map_err(StartError::Other)
            }
        }
    }

    /// The tools the server offers, each as the `tools/list` entry.
    pub async fn tools(&mut self) -> Result<Vec<Value>, String> {
        let result = self.request("tools/list", json!({})).await?;
        Ok(result.get("tools").and_then(Value::as_array).cloned().unwrap_or_default())
    }

    /// The resources the server advertises, each as the `resources/list` entry.
    pub async fn resources(&mut self) -> Result<Vec<Value>, String> {
        let result = self.request("resources/list", json!({})).await?;
        Ok(result.get("resources").and_then(Value::as_array).cloned().unwrap_or_default())
    }

    /// The resource templates the server advertises, each as the `resources/templates/list` entry.
    pub async fn resource_templates(&mut self) -> Result<Vec<Value>, String> {
        let result = self.request("resources/templates/list", json!({})).await?;
        Ok(result.get("resourceTemplates").and_then(Value::as_array).cloned().unwrap_or_default())
    }

    /// Reads one resource by URI; the whole `resources/read` result, whose `contents` carry the bytes.
    pub async fn read_resource(&mut self, uri: &str) -> Result<Value, String> {
        self.request("resources/read", json!({ "uri": uri })).await
    }

    /// The prompts the server offers, each as the `prompts/list` entry.
    pub async fn prompts(&mut self) -> Result<Vec<Value>, String> {
        let result = self.request("prompts/list", json!({})).await?;
        Ok(result.get("prompts").and_then(Value::as_array).cloned().unwrap_or_default())
    }

    /// Expands one prompt with its arguments; the `prompts/get` result carries `messages`.
    pub async fn prompt(&mut self, name: &str, arguments: Value) -> Result<Value, String> {
        self.request("prompts/get", json!({ "name": name, "arguments": arguments })).await
    }

    /// Runs one tool and flattens its content blocks into text.
    pub async fn call(&mut self, tool: &str, arguments: Value) -> Result<String, String> {
        let result = self.request("tools/call", json!({ "name": tool, "arguments": arguments })).await?;
        let mut out = String::new();
        for block in result.get("content").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]) {
            if let Some(text) = block.get("text").and_then(Value::as_str) {
                out.push_str(text);
                out.push('\n');
            }
        }
        if out.is_empty() {
            out = result.to_string();
        }
        Ok(out.trim_end().to_string())
    }
}

/// A reply message's `result`, or the error it carried.
fn reply(message: Value, name: &str) -> Result<Value, String> {
    if let Some(error) = message.get("error") {
        return Err(format!("{name}: {error}"));
    }
    Ok(message.get("result").cloned().unwrap_or(Value::Null))
}

/// A remote server over streamable HTTP: one POST per message, JSON or SSE back, session id carried forward.
struct HttpTransport {
    name: String,
    http: reqwest::Client,
    url: String,
    headers: BTreeMap<String, String>,
    session: Option<String>,
    auth: Option<oauth::OAuthSession>,
}

fn http_client() -> reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(crate::provider::client).clone()
}

/// Byte-buffered SSE frame parser, so a multi-byte UTF-8 character split across chunks is never mangled.
#[derive(Default)]
struct SseBuffer {
    bytes: Vec<u8>,
    event: Option<String>,
    data: String,
}

impl SseBuffer {
    fn push(&mut self, chunk: &[u8]) -> Vec<(Option<String>, String)> {
        self.bytes.extend_from_slice(chunk);
        let mut events = Vec::new();
        let mut start = 0usize;
        let len = self.bytes.len();
        for index in 0..len {
            if self.bytes[index] != b'\n' {
                continue;
            }
            let mut raw = &self.bytes[start..index];
            if raw.ends_with(b"\r") {
                raw = &raw[..raw.len() - 1];
            }
            let line = String::from_utf8_lossy(raw).into_owned();
            start = index + 1;
            if line.is_empty() {
                if !self.data.is_empty() {
                    events.push((self.event.take(), std::mem::take(&mut self.data)));
                } else {
                    self.event = None;
                }
            } else if let Some(rest) = line.strip_prefix("event:") {
                self.event = Some(rest.trim().to_string());
            } else if let Some(rest) = line.strip_prefix("data:") {
                if !self.data.is_empty() {
                    self.data.push('\n');
                }
                self.data.push_str(rest.strip_prefix(' ').unwrap_or(rest));
            }
        }
        if start > 0 {
            self.bytes.drain(..start);
        }
        events
    }
}

async fn refresh_if_possible(http: &reqwest::Client, auth: &mut Option<oauth::OAuthSession>) -> bool {
    let Some(session) = auth.as_mut() else { return false };
    let (Some(endpoint), Some(refresh_token)) = (session.token_endpoint.as_deref(), session.tokens.refresh_token.as_deref()) else {
        return false;
    };
    let Ok(tokens) = oauth::refresh_tokens(
        Some(http),
        endpoint,
        session.client_id.as_deref(),
        session.client_secret.as_deref(),
        refresh_token,
    )
    .await
    else {
        return false;
    };
    session.tokens = tokens;
    true
}

fn has_auth_header(headers: &BTreeMap<String, String>) -> bool {
    headers.keys().any(|key| key.eq_ignore_ascii_case("authorization"))
}

impl HttpTransport {
    fn new(name: String, url: String, headers: BTreeMap<String, String>, auth: Option<oauth::OAuthSession>) -> Self {
        Self { name, http: http_client(), url, headers, session: None, auth }
    }

    fn post(&self, message: &Value) -> reqwest::RequestBuilder {
        let mut request = self
            .http
            .post(&self.url)
            .header("accept", "application/json, text/event-stream")
            .header("content-type", "application/json")
            .header("mcp-protocol-version", "2024-11-05")
            .json(message);
        for (name, value) in &self.headers {
            request = request.header(name, value);
        }
        if !has_auth_header(&self.headers) {
            if let Some(auth) = &self.auth {
                request = request.bearer_auth(&auth.tokens.access_token);
            }
        }
        if let Some(session) = &self.session {
            request = request.header("mcp-session-id", session);
        }
        request
    }

    fn remember_session(&mut self, response: &reqwest::Response) {
        if let Some(session) = response.headers().get("mcp-session-id").and_then(|value| value.to_str().ok()) {
            self.session = Some(session.to_string());
        }
    }

    async fn send_with_refresh(&mut self, message: &Value) -> Result<reqwest::Response, StartError> {
        if self.auth.as_ref().map(|auth| auth.is_due_for_refresh()).unwrap_or(false) {
            refresh_if_possible(&self.http, &mut self.auth).await;
        }
        let mut response = self
            .post(message)
            .send()
            .await
            .map_err(|error| StartError::Other(format!("{}: {error}", self.name)))?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED && refresh_if_possible(&self.http, &mut self.auth).await {
            response = self
                .post(message)
                .send()
                .await
                .map_err(|error| StartError::Other(format!("{}: {error}", self.name)))?;
        }
        Ok(response)
    }

    async fn notify(&mut self, message: &Value) -> Result<(), String> {
        let response = self.send_with_refresh(message).await.map_err(|error| error.to_string())?;
        self.remember_session(&response);
        if response.status().is_success() {
            return Ok(());
        }
        Err(format!("{}: {}", self.name, response.status()))
    }

    async fn request(&mut self, message: Value, id: i64) -> Result<Value, StartError> {
        let response = self.send_with_refresh(&message).await?;
        self.remember_session(&response);
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            let www_auth = response
                .headers()
                .get(reqwest::header::WWW_AUTHENTICATE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let body: String = response.text().await.unwrap_or_default().chars().take(200).collect();
            let message = if body.is_empty() {
                format!("{}: authentication required (401)", self.name)
            } else {
                format!("{}: authentication required (401): {body}", self.name)
            };
            return Err(StartError::NeedsAuth { message, www_authenticate: www_auth });
        }
        if !status.is_success() {
            let body: String = response.text().await.unwrap_or_default().chars().take(300).collect();
            return Err(StartError::Other(if body.is_empty() {
                format!("{}: {status}", self.name)
            } else {
                format!("{}: {status}: {body}", self.name)
            }));
        }
        let kind = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if kind.contains("text/event-stream") {
            self.read_stream(response, id).await.map_err(StartError::Other)
        } else if kind.contains("json") {
            let value: Value = response
                .json()
                .await
                .map_err(|error| StartError::Other(format!("{}: {error}", self.name)))?;
            if value.get("id").and_then(Value::as_i64) == Some(id) {
                reply(value, &self.name).map_err(StartError::Other)
            } else {
                Ok(Value::Null)
            }
        } else {
            Ok(Value::Null)
        }
    }

    /// Reads SSE events until the reply with `id` arrives, skipping notifications and unrelated replies.
    async fn read_stream(&self, response: reqwest::Response, id: i64) -> Result<Value, String> {
        let mut stream = response.bytes_stream();
        let mut sse = SseBuffer::default();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| format!("{}: {error}", self.name))?;
            for (_, payload) in sse.push(&chunk) {
                let Ok(value) = serde_json::from_str::<Value>(&payload) else { continue };
                if value.get("id").and_then(Value::as_i64) == Some(id) {
                    return reply(value, &self.name);
                }
            }
        }
        Err(format!("{}: stream closed before the reply", self.name))
    }
}

/// Legacy HTTP+SSE transport: opens one long-lived `GET` SSE stream for `endpoint` discovery and JSON-RPC replies,
/// and sends requests by `POST` to that endpoint.
struct SseTransport {
    name: String,
    http: reqwest::Client,
    post_url: String,
    headers: BTreeMap<String, String>,
    auth: Option<oauth::OAuthSession>,
    incoming: tokio::sync::mpsc::UnboundedReceiver<Value>,
    reader: tokio::task::AbortHandle,
}

impl SseTransport {
    async fn connect(
        name: String,
        url: String,
        headers: BTreeMap<String, String>,
        mut auth: Option<oauth::OAuthSession>,
    ) -> Result<Self, StartError> {
        let http = http_client();
        if auth.as_ref().map(|session| session.is_due_for_refresh()).unwrap_or(false) {
            refresh_if_possible(&http, &mut auth).await;
        }
        let build = |auth: &Option<oauth::OAuthSession>| {
            let mut request = http.get(&url).header("accept", "text/event-stream");
            for (header, value) in &headers {
                request = request.header(header, value);
            }
            if !has_auth_header(&headers) {
                if let Some(session) = auth {
                    request = request.bearer_auth(&session.tokens.access_token);
                }
            }
            request
        };
        let mut response = build(&auth)
            .send()
            .await
            .map_err(|error| StartError::Other(format!("{name}: {error}")))?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED && refresh_if_possible(&http, &mut auth).await {
            response = build(&auth)
                .send()
                .await
                .map_err(|error| StartError::Other(format!("{name}: {error}")))?;
        }
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            let www_auth = response
                .headers()
                .get(reqwest::header::WWW_AUTHENTICATE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            return Err(StartError::NeedsAuth {
                message: format!("{name}: SSE authentication required (401)"),
                www_authenticate: www_auth,
            });
        }
        if !response.status().is_success() {
            return Err(StartError::Other(format!("{name}: SSE {}", response.status())));
        }
        let base = url::Url::parse(&url).map_err(|error| StartError::Other(format!("{name}: {error}")))?;
        let (endpoint_tx, endpoint_rx) = tokio::sync::oneshot::channel::<String>();
        let (msg_tx, incoming) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let mut stream = response.bytes_stream();
            let mut sse = SseBuffer::default();
            let mut endpoint_tx = Some(endpoint_tx);
            while let Some(Ok(chunk)) = stream.next().await {
                for (kind, payload) in sse.push(&chunk) {
                    if kind.as_deref() == Some("endpoint") {
                        if let Some(tx) = endpoint_tx.take() {
                            let resolved = base
                                .join(payload.trim())
                                .map(|joined| joined.to_string())
                                .unwrap_or_else(|_| payload.trim().to_string());
                            let _ = tx.send(resolved);
                        }
                    } else if let Ok(value) = serde_json::from_str::<Value>(&payload) {
                        if msg_tx.send(value).is_err() {
                            return;
                        }
                    }
                }
            }
        });
        let reader = task.abort_handle();
        let post_url = tokio::time::timeout(TIMEOUT, endpoint_rx)
            .await
            .map_err(|_| {
                reader.abort();
                StartError::Other(format!("{name}: timed out waiting for SSE endpoint"))
            })?
            .map_err(|_| {
                reader.abort();
                StartError::Other(format!("{name}: SSE closed before endpoint"))
            })?;
        Ok(Self { name, http, post_url, headers, auth, incoming, reader })
    }

    fn post(&self, message: &Value) -> reqwest::RequestBuilder {
        let mut request = self
            .http
            .post(&self.post_url)
            .header("content-type", "application/json")
            .json(message);
        for (header, value) in &self.headers {
            request = request.header(header, value);
        }
        if !has_auth_header(&self.headers) {
            if let Some(auth) = &self.auth {
                request = request.bearer_auth(&auth.tokens.access_token);
            }
        }
        request
    }

    async fn notify(&self, message: &Value) -> Result<(), String> {
        let response = self.post(message).send().await.map_err(|error| format!("{}: {error}", self.name))?;
        if response.status().is_success() {
            return Ok(());
        }
        Err(format!("{}: {}", self.name, response.status()))
    }

    async fn request(&mut self, message: Value, id: i64) -> Result<Value, StartError> {
        if self.auth.as_ref().map(|auth| auth.is_due_for_refresh()).unwrap_or(false) {
            refresh_if_possible(&self.http, &mut self.auth).await;
        }
        let mut response = self
            .post(&message)
            .send()
            .await
            .map_err(|error| StartError::Other(format!("{}: {error}", self.name)))?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED && refresh_if_possible(&self.http, &mut self.auth).await {
            response = self
                .post(&message)
                .send()
                .await
                .map_err(|error| StartError::Other(format!("{}: {error}", self.name)))?;
        }
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            let www_auth = response
                .headers()
                .get(reqwest::header::WWW_AUTHENTICATE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            return Err(StartError::NeedsAuth {
                message: format!("{}: authentication required (401)", self.name),
                www_authenticate: www_auth,
            });
        }
        if !response.status().is_success() {
            return Err(StartError::Other(format!("{}: {}", self.name, response.status())));
        }
        let kind = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if kind.contains("json") {
            let value: Value = response
                .json()
                .await
                .map_err(|error| StartError::Other(format!("{}: {error}", self.name)))?;
            if value.get("id").and_then(Value::as_i64) == Some(id) {
                return reply(value, &self.name).map_err(StartError::Other);
            }
        }
        while let Some(value) = self.incoming.recv().await {
            if value.get("id").and_then(Value::as_i64) == Some(id) {
                return reply(value, &self.name).map_err(StartError::Other);
            }
        }
        Err(StartError::Other(format!("{}: SSE stream closed before reply", self.name)))
    }
}

impl Drop for SseTransport {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if let Transport::Stdio { child, .. } = &mut self.transport {
            let _ = child.start_kill();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A minimal MCP server: initialize, tools/list (one `echo` tool), tools/call.
    const FAKE: &str = r#"
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    method = message.get("method")
    if method == "initialize":
        reply = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}, "serverInfo": {"name": "fake", "version": "1"}}
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": reply}), flush=True)
    elif method == "tools/list":
        tools = [{"name": "echo", "description": "Echo text", "inputSchema": {"type": "object",
                  "properties": {"text": {"type": "string"}}, "required": ["text"]}}]
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"tools": tools}}), flush=True)
    elif method == "tools/call":
        text = message["params"]["arguments"].get("text", "")
        content = [{"type": "text", "text": "echoed: " + text}]
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"content": content}}), flush=True)
    elif method == "resources/list":
        resources = [{"name": "readme", "uri": "mem://readme", "mimeType": "text/plain"}]
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"resources": resources}}), flush=True)
    elif method == "resources/templates/list":
        templates = [{"name": "item", "uriTemplate": "mem://item/{id}"}]
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"resourceTemplates": templates}}), flush=True)
    elif method == "resources/read":
        uri = message["params"]["uri"]
        contents = [{"uri": uri, "mimeType": "text/plain", "text": "resource body"}]
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"contents": contents}}), flush=True)
    elif method == "prompts/list":
        prompts = [{"name": "greet", "description": "Greet someone",
                    "arguments": [{"name": "who", "required": True}]}]
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"prompts": prompts}}), flush=True)
    elif method == "prompts/get":
        who = message["params"]["arguments"].get("who", "")
        messages = [{"role": "user", "content": {"type": "text", "text": "Hello " + who}}]
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"messages": messages}}), flush=True)
"#;

    fn server() -> Server {
        let dir = std::env::temp_dir().join(format!("oc-mcp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("fake_mcp.py");
        std::fs::write(&script, FAKE).unwrap();
        Server::local(
            "fake",
            vec!["python3".to_string(), script.to_string_lossy().into_owned()],
            BTreeMap::new(),
        )
    }

    /// A streamable-HTTP MCP server: JSON for initialize and calls, SSE for tools/list, and a session header it
    /// requires on everything after initialize.
    async fn http_server() -> u16 {
        use axum::extract::State;
        use axum::http::{HeaderMap, HeaderValue, StatusCode};
        use axum::response::{IntoResponse, Response};
        use axum::routing::post;
        use axum::Json;
        use axum::Router;

        #[derive(Clone)]
        struct Seen(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

        async fn handler(State(seen): State<Seen>, headers: HeaderMap, Json(message): Json<Value>) -> Response {
            if headers.get("x-token").and_then(|value| value.to_str().ok()) != Some("t") {
                return (StatusCode::UNAUTHORIZED, "missing token").into_response();
            }
            let method = message["method"].as_str().unwrap_or_default().to_string();
            seen.0.lock().unwrap().push(method.clone());
            if method == "initialize" {
                let mut response = Json(json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "http-fake", "version": "1" },
                    }
                }))
                .into_response();
                response.headers_mut().insert("mcp-session-id", HeaderValue::from_static("session-1"));
                return response;
            }
            if method == "notifications/initialized" {
                return StatusCode::ACCEPTED.into_response();
            }
            if headers.get("mcp-session-id").and_then(|value| value.to_str().ok()) != Some("session-1") {
                return (StatusCode::BAD_REQUEST, "missing session").into_response();
            }
            match method.as_str() {
                "tools/list" => {
                    let body = format!(
                        "event: message\ndata: {}\n\ndata: {}\n\n",
                        json!({ "jsonrpc": "2.0", "method": "notifications/message", "params": {} }),
                        json!({
                            "jsonrpc": "2.0",
                            "id": message["id"],
                            "result": { "tools": [{ "name": "echo", "description": "Echo text",
                                                    "inputSchema": { "type": "object" } }] }
                        }),
                    );
                    ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], body).into_response()
                }
                "tools/call" => Json(json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "result": { "content": [{ "type": "text",
                        "text": format!("echoed: {}", message["params"]["arguments"]["text"].as_str().unwrap_or_default()) }] }
                }))
                .into_response(),
                _ => Json(json!({ "jsonrpc": "2.0", "id": message["id"], "result": {} })).into_response(),
            }
        }

        let seen = Seen(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
        let router = Router::new().route("/mcp", post(handler)).with_state(seen);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        port
    }

    #[tokio::test]
    async fn talks_to_a_legacy_sse_server() {
        use axum::extract::State;
        use axum::http::StatusCode;
        use axum::response::sse::{Event, KeepAlive, Sse};
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use futures_util::stream;
        use std::convert::Infallible;
        use tokio::sync::broadcast;

        let (tx, _) = broadcast::channel::<String>(32);

        async fn sse_get(
            State(tx): State<broadcast::Sender<String>>,
        ) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
            let rx = tx.subscribe();
            let first = stream::once(async { Ok(Event::default().event("endpoint").data("/messages?s=1")) });
            let rest = stream::unfold(rx, |mut rx| async move {
                rx.recv()
                    .await
                    .ok()
                    .map(|data| (Ok::<Event, Infallible>(Event::default().event("message").data(data)), rx))
            });
            Sse::new(first.chain(rest)).keep_alive(KeepAlive::default())
        }

        async fn msg_post(
            State(tx): State<broadcast::Sender<String>>,
            Json(message): Json<Value>,
        ) -> StatusCode {
            let method = message["method"].as_str().unwrap_or_default();
            let reply = match method {
                "initialize" => Some(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "protocolVersion": "2024-11-05", "capabilities": { "tools": {} },
                                "serverInfo": { "name": "sse-fake", "version": "1" } }
                })),
                "tools/list" => Some(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "tools": [{ "name": "ping", "description": "Ping",
                                            "inputSchema": { "type": "object" } }] }
                })),
                "tools/call" => Some(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "content": [{ "type": "text", "text": "pong" }] }
                })),
                _ => None,
            };
            if let Some(reply) = reply {
                let _ = tx.send(reply.to_string());
            }
            StatusCode::ACCEPTED
        }

        let router = Router::new()
            .route("/sse", get(sse_get))
            .route("/messages", post(msg_post))
            .with_state(tx);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let server = Server::remote("legacy", format!("http://127.0.0.1:{port}/sse"), BTreeMap::new());
        let mut client = Client::start(&server).await.expect("connects over legacy SSE");
        let tools = client.tools().await.expect("tools");
        assert_eq!(tools[0]["name"], "ping");
        let output = client.call("ping", json!({})).await.expect("call");
        assert_eq!(output, "pong");
    }

    #[tokio::test]
    async fn talks_to_a_streamable_http_server() {
        let port = http_server().await;
        let url = format!("http://127.0.0.1:{port}/mcp");
        let servers = Server::from_config(&json!({
            "mcp": {
                "remote-one": { "type": "remote", "url": url, "headers": { "x-token": "t" } }
            }
        }));
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].url.as_deref(), Some(url.as_str()));

        let mut client = Client::start(&servers[0]).await.expect("connects over HTTP");
        let tools = client.tools().await.expect("tools over SSE");
        assert_eq!(tools[0]["name"], "echo");
        let output = client.call("echo", json!({ "text": "hi" })).await.expect("call over JSON");
        assert_eq!(output, "echoed: hi");
    }

    #[tokio::test]
    async fn lists_and_calls_a_tool() {
        let mut client = Client::start(&server()).await.expect("starts");
        let tools = client.tools().await.expect("tools");
        assert_eq!(tools[0]["name"], "echo");
        let output = client.call("echo", json!({ "text": "hi" })).await.expect("call");
        assert_eq!(output, "echoed: hi");
    }

    #[tokio::test]
    async fn lists_resources_and_prompts() {
        let mut client = Client::start(&server()).await.expect("starts");
        let resources = client.resources().await.expect("resources");
        assert_eq!(resources[0]["uri"], "mem://readme");
        let templates = client.resource_templates().await.expect("templates");
        assert_eq!(templates[0]["uriTemplate"], "mem://item/{id}");
        let read = client.read_resource("mem://readme").await.expect("read");
        assert_eq!(read["contents"][0]["text"], "resource body");
        let prompts = client.prompts().await.expect("prompts");
        assert_eq!(prompts[0]["name"], "greet");
        let expanded = client.prompt("greet", json!({ "who": "Bob" })).await.expect("prompt");
        assert_eq!(expanded["messages"][0]["content"]["text"], "Hello Bob");
    }

    #[tokio::test]
    async fn reads_local_and_remote_servers_from_config() {
        let config = json!({
            "mcp": {
                "local-one": { "type": "local", "command": ["node", "server.js"], "environment": { "TOKEN": "x" } },
                "remote-one": { "type": "remote", "url": "https://example.com/mcp",
                                "headers": { "Authorization": "Bearer t" } },
                "off": { "type": "remote", "url": "https://example.com/off", "disabled": true },
                "broken": { "type": "local" }
            }
        });
        let servers = Server::from_config(&config);
        assert_eq!(servers.len(), 2);
        let local = servers.iter().find(|server| server.name == "local-one").expect("local");
        assert_eq!(local.command, vec!["node", "server.js"]);
        assert_eq!(local.environment.get("TOKEN").map(String::as_str), Some("x"));
        assert!(local.url.is_none());
        let remote = servers.iter().find(|server| server.name == "remote-one").expect("remote");
        assert_eq!(remote.url.as_deref(), Some("https://example.com/mcp"));
        assert_eq!(remote.headers.get("Authorization").map(String::as_str), Some("Bearer t"));
        assert!(remote.command.is_empty());
    }
}
