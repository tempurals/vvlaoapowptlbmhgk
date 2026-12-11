//! The Rust OpenCode server: the HTTP surface of `packages/server` over the Rust core.
//!
//! It registers itself where the TypeScript server does (`<state>/opencode/service.json`, mode 0600), so the existing
//! clients — including `opencode-native` — find it through the same discovery. Unimplemented routes answer 404 and are
//! logged with their method and path, which is how the endpoint backlog stays honest.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::Arc;

use axum::Json;
use futures_util::{SinkExt, StreamExt};

mod builtins;
mod http_policy;
mod integration_registry;
mod pty;
mod rpc_bridge;
mod vault;
mod voice;
mod workspace;

use axum::Router;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use base64::Engine;
use notify::Watcher;
use serde_json::{Value, json};
use sha1::Digest;
use tokio::io::AsyncReadExt;

use opencode_core::Store;
use opencode_core::session::{Session, now};

mod turn;

const VERSION: &str = "2.4.3";

pub(crate) struct McpEntry {
    pub server: String,
    pub tool: String,
    /// The `tools/list` entry, kept for its description and input schema.
    pub schema: Value,
}

#[derive(Default)]
pub(crate) struct McpState {
    pub entries: Vec<McpEntry>,
    pub clients: HashMap<String, opencode_core::mcp::Client>,
    pub configured: HashMap<String, opencode_core::mcp::Server>,
    pub errors: HashMap<String, String>,
    pub needs_auth: HashMap<String, (String, Option<String>)>,
    pub channel_closes: HashMap<String, tokio::sync::watch::Sender<bool>>,
}

/// A single-use ticket binding a desktop browser tunnel upgrade to its live attachment stream.
pub(crate) struct BrowserTunnelTicket {
    pub session_id: String,
    pub connection_id: String,
    pub protocol: u32,
    pub directory: String,
    pub expires: f64,
    pub to_attachment: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    pub from_attachment: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
}

/// A live browser attachment registered over its own WebSocket. A ticket takes the pair of channels once.
pub(crate) struct BrowserAttachment {
    pub id: String,
    pub to_attachment: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    pub from_attachment: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
}

/// The registry key for one attachment generation.
fn browser_attachment_key(session: &str, connection: &str, generation: u64) -> String {
    format!("{session}\0{connection}\0{generation}")
}

/// One in-flight OAuth PKCE attempt for a remote MCP or wellknown integration.
#[derive(Clone)]
pub(crate) struct OAuthAttempt {
    pub integration: String,
    pub server_name: Option<String>,
    pub discovery: opencode_core::mcp::oauth::DiscoveryState,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub redirect_uri: String,
    pub code_verifier: String,
    pub status: String,
    pub error: Option<String>,
    pub created: f64,
    pub expires: f64,
    pub label: Option<String>,
}

/// One in-flight command-based authentication attempt for an integration.
#[derive(Clone)]
pub(crate) struct CommandAttempt {
    pub integration: String,
    pub status: String,
    pub message: Option<String>,
    pub created: f64,
    pub expires: f64,
    pub cancel: tokio::sync::watch::Sender<bool>,
}

/// A permission request waiting for its reply: the channel it answers on, and what it asks for.
type PendingPermission = (tokio::sync::oneshot::Sender<String>, String, Vec<String>);

pub(crate) struct App {
    pub(crate) store: Store,
    /// Replacement process environments, kept in memory independently of persisted session records.
    pub(crate) session_environments: std::sync::Mutex<HashMap<String, HashMap<String, String>>>,
    /// Reloadable: `POST /api/location/reload` replaces it from disk.
    pub(crate) config: std::sync::RwLock<opencode_core::Config>,
    pub(crate) integration_registry: std::sync::RwLock<integration_registry::Registry>,
    /// Where the config is read from, for the reload.
    pub(crate) config_directory: std::path::PathBuf,
    /// The fields `PATCH /api/project/{id}` changed, kept over the synthesized project.
    pub(crate) project: std::sync::Mutex<Option<Value>>,
    pub(crate) directory: String,
    pub(crate) port: u16,
    /// Published only after the remote bridge attaches; held through transient reconnects.
    pub(crate) remote_url: opencode_tunnel::UrlState,
    /// Every event published to `/api/event`. A subscriber that falls behind misses events but never blocks a turn.
    pub(crate) bus: tokio::sync::broadcast::Sender<Value>,
    pub(crate) sequencer: std::sync::Arc<opencode_core::event::Sequencer>,
    /// The running turn of each session, so `interrupt` can stop it between chunks.
    pub(crate) turns: std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
    /// Permission requests waiting for a reply, by request id, with the action and resources they ask for.
    pub(crate) permissions: std::sync::Mutex<HashMap<String, PendingPermission>>,
    /// The permission rules the user chose to keep: `PermissionSavedInfo` documents.
    pub(crate) saved: std::sync::Mutex<Vec<Value>>,
    /// Tool names the user allowed for the rest of the session.
    pub(crate) allowed: std::sync::Mutex<std::collections::HashSet<String>>,
    /// The provider connection, shared so its TLS sessions are reused across turns.
    pub(crate) http: reqwest::Client,
    /// The models.dev voice catalog, fetched once and cached under the data directory.
    pub(crate) models_dev: std::sync::RwLock<Arc<opencode_core::models_dev::Catalog>>,
    /// The MCP servers that started, and the tools each one offers.
    pub(crate) mcp: tokio::sync::Mutex<McpState>,
    /// The shells this server started, by id, for the terminal panes and the composer.
    pub(crate) shells: std::sync::Mutex<HashMap<String, ShellRecord>>,
    /// Where shell records are saved; reloaded on startup.
    pub(crate) shells_file: std::path::PathBuf,
    /// The credentials the user stored, as `CredentialEntry` documents. Persisted to `credentials_file`.
    pub(crate) credentials: std::sync::Mutex<Vec<Value>>,
    /// Where credentials are saved; reloaded on startup.
    pub(crate) credentials_file: std::path::PathBuf,
    /// Pairing codes by code, with the epoch millisecond each expires at.
    pub(crate) pairings: std::sync::Mutex<HashMap<String, f64>>,
    /// The persistent terminals this server started, by id.
    pub(crate) ptys: std::sync::Mutex<HashMap<String, PtyRecord>>,
    /// Where terminal snapshots persist across restarts.
    pub(crate) pty_state_dir: std::path::PathBuf,
    /// Where transcript snapshots also keep the workspace files they captured.
    pub(crate) snapshot_dir: std::path::PathBuf,
    /// Plugin RPC hosts connected over a Unix socket; `None` until `--rpc-bridge` starts one.
    pub(crate) rpc_bridge: std::sync::Mutex<Option<Arc<rpc_bridge::Bridge>>>,
    /// The PTY vault that holds master descriptors across server restarts.
    pub(crate) vault: std::sync::Mutex<Option<Arc<vault::Client>>>,
    pub(crate) vault_socket: std::path::PathBuf,
    /// The paths a client asked to watch, keyed by resolved path. Dropping the watcher unregisters it.
    pub(crate) watches: std::sync::Mutex<HashMap<String, notify::RecommendedWatcher>>,
    /// Where blob contents and their metadata live, sharded by hash.
    pub(crate) blob_dir: std::path::PathBuf,
    /// The automations a client created, by id, each with its scheduler task polling the record.
    pub(crate) automations: std::sync::Mutex<HashMap<String, Value>>,
    /// Where automations are saved; reloaded on startup.
    pub(crate) automations_file: std::path::PathBuf,
    /// Terminal connect tickets: the terminal each is bound to, and when it expires.
    pub(crate) pty_tickets: std::sync::Mutex<HashMap<String, (String, f64)>>,
    /// Forms waiting for answers, by id, as documents with a `state`.
    pub(crate) forms: std::sync::Mutex<HashMap<String, Value>>,
    /// Permission requests made through `POST /api/session/{id}/permission`, by id, with their `effect`.
    pub(crate) permission_requests: std::sync::Mutex<HashMap<String, Value>>,
    /// Session instruction entries, by session and key.
    pub(crate) instructions: std::sync::Mutex<HashMap<String, HashMap<String, Value>>>,
    /// Prompts queued behind a running turn, by session, oldest first.
    pub(crate) inbox: std::sync::Mutex<HashMap<String, Vec<Value>>>,
    /// The shell a client chose through `PATCH /api/experimental/config`.
    pub(crate) shell_override: std::sync::Mutex<Option<String>>,
    /// Artifacts, by id, as `{info, files}` documents.
    pub(crate) artifacts: std::sync::Mutex<HashMap<String, Value>>,
    /// Remote machines, by name, as `MachineInfo` documents.
    pub(crate) machines: std::sync::Mutex<HashMap<String, Value>>,
    /// Push devices, session bells and settings.
    pub(crate) push: std::sync::Mutex<PushState>,
    /// Synced spaces, by name.
    pub(crate) spaces: std::sync::Mutex<HashMap<String, SpaceState>>,
    /// Space subscriptions by stream name.
    pub(crate) space_subscriptions: std::sync::Mutex<HashMap<String, Vec<String>>>,
    /// Integrations discovered from a `/.well-known/opencode` manifest, keyed by origin.
    pub(crate) wellknown: std::sync::Mutex<Vec<Value>>,
    /// MCP client tickets, by ticket: the client name, the directory it is scoped to, and its expiry.
    pub(crate) mcp_tickets: std::sync::Mutex<HashMap<String, (String, String, f64)>>,
    /// Persistent language server manager shared between tools and `/api/experimental/lsp/*`.
    pub(crate) lsp: Arc<opencode_core::lsp::LspManager>,
    /// Active OAuth attempts keyed by `attemptID`.
    pub(crate) oauth_attempts: std::sync::Mutex<HashMap<String, OAuthAttempt>>,
    /// Where OAuth attempts are saved; reloaded on startup.
    pub(crate) oauth_attempts_file: std::path::PathBuf,
    /// Active command authentication attempts keyed by `attemptID`.
    pub(crate) command_attempts: std::sync::Mutex<HashMap<String, CommandAttempt>>,
    /// Single-use browser tunnel tickets bound to `(sessionID, connectionID, protocol, directory)`.
    pub(crate) browser_tunnels: std::sync::Mutex<HashMap<String, BrowserTunnelTicket>>,
    /// Live browser attachments registered over `/api/experimental/browser/attachment`.
    pub(crate) browser_attachments: std::sync::Mutex<HashMap<String, BrowserAttachment>>,
    /// Video generation jobs by id: the provider, model, token, and any completed blob.
    pub(crate) video_jobs: std::sync::Mutex<HashMap<String, Value>>,
    /// Goal state by session: objective, status, rounds and the pause reason.
    pub(crate) goals: std::sync::Mutex<HashMap<String, Value>>,
    /// Where goal state is saved; reloaded on startup.
    pub(crate) goals_file: std::path::PathBuf,
}

/// How much raw output a terminal keeps for replay.
const PTY_REPLAY_BYTES: usize = 256 * 1024;

/// One persistent terminal: its `PersistentPtyInfo` document, the text screen its output is mirrored into, the raw
/// scrollback a reconnecting socket replays, and the child while it runs.
pub(crate) struct PtyRecord {
    pub(crate) info: Value,
    pub(crate) session: String,
    pub(crate) screen: std::sync::Arc<std::sync::Mutex<String>>,
    pub(crate) child: Option<tokio::process::Child>,
    /// The master side, for input and window-size changes. The reader task reads a clone.
    pub(crate) master: std::sync::Arc<std::sync::Mutex<std::fs::File>>,
    /// Live output chunks, one broadcast per attached socket.
    pub(crate) output: tokio::sync::broadcast::Sender<Vec<u8>>,
    /// Control frames (`resized`, `exited`, `controller_changed`) as JSON text.
    pub(crate) events: tokio::sync::broadcast::Sender<String>,
    /// Raw output kept for replay, with the absolute offset of its first byte.
    pub(crate) replay: std::sync::Arc<std::sync::Mutex<PtyReplay>>,
    /// The sockets currently attached.
    pub(crate) attachments: std::sync::Mutex<Vec<PtyAttachment>>,
    /// Bumped when a controller takes over, so clients can tell attachments apart.
    pub(crate) generation: u64,
}

impl PtyRecord {
    /// Registers a socket. A controller takeover closes the other controllers and bumps the generation.
    fn attach(&mut self, id: &str, role: &str, takeover: bool) -> (u64, tokio::sync::watch::Receiver<bool>) {
        let mut attachments = self.attachments.lock().unwrap_or_else(|poison| poison.into_inner());
        if takeover && role == "controller" {
            for other in attachments.iter() {
                if other.role == "controller" {
                    let _ = other.close.send(true);
                }
            }
            attachments.retain(|other| other.role != "controller");
        }
        if role == "controller" {
            self.generation += 1;
            let payload = json!({
                "type": "controller_changed",
                "attachment_id": id,
                "generation": self.generation,
            });
            let _ = self.events.send(payload.to_string());
        }
        let (close, receiver) = tokio::sync::watch::channel(false);
        attachments.push(PtyAttachment { id: id.to_string(), role: role.to_string(), close });
        (self.generation, receiver)
    }

    fn detach(&mut self, id: &str) {
        self.attachments.lock().unwrap_or_else(|poison| poison.into_inner()).retain(|attachment| attachment.id != id);
    }
}

/// The raw output retained for replay.
#[derive(Default)]
pub(crate) struct PtyReplay {
    pub(crate) base: u64,
    pub(crate) data: Vec<u8>,
}

impl PtyReplay {
    /// Appends output, dropping the oldest bytes beyond the replay window.
    pub(crate) fn push(&mut self, chunk: &[u8]) {
        self.data.extend_from_slice(chunk);
        if self.data.len() > PTY_REPLAY_BYTES {
            let mut cut = self.data.len() - PTY_REPLAY_BYTES;
            while cut < self.data.len() && (self.data[cut] & 0b1100_0000) == 0b1000_0000 {
                cut += 1;
            }
            self.data.drain(..cut);
            self.base += cut as u64;
        }
    }

    pub(crate) fn end(&self) -> u64 {
        self.base + self.data.len() as u64
    }

    /// The bytes from `cursor` to the end, and the offsets a client needs to resume.
    pub(crate) fn since(&self, cursor: u64) -> (Vec<u8>, u64, u64, bool) {
        let start = cursor.clamp(self.base, self.end()).saturating_sub(self.base) as usize;
        (self.data[start..].to_vec(), self.base, self.end(), cursor < self.base)
    }
}

/// One attached socket: its id, role, the pty generation it saw, and a flag that closes it on takeover.
pub(crate) struct PtyAttachment {
    pub(crate) id: String,
    pub(crate) role: String,
    pub(crate) close: tokio::sync::watch::Sender<bool>,
}

/// The push registry: settings, devices by id, and server-level session bells.
#[derive(Default)]
pub(crate) struct PushState {
    pub(crate) settings: Value,
    pub(crate) devices: HashMap<String, Value>,
    pub(crate) sessions: HashMap<String, Value>,
}

/// One synced space: its epoch, revision and key/value entries.
pub(crate) struct SpaceState {
    pub(crate) epoch: String,
    pub(crate) revision: i64,
    pub(crate) entries: std::collections::BTreeMap<String, String>,
}

/// One started shell: its `ShellInfo` document, the file its output goes to, and the child while it runs.
pub(crate) struct ShellRecord {
    pub(crate) info: Value,
    pub(crate) file: std::path::PathBuf,
    pub(crate) child: Option<tokio::process::Child>,
}

pub(crate) type Shared = Arc<App>;

impl App {
    /// The config as it stands now, cloned so a handler can use it across an await without holding the lock.
    pub(crate) fn config(&self) -> opencode_core::Config {
        let mut config = self.config.read().unwrap_or_else(|poison| poison.into_inner()).clone();
        let registry = self.integration_registry.read().unwrap_or_else(|poison| poison.into_inner());
        let credentials = self.credentials.lock().unwrap_or_else(|poison| poison.into_inner());
        integration_registry::apply(&mut config, &registry, &credentials);
        config
    }
}

fn main() -> std::io::Result<()> {
    let mut port: Option<u16> = None;
    let mut hostname = None;
    let mut directory = None;
    let mut rpc_bridge_socket = None;
    let mut cors = Vec::new();
    let mut service = false;
    let mut stdio = false;
    let mut legacy = true;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let invalid =
            || std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("Invalid or missing value for {arg}"));
        match arg.as_str() {
            "serve" => legacy = false,
            "--service" => service = true,
            "--stdio" => stdio = true,
            "--port" => port = Some(args.next().ok_or_else(invalid)?.parse().map_err(|_| invalid())?),
            "--hostname" => hostname = Some(args.next().ok_or_else(invalid)?),
            "--directory" | "-d" => directory = Some(args.next().ok_or_else(invalid)?),
            "--help" | "-h" => {
                println!(
                    "Usage: opencode-server [serve] [--service | --stdio] [--hostname HOST] [--port PORT] [--directory DIR] [--rpc-bridge SOCKET]\n       opencode-server --version"
                );
                return Ok(());
            }
            "--version" | "-v" => {
                println!("{VERSION}");
                return Ok(());
            }
            "--pty-daemon" => {
                let socket = args.next().ok_or_else(invalid)?;
                return vault::serve(std::path::Path::new(&socket));
            }
            "--rpc-bridge" => rpc_bridge_socket = Some(std::path::PathBuf::from(args.next().ok_or_else(invalid)?)),
            "--cors" => cors.push(args.next().ok_or_else(invalid)?),
            "--log-level" => {
                args.next().ok_or_else(invalid)?;
            }
            "--print-logs" => {}
            other if other.starts_with("--port=") => port = Some(other[7..].parse().map_err(|_| invalid())?),
            other if other.starts_with("--hostname=") => hostname = Some(other[11..].to_owned()),
            other if other.starts_with("--cors=") => cors.push(other[7..].to_owned()),
            other if other.starts_with("--log-level=") => {}
            other => {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("Unknown argument {other}")));
            }
        }
    }
    if service && stdio {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "--service and --stdio cannot be combined"));
    }
    let directory = directory.unwrap_or(std::env::current_dir()?.to_string_lossy().into_owned());
    let paths = opencode_local::paths::Paths::from_env()?;
    let channel = opencode_local::channel::Channels::from_env().channel;
    let registration =
        (service || (legacy && !stdio)).then(|| paths.state.join(opencode_local::channel::filename(&channel)));
    let service_config = opencode_local::service_config::ServiceConfig::new(&paths, &channel);
    let saved = if service { service_config.read().map_err(std::io::Error::other)? } else { Default::default() };
    if cors.is_empty() {
        cors = saved.cors.clone().unwrap_or_default();
    }
    if service && let Some(env) = opencode_local::service_config::process_env(saved.env.as_ref()) {
        for (name, value) in env {
            // SAFETY: no runtime, logger or other threads have started yet.
            unsafe {
                std::env::set_var(name, value);
            }
        }
    }
    let inherited_password =
        std::env::var("OPENCODE_PASSWORD").or_else(|_| std::env::var("OPENCODE_SERVER_PASSWORD")).ok();
    if stdio {
        // SAFETY: the runtime, lock heartbeat and all tool/MCP subprocesses start only after this point.
        unsafe {
            std::env::remove_var("OPENCODE_PASSWORD");
            std::env::remove_var("OPENCODE_SERVER_PASSWORD");
        }
    }
    let startup_lock = if service {
        Some(
            opencode_local::lock::acquire(
                &paths.locks(),
                &registration.as_ref().unwrap().to_string_lossy(),
                &Default::default(),
            )
            .map_err(std::io::Error::other)?,
        )
    } else {
        None
    };
    let generated = saved
        .password
        .as_deref()
        .filter(|value| value.is_empty())
        .map(|_| format!("{}{}", opencode_local::id::v4(), opencode_local::id::v4()));
    let password = if service {
        Some(
            service_config
                .password(generated.as_deref().or(saved.password.as_deref()))
                .map_err(std::io::Error::other)?,
        )
    } else {
        inherited_password
    };
    let hostname = hostname.or(saved.hostname).unwrap_or_else(|| "127.0.0.1".to_owned());
    let port = port
        .or(saved.port)
        .unwrap_or_else(|| if service { opencode_local::channel::default_port(&channel, cfg!(windows)) } else { 0 });
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async move {
        if service && let Some(info) = opencode_local::registration::read(registration.as_ref().unwrap()) {
            let client = opencode_api::transport::client_builder().timeout(std::time::Duration::from_secs(2)).build().map_err(std::io::Error::other)?;
            let mut request = client.get(format!("{}/api/info", info.url.trim_end_matches('/')));
            if let Some(password) = &info.password { request = request.basic_auth("opencode", Some(password)); }
            if let Ok(response) = opencode_api::transport::fetch(request).await && response.status().is_success()
                && let Ok(body) = response.json::<Value>().await
                && body["pid"].as_u64() == Some(u64::from(info.pid)) && body["version"].is_string() {
                return Ok(());
            }
        }
        #[cfg(unix)]
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let _lease = if stdio {
            std::thread::spawn(move || {
                use std::io::Read;
                let mut buffer = [0; 4096];
                loop {
                    match std::io::stdin().read(&mut buffer) {
                        Ok(0) => break,
                        Ok(_) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                        Err(_) => break,
                    }
                }
                let _ = shutdown_tx.send(());
            });
            None
        } else { Some(shutdown_tx) };
        let store = Store::open(paths.data.join("rust").join("sessions.db"))?;
        let config = read_config(&paths.config);
        let integration_registry = integration_registry::Registry::new(
            &integration_registry::load_catalog(&paths.data),
            &integration_registry::load_config(&paths.config),
            integration_registry::env,
        );
        let mcp = start_mcp(&config).await;
        eprintln!("mcp: {} tools from {} servers", mcp.entries.len(), mcp.clients.len());
        let listener = tokio::net::TcpListener::bind((hostname.as_str(), port)).await?;
        let address = listener.local_addr()?;
        let url = format!("http://{address}");
    let (bus, _) = tokio::sync::broadcast::channel(512);
    let credentials_file = paths.data.join("credentials.json");
    let automations_file = paths.data.join("automations.json");
    let shells_file = paths.data.join("shells.json");
    let goals_file = paths.data.join("goals.json");
    let oauth_attempts_file = paths.data.join("oauth_attempts.json");
    let pty_state_dir = paths.data.join("ptys");
    let snapshot_dir = paths.data.join("snapshots");
    let vault_socket = paths.data.join("pty-vault.sock");
    let app = Arc::new(App {
        store,
        session_environments: std::sync::Mutex::new(HashMap::new()),
        config: std::sync::RwLock::new(config),
        integration_registry: std::sync::RwLock::new(integration_registry),
        config_directory: paths.config.clone(),
        project: std::sync::Mutex::new(None),
        directory,
        port: address.port(),
        remote_url: Arc::new(std::sync::RwLock::new(None)),
        bus,
        sequencer: std::sync::Arc::new(opencode_core::event::Sequencer::default()),
        turns: std::sync::Mutex::new(HashMap::new()),
        permissions: std::sync::Mutex::new(HashMap::new()),
        saved: std::sync::Mutex::new(Vec::new()),
        allowed: std::sync::Mutex::new(std::collections::HashSet::new()),
        http: opencode_core::provider::client(),
        models_dev: std::sync::RwLock::new(Arc::new(opencode_core::models_dev::Catalog::new(
            paths.data.join("models.dev.json"),
        ))),
        mcp: tokio::sync::Mutex::new(mcp),
        shells: std::sync::Mutex::new(load_shells(&shells_file)),
        shells_file,
        credentials: std::sync::Mutex::new(load_credentials(&credentials_file)),
        credentials_file,
        pairings: std::sync::Mutex::new(HashMap::new()),
        ptys: std::sync::Mutex::new(HashMap::new()),
        pty_state_dir,
        snapshot_dir,
        rpc_bridge: std::sync::Mutex::new(None),
        vault: std::sync::Mutex::new(None),
        vault_socket,
        watches: std::sync::Mutex::new(HashMap::new()),
        blob_dir: paths.data.join("blobs"),
        automations: std::sync::Mutex::new(load_automations(&automations_file)),
        automations_file,
        pty_tickets: std::sync::Mutex::new(HashMap::new()),
        forms: std::sync::Mutex::new(HashMap::new()),
        permission_requests: std::sync::Mutex::new(HashMap::new()),
        instructions: std::sync::Mutex::new(HashMap::new()),
        inbox: std::sync::Mutex::new(HashMap::new()),
        shell_override: std::sync::Mutex::new(None),
        artifacts: std::sync::Mutex::new(HashMap::new()),
        machines: std::sync::Mutex::new(HashMap::new()),
        push: std::sync::Mutex::new(PushState::default()),
        spaces: std::sync::Mutex::new(HashMap::new()),
        space_subscriptions: std::sync::Mutex::new(HashMap::new()),
        wellknown: std::sync::Mutex::new(Vec::new()),
        mcp_tickets: std::sync::Mutex::new(HashMap::new()),
        lsp: opencode_core::lsp::shared(),
        oauth_attempts: std::sync::Mutex::new(load_oauth_attempts(&oauth_attempts_file)),
        oauth_attempts_file,
        command_attempts: std::sync::Mutex::new(HashMap::new()),
        browser_tunnels: std::sync::Mutex::new(HashMap::new()),
        browser_attachments: std::sync::Mutex::new(HashMap::new()),
        video_jobs: std::sync::Mutex::new(HashMap::new()),
        goals: std::sync::Mutex::new(load_goals(&goals_file)),
        goals_file,
    });

    let rpc_socket = rpc_bridge_socket.unwrap_or_else(|| paths.data.join("rpc-bridge.sock"));
    match rpc_bridge::Bridge::serve(rpc_socket).await {
        Ok(bridge) => *app.rpc_bridge.lock().unwrap_or_else(|poison| poison.into_inner()) = Some(bridge),
        Err(error) => eprintln!("opencode-server: the plugin RPC bridge did not start: {error}"),
    }

    let automation_ids: Vec<String> =
        app.automations.lock().unwrap_or_else(|poison| poison.into_inner()).keys().cloned().collect();
    for id in automation_ids {
        tokio::spawn(run_automation(app.clone(), id));
    }

    let running_shells: Vec<(String, i64)> = app
        .shells
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .iter()
        .filter(|(_, record)| record.info["status"] == json!("running"))
        .filter_map(|(id, record)| record.info["pid"].as_i64().map(|pid| (id.clone(), pid)))
        .collect();
    for (id, pid) in running_shells {
        tokio::spawn(watch_shell_pid(app.clone(), id, pid));
    }
    let active_goals: Vec<String> = app
        .goals
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .iter()
        .filter(|(_, goal)| goal["status"] == json!("active"))
        .map(|(session, _)| session.clone())
        .collect();
    for session in active_goals {
        spawn_goal_loop(&app, &session);
    }

    #[cfg(unix)]
    if service {
        // The autostart client's stderr reader ends when that client exits. Keep the daemon's diagnostics on disk
        // so a later request cannot panic or terminate it by writing to that closed pipe.
        use std::os::fd::FromRawFd;
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::create_dir_all(&paths.log)?;
        let log = std::fs::OpenOptions::new().create(true).append(true).mode(0o600).open(paths.log.join("opencode-server.log"))?;
        // SAFETY: fd 2 is the open standard error descriptor, and ManuallyDrop prevents closing it.
        let mut stderr = std::mem::ManuallyDrop::new(unsafe { std::os::fd::OwnedFd::from_raw_fd(2) });
        rustix::io::dup2(&log, &mut stderr)?;
    }
    let instance_id = opencode_local::id::v4();
    if let Some(file) = &registration {
        write_registration(file, &url, password.as_deref(), &instance_id)?;
    }
    drop(startup_lock);
    if stdio {
        use std::io::Write;
        println!("{}", json!({ "url": url }));
        std::io::stdout().flush()?;
    } else {
        eprintln!("opencode-server listening on {url}");
    }
    let remote_url = app.remote_url.clone();
    let routes = http_policy::apply(startup_authorization(router(app), password), cors);
    // Only managed service mode claims a persistent remote route. Attach errors must not stop local service.
    let remote_tunnel = if service {
        saved.remote.as_ref().and_then(|remote| {
            let target = if address.ip().is_unspecified() {
                format!("{}:{}", if address.is_ipv6() { "[::1]" } else { "127.0.0.1" }, address.port())
            } else {
                address.to_string()
            };
            match opencode_tunnel::Options::from_env(&paths).and_then(|options| {
                opencode_tunnel::Tunnel::start(options, remote.route.clone(), target, remote_url.clone())
            }) {
                Ok(tunnel) => Some(tunnel),
                Err(error) => {
                    eprintln!("remote access tunnel stopped; run `opencode service set remote true` to retry: {error}");
                    None
                }
            }
        })
    } else { None };
    let watched = registration.clone();
    let identity = instance_id.clone();
    let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
    let served = axum::serve(listener, routes).with_graceful_shutdown(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                #[cfg(unix)]
                { terminate.recv().await; }
                #[cfg(not(unix))]
                std::future::pending::<()>().await;
            } => {}
            _ = shutdown_rx => {}
            _ = async {
                let Some(file) = watched else { return std::future::pending::<()>().await; };
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    if !opencode_local::registration::read(&file).is_some_and(|info| info.id.as_deref() == Some(&identity)) { return; }
                }
            } => {}
        }
        if let Some(tunnel) = remote_tunnel { tunnel.close().await; }
        let _ = stopped_tx.send(());
    });
    let served = std::future::IntoFuture::into_future(served);
    tokio::pin!(served);
    let result = tokio::select! {
        result = &mut served => result,
        _ = async {
            let _ = stopped_rx.await;
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        } => Ok(()),
    };
    if let Some(file) = registration
        && opencode_local::registration::read(&file).is_some_and(|info| info.id.as_deref() == Some(&instance_id)) {
        let _ = std::fs::remove_file(file);
    }
    result
    })
}

/// Ticketed upgrade handlers validate their own single-use credentials; every other API needs Basic auth.
fn startup_authorization(router: Router, password: Option<String>) -> Router {
    let Some(password) = password.filter(|password| !password.is_empty()) else {
        return router;
    };
    let token = base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"));
    router.layer(axum::middleware::from_fn(move |request: axum::extract::Request, next: axum::middleware::Next| {
        let token = token.clone();
        async move {
            let route =
                request.extensions().get::<axum::extract::MatchedPath>().map(|path| path.as_str()).unwrap_or_default();
            let url = opencode_api_types::js::parse_url(&format!("http://localhost{}", request.uri())).ok();
            let parameter = |name: &str| {
                url.as_ref()
                    .and_then(|url| url.query_pairs().find(|(key, _)| key == name).map(|(_, value)| value.into_owned()))
                    .filter(|value| !value.is_empty())
            };
            let upgrade = request.method() == axum::http::Method::GET
                && request
                    .headers()
                    .get("upgrade")
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
                && request
                    .headers()
                    .get("connection")
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|value| value.split(',').any(|part| part.trim().eq_ignore_ascii_case("upgrade")));
            let ticketed = upgrade
                && ((matches!(
                    route,
                    "/api/pty/{pty}/connect"
                        | "/api/experimental/persistent-pty/{pty}/connect"
                        | "/api/experimental/client-mcp"
                ) && parameter("ticket").is_some())
                    || (route == "/api/experimental/browser/tunnel"
                        && request
                            .headers()
                            .get("x-opencode-browser-ticket")
                            .and_then(|value| value.to_str().ok())
                            .is_some_and(|value| !value.trim().is_empty())));
            let credential = parameter("auth_token").or_else(|| {
                let header = request.headers().get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
                let (kind, value) = header.split_once(char::is_whitespace)?;
                kind.eq_ignore_ascii_case("basic").then(|| value.trim().to_owned())
            });
            if ticketed
                || (request.method() == axum::http::Method::GET && route == "/auth/connect/{code}")
                || credential.as_deref() == Some(token.as_str())
            {
                return next.run(request).await;
            }
            let challenge = request.headers().get("sec-fetch-mode").is_none_or(|value| value == "navigate");
            let mut response = (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "_tag": "UnauthorizedError", "message": "Authentication required" })),
            )
                .into_response();
            if challenge {
                response.headers_mut().insert(
                    axum::http::header::WWW_AUTHENTICATE,
                    axum::http::HeaderValue::from_static("Basic realm=\"Secure Area\""),
                );
            }
            response
        }
    }))
}

/// Atomic private registration; each contender uses its own temporary file.
fn write_registration(file: &std::path::Path, url: &str, password: Option<&str>, id: &str) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(parent) = file.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut body = json!({ "id": id, "version": VERSION, "url": url, "pid": std::process::id() });
    if let Some(password) = password {
        body["password"] = json!(password);
    }
    let temporary = file.with_extension(format!("{id}.tmp"));
    {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(&temporary)?.write_all(body.to_string().as_bytes())?;
    }
    std::fs::rename(&temporary, file)
}

impl App {
    /// The tool definitions a turn offers: the built-in tools, then one entry per MCP tool.
    pub(crate) async fn definitions(&self) -> Value {
        let mut list = opencode_core::tool::definitions().as_array().cloned().unwrap_or_default();
        let mcp = self.mcp.lock().await;
        for entry in &mcp.entries {
            list.push(json!({
                "type": "function",
                "function": {
                    "name": format!("mcp__{}__{}", entry.server, entry.tool),
                    "description": entry
                        .schema
                        .get("description")
                        .and_then(Value::as_str)
                        .unwrap_or("MCP tool"),
                    "parameters": entry
                        .schema
                        .get("inputSchema")
                        .cloned()
                        .unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
                }
            }));
        }
        Value::Array(list)
    }

    /// Runs a `mcp__<server>__<tool>` call; `None` when the name is not an MCP tool.
    pub(crate) async fn call_mcp(&self, name: &str, arguments: Value) -> Option<Result<String, String>> {
        let rest = name.strip_prefix("mcp__")?;
        let (server, tool) = rest.split_once("__")?;
        let mut mcp = self.mcp.lock().await;
        let client = mcp.clients.get_mut(server)?;
        Some(client.call(tool, arguments).await)
    }
}

/// Starts every configured MCP server (local or remote) concurrently and caches its tools. A server that fails to
/// start or requires OAuth is recorded without taking the server down.
async fn start_mcp(config: &opencode_core::Config) -> McpState {
    let mut state = McpState::default();
    for server in &config.mcp {
        state.configured.insert(server.name.clone(), server.clone());
    }
    let started = futures_util::future::join_all(config.mcp.iter().map(|server| async move {
        let name = server.name.clone();
        match opencode_core::mcp::Client::start_detailed(server).await {
            Ok(mut client) => match client.tools().await {
                Ok(tools) => Ok((name, client, tools)),
                Err(error) => Err((name, opencode_core::mcp::StartError::Other(error))),
            },
            Err(error) => Err((name, error)),
        }
    }))
    .await;
    for outcome in started {
        match outcome {
            Ok((name, client, tools)) => {
                for tool in tools {
                    if let Some(tool_name) = tool.get("name").and_then(Value::as_str) {
                        state.entries.push(McpEntry {
                            server: name.clone(),
                            tool: tool_name.to_string(),
                            schema: tool.clone(),
                        });
                    }
                }
                state.clients.insert(name, client);
            }
            Err((name, opencode_core::mcp::StartError::NeedsAuth { message, www_authenticate })) => {
                eprintln!("mcp {name}: needs auth ({message})");
                state.needs_auth.insert(name, (message, www_authenticate));
            }
            Err((name, opencode_core::mcp::StartError::Other(error))) => {
                eprintln!("mcp {name}: {error}");
                state.errors.insert(name, error);
            }
        }
    }
    state
}

fn router(app: Shared) -> Router {
    Router::new()
        .route("/api/info", get(info))
        .route("/api/config", get(config_get))
        .route("/api/project", get(projects))
        .route("/api/project/{project}", axum::routing::patch(project_update))
        .route("/api/location", get(location))
        .route("/api/location/reload", axum::routing::post(location_reload))
        .route("/api/agent", get(agent_list))
        .route("/api/agent/{agent}", get(agent_get))
        .route("/api/provider", get(provider_list))
        .route("/api/provider/{provider}", get(provider_get))
        .route("/api/model", get(model_list))
        .route("/api/model/default", get(model_default))
        .route("/api/integration", get(integration_list))
        .route("/api/integration/{integration}", get(integration_get))
        .route("/api/integration/{integration}/connect/key", axum::routing::post(integration_connect_key))
        .route("/api/integration/{integration}/connect/external", axum::routing::post(integration_connect_external))
        .route("/api/integration/{integration}/connect/oauth", axum::routing::post(integration_oauth_connect))
        .route(
            "/api/integration/{integration}/connect/oauth/{attempt}",
            get(integration_oauth_status).delete(integration_oauth_cancel),
        )
        .route(
            "/api/integration/{integration}/connect/oauth/{attempt}/complete",
            axum::routing::post(integration_oauth_complete),
        )
        .route("/api/integration/{integration}/connect/command", axum::routing::post(integration_command_connect))
        .route(
            "/api/integration/{integration}/connect/command/{attempt}",
            get(integration_command_status).delete(integration_command_cancel),
        )
        .route("/api/plugin", get(located_list))
        .route("/api/plugin/gui", get(plugin_gui))
        .route("/api/plugin/check", axum::routing::post(plugin_check))
        .route("/api/plugin/update", axum::routing::post(plugin_update))
        .route("/api/credential", get(credential_list).post(credential_create))
        .route("/api/credential/{credential}", axum::routing::patch(credential_update).delete(credential_remove))
        .route("/api/credential/{credential}/activate", axum::routing::post(credential_activate))
        .route("/api/worktree", get(worktree_list).post(worktree_create).delete(worktree_remove))
        .route("/api/worktree/refresh", axum::routing::post(worktree_refresh))
        .route("/api/command", get(command_list))
        .route("/api/form", get(form_list))
        .route("/api/mcp", get(mcp_list))
        .route("/api/mcp/resource", get(mcp_resources))
        .route("/api/experimental/mcp/{server}", axum::routing::put(mcp_add).delete(mcp_remove))
        .route("/api/experimental/mcp/{server}/connect", axum::routing::post(mcp_connect))
        .route("/api/experimental/mcp/{server}/disconnect", axum::routing::post(mcp_disconnect))
        .route("/api/skill", get(skill_list))
        .route("/api/experimental/skill/{skill}/file/{*path}", get(skill_file))
        .route("/api/experimental/blob", get(blob_list).post(blob_create))
        .route("/api/experimental/blob/{blob}", get(blob_get).patch(blob_update).delete(blob_remove))
        .route("/api/experimental/blob/{blob}/content", get(blob_content))
        .route("/api/experimental/media/{hash}", get(media_get))
        .route("/api/experimental/fs/write", axum::routing::post(fs_write))
        .route("/api/experimental/fs/watch", axum::routing::post(fs_watch).delete(fs_unwatch))
        .route("/api/pair", axum::routing::post(server_pair))
        .route("/auth/connect/{code}", get(server_connect))
        .route("/api/experimental/generate/text", axum::routing::post(generate_text))
        .route("/api/experimental/generate/image", axum::routing::post(generate_image))
        .route("/api/experimental/generate/video", axum::routing::post(generate_video))
        .route("/api/experimental/generate/video/{id}", get(generate_video_get))
        .route("/api/experimental/generate/decisions", axum::routing::post(generate_decisions))
        .route("/api/experimental/voice/models", get(voice_models))
        .route("/api/experimental/voice/session", axum::routing::post(voice_session))
        .route("/api/experimental/machine", get(machine_list).post(machine_add))
        .route("/api/experimental/machine/{name}", axum::routing::delete(machine_remove))
        .route("/api/experimental/push", get(push_get))
        .route(
            "/api/experimental/push/device/{device}",
            axum::routing::put(push_device_register).delete(push_device_remove).patch(push_device_update),
        )
        .route(
            "/api/experimental/push/device/{device}/session/{session}",
            axum::routing::put(push_device_session_set).delete(push_device_session_remove),
        )
        .route(
            "/api/experimental/push/session/{session}",
            axum::routing::put(push_session_set).delete(push_session_remove),
        )
        .route("/api/experimental/push/settings", axum::routing::put(push_settings_set))
        .route("/api/experimental/space/write", axum::routing::post(space_write))
        .route("/api/experimental/space/sync", axum::routing::post(space_sync))
        .route("/api/experimental/space/subscribe", axum::routing::post(space_subscribe))
        .route("/api/experimental/space/unsubscribe", axum::routing::post(space_unsubscribe))
        .route("/api/experimental/space/reset", axum::routing::post(space_reset))
        .route("/api/experimental/integration/wellknown", axum::routing::post(integration_wellknown_add))
        .route("/api/experimental/client-mcp/token", axum::routing::post(mcp_client_token))
        .route("/api/experimental/client-mcp", get(mcp_client_connect))
        .route("/api/experimental/browser/tunnel", get(browser_tunnel))
        .route("/api/experimental/browser/attachment", get(browser_attachment))
        .route("/api/experimental/lsp", get(lsp_status))
        .route("/api/experimental/lsp/diagnostics", get(lsp_diagnostics))
        .route("/api/experimental/lsp/query", axum::routing::post(lsp_query))
        .route("/api/experimental/usage/limits", get(usage_limits))
        .route("/api/experimental/flag", get(flag_get))
        .route("/api/experimental/config", axum::routing::patch(config_update))
        .route("/api/experimental/artifacts/providers", get(artifacts_providers))
        .route("/api/experimental/artifacts", get(artifacts_list).post(artifacts_create))
        .route(
            "/api/experimental/artifacts/{artifact}",
            get(artifacts_get).patch(artifacts_update).delete(artifacts_delete),
        )
        .route("/api/experimental/artifacts/{artifact}/view/{*path}", get(artifacts_view))
        .route("/api/experimental/session/stats", get(session_stats))
        .route("/api/experimental/session/import", axum::routing::post(session_import))
        .route("/api/experimental/session/{id}/export", get(session_export))
        .route("/api/experimental/session/{id}/skill", axum::routing::post(session_skill))
        .route("/api/experimental/session/{id}/wait", axum::routing::post(session_wait))
        .route("/api/experimental/session/{id}/instructions/entries", get(instructions_list))
        .route(
            "/api/experimental/session/{id}/instructions/entries/{key}",
            axum::routing::put(instructions_put).delete(instructions_remove),
        )
        .route("/api/experimental/session/{id}/log", get(session_log))
        .route("/api/experimental/session/{id}/terminal", get(pty_list).post(pty_create))
        .route("/api/experimental/session/{id}/terminal/read", get(pty_read))
        .route("/api/experimental/persistent-pty/{pty}", get(pty_get).put(pty_update).delete(pty_remove))
        .route("/api/experimental/persistent-pty/{pty}/snapshot", get(pty_snapshot))
        .route("/api/experimental/persistent-pty/{pty}/connect-token", axum::routing::post(pty_connect_token))
        .route("/api/experimental/persistent-pty/shutdown", axum::routing::post(pty_shutdown))
        .route("/api/pty", get(api_pty_list).post(api_pty_create))
        .route("/api/pty/{pty}", get(api_pty_get).put(api_pty_update).delete(api_pty_remove))
        .route("/api/pty/{pty}/connect-token", axum::routing::post(api_pty_token))
        .route("/api/pty/{pty}/connect", get(api_pty_connect))
        .route("/api/experimental/persistent-pty/{pty}/connect", get(persistent_pty_connect))
        .route("/api/experimental/persistent-pty/handoff", axum::routing::post(pty_handoff))
        .route("/api/reference", get(reference_list))
        .route("/api/websearch/provider", get(websearch_providers))
        .route("/api/websearch", axum::routing::post(websearch_query))
        .route("/api/debug/location", get(debug_location_list).delete(debug_location_evict))
        .route("/api/debug/heap-dump", axum::routing::post(debug_heap_dump))
        .route("/api/shell", get(shell_list).post(shell_create))
        .route("/api/shell/{id}", get(shell_get).delete(shell_remove))
        .route("/api/shell/{id}/output", get(shell_output))
        .route("/api/vcs/diff", get(vcs_diff))
        .route("/api/vcs/init", axum::routing::post(vcs_init))
        .route("/api/vcs/base", get(vcs_base))
        .route("/api/vcs/status", get(vcs_status))
        .route("/api/session/{id}/diff", get(session_diff))
        .route("/api/vcs", get(vcs))
        .route("/api/vcs/branch", get(vcs_branch_list))
        .route("/api/fs/list", get(fs_list))
        .route("/api/fs/find", get(fs_find))
        .route("/api/fs/read/{*path}", get(fs_read))
        .route("/api/session", get(session_list).post(session_create))
        .route("/api/session/active", get(active_sessions))
        .route("/api/session/{id}", get(session_get).patch(session_update).delete(session_delete))
        .route("/api/session/{id}/message", get(message_list))
        .route("/api/session/{id}/message/{message}", get(message_get))
        .route("/api/session/{id}/prompt", axum::routing::post(prompt))
        .route("/api/session/{id}/generate", axum::routing::post(session_generate))
        .route("/api/session/{id}/interrupt", axum::routing::post(interrupt))
        .route("/api/session/{id}/compact", axum::routing::post(session_compact))
        .route("/api/session/{id}/synthetic", axum::routing::post(session_synthetic))
        .route("/api/session/{id}/command", axum::routing::post(session_command))
        .route("/api/session/{id}/move", axum::routing::post(session_move))
        .route("/api/session/{id}/shell", axum::routing::post(session_shell))
        .route("/api/session/{id}/environment", axum::routing::put(environment))
        .route("/api/session/{id}/model", axum::routing::post(switch_model))
        .route("/api/session/{id}/agent", axum::routing::post(switch_agent))
        .route("/api/session/{id}/fork", axum::routing::post(session_fork))
        .route("/api/session/{id}/revert/stage", axum::routing::post(revert_stage))
        .route("/api/session/{id}/revert", axum::routing::delete(revert_clear))
        .route("/api/session/{id}/revert/commit", axum::routing::post(revert_commit))
        .route("/api/session/{id}/context", get(session_context))
        .route("/api/session/{id}/snapshot", get(session_snapshots))
        .route("/api/session/{id}/snapshot/{snapshot}", get(session_snapshot_get))
        .route("/api/session/{id}/snapshot/{snapshot}/restore", axum::routing::post(session_snapshot_restore))
        .route("/api/session/{id}/permission", get(permission_list).post(permission_create))
        .route("/api/session/{id}/permission/{request}", get(permission_get))
        .route("/api/session/{id}/form", get(session_forms).post(session_form_create))
        .route("/api/session/{id}/form/{form}", get(session_form_get).delete(session_form_cancel))
        .route("/api/session/{id}/form/{form}/reply", axum::routing::post(session_form_reply))
        .route("/api/session/{id}/view", axum::routing::post(session_view))
        .route("/api/session/{id}/inbox", get(session_inbox))
        .route("/api/session/{id}/inbox/{inbox}", axum::routing::delete(inbox_cancel).patch(inbox_update))
        .route("/api/session/{id}/background", axum::routing::post(session_background))
        .route("/api/permission/request", get(permission_request_list))
        .route("/api/config/shell", get(config_shells))
        .route("/api/permission/saved", get(permission_saved_list))
        .route(
            "/api/permission/saved/{id}",
            axum::routing::patch(permission_saved_update).delete(permission_saved_remove),
        )
        .route("/api/session/{id}/permission/{request}/reply", axum::routing::post(permission_reply))
        .route("/api/experimental/migration/v1", get(migration_status))
        .route("/api/experimental/job", get(job_list))
        .route("/api/experimental/job/{id}/cancel", axum::routing::post(job_cancel))
        .route("/api/experimental/automation", get(automation_list).post(automation_create))
        .route("/api/experimental/automation/{automation}", get(automation_get).delete(automation_delete))
        .route("/api/experimental/automation/{automation}/pause", axum::routing::post(automation_pause))
        .route("/api/experimental/automation/{automation}/resume", axum::routing::post(automation_resume))
        .route("/api/rpc/{rpc}/{method}", axum::routing::post(rpc_call))
        .route("/api/event", get(event_stream))
        .layer(axum::middleware::from_fn(log_requests))
        .fallback(unimplemented)
        .with_state(app)
}

async fn info(State(app): State<Shared>) -> Json<Value> {
    let mut urls = vec![format!("http://127.0.0.1:{}", app.port)];
    if let Some(url) = app.remote_url.read().unwrap_or_else(|poison| poison.into_inner()).clone() {
        urls.push(url);
    }
    Json(json!({
        "version": VERSION,
        "pid": std::process::id(),
        "hostname": hostname(),
        "urls": urls,
        "paths": { "tmp": std::env::temp_dir().join("opencode").to_string_lossy().into_owned() },
    }))
}

#[cfg(test)]
#[tokio::test]
async fn server_info_includes_only_published_remote_urls() {
    let directory = std::env::temp_dir().join(format!("opencode-remote-info-{}", opencode_core::session::id("test")));
    std::fs::create_dir_all(&directory).unwrap();
    let app = fixtures::test_app(&directory);
    let local = info(State(app.clone())).await.0;
    assert_eq!(local["urls"], json!(["http://127.0.0.1:0"]));
    *app.remote_url.write().unwrap() = Some("https://secret.t0.test".into());
    let attached = info(State(app.clone())).await.0;
    assert_eq!(attached["urls"], json!(["http://127.0.0.1:0", "https://secret.t0.test"]));
    *app.remote_url.write().unwrap() = None;
    assert_eq!(info(State(app.clone())).await.0["urls"], local["urls"]);
    drop(app);
    std::fs::remove_dir_all(directory).unwrap();
}

fn hostname() -> String {
    std::fs::read_to_string("/etc/hostname").map(|text| text.trim().to_string()).unwrap_or_default()
}

/// `ConfigShellsOutput`: the shells present on this machine, as the settings picker lists them.
async fn config_shells() -> Json<Value> {
    let mut data: Vec<Value> = Vec::new();
    for path in ["/bin/sh", "/bin/bash", "/usr/bin/bash", "/bin/zsh", "/usr/bin/zsh", "/usr/bin/fish", "/bin/fish"] {
        let file = std::path::Path::new(path);
        if !file.is_file() {
            continue;
        }
        let name = file.file_name().and_then(|name| name.to_str()).unwrap_or(path).to_string();
        if data.iter().any(|entry| entry["name"] == json!(name)) {
            continue;
        }
        data.push(json!({ "path": path, "name": name, "acceptable": true }));
    }
    Json(Value::Array(data))
}

/// `PermissionSavedListOutput`: the rules kept across turns.
async fn permission_saved_list(State(app): State<Shared>) -> Json<Value> {
    let data = app.saved.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    Json(json!({ "data": data }))
}

/// `PATCH /api/permission/saved/{id}`: edits the action or resource of a kept rule.
async fn permission_saved_update(
    State(app): State<Shared>,
    Path(id): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let mut saved = app.saved.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(entry) = saved.iter_mut().find(|entry| entry["id"] == json!(id)) else {
        return not_found("permission");
    };
    if let Some(action) = input.get("action").and_then(Value::as_str) {
        entry["action"] = json!(action);
    }
    if let Some(resource) = input.get("resource").and_then(Value::as_str) {
        entry["resource"] = json!(resource);
    }
    if let Some(time) = entry.get_mut("time").and_then(Value::as_object_mut) {
        time.insert("updated".into(), json!(now()));
    }
    Json(json!({ "data": entry.clone() })).into_response()
}

/// `DELETE /api/permission/saved/{id}`: forgets a rule.
async fn permission_saved_remove(State(app): State<Shared>, Path(id): Path<String>) -> StatusCode {
    app.saved.lock().unwrap_or_else(|poison| poison.into_inner()).retain(|entry| entry["id"] != json!(id));
    StatusCode::NO_CONTENT
}

/// `ConfigGetOutput` is the list of config documents the server loaded; none are tracked yet.
fn sanitize_config(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.remove("apiKey");
            for v in map.values_mut() {
                sanitize_config(v);
            }
        }
        Value::Array(items) => {
            for item in items {
                sanitize_config(item);
            }
        }
        _ => {}
    }
}

async fn config_get(State(app): State<Shared>) -> Json<Value> {
    for name in ["opencode.jsonc", "opencode.json"] {
        let path = app.config_directory.join(name);
        if let Ok(text) = std::fs::read_to_string(&path)
            && let Ok(mut info) = serde_json::from_str::<Value>(&opencode_core::config::strip_comments(&text))
        {
            sanitize_config(&mut info);
            if let Some(model) = info.get("model").and_then(Value::as_str).and_then(|s| s.split_once('/')) {
                info["model"] = json!({ "providerID": model.0, "model": model.1 });
            }
            return Json(json!([{
                "type": "document",
                "path": path.to_string_lossy(),
                "info": info,
            }]));
        }
    }
    Json(json!([]))
}

async fn located_list(State(app): State<Shared>) -> Json<Value> {
    Json(json!({ "location": { "directory": app.directory }, "data": [] }))
}

/// Reads the raw JSONC config document, keeping the fields `Config` does not model such as `experimental` flags.
fn raw_config(directory: &std::path::Path) -> Value {
    for name in ["opencode.jsonc", "opencode.json"] {
        if let Ok(text) = std::fs::read_to_string(directory.join(name)) {
            return serde_json::from_str(&opencode_core::config::strip_comments(&text)).unwrap_or(Value::Null);
        }
    }
    Value::Null
}

/// Whether a flag is enabled, resolved the way `FlagResolve.resolve` does for one key: local-only flags stay off
/// outside local/dev channels, `OPENCODE_FLAGS` wins, then `experimental.<key>` and `experimental.all_flags`, then the
/// channel default. `todo` is opt-in on every channel.
fn flag_enabled(app: &App, key: &str) -> bool {
    let channel = opencode_local::channel::Channels::from_env().channel;
    let local = matches!(channel.as_str(), "local" | "dev");
    if key == "opencode_api" && !local {
        return false;
    }
    let opt_in_only = key == "todo";
    let overrides = std::env::var("OPENCODE_FLAGS").unwrap_or_default();
    let mut all = false;
    let mut env = HashMap::new();
    for item in overrides.split(',').map(str::trim).filter(|item| !item.is_empty()) {
        if let Some(name) = item.strip_prefix('-') {
            env.insert(name.to_string(), false);
        } else if item == "all" {
            all = true;
        } else {
            env.insert(item.to_string(), true);
        }
    }
    if let Some(value) = env.get(key) {
        return *value;
    }
    if all && !opt_in_only {
        return true;
    }
    let raw = raw_config(&app.config_directory);
    let experimental = &raw["experimental"];
    if let Some(value) = experimental.get(key).and_then(Value::as_bool) {
        return value;
    }
    if !opt_in_only && experimental.get("all_flags").and_then(Value::as_bool) == Some(true) {
        return true;
    }
    if opt_in_only {
        return false;
    }
    local
}

/// The personal workspace reference the home-memory plugin adds, when its flag is on.
async fn reference_list(State(app): State<Shared>) -> Json<Value> {
    let mut data = Vec::new();
    if flag_enabled(&app, "home_memory")
        && let Some(root) = app.blob_dir.parent()
    {
        let directory = root.join("files");
        let skills = app.config_directory.join("skills");
        let memory = directory.join("memory");
        let docs = directory.join("docs");
        let scripts = directory.join("scripts");
        let description = format!(
            "Your personal workspace for helping this user across all projects and sessions. It persists between conversations and nothing in it is loaded automatically, so look here before asking the user something they may have told you before, and before redoing work.\n- {}: what you know about the user and want to remember: preferences, people, accounts, decisions, corrections they gave you. Notes that only apply to one project go in a folder per project, {}, named after the project. Rules every contributor should follow belong in the project's own AGENTS.md instead.\n- {}: documents you write or manage for the user.\n- {}: reusable scripts you build for recurring tasks.\n- {}: skills you write for the user's recurring workflows, one per {} in the standard SKILL.md format. They load automatically as available skills across sessions.\nRead, write, reorganize and delete anything in it whenever it helps. Keep files small and well named so grep finds them. Don't use it for throwaway scratch work.",
            memory.display(),
            memory.join("projects").join("<name>").display(),
            docs.display(),
            scripts.display(),
            skills.display(),
            skills.join("<name>").join("SKILL.md").display(),
        );
        data.push(json!({
            "name": "files",
            "path": directory.to_string_lossy(),
            "description": description,
            "source": { "type": "local", "path": directory.to_string_lossy() },
        }));
    }
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `GET /api/experimental/migration/v1`: `{status}` is `required` or `completed`. This port keeps its own sqlite
/// schema, so a v1 migration is always already done.
async fn migration_status() -> Json<Value> {
    Json(json!({ "status": "completed" }))
}

/// `POST /api/rpc/{rpc}/{method}`: dispatches built-in server RPCs (`server`, `session`, `mcp`, `lsp`) and forwards
/// any other id to the plugin host registered for it, with the generated client's error shapes.
async fn rpc_call(
    State(app): State<Shared>,
    Path((rpc, method)): Path<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(v)| v.get("input").cloned().unwrap_or(v)).unwrap_or(Value::Null);
    let output = match (rpc.as_str(), method.as_str()) {
        ("server", "info") => json!({ "version": VERSION, "directory": app.directory, "port": app.port }),
        ("server", "ping") => json!({ "ok": true, "input": input }),
        ("session", "active") => {
            let turns = app.turns.lock().unwrap_or_else(|poison| poison.into_inner());
            let ids: Vec<String> = turns.keys().cloned().collect();
            json!({ "sessions": ids })
        }
        ("mcp", "list") => {
            let mcp = app.mcp.lock().await;
            json!(mcp.clients.keys().collect::<Vec<_>>())
        }
        ("lsp", "status") => {
            let servers = app.lsp.status(std::path::Path::new(&app.directory)).await;
            json!({ "servers": servers })
        }
        ("opencode.goal", "get") => {
            let session = input.get("sessionID").and_then(Value::as_str).unwrap_or_default();
            let goal = app.goals.lock().unwrap_or_else(|poison| poison.into_inner()).get(session).cloned();
            match goal {
                Some(goal) => {
                    let mut value = json!({
                        "objective": goal["objective"],
                        "status": goal["status"],
                    });
                    if let Some(reason) = goal.get("reason").filter(|reason| !reason.is_null()) {
                        value["reason"] = reason.clone();
                    }
                    value
                }
                None => Value::Null,
            }
        }
        ("experimental.browser", "tunnel.ticket") | ("browser", "tunnel.ticket") => {
            let session = input.get("sessionID").and_then(Value::as_str).unwrap_or_default().trim();
            let connection = input.get("connectionID").and_then(Value::as_str).unwrap_or_default().trim();
            let protocol = input.get("protocol").and_then(Value::as_u64).unwrap_or(0);
            if session.is_empty() || connection.is_empty() || protocol != 1 {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "type": "invalid_input", "message": "Invalid browser tunnel ticket input" })),
                )
                    .into_response();
            }
            // Attachments register with their generation; the newest generation for this connection wins.
            let matching = {
                let attachments = app.browser_attachments.lock().unwrap_or_else(|poison| poison.into_inner());
                attachments
                    .iter()
                    .filter(|(candidate, _)| candidate.starts_with(&format!("{session}\0{connection}\0")))
                    .max_by_key(|(candidate, _)| {
                        candidate.rsplit('\0').next().and_then(|value| value.parse::<u64>().ok()).unwrap_or(0)
                    })
                    .map(|(candidate, _)| candidate.clone())
            };
            let Some(key) = matching else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "type": "unavailable", "message": "Browser is unavailable." })),
                )
                    .into_response();
            };
            let Some(attachment) =
                app.browser_attachments.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&key)
            else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "type": "unavailable", "message": "Browser is unavailable." })),
                )
                    .into_response();
            };
            let ticket = opencode_core::session::id("btkt");
            app.browser_tunnels.lock().unwrap_or_else(|poison| poison.into_inner()).insert(
                ticket.clone(),
                BrowserTunnelTicket {
                    session_id: session.to_string(),
                    connection_id: connection.to_string(),
                    protocol: 1,
                    directory: app.directory.clone(),
                    expires: now() + 30_000.0,
                    to_attachment: attachment.to_attachment,
                    from_attachment: attachment.from_attachment,
                },
            );
            json!({
                "ticket": ticket,
                "expiresIn": 30,
                "protocol": 1,
                "path": "/api/experimental/browser/tunnel",
            })
        }
        _ => return dispatch_plugin_rpc(&app, &rpc, &method, input).await,
    };
    Json(json!({ "output": output })).into_response()
}

/// Forwards one call to an externally registered plugin RPC host. An unroutable id answers the same
/// `rpc.unavailable` a closed registry does; a host defect answers `rpc.internal` without leaking its message.
async fn dispatch_plugin_rpc(app: &App, rpc: &str, method: &str, input: Value) -> Response {
    let bridge = app.rpc_bridge.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    let Some(bridge) = bridge else {
        return rpc_error("rpc.unavailable", format!("RPC is unavailable: {rpc}"));
    };
    match bridge.call(rpc, method, input).await {
        Ok(output) => Json(json!({ "output": output })).into_response(),
        Err(rpc_bridge::Failure::Unavailable(message)) => rpc_error("rpc.unavailable", message),
        Err(rpc_bridge::Failure::MethodNotFound(message)) => rpc_error("rpc.method_not_found", message),
        Err(rpc_bridge::Failure::HostError { kind, message, data }) => {
            let mut body = json!({ "_tag": "RpcError", "type": kind, "message": message });
            if let Some(data) = data {
                body["data"] = data;
            }
            (StatusCode::BAD_REQUEST, Json(body)).into_response()
        }
        Err(rpc_bridge::Failure::Internal) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "_tag": "RpcInternalError", "type": "rpc.internal", "message": "RPC call failed" })),
        )
            .into_response(),
    }
}

fn rpc_error(kind: &str, message: String) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "_tag": "RpcError", "type": kind, "message": message }))).into_response()
}

/// `McpResourceCatalogOutput`: what the connected MCP servers advertise, with the server each entry came from.
async fn mcp_resources(State(app): State<Shared>) -> Json<Value> {
    let mut resources = Vec::new();
    let mut templates = Vec::new();
    let mut mcp = app.mcp.lock().await;
    for (server, client) in mcp.clients.iter_mut() {
        if let Ok(list) = client.resources().await {
            for item in list {
                resources.push(json!({
                    "server": server,
                    "name": item["name"],
                    "uri": item["uri"],
                    "description": item.get("description"),
                    "mimeType": item.get("mimeType"),
                }));
            }
        }
        if let Ok(list) = client.resource_templates().await {
            for item in list {
                templates.push(json!({
                    "server": server,
                    "name": item["name"],
                    "uriTemplate": item["uriTemplate"],
                    "description": item.get("description"),
                    "mimeType": item.get("mimeType"),
                }));
            }
        }
    }
    Json(json!({
        "location": { "directory": app.directory },
        "data": { "resources": resources, "templates": templates },
    }))
}

/// `CommandListOutput`: the markdown commands in the project and config directories, plus MCP prompts (`server:name`).
async fn command_list(State(app): State<Shared>) -> Json<Value> {
    let mut discovered = Vec::new();
    for root in command_roots(&app) {
        let Ok(entries) = std::fs::read_dir(&root) else { continue };
        for entry in entries.flatten() {
            let path = entry.path();
            if !matches!(path.extension().and_then(|extension| extension.to_str()), Some("md") | Some("txt")) {
                continue;
            }
            let Some(name) = path.file_stem().and_then(|name| name.to_str()) else { continue };
            let description = std::fs::read_to_string(&path).ok().and_then(|text| {
                text.lines()
                    .find(|line| !line.trim().is_empty())
                    .map(|line| line.trim().trim_start_matches('#').trim().to_string())
            });
            discovered.push(json!({ "name": name, "description": description }));
        }
    }
    let mut mcp = app.mcp.lock().await;
    for (server, client) in mcp.clients.iter_mut() {
        let Ok(prompts) = client.prompts().await else { continue };
        for prompt in prompts {
            if let Some(name) = prompt["name"].as_str() {
                discovered.push(json!({
                    "name": format!("{server}:{name}"),
                    "description": prompt.get("description"),
                }));
            }
        }
    }
    drop(mcp);
    discovered.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
    discovered.dedup_by(|left, right| left["name"] == right["name"]);
    let automation = raw_config(&app.config_directory).get("automations").and_then(Value::as_bool).unwrap_or(true);
    let mut data = builtins::commands(automation);
    for command in discovered {
        if data.iter().any(|builtin| builtin["name"] == command["name"]) {
            continue;
        }
        data.push(command);
    }
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// The command directories: the project's and the config's, singular and plural.
fn command_roots(app: &App) -> Vec<std::path::PathBuf> {
    let mut roots = Vec::new();
    for folder in ["command", "commands"] {
        roots.push(std::path::Path::new(&app.directory).join(".opencode").join(folder));
        roots.push(app.config_directory.join(folder));
    }
    roots
}

/// `PUT /api/experimental/mcp/{server}`: starts a local or remote MCP server and caches its tools.
async fn mcp_add(State(app): State<Shared>, Path(server): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let config = input.get("config").cloned().unwrap_or(Value::Null);
    let server = match config["type"].as_str().unwrap_or("local") {
        "local" => {
            let Some(command) = config["command"]
                .as_array()
                .map(|parts| parts.iter().filter_map(Value::as_str).map(str::to_string).collect::<Vec<_>>())
            else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "config.command is required" })))
                    .into_response();
            };
            if command.is_empty() {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "config.command is empty" }))).into_response();
            }
            let environment = config["environment"]
                .as_object()
                .map(|env| {
                    env.iter()
                        .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_string())))
                        .collect()
                })
                .unwrap_or_default();
            opencode_core::mcp::Server::local(server, command, environment)
        }
        "remote" => {
            let Some(url) = config["url"].as_str().map(str::trim).filter(|url| !url.is_empty()) else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "config.url is required" }))).into_response();
            };
            let headers = config["headers"]
                .as_object()
                .map(|headers| {
                    headers
                        .iter()
                        .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_string())))
                        .collect()
                })
                .unwrap_or_default();
            let mut remote = opencode_core::mcp::Server::remote(server, url, headers);
            remote.oauth = opencode_core::mcp::oauth::OAuthConfig::from_value(config.get("oauth"));
            remote
        }
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("unsupported MCP server type: {other}") })),
            )
                .into_response();
        }
    };
    {
        let mut mcp = app.mcp.lock().await;
        mcp.configured.insert(server.name.clone(), server.clone());
    }
    match connect_mcp(&app, &server).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
    }
}

/// `DELETE /api/experimental/mcp/{server}`: drops the client, its configuration, and its tools.
async fn mcp_remove(State(app): State<Shared>, Path(server): Path<String>) -> StatusCode {
    {
        let mut mcp = app.mcp.lock().await;
        mcp.clients.remove(&server);
        mcp.configured.remove(&server);
        mcp.errors.remove(&server);
        mcp.needs_auth.remove(&server);
        mcp.entries.retain(|entry| entry.server != server);
        if let Some(close) = mcp.channel_closes.remove(&server) {
            let _ = close.send(true);
        }
    }
    let _ = app.bus.send(opencode_core::event::mcp_status_changed(&app.sequencer, &app.directory, &server));
    StatusCode::NO_CONTENT
}

/// `POST /api/experimental/mcp/{server}/connect`: starts a configured or dynamically added server.
async fn mcp_connect(State(app): State<Shared>, Path(server): Path<String>) -> Response {
    let found = {
        let mcp = app.mcp.lock().await;
        mcp.configured.get(&server).cloned()
    }
    .or_else(|| app.config().mcp.into_iter().find(|entry| entry.name == server));
    let Some(server) = found else {
        return not_found("mcp server");
    };
    match connect_mcp(&app, &server).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
    }
}

/// `POST /api/experimental/mcp/{server}/disconnect`: drops the client but keeps the configuration.
async fn mcp_disconnect(State(app): State<Shared>, Path(server): Path<String>) -> StatusCode {
    {
        let mut mcp = app.mcp.lock().await;
        mcp.clients.remove(&server);
        mcp.errors.remove(&server);
        mcp.needs_auth.remove(&server);
        mcp.entries.retain(|entry| entry.server != server);
        if let Some(close) = mcp.channel_closes.remove(&server) {
            let _ = close.send(true);
        }
    }
    let _ = app.bus.send(opencode_core::event::mcp_status_changed(&app.sequencer, &app.directory, &server));
    StatusCode::NO_CONTENT
}

/// Starts `server`, then publishes its tools in the MCP state. A remote `401` marks `needs_auth` and answers `Ok(())`
/// so callers (`mcp.add`, `mcp.connect`) can follow with OAuth through `/api/integration/mcp_<name>/connect/oauth`.
async fn connect_mcp(app: &Shared, server: &opencode_core::mcp::Server) -> Result<(), String> {
    let started = match opencode_core::mcp::Client::start_detailed(server).await {
        Ok(mut client) => match client.tools().await {
            Ok(tools) => Ok((client, tools)),
            Err(error) => Err(opencode_core::mcp::StartError::Other(error)),
        },
        Err(error) => Err(error),
    };
    match started {
        Ok((client, tools)) => {
            let mut mcp = app.mcp.lock().await;
            mcp.configured.insert(server.name.clone(), server.clone());
            mcp.errors.remove(&server.name);
            mcp.needs_auth.remove(&server.name);
            mcp.clients.insert(server.name.clone(), client);
            mcp.entries.retain(|entry| entry.server != server.name);
            for tool in tools {
                if let Some(name) = tool["name"].as_str() {
                    mcp.entries.push(McpEntry {
                        server: server.name.clone(),
                        tool: name.to_string(),
                        schema: tool.clone(),
                    });
                }
            }
            drop(mcp);
            let _ =
                app.bus.send(opencode_core::event::mcp_status_changed(&app.sequencer, &app.directory, &server.name));
            Ok(())
        }
        Err(opencode_core::mcp::StartError::NeedsAuth { message, www_authenticate }) => {
            let mut mcp = app.mcp.lock().await;
            mcp.configured.insert(server.name.clone(), server.clone());
            mcp.clients.remove(&server.name);
            mcp.entries.retain(|entry| entry.server != server.name);
            mcp.errors.remove(&server.name);
            mcp.needs_auth.insert(server.name.clone(), (message, www_authenticate));
            drop(mcp);
            let _ =
                app.bus.send(opencode_core::event::mcp_status_changed(&app.sequencer, &app.directory, &server.name));
            Ok(())
        }
        Err(opencode_core::mcp::StartError::Other(error)) => {
            let mut mcp = app.mcp.lock().await;
            mcp.configured.insert(server.name.clone(), server.clone());
            mcp.clients.remove(&server.name);
            mcp.entries.retain(|entry| entry.server != server.name);
            mcp.needs_auth.remove(&server.name);
            mcp.errors.insert(server.name.clone(), error.clone());
            drop(mcp);
            let _ =
                app.bus.send(opencode_core::event::mcp_status_changed(&app.sequencer, &app.directory, &server.name));
            Err(error)
        }
    }
}

/// `McpListOutput`: configured and connected MCP servers with their tagged status.
async fn mcp_list(State(app): State<Shared>) -> Json<Value> {
    let mcp = app.mcp.lock().await;
    let mut names: std::collections::BTreeSet<String> = mcp.configured.keys().cloned().collect();
    names.extend(mcp.clients.keys().cloned());
    names.extend(mcp.needs_auth.keys().cloned());
    let data: Vec<Value> = names
        .into_iter()
        .map(|name| {
            let status = if mcp.clients.contains_key(&name) {
                json!({ "status": "connected" })
            } else if let Some((error, _)) = mcp.needs_auth.get(&name) {
                json!({ "status": "needs_auth", "error": error })
            } else if let Some(error) = mcp.errors.get(&name) {
                json!({ "status": "failed", "error": error })
            } else {
                json!({ "status": "disabled" })
            };
            let mut entry = json!({ "name": name, "status": status });
            let has_oauth =
                mcp.configured.get(&name).map(|server| server.url.is_some() && server.oauth.enabled).unwrap_or(false);
            if has_oauth || mcp.needs_auth.contains_key(&name) {
                entry["integrationID"] = json!(format!("mcp_{name}"));
            }
            entry
        })
        .collect();
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `AgentListOutput`: the agents this client offers. `build` writes; `plan` is read-only, which the permission rules
/// the turn asks already express, so both list the same empty ruleset here.
fn agent_entries(app: &App) -> Vec<Value> {
    let model =
        app.config().default_model().map(|(provider, model)| json!({ "id": model.id, "providerID": provider.id }));
    let agent = |id: &str, description: &str| {
        let mut entry = json!({
            "id": id,
            "name": id,
            "request": { "settings": {}, "headers": {}, "body": {} },
            "description": description,
            "mode": "primary",
            "hidden": false,
            "permissions": [{ "action": "*", "resource": "*", "effect": "allow" }],
        });
        if let Some(model) = &model {
            entry["model"] = model.clone();
        }
        entry
    };
    vec![
        agent("build", "The default agent. Executes tools based on configured permissions."),
        agent("plan", "Plan mode. Read-only exploration before changing anything."),
    ]
}

async fn agent_list(State(app): State<Shared>) -> Json<Value> {
    Json(json!({ "location": { "directory": app.directory }, "data": agent_entries(&app) }))
}

async fn agent_get(State(app): State<Shared>, Path(agent): Path<String>) -> Response {
    match agent_entries(&app).into_iter().find(|entry| entry["id"] == json!(agent)) {
        Some(entry) => Json(json!({ "location": { "directory": app.directory }, "data": entry })).into_response(),
        None => not_found("agent"),
    }
}

/// The project as it stands, with any `PATCH /api/project/{id}` fields applied.
fn project_json(app: &App) -> Value {
    let now = now() as i64;
    let mut project = json!({
        "id": opencode_core::session::project_id(&app.directory),
        "canonical": app.directory,
        "time": { "created": now, "updated": now, "active": now },
        "sandboxes": [],
    });
    if let Some(overrides) = app.project.lock().unwrap_or_else(|poison| poison.into_inner()).as_ref() {
        for key in ["canonical", "name", "icon", "commands"] {
            if let Some(value) = overrides.get(key) {
                project[key] = value.clone();
            }
        }
        if let Some(updated) = overrides["time"]["updated"].as_i64() {
            project["time"]["updated"] = json!(updated);
        }
    }
    project
}

async fn projects(State(app): State<Shared>) -> Json<Value> {
    Json(json!([project_json(&app)]))
}

/// `PATCH /api/project/{id}`: renames the project or gives it an icon or commands. The overrides live in memory.
async fn project_update(State(app): State<Shared>, Path(project): Path<String>, body: Option<Json<Value>>) -> Response {
    if project != opencode_core::session::project_id(&app.directory) {
        return not_found("project");
    }
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let mut overrides = app.project.lock().unwrap_or_else(|poison| poison.into_inner());
    let entry = overrides.get_or_insert_with(|| json!({}));
    for key in ["canonical", "name", "icon", "commands"] {
        if let Some(value) = input.get(key) {
            entry[key] = value.clone();
        }
    }
    entry["time"] = json!({ "updated": now() as i64 });
    drop(overrides);
    Json(project_json(&app)).into_response()
}

/// `POST /api/location/reload`: re-reads the config so new providers and models are served from the next request.
async fn location_reload(State(app): State<Shared>) -> StatusCode {
    let config = read_config(&app.config_directory);
    let registry = integration_registry::Registry::new(
        &integration_registry::load_catalog(app.blob_dir.parent().unwrap_or(&app.blob_dir)),
        &integration_registry::load_config(&app.config_directory),
        integration_registry::env,
    );
    *app.config.write().unwrap_or_else(|poison| poison.into_inner()) = config;
    *app.integration_registry.write().unwrap_or_else(|poison| poison.into_inner()) = registry;
    StatusCode::NO_CONTENT
}

async fn location(State(app): State<Shared>) -> Json<Value> {
    let project_id = opencode_core::session::project_id(&app.directory);
    Json(json!({
        "directory": app.directory,
        "project": { "id": project_id, "directory": app.directory, "canonical": app.directory },
    }))
}

async fn vcs_branch_list(State(app): State<Shared>) -> Json<Value> {
    let data = git_lines(&app.directory, &["branch", "--format=%(refname:short)"]).await;
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// The non-empty lines `git` prints in `directory`; empty when the directory is not a repository.
async fn git_lines(directory: &str, args: &[&str]) -> Vec<String> {
    let output = tokio::process::Command::new("git").arg("-C").arg(directory).args(args).output().await;
    match output {
        Ok(output) if output.status.success() => String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

/// The repository's default branch: `origin/HEAD` when set, else the first of `main` and `master` that exists.
async fn default_branch(directory: &str) -> String {
    if let Some(branch) = git_lines(directory, &["symbolic-ref", "--short", "refs/remotes/origin/HEAD"]).await.first() {
        return branch.trim_start_matches("origin/").to_string();
    }
    for candidate in ["main", "master"] {
        if !git_lines(directory, &["rev-parse", "--verify", "--quiet", candidate]).await.is_empty() {
            return candidate.to_string();
        }
    }
    "HEAD".to_string()
}

/// `git diff <range>` split per file into `FileDiffInfo` documents.
async fn diff_range(directory: &str, range: &str, context: u32) -> Vec<Value> {
    let output = tokio::process::Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(["diff", "--no-color", "-M", &format!("--unified={context}"), range])
        .output()
        .await;
    let Ok(output) = output else { return Vec::new() };
    if !output.status.success() {
        return Vec::new();
    }
    parse_patch(&String::from_utf8_lossy(&output.stdout))
}

/// Splits one `git diff` into a `FileDiffInfo` per file: path, patch, line counts, and whether it was added or deleted.
fn parse_patch(text: &str) -> Vec<Value> {
    let mut files = Vec::new();
    let mut patch = String::new();
    let mut push = |patch: &mut String| {
        if let Some(document) = file_diff(patch) {
            files.push(document);
        }
        patch.clear();
    };
    for line in text.split_inclusive('\n') {
        if line.starts_with("diff --git ") && !patch.is_empty() {
            push(&mut patch);
        }
        if !patch.is_empty() || line.starts_with("diff --git ") {
            patch.push_str(line);
        }
    }
    if !patch.is_empty() {
        push(&mut patch);
    }
    files
}

/// One file's part of a patch.
fn file_diff(patch: &str) -> Option<Value> {
    let header = patch.lines().next()?;
    let rest = header.strip_prefix("diff --git ")?;
    let file = rest.rsplit(" b/").next().unwrap_or(rest).to_string();
    let mut additions = 0i64;
    let mut deletions = 0i64;
    for line in patch.lines() {
        if line.starts_with("+++") || line.starts_with("---") {
            continue;
        }
        if line.starts_with('+') {
            additions += 1;
        } else if line.starts_with('-') {
            deletions += 1;
        }
    }
    let status = if patch.contains("new file mode") {
        "added"
    } else if patch.contains("deleted file mode") {
        "deleted"
    } else {
        "modified"
    };
    Some(json!({
        "file": file,
        "patch": patch,
        "additions": additions,
        "deletions": deletions,
        "status": status,
    }))
}

/// The untracked files as added patches, or their top-level folders when `folders`.
async fn untracked_files(directory: &str, folders: bool) -> Vec<Value> {
    let paths = git_lines(directory, &["ls-files", "--others", "--exclude-standard"]).await;
    if folders {
        let mut tops: Vec<String> = Vec::new();
        for path in paths {
            let top = path.split('/').next().unwrap_or(&path).to_string();
            if !tops.contains(&top) {
                tops.push(top);
            }
        }
        return tops
            .into_iter()
            .map(|top| json!({ "file": top, "patch": "", "additions": 0, "deletions": 0, "status": "added" }))
            .collect();
    }
    let mut out = Vec::new();
    for path in paths {
        let Ok(bytes) = tokio::fs::read(std::path::Path::new(directory).join(&path)).await else { continue };
        if bytes.len() > 1024 * 1024 {
            continue;
        }
        let text = String::from_utf8_lossy(&bytes);
        let mut patch = format!("diff --git a/{path} b/{path}\nnew file mode 100644\n--- /dev/null\n+++ b/{path}\n");
        patch.push_str(&format!("@@ -0,0 +1,{} @@\n", text.lines().count().max(1)));
        for line in text.lines() {
            patch.push('+');
            patch.push_str(line);
            patch.push('\n');
        }
        if !text.ends_with('\n') {
            patch.push_str("\\ No newline at end of file\n");
        }
        let additions = text.lines().count() as i64;
        out.push(json!({
            "file": path,
            "patch": patch,
            "additions": additions,
            "deletions": 0,
            "status": "added",
        }));
    }
    out
}

async fn vcs(State(app): State<Shared>) -> Json<Value> {
    let branch = tokio::process::Command::new("git")
        .args(["-C", &app.directory, "rev-parse", "--abbrev-ref", "HEAD"])
        .output()
        .await
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .filter(|branch| !branch.is_empty() && branch != "HEAD");
    let mut data = json!({ "branch": {} });
    if let Some(branch) = branch {
        data["provider"] = json!("git");
        data["branch"]["current"] = json!(branch);
    }
    Json(json!({
        "location": { "directory": app.directory },
        "data": data,
    }))
}

/// Reads `opencode.jsonc` from the client's config directory; a missing file is an empty config.
fn read_config(directory: &std::path::Path) -> opencode_core::Config {
    let mut config = opencode_core::Config::default();
    for name in ["opencode.jsonc", "opencode.json"] {
        if let Ok(text) = std::fs::read_to_string(directory.join(name)) {
            config = opencode_core::Config::parse(&text);
            break;
        }
    }
    config
}

/// `ProviderInfo`. Credentials never leave the server: `settings` carries the endpoint only.
fn provider_json(config: &opencode_core::Config, directory: &str) -> Value {
    let data: Vec<Value> = config
        .providers
        .iter()
        .map(|provider| {
            let mut entry = json!({
                "id": provider.id,
                "integrationID": provider.id,
                "name": provider.name,
                "package": provider.package,
                "activation": "enabled",
                "settings": { "baseURL": provider.base_url },
            });
            if !provider.headers.is_empty() {
                let headers: serde_json::Map<String, Value> =
                    provider.headers.iter().map(|(name, value)| (name.clone(), json!(value))).collect();
                entry["headers"] = Value::Object(headers);
            }
            if !provider.body.is_empty() {
                entry["body"] = Value::Object(provider.body.clone());
            }
            entry
        })
        .collect();
    json!({ "location": { "directory": directory }, "data": data })
}

fn model_json(config: &opencode_core::Config, directory: &str) -> Value {
    // Newest release first, as the client orders its available models; the configured default is not special.
    let mut entries = config
        .providers
        .iter()
        .flat_map(|provider| provider.models.iter().map(move |model| (model.released, model_info(provider, model))))
        .collect::<Vec<_>>();
    entries.sort_by_key(|entry| std::cmp::Reverse(entry.0));
    let data = entries.into_iter().map(|(_, info)| info).collect::<Vec<_>>();
    json!({ "location": { "directory": directory }, "data": data })
}

fn model_info(provider: &opencode_core::Provider, model: &opencode_core::config::Model) -> Value {
    let mut limit = json!({ "context": model.context, "output": model.output });
    if let Some(input) = model.input_limit {
        limit["input"] = json!(input);
    }
    let mut settings = json!({ "baseURL": provider.base_url, "provider": provider.id });
    if let Some(extra) = model.settings.as_ref().and_then(Value::as_object) {
        for (key, value) in extra {
            settings[key] = value.clone();
        }
    }
    let headers: serde_json::Map<String, Value> =
        model.headers.iter().map(|(name, value)| (name.clone(), json!(value))).collect();
    let mut info = json!({
        // The model's own id: the client resolves a ModelRef by (providerID, id).
        "id": model.id,
        "modelID": model.id,
        "providerID": provider.id,
        "name": model.name,
        "capabilities": {
            "tools": model.tools,
            "input": model.input,
            "output": model.output_modalities,
            "temperature": model.temperature,
        },
        "type": model.model_type,
        "variants": model.variants.iter().map(variant_info).collect::<Vec<_>>(),
        "package": model.package,
        "settings": settings,
        "compatibility": model.compatibility.clone().unwrap_or_else(|| if model.reasoning {
            json!({ "reasoningField": "reasoning_content" })
        } else {
            json!({})
        }),
        "time": { "released": model.released },
        "cost": if model.cost.as_array().is_some_and(|cost| !cost.is_empty()) {
            model.cost.clone()
        } else {
            json!([{ "input": 0, "output": 0, "cache": { "read": 0, "write": 0 } }])
        },
        "status": model.status,
        "enabled": true,
        "limit": limit,
    });
    if let Some(family) = &model.family {
        info["family"] = json!(family);
    }
    if !model.body.is_empty() {
        info["body"] = Value::Object(model.body.clone());
    }
    if !model.headers.is_empty() {
        info["headers"] = Value::Object(headers);
    }
    info
}

/// `ModelVariant`: the id, headers, body and settings of one selectable request shape.
fn variant_info(variant: &opencode_core::config::Variant) -> Value {
    let headers: serde_json::Map<String, Value> =
        variant.headers.iter().map(|(name, value)| (name.clone(), json!(value))).collect();
    json!({
        "id": variant.id,
        "headers": headers,
        "body": variant.body,
        "settings": variant.settings,
    })
}

async fn provider_list(State(app): State<Shared>) -> Json<Value> {
    Json(provider_json(&app.config(), &app.directory))
}

async fn provider_get(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    let list = provider_json(&app.config(), &app.directory);
    match list["data"].as_array().and_then(|entries| entries.iter().find(|entry| entry["id"] == json!(id))).cloned() {
        Some(entry) => Json(json!({ "location": { "directory": app.directory }, "data": entry })).into_response(),
        None => not_found("provider"),
    }
}

async fn model_list(State(app): State<Shared>, axum::extract::RawQuery(query): axum::extract::RawQuery) -> Response {
    let url = opencode_api_types::js::parse_url(&format!("http://localhost/?{}", query.unwrap_or_default()))
        .expect("constant base URL");
    let mut types = Vec::new();
    for (_, value) in url.query_pairs().filter(|(key, _)| key == "types") {
        if !matches!(value.as_ref(), "chat" | "image" | "video" | "decision") {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"_tag":"InvalidRequestError","field":"types","message":"Unknown model type"})),
            )
                .into_response();
        }
        if !types.contains(&value.to_string()) {
            types.push(value.to_string());
        }
    }
    if types.is_empty() {
        types.push("chat".to_string());
    }
    let mut document = model_json(&app.config(), &app.directory);
    let entries = document["data"].as_array().cloned().unwrap_or_default();
    document["data"] = json!(
        types
            .iter()
            .flat_map(|kind| entries.iter().filter(move |entry| entry["type"] == json!(kind)).cloned())
            .collect::<Vec<_>>()
    );
    Json(document).into_response()
}

async fn model_default(State(app): State<Shared>) -> Json<Value> {
    let data = app.config().default_model().map(|(provider, model)| model_info(provider, model));
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `SessionActiveOutput`: which sessions currently have a turn running in this server process.
async fn active_sessions(State(app): State<Shared>) -> Json<Value> {
    let turns = app.turns.lock().unwrap_or_else(|poison| poison.into_inner());
    let mut data = serde_json::Map::new();
    for id in turns.keys() {
        data.insert(id.clone(), json!({ "type": "running" }));
    }
    Json(json!({ "data": Value::Object(data) }))
}

async fn session_list(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let all = app.store.list().await;
    let limit = query.get("limit").and_then(|limit| limit.parse::<usize>().ok()).unwrap_or(50).clamp(1, 200);
    let start = query
        .get("cursor")
        .and_then(|cursor| {
            let decoded = base64::engine::general_purpose::STANDARD.decode(cursor).ok()?;
            let anchor: Value = serde_json::from_slice(&decoded).ok()?;
            let id = anchor["anchor"]["id"].as_str()?;
            all.iter().position(|session| session["id"] == json!(id)).map(|position| position + 1)
        })
        .unwrap_or(0);
    let end = (start + limit).min(all.len());
    let data: Vec<Value> = all[start..end].to_vec();
    let mut cursor = json!({});
    if let Some(first) = all.get(start) {
        cursor["previous"] = json!(session_anchor(first, "previous"));
    }
    if let Some(last) = all.get(end.saturating_sub(1)) {
        cursor["next"] = json!(session_anchor(last, "next"));
    }
    Json(json!({ "data": data, "cursor": cursor }))
}

/// The base64 JSON anchor the TypeScript server uses for session pagination.
fn session_anchor(session: &Value, direction: &str) -> String {
    let anchor = json!({
        "anchor": { "id": session["id"], "time": session["time"]["created"], "direction": direction },
    });
    base64::engine::general_purpose::STANDARD.encode(anchor.to_string())
}

async fn session_create(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let directory = input
        .get("location")
        .and_then(|location| location.get("directory"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| app.directory.clone());

    let mut session = Session::new(directory);
    if let Some(id) = input.get("id").and_then(Value::as_str) {
        session.id = id.to_string();
    }
    session.parent_id = input.get("parentID").and_then(Value::as_str).map(str::to_string);
    session.title = input.get("title").and_then(Value::as_str).map(str::to_string);
    session.agent = input.get("agent").and_then(Value::as_str).map(str::to_string);
    session.model = input.get("model").filter(|model| !model.is_null()).cloned();
    // The TypeScript server hands back a session that already names an agent and a model; a client that reads them
    // (the composer does, to decide what a prompt means) refuses to send without them.
    if session.agent.is_none() {
        session.agent = Some("build".to_string());
    }
    if session.model.is_none() {
        session.model =
            app.config().default_model().map(|(provider, model)| json!({ "id": model.id, "providerID": provider.id }));
    }

    match app.store.create(session).await {
        Ok(value) => {
            let _ = app.bus.send(opencode_core::event::session_created(&app.sequencer, &value));
            Json(json!({ "data": value })).into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

async fn session_get(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    match app.store.get(&id).await {
        Some(value) => Json(json!({ "data": value })).into_response(),
        None => not_found("session"),
    }
}

async fn session_update(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let edit = move |session: &mut Session| {
        if let Some(title) = input.get("title").and_then(Value::as_str) {
            session.title = Some(title.to_string());
        }
        if let Some(archived) = input.get("time").and_then(|time| time.get("archived")) {
            session.archived = archived.as_f64().or(Some(now()));
        }
        if let Some(agent) = input.get("agent").and_then(Value::as_str) {
            session.agent = Some(agent.to_string());
        }
        if let Some(model) = input.get("model").filter(|model| !model.is_null()) {
            session.model = Some(model.clone());
        }
    };
    match app.store.update(&id, edit).await {
        Ok(Some(value)) => Json(value).into_response(),
        Ok(None) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

async fn session_delete(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    match app.store.delete(&id).await {
        Ok(true) => {
            app.session_environments.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&id);
            let _ = app.bus.send(opencode_core::event::session_deleted(&app.sequencer, &id));
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(false) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `GET /api/session/{id}/message/{message}`: one message of the transcript, in `data` mode.
async fn message_get(State(app): State<Shared>, Path((id, message)): Path<(String, String)>) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    match app.store.message_value(&id, &message).await {
        Some(value) => Json(json!({ "data": value })).into_response(),
        None => not_found("message"),
    }
}

/// `MessageListOutput`: one keyset page of the transcript. `order` defaults to `desc`, as the client's head read asks.
async fn message_list(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    let limit = query.get("limit").and_then(|value| value.parse::<i64>().ok());
    let (data, next) = app
        .store
        .message_page(
            &id,
            limit,
            query.get("order").map(String::as_str),
            query.get("cursor").map(String::as_str),
            query.get("type").map(String::as_str),
        )
        .await;
    let mut cursor = json!({});
    if let Some(next) = next {
        cursor["next"] = json!(next);
    }
    Json(json!({ "data": data, "cursor": cursor })).into_response()
}

/// `POST /api/session/{id}/prompt`. The turn runs beside the reply, so the client is answered at once.
async fn prompt(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let Some(session) = app.store.get(&id).await else {
        return not_found("session");
    };
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(text) = input.get("text").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "text is required" }))).into_response();
    };
    let text = text.to_string();

    let Some((provider, model)) = pick_model(&app, &input, session.get("model")) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "no model configured" }))).into_response();
    };

    let delivery = input.get("delivery").and_then(Value::as_str).unwrap_or("queue").to_string();
    let user = opencode_core::message::Message::user(text.clone());
    let user_id = user.id().to_string();
    let created = now();
    let mut payload = json!({ "text": text });
    for key in ["files", "agents", "skills", "metadata"] {
        if let Some(value) = input.get(key).filter(|value| !value.is_null()) {
            payload[key] = value.clone();
        }
    }
    let inbox_row = json!({
        "id": user_id,
        "sessionID": id,
        "time": { "created": created },
        "type": "user",
        "payload": payload,
        "delivery": delivery,
    });

    // A running turn wins: the prompt waits in the inbox (steer interrupts and goes to the front).
    if app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&id) {
        let item = json!({ "type": "user", "payload": inbox_row["payload"], "delivery": delivery });
        if delivery == "steer"
            && let Some(cancel) = app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).get(&id)
        {
            let _ = cancel.send(true);
        }
        {
            let mut inbox = app.inbox.lock().unwrap_or_else(|poison| poison.into_inner());
            let queue = inbox.entry(id.clone()).or_default();
            if delivery == "steer" {
                queue.insert(0, inbox_row.clone());
            } else {
                queue.push(inbox_row.clone());
            }
        }
        let _ = app.bus.send(opencode_core::event::inbox_enqueued(&app.sequencer, &id, &user_id, &item));
        return Json(json!({ "data": inbox_row })).into_response();
    }

    if let Err(error) = app.store.append(&id, user).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }

    let assistant = opencode_core::message::Message::assistant(json!({ "id": model.id, "providerID": provider.id }));
    let assistant_id = assistant.id().to_string();
    if let Err(error) = app.store.append(&id, assistant).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }

    let (cancel, receiver) = tokio::sync::watch::channel(false);
    app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).insert(id.clone(), cancel);
    if app
        .store
        .get(&id)
        .await
        .and_then(|session| session.get("title").and_then(Value::as_str).map(str::to_string))
        .is_none()
    {
        tokio::spawn(generate_title(app.clone(), id.clone(), provider.clone(), model.clone(), text.clone()));
    }
    tokio::spawn(turn::run(app.clone(), id.clone(), provider, model, receiver, assistant_id));

    Json(json!({ "data": inbox_row })).into_response()
}

/// Names a fresh session from its first message, through the same provider as the turn, and publishes
/// `session.renamed`. A model that answers with nothing leaves the session unnamed.
async fn generate_title(
    app: Shared,
    session: String,
    provider: opencode_core::Provider,
    model: opencode_core::config::Model,
    text: String,
) {
    let messages = vec![
        json!({ "role": "system", "content": "You name conversations. Reply with the title only." }),
        json!({
            "role": "user",
            "content": format!(
                "Write a title of at most six words for a conversation that starts with this message. No quotes.\n\n{text}"
            ),
        }),
    ];
    let (_cancel, mut receiver) = tokio::sync::watch::channel(false);
    let Ok(streamed) =
        opencode_core::provider::stream(&app.http, &provider, &model, &messages, None, &mut receiver, |_| {}).await
    else {
        return;
    };
    let title: String = streamed
        .text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
        .trim_matches('"')
        .trim()
        .chars()
        .take(80)
        .collect();
    if title.is_empty() {
        return;
    }
    let edit = {
        let title = title.clone();
        move |session: &mut Session| session.title = Some(title.clone())
    };
    if matches!(app.store.update(&session, edit).await, Ok(Some(_))) {
        let _ = app.bus.send(opencode_core::event::session_renamed(&app.sequencer, &session, &title));
    }
}

/// `POST /api/session/{id}/generate`: one model answer with no tools and no transcript write, for the callers that
/// want a completion rather than a turn (titles, summaries, plugin prompts).
async fn session_generate(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(prompt) = input.get("prompt").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "prompt is required" }))).into_response();
    };
    let session_model = app.store.get(&id).await.and_then(|row| row.get("model").cloned());
    let Some((provider, model)) = pick_model(&app, &input, session_model.as_ref()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "no model configured" }))).into_response();
    };

    let messages = vec![
        json!({ "role": "system", "content": opencode_core::provider::SYSTEM }),
        json!({ "role": "user", "content": prompt }),
    ];
    let (_cancel, mut receiver) = tokio::sync::watch::channel(false);
    match opencode_core::provider::stream(&app.http, &provider, &model, &messages, None, &mut receiver, |_| {}).await {
        Ok(streamed) => Json(json!({
            "data": {
                "text": streamed.text,
                "tokens": {
                    "input": streamed.input,
                    "output": streamed.output,
                    "reasoning": 0,
                    "cache": { "read": 0, "write": 0 },
                },
                "cost": 0.0,
            }
        }))
        .into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// The provider and model a turn uses: the request's `model`, else the configured default.
/// Resolves a `ModelRef` (`{providerID, id|modelID, variant?}`) against the configured providers.
fn resolve_model_ref(
    config: &opencode_core::Config,
    reference: &Value,
) -> Option<(opencode_core::Provider, opencode_core::config::Model)> {
    let provider = reference.get("providerID").and_then(Value::as_str)?;
    let id = reference.get("id").or_else(|| reference.get("modelID")).and_then(Value::as_str)?;
    let (provider, model) = config.model(provider, id)?;
    let mut model = model.clone();
    if let Some(variant) = reference.get("variant").and_then(Value::as_str) {
        model.variant = model.variants.iter().find(|entry| entry.id == variant).cloned();
    }
    Some((provider.clone(), model))
}

/// The model a turn runs with: the request's ref, else the session's pinned ref, else the configured default.
fn pick_model(
    app: &App,
    input: &Value,
    session_model: Option<&Value>,
) -> Option<(opencode_core::Provider, opencode_core::config::Model)> {
    let config = app.config();
    if let Some(reference) = input.get("model").filter(|model| model.is_object())
        && let Some(resolved) = resolve_model_ref(&config, reference)
    {
        return Some(resolved);
    }
    if let Some(reference) = session_model.filter(|model| model.is_object())
        && let Some(resolved) = resolve_model_ref(&config, reference)
    {
        return Some(resolved);
    }
    config.default_model().map(|(provider, model)| (provider.clone(), model.clone()))
}

/// `POST /api/session/{id}/fork`: a copy of the session, optionally cut before a message.
async fn session_fork(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let before = input.get("before").and_then(Value::as_str);
    match app.store.fork(&id, before).await {
        Ok(Some(value)) => {
            let _ = app.bus.send(opencode_core::event::session_created(&app.sequencer, &value));
            Json(json!({ "data": value })).into_response()
        }
        Ok(None) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `POST /api/session/{id}/revert/stage`: mark where a revert would cut the transcript.
async fn revert_stage(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(message) = input.get("messageID").and_then(Value::as_str) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "messageID is required" }))).into_response();
    };
    match app.store.stage_revert(&id, Some(message)).await {
        Ok(Some(_)) => Json(json!({ "data": { "messageID": message } })).into_response(),
        Ok(None) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `DELETE /api/session/{id}/revert`: discard a staged revert.
async fn revert_clear(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    match app.store.stage_revert(&id, None).await {
        Ok(Some(_)) => StatusCode::NO_CONTENT.into_response(),
        Ok(None) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `POST /api/session/{id}/revert/commit`: apply the staged revert, dropping the messages it covers.
async fn revert_commit(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    match app.store.commit_revert(&id).await {
        Ok(Some(_)) => StatusCode::NO_CONTENT.into_response(),
        Ok(None) => not_found("revert"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `POST /api/session/{id}/model`: the composer pins the model it will send with. The reply is empty; the session row
/// carries the choice from here on.
async fn switch_model(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let model = input.get("model").filter(|model| !model.is_null()).cloned();
    let edit = move |session: &mut Session| {
        if let Some(model) = model {
            session.model = Some(model);
        }
    };
    match app.store.update(&id, edit).await {
        Ok(Some(_)) => StatusCode::NO_CONTENT.into_response(),
        Ok(None) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `POST /api/session/{id}/agent`: same, for the agent the next turn runs as.
async fn switch_agent(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let agent = input.get("agent").and_then(Value::as_str).map(str::to_string);
    let edit = move |session: &mut Session| {
        if let Some(agent) = agent {
            session.agent = Some(agent);
        }
    };
    match app.store.update(&id, edit).await {
        Ok(Some(_)) => StatusCode::NO_CONTENT.into_response(),
        Ok(None) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `POST /api/session/{id}/view`: the client reports that it looked at a session. Nothing is stored yet.
async fn session_view() -> StatusCode {
    StatusCode::NO_CONTENT
}

/// `SessionInboxListOutput`: prompts waiting for the session. This port runs a prompt immediately, so nothing queues.
async fn session_inbox(State(app): State<Shared>, Path(id): Path<String>) -> Json<Value> {
    let data = app.inbox.lock().unwrap_or_else(|poison| poison.into_inner()).get(&id).cloned().unwrap_or_default();
    Json(json!({ "data": data }))
}

/// `PUT /api/session/{id}/environment`: replace the local shell environment for an existing session.
async fn environment(
    State(app): State<Shared>,
    Path(id): Path<String>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let invalid = |message: &str, kind: &str| {
        (StatusCode::BAD_REQUEST, Json(json!({ "_tag": "InvalidRequestError", "kind": kind, "message": message })))
            .into_response()
    };
    // Session.ID accepts strings starting with `ses`, including IDs supplied by clients.
    if !id.starts_with("ses") {
        return invalid("Expected a session ID starting with ses", "Params");
    }
    let variables = body.ok().and_then(|Json(input)| {
        serde_json::from_value::<HashMap<String, String>>(input.get("variables")?.clone()).ok()
    });
    let Some(variables) = variables else {
        return invalid("Expected variables to be a record of strings", "Payload");
    };
    if app.store.get(&id).await.is_none() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "_tag": "SessionNotFoundError", "sessionID": id, "message": format!("Session not found: {id}") })),
        )
            .into_response();
    }
    app.session_environments.lock().unwrap_or_else(|poison| poison.into_inner()).insert(id, variables);
    StatusCode::NO_CONTENT.into_response()
}

/// `POST /api/session/{id}/interrupt`.
async fn interrupt(State(app): State<Shared>, Path(id): Path<String>) -> Json<Value> {
    let mut turns = app.turns.lock().unwrap_or_else(|poison| poison.into_inner());
    let interrupted = match turns.remove(&id) {
        Some(cancel) => {
            let _ = cancel.send(true);
            true
        }
        None => false,
    };
    drop(turns);
    if interrupted {
        let mut goals = app.goals.lock().unwrap_or_else(|poison| poison.into_inner());
        if let Some(goal) = goals.get_mut(&id).filter(|goal| goal["status"] == json!("active")) {
            goal["status"] = json!("paused");
            goal["reason"] = json!("Interrupted");
            goal["updatedAt"] = json!(now());
        }
        drop(goals);
        persist_goals(&app);
    }
    Json(json!({ "interrupted": interrupted }))
}

async fn permission_list(State(app): State<Shared>, Path(id): Path<String>) -> Json<Value> {
    let data: Vec<Value> = app
        .permission_requests
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .filter(|doc| doc["sessionID"] == json!(id))
        .map(permission_request)
        .collect();
    Json(json!({ "data": data }))
}

async fn permission_reply(
    State(app): State<Shared>,
    Path((id, request)): Path<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let decision =
        input.get("decision").or_else(|| input.get("reply")).and_then(Value::as_str).unwrap_or("reject").to_string();
    let pending = app.permissions.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&request);
    let Some((sender, action, resources)) = pending else {
        // A request recorded by `POST /api/session/{id}/permission` has no waiting tool; the answer sets its effect.
        let mut requests = app.permission_requests.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(doc) = requests.get_mut(&request) else {
            return (StatusCode::NOT_FOUND, Json(json!({ "error": "permission request not found" }))).into_response();
        };
        doc["effect"] = json!(match decision.as_str() {
            "once" | "always" => "allow",
            "reject" => "deny",
            _ => "ask",
        });
        drop(requests);
        let _ = app.bus.send(opencode_core::event::permission_replied(&app.sequencer, &id, &request, &decision));
        return StatusCode::NO_CONTENT.into_response();
    };
    if decision == "always" {
        let mut saved = app.saved.lock().unwrap_or_else(|poison| poison.into_inner());
        if !saved.iter().any(|entry| entry["action"] == json!(action)) {
            let created = now();
            saved.push(json!({
                "id": opencode_core::session::id("per"),
                "projectID": opencode_core::session::project_id(&app.directory),
                "action": action.clone(),
                "resource": resources.first().cloned().unwrap_or_else(|| "*".to_string()),
                "time": { "created": created, "updated": created },
            }));
        }
    }
    let _ = app.bus.send(opencode_core::event::permission_replied(&app.sequencer, &id, &request, &decision));
    let _ = sender.send(decision);
    StatusCode::NO_CONTENT.into_response()
}

/// `FileListOutput`: one directory's entries. The walk runs on the blocking pool.
async fn fs_list(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Response {
    let relative = query.get("path").cloned().unwrap_or_default();
    let directory = app.directory.clone();
    match tokio::task::spawn_blocking(move || list_directory(&directory, &relative)).await {
        Ok(Ok(entries)) => Json(json!({ "location": { "directory": app.directory }, "data": entries })).into_response(),
        Ok(Err(error)) => (StatusCode::NOT_FOUND, Json(json!({ "error": error }))).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

fn list_directory(directory: &str, relative: &str) -> Result<Vec<Value>, String> {
    let base = std::path::Path::new(directory).join(relative);
    let entries = std::fs::read_dir(&base).map_err(|error| error.to_string())?;
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == ".git" {
            continue;
        }
        let kind = match entry.file_type() {
            Ok(kind) if kind.is_dir() => "directory",
            Ok(_) => "file",
            Err(_) => continue,
        };
        let path = if relative.is_empty() || relative == "." {
            name
        } else {
            format!("{}/{name}", relative.trim_end_matches('/'))
        };
        out.push(json!({ "path": path, "type": kind }));
    }
    out.sort_by(|a, b| {
        let key = |value: &Value| (value["type"] != "directory", value["path"].as_str().unwrap_or("").to_lowercase());
        key(a).cmp(&key(b))
    });
    Ok(out)
}

/// `FileFindOutput`: a bounded substring search over the tree.
async fn fs_find(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Response {
    let needle = query.get("query").cloned().unwrap_or_default().to_lowercase();
    let limit = query.get("limit").and_then(|value| value.parse::<usize>().ok()).unwrap_or(50).min(500);
    let directory = app.directory.clone();
    match tokio::task::spawn_blocking(move || find_entries(&directory, &needle, limit)).await {
        Ok(entries) => Json(json!({ "location": { "directory": app.directory }, "data": entries })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

const SKIPPED: [&str; 6] = [".git", "node_modules", "target", "dist", ".venv", "__pycache__"];
const MAX_DEPTH: usize = 8;
const MAX_VISITED: usize = 50_000;

fn find_entries(directory: &str, needle: &str, limit: usize) -> Vec<Value> {
    let mut found = Vec::new();
    let mut visited = 0usize;
    let mut queue = std::collections::VecDeque::from([(String::new(), 0usize)]);
    while let Some((relative, depth)) = queue.pop_front() {
        if found.len() >= limit || visited >= MAX_VISITED || depth > MAX_DEPTH {
            break;
        }
        let Ok(read) = std::fs::read_dir(std::path::Path::new(directory).join(&relative)) else { continue };
        for entry in read.flatten() {
            visited += 1;
            if visited >= MAX_VISITED {
                break;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if SKIPPED.contains(&name.as_str()) {
                continue;
            }
            let path = if relative.is_empty() { name.clone() } else { format!("{relative}/{name}") };
            let is_dir = entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false);
            if needle.is_empty() || path.to_lowercase().contains(needle) {
                found.push(json!({ "path": path, "type": if is_dir { "directory" } else { "file" } }));
                if found.len() >= limit {
                    break;
                }
            }
            if is_dir {
                queue.push_back((path, depth + 1));
            }
        }
    }
    found
}

/// `GET /api/fs/read/*`: a file's bytes.
async fn fs_read(State(app): State<Shared>, Path(path): Path<String>) -> Response {
    let path = path.trim_start_matches('/').to_string();
    let directory = app.directory.clone();
    let read = tokio::task::spawn_blocking(move || {
        let resolved =
            opencode_core::tool::resolve(std::path::Path::new(&directory), &path).map_err(|error| error.to_string())?;
        std::fs::read(&resolved).map_err(|error| error.to_string())
    })
    .await;
    match read {
        Ok(Ok(bytes)) => ([(axum::http::header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response(),
        Ok(Err(error)) => (StatusCode::NOT_FOUND, Json(json!({ "error": error }))).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// Server-sent events: `server.connected` first, then everything published on the bus.
async fn event_stream(State(app): State<Shared>) -> impl IntoResponse {
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures_util::StreamExt;
    use futures_util::stream;

    let bus = app.bus.subscribe();
    let connected = json!({
        "id": opencode_core::session::id("evt"),
        "created": opencode_core::session::now(),
        "version": 1,
        "durable": { "aggregateID": "server", "seq": 0, "version": 1 },
        "type": "server.connected",
        "data": { "stream": "main" },
    });
    let first = stream::iter(vec![
        Ok::<_, std::convert::Infallible>(Event::default().data(connected.to_string())),
        Ok(Event::default().comment("heartbeat")),
    ]);
    let rest = stream::unfold(bus, |mut receiver| async move {
        loop {
            match receiver.recv().await {
                Ok(value) => {
                    // SSE `id:` carries the event id, as the TypeScript server sends it.
                    let id = value.get("id").and_then(Value::as_str).unwrap_or_default().to_string();
                    return Some((
                        Ok::<_, std::convert::Infallible>(Event::default().id(id).data(value.to_string())),
                        receiver,
                    ));
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(first.chain(rest))
        .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(2)).text("heartbeat"))
}

async fn log_requests(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let method = request.method().clone();
    let uri = request.uri().clone();
    let response = next.run(request).await;
    eprintln!("{method} {uri} -> {}", response.status().as_u16());
    response
}

async fn unimplemented(method: axum::http::Method, uri: axum::http::Uri) -> Response {
    let path = uri.path();
    eprintln!("unimplemented: {method} {path}");
    (StatusCode::NOT_FOUND, Json(json!({ "error": "not implemented", "method": method.as_str(), "path": path })))
        .into_response()
}

/// `ShellListOutput`: the shells still running, for the location.
async fn shell_list(State(app): State<Shared>) -> Json<Value> {
    let data: Vec<Value> = app
        .shells
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .filter(|record| record.info["status"] == json!("running"))
        .map(|record| record.info.clone())
        .collect();
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `POST /api/shell`: starts `command` through the user's shell, with its output going to a file that
/// `GET /api/shell/{id}/output` reads. The reply is the shell as it starts; `shell.created` tells other clients.
async fn shell_create(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(command) = input.get("command").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "command is required" }))).into_response();
    };
    let cwd = input.get("cwd").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| app.directory.clone());
    let timeout = input.get("timeout").and_then(Value::as_i64).filter(|ms| *ms > 0);
    let metadata = input.get("metadata").cloned().unwrap_or_else(|| json!({}));

    match start_shell(&app, command, &cwd, timeout, metadata, false).await {
        Ok((_, info, _)) => Json(json!({ "location": { "directory": app.directory }, "data": info })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error }))).into_response(),
    }
}

/// One shell's exit: its status (`exited` | `timeout` | `killed`) and code.
pub(crate) struct ShellExit {
    pub(crate) status: &'static str,
    pub(crate) exit: Option<f64>,
}

/// Starts `command` and records the shell. The returned handle finishes when the process does, after `shell.exited`
/// went out; a caller that needs the output (a tool call) awaits it.
pub(crate) async fn start_shell(
    app: &Shared,
    command: &str,
    cwd: &str,
    timeout: Option<i64>,
    metadata: Value,
    agent: bool,
) -> Result<(String, Value, tokio::task::JoinHandle<Option<ShellExit>>), String> {
    let id = opencode_core::session::id("sh");
    let directory = std::env::temp_dir().join("opencode").join("shells");
    tokio::fs::create_dir_all(&directory).await.map_err(|error| error.to_string())?;
    let file = directory.join(format!("{id}.log"));
    let log = std::fs::File::create(&file).map_err(|error| error.to_string())?;
    let errors = log.try_clone().map_err(|error| error.to_string())?;
    let shell = default_shell(app);
    let session = metadata.get("sessionID").and_then(Value::as_str).filter(|session| session.starts_with("ses"));
    let mut variables = session.and_then(|session| {
        app.session_environments.lock().unwrap_or_else(|poison| poison.into_inner()).get(session).cloned()
    });
    if agent {
        let variables = variables.get_or_insert_with(|| std::env::vars().collect());
        variables.insert("AGENT".into(), "1".into());
        variables.insert("OPENCODE".into(), "1".into());
        variables.insert("OPENCODE_SESSION_ID".into(), session.unwrap_or_default().into());
        if variables.get("AI_AGENT").is_none_or(String::is_empty) {
            variables.insert("AI_AGENT".into(), "opencode".into());
        }
    }
    let mut process = tokio::process::Command::new(&shell);
    if let Some(variables) = variables {
        process.env_clear().envs(variables);
    }
    let child = process
        .env("TERM", "xterm-256color")
        .env("OPENCODE_TERMINAL", "1")
        .arg("-c")
        .arg(command)
        .current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::from(log))
        .stderr(std::process::Stdio::from(errors))
        .spawn()
        .map_err(|error| error.to_string())?;
    let pid = child.id().map(i64::from);
    let info = json!({
        "id": id,
        "status": "running",
        "command": command,
        "cwd": cwd,
        "shell": shell,
        "file": file.to_string_lossy(),
        "pid": pid,
        "metadata": metadata,
        "time": { "started": now() },
    });

    app.shells
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(id.clone(), ShellRecord { info: info.clone(), file: file.clone(), child: Some(child) });
    persist_shells(app);
    let _ = app.bus.send(opencode_core::event::shell_created(&app.sequencer, &app.directory, &info));

    let app2 = app.clone();
    let started = id.clone();
    let done = tokio::spawn(async move { wait_shell(app2, started, timeout).await });
    Ok((id, info, done))
}

/// Polls a shell until it exits, killing it when its timeout passes, and publishes `shell.exited`. The record stays for
/// `shell_output` and `shell_get` to read.
async fn wait_shell(app: Shared, id: String, timeout: Option<i64>) -> Option<ShellExit> {
    let deadline = timeout.map(|ms| tokio::time::Instant::now() + std::time::Duration::from_millis(ms as u64));
    let mut timed_out = false;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut shells = app.shells.lock().unwrap_or_else(|poison| poison.into_inner());
        let record = shells.get_mut(&id)?;
        let child = record.child.as_mut()?;
        match child.try_wait() {
            Ok(Some(status)) => {
                let code = status.code().map(f64::from);
                let status = if timed_out {
                    "timeout"
                } else if code.is_some() {
                    "exited"
                } else {
                    "killed"
                };
                record.info["status"] = json!(status);
                record.info["exit"] = code.map_or(Value::Null, |code| json!(code));
                record.info["time"]["completed"] = json!(now());
                record.child = None;
                let event = opencode_core::event::shell_exited(&app.sequencer, &app.directory, &id, code, status);
                drop(shells);
                persist_shells(&app);
                let _ = app.bus.send(event);
                return Some(ShellExit { status, exit: code });
            }
            Ok(None) => {
                if let Some(deadline) = deadline
                    && !timed_out
                    && tokio::time::Instant::now() >= deadline
                {
                    timed_out = true;
                    let _ = child.start_kill();
                }
            }
            Err(_) => return None,
        }
    }
}

/// The shell's output file and size, capped at its last 1 MiB.
pub(crate) async fn shell_text(app: &Shared, id: &str) -> (String, i64) {
    let file = app.shells.lock().unwrap_or_else(|poison| poison.into_inner()).get(id).map(|record| record.file.clone());
    let Some(file) = file else { return (String::new(), 0) };
    let bytes = tokio::fs::read(&file).await.unwrap_or_default();
    let size = bytes.len() as i64;
    let start = bytes.len().saturating_sub(1024 * 1024);
    (String::from_utf8_lossy(&bytes[start..]).into_owned(), size)
}

/// A shell record's current `ShellInfo`, or `None` once it was forgotten.
pub(crate) fn shell_record(app: &Shared, id: &str) -> Option<Value> {
    app.shells.lock().unwrap_or_else(|poison| poison.into_inner()).get(id).map(|record| record.info.clone())
}

/// `SessionMessageShellOutput`: the last 64 KiB of `text`, and where it ends in the file.
pub(crate) fn shell_output_value(text: &str, size: i64) -> Value {
    const TAIL: usize = 64 * 1024;
    let mut output = text;
    if text.len() > TAIL {
        let mut cut = text.len() - TAIL;
        while !text.is_char_boundary(cut) {
            cut += 1;
        }
        output = &text[cut..];
    }
    json!({
        "output": output,
        "cursor": size,
        "size": size,
        "truncated": output.len() < text.len(),
    })
}

/// `GET /api/shell/{id}`: the shell's current record, including after it exited.
async fn shell_get(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    let info =
        app.shells.lock().unwrap_or_else(|poison| poison.into_inner()).get(&id).map(|record| record.info.clone());
    match info {
        Some(info) => Json(json!({ "location": { "directory": app.directory }, "data": info })).into_response(),
        None => not_found("shell"),
    }
}

/// `GET /api/shell/{id}/output`: the bytes after `cursor`, up to `limit` (64 KiB by default).
async fn shell_output(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let file =
        app.shells.lock().unwrap_or_else(|poison| poison.into_inner()).get(&id).map(|record| record.file.clone());
    let Some(file) = file else { return not_found("shell") };
    let bytes = tokio::fs::read(&file).await.unwrap_or_default();
    let size = bytes.len() as i64;
    let cursor = query.get("cursor").and_then(|value| value.parse::<i64>().ok()).unwrap_or(0).max(0);
    let start = (cursor as usize).min(bytes.len());
    let limit =
        query.get("limit").and_then(|value| value.parse::<usize>().ok()).unwrap_or(64 * 1024).clamp(1, 4 * 1024 * 1024);
    let end = (start + limit).min(bytes.len());
    let output = String::from_utf8_lossy(&bytes[start..end]).into_owned();
    Json(json!({
        "location": { "directory": app.directory },
        "data": { "output": output, "cursor": end as i64, "size": size, "truncated": end < bytes.len() },
    }))
    .into_response()
}

/// `DELETE /api/shell/{id}`: stops the process if it runs, forgets it, and drops its output file.
async fn shell_remove(State(app): State<Shared>, Path(id): Path<String>) -> StatusCode {
    let record = app.shells.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&id);
    let Some(mut record) = record else { return StatusCode::NOT_FOUND };
    stop_shell(&mut record);
    let _ = tokio::fs::remove_file(&record.file).await;
    persist_shells(&app);
    let _ = app.bus.send(opencode_core::event::shell_deleted(&app.sequencer, &app.directory, &id));
    StatusCode::NO_CONTENT
}

/// `POST /api/vcs/init`: makes the location a git repository, which the diff viewer needs before it can answer.
async fn vcs_init(State(app): State<Shared>) -> StatusCode {
    let _ = tokio::process::Command::new("git").arg("-C").arg(&app.directory).arg("init").output().await;
    StatusCode::NO_CONTENT
}

/// `GET /api/vcs/base`: the reference the branch and committed views compare against: the repository's default
/// branch, at its merge base with HEAD.
async fn vcs_base(State(app): State<Shared>) -> Json<Value> {
    let default = default_branch(&app.directory).await;
    let mut reference = git_lines(&app.directory, &["merge-base", &default, "HEAD"]).await.into_iter().next();
    if reference.is_none() {
        reference = git_lines(&app.directory, &["rev-parse", "HEAD"]).await.into_iter().next();
    }
    let data = reference.map(|reference| json!({ "name": default, "ref": reference, "source": "default" }));
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `GET /api/vcs/status`: the changed files of the working tree, with line counts and no patches.
async fn vcs_status(State(app): State<Shared>) -> Json<Value> {
    let mut files = diff_range(&app.directory, "HEAD", 0).await;
    files.extend(untracked_files(&app.directory, false).await);
    let data: Vec<Value> = files
        .into_iter()
        .map(|file| {
            json!({
                "file": file["file"],
                "additions": file["additions"],
                "deletions": file["deletions"],
                "status": file["status"],
            })
        })
        .collect();
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `GET /api/session/{id}/diff`: the diff view's "last turn" source. The server keeps no per-turn snapshots yet, so
/// this is the working tree's diff, the same files `GET /api/vcs/diff?mode=working` reports.
async fn session_diff(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    let mut files = diff_range(&app.directory, "HEAD", 3).await;
    files.extend(untracked_files(&app.directory, false).await);
    Json(json!({ "data": files })).into_response()
}

/// `GET /api/vcs/diff`: the changed files of one mode, each with its unified patch.
async fn vcs_diff(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let mode = query.get("mode").map(String::as_str).unwrap_or("working");
    let context = query.get("context").and_then(|value| value.parse::<u32>().ok()).unwrap_or(3);
    let base = query.get("base").cloned();
    let untracked = query.get("untracked").map(String::as_str).unwrap_or("files");

    let data = match mode {
        "branch" => {
            // The viewer labels this mode "Branch + local changes": the base against the working tree.
            let base = match base {
                Some(base) => base,
                None => default_branch(&app.directory).await,
            };
            let mut files = diff_range(&app.directory, &base, context).await;
            if untracked != "none" {
                files.extend(untracked_files(&app.directory, untracked == "folders").await);
            }
            files
        }
        "committed" => {
            let range = base.map(|base| format!("{base}..HEAD")).unwrap_or_else(|| "HEAD~1..HEAD".to_string());
            diff_range(&app.directory, &range, context).await
        }
        _ => {
            let mut files = diff_range(&app.directory, "HEAD", context).await;
            if untracked != "none" {
                files.extend(untracked_files(&app.directory, untracked == "folders").await);
            }
            files
        }
    };
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// Reads stored credentials; a missing or malformed file is empty.
fn load_credentials(path: &std::path::Path) -> Vec<Value> {
    let Ok(bytes) = std::fs::read(path) else { return Vec::new() };
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else { return Vec::new() };
    value
        .as_array()
        .map(|entries| {
            entries.iter().filter(|entry| entry.get("id").and_then(Value::as_str).is_some()).cloned().collect()
        })
        .unwrap_or_default()
}

/// Saves credentials atomically with owner-only permissions, so a crash never leaves a partial file.
fn save_credentials(path: &std::path::Path, credentials: &[Value]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("json.tmp");
    {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        use std::io::Write;
        file.write_all(&serde_json::to_vec(credentials).map_err(std::io::Error::other)?)?;
        file.flush()?;
    }
    std::fs::rename(&temporary, path)
}

/// Serializes credential changes and their writes. Publish the candidate only after saving it, so a failed
/// save leaves the live selection unchanged and no older snapshot can overwrite an acknowledged change.
fn mutate_credentials<T>(app: &App, mutate: impl FnOnce(&mut Vec<Value>) -> Option<T>) -> std::io::Result<Option<T>> {
    let mut stored = app.credentials.lock().unwrap_or_else(|poison| poison.into_inner());
    let mut candidate = stored.clone();
    let Some(result) = mutate(&mut candidate) else { return Ok(None) };
    save_credentials(&app.credentials_file, &candidate)?;
    *stored = candidate;
    Ok(Some(result))
}

fn credential_persistence_error() -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error":"credential persistence failed"}))).into_response()
}

/// Saves a JSON value atomically with owner-only permissions.
fn save_json(path: &std::path::Path, value: &Value) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("json.tmp");
    {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        use std::io::Write;
        file.write_all(&serde_json::to_vec(value).map_err(std::io::Error::other)?)?;
        file.flush()?;
    }
    std::fs::rename(&temporary, path)
}

/// Reads a JSON document; missing or malformed is `None`.
fn load_json(path: &std::path::Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// Persists the automation map as a JSON array.
fn persist_automations(app: &App) {
    let values: Vec<Value> =
        app.automations.lock().unwrap_or_else(|poison| poison.into_inner()).values().cloned().collect();
    let _ = save_json(&app.automations_file, &json!(values));
}

/// Loads persisted automations by id.
fn load_automations(path: &std::path::Path) -> HashMap<String, Value> {
    let Some(value) = load_json(path) else { return HashMap::new() };
    value
        .as_array()
        .map(|entries| {
            entries.iter().filter_map(|entry| entry["id"].as_str().map(|id| (id.to_string(), entry.clone()))).collect()
        })
        .unwrap_or_default()
}

/// Persists shell records, including finished ones, so their output stays inspectable across a restart.
fn persist_shells(app: &App) {
    let values: Vec<Value> = app
        .shells
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .map(|record| record.info.clone())
        .collect();
    let _ = save_json(&app.shells_file, &json!(values));
}

/// Loads shells from a previous run. A shell recorded as running with a live pid keeps running, because its output
/// file is still open in the orphaned child; one whose pid is gone is marked killed.
fn load_shells(path: &std::path::Path) -> HashMap<String, ShellRecord> {
    let Some(value) = load_json(path) else { return HashMap::new() };
    let Some(entries) = value.as_array() else { return HashMap::new() };
    let mut shells = HashMap::new();
    for entry in entries {
        let Some(id) = entry["id"].as_str().map(str::to_string) else { continue };
        let mut info = entry.clone();
        if info["status"] == json!("running") {
            let alive = info["pid"].as_i64().filter(|pid| *pid > 0).is_some_and(|pid| {
                rustix::process::Pid::from_raw(pid as i32)
                    .is_some_and(|pid| rustix::process::test_kill_process(pid).is_ok())
            });
            if !alive {
                info["status"] = json!("killed");
                info["time"]["completed"] = json!(now());
            }
        }
        let file = std::path::PathBuf::from(info["file"].as_str().unwrap_or_default());
        shells.insert(id, ShellRecord { info, file, child: None });
    }
    shells
}

/// Stops a shell whether it is still our child or was adopted by the previous server process.
fn stop_shell(record: &mut ShellRecord) {
    if let Some(child) = record.child.as_mut() {
        let _ = child.start_kill();
        return;
    }
    if let Some(pid) = record.info["pid"].as_i64().filter(|pid| *pid > 0)
        && let Some(pid) = rustix::process::Pid::from_raw(pid as i32)
    {
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
    }
}

/// Watches a shell that outlived the server that started it, publishing its exit once the pid disappears.
async fn watch_shell_pid(app: Shared, id: String, pid: i64) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        if rustix::process::Pid::from_raw(pid as i32).is_none_or(|pid| rustix::process::test_kill_process(pid).is_err())
        {
            break;
        }
        if !app.shells.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&id) {
            return;
        }
    }
    let event = {
        let mut shells = app.shells.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(record) = shells.get_mut(&id) else { return };
        if record.child.is_some() || record.info["status"] != json!("running") {
            return;
        }
        record.info["status"] = json!("killed");
        record.info["time"]["completed"] = json!(now());
        opencode_core::event::shell_exited(&app.sequencer, &app.directory, &id, None, "killed")
    };
    persist_shells(&app);
    let _ = app.bus.send(event);
}

/// Persists goal state as an object keyed by session.
fn persist_goals(app: &App) {
    let goals = app.goals.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    let _ = save_json(&app.goals_file, &json!(goals));
}

/// Loads goals from a previous run, keyed by session.
fn load_goals(path: &std::path::Path) -> HashMap<String, Value> {
    let Some(value) = load_json(path) else { return HashMap::new() };
    value
        .as_object()
        .map(|entries| entries.iter().map(|(session, goal)| (session.clone(), goal.clone())).collect())
        .unwrap_or_default()
}

/// Loads persisted OAuth attempts by id.
fn load_oauth_attempts(path: &std::path::Path) -> HashMap<String, OAuthAttempt> {
    let Some(value) = load_json(path) else { return HashMap::new() };
    value.as_array().map(|entries| entries.iter().filter_map(oauth_attempt_from_value).collect()).unwrap_or_default()
}

/// One attempt as JSON; tokens are exchanged only after the code arrives, so only PKCE state is stored.
fn oauth_attempt_to_value(attempt: &OAuthAttempt) -> Value {
    json!({
        "integration": attempt.integration,
        "serverName": attempt.server_name,
        "discovery": attempt.discovery,
        "clientId": attempt.client_id,
        "clientSecret": attempt.client_secret,
        "redirectUri": attempt.redirect_uri,
        "codeVerifier": attempt.code_verifier,
        "status": attempt.status,
        "error": attempt.error,
        "created": attempt.created,
        "expires": attempt.expires,
        "label": attempt.label,
    })
}

fn oauth_attempt_from_value(value: &Value) -> Option<(String, OAuthAttempt)> {
    let integration = value.get("integration")?.as_str()?.to_string();
    let discovery: opencode_core::mcp::oauth::DiscoveryState =
        serde_json::from_value(value.get("discovery")?.clone()).ok()?;
    let attempt = OAuthAttempt {
        integration,
        server_name: value.get("serverName").and_then(Value::as_str).map(str::to_string),
        discovery,
        client_id: value.get("clientId")?.as_str()?.to_string(),
        client_secret: value.get("clientSecret").and_then(Value::as_str).map(str::to_string),
        redirect_uri: value.get("redirectUri")?.as_str()?.to_string(),
        code_verifier: value.get("codeVerifier")?.as_str()?.to_string(),
        status: value.get("status")?.as_str()?.to_string(),
        error: value.get("error").and_then(Value::as_str).map(str::to_string),
        created: value.get("created")?.as_f64()?,
        expires: value.get("expires")?.as_f64()?,
        label: value.get("label").and_then(Value::as_str).map(str::to_string),
    };
    Some((value.get("attemptID")?.as_str()?.to_string(), attempt))
}

/// Persists every OAuth attempt, keyed by id.
fn persist_oauth_attempts(app: &App) {
    let values: Vec<Value> = app
        .oauth_attempts
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .iter()
        .map(|(id, attempt)| {
            let mut value = oauth_attempt_to_value(attempt);
            value["attemptID"] = json!(id);
            value
        })
        .collect();
    let _ = save_json(&app.oauth_attempts_file, &json!(values));
}

/// Writes one terminal's info, screen and replay so it can be inspected after a restart.
pub(crate) fn persist_pty(app: &App, id: &str) {
    let document = {
        let ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(record) = ptys.get(id) else { return };
        let screen = record.screen.lock().map(|screen| screen.clone()).unwrap_or_default();
        let (replay, base) = {
            let replay = record.replay.lock().unwrap_or_else(|poison| poison.into_inner());
            (base64::engine::general_purpose::STANDARD.encode(&replay.data), replay.base)
        };
        json!({
            "info": record.info,
            "session": record.session,
            "screen": screen,
            "replay": replay,
            "replayBase": base,
        })
    };
    let _ = std::fs::create_dir_all(&app.pty_state_dir);
    let _ = save_json(&app.pty_state_dir.join(format!("{id}.json")), &document);
}

/// Reads a persisted terminal; a snapshot of a process that no longer runs is reported as exited.
fn persisted_pty(app: &App, id: &str) -> Option<Value> {
    let mut document = load_json(&app.pty_state_dir.join(format!("{id}.json")))?;
    if document["info"]["status"] == json!("running") {
        document["info"]["status"] = json!("exited");
        document["info"]["exitCode"] = Value::Null;
    }
    Some(document)
}

/// Every persisted terminal not running in this process.
fn persisted_pty_list(app: &App) -> Vec<Value> {
    let Ok(entries) = std::fs::read_dir(&app.pty_state_dir) else { return Vec::new() };
    entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name();
            let id = name.to_str()?.strip_suffix(".json")?.to_string();
            if app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&id) {
                return None;
            }
            persisted_pty(app, &id).map(|document| document["info"].clone())
        })
        .collect()
}

/// Connects to (or starts) the PTY vault for this server.
async fn vault_client(app: &App) -> Option<Arc<vault::Client>> {
    if let Some(client) = app.vault.lock().unwrap_or_else(|poison| poison.into_inner()).as_ref() {
        return Some(client.clone());
    }
    let socket = app.vault_socket.clone();
    let client = tokio::task::spawn_blocking(move || vault::ensure(&socket)).await.ok()?.ok()?;
    let mut slot = app.vault.lock().unwrap_or_else(|poison| poison.into_inner());
    let client = slot.get_or_insert(client).clone();
    Some(client)
}

/// Reclaims terminals whose master descriptors the vault kept across a restart, restoring their screen/replay from
/// the persisted snapshot and resuming the reader on the reclaimed descriptor.
async fn restore_vault(app: &Shared) {
    let Some(vault) = vault_client(app).await else { return };
    let Ok(entries) = vault.list() else { return };
    for entry in entries {
        let Some(id) = entry["id"].as_str().map(str::to_string) else { continue };
        if app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&id) {
            continue;
        }
        let Ok(Some((info, session, descriptor))) = vault.reclaim(&id) else { continue };
        let file = std::fs::File::from(descriptor);
        let Ok(cloned) = file.try_clone() else { continue };
        let master = std::sync::Arc::new(std::sync::Mutex::new(cloned));
        let mut screen_text = String::new();
        let mut replay = PtyReplay::default();
        if let Some(document) = persisted_pty(app, &id) {
            screen_text = document["screen"].as_str().unwrap_or_default().to_string();
            replay.base = document["replayBase"].as_u64().unwrap_or(0);
            if let Some(encoded) = document["replay"].as_str()
                && let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded)
            {
                replay.data = bytes;
            }
        }
        let screen = std::sync::Arc::new(std::sync::Mutex::new(screen_text));
        let replay = std::sync::Arc::new(std::sync::Mutex::new(replay));
        let (output, _) = tokio::sync::broadcast::channel(256);
        let (events, _) = tokio::sync::broadcast::channel(64);
        app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).insert(
            id.clone(),
            PtyRecord {
                info,
                session: session.clone(),
                screen: screen.clone(),
                child: None,
                master,
                output: output.clone(),
                events: events.clone(),
                replay: replay.clone(),
                attachments: std::sync::Mutex::new(Vec::new()),
                generation: 0,
            },
        );
        tokio::spawn(read_pty(app.clone(), id, tokio::fs::File::from_std(file), screen, replay, output, events));
    }
}

/// `CredentialListOutput`: the stored credentials, in `data` mode.
async fn credential_list(State(app): State<Shared>) -> Json<Value> {
    let data = app.credentials.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    Json(json!({ "data": data }))
}

/// `POST /api/credential`: stores one credential. Activating it deactivates the other credentials of the same
/// integration, as a provider uses one credential at a time.
async fn credential_create(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(value) = input.get("value").filter(|value| value.get("type").and_then(Value::as_str).is_some()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "value with a type is required" }))).into_response();
    };
    let Some(integration) = input.get("integrationID").and_then(Value::as_str).filter(|id| !id.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "integrationID is required" }))).into_response();
    };
    let kind = value["type"].as_str().unwrap_or_default();
    let id = input
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| opencode_core::session::id("crd"));
    let label = input
        .get("label")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| format!("{integration} {kind}"));
    match mutate_credentials(&app, |credentials| {
        let activate = input.get("activate").and_then(Value::as_bool).unwrap_or(true)
            || !credentials.iter().any(|entry| entry["integrationID"] == integration);
        if activate {
            for entry in credentials.iter_mut() {
                if entry["integrationID"] == json!(integration) {
                    entry["active"] = json!(false);
                }
            }
        }
        let entry = json!({
            "id": id,
            "integrationID": integration,
            "label": label,
            "active": activate,
            "value": value,
        });
        credentials.push(entry.clone());
        Some(entry)
    }) {
        Ok(Some(entry)) => Json(json!({ "data": entry })).into_response(),
        _ => credential_persistence_error(),
    }
}

/// `PATCH /api/credential/{id}`: renames a credential.
async fn credential_update(
    State(app): State<Shared>,
    Path(credential): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let label =
        body.map(|Json(value)| value).unwrap_or(Value::Null).get("label").and_then(Value::as_str).map(str::to_string);
    match mutate_credentials(&app, |credentials| {
        let entry = credentials.iter_mut().find(|entry| entry["id"] == json!(credential))?;
        if let Some(label) = label {
            entry["label"] = json!(label);
        }
        Some(())
    }) {
        Ok(Some(())) => StatusCode::NO_CONTENT.into_response(),
        Ok(None) => not_found("credential"),
        Err(_) => credential_persistence_error(),
    }
}

/// `POST /api/credential/{id}/activate`: makes it the integration's active credential.
async fn credential_activate(State(app): State<Shared>, Path(credential): Path<String>) -> Response {
    match mutate_credentials(&app, |credentials| {
        let integration = credentials
            .iter()
            .find(|entry| entry["id"] == json!(credential))
            .and_then(|entry| entry["integrationID"].as_str().map(str::to_string))?;
        for entry in credentials.iter_mut() {
            if entry["integrationID"] == json!(integration) {
                entry["active"] = json!(entry["id"] == json!(credential));
            }
        }
        Some(())
    }) {
        Ok(Some(())) => StatusCode::NO_CONTENT.into_response(),
        Ok(None) => not_found("credential"),
        Err(_) => credential_persistence_error(),
    }
}

/// `DELETE /api/credential/{id}`.
async fn credential_remove(State(app): State<Shared>, Path(credential): Path<String>) -> StatusCode {
    match mutate_credentials(&app, |credentials| {
        let selected = credentials
            .iter()
            .find(|entry| entry["id"] == credential && entry["active"] == true)
            .and_then(|entry| entry["integrationID"].as_str())
            .map(str::to_owned);
        let before = credentials.len();
        credentials.retain(|entry| entry["id"] != json!(credential));
        if credentials.len() == before {
            return None;
        }
        if let Some(integration) = selected
            && let Some(replacement) = credentials.iter_mut().rev().find(|entry| entry["integrationID"] == integration)
        {
            replacement["active"] = json!(true);
        }
        Some(())
    }) {
        Ok(Some(())) => StatusCode::NO_CONTENT,
        Ok(None) => StatusCode::NOT_FOUND,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// `PluginGuiOutput`: no plugin runs in this server, so a bundle request has nothing to return.
async fn plugin_gui(Query(query): Query<HashMap<String, String>>) -> Response {
    let id = query.get("id").map(String::as_str).unwrap_or_default();
    (StatusCode::NOT_FOUND, Json(json!({ "error": format!("plugin {id} not found") }))).into_response()
}

/// `POST /api/plugin/check`: the external plugins this server knows about. None are loaded yet.
async fn plugin_check(State(app): State<Shared>, body: Option<Json<Value>>) -> Json<Value> {
    let _ = body;
    Json(json!({ "location": { "directory": app.directory }, "data": [] }))
}

/// `POST /api/plugin/update`: updates the named external plugins. None are loaded, so the call is accepted.
async fn plugin_update(body: Option<Json<Value>>) -> StatusCode {
    let _ = body;
    StatusCode::NO_CONTENT
}

/// `WorktreeListOutput`: the repository's worktrees, the main one included.
async fn worktree_list(State(app): State<Shared>) -> Json<Value> {
    let output = tokio::process::Command::new("git")
        .arg("-C")
        .arg(&app.directory)
        .args(["worktree", "list", "--porcelain"])
        .output()
        .await;
    let mut data = Vec::new();
    if let Ok(output) = output
        && output.status.success()
    {
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            if let Some(directory) = line.strip_prefix("worktree ") {
                data.push(json!({ "directory": directory }));
            }
        }
    }
    Json(Value::Array(data))
}

/// `POST /api/worktree`: adds a worktree through `git worktree add`. Without a branch one is minted from the name; a
/// branch that already exists is checked out instead of created.
async fn worktree_create(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let name = input.get("name").and_then(Value::as_str);
    let requested_branch = input.get("branch").and_then(Value::as_str);
    let branch =
        requested_branch.map(str::to_string).unwrap_or_else(|| format!("opencode/{}", name.unwrap_or("worktree")));
    let directory = input.get("directory").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| {
        let main = std::path::Path::new(&app.directory);
        let parent = main.parent().unwrap_or(main);
        let slug: String = name
            .unwrap_or(&branch)
            .chars()
            .map(|ch| if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' { ch } else { '-' })
            .collect();
        parent.join(".opencode").join("worktrees").join(slug).to_string_lossy().into_owned()
    });
    if let Some(parent) = std::path::Path::new(&directory).parent()
        && let Err(error) = tokio::fs::create_dir_all(parent).await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }

    let exists = tokio::process::Command::new("git")
        .arg("-C")
        .arg(&app.directory)
        .args(["show-ref", "--verify", "--quiet", &format!("refs/heads/{branch}")])
        .status()
        .await
        .map(|status| status.success())
        .unwrap_or(false);
    let mut command = tokio::process::Command::new("git");
    command.arg("-C").arg(&app.directory).arg("worktree").arg("add");
    if !exists {
        command.arg("-b").arg(&branch);
    }
    command.arg(&directory);
    if exists {
        command.arg(&branch);
    } else if let Some(from) = input.get("from").and_then(Value::as_str) {
        command.arg(from);
    }
    match command.output().await {
        Ok(output) if output.status.success() => Json(json!({ "directory": directory })).into_response(),
        Ok(output) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "error": String::from_utf8_lossy(&output.stderr).trim() })))
                .into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `DELETE /api/worktree`: removes a worktree, forcing it when asked, and prunes the record.
async fn worktree_remove(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Response {
    let Some(directory) = query.get("directory") else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "directory is required" }))).into_response();
    };
    let force = query.get("force").map(String::as_str) == Some("true");
    let mut command = tokio::process::Command::new("git");
    command.arg("-C").arg(&app.directory).arg("worktree").arg("remove");
    if force {
        command.arg("--force");
    }
    command.arg(directory);
    match command.output().await {
        Ok(output) if output.status.success() => StatusCode::NO_CONTENT.into_response(),
        Ok(output) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "error": String::from_utf8_lossy(&output.stderr).trim() })))
                .into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `POST /api/worktree/refresh`: forgets worktrees whose directories are gone.
async fn worktree_refresh(State(app): State<Shared>) -> StatusCode {
    let _ =
        tokio::process::Command::new("git").arg("-C").arg(&app.directory).args(["worktree", "prune"]).output().await;
    StatusCode::NO_CONTENT
}

/// `WebsearchProvidersOutput`: the search provider this server can use. DuckDuckGo needs no key.
async fn websearch_providers(State(app): State<Shared>) -> Json<Value> {
    Json(json!({
        "location": { "directory": app.directory },
        "data": [{ "id": "duckduckgo", "name": "DuckDuckGo" }],
    }))
}

/// `POST /api/websearch`: a DuckDuckGo HTML search, parsed into `WebSearchResult` documents.
async fn websearch_query(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(query) = input.get("query").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "query is required" }))).into_response();
    };
    if let Some(provider) = input.get("providerID").and_then(Value::as_str)
        && provider != "duckduckgo"
    {
        return not_found("websearch provider");
    }
    let form = format!("q={}", encode_component(query));
    let response = opencode_api::transport::fetch(
        app.http
            .post("https://html.duckduckgo.com/html/")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(form),
    )
    .await;
    let response = match response {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("duckduckgo: HTTP {}", response.status()) })),
            )
                .into_response();
        }
        Err(error) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": error.to_string() }))).into_response(),
    };
    let body = match response.text().await {
        Ok(body) => body,
        Err(error) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": error.to_string() }))).into_response(),
    };
    let results = parse_duckduckgo(&body);
    // DuckDuckGo answers a search it thinks is automated with an anomaly page instead of results.
    if results.is_empty() && (body.contains("anomaly-modal") || body.contains("bots use DuckDuckGo")) {
        return (StatusCode::BAD_GATEWAY, Json(json!({ "error": "duckduckgo blocked the search request" })))
            .into_response();
    }
    Json(json!({
        "location": { "directory": app.directory },
        "data": { "providerID": "duckduckgo", "results": results },
    }))
    .into_response()
}

/// The percent-encoding an `application/x-www-form-urlencoded` body uses.
fn encode_component(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(byte as char),
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Percent-decodes a DuckDuckGo redirect target.
fn percent_decode(text: &str) -> String {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'%' if at + 2 < bytes.len() => {
                if let (Some(high), Some(low)) = (hex(bytes[at + 1]), hex(bytes[at + 2])) {
                    out.push(high * 16 + low);
                    at += 3;
                    continue;
                }
                out.push(b'%');
                at += 1;
            }
            b'+' => {
                out.push(b' ');
                at += 1;
            }
            byte => {
                out.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The common entities DuckDuckGo titles and snippets carry.
fn decode_entities(text: &str) -> String {
    text.replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#x27;", "'")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&nbsp;", " ")
}

/// The text of an element, with any highlight tags removed.
fn element_text(fragment: &str) -> String {
    let mut out = String::new();
    let mut tag = false;
    for ch in fragment.chars() {
        match ch {
            '<' => tag = true,
            '>' => tag = false,
            _ if !tag => out.push(ch),
            _ => {}
        }
    }
    decode_entities(&out).trim().to_string()
}

/// `WebSearchResult` documents from a DuckDuckGo HTML result page.
fn parse_duckduckgo(html: &str) -> Vec<Value> {
    let mut results = Vec::new();
    let mut rest = html;
    while let Some(at) = rest.find("class=\"result__a\"") {
        // The anchor that opens before the class, and its href and title.
        let anchor = match rest[..at].rfind("<a ") {
            Some(start) => &rest[start..],
            None => {
                rest = &rest[at + 1..];
                continue;
            }
        };
        let ends = anchor.find("</a>").map(|end| end + 4).unwrap_or(anchor.len());
        let block = &anchor[..ends];
        let href = block
            .find("href=\"")
            .and_then(|start| block[start + 6..].find('"').map(|end| &block[start + 6..start + 6 + end]))
            .unwrap_or_default();
        let url = if let Some(target) = href.split("uddg=").nth(1) {
            percent_decode(target.split('&').next().unwrap_or(target))
        } else if let Some(path) = href.strip_prefix("//") {
            format!("https://{path}")
        } else {
            href.to_string()
        };
        let title = block.find('>').map(|start| element_text(&block[start + 1..])).unwrap_or_default();

        // The snippet follows the anchor.
        let after = &anchor[ends..];
        let content = after.find("result__snippet").and_then(|start| {
            after[start..]
                .find('>')
                .map(|open| element_text(after[start + open + 1..].split("</a>").next().unwrap_or_default()))
        });

        if !url.is_empty() {
            results.push(json!({ "url": url, "title": title, "content": content, "time": {} }));
        }
        rest = &anchor[ends..];
        if results.len() >= 10 {
            break;
        }
    }
    results
}

/// `DebugLocationListOutput`: the one location this server serves.
async fn debug_location_list(State(app): State<Shared>) -> Json<Value> {
    Json(json!([{ "directory": app.directory }]))
}

/// `DELETE /api/debug/location`: forgets a location. This server has one, so only it can be evicted.
async fn debug_location_evict(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> StatusCode {
    match query.get("directory") {
        Some(directory) if *directory != app.directory => StatusCode::NOT_FOUND,
        _ => StatusCode::NO_CONTENT,
    }
}

/// `DebugHeapDumpOutput`: writes a memory summary for this process. Rust has no V8 heap; the numbers come from
/// `/proc/self/status` and are named as the wire fields expect.
async fn debug_heap_dump(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let directory = input
        .get("directory")
        .and_then(Value::as_str)
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("opencode"));
    if let Err(error) = tokio::fs::create_dir_all(&directory).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    let pid = std::process::id() as i64;
    let memory = memory_usage();
    let path = directory.join(format!("heap-{pid}-{}.json", now() as i64));
    let document = json!({ "pid": pid, "memory": memory, "created": now() });
    if let Err(error) = tokio::fs::write(&path, document.to_string()).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    let _ = app;
    Json(json!({ "path": path.to_string_lossy(), "pid": pid, "memory": document["memory"] })).into_response()
}

/// Resident and data memory of this process, in bytes, from `/proc/self/status`.
fn memory_usage() -> Value {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find(|line| line.starts_with(name))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<f64>().ok())
            .unwrap_or(0.0)
            * 1024.0
    };
    let rss = field("VmRSS:");
    let data = field("VmData:");
    let swap = field("VmSwap:");
    json!({
        "rss": rss,
        "heapTotal": data.max(rss),
        "heapUsed": rss,
        "external": swap,
        "arrayBuffers": 0.0,
    })
}

/// `SkillListOutput`: the skills under the project and config `.opencode/skill` directories.
async fn skill_list(State(app): State<Shared>) -> Json<Value> {
    Json(json!({ "location": { "directory": app.directory }, "data": discover_skills(&app) }))
}

/// Where skills live: the project and the config directory, under `skill` and `skills`.
fn skill_roots(app: &App) -> Vec<std::path::PathBuf> {
    let mut roots = Vec::new();
    for name in ["skill", "skills"] {
        roots.push(std::path::Path::new(&app.directory).join(".opencode").join(name));
        roots.push(app.config_directory.join(name));
    }
    if let Ok(home) = std::env::var("HOME") {
        for name in [".agents", ".claude"] {
            roots.push(std::path::Path::new(&home).join(name).join("skills"));
        }
    }
    for name in [".agents", ".claude"] {
        roots.push(std::path::Path::new(&app.directory).join(name).join("skills"));
    }
    roots
}

/// Splits a `SKILL.md` into its frontmatter fields and its body.
fn split_frontmatter(text: &str) -> (HashMap<String, String>, String) {
    let mut fields = HashMap::new();
    let Some(rest) = text.strip_prefix("---") else { return (fields, text.to_string()) };
    let Some(end) = rest.find("\n---") else { return (fields, text.to_string()) };
    for line in rest[..end].lines() {
        if let Some((key, value)) = line.split_once(':') {
            fields.insert(key.trim().to_string(), value.trim().trim_matches('"').to_string());
        }
    }
    (fields, rest[end + 4..].trim_start().to_string())
}

/// The `SkillInfo` documents under the roots, one per directory with a `SKILL.md`, after the built-in skills.
fn discover_skills(app: &App) -> Vec<Value> {
    let channel = opencode_local::channel::Channels::from_env().channel;
    let log_directory = app.blob_dir.parent().map(|data| data.join("log")).unwrap_or_default();
    let mut data =
        builtins::skills(flag_enabled(app, "opencode_api"), VERSION, &channel, &log_directory.to_string_lossy());
    let mut discovered = Vec::new();
    for root in skill_roots(app) {
        let Ok(entries) = std::fs::read_dir(&root) else { continue };
        for entry in entries.flatten() {
            let directory = entry.path();
            if !directory.is_dir() {
                continue;
            }
            let file = directory.join("SKILL.md");
            let Ok(text) = std::fs::read_to_string(&file) else { continue };
            let id = directory.file_name().and_then(|name| name.to_str()).unwrap_or_default().to_string();
            let (fields, body) = split_frontmatter(&text);
            let name = fields.get("name").cloned().unwrap_or_else(|| id.clone());
            let autoinvoke = fields.get("autoinvoke").map(|value| value == "true");
            discovered.push(json!({
                "id": id,
                "name": name,
                "description": fields.get("description").cloned(),
                "autoinvoke": autoinvoke,
                "path": file,
                "content": body,
            }));
        }
    }
    discovered.sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
    for skill in discovered {
        if data.iter().any(|builtin| builtin["id"] == skill["id"]) {
            continue;
        }
        data.push(skill);
    }
    data
}

/// `GET /api/experimental/skill/{id}/file/{path}`: one file of a skill, served raw.
async fn skill_file(State(app): State<Shared>, Path((skill, path)): Path<(String, String)>) -> Response {
    let path = path.trim_start_matches('/').to_string();
    if let Some(text) = builtins::skill_file(&skill, &path) {
        return ([(axum::http::header::CONTENT_TYPE, "text/markdown; charset=utf-8")], text.as_bytes().to_vec())
            .into_response();
    }
    let Some(root) = skill_roots(&app).into_iter().find(|root| root.join(&skill).is_dir()) else {
        return not_found("skill");
    };
    let directory = root.join(&skill);
    let Some(file) = resolve_within(&directory, &path) else {
        return not_found("skill file");
    };
    match tokio::fs::read(&file).await {
        Ok(bytes) => {
            let mime = match file.extension().and_then(|extension| extension.to_str()) {
                Some("md") => "text/markdown; charset=utf-8",
                Some("json") => "application/json",
                Some("txt") => "text/plain; charset=utf-8",
                _ => "application/octet-stream",
            };
            ([(axum::http::header::CONTENT_TYPE, mime)], bytes).into_response()
        }
        Err(_) => not_found("skill file"),
    }
}

/// `candidate` inside `root`, or `None` when it escapes it.
fn resolve_within(root: &std::path::Path, candidate: &str) -> Option<std::path::PathBuf> {
    let root = root.canonicalize().ok()?;
    let file = root.join(candidate).canonicalize().ok()?;
    file.starts_with(&root).then_some(file)
}

/// `POST /api/pair`: mints a single-use code, good for five minutes.
async fn server_pair(State(app): State<Shared>) -> Json<Value> {
    let raw = opencode_core::session::id("pair");
    let code: String = raw.trim_start_matches("pair_").chars().take(8).collect::<String>().to_uppercase();
    let expires_in = 300i64;
    app.pairings
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(code.clone(), now() + (expires_in as f64) * 1000.0);
    Json(json!({ "code": code, "expires_in": expires_in }))
}

/// `GET /auth/connect/{code}`: trades a live pairing code for a token. The code is spent by the trade.
async fn server_connect(State(app): State<Shared>, Path(code): Path<String>) -> Response {
    let expires = app.pairings.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&code);
    match expires {
        Some(expires) if expires >= now() => {
            Json(json!({ "token": opencode_core::session::id("tok") })).into_response()
        }
        Some(_) => (StatusCode::GONE, Json(json!({ "error": "pairing code expired" }))).into_response(),
        None => not_found("pairing code"),
    }
}

/// `PersistentPtyListOutput`: the terminals of one session.
async fn pty_list(State(app): State<Shared>, Path(session): Path<String>) -> Json<Value> {
    let data: Vec<Value> = app
        .ptys
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .filter(|record| record.session == session)
        .map(|record| record.info.clone())
        .collect();
    Json(json!({ "data": data }))
}

/// `POST /api/experimental/session/{id}/terminal`: starts a terminal on a real PTY.
async fn pty_create(State(app): State<Shared>, Path(session): Path<String>, body: Option<Json<Value>>) -> Response {
    if app.store.get(&session).await.is_none() {
        return not_found("session");
    }
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let command =
        input.get("command").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| default_shell(&app));
    let args: Vec<String> = input
        .get("args")
        .and_then(Value::as_array)
        .map(|args| args.iter().filter_map(|value| value.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    let cwd = input.get("cwd").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| app.directory.clone());
    let title = input.get("title").and_then(Value::as_str).unwrap_or("Terminal").to_string();
    let env: HashMap<String, String> = input
        .get("env")
        .and_then(Value::as_object)
        .map(|env| {
            env.iter().filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_string()))).collect()
        })
        .unwrap_or_default();
    let cols =
        input.get("size").and_then(|size| size.get("cols")).and_then(Value::as_i64).unwrap_or(80).clamp(1, 500) as u16;
    let rows =
        input.get("size").and_then(|size| size.get("rows")).and_then(Value::as_i64).unwrap_or(24).clamp(1, 300) as u16;

    match start_pty(&app, &command, &args, &cwd, &title, &env, cols, rows, &session).await {
        Ok((_, info)) => Json(json!({ "data": info })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error }))).into_response(),
    }
}

/// Starts a terminal and records it; the handle the caller gets is its id and `PersistentPtyInfo`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_pty(
    app: &Shared,
    command: &str,
    args: &[String],
    cwd: &str,
    title: &str,
    env: &HashMap<String, String>,
    cols: u16,
    rows: u16,
    session: &str,
) -> Result<(String, Value), String> {
    let spawned = pty::spawn(command, args, cwd, env, cols, rows).map_err(|error| error.to_string())?;
    let id = opencode_core::session::id("pty");
    let screen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let info = json!({
        "id": id,
        "title": title,
        "command": command,
        "args": args,
        "cwd": cwd,
        "status": "running",
        "pid": spawned.pid,
        "sessionID": session,
        "userTitle": Value::Null,
        "foregroundProcess": Value::Null,
        "size": { "cols": cols, "rows": rows },
        "output": { "head": 0, "tail": 0 },
    });
    let master =
        std::sync::Arc::new(std::sync::Mutex::new(spawned.master.try_clone().map_err(|error| error.to_string())?));
    let (output, _) = tokio::sync::broadcast::channel(256);
    let (events, _) = tokio::sync::broadcast::channel(64);
    let replay = std::sync::Arc::new(std::sync::Mutex::new(PtyReplay::default()));
    app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).insert(
        id.clone(),
        PtyRecord {
            info: info.clone(),
            session: session.to_string(),
            screen: screen.clone(),
            child: Some(spawned.child),
            master: master.clone(),
            output: output.clone(),
            events: events.clone(),
            replay: replay.clone(),
            attachments: std::sync::Mutex::new(Vec::new()),
            generation: 0,
        },
    );
    persist_pty(app, &id);
    if let Some(vault) = vault_client(app).await
        && let Ok(file) = master.lock().unwrap_or_else(|poison| poison.into_inner()).try_clone()
    {
        let _ = vault.handoff(&id, &info, session, std::os::fd::AsFd::as_fd(&file));
    }
    let _ = app.bus.send(opencode_core::event::pty_created(&app.sequencer, &app.directory, &pty_view(&info)));
    if !session.is_empty() {
        let _ = app.bus.send(opencode_core::event::persistent_pty_added(&app.sequencer, session, &info));
    }
    let app2 = app.clone();
    let reader = id.clone();
    let master_reader = tokio::fs::File::from_std(spawned.master);
    tokio::spawn(async move {
        read_pty(app2, reader, master_reader, screen, replay, output, events).await;
    });
    Ok((id, info))
}

/// Mirrors a terminal's output into its screen until the process closes the PTY.
async fn read_pty(
    app: Shared,
    id: String,
    mut master: tokio::fs::File,
    screen: std::sync::Arc<std::sync::Mutex<String>>,
    replay: std::sync::Arc<std::sync::Mutex<PtyReplay>>,
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    events: tokio::sync::broadcast::Sender<String>,
) {
    let mut buffer = [0u8; 8192];
    loop {
        match master.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                let chunk = &buffer[..read];
                // Pushing and broadcasting under one lock keeps a reconnecting socket from seeing a frame twice.
                {
                    let mut held = replay.lock().unwrap_or_else(|poison| poison.into_inner());
                    held.push(chunk);
                    let _ = output.send(chunk.to_vec());
                }
                let text = strip_ansi(&String::from_utf8_lossy(chunk));
                let mut held = screen.lock().unwrap_or_else(|poison| poison.into_inner());
                held.push_str(&text);
                if held.len() > 256 * 1024 {
                    let mut cut = held.len() - 256 * 1024;
                    while !held.is_char_boundary(cut) {
                        cut += 1;
                    }
                    held.drain(..cut);
                }
                drop(held);
                persist_pty(&app, &id);
            }
        }
    }
    let (code, info, session) = {
        let mut ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(record) = ptys.get_mut(&id) else { return };
        record.info["status"] = json!("exited");
        let code = record
            .child
            .as_mut()
            .and_then(|child| child.try_wait().ok().flatten())
            .and_then(|status| status.code())
            .unwrap_or(0);
        record.info["exitCode"] = json!(code);
        record.child = None;
        let tail = record.screen.lock().map(|screen| screen.len()).unwrap_or(0) as i64;
        record.info["output"]["tail"] = json!(tail);
        (code, record.info.clone(), record.session.clone())
    };
    let _ = app.bus.send(opencode_core::event::pty_exited(&app.sequencer, &app.directory, &id, code as i64));
    if !session.is_empty() {
        let _ = app.bus.send(opencode_core::event::persistent_pty_updated(&app.sequencer, &session, &info));
    }
    let end = replay.lock().map(|replay| replay.end()).unwrap_or(0);
    let _ = events
        .send(json!({ "type": "exited", "exitCode": code, "finalOffset": end, "exitedAt": now() as i64 }).to_string());
}

/// Drops CSI and OSC escapes, and the carriage returns of a PTY's line discipline.
fn strip_ansi(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\u{1b}' => match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    for next in chars.by_ref() {
                        if next == '\u{7}' {
                            break;
                        }
                    }
                }
                _ => {
                    chars.next();
                }
            },
            '\r' => {}
            _ => out.push(ch),
        }
    }
    out
}

/// `GET /api/experimental/session/{id}/terminal/read`: the terminal's screen, the last `lines` rows.
async fn pty_read(
    State(app): State<Shared>,
    Path(session): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let found = {
        let ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
        ptys.values().find(|record| record.session == session).map(|record| {
            let info = record.info.clone();
            let text = record.screen.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
            (info, text)
        })
    };
    let Some((info, text)) = found else {
        return Json(json!({ "data": Value::Null })).into_response();
    };
    let cols = info["size"]["cols"].as_i64().unwrap_or(80).max(1) as usize;
    let rows = info["size"]["rows"].as_i64().unwrap_or(24).max(1) as usize;
    let limit = query.get("lines").and_then(|value| value.parse::<usize>().ok()).unwrap_or(rows).min(rows);
    let screen = screen_text(&text, cols, limit);
    Json(json!({
        "data": {
            "ptyID": info["id"],
            "title": info["title"],
            "cwd": info["cwd"],
            "foregroundProcess": info["foregroundProcess"],
            "screen": {
                "text": screen,
                "cols": cols,
                "rows": rows,
                "cursor": { "x": 0, "y": rows.saturating_sub(1) },
            },
        },
    }))
    .into_response()
}

/// The last `rows` lines of `text`, each clipped to `cols` characters.
fn screen_text(text: &str, cols: usize, rows: usize) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(rows.max(1));
    let mut out = String::new();
    for line in &lines[start..] {
        out.extend(line.chars().take(cols));
        out.push('\n');
    }
    out
}

/// `GET /api/experimental/persistent-pty/{id}`.
async fn pty_get(State(app): State<Shared>, Path(pty): Path<String>) -> Response {
    restore_vault(&app).await;
    let info = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).get(&pty).map(|record| record.info.clone());
    match info {
        Some(info) => Json(json!({ "data": info })).into_response(),
        None => match persisted_pty(&app, &pty) {
            Some(document) => Json(json!({ "data": document["info"] })).into_response(),
            None => not_found("terminal"),
        },
    }
}

/// `PUT /api/experimental/persistent-pty/{id}`: updates the title or size a client sees.
async fn pty_update(State(app): State<Shared>, Path(pty): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let mut ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(record) = ptys.get_mut(&pty) else { return not_found("terminal") };
    if let Some(size) = input.get("size")
        && let (Some(cols), Some(rows)) =
            (size.get("cols").and_then(Value::as_i64), size.get("rows").and_then(Value::as_i64))
    {
        record.info["size"] = json!({ "cols": cols, "rows": rows });
    }
    if let Some(title) = input.get("title") {
        record.info["userTitle"] = if title.is_null() { Value::Null } else { title.clone() };
    }
    if let (Some(cols), Some(rows)) = (record.info["size"]["cols"].as_u64(), record.info["size"]["rows"].as_u64())
        && let Ok(master) = record.master.lock()
    {
        set_winsize(&master, cols as u16, rows as u16);
    }
    let info = record.info.clone();
    let session = record.session.clone();
    drop(ptys);
    let _ = app.bus.send(opencode_core::event::pty_updated(&app.sequencer, &app.directory, &pty_view(&info)));
    if !session.is_empty() {
        let _ = app.bus.send(opencode_core::event::persistent_pty_updated(&app.sequencer, &session, &info));
    }
    Json(json!({ "data": info })).into_response()
}

/// `DELETE /api/experimental/persistent-pty/{id}`: stops the terminal and forgets it.
async fn pty_remove(State(app): State<Shared>, Path(pty): Path<String>) -> StatusCode {
    if let Some(vault) = vault_client(&app).await {
        let _ = vault.forget(&pty);
    }
    let record = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&pty);
    let Some(mut record) = record else {
        let path = app.pty_state_dir.join(format!("{pty}.json"));
        if path.exists() {
            let _ = std::fs::remove_file(path);
            return StatusCode::NO_CONTENT;
        }
        return StatusCode::NOT_FOUND;
    };
    let _ = std::fs::remove_file(app.pty_state_dir.join(format!("{pty}.json")));
    if let Some(child) = record.child.as_mut() {
        let _ = child.start_kill();
    }
    for attachment in record.attachments.lock().unwrap_or_else(|poison| poison.into_inner()).iter() {
        let _ = attachment.close.send(true);
    }
    let _ = app.bus.send(opencode_core::event::pty_deleted(&app.sequencer, &app.directory, &pty));
    if !record.session.is_empty() {
        let _ = app.bus.send(opencode_core::event::persistent_pty_removed(&app.sequencer, &record.session, &pty));
    }
    StatusCode::NO_CONTENT
}

/// The directory a request names in its query, from `location[directory]` or a plain `location`.
fn query_directory(query: &HashMap<String, String>) -> Option<String> {
    query
        .get("location[directory]")
        .or_else(|| query.get("location"))
        .filter(|directory| !directory.is_empty())
        .cloned()
}

/// `POST /api/experimental/fs/write`: writes the raw body to `path`, relative to the location when it is not absolute.
async fn fs_write(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Response {
    let Some(path) = query.get("path").filter(|path| !path.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "path is required" }))).into_response();
    };
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let file = resolve_path(&directory, path);
    if let Some(parent) = file.parent()
        && let Err(error) = tokio::fs::create_dir_all(parent).await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    if let Err(error) = tokio::fs::write(&file, &body).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    Json(json!({
        "location": { "directory": directory },
        "data": { "path": file.to_string_lossy() },
    }))
    .into_response()
}

/// `path` relative to `directory`, or absolute when it already is.
fn resolve_path(directory: &str, path: &str) -> std::path::PathBuf {
    let candidate = std::path::Path::new(path);
    if candidate.is_absolute() { candidate.to_path_buf() } else { std::path::Path::new(directory).join(candidate) }
}

/// `POST /api/experimental/fs/watch`: starts an inotify watch that publishes `filesystem.changed` for what it sees.
async fn fs_watch(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(path) = input.get("path").and_then(Value::as_str).filter(|path| !path.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "path is required" }))).into_response();
    };
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let target = resolve_path(&directory, path);
    if !target.exists() {
        return not_found("watch path");
    }
    let key = target.to_string_lossy().into_owned();
    if app.watches.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&key) {
        return StatusCode::NO_CONTENT.into_response();
    }

    let weak = std::sync::Arc::downgrade(&app);
    let location = directory.clone();
    let watcher = notify::recommended_watcher(move |result: Result<notify::Event, notify::Error>| {
        let Ok(event) = result else { return };
        let kind = match event.kind {
            notify::EventKind::Create(_) => "add",
            notify::EventKind::Remove(_) => "unlink",
            notify::EventKind::Modify(_) => "change",
            _ => return,
        };
        let Some(app) = weak.upgrade() else { return };
        for path in event.paths {
            let file = path
                .strip_prefix(std::path::Path::new(&location))
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_else(|_| path.to_string_lossy().into_owned());
            let _ = app.bus.send(opencode_core::event::filesystem_changed(&app.sequencer, &location, &file, kind));
        }
    });
    let mut watcher = match watcher {
        Ok(watcher) => watcher,
        Err(error) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": error.to_string() }))).into_response(),
    };
    let mode = if target.is_dir() { notify::RecursiveMode::Recursive } else { notify::RecursiveMode::NonRecursive };
    if let Err(error) = watcher.watch(&target, mode) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": error.to_string() }))).into_response();
    }
    app.watches.lock().unwrap_or_else(|poison| poison.into_inner()).insert(key, watcher);
    StatusCode::NO_CONTENT.into_response()
}

/// `DELETE /api/experimental/fs/watch`: stops the watch for `path`.
async fn fs_unwatch(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(path) = input.get("path").and_then(Value::as_str).filter(|path| !path.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "path is required" }))).into_response();
    };
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let key = resolve_path(&directory, path).to_string_lossy().into_owned();
    app.watches.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&key);
    StatusCode::NO_CONTENT.into_response()
}

/// The `BlobInfo` for one metadata document.
fn blob_info(meta: &Value) -> Value {
    let mime = meta["mime"].as_str().unwrap_or("application/octet-stream");
    let kind = if mime.starts_with("image/") {
        "image"
    } else if mime.starts_with("video/") {
        "video"
    } else if mime.starts_with("audio/") {
        "audio"
    } else {
        "file"
    };
    let mut value = json!({
        "type": kind,
        "id": meta["id"],
        "mime": mime,
        "bytes": meta["bytes"],
        "time": { "created": meta["created"], "updated": meta["updated"] },
    });
    for key in ["name", "metadata", "sessionID"] {
        if !meta[key].is_null() {
            value[key] = meta[key].clone();
        }
    }
    value
}

/// A blob id is the SHA-1 of its content, so it is safe as a file name.
fn blob_id(bytes: &[u8]) -> String {
    let mut hasher = sha1::Sha1::new();
    hasher.update(bytes);
    hasher.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

fn is_blob_id(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The MIME type of an upload: from its name, else from its first bytes.
fn mime_of(name: Option<&str>, bytes: &[u8]) -> String {
    let extension = name.and_then(|name| name.rsplit_once('.')).map(|(_, extension)| extension.to_ascii_lowercase());
    let from_name = match extension.as_deref() {
        Some("png") => Some("image/png"),
        Some("jpg") | Some("jpeg") => Some("image/jpeg"),
        Some("gif") => Some("image/gif"),
        Some("webp") => Some("image/webp"),
        Some("svg") => Some("image/svg+xml"),
        Some("mp4") => Some("video/mp4"),
        Some("webm") => Some("video/webm"),
        Some("mp3") => Some("audio/mpeg"),
        Some("wav") => Some("audio/wav"),
        Some("ogg") => Some("audio/ogg"),
        Some("pdf") => Some("application/pdf"),
        Some("md") => Some("text/markdown"),
        Some("txt") => Some("text/plain"),
        Some("json") => Some("application/json"),
        _ => None,
    };
    if let Some(mime) = from_name {
        return mime.to_string();
    }
    if bytes.starts_with(&[0x89, b'P', b'N', b'G']) {
        return "image/png".to_string();
    }
    if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        return "image/jpeg".to_string();
    }
    if bytes.starts_with(b"GIF8") {
        return "image/gif".to_string();
    }
    if bytes.starts_with(b"%PDF") {
        return "application/pdf".to_string();
    }
    "application/octet-stream".to_string()
}

/// `POST /api/experimental/blob`: stores the body by its hash and returns the `BlobInfo`.
async fn blob_create(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Response {
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "the blob is empty" }))).into_response();
    }
    if let Err(error) = tokio::fs::create_dir_all(&app.blob_dir).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    let id = blob_id(&body);
    let content = app.blob_dir.join(&id);
    if !content.exists()
        && let Err(error) = tokio::fs::write(&content, &body).await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    let meta_path = app.blob_dir.join(format!("{id}.json"));
    let existing =
        tokio::fs::read(&meta_path).await.ok().and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
    let created = existing.as_ref().and_then(|meta| meta["created"].as_f64()).unwrap_or_else(now);
    let name = query
        .get("name")
        .cloned()
        .or_else(|| existing.as_ref().and_then(|meta| meta["name"].as_str().map(str::to_string)));
    let mime = existing
        .as_ref()
        .and_then(|meta| meta["mime"].as_str().map(str::to_string))
        .unwrap_or_else(|| mime_of(name.as_deref(), &body));
    let meta = json!({
        "id": id,
        "sessionID": query.get("sessionID"),
        "name": name,
        "mime": mime,
        "bytes": body.len() as f64,
        "created": created,
        "updated": now(),
        "metadata": existing.as_ref().and_then(|meta| meta.get("metadata").cloned()).unwrap_or(Value::Null),
    });
    if let Err(error) = tokio::fs::write(&meta_path, meta.to_string()).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    Json(json!({ "data": blob_info(&meta) })).into_response()
}

/// `GET /api/experimental/blob`: the stored blobs, newest first, keyset-paged by id.
async fn blob_list(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let mut metas = Vec::new();
    if let Ok(mut entries) = tokio::fs::read_dir(&app.blob_dir).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            if path.extension().and_then(|extension| extension.to_str()) != Some("json") {
                continue;
            }
            if let Ok(bytes) = tokio::fs::read(&path).await
                && let Ok(meta) = serde_json::from_slice::<Value>(&bytes)
            {
                metas.push(meta);
            }
        }
    }
    metas.sort_by(|left, right| {
        right["created"].as_f64().partial_cmp(&left["created"].as_f64()).unwrap_or(std::cmp::Ordering::Equal)
    });
    let start = query
        .get("cursor")
        .and_then(|cursor| metas.iter().position(|meta| meta["id"] == json!(cursor)))
        .map_or(0, |position| position + 1);
    let limit = query.get("limit").and_then(|limit| limit.parse::<usize>().ok()).unwrap_or(50).clamp(1, 200);
    let end = (start + limit).min(metas.len());
    let data: Vec<Value> = metas[start..end].iter().map(blob_info).collect();
    let mut cursor = json!({});
    if start > 0
        && let Some(first) = metas.get(start)
    {
        cursor["previous"] = first["id"].clone();
    }
    if end < metas.len()
        && let Some(last) = metas.get(end - 1)
    {
        cursor["next"] = last["id"].clone();
    }
    Json(json!({ "data": data, "cursor": cursor }))
}

/// Reads one blob's metadata.
async fn read_blob_meta(app: &App, id: &str) -> Option<Value> {
    if !is_blob_id(id) {
        return None;
    }
    let bytes = tokio::fs::read(app.blob_dir.join(format!("{id}.json"))).await.ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// `GET /api/experimental/blob/{id}`.
async fn blob_get(State(app): State<Shared>, Path(blob): Path<String>) -> Response {
    match read_blob_meta(&app, &blob).await {
        Some(meta) => Json(json!({ "data": blob_info(&meta) })).into_response(),
        None => not_found("blob"),
    }
}

/// `GET /api/experimental/blob/{id}/content`: the raw bytes.
async fn blob_content(State(app): State<Shared>, Path(blob): Path<String>) -> Response {
    serve_blob(&app, &blob).await
}

/// `GET /api/experimental/media/{hash}`: the same bytes, addressed by hash.
async fn media_get(State(app): State<Shared>, Path(hash): Path<String>) -> Response {
    serve_blob(&app, &hash).await
}

async fn serve_blob(app: &App, id: &str) -> Response {
    let Some(meta) = read_blob_meta(app, id).await else { return not_found("blob") };
    match tokio::fs::read(app.blob_dir.join(id)).await {
        Ok(bytes) => {
            let mime = meta["mime"].as_str().unwrap_or("application/octet-stream");
            ([(axum::http::header::CONTENT_TYPE, mime.to_string())], bytes).into_response()
        }
        Err(_) => not_found("blob content"),
    }
}

/// `PATCH /api/experimental/blob/{id}`: renames a blob or replaces its metadata.
async fn blob_update(State(app): State<Shared>, Path(blob): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(mut meta) = read_blob_meta(&app, &blob).await else { return not_found("blob") };
    if let Some(name) = input.get("name").and_then(Value::as_str) {
        meta["name"] = json!(name);
    }
    if let Some(metadata) = input.get("metadata") {
        meta["metadata"] = metadata.clone();
    }
    meta["updated"] = json!(now());
    if let Err(error) = tokio::fs::write(app.blob_dir.join(format!("{blob}.json")), meta.to_string()).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    Json(json!({ "data": blob_info(&meta) })).into_response()
}

/// `DELETE /api/experimental/blob/{id}`: drops the content and its metadata.
async fn blob_remove(State(app): State<Shared>, Path(blob): Path<String>) -> StatusCode {
    if !is_blob_id(&blob) {
        return StatusCode::NOT_FOUND;
    }
    let meta = app.blob_dir.join(format!("{blob}.json"));
    if !meta.exists() {
        return StatusCode::NOT_FOUND;
    }
    let _ = tokio::fs::remove_file(app.blob_dir.join(&blob)).await;
    let _ = tokio::fs::remove_file(meta).await;
    StatusCode::NO_CONTENT
}

/// `POST /api/session/{id}/compact`: starts a summary of the conversation and answers with the inbox row.
async fn session_compact(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let Some(session) = app.store.get(&id).await else {
        return not_found("session");
    };
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let delivery = input.get("delivery").and_then(Value::as_str).unwrap_or("queue").to_string();
    let Some((provider, model)) = pick_model(&app, &Value::Null, session.get("model")) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "no model configured" }))).into_response();
    };
    let message = opencode_core::message::Message::compaction(opencode_core::session::id("msg"), "manual");
    let message_id = message.id().to_string();
    let created = now();
    let row = json!({
        "id": message_id,
        "sessionID": id,
        "time": { "created": created },
        "type": "compaction",
        "payload": {},
        "delivery": delivery,
    });
    // A running turn wins: the compaction waits in the inbox and runs when the turn settles.
    if app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&id) {
        let item = json!({ "type": "compaction", "payload": {}, "delivery": delivery });
        {
            let mut inbox = app.inbox.lock().unwrap_or_else(|poison| poison.into_inner());
            let queue = inbox.entry(id.clone()).or_default();
            if delivery == "steer" {
                queue.insert(0, row.clone());
            } else {
                queue.push(row.clone());
            }
        }
        let _ = app.bus.send(opencode_core::event::inbox_enqueued(&app.sequencer, &id, &message_id, &item));
        return Json(json!({ "data": row })).into_response();
    }
    let _ = app.store.append(&id, message).await;
    tokio::spawn(compact(app.clone(), id.clone(), message_id.clone(), provider, model));
    Json(json!({ "data": row })).into_response()
}

/// Summarises a session's conversation and publishes the compaction events.
async fn compact(
    app: Shared,
    session: String,
    message: String,
    provider: opencode_core::Provider,
    model: opencode_core::config::Model,
) {
    let _ = app.bus.send(opencode_core::event::compaction_started(&app.sequencer, &session, "manual"));
    let conversation = app.store.conversation(&session).await;
    let transcript: String =
        conversation.iter().map(|(role, text)| format!("{role}: {text}")).collect::<Vec<_>>().join("\n\n");
    let messages = vec![
        json!({
            "role": "system",
            "content": "You compact a coding conversation. Write a dense summary that keeps the user's goals, the decisions, the files and commands touched, and the open work, so the task can continue from it.",
        }),
        json!({
            "role": "user",
            "content": if transcript.trim().is_empty() { "(empty conversation)".to_string() } else { transcript },
        }),
    ];
    let (_cancel, mut receiver) = tokio::sync::watch::channel(false);
    match opencode_core::provider::stream(&app.http, &provider, &model, &messages, None, &mut receiver, |_| {}).await {
        Ok(streamed) if !streamed.text.trim().is_empty() => {
            let text = streamed.text.trim().to_string();
            let _ = app.bus.send(opencode_core::event::compaction_delta(&app.sequencer, &session, &text));
            let _ = app.bus.send(opencode_core::event::compaction_ended(
                &app.sequencer,
                &session,
                "manual",
                &provider.id,
                &model.id,
                &text,
            ));
            app.store.finish_compaction(&session, &message, &text, None).await;
        }
        Ok(_) => {
            let error = "the model returned an empty summary";
            let _ = app.bus.send(opencode_core::event::compaction_failed(&app.sequencer, &session, "manual", error));
            app.store.finish_compaction(&session, &message, "", Some(error)).await;
        }
        Err(error) => {
            let message_text = error.to_string();
            let _ = app.bus.send(opencode_core::event::compaction_failed(
                &app.sequencer,
                &session,
                "manual",
                &message_text,
            ));
            app.store.finish_compaction(&session, &message, "", Some(&message_text)).await;
        }
    }
}

/// `ExperimentalJobListOutput`: the shells that belong to a session.
async fn job_list(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let session_filter = query.get("sessionID").cloned();
    let kind_filter = query.get("kind").cloned();
    let status_filter = query.get("status").cloned();
    let data: Vec<Value> = if kind_filter.as_deref().is_some_and(|kind| kind != "shell") {
        Vec::new()
    } else {
        app.shells
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .values()
            .filter_map(|record| {
                let session = record.info["metadata"]["sessionID"].as_str()?;
                if session_filter.as_deref().is_some_and(|filter| filter != session) {
                    return None;
                }
                let status = shell_job_status(record);
                if status_filter.as_deref().is_some_and(|filter| filter != status) {
                    return None;
                }
                let mut time = json!({ "started": record.info["time"]["started"] });
                if let Some(completed) = record.info["time"]["completed"].as_f64() {
                    time["completed"] = json!(completed);
                }
                Some(json!({
                    "kind": "shell",
                    "id": record.info["id"],
                    "sessionID": session,
                    "status": status,
                    "time": time,
                    "shellID": record.info["id"],
                    "command": record.info["command"],
                }))
            })
            .collect()
    };
    Json(json!({ "data": data }))
}

/// Maps a shell's process state to the background-job status the list reports.
fn shell_job_status(record: &ShellRecord) -> &'static str {
    match record.info["status"].as_str().unwrap_or("running") {
        "running" => "running",
        "exited" if record.info["exit"].as_f64() == Some(0.0) => "completed",
        "exited" => "error",
        "timeout" | "killed" => "cancelled",
        _ => "completed",
    }
}

/// `POST /api/experimental/job/{id}/cancel`: stops a running shell job.
async fn job_cancel(State(app): State<Shared>, Path(id): Path<String>) -> StatusCode {
    let record = app.shells.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&id);
    let Some(mut record) = record else { return StatusCode::NOT_FOUND };
    stop_shell(&mut record);
    let _ = tokio::fs::remove_file(&record.file).await;
    persist_shells(&app);
    StatusCode::NO_CONTENT
}

/// A duration such as `30 seconds`, `5 minutes`, `2 hours` or `1 day`, in milliseconds.
fn parse_duration(text: &str) -> Option<f64> {
    let text = text.trim().to_lowercase();
    let (number, unit) = text.split_once(' ')?;
    let number: f64 = number.parse().ok()?;
    let milliseconds = match unit.trim_end_matches('s') {
        "second" => 1_000.0,
        "minute" => 60_000.0,
        "hour" => 3_600_000.0,
        "day" => 86_400_000.0,
        _ => return None,
    };
    Some(number * milliseconds)
}

/// A delay from `in 30 seconds` / `30 seconds` for an `at` trigger, in milliseconds.
fn parse_delay(text: &str) -> Option<f64> {
    parse_duration(text.trim().strip_prefix("in ").unwrap_or(text.trim()))
}

/// The project id of one automation's directory.
fn automation_project(app: &App, directory: &str) -> String {
    if directory == app.directory {
        opencode_core::session::project_id(&app.directory)
    } else {
        opencode_core::session::project_id(directory)
    }
}

/// `AutomationInfo`: what an automation looks like after `create`.
async fn automation_create(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(name) = input.get("name").and_then(Value::as_str).filter(|name| !name.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name is required" }))).into_response();
    };
    let directory = input.get("directory").and_then(Value::as_str).unwrap_or(&app.directory).to_string();
    let trigger = match input.get("trigger") {
        Some(trigger) => trigger.clone(),
        None => return (StatusCode::BAD_REQUEST, Json(json!({ "error": "trigger is required" }))).into_response(),
    };
    let every = match trigger["type"].as_str() {
        Some("every") => match trigger["every"].as_str().and_then(parse_duration) {
            Some(every) => Some(every),
            None => {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "every must be a duration" }))).into_response();
            }
        },
        Some("at") => match trigger["at"].as_str().and_then(parse_delay) {
            Some(delay) => Some(delay),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "at must be a delay such as \"in 30 seconds\"" })),
                )
                    .into_response();
            }
        },
        Some(kind) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{kind} triggers are not supported") })))
                .into_response();
        }
        None => return (StatusCode::BAD_REQUEST, Json(json!({ "error": "trigger.type is required" }))).into_response(),
    };

    // A prompt action needs a session; one is created when the caller names none.
    let session = match input.get("sessionID").and_then(Value::as_str) {
        Some(session) => Some(session.to_string()),
        None => {
            let mut session = Session::new(directory.clone());
            session.title = Some(format!("{name} (automation)"));
            let id = session.id.clone();
            let _ = app.store.create(session).await;
            Some(id)
        }
    };

    let action = match input.get("action") {
        Some(action) => match action["type"].as_str() {
            Some("shell") if action["command"].as_str().is_some_and(|command| !command.trim().is_empty()) => {
                json!({ "type": "shell", "command": action["command"] })
            }
            Some("prompt") if action["prompt"].as_str().is_some_and(|prompt| !prompt.trim().is_empty()) => {
                let to = action.get("to").cloned().unwrap_or_else(|| json!({ "session": session }));
                json!({ "type": "prompt", "prompt": action["prompt"], "to": to })
            }
            Some("code") => {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "code actions are not supported" })))
                    .into_response();
            }
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "action must be a shell command or a prompt" })),
                )
                    .into_response();
            }
        },
        None => return (StatusCode::BAD_REQUEST, Json(json!({ "error": "action is required" }))).into_response(),
    };

    let id = opencode_core::session::id("aut");
    let now = now();
    let due = now + every.unwrap_or(0.0);
    let info = json!({
        "id": id,
        "name": name,
        "projectID": automation_project(&app, &directory),
        "sessionID": session,
        "directory": directory,
        "trigger": trigger,
        "tz": "UTC",
        "action": action,
        "expires": Value::Null,
        "status": "active",
        "nextDueAt": due,
        "runCount": 0,
        "lastRunAt": Value::Null,
        "lastOutcome": Value::Null,
        "lastOutput": Value::Null,
        "time": { "created": now, "updated": now },
    });
    app.automations.lock().unwrap_or_else(|poison| poison.into_inner()).insert(id.clone(), info.clone());
    persist_automations(&app);
    let app2 = app.clone();
    tokio::spawn(async move {
        run_automation(app2, id).await;
    });
    Json(json!({ "data": info })).into_response()
}

/// `GET /api/experimental/automation`: the automations, filtered by session or directory.
async fn automation_list(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let session = query.get("sessionID");
    let directory = query.get("directory");
    let data: Vec<Value> = app
        .automations
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .filter(|info| session.is_none_or(|session| info["sessionID"] == json!(session)))
        .filter(|info| directory.is_none_or(|directory| info["directory"] == json!(directory)))
        .cloned()
        .collect();
    Json(json!({ "data": data }))
}

/// `GET /api/experimental/automation/{id}`.
async fn automation_get(State(app): State<Shared>, Path(automation): Path<String>) -> Response {
    let info = app.automations.lock().unwrap_or_else(|poison| poison.into_inner()).get(&automation).cloned();
    match info {
        Some(info) => Json(json!({ "data": info })).into_response(),
        None => not_found("automation"),
    }
}

/// `POST /api/experimental/automation/{id}/pause`.
async fn automation_pause(State(app): State<Shared>, Path(automation): Path<String>) -> Response {
    match edit_automation(&app, &automation, |info| {
        info["status"] = json!("paused");
        info["nextDueAt"] = Value::Null;
    }) {
        Some(info) => Json(json!({ "data": info })).into_response(),
        None => not_found("automation"),
    }
}

/// `POST /api/experimental/automation/{id}/resume`.
async fn automation_resume(State(app): State<Shared>, Path(automation): Path<String>) -> Response {
    match edit_automation(&app, &automation, |info| {
        info["status"] = json!("active");
        let due = info["trigger"]["every"].as_str().and_then(parse_duration).map(|every| now() + every);
        info["nextDueAt"] = due.map_or_else(|| json!(now()), |due| json!(due));
    }) {
        Some(info) => Json(json!({ "data": info })).into_response(),
        None => not_found("automation"),
    }
}

/// `DELETE /api/experimental/automation/{id}`.
async fn automation_delete(State(app): State<Shared>, Path(automation): Path<String>) -> StatusCode {
    let removed = app.automations.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&automation);
    if removed.is_some() {
        persist_automations(&app);
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

/// Edits one automation's document, bumping `time.updated`.
fn edit_automation(app: &App, id: &str, edit: impl FnOnce(&mut Value)) -> Option<Value> {
    let updated = {
        let mut automations = app.automations.lock().unwrap_or_else(|poison| poison.into_inner());
        let info = automations.get_mut(id)?;
        edit(info);
        info["time"]["updated"] = json!(now());
        info.clone()
    };
    persist_automations(app);
    Some(updated)
}

/// Runs an automation's action once and records the outcome.
async fn fire_automation(app: &Shared, info: &Value) -> (String, Option<String>) {
    match info["action"]["type"].as_str() {
        Some("shell") => {
            let command = info["action"]["command"].as_str().unwrap_or_default();
            match tokio::process::Command::new("sh").arg("-c").arg(command).output().await {
                Ok(output) => {
                    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
                    text.push_str(&String::from_utf8_lossy(&output.stderr));
                    let outcome = if output.status.success() { "fired" } else { "failed" };
                    (outcome.to_string(), Some(text))
                }
                Err(error) => ("failed".to_string(), Some(error.to_string())),
            }
        }
        Some("prompt") => {
            let Some(session) = info["sessionID"].as_str() else {
                return ("failed".to_string(), Some("the automation has no session".to_string()));
            };
            let session_model = app.store.get(session).await.and_then(|row| row.get("model").cloned());
            let Some((provider, model)) = pick_model(app, &Value::Null, session_model.as_ref()) else {
                return ("failed".to_string(), Some("no model configured".to_string()));
            };
            let prompt = info["action"]["prompt"].as_str().unwrap_or_default().to_string();
            let user = opencode_core::message::Message::user(prompt);
            let _ = app.store.append(session, user).await;
            let assistant =
                opencode_core::message::Message::assistant(json!({ "id": model.id, "providerID": provider.id }));
            let assistant_id = assistant.id().to_string();
            let _ = app.store.append(session, assistant).await;
            let (cancel, receiver) = tokio::sync::watch::channel(false);
            app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).insert(session.to_string(), cancel);
            crate::turn::run(app.clone(), session.to_string(), provider, model, receiver, assistant_id).await;
            let conversation = app.store.conversation(session).await;
            let text = conversation.last().map(|(_, text)| text.clone()).unwrap_or_default();
            if text.contains("[provider error]") {
                ("failed".to_string(), Some(text))
            } else {
                ("fired".to_string(), Some(text))
            }
        }
        _ => ("skipped".to_string(), None),
    }
}

/// The scheduler of one automation: checks its due time every quarter second.
async fn run_automation(app: Shared, id: String) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let info = {
            let automations = app.automations.lock().unwrap_or_else(|poison| poison.into_inner());
            match automations.get(&id) {
                Some(info) => info.clone(),
                None => return,
            }
        };
        if info["status"] != json!("active") {
            continue;
        }
        let Some(due) = info["nextDueAt"].as_f64() else { continue };
        if now() < due {
            continue;
        }
        let (outcome, output) = fire_automation(&app, &info).await;
        let every = info["trigger"]["every"].as_str().and_then(parse_duration);
        let output = output.map(|output| output.chars().take(2_000).collect::<String>());
        edit_automation(&app, &id, |info| {
            info["runCount"] = json!(info["runCount"].as_i64().unwrap_or(0) + 1);
            info["lastRunAt"] = json!(now());
            info["lastOutcome"] = json!(outcome);
            if let Some(output) = &output {
                info["lastOutput"] = json!(output);
            }
            if let Some(every) = every {
                info["nextDueAt"] = json!(now() + every);
            } else {
                info["status"] = json!("done");
                info["nextDueAt"] = Value::Null;
            }
        });
    }
}

/// A session's directory, from its stored document.
async fn session_directory(app: &App, id: &str) -> Option<String> {
    app.store.get(id).await.and_then(|value| value["location"]["directory"].as_str().map(str::to_string))
}

/// `POST /api/session/{id}/synthetic`: injects text as a synthetic user turn and starts the answer.
async fn session_synthetic(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(text) = input.get("text").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "text is required" }))).into_response();
    };
    let text = text.to_string();
    let description = input.get("description").and_then(Value::as_str).map(str::to_string);
    let metadata = input.get("metadata").cloned().filter(|value| !value.is_null());
    let delivery = input.get("delivery").and_then(Value::as_str).unwrap_or("queue").to_string();
    let message_id = input
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| opencode_core::session::id("msg"));

    if let Err(error) =
        spawn_synthetic(&app, &id, &message_id, text.clone(), description.clone(), metadata.clone()).await
    {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response();
    }

    let mut payload = json!({ "text": text });
    if let Some(description) = description {
        payload["description"] = json!(description);
    }
    if let Some(metadata) = metadata {
        payload["metadata"] = metadata;
    }
    Json(json!({
        "data": {
            "id": message_id,
            "sessionID": id,
            "time": { "created": now() },
            "type": "synthetic",
            "payload": payload,
            "delivery": delivery,
        },
    }))
    .into_response()
}

/// Records a synthetic user message and starts the assistant turn that answers it. Shared by
/// `POST /api/session/{id}/synthetic` and the goal loop.
async fn spawn_synthetic(
    app: &Shared,
    session: &str,
    message_id: &str,
    text: String,
    description: Option<String>,
    metadata: Option<Value>,
) -> Result<(), String> {
    app.store
        .append(
            session,
            opencode_core::message::Message::synthetic(
                message_id.to_string(),
                text.clone(),
                description.clone(),
                metadata.clone(),
            ),
        )
        .await
        .map_err(|error| error.to_string())?;
    let _ = app.bus.send(opencode_core::event::session_synthetic(
        &app.sequencer,
        session,
        &text,
        description.as_deref(),
        metadata,
    ));
    let session_model = app.store.get(session).await.and_then(|row| row.get("model").cloned());
    let Some((provider, model)) = pick_model(app, &Value::Null, session_model.as_ref()) else {
        return Err("no model configured".to_string());
    };
    let assistant = opencode_core::message::Message::assistant(json!({ "id": model.id, "providerID": provider.id }));
    let assistant_id = assistant.id().to_string();
    let _ = app.store.append(session, assistant).await;
    let (cancel, receiver) = tokio::sync::watch::channel(false);
    app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).insert(session.to_string(), cancel);
    tokio::spawn(crate::turn::run(app.clone(), session.to_string(), provider, model, receiver, assistant_id));
    Ok(())
}

/// How many assistant rounds one goal may run before it pauses.
const GOAL_MAX_ROUNDS: i64 = 10;

/// `POST /api/session/{id}/command` with `goal`: create, pause, resume, or clear the session's goal.
async fn session_goal_command(app: &Shared, session: &str, text: &str) -> Response {
    let argument = text.trim().trim_matches('"').trim();
    let control = argument.to_lowercase();
    if control == "pause" {
        let mut goals = app.goals.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(goal) = goals.get_mut(session) else {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "No goal is set." }))).into_response();
        };
        if goal["status"] != json!("active") {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "No active goal to pause." }))).into_response();
        }
        goal["status"] = json!("paused");
        goal["reason"] = json!("Paused by the user");
        goal["updatedAt"] = json!(now());
        drop(goals);
        persist_goals(app);
        return StatusCode::NO_CONTENT.into_response();
    }
    if control == "resume" {
        let objective = {
            let mut goals = app.goals.lock().unwrap_or_else(|poison| poison.into_inner());
            let Some(goal) = goals.get_mut(session) else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "No goal is set." }))).into_response();
            };
            if goal["status"] != json!("paused") {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "No paused goal to resume." })))
                    .into_response();
            }
            goal["status"] = json!("active");
            goal["reason"] = Value::Null;
            goal["rounds"] = json!(1);
            goal["updatedAt"] = json!(now());
            goal["objective"].as_str().unwrap_or_default().to_string()
        };
        persist_goals(app);
        let text = format!(
            "Objective: {objective}\n\nThe user resumed the goal. Continue working toward it: take the next concrete step and verify the result."
        );
        let id = opencode_core::session::id("msg");
        let metadata = json!({ "source": "goal" });
        if let Err(error) =
            spawn_synthetic(app, session, &id, text, Some("Goal resumed".to_string()), Some(metadata)).await
        {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response();
        }
        spawn_goal_loop(app, session);
        return StatusCode::NO_CONTENT.into_response();
    }
    if control == "clear" {
        let removed = app.goals.lock().unwrap_or_else(|poison| poison.into_inner()).remove(session);
        if removed.is_none() {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "No goal is set." }))).into_response();
        }
        persist_goals(app);
        return StatusCode::NO_CONTENT.into_response();
    }
    if argument.is_empty() {
        let current = app.goals.lock().unwrap_or_else(|poison| poison.into_inner()).get(session).cloned();
        let state = current
            .map(|goal| format!("Current goal: {}.", goal["objective"].as_str().unwrap_or_default()))
            .unwrap_or_else(|| "No goal is set.".to_string());
        return (
            StatusCode::BAD_REQUEST,
            Json(
                json!({ "error": format!("{state} Usage: /goal <objective>, /goal pause, /goal resume, /goal clear") }),
            ),
        )
            .into_response();
    }
    let goal = json!({
        "id": opencode_core::session::id("goal"),
        "objective": argument,
        "status": "active",
        "rounds": 1,
        "maxRounds": GOAL_MAX_ROUNDS,
        "reason": Value::Null,
        "createdAt": now(),
        "updatedAt": now(),
    });
    app.goals.lock().unwrap_or_else(|poison| poison.into_inner()).insert(session.to_string(), goal);
    persist_goals(app);
    let text = format!(
        "Objective: {argument}\n\nWork until the objective is met. Inspect the current state, take the next concrete step, and verify the result before continuing."
    );
    let id = opencode_core::session::id("msg");
    let metadata = json!({ "source": "goal" });
    if let Err(error) = spawn_synthetic(app, session, &id, text, Some("Goal started".to_string()), Some(metadata)).await
    {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response();
    }
    spawn_goal_loop(app, session);
    StatusCode::NO_CONTENT.into_response()
}

/// Starts the background loop that continues an active goal after each round.
fn spawn_goal_loop(app: &Shared, session: &str) {
    let app = app.clone();
    let session = session.to_string();
    tokio::spawn(async move { goal_loop(app, session).await });
}

/// Continues an active goal one round at a time. The loop waits for the running turn and any queued prompt before
/// scheduling the next synthetic round; pausing, clearing, or reaching the round limit ends it.
async fn goal_loop(app: Shared, session: String) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        if app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&session) {
            continue;
        }
        if app
            .inbox
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&session)
            .is_some_and(|queue| !queue.is_empty())
        {
            continue;
        }
        let goal = app.goals.lock().unwrap_or_else(|poison| poison.into_inner()).get(&session).cloned();
        let Some(goal) = goal else { return };
        if goal["status"] != json!("active") {
            return;
        }
        let max = goal["maxRounds"].as_i64().unwrap_or(GOAL_MAX_ROUNDS);
        let rounds = goal["rounds"].as_i64().unwrap_or(1) + 1;
        {
            let mut goals = app.goals.lock().unwrap_or_else(|poison| poison.into_inner());
            let Some(goal) = goals.get_mut(&session) else { return };
            if goal["status"] != json!("active") {
                return;
            }
            if rounds > max {
                goal["status"] = json!("paused");
                goal["reason"] = json!("Reached the round limit");
                goal["updatedAt"] = json!(now());
                drop(goals);
                persist_goals(&app);
                return;
            }
            goal["rounds"] = json!(rounds);
            goal["updatedAt"] = json!(now());
        }
        persist_goals(&app);
        let text = format!(
            "Objective: {}\n\nRound {rounds} of at most {max}. Continue with the next concrete step and verify the result.",
            goal["objective"].as_str().unwrap_or_default()
        );
        let id = opencode_core::session::id("msg");
        let metadata = json!({ "source": "goal" });
        if spawn_synthetic(&app, &session, &id, text, Some("Goal round".to_string()), Some(metadata)).await.is_err() {
            return;
        }
    }
}

/// The text of a command template under the project or config `command` directory, if it exists.
fn command_template(app: &App, directory: &str, name: &str) -> Option<(String, String)> {
    let mut roots = Vec::new();
    for folder in ["command", "commands"] {
        roots.push(std::path::Path::new(directory).join(".opencode").join(folder));
        roots.push(app.config_directory.join(folder));
    }
    for root in roots {
        for extension in ["md", "txt"] {
            let file = root.join(format!("{name}.{extension}"));
            if let Ok(text) = std::fs::read_to_string(&file) {
                return Some((text, file.to_string_lossy().into_owned()));
            }
        }
    }
    None
}

/// `POST /api/session/{id}/command`: expands a command template into a prompt and starts the turn.
async fn session_command(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(name) = input.get("name").and_then(Value::as_str).filter(|name| !name.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name is required" }))).into_response();
    };
    let arguments = input.get("text").and_then(Value::as_str).unwrap_or_default();

    if name == "goal" {
        return session_goal_command(&app, &id, arguments).await;
    }

    // An MCP prompt is addressed as `server:name`; its arguments and text come from the server.
    if let Some((server, prompt_name)) = name.split_once(':') {
        let mut mcp = app.mcp.lock().await;
        let Some(client) = mcp.clients.get_mut(server) else {
            drop(mcp);
            return not_found("command");
        };
        let definition = client
            .prompts()
            .await
            .ok()
            .and_then(|prompts| prompts.into_iter().find(|prompt| prompt["name"] == json!(prompt_name)));
        let prompt_arguments = mcp_prompt_arguments(definition.as_ref(), arguments);
        let expanded = client.prompt(prompt_name, prompt_arguments).await;
        drop(mcp);
        let prompt = match expanded {
            Ok(result) => mcp_prompt_text(&result),
            Err(error) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
        };
        if prompt.trim().is_empty() {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "the MCP prompt returned no text" })))
                .into_response();
        }
        return start_command_turn(&app, &id, prompt).await;
    }

    let directory = session_directory(&app, &id).await.unwrap_or_else(|| app.directory.clone());
    let template = match builtins::command_template(name) {
        Some(template) => template.to_string(),
        None => match command_template(&app, &directory, name) {
            Some((template, _)) => template,
            None => return not_found("command"),
        },
    };
    let prompt = template.replace("${path}", &directory).replace("$ARGUMENTS", arguments);
    if prompt.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "the command is empty" }))).into_response();
    }
    start_command_turn(&app, &id, prompt).await
}

/// `POST /api/session/{id}/move`: moves the session to another directory.
async fn session_move(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(directory) = input.get("directory").and_then(Value::as_str).filter(|directory| !directory.is_empty())
    else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "directory is required" }))).into_response();
    };
    if !std::path::Path::new(directory).is_dir() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "directory does not exist" }))).into_response();
    }
    let directory = directory.to_string();
    let project = opencode_core::session::project_id(&directory);
    let edit = {
        let directory = directory.clone();
        move |session: &mut Session| session.directory = directory
    };
    match app.store.update(&id, edit).await {
        Ok(Some(_)) => {
            let _ = app.bus.send(opencode_core::event::session_moved(&app.sequencer, &id, &directory, &project));
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(None) => not_found("session"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `POST /api/session/{id}/shell`: runs a shell command in the session, with the shell message and live output.
async fn session_shell(State(app): State<Shared>, Path(id): Path<String>, body: Option<Json<Value>>) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(command) = input.get("command").and_then(Value::as_str).filter(|command| !command.trim().is_empty())
    else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "command is required" }))).into_response();
    };
    let directory = session_directory(&app, &id).await.unwrap_or_else(|| app.directory.clone());
    let started = crate::start_shell(&app, command, &directory, None, json!({ "sessionID": id }), false).await;
    let (shell_id, info, done) = match started {
        Ok(started) => started,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error }))).into_response(),
    };
    let _ = app.store.append(&id, opencode_core::message::Message::shell(shell_id.clone(), &info)).await;
    let _ = app.bus.send(opencode_core::event::session_shell_started(&app.sequencer, &id, &info));

    let _exit = done.await.ok().flatten();
    let (text, size) = crate::shell_text(&app, &shell_id).await;
    let info = crate::shell_record(&app, &shell_id).unwrap_or(info);
    let output = crate::shell_output_value(&text, size);
    app.store.finish_shell(&id, &shell_id, info.clone(), output.clone()).await;
    let _ = app.bus.send(opencode_core::event::session_shell_ended(&app.sequencer, &id, &info, output));
    StatusCode::NO_CONTENT.into_response()
}

/// Starts the turn a command expands into.
async fn start_command_turn(app: &Shared, session: &str, prompt: String) -> Response {
    let session_model = app.store.get(session).await.and_then(|row| row.get("model").cloned());
    let Some((provider, model)) = pick_model(app, &Value::Null, session_model.as_ref()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "no model configured" }))).into_response();
    };
    let user = opencode_core::message::Message::user(prompt);
    let _ = app.store.append(session, user).await;
    let assistant = opencode_core::message::Message::assistant(json!({ "id": model.id, "providerID": provider.id }));
    let assistant_id = assistant.id().to_string();
    let _ = app.store.append(session, assistant).await;
    let (cancel, receiver) = tokio::sync::watch::channel(false);
    app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).insert(session.to_string(), cancel);
    tokio::spawn(crate::turn::run(app.clone(), session.to_string(), provider, model, receiver, assistant_id));
    StatusCode::NO_CONTENT.into_response()
}

/// The arguments for an MCP prompt: the text goes to its first argument when it declares any.
fn mcp_prompt_arguments(definition: Option<&Value>, text: &str) -> Value {
    let name = definition
        .and_then(|definition| definition["arguments"].as_array())
        .and_then(|arguments| {
            arguments.iter().find(|argument| argument["required"] == json!(true)).or_else(|| arguments.first())
        })
        .and_then(|argument| argument["name"].as_str());
    match name {
        Some(name) => {
            let mut map = serde_json::Map::new();
            map.insert(name.to_string(), json!(text));
            Value::Object(map)
        }
        None if !text.is_empty() => json!({ "input": text }),
        None => json!({}),
    }
}

/// The text of a `prompts/get` result, its messages joined.
fn mcp_prompt_text(result: &Value) -> String {
    result["messages"]
        .as_array()
        .map(|messages| {
            messages.iter().filter_map(|message| message["content"]["text"].as_str()).collect::<Vec<_>>().join("\n\n")
        })
        .unwrap_or_default()
}

/// `PersistentPtySnapshot`: the terminal's screen, and a checkpoint a client can write into its own emulator.
async fn pty_snapshot(State(app): State<Shared>, Path(pty): Path<String>) -> Response {
    restore_vault(&app).await;
    let found = {
        let ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
        ptys.get(&pty).map(|record| {
            let info = record.info.clone();
            let text = record.screen.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
            (info, text)
        })
    };
    let Some((info, text)) = found else {
        let Some(document) = persisted_pty(&app, &pty) else { return not_found("terminal") };
        let info = document["info"].clone();
        let text = document["screen"].as_str().unwrap_or_default().to_string();
        let cols = info["size"]["cols"].as_i64().unwrap_or(80).max(1) as usize;
        let rows = info["size"]["rows"].as_i64().unwrap_or(24).max(1) as usize;
        let screen = screen_text(&text, cols, rows);
        let checkpoint = base64::engine::general_purpose::STANDARD.encode(screen.as_bytes());
        return Json(json!({
            "data": {
                "info": info,
                "text": screen,
                "checkpoint": checkpoint,
                "cursor": { "x": 0, "y": rows.saturating_sub(1) },
            },
        }))
        .into_response();
    };
    let cols = info["size"]["cols"].as_i64().unwrap_or(80).max(1) as usize;
    let rows = info["size"]["rows"].as_i64().unwrap_or(24).max(1) as usize;
    let screen = screen_text(&text, cols, rows);
    let checkpoint = base64::engine::general_purpose::STANDARD.encode(screen.as_bytes());
    Json(json!({
        "data": {
            "info": info,
            "text": screen,
            "checkpoint": checkpoint,
            "cursor": { "x": 0, "y": rows.saturating_sub(1) },
        },
    }))
    .into_response()
}

/// `POST /api/experimental/persistent-pty/{id}/connect-token`: issues a short-lived terminal ticket.
async fn pty_connect_token(State(app): State<Shared>, Path(pty): Path<String>) -> Response {
    if !app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&pty) {
        return not_found("terminal");
    }
    let ticket = opencode_core::session::id("tkt");
    let expires_in = 300i64;
    app.pty_tickets
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(ticket.clone(), (pty.clone(), now() + (expires_in as f64) * 1000.0));
    Json(json!({ "data": { "ticket": ticket, "expires_in": expires_in } })).into_response()
}

/// `POST /api/experimental/persistent-pty/shutdown`: stops every terminal.
async fn pty_shutdown(State(app): State<Shared>) -> StatusCode {
    if let Some(vault) = vault_client(&app).await {
        let _ = vault.shutdown();
    }
    let mut ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
    for record in ptys.values_mut() {
        if let Some(child) = record.child.as_mut() {
            let _ = child.start_kill();
        }
    }
    ptys.clear();
    app.pty_tickets.lock().unwrap_or_else(|poison| poison.into_inner()).clear();
    let _ = std::fs::remove_dir_all(&app.pty_state_dir);
    StatusCode::NO_CONTENT
}

/// `POST /api/experimental/persistent-pty/handoff`: this server does not hand a terminal to another instance.
async fn pty_handoff() -> Json<Value> {
    Json(json!({ "handoff": Value::Null }))
}

/// The `Pty` view of a terminal record (the older, session-less shape).
fn pty_view(info: &Value) -> Value {
    let mut value = json!({
        "id": info["id"],
        "title": info["userTitle"].as_str().or_else(|| info["title"].as_str()).unwrap_or("Terminal"),
        "command": info["command"],
        "args": info["args"],
        "cwd": info["cwd"],
        "status": if info["status"] == json!("running") { "running" } else { "exited" },
        "pid": info["pid"],
    });
    if let Some(exit) = info["exitCode"].as_i64() {
        value["exitCode"] = json!(exit);
    }
    value
}

/// `PtyListOutput`: every terminal this server started, including session-less ones.
async fn api_pty_list(State(app): State<Shared>) -> Json<Value> {
    restore_vault(&app).await;
    let mut data: Vec<Value> = app
        .ptys
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .map(|record| pty_view(&record.info))
        .collect();
    data.extend(persisted_pty_list(&app).iter().map(pty_view));
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `POST /api/pty`: starts a terminal that no session owns.
async fn api_pty_create(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let command =
        input.get("command").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| default_shell(&app));
    let args: Vec<String> = input
        .get("args")
        .and_then(Value::as_array)
        .map(|args| args.iter().filter_map(|value| value.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    let cwd = input.get("cwd").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| app.directory.clone());
    let title = input.get("title").and_then(Value::as_str).unwrap_or("Terminal").to_string();
    let env: HashMap<String, String> = input
        .get("env")
        .and_then(Value::as_object)
        .map(|env| {
            env.iter().filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_string()))).collect()
        })
        .unwrap_or_default();
    match start_pty(&app, &command, &args, &cwd, &title, &env, 80, 24, "").await {
        Ok((_, info)) => {
            Json(json!({ "location": { "directory": app.directory }, "data": pty_view(&info) })).into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error }))).into_response(),
    }
}

/// `PtyGetOutput`.
async fn api_pty_get(State(app): State<Shared>, Path(pty): Path<String>) -> Response {
    restore_vault(&app).await;
    let info = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).get(&pty).map(|record| record.info.clone());
    match info {
        Some(info) => {
            Json(json!({ "location": { "directory": app.directory }, "data": pty_view(&info) })).into_response()
        }
        None => match persisted_pty(&app, &pty) {
            Some(document) => {
                Json(json!({ "location": { "directory": app.directory }, "data": pty_view(&document["info"]) }))
                    .into_response()
            }
            None => not_found("terminal"),
        },
    }
}

/// `PUT /api/pty/{id}`: renames a terminal.
async fn api_pty_update(State(app): State<Shared>, Path(pty): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let mut ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(record) = ptys.get_mut(&pty) else { return not_found("terminal") };
    if let Some(title) = input.get("title").and_then(Value::as_str) {
        record.info["title"] = json!(title);
    }
    Json(json!({ "location": { "directory": app.directory }, "data": pty_view(&record.info) })).into_response()
}

/// `DELETE /api/pty/{id}`.
async fn api_pty_remove(State(app): State<Shared>, Path(pty): Path<String>) -> StatusCode {
    if let Some(vault) = vault_client(&app).await {
        let _ = vault.forget(&pty);
    }
    let record = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&pty);
    let Some(mut record) = record else {
        let path = app.pty_state_dir.join(format!("{pty}.json"));
        if path.exists() {
            let _ = std::fs::remove_file(path);
            return StatusCode::NO_CONTENT;
        }
        return StatusCode::NOT_FOUND;
    };
    let _ = std::fs::remove_file(app.pty_state_dir.join(format!("{pty}.json")));
    if let Some(child) = record.child.as_mut() {
        let _ = child.start_kill();
    }
    for attachment in record.attachments.lock().unwrap_or_else(|poison| poison.into_inner()).iter() {
        let _ = attachment.close.send(true);
    }
    let _ = app.bus.send(opencode_core::event::pty_deleted(&app.sequencer, &app.directory, &pty));
    if !record.session.is_empty() {
        let _ = app.bus.send(opencode_core::event::persistent_pty_removed(&app.sequencer, &record.session, &pty));
    }
    StatusCode::NO_CONTENT
}

/// `PtyConnectTokenOutput`: a short-lived, single-use ticket for the terminal socket.
async fn api_pty_token(State(app): State<Shared>, Path(pty): Path<String>) -> Response {
    if !app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&pty) {
        return not_found("terminal");
    }
    let ticket = opencode_core::session::id("tkt");
    let expires_in = 300i64;
    app.pty_tickets
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(ticket.clone(), (pty.clone(), now() + (expires_in as f64) * 1000.0));
    Json(json!({
        "location": { "directory": app.directory },
        "data": { "ticket": ticket, "expires_in": expires_in },
    }))
    .into_response()
}

/// Captures the transcript at one step boundary of an assistant turn. A failed capture never fails the turn.
pub(crate) async fn capture_snapshot(app: &App, session: &str, message: &str, step: i64) {
    let messages = app.store.messages(session).await;
    match app.store.snapshot(session, message, step, messages).await {
        Ok(document) => {
            let id = document["id"].as_str().unwrap_or_default().to_string();
            let root = std::path::PathBuf::from(&app.directory);
            let snapshots = app.snapshot_dir.clone();
            let _ = tokio::task::spawn_blocking(move || workspace::capture(&root, &snapshots, &id)).await;
        }
        Err(error) => eprintln!("opencode-server: snapshot for {session} at step {step} failed: {error}"),
    }
}

/// `GET /api/session/{id}/snapshot`: the turn snapshots of a session, oldest first, without transcripts.
async fn session_snapshots(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    let mut data = app.store.snapshots(&id).await;
    for snapshot in &mut data {
        if let Some(snapshot_id) = snapshot["id"].as_str()
            && let Some(files) = workspace::files(&app.snapshot_dir, snapshot_id)
        {
            snapshot["files"] = json!(files);
        }
    }
    Json(json!({ "data": data })).into_response()
}

/// `GET /api/session/{id}/snapshot/{snapshot}`: one snapshot, transcript included.
async fn session_snapshot_get(State(app): State<Shared>, Path((id, snapshot)): Path<(String, String)>) -> Response {
    match app.store.snapshot_get(&id, &snapshot).await {
        Some(mut value) => {
            if let Some(files) = workspace::files(&app.snapshot_dir, &snapshot) {
                value["files"] = json!(files);
            }
            Json(json!({ "data": value })).into_response()
        }
        None => not_found("snapshot"),
    }
}

/// `POST /api/session/{id}/snapshot/{snapshot}/restore`: replaces the transcript with the snapshot's copy.
async fn session_snapshot_restore(State(app): State<Shared>, Path((id, snapshot)): Path<(String, String)>) -> Response {
    match app.store.snapshot_restore(&id, &snapshot).await {
        Ok(Some(_)) => {
            let root = std::path::PathBuf::from(&app.directory);
            let snapshots = app.snapshot_dir.clone();
            let snapshot = snapshot.clone();
            let _ = tokio::task::spawn_blocking(move || workspace::restore(&root, &snapshots, &snapshot)).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(None) => not_found("snapshot"),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response(),
    }
}

/// `SessionContextOutput`: the session's transcript rows, in data mode.
async fn session_context(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    if app.store.get(&id).await.is_none() {
        return not_found("session");
    }
    let mut data = app.store.messages(&id).await;
    // The active context is everything after the last compaction, including the compaction row itself.
    if let Some(index) = data.iter().rposition(|message| message["type"] == json!("compaction")) {
        data = data[index..].to_vec();
    }
    Json(json!({ "data": data })).into_response()
}

/// The public `FormInfo` of a stored form document.
fn form_info(doc: &Value) -> Value {
    let mut info = doc.clone();
    if let Some(object) = info.as_object_mut() {
        object.remove("state");
        object.remove("_directory");
    }
    info
}

/// `GET /api/form`: all pending forms at the requested location, including global forms.
async fn form_list(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let forms: Vec<Value> = app
        .forms
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .filter(|doc| doc["state"]["status"] == json!("pending"))
        .cloned()
        .collect();
    let mut data = Vec::new();
    for doc in forms {
        let owner_directory = match doc["sessionID"].as_str() {
            Some("global") => Some(doc["_directory"].as_str().unwrap_or(&app.directory).to_string()),
            Some(session) => session_directory(&app, session).await,
            None => None,
        };
        if owner_directory.as_deref() == Some(directory.as_str()) {
            data.push(form_info(&doc));
        }
    }
    Json(json!({ "location": { "directory": directory }, "data": data }))
}

/// `SessionFormListOutput`: the forms of one session.
async fn session_forms(State(app): State<Shared>, Path(session): Path<String>) -> Json<Value> {
    let data: Vec<Value> = app
        .forms
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .filter(|doc| doc["sessionID"] == json!(session))
        .filter(|doc| doc["state"]["status"] == json!("pending"))
        .map(form_info)
        .collect();
    Json(json!({ "data": data }))
}

/// `POST /api/session/{id}/form`: creates a pending form and publishes `form.created`.
async fn session_form_create(
    State(app): State<Shared>,
    Path(session): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(title) = input.get("title").and_then(Value::as_str).filter(|title| !title.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "title is required" }))).into_response();
    };
    let Some(fields) = input.get("fields").filter(|fields| fields.is_array()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "fields are required" }))).into_response();
    };
    let id = input
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| opencode_core::session::id("frm"));
    let info = json!({
        "id": id,
        "sessionID": session,
        "title": title,
        "metadata": input.get("metadata").cloned().unwrap_or(Value::Null),
        "fields": fields,
    });
    let mut doc = info.clone();
    doc["state"] = json!({ "status": "pending" });
    if session == "global"
        && let Some(directory) = query_directory(&query)
    {
        doc["_directory"] = json!(directory);
    }
    app.forms.lock().unwrap_or_else(|poison| poison.into_inner()).insert(id, doc);
    let _ = app.bus.send(opencode_core::event::form_created(&app.sequencer, &session, &info));
    Json(json!({ "data": info })).into_response()
}

/// `SessionFormGetOutput`: the form with its current state.
async fn session_form_get(State(app): State<Shared>, Path((_session, form)): Path<(String, String)>) -> Response {
    let doc = app.forms.lock().unwrap_or_else(|poison| poison.into_inner()).get(&form).cloned();
    match doc {
        Some(mut doc) => {
            doc.as_object_mut().map(|object| object.remove("_directory"));
            Json(json!({ "data": doc })).into_response()
        }
        None => not_found("form"),
    }
}

/// `POST /api/session/{id}/form/{form}/reply`: stores the answers and publishes `form.replied`.
async fn session_form_reply(
    State(app): State<Shared>,
    Path((session, form)): Path<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(answer) = input.get("answer").filter(|answer| answer.is_object()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "answer is required" }))).into_response();
    };
    let mut forms = app.forms.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(doc) = forms.get_mut(&form) else { return not_found("form") };
    doc["state"] = json!({ "status": "answered", "answer": answer });
    drop(forms);
    let _ = app.bus.send(opencode_core::event::form_replied(&app.sequencer, &session, &form, answer));
    StatusCode::NO_CONTENT.into_response()
}

/// `DELETE /api/session/{id}/form/{form}`: cancels a form and publishes `form.cancelled`.
async fn session_form_cancel(
    State(app): State<Shared>,
    Path((session, form)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let mut forms = app.forms.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(doc) = forms.get_mut(&form) else { return not_found("form") };
    let mut state = json!({ "status": "cancelled" });
    if let Some(message) = query.get("message") {
        state["message"] = json!(message);
    }
    doc["state"] = state;
    drop(forms);
    let _ = app.bus.send(opencode_core::event::form_cancelled(&app.sequencer, &session, &form));
    StatusCode::NO_CONTENT.into_response()
}

/// The `PermissionRequest` part of a stored permission document.
fn permission_request(doc: &Value) -> Value {
    let mut request = doc.clone();
    request.as_object_mut().map(|object| object.remove("effect"));
    request
}

/// `POST /api/session/{id}/permission`: records a permission request and returns its effect.
async fn permission_create(
    State(app): State<Shared>,
    Path(session): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(action) = input.get("action").and_then(Value::as_str).filter(|action| !action.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "action is required" }))).into_response();
    };
    let resources: Vec<String> = input
        .get("resources")
        .and_then(Value::as_array)
        .map(|resources| resources.iter().filter_map(|resource| resource.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    let id = input
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| opencode_core::session::id("per"));
    let mut request = json!({
        "id": id,
        "sessionID": session,
        "action": action,
        "resources": resources,
    });
    for key in ["save", "metadata", "source"] {
        if let Some(value) = input.get(key).filter(|value| !value.is_null()) {
            request[key] = value.clone();
        }
    }
    let mut doc = request.clone();
    doc["effect"] = json!("ask");
    app.permission_requests.lock().unwrap_or_else(|poison| poison.into_inner()).insert(id.clone(), doc);
    let _ =
        app.bus.send(opencode_core::event::permission_asked(&app.sequencer, &session, &id, action, &resources, None));
    Json(json!({ "data": { "id": id, "effect": "ask" } })).into_response()
}

/// `PermissionGetOutput`: one recorded permission request.
async fn permission_get(State(app): State<Shared>, Path((_session, request)): Path<(String, String)>) -> Response {
    let doc = app.permission_requests.lock().unwrap_or_else(|poison| poison.into_inner()).get(&request).cloned();
    match doc {
        Some(doc) => Json(json!({ "data": permission_request(&doc) })).into_response(),
        None => not_found("permission request"),
    }
}

/// `PermissionRequestListOutput`: every recorded permission request.
async fn permission_request_list(State(app): State<Shared>) -> Json<Value> {
    let data: Vec<Value> = app
        .permission_requests
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .map(permission_request)
        .collect();
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// The provider behind an integration id, if one is configured.
fn integration_provider(app: &App, id: &str) -> Option<opencode_core::Provider> {
    app.config().providers.into_iter().find(|provider| provider.id == id)
}

fn credential_connections(credentials: &[Value], integration_id: &str) -> Vec<Value> {
    let mut connections =
        integration_registry::connections(&json!({"id":integration_id}), credentials, integration_registry::env);
    // Existing MCP/wellknown flows report their established active connection status.
    for connection in &mut connections {
        if credentials.iter().any(|credential| credential["id"] == connection["id"] && credential["active"] == true) {
            connection["status"] = json!({"status":"connected","message":""});
        }
    }
    connections
}

/// `IntegrationInfo`: configured providers, OAuth-capable remote MCP servers (`mcp_<name>`), and wellknown sources.
async fn integration_entries(app: &App) -> Vec<Value> {
    let credentials = app.credentials.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    let mut entries = app
        .integration_registry
        .read()
        .unwrap_or_else(|poison| poison.into_inner())
        .entries(&credentials, integration_registry::env);
    {
        let mcp = app.mcp.lock().await;
        for (name, server) in &mcp.configured {
            if server.url.is_some() && server.oauth.enabled {
                let id = format!("mcp_{name}");
                entries.push(json!({
                    "id": id,
                    "name": name,
                    "metadata": { "source": "mcp", "server": name },
                    "methods": [{ "id": "oauth", "type": "oauth", "label": "OAuth" }],
                    "connections": credential_connections(&credentials, &id),
                }));
            }
        }
    }
    let wellknown = app.wellknown.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    for mut entry in wellknown {
        if let Some(id) = entry["id"].as_str() {
            let mut connections = credential_connections(&credentials, id);
            connections.extend(integration_registry::connections(&entry, &[], integration_registry::env));
            entry["connections"] = json!(connections);
        }
        entries.push(entry);
    }
    integration_registry::sort(&mut entries);
    entries
}

/// `IntegrationListOutput`.
async fn integration_list(State(app): State<Shared>) -> Json<Value> {
    Json(json!({ "location": { "directory": app.directory }, "data": integration_entries(&app).await }))
}

#[cfg(test)]
mod integration_environment_tests {
    use super::*;

    #[tokio::test]
    async fn amazon_bedrock_advertises_its_registered_environment_method() {
        let directory =
            std::env::temp_dir().join(format!("opencode-integration-env-{}", opencode_core::session::id("t"),));
        std::fs::create_dir_all(&directory).unwrap();
        let mut config = opencode_core::Config::default();
        config.providers.push(opencode_core::Provider {
            id: "amazon-bedrock".into(),
            name: "Amazon Bedrock".into(),
            package: "fixture".into(),
            headers: Vec::new(),
            body: Default::default(),
            base_url: "https://example.invalid".into(),
            api_key: None,
            settings: Value::Null,
            models: Vec::new(),
        });
        let app = crate::fixtures::test_app_with(&directory, config);
        let entries = integration_entries(&app).await;
        let bedrock = entries.iter().find(|entry| entry["id"] == json!("amazon-bedrock")).unwrap();
        let methods = bedrock["methods"].as_array().unwrap();
        let environment = methods.iter().find(|method| method["type"] == "env");
        assert_eq!(
            environment,
            Some(&json!({
                "type": "env",
                "names": ["AWS_BEARER_TOKEN_BEDROCK"],
            }))
        );
        assert!(methods.iter().any(|method| method
            == &json!({
                "type": "key",
                "label": "Bedrock API key",
            })));
        drop(app);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

/// `IntegrationGetOutput`.
async fn integration_get(State(app): State<Shared>, Path(integration): Path<String>) -> Response {
    match integration_entries(&app).await.into_iter().find(|entry| entry["id"] == json!(integration)) {
        Some(entry) => Json(json!({ "location": { "directory": app.directory }, "data": entry })).into_response(),
        None => not_found("integration"),
    }
}

/// `POST /api/integration/{id}/connect/key`: stores the key as an active credential.
async fn integration_connect_key(
    State(app): State<Shared>,
    Path(integration): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let entries = integration_entries(&app).await;
    let Some(entry) = entries.iter().find(|entry| entry["id"] == integration) else { return not_found("integration") };
    let Some(method) =
        entry["methods"].as_array().and_then(|methods| methods.iter().find(|method| method["type"] == "key"))
    else {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":"this integration has no key method"}))).into_response();
    };
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(key) = input.get("key").and_then(Value::as_str).filter(|key| !key.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "key is required" }))).into_response();
    };
    let answer = input.get("answer").cloned().unwrap_or_else(|| json!({}));
    if let Err(error) = integration_registry::key_answer(method, &answer) {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":error}))).into_response();
    }
    let mut stored = app.credentials.lock().unwrap_or_else(|poison| poison.into_inner());
    let mut credentials = stored.clone();
    let name = entry["name"].as_str().unwrap_or(&integration);
    let label = input.get("label").and_then(Value::as_str).map(str::to_owned).unwrap_or_else(|| {
        (0..=credentials.len())
            .map(|index| if index == 0 { name.to_owned() } else { format!("{name} {}", index + 1) })
            .find(|label| !credentials.iter().any(|c| c["integrationID"] == integration && c["label"] == *label))
            .unwrap()
    });
    let mut value = json!({"type":"key","key":key});
    if answer.as_object().is_some_and(|answer| !answer.is_empty()) {
        value["metadata"] = answer;
    }
    for entry in credentials.iter_mut() {
        if entry["integrationID"] == json!(integration) {
            entry["active"] = json!(false);
        }
    }
    credentials.push(json!({
        "id": opencode_core::session::id("crd"),
        "integrationID": integration,
        "label": label,
        "active": true,
        "value": value,
    }));
    if save_credentials(&app.credentials_file, &credentials).is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error":"credential persistence failed"})))
            .into_response();
    }
    *stored = credentials;
    StatusCode::NO_CONTENT.into_response()
}

/// The configured provider has no external method to connect with.
async fn integration_connect_external(State(app): State<Shared>, Path(integration): Path<String>) -> Response {
    if integration_provider(&app, &integration).is_none() {
        return not_found("integration");
    }
    (StatusCode::BAD_REQUEST, Json(json!({ "error": "this integration has no external connection method" })))
        .into_response()
}

/// Starts an OAuth PKCE flow (discovery, DCR/fallback, and local loopback callback) for `mcp_<server>` or a
/// wellknown integration.
async fn integration_oauth_connect(
    State(app): State<Shared>,
    Path(integration): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let label = input.get("label").and_then(Value::as_str).map(str::to_string);

    let mcp_server = if let Some(name) = integration.strip_prefix("mcp_") {
        let mcp = app.mcp.lock().await;
        let server = mcp.configured.get(name).cloned();
        let www = mcp.needs_auth.get(name).and_then(|(_, www)| www.clone());
        server.map(|server| (name.to_string(), server, www))
    } else {
        None
    };

    let (server_url, oauth_cfg, www_auth, server_name) = if let Some((name, server, www)) = mcp_server {
        let Some(url) = server.url.clone() else {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "local MCP server has no OAuth URL" })))
                .into_response();
        };
        if !server.oauth.enabled {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "oauth is disabled for this MCP server" })))
                .into_response();
        }
        (url, server.oauth, www, Some(name))
    } else {
        let wk = app
            .wellknown
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .iter()
            .find(|entry| entry["id"] == json!(integration))
            .cloned();
        let Some(wk) = wk else {
            if integration_provider(&app, &integration).is_none() {
                return not_found("integration");
            }
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "this integration has no oauth connection method" })),
            )
                .into_response();
        };
        let has_oauth = wk["methods"]
            .as_array()
            .map(|methods| methods.iter().any(|method| method["type"] == json!("oauth")))
            .unwrap_or(false);
        if !has_oauth {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "this integration has no oauth connection method" })),
            )
                .into_response();
        }
        (integration.clone(), opencode_core::mcp::oauth::OAuthConfig::default(), None, None)
    };

    let attempt_id = opencode_core::session::id("att");
    let state_token = opencode_core::session::id("st");
    let (code_verifier, code_challenge) = opencode_core::mcp::oauth::pkce_pair();

    // Ephemeral loopback listener so browser redirects finish automatically in `auto` mode.
    let loopback = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.ok();
    let redirect_uri = oauth_cfg.redirect_uri.clone().unwrap_or_else(|| {
        if let Some(listener) = &loopback
            && let Ok(addr) = listener.local_addr()
        {
            return format!("http://127.0.0.1:{}/callback", addr.port());
        }
        "http://127.0.0.1/callback".to_string()
    });

    let discovery =
        match opencode_core::mcp::oauth::discover_oauth(Some(&app.http), &server_url, &oauth_cfg, www_auth.as_deref())
            .await
        {
            Ok(discovery) => discovery,
            Err(error) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
        };

    let (client_id, client_secret) = match opencode_core::mcp::oauth::register_client(
        Some(&app.http),
        &discovery,
        &oauth_cfg,
        &redirect_uri,
    )
    .await
    {
        Ok(client) => client,
        Err(error) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
    };

    let auth_url = match opencode_core::mcp::oauth::authorization_url(
        &discovery,
        &client_id,
        &redirect_uri,
        &code_challenge,
        &state_token,
        oauth_cfg.scope.as_deref(),
    ) {
        Ok(url) => url,
        Err(error) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response(),
    };

    let created = now();
    let expires = created + 600_000.0;
    let attempt = OAuthAttempt {
        integration: integration.clone(),
        server_name,
        discovery,
        client_id,
        client_secret,
        redirect_uri,
        code_verifier,
        status: "pending".to_string(),
        error: None,
        created,
        expires,
        label,
    };
    app.oauth_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).insert(attempt_id.clone(), attempt);
    persist_oauth_attempts(&app);

    if let Some(listener) = loopback {
        let app_bg = app.clone();
        let attempt_bg = attempt_id.clone();
        let expected_state = state_token;
        tokio::spawn(async move {
            async fn callback(
                State((app, attempt_id, expected_state)): State<(Shared, String, String)>,
                Query(query): Query<HashMap<String, String>>,
            ) -> Response {
                if query.get("state").map(String::as_str) != Some(expected_state.as_str()) {
                    return (StatusCode::BAD_REQUEST, "OAuth state mismatch").into_response();
                }
                let Some(code) = query.get("code").filter(|c| !c.is_empty()).cloned() else {
                    return (StatusCode::BAD_REQUEST, "Missing OAuth authorization code").into_response();
                };
                match finish_oauth_attempt(&app, &attempt_id, &code).await {
                    Ok(()) => (
                        [(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")],
                        "<html><body><h1>Authorization complete</h1><p>You can close this window.</p></body></html>",
                    )
                        .into_response(),
                    Err(error) => (StatusCode::BAD_GATEWAY, error).into_response(),
                }
            }
            let cb_router =
                Router::new().route("/callback", get(callback)).with_state((app_bg, attempt_bg, expected_state));
            let _ = tokio::time::timeout(std::time::Duration::from_secs(600), axum::serve(listener, cb_router)).await;
        });
    }

    Json(json!({
        "location": { "directory": app.directory },
        "data": {
            "attemptID": attempt_id,
            "url": auth_url,
            "instructions": "Open the authorization URL to grant access, or paste the authorization code.",
            "mode": "auto",
            "paste": true,
            "time": { "created": created, "expires": expires },
        },
    }))
    .into_response()
}

/// Exchanges `code` for tokens, saves the credential, attaches the bearer token to the MCP server, and reconnects.
async fn finish_oauth_attempt(app: &Shared, attempt_id: &str, code: &str) -> Result<(), String> {
    let attempt = app
        .oauth_attempts
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(attempt_id)
        .cloned()
        .ok_or_else(|| "oauth attempt not found".to_string())?;
    if now() > attempt.expires {
        if let Some(entry) = app.oauth_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(attempt_id)
        {
            entry.status = "expired".to_string();
        }
        persist_oauth_attempts(app);
        return Err("oauth attempt expired".to_string());
    }

    let tokens = match opencode_core::mcp::oauth::exchange_code(
        Some(&app.http),
        &attempt.discovery,
        &attempt.client_id,
        attempt.client_secret.as_deref(),
        code,
        &attempt.redirect_uri,
        &attempt.code_verifier,
    )
    .await
    {
        Ok(tokens) => tokens,
        Err(error) => {
            if let Some(entry) =
                app.oauth_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(attempt_id)
            {
                entry.status = "failed".to_string();
                entry.error = Some(error.clone());
            }
            persist_oauth_attempts(app);
            return Err(error);
        }
    };

    let label = attempt.label.clone().unwrap_or_else(|| format!("{} oauth", attempt.integration));
    if mutate_credentials(app, |credentials| {
        for entry in credentials.iter_mut() {
            if entry["integrationID"] == json!(attempt.integration) {
                entry["active"] = json!(false);
            }
        }
        credentials.push(json!({
            "id": opencode_core::session::id("crd"),
            "integrationID": attempt.integration,
            "label": label,
            "active": true,
            "value": {
                "type": "oauth",
                "accessToken": tokens.access_token,
                "refreshToken": tokens.refresh_token,
                "expiresAt": tokens.expires_at,
                "issuer": attempt.discovery.authorization_server,
            },
        }));
        Some(())
    })
    .is_err()
    {
        let error = "credential persistence failed".to_string();
        if let Some(entry) = app.oauth_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(attempt_id)
        {
            entry.status = "failed".to_string();
            entry.error = Some(error.clone());
        }
        persist_oauth_attempts(app);
        return Err(error);
    }

    if let Some(server_name) = &attempt.server_name {
        let updated = {
            let mut mcp = app.mcp.lock().await;
            if let Some(server) = mcp.configured.get_mut(server_name) {
                server.auth = Some(opencode_core::mcp::oauth::OAuthSession {
                    tokens,
                    token_endpoint: Some(attempt.discovery.metadata.token_endpoint.clone()),
                    client_id: Some(attempt.client_id.clone()),
                    client_secret: attempt.client_secret.clone(),
                });
                Some(server.clone())
            } else {
                None
            }
        };
        if let Some(server) = updated {
            connect_mcp(app, &server).await?;
        }
    }

    if let Some(entry) = app.oauth_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(attempt_id) {
        entry.status = "complete".to_string();
        entry.error = None;
    }
    persist_oauth_attempts(app);
    Ok(())
}

/// `GET /api/integration/{id}/connect/oauth/{attempt}`: current status of an OAuth attempt.
async fn integration_oauth_status(
    State(app): State<Shared>,
    Path((integration, attempt_id)): Path<(String, String)>,
) -> Response {
    let mut attempts = app.oauth_attempts.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(attempt) = attempts.get_mut(&attempt_id) else {
        return not_found("oauth attempt");
    };
    if attempt.integration != integration {
        return not_found("oauth attempt");
    }
    if attempt.status == "pending" && now() > attempt.expires {
        attempt.status = "expired".to_string();
    }
    let time = json!({ "created": attempt.created, "expires": attempt.expires });
    let data = match attempt.status.as_str() {
        "complete" => json!({ "status": "complete", "time": time }),
        "expired" => json!({ "status": "expired", "time": time }),
        "failed" => json!({
            "status": "failed",
            "message": attempt.error.clone().unwrap_or_else(|| "oauth failed".to_string()),
            "time": time,
        }),
        _ => json!({ "status": "pending", "time": time }),
    };
    let changed = attempt.status == "expired";
    drop(attempts);
    if changed {
        persist_oauth_attempts(&app);
    }
    Json(json!({ "location": { "directory": app.directory }, "data": data })).into_response()
}

/// `POST /api/integration/{id}/connect/oauth/{attempt}/complete`: exchanges the submitted authorization `code`.
async fn integration_oauth_complete(
    State(app): State<Shared>,
    Path((integration, attempt_id)): Path<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    let exists = app
        .oauth_attempts
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(&attempt_id)
        .map(|attempt| attempt.integration == integration)
        .unwrap_or(false);
    if !exists {
        return not_found("oauth attempt");
    }
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(code) = input.get("code").and_then(Value::as_str).map(str::trim).filter(|c| !c.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "code is required" }))).into_response();
    };
    match finish_oauth_attempt(&app, &attempt_id, code).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
    }
}

/// `DELETE /api/integration/{id}/connect/oauth/{attempt}`: cancels an OAuth attempt.
async fn integration_oauth_cancel(
    State(app): State<Shared>,
    Path((integration, attempt_id)): Path<(String, String)>,
) -> StatusCode {
    let mut attempts = app.oauth_attempts.lock().unwrap_or_else(|poison| poison.into_inner());
    if attempts.get(&attempt_id).map(|attempt| attempt.integration == integration).unwrap_or(false) {
        attempts.remove(&attempt_id);
        drop(attempts);
        persist_oauth_attempts(&app);
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

/// `POST /api/integration/{id}/connect/command`: runs a command auth method in the background and stores its stdout
/// token as an active credential on exit 0.
async fn integration_command_connect(
    State(app): State<Shared>,
    Path(integration): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(method_id) = input.get("methodID").and_then(Value::as_str).filter(|id| !id.is_empty()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "_tag": "InvalidRequestError", "field": "methodID", "message": "methodID is required" })),
        )
            .into_response();
    };
    let Some(entry) = integration_entries(&app).await.into_iter().find(|entry| entry["id"] == json!(integration))
    else {
        return (StatusCode::NOT_FOUND, Json(json!({ "_tag": "IntegrationNotFoundError", "integrationID": integration, "message": format!("Integration not found: {integration}") }))).into_response();
    };
    let command = entry["methods"]
        .as_array()
        .and_then(|methods| {
            methods.iter().find(|method| method["type"] == json!("command") && method["id"] == json!(method_id))
        })
        .and_then(|method| method["command"].as_array())
        .map(|parts| parts.iter().filter_map(Value::as_str).map(str::to_string).collect::<Vec<_>>())
        .filter(|parts| !parts.is_empty());
    let Some(command) = command else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "_tag": "IntegrationMethodNotFoundError", "integrationID": integration, "methodID": method_id, "message": format!("Integration method not found: {method_id}") })),
        )
            .into_response();
    };

    let attempt_id = opencode_core::session::id("att");
    let created = now();
    let expires = created + 600_000.0;
    let label = input.get("label").and_then(Value::as_str).map(str::to_string);
    let (cancel, mut cancel_rx) = tokio::sync::watch::channel(false);
    app.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).insert(
        attempt_id.clone(),
        CommandAttempt {
            integration: integration.clone(),
            status: "pending".to_string(),
            message: None,
            created,
            expires,
            cancel,
        },
    );

    let app_bg = app.clone();
    let attempt_bg = attempt_id.clone();
    let integration_bg = integration.clone();
    tokio::spawn(async move {
        let mut child_cmd = tokio::process::Command::new(&command[0]);
        child_cmd
            .args(&command[1..])
            .current_dir(&app_bg.directory)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        let mut child = match child_cmd.spawn() {
            Ok(child) => child,
            Err(error) => {
                if let Some(entry) =
                    app_bg.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(&attempt_bg)
                    && entry.status == "pending"
                {
                    entry.status = "failed".to_string();
                    entry.message = Some(error.to_string());
                }
                return;
            }
        };
        let mut stdout_pipe = child.stdout.take();
        let mut stderr_pipe = child.stderr.take();
        let stdout_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(pipe) = stdout_pipe.as_mut() {
                let _ = pipe.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        });
        let stderr_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(pipe) = stderr_pipe.as_mut() {
                let _ = pipe.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        });
        let wait_result = tokio::select! {
            status = child.wait() => Some(status),
            _ = cancel_rx.changed() => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                None
            }
            _ = tokio::time::sleep(std::time::Duration::from_secs(600)) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                if let Some(entry) = app_bg.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(&attempt_bg)
                    && entry.status == "pending" {
                        entry.status = "expired".to_string();
                    }
                None
            }
        };
        let Some(status_result) = wait_result else {
            stdout_task.abort();
            stderr_task.abort();
            return;
        };
        let stdout = stdout_task.await.unwrap_or_default();
        let stderr = stderr_task.await.unwrap_or_default();
        match status_result {
            Ok(exit) if exit.success() => {
                let token = stdout.trim();
                if token.is_empty() {
                    if let Some(entry) =
                        app_bg.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(&attempt_bg)
                        && entry.status == "pending"
                    {
                        entry.status = "failed".to_string();
                        entry.message = Some("Authentication command returned no credential".to_string());
                    }
                    return;
                }
                let still_pending = app_bg
                    .command_attempts
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .get(&attempt_bg)
                    .is_some_and(|entry| entry.status == "pending");
                if !still_pending {
                    return;
                }
                let cred_label = label.unwrap_or_else(|| format!("{integration_bg} command"));
                if mutate_credentials(&app_bg, |credentials| {
                    for entry in credentials.iter_mut() {
                        if entry["integrationID"] == json!(integration_bg) {
                            entry["active"] = json!(false);
                        }
                    }
                    credentials.push(json!({
                        "id": opencode_core::session::id("crd"),
                        "integrationID": integration_bg,
                        "label": cred_label,
                        "active": true,
                        "value": { "type": "key", "key": token },
                    }));
                    Some(())
                })
                .is_err()
                {
                    if let Some(entry) =
                        app_bg.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(&attempt_bg)
                        && entry.status == "pending"
                    {
                        entry.status = "failed".to_string();
                        entry.message = Some("credential persistence failed".to_string());
                    }
                    return;
                }
                if let Some(entry) =
                    app_bg.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(&attempt_bg)
                    && entry.status == "pending"
                {
                    entry.status = "complete".to_string();
                    entry.message = None;
                }
            }
            Ok(exit) => {
                let code = exit.code().unwrap_or(1);
                let message = if stderr.trim().is_empty() {
                    format!("Authentication command exited {code}")
                } else {
                    stderr.trim().to_string()
                };
                if let Some(entry) =
                    app_bg.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(&attempt_bg)
                    && entry.status == "pending"
                {
                    entry.status = "failed".to_string();
                    entry.message = Some(message);
                }
            }
            Err(error) => {
                if let Some(entry) =
                    app_bg.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(&attempt_bg)
                    && entry.status == "pending"
                {
                    entry.status = "failed".to_string();
                    entry.message = Some(error.to_string());
                }
            }
        }
    });

    Json(json!({
        "location": { "directory": app.directory },
        "data": {
            "attemptID": attempt_id,
            "time": { "created": created, "expires": expires },
        },
    }))
    .into_response()
}

/// `GET /api/integration/{id}/connect/command/{attempt}`: current status of a command auth attempt.
async fn integration_command_status(
    State(app): State<Shared>,
    Path((integration, attempt_id)): Path<(String, String)>,
) -> Response {
    let mut attempts = app.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(attempt) = attempts.get_mut(&attempt_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "_tag": "IntegrationAttemptNotFoundError", "integrationID": integration, "attemptID": attempt_id, "message": format!("Command attempt not found: {attempt_id}") })),
        )
            .into_response();
    };
    if attempt.integration != integration {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "_tag": "IntegrationAttemptNotFoundError", "integrationID": integration, "attemptID": attempt_id, "message": format!("Command attempt not found: {attempt_id}") })),
        )
            .into_response();
    }
    if attempt.status == "pending" && now() > attempt.expires {
        attempt.status = "expired".to_string();
        let _ = attempt.cancel.send(true);
    }
    let time = json!({ "created": attempt.created, "expires": attempt.expires });
    let data = match attempt.status.as_str() {
        "complete" => json!({ "status": "complete", "time": time }),
        "expired" => json!({ "status": "expired", "time": time }),
        "failed" => json!({
            "status": "failed",
            "message": attempt.message.clone().unwrap_or_else(|| "Authentication failed".to_string()),
            "time": time,
        }),
        _ => {
            let mut pending = json!({ "status": "pending", "time": time });
            if let Some(message) = &attempt.message {
                pending["message"] = json!(message);
            }
            pending
        }
    };
    Json(json!({ "location": { "directory": app.directory }, "data": data })).into_response()
}

/// `DELETE /api/integration/{id}/connect/command/{attempt}`: cancels a pending command auth attempt.
async fn integration_command_cancel(
    State(app): State<Shared>,
    Path((integration, attempt_id)): Path<(String, String)>,
) -> StatusCode {
    let mut attempts = app.command_attempts.lock().unwrap_or_else(|poison| poison.into_inner());
    if let Some(attempt) = attempts.get(&attempt_id)
        && attempt.integration == integration
        && attempt.status == "pending"
    {
        let _ = attempt.cancel.send(true);
        attempts.remove(&attempt_id);
    }
    StatusCode::NO_CONTENT
}

/// The calendar date of an epoch-millisecond instant, as `YYYY-MM-DD`.
fn date_of(ms: f64) -> String {
    let days = (ms / 86_400_000.0).floor() as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

/// `SessionStatsInfo`: what the stored sessions did in a range.
async fn session_stats(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let now = now();
    let from = query.get("from").and_then(|value| value.parse::<f64>().ok()).unwrap_or(now - 7.0 * 86_400_000.0);
    let to = query.get("to").and_then(|value| value.parse::<f64>().ok()).unwrap_or(now);
    let mut sessions = 0i64;
    let mut subagents = 0i64;
    let mut prompts = 0i64;
    let mut steps = 0i64;
    let mut activity: std::collections::BTreeMap<String, i64> = std::collections::BTreeMap::new();
    let mut models: std::collections::BTreeMap<String, Value> = std::collections::BTreeMap::new();

    for session in app.store.list().await {
        let created = session["time"]["created"].as_f64().unwrap_or_default();
        if created < from || created > to {
            continue;
        }
        sessions += 1;
        if session.get("parentID").is_some_and(Value::is_string) {
            subagents += 1;
        }
        let Some(id) = session["id"].as_str() else { continue };
        for message in app.store.messages(id).await {
            match message["type"].as_str() {
                Some("user") => prompts += 1,
                Some("assistant") => {
                    steps += 1;
                    let created = message["time"]["created"].as_f64().unwrap_or_default();
                    *activity.entry(date_of(created)).or_default() += 1;
                    if let Some(model) = message.get("model").filter(|model| model.is_object()) {
                        let provider = model["providerID"].as_str().unwrap_or_default();
                        let model_id = model["id"].as_str().unwrap_or_default();
                        let entry = models.entry(format!("{provider}:{model_id}")).or_insert_with(|| {
                            json!({
                                "model": { "id": model_id, "providerID": provider },
                                "steps": 0,
                                "tokens": { "input": 0.0, "output": 0.0, "reasoning": 0.0,
                                            "cache": { "read": 0.0, "write": 0.0 } },
                                "cost": 0.0,
                            })
                        });
                        entry["steps"] = json!(entry["steps"].as_i64().unwrap_or(0) + 1);
                    }
                }
                _ => {}
            }
        }
    }

    let active_days = activity.len() as i64;
    let mut streak = 0i64;
    let mut run = 0i64;
    let mut previous: Option<String> = None;
    for date in activity.keys() {
        run = match &previous {
            Some(previous) if consecutive(previous, date) => run + 1,
            _ => 1,
        };
        streak = streak.max(run);
        previous = Some(date.clone());
    }
    let activity: Vec<Value> = activity.iter().map(|(date, steps)| json!({ "date": date, "steps": steps })).collect();
    let models: Vec<Value> = models.into_values().collect();

    Json(json!({
        "data": {
            "range": { "from": from, "to": to },
            "sessions": sessions,
            "subagents": subagents,
            "prompts": prompts,
            "steps": steps,
            "tokens": { "input": 0.0, "output": 0.0, "reasoning": 0.0, "cache": { "read": 0.0, "write": 0.0 } },
            "cost": 0.0,
            "tools": { "mode": "summary", "totals": { "calls": 0, "succeeded": 0, "failed": 0, "unfinished": 0 } },
            "activeDays": active_days,
            "streak": streak,
            "activity": activity,
            "models": models,
        },
    }))
}

/// Whether `date` is the day after `previous` (both `YYYY-MM-DD`).
fn consecutive(previous: &str, date: &str) -> bool {
    let parse = |value: &str| {
        let mut parts = value.split('-');
        let year: i32 = parts.next()?.parse().ok()?;
        let month: u32 = parts.next()?.parse().ok()?;
        let day: u32 = parts.next()?.parse().ok()?;
        Some((year, month, day))
    };
    let (Some((year, month, day)), Some((next_year, next_month, next_day))) = (parse(previous), parse(date)) else {
        return false;
    };
    let days = |y: i32, m: u32, d: u32| {
        let y = if m <= 2 { y - 1 } else { y };
        let era = if y >= 0 { y } else { y - 399 } / 400;
        let yoe = y - era * 400;
        let mp = m as i32 + if m > 2 { -3 } else { 9 };
        let doy = (153 * mp + 2) / 5 + i32::try_from(d).unwrap_or(0) - 1;
        era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy
    };
    days(next_year, next_month, next_day) - days(year, month, day) == 1
}

/// `GET /api/experimental/session/{id}/export`: the session and its whole transcript.
async fn session_export(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    let Some(info) = app.store.get(&id).await else { return not_found("session") };
    let messages = app.store.messages(&id).await;
    Json(json!({ "data": { "info": info, "messages": messages } })).into_response()
}

/// `POST /api/experimental/session/import`: recreates a session from an export.
async fn session_import(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(info) = input.get("info").filter(|info| info.is_object()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "info is required" }))).into_response();
    };
    let Some(id) = info["id"].as_str() else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "info.id is required" }))).into_response();
    };
    let directory = info["location"]["directory"].as_str().unwrap_or(&app.directory).to_string();
    let mut session = Session::new(directory);
    session.id = id.to_string();
    session.title = info["title"].as_str().map(str::to_string);
    session.parent_id = info["parentID"].as_str().map(str::to_string);
    session.agent = info["agent"].as_str().map(str::to_string);
    session.model = info.get("model").filter(|model| model.is_object()).cloned();
    if let Some(created) = info["time"]["created"].as_f64() {
        session.created = created;
    }
    if let Some(updated) = info["time"]["updated"].as_f64() {
        session.updated = updated;
    }
    if let Err(error) = app.store.create(session).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error.to_string() }))).into_response();
    }
    if let Some(messages) = input.get("messages").and_then(Value::as_array) {
        for message in messages {
            let (Some(message_id), true) = (message["id"].as_str(), message.get("type").is_some()) else { continue };
            let _ = app.store.append_raw(id, message_id, message).await;
        }
    }
    match app.store.get(id).await {
        Some(stored) => Json(json!({ "data": stored })).into_response(),
        None => not_found("session"),
    }
}

/// `POST /api/experimental/session/{id}/wait`: waits until the session has no running turn (up to a minute).
async fn session_wait(State(app): State<Shared>, Path(id): Path<String>) -> StatusCode {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while tokio::time::Instant::now() < deadline {
        let running = app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&id);
        if !running {
            return StatusCode::NO_CONTENT;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    StatusCode::NO_CONTENT
}

/// `ExperimentalSessionInstructionsEntryListOutput`: the session's instruction entries.
async fn instructions_list(State(app): State<Shared>, Path(session): Path<String>) -> Json<Value> {
    let mut entries: Vec<Value> = app
        .instructions
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(&session)
        .map(|entries| entries.iter().map(|(key, value)| json!({ "key": key, "value": value })).collect())
        .unwrap_or_default();
    entries.sort_by(|left, right| left["key"].as_str().cmp(&right["key"].as_str()));
    Json(json!({ "data": entries }))
}

/// `PUT .../instructions/entries/{key}`: sets one instruction value.
async fn instructions_put(
    State(app): State<Shared>,
    Path((session, key)): Path<(String, String)>,
    body: Option<Json<Value>>,
) -> StatusCode {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let value = input.get("value").cloned().unwrap_or(Value::Null);
    app.instructions.lock().unwrap_or_else(|poison| poison.into_inner()).entry(session).or_default().insert(key, value);
    StatusCode::NO_CONTENT
}

/// `DELETE .../instructions/entries/{key}`.
async fn instructions_remove(State(app): State<Shared>, Path((session, key)): Path<(String, String)>) -> StatusCode {
    app.instructions
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get_mut(&session)
        .map(|entries| entries.remove(&key));
    StatusCode::NO_CONTENT
}

/// `POST /api/experimental/session/{id}/skill`: attaches a skill's text to the session.
async fn session_skill(State(app): State<Shared>, Path(session): Path<String>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(id) = input.get("id").and_then(Value::as_str) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "id is required" }))).into_response();
    };
    let skills = discover_skills(&app);
    let Some(skill) = skills.iter().find(|skill| skill["id"] == json!(id)) else {
        return not_found("skill");
    };
    let name = skill["name"].as_str().unwrap_or(id).to_string();
    let text = skill["content"].as_str().unwrap_or_default().to_string();
    let _ = app.bus.send(opencode_core::event::session_skill_activated(&app.sequencer, &session, id, &name, &text));
    let message = opencode_core::message::Message::synthetic(
        opencode_core::session::id("msg"),
        format!("Skill {name}:\n{text}"),
        None,
        None,
    );
    let _ = app.store.append(&session, message).await;
    StatusCode::NO_CONTENT.into_response()
}

/// `GET /api/experimental/session/{id}/log`: the session's event log as server-sent events. Without `follow` the
/// stream carries only the sync marker; with it, the session's future events follow.
async fn session_log(
    State(app): State<Shared>,
    Path(session): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures_util::StreamExt;
    use futures_util::stream;

    let follow = query.get("follow").map(String::as_str) == Some("true");
    let synced = json!({ "type": "log.synced", "aggregateID": session, "seq": 0 }).to_string();
    let first = stream::once(async move { Ok::<_, std::convert::Infallible>(Event::default().data(synced)) });
    if !follow {
        return Sse::new(first).into_response();
    }
    let bus = app.bus.subscribe();
    let target = session.clone();
    let rest = stream::unfold(bus, move |mut bus| {
        let target = target.clone();
        async move {
            loop {
                match bus.recv().await {
                    Ok(value) => {
                        let mine = value["durable"]["aggregateID"] == json!(target)
                            || value["data"]["sessionID"] == json!(target);
                        if mine {
                            return Some((
                                Ok::<_, std::convert::Infallible>(Event::default().data(value.to_string())),
                                bus,
                            ));
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => return None,
                }
            }
        }
    });
    Sse::new(first.chain(rest))
        .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(2)).text("heartbeat"))
        .into_response()
}

/// Delivers a compaction at the front of `session`'s inbox before the turn records its idle row, so the transcript
/// order matches TypeScript: compaction, then idle. Returns whether one was delivered.
pub(crate) async fn deliver_front_compaction(app: &Shared, session: &str) -> bool {
    let item = {
        let mut inbox = app.inbox.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(queue) = inbox.get_mut(session) else { return false };
        if queue.first().map(|item| item["type"] == json!("compaction")) != Some(true) {
            return false;
        }
        let item = queue.remove(0);
        if queue.is_empty() {
            inbox.remove(session);
        }
        item
    };
    let session_model = app.store.get(session).await.and_then(|row| row.get("model").cloned());
    let Some((provider, model)) = pick_model(app, &Value::Null, session_model.as_ref()) else { return false };
    let inbox_id = item["id"].as_str().unwrap_or_default().to_string();
    let message = opencode_core::message::Message::compaction(inbox_id.clone(), "manual");
    let _ = app.store.append(session, message).await;
    let _ = app.bus.send(opencode_core::event::inbox_delivered(&app.sequencer, session, &inbox_id));
    tokio::spawn(compact(app.clone(), session.to_string(), inbox_id, provider, model));
    true
}

/// Pops the first queued prompt of `session` and starts its turn. Called when a turn ends and by `background`.
pub(crate) async fn drain_inbox(app: Shared, session: String) {
    let item = {
        let mut inbox = app.inbox.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(queue) = inbox.get_mut(&session) else { return };
        let item = if queue.is_empty() { None } else { Some(queue.remove(0)) };
        if queue.is_empty() {
            inbox.remove(&session);
        }
        item
    };
    let Some(item) = item else { return };
    if item["type"] == json!("compaction") {
        let session_model = app.store.get(&session).await.and_then(|row| row.get("model").cloned());
        let Some((provider, model)) = pick_model(&app, &Value::Null, session_model.as_ref()) else { return };
        let inbox_id = item["id"].as_str().unwrap_or_default().to_string();
        let message = opencode_core::message::Message::compaction(inbox_id.clone(), "manual");
        let _ = app.store.append(&session, message).await;
        let _ = app.bus.send(opencode_core::event::inbox_delivered(&app.sequencer, &session, &inbox_id));
        tokio::spawn(compact(app.clone(), session, inbox_id, provider, model));
        return;
    }
    let session_model = app.store.get(&session).await.and_then(|row| row.get("model").cloned());
    let Some((provider, model)) = pick_model(&app, &Value::Null, session_model.as_ref()) else { return };
    let inbox_id = item["id"].as_str().unwrap_or_default().to_string();
    let text = item["payload"]["text"].as_str().unwrap_or_default().to_string();
    let created = item["time"]["created"].as_f64().unwrap_or_else(now);
    let user = opencode_core::message::Message::User { id: inbox_id.clone(), created, text };
    let _ = app.store.append(&session, user).await;
    let assistant = opencode_core::message::Message::assistant(json!({ "id": model.id, "providerID": provider.id }));
    let assistant_id = assistant.id().to_string();
    let _ = app.store.append(&session, assistant).await;
    let (cancel, receiver) = tokio::sync::watch::channel(false);
    app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).insert(session.clone(), cancel);
    let _ = app.bus.send(opencode_core::event::inbox_delivered(&app.sequencer, &session, &inbox_id));
    tokio::spawn(crate::start_turn(app.clone(), session, provider, model, receiver, assistant_id));
}

/// `DELETE /api/session/{id}/inbox/{inboxID}`: withdraws a queued prompt.
async fn inbox_cancel(State(app): State<Shared>, Path((id, inbox_id)): Path<(String, String)>) -> StatusCode {
    let mut inbox = app.inbox.lock().unwrap_or_else(|poison| poison.into_inner());
    let (changed, empty) = {
        let Some(queue) = inbox.get_mut(&id) else { return StatusCode::NOT_FOUND };
        let before = queue.len();
        queue.retain(|item| item["id"] != json!(inbox_id));
        (queue.len() != before, queue.is_empty())
    };
    if empty {
        inbox.remove(&id);
    }
    if !changed {
        return StatusCode::NOT_FOUND;
    }
    drop(inbox);
    let _ = app.bus.send(opencode_core::event::inbox_cancelled(&app.sequencer, &id, &inbox_id));
    StatusCode::NO_CONTENT
}

/// `PATCH /api/session/{id}/inbox/{inboxID}`: changes a queued prompt's delivery.
async fn inbox_update(
    State(app): State<Shared>,
    Path((id, inbox_id)): Path<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(delivery) = input.get("delivery").and_then(Value::as_str) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "delivery is required" }))).into_response();
    };
    let mut inbox = app.inbox.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(queue) = inbox.get_mut(&id) else { return not_found("inbox item") };
    let Some(item) = queue.iter_mut().find(|item| item["id"] == json!(inbox_id)) else {
        return not_found("inbox item");
    };
    item["delivery"] = json!(delivery);
    drop(inbox);
    let _ = app.bus.send(opencode_core::event::inbox_delivery_changed(&app.sequencer, &id, &inbox_id, delivery));
    StatusCode::NO_CONTENT.into_response()
}

/// `POST /api/session/{id}/background`: starts queued work when no turn is running.
async fn session_background(State(app): State<Shared>, Path(id): Path<String>) -> StatusCode {
    if app.store.get(&id).await.is_none() {
        return StatusCode::NOT_FOUND;
    }
    let running = app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).contains_key(&id);
    if !running {
        drain_inbox(app, id).await;
    }
    StatusCode::NO_CONTENT
}

/// Starts a turn as a boxed, `Send` future: `turn::run` and `drain_inbox` would otherwise form an opaque-type cycle
/// through each other.
pub(crate) fn start_turn(
    app: Shared,
    session: String,
    provider: opencode_core::Provider,
    model: opencode_core::config::Model,
    receiver: tokio::sync::watch::Receiver<bool>,
    assistant: String,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(crate::turn::run(app, session, provider, model, receiver, assistant))
}

/// `ExperimentalUsageLimitsOutput`: no usage service is configured, so the limits are unknown.
async fn usage_limits(State(app): State<Shared>) -> Json<Value> {
    Json(json!({ "location": { "directory": app.directory }, "data": Value::Null }))
}

/// `ExperimentalFlagGetOutput`: this server has no feature flags; the map is empty.
async fn flag_get(State(app): State<Shared>) -> Json<Value> {
    Json(json!({
        "location": { "directory": app.directory },
        "data": { "full_codemode": flag_enabled(&app, "full_codemode") },
    }))
}

/// `PATCH /api/experimental/config`: stores the shell new terminals and shell commands default to.
async fn config_update(State(app): State<Shared>, body: Option<Json<Value>>) -> StatusCode {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    if let Some(shell) = input.get("shell").and_then(Value::as_str) {
        *app.shell_override.lock().unwrap_or_else(|poison| poison.into_inner()) = Some(shell.to_string());
    }
    StatusCode::NO_CONTENT
}

/// The shell a terminal or shell command starts with: the client's choice, else `$SHELL`.
fn default_shell(app: &App) -> String {
    app.shell_override
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone()
        .or_else(|| std::env::var("SHELL").ok())
        .unwrap_or_else(|| "/bin/sh".to_string())
}

/// `ExperimentalArtifactsProvidersOutput`: this server's static local artifact provider.
async fn artifacts_providers(State(app): State<Shared>) -> Json<Value> {
    Json(json!({
        "location": { "directory": app.directory },
        "data": [{
            "id": "local",
            "name": "Local",
            "capabilities": ["static"],
            "default": true,
        }],
    }))
}

/// The `ArtifactInfo` of a stored artifact document.
fn artifact_info(doc: &Value) -> Value {
    doc["info"].clone()
}

/// `ExperimentalArtifactsListOutput`: stored artifacts, filtered by session or provider.
async fn artifacts_list(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let session = query.get("sessionID");
    let provider = query.get("provider");
    let data: Vec<Value> = app
        .artifacts
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .values()
        .filter(|doc| session.is_none_or(|session| doc["info"]["sessionID"] == json!(session)))
        .filter(|doc| provider.is_none_or(|provider| doc["info"]["provider"] == json!(provider)))
        .map(artifact_info)
        .collect();
    Json(json!({ "location": { "directory": app.directory }, "data": data }))
}

/// `POST /api/experimental/artifacts`: stores the files and answers with the `ArtifactInfo`.
async fn artifacts_create(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(title) = input.get("title").and_then(Value::as_str).filter(|title| !title.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "title is required" }))).into_response();
    };
    let Some(files) = input.get("files").filter(|files| files.is_object()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "files are required" }))).into_response();
    };
    let id = opencode_core::session::id("art");
    let entry = input.get("entry").and_then(Value::as_str).unwrap_or("index.html").to_string();
    let provider = input.get("provider").and_then(Value::as_str).unwrap_or("local").to_string();
    let created = now();
    let mut info = json!({
        "id": id,
        "provider": provider,
        "title": title,
        "entry": entry,
        "url": format!("/api/experimental/artifacts/{id}/view/{entry}"),
        "time": { "created": created, "updated": created },
    });
    if let Some(session) = input.get("sessionID").and_then(Value::as_str) {
        info["sessionID"] = json!(session);
    }
    app.artifacts
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(id, json!({ "info": info, "files": files }));
    Json(json!({ "location": { "directory": app.directory }, "data": info })).into_response()
}

/// `ExperimentalArtifactsGetOutput`: the info and all files.
async fn artifacts_get(State(app): State<Shared>, Path(artifact): Path<String>) -> Response {
    let doc = app.artifacts.lock().unwrap_or_else(|poison| poison.into_inner()).get(&artifact).cloned();
    match doc {
        Some(doc) => Json(json!({ "location": { "directory": app.directory }, "data": doc })).into_response(),
        None => not_found("artifact"),
    }
}

/// `PATCH /api/experimental/artifacts/{id}`: replaces the title, files, entry or session.
async fn artifacts_update(
    State(app): State<Shared>,
    Path(artifact): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let mut artifacts = app.artifacts.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(doc) = artifacts.get_mut(&artifact) else { return not_found("artifact") };
    for key in ["title", "entry"] {
        if let Some(value) = input.get(key).and_then(Value::as_str) {
            doc["info"][key] = json!(value);
        }
    }
    if let Some(session) = input.get("sessionID") {
        doc["info"]["sessionID"] = session.clone();
    }
    if let Some(files) = input.get("files").filter(|files| files.is_object()) {
        doc["files"] = files.clone();
    }
    doc["info"]["time"]["updated"] = json!(now());
    Json(json!({ "location": { "directory": app.directory }, "data": artifact_info(doc) })).into_response()
}

/// `DELETE /api/experimental/artifacts/{id}`.
async fn artifacts_delete(State(app): State<Shared>, Path(artifact): Path<String>) -> StatusCode {
    let removed = app.artifacts.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&artifact);
    if removed.is_some() { StatusCode::NO_CONTENT } else { StatusCode::NOT_FOUND }
}

/// `GET /api/experimental/artifacts/{id}/view/{path}`: one file of the artifact, raw.
async fn artifacts_view(State(app): State<Shared>, Path((artifact, path)): Path<(String, String)>) -> Response {
    let doc = app.artifacts.lock().unwrap_or_else(|poison| poison.into_inner()).get(&artifact).cloned();
    let Some(doc) = doc else { return not_found("artifact") };
    let key = path.trim_start_matches('/');
    let Some(content) = doc["files"].get(key).and_then(Value::as_str) else {
        return not_found("artifact file");
    };
    let mime = match key.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("json") => "application/json",
        Some("svg") => "image/svg+xml",
        _ => "text/plain; charset=utf-8",
    };
    ([(axum::http::header::CONTENT_TYPE, mime)], content.as_bytes().to_vec()).into_response()
}

/// The model a generate request names, else the configured default.
fn generate_model(app: &App, input: &Value) -> Option<(opencode_core::Provider, opencode_core::config::Model)> {
    if let Some(model) = input.get("model").filter(|model| model.is_object()) {
        let config = app.config();
        return resolve_model_ref(&config, model);
    }
    app.config().default_model().map(|(provider, model)| (provider.clone(), model.clone()))
}

/// Runs one text generation through the configured model.
async fn stream_text(
    app: &App,
    provider: &opencode_core::Provider,
    model: &opencode_core::config::Model,
    messages: Vec<Value>,
) -> Result<opencode_core::provider::Streamed, String> {
    let (_cancel, mut receiver) = tokio::sync::watch::channel(false);
    opencode_core::provider::stream(&app.http, provider, model, &messages, None, &mut receiver, |_| {})
        .await
        .map_err(|error| error.to_string())
}

/// `ExperimentalGenerateTextOutput`: one completion from the configured model.
async fn generate_text(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(prompt) = input.get("prompt").and_then(Value::as_str).filter(|prompt| !prompt.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "prompt is required" }))).into_response();
    };
    let Some((provider, model)) = generate_model(&app, &input) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "no model configured" }))).into_response();
    };
    let messages = vec![json!({ "role": "user", "content": prompt })];
    match stream_text(&app, &provider, &model, messages).await {
        Ok(streamed) => Json(json!({ "data": { "text": streamed.text } })).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
    }
}

async fn generate_image(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let invalid = |field: &str, message: &str| {
        (StatusCode::BAD_REQUEST, Json(json!({ "_tag": "InvalidRequestError", "field": field, "message": message })))
            .into_response()
    };
    if !input.get("prompt").is_some_and(Value::is_string) {
        return invalid("prompt", "prompt must be a string");
    }
    let Some(reference) = input.get("model").filter(|model| model.is_object()) else {
        return invalid("model", "An image model reference is required");
    };
    let Some(provider_id) = reference.get("providerID").and_then(Value::as_str) else {
        return invalid("model.providerID", "providerID is required");
    };
    let Some(model_id) = reference.get("id").and_then(Value::as_str) else {
        return invalid("model.id", "model id is required");
    };
    let Some((mut provider, model)) = generate_model(&app, &input) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({
                "_tag": "ModelNotFoundError", "providerID": provider_id, "modelID": model_id,
                "message": format!("Model not found: {provider_id}/{model_id}")
            })),
        )
            .into_response();
    };
    if let Some(variant) = reference.get("variant")
        && (!variant.is_string() || (variant.as_str() != Some("default") && model.variant.is_none()))
    {
        return invalid("model.variant", "The selected model variant is unavailable");
    }
    let active_key = {
        let credentials = app.credentials.lock().unwrap_or_else(|poison| poison.into_inner());
        credentials
            .iter()
            .find(|entry| entry["integrationID"] == json!(provider.id) && entry["active"] == json!(true))
            .and_then(|entry| entry["value"]["key"].as_str())
            .map(str::to_string)
    };
    if let Some(key) = active_key {
        provider.api_key = Some(key);
    }
    match opencode_core::media::image(&app.http, &provider, &model, &input).await {
        Ok(data) => Json(json!({ "data": data })).into_response(),
        Err(opencode_core::media::Error::Invalid { message, field }) => match field {
            Some(field) => invalid(field, &message),
            None => (StatusCode::BAD_REQUEST, Json(json!({ "_tag": "InvalidRequestError", "message": message }))).into_response(),
        },
        Err(opencode_core::media::Error::Unsupported(message)) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "_tag": "UnsupportedModelError", "providerID": provider.id, "modelID": model.id, "capability": "image", "message": message })),
        ).into_response(),
        Err(opencode_core::media::Error::Provider { message, reason, status, retry_after_ms }) => {
            let mut error = json!({ "_tag": "ProviderRequestError", "providerID": provider.id, "reason": reason, "message": message });
            if let Some(status) = status { error["status"] = json!(status); }
            if let Some(retry_after_ms) = retry_after_ms { error["retryAfterMs"] = json!(retry_after_ms); }
            (StatusCode::BAD_GATEWAY, Json(error)).into_response()
        }
    }
}

/// Stores `body` as a blob under its hash and returns its `BlobInfo`; shared by uploads and generated videos.
async fn write_blob_bytes(
    app: &App,
    name: &str,
    session: Option<&str>,
    mime: &str,
    body: &[u8],
) -> Result<Value, String> {
    tokio::fs::create_dir_all(&app.blob_dir).await.map_err(|error| error.to_string())?;
    let id = blob_id(body);
    let content = app.blob_dir.join(&id);
    if !content.exists() {
        tokio::fs::write(&content, body).await.map_err(|error| error.to_string())?;
    }
    let meta_path = app.blob_dir.join(format!("{id}.json"));
    let existing =
        tokio::fs::read(&meta_path).await.ok().and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
    let created = existing.as_ref().and_then(|meta| meta["created"].as_f64()).unwrap_or_else(now);
    let meta = json!({
        "id": id,
        "sessionID": session,
        "name": name,
        "mime": mime,
        "bytes": body.len() as f64,
        "created": created,
        "updated": now(),
        "metadata": existing.as_ref().and_then(|meta| meta.get("metadata").cloned()).unwrap_or(Value::Null),
    });
    tokio::fs::write(&meta_path, meta.to_string()).await.map_err(|error| error.to_string())?;
    Ok(blob_info(&meta))
}

/// `POST /api/experimental/generate/video`: submits an xAI video job and returns its id.
async fn generate_video(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let invalid = |field: &str, message: &str| {
        (StatusCode::BAD_REQUEST, Json(json!({ "_tag": "InvalidRequestError", "field": field, "message": message })))
            .into_response()
    };
    if !input.get("prompt").is_some_and(Value::is_string) {
        return invalid("prompt", "prompt must be a string");
    }
    let Some(reference) = input.get("model").filter(|model| model.is_object()) else {
        return invalid("model", "A video model reference is required");
    };
    let Some(provider_id) = reference.get("providerID").and_then(Value::as_str) else {
        return invalid("model.providerID", "providerID is required");
    };
    let Some(model_id) = reference.get("id").and_then(Value::as_str) else {
        return invalid("model.id", "model id is required");
    };
    let Some((mut provider, model)) = generate_model(&app, &input) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({
                "_tag": "ModelNotFoundError", "providerID": provider_id, "modelID": model_id,
                "message": format!("Model not found: {provider_id}/{model_id}")
            })),
        )
            .into_response();
    };
    if model.model_type != "video" {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({
                "_tag": "UnsupportedModelError", "providerID": provider.id, "modelID": model.id, "capability": "video",
                "message": format!("{}/{} is a {} model, not a video model", provider.id, model.id, model.model_type)
            })),
        )
            .into_response();
    }
    let Some(protocol) = opencode_core::video::protocol(&provider, &model) else {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({
                "_tag": "UnsupportedModelError", "providerID": provider.id, "modelID": model.id, "capability": "video",
                "message": "This provider's video protocol is not implemented"
            })),
        )
            .into_response();
    };
    let active_key = {
        let credentials = app.credentials.lock().unwrap_or_else(|poison| poison.into_inner());
        credentials
            .iter()
            .find(|entry| entry["integrationID"] == json!(provider.id) && entry["active"] == json!(true))
            .and_then(|entry| entry["value"]["key"].as_str())
            .map(str::to_string)
    };
    if let Some(key) = active_key {
        provider.api_key = Some(key);
    }
    if input.get("duration").and_then(Value::as_f64).is_some_and(|duration| duration <= 0.0 || duration > 60.0) {
        return invalid("duration", "duration must be between 1 and 60 seconds");
    }
    let request_body = match opencode_core::video::body(protocol, &model, &input) {
        Ok(body) => body,
        Err(message) => return invalid("video", &message),
    };
    let (submit_path, _) = opencode_core::video::paths(protocol);
    let url = format!("{}/{}", provider.base_url.trim_end_matches('/'), submit_path.trim_start_matches('/'));
    let mut request = app.http.post(url).timeout(std::time::Duration::from_secs(60)).json(&request_body);
    if let Some(key) = &provider.api_key {
        request = authorize(request, protocol, key);
    }
    for (name, value) in &model.headers {
        request = request.header(name, value);
    }
    if let Some(variant) = &model.variant {
        for (name, value) in &variant.headers {
            request = request.header(name, value);
        }
    }
    let response = match opencode_api::transport::fetch(request).await {
        Ok(response) => response,
        Err(_) => return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider.id, "reason": "provider", "message": "Video provider request failed" }))).into_response(),
    };
    if !response.status().is_success() {
        let status = response.status().as_u16();
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "_tag": "ProviderRequestError", "providerID": provider.id, "reason": "provider",
                "message": format!("Video provider returned HTTP {status}"), "status": status
            })),
        )
            .into_response();
    }
    let started: Value = match response.json().await {
        Ok(value) => value,
        Err(_) => return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider.id, "reason": "provider", "message": "Video provider returned invalid JSON" }))).into_response(),
    };
    let token =
        match opencode_core::video::token(protocol, &started) {
            Ok(token) => token,
            Err(message) => return (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "_tag": "ProviderRequestError", "providerID": provider.id, "reason": "provider", "message": message
                })),
            )
                .into_response(),
        };
    let id = video_id();
    let job = json!({
        "id": id,
        "protocol": protocol.name(),
        "providerID": provider.id,
        "baseURL": provider.base_url,
        "apiKey": provider.api_key,
        "headers": model.headers.iter().chain(model.variant.iter().flat_map(|variant| variant.headers.iter())).map(|(name, value)| json!([name, value])).collect::<Vec<_>>(),
        "token": token,
        "created": now(),
    });
    app.video_jobs.lock().unwrap_or_else(|poison| poison.into_inner()).insert(id.clone(), job);
    Json(json!({ "data": { "id": id, "status": "running" } })).into_response()
}

/// A `Generate.VideoID`: `video_` + 12 hex + 14 alphanumeric characters.
fn video_id() -> String {
    let raw = opencode_core::session::id("video");
    let hex = raw.split_once('_').map(|(_, hex)| hex).unwrap_or(&raw);
    let hex = format!("{hex:0>26}");
    format!("video_{}{}", &hex[..12], &hex[12..26])
}

/// `GET /api/experimental/generate/video/{id}`: polls the provider and materializes a finished video as a blob.
async fn generate_video_get(State(app): State<Shared>, Path(id): Path<String>) -> Response {
    let Some(job) = app.video_jobs.lock().unwrap_or_else(|poison| poison.into_inner()).get(&id).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({
                "_tag": "VideoNotFoundError", "videoID": id, "message": format!("Video not found: {id}")
            })),
        )
            .into_response();
    };
    if let Some(completed) = job.get("completed").filter(|value| !value.is_null()) {
        return Json(json!({ "data": { "id": id, "status": "completed", "blobs": completed } })).into_response();
    }
    let base = job["baseURL"].as_str().unwrap_or_default().trim_end_matches('/').to_string();
    let token = job["token"].as_str().unwrap_or_default();
    let provider_id = job["providerID"].as_str().unwrap_or_default().to_string();
    let protocol = opencode_core::video::Protocol::parse(job["protocol"].as_str().unwrap_or("xai"))
        .unwrap_or(opencode_core::video::Protocol::Xai);
    let (_, poll_path) = opencode_core::video::paths(protocol);
    let mut request = app
        .http
        .get(format!("{base}{}", poll_path.replace("{token}", &percent_encode(token))))
        .timeout(std::time::Duration::from_secs(60));
    if let Some(key) = job["apiKey"].as_str() {
        request = authorize(request, protocol, key);
    }
    if let Some(headers) = job["headers"].as_array() {
        for pair in headers {
            if let (Some(name), Some(value)) =
                (pair.get(0).and_then(Value::as_str), pair.get(1).and_then(Value::as_str))
            {
                request = request.header(name, value);
            }
        }
    }
    let response = match opencode_api::transport::fetch(request).await {
        Ok(response) => response,
        Err(_) => return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider_id, "reason": "provider", "message": "Video status request failed" }))).into_response(),
    };
    if !response.status().is_success() {
        let status = response.status().as_u16();
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "_tag": "ProviderRequestError", "providerID": provider_id, "reason": "provider",
                "message": format!("Video provider returned HTTP {status}"), "status": status
            })),
        )
            .into_response();
    }
    let document: Value = match response.json().await {
        Ok(value) => value,
        Err(_) => return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider_id, "reason": "provider", "message": "Video provider returned invalid JSON" }))).into_response(),
    };
    let poll = match protocol {
        opencode_core::video::Protocol::MinimaxHailuo => {
            if let Some(file_id) = opencode_core::video::hailuo_file(&document) {
                let mut file_request = app
                    .http
                    .get(format!("{base}/v1/files/retrieve?file_id={}", percent_encode(&file_id)))
                    .timeout(std::time::Duration::from_secs(60));
                if let Some(key) = job["apiKey"].as_str() {
                    file_request = file_request.bearer_auth(key);
                }
                match opencode_api::transport::fetch(file_request).await {
                    Ok(response) => match response.json::<Value>().await {
                        Ok(file) => match opencode_core::video::hailuo_download(&file) {
                            Some(url) => opencode_core::video::Poll::Completed { url: Some(url), data: None },
                            None => opencode_core::video::Poll::Failed {
                                reason: "failed",
                                message: "MiniMax Hailuo returned no download_url".to_string(),
                            },
                        },
                        Err(_) => opencode_core::video::Poll::Failed {
                            reason: "failed",
                            message: "MiniMax Hailuo returned invalid JSON".to_string(),
                        },
                    },
                    Err(_) => opencode_core::video::Poll::Failed {
                        reason: "failed",
                        message: "MiniMax Hailuo file request failed".to_string(),
                    },
                }
            } else {
                opencode_core::video::decode(protocol, &document)
            }
        }
        _ => opencode_core::video::decode(protocol, &document),
    };
    match poll {
        opencode_core::video::Poll::Running => {
            Json(json!({ "data": { "id": id, "status": "running" } })).into_response()
        }
        opencode_core::video::Poll::Cancelled => Json(json!({
            "data": { "id": id, "status": "error", "error": "Video generation was cancelled", "reason": "cancelled" }
        }))
        .into_response(),
        opencode_core::video::Poll::Failed { reason, message } => Json(json!({
            "data": { "id": id, "status": "error", "error": message, "reason": reason }
        }))
        .into_response(),
        opencode_core::video::Poll::Completed { url, data } => {
            let (mime, bytes) = match (url, data) {
                (None, None) => {
                    return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider_id, "reason": "provider", "message": "Video provider returned no video" }))).into_response();
                }
                (None, Some((mime, bytes))) => (mime, bytes),
                (Some(address), _) => {
                    let Some(address) = opencode_api_types::js::parse_url(&address).ok().filter(|url| {
                        matches!(url.scheme(), "http" | "https")
                            && url.username().is_empty()
                            && url.password().is_none()
                    }) else {
                        return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider_id, "reason": "provider", "message": "Video URL must use HTTP(S)" }))).into_response();
                    };
                    let mut download = app.http.get(address).timeout(std::time::Duration::from_secs(180));
                    let needs_key = matches!(
                        protocol,
                        opencode_core::video::Protocol::OpenRouter | opencode_core::video::Protocol::GoogleInteractions
                    );
                    if let Some(key) = job["apiKey"].as_str().filter(|_| needs_key) {
                        download = authorize(download, protocol, key);
                    }
                    let response = match opencode_api::transport::fetch(download).await {
                        Ok(response) => response,
                        Err(_) => return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider_id, "reason": "provider", "message": "Video download failed" }))).into_response(),
                    };
                    let mime = response
                        .headers()
                        .get("content-type")
                        .and_then(|mime| mime.to_str().ok())
                        .filter(|mime| mime.starts_with("video/"))
                        .unwrap_or("video/mp4")
                        .to_string();
                    let bytes = match download_bytes(response, 512 * 1024 * 1024).await {
                        Ok(bytes) => bytes,
                        Err(error) => return (StatusCode::BAD_GATEWAY, Json(json!({ "_tag": "ProviderRequestError", "providerID": provider_id, "reason": "provider", "message": error }))).into_response(),
                    };
                    (mime, bytes)
                }
            };
            let blob = match write_blob_bytes(&app, "video.mp4", None, &mime, &bytes).await {
                Ok(blob) => blob,
                Err(error) => {
                    return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": error }))).into_response();
                }
            };
            complete_video(&app, &id, blob).await
        }
    }
}

/// Records a materialized video on its job and answers the completed shape.
async fn complete_video(app: &App, id: &str, blob: Value) -> Response {
    let blobs = json!([blob]);
    if let Some(job) = app.video_jobs.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(id) {
        job["completed"] = blobs.clone();
    }
    Json(json!({ "data": { "id": id, "status": "completed", "blobs": blobs } })).into_response()
}

/// Authorizes a provider request the way its protocol expects.
fn authorize(
    request: reqwest::RequestBuilder,
    protocol: opencode_core::video::Protocol,
    key: &str,
) -> reqwest::RequestBuilder {
    match protocol {
        opencode_core::video::Protocol::GoogleInteractions => request.header("x-goog-api-key", key),
        _ => request.bearer_auth(key),
    }
}

/// Percent-encodes everything outside RFC 3986's unreserved set, for tokens placed in URL paths and queries.
fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Reads a bounded response body; a declared or streamed overflow is an error.
async fn download_bytes(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, String> {
    if response.content_length().is_some_and(|length| length > limit as u64) {
        return Err("Video exceeds the size limit".to_string());
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "Failed to read video".to_string())?;
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err("Video exceeds the size limit".to_string());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// `ExperimentalGenerateDecisionsOutput`: answers the questions through the text model.
async fn generate_decisions(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(questions) = input.get("questions").and_then(Value::as_array) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "questions are required" }))).into_response();
    };
    let Some((provider, model)) = generate_model(&app, &input) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "no model configured" }))).into_response();
    };
    let payload = json!({ "input": input.get("input").cloned().unwrap_or(Value::Null), "questions": questions });
    let messages = vec![
        json!({
            "role": "system",
            "content": "You answer structured decision questions. Reply with JSON only: {\"answers\":[{\"name\":\"…\",\"type\":\"predicate\",\"probability\":0.0} | {\"type\":\"choice\",\"choice\":…,\"probabilities\":[],\"confidence\":0.5} | {\"type\":\"score\",\"score\":0.5,\"probabilities\":[],\"confidence\":0.5}]}",
        }),
        json!({ "role": "user", "content": payload.to_string() }),
    ];
    let streamed = match stream_text(&app, &provider, &model, messages).await {
        Ok(streamed) => streamed,
        Err(error) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
    };
    let text = streamed.text.trim().trim_start_matches("```json").trim_start_matches("```").trim_end_matches("```");
    let parsed: Value = serde_json::from_str(text).unwrap_or_else(|_| json!({ "answers": [] }));
    let answers = decision_answers(questions, &parsed);
    Json(json!({
        "data": {
            "answers": answers,
            "cost": 0.0,
            "tokens": { "input": streamed.input as f64, "output": streamed.output as f64 },
        },
    }))
    .into_response()
}

/// The answers for `questions`, from the model's JSON (an error answer when one is missing).
fn decision_answers(questions: &[Value], parsed: &Value) -> Vec<Value> {
    let mut answers = Vec::new();
    for question in questions {
        let name = question["name"].as_str().unwrap_or_default();
        let answer = parsed["answers"]
            .as_array()
            .and_then(|answers| answers.iter().find(|answer| answer["name"] == json!(name)));
        let Some(answer) = answer else {
            answers.push(json!({ "type": "error", "name": name, "reason": "missing" }));
            continue;
        };
        let value = match question["type"].as_str() {
            Some("predicate") => json!({
                "type": "predicate", "name": name,
                "probability": answer["probability"].as_f64().unwrap_or(0.5),
            }),
            Some("choice") => json!({
                "type": "choice", "name": name,
                "choice": answer["choice"].clone(),
                "probabilities": answer.get("probabilities").cloned().unwrap_or_else(|| json!([])),
                "confidence": answer["confidence"].as_f64().unwrap_or(0.5),
            }),
            Some("score") => json!({
                "type": "score", "name": name,
                "score": answer["score"].as_f64().unwrap_or(0.5),
                "probabilities": answer.get("probabilities").cloned().unwrap_or_else(|| json!([])),
                "confidence": answer["confidence"].as_f64().unwrap_or(0.5),
            }),
            _ => json!({ "type": "error", "name": name, "reason": "unknown" }),
        };
        answers.push(value);
    }
    answers
}

/// `ExperimentalVoiceModelsOutput`: the configured realtime models of providers with a usable credential.
async fn voice_models(State(app): State<Shared>) -> Json<Value> {
    Json(voice::models(&app).await)
}

/// `ExperimentalVoiceSessionOutput`: starts a provider voice session and returns its transport.
async fn voice_session(State(app): State<Shared>, Json(input): Json<Value>) -> Response {
    voice::session(&app, &input).await
}

/// `ExperimentalMachineListOutput`: the registered remote machines.
async fn machine_list(State(app): State<Shared>) -> Json<Value> {
    let data: Vec<Value> = app.machines.lock().unwrap_or_else(|poison| poison.into_inner()).values().cloned().collect();
    Json(json!({ "data": data }))
}

/// `POST /api/experimental/machine`: registers a machine and answers with its join invite.
async fn machine_add(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(name) = input.get("name").and_then(Value::as_str).filter(|name| !name.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name is required" }))).into_response();
    };
    let reach = input.get("reach").cloned().unwrap_or_else(|| json!([]));
    let mut machines = app.machines.lock().unwrap_or_else(|poison| poison.into_inner());
    if machines.contains_key(name) && input.get("replace").and_then(Value::as_bool) != Some(true) {
        return (StatusCode::CONFLICT, Json(json!({ "error": "machine already exists" }))).into_response();
    }
    let info = json!({ "id": name, "status": { "type": "unpaired" } });
    machines.insert(name.to_string(), info);
    drop(machines);
    Json(json!({
        "data": {
            "name": name,
            "join": format!("opencode://connect/{}", opencode_core::session::id("mch")),
            "expires": (now() as i64) + 3600,
            "reach": reach,
        },
    }))
    .into_response()
}

/// `DELETE /api/experimental/machine/{name}`.
async fn machine_remove(State(app): State<Shared>, Path(name): Path<String>) -> StatusCode {
    let removed = app.machines.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&name);
    if removed.is_some() { StatusCode::NO_CONTENT } else { StatusCode::NOT_FOUND }
}

/// `ExperimentalPushGetOutput`: settings, devices and session bells.
async fn push_get(State(app): State<Shared>) -> Json<Value> {
    let push = app.push.lock().unwrap_or_else(|poison| poison.into_inner());
    let settings = if push.settings.is_null() { json!({ "paused": false }) } else { push.settings.clone() };
    Json(json!({
        "data": {
            "settings": settings,
            "devices": push.devices.values().cloned().collect::<Vec<_>>(),
            "sessions": &push.sessions,
        },
    }))
}

/// `PUT /api/experimental/push/device/{id}`: registers or replaces a push device.
async fn push_device_register(
    State(app): State<Shared>,
    Path(device): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(name) = input.get("name").and_then(Value::as_str) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name is required" }))).into_response();
    };
    let Some(public_key) = input.get("publicKey").or_else(|| input.get("public_key")).and_then(Value::as_str) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "publicKey is required" }))).into_response();
    };
    let platform = input.get("platform").and_then(Value::as_str).unwrap_or("android");
    let expires = input
        .get("expiresAt")
        .or_else(|| input.get("expires_at"))
        .and_then(Value::as_i64)
        .unwrap_or_else(|| (now() as i64) + 86_400);
    let settings = input.get("settings").cloned().unwrap_or_else(|| json!({ "default": "all" }));
    let mut push = app.push.lock().unwrap_or_else(|poison| poison.into_inner());
    let created =
        push.devices.get(&device).and_then(|doc| doc["time"]["created"].as_i64()).unwrap_or_else(|| now() as i64);
    push.devices.insert(
        device.clone(),
        json!({
            "id": device,
            "name": name,
            "platform": platform,
            "expiresAt": expires,
            "settings": settings,
            "paused": false,
            "sessions": {},
            "time": { "created": created, "updated": now() as i64 },
        }),
    );
    Json(json!({ "data": { "publicKey": public_key } })).into_response()
}

/// `DELETE /api/experimental/push/device/{id}`.
async fn push_device_remove(State(app): State<Shared>, Path(device): Path<String>) -> StatusCode {
    let removed = app.push.lock().unwrap_or_else(|poison| poison.into_inner()).devices.remove(&device);
    if removed.is_some() { StatusCode::NO_CONTENT } else { StatusCode::NOT_FOUND }
}

/// `PATCH /api/experimental/push/device/{id}`: pauses or changes the default level.
async fn push_device_update(
    State(app): State<Shared>,
    Path(device): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let mut push = app.push.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(doc) = push.devices.get_mut(&device) else { return not_found("push device") };
    if let Some(paused) = input.get("paused").and_then(Value::as_bool) {
        doc["paused"] = json!(paused);
    }
    if let Some(settings) = input.get("settings").filter(|settings| settings.is_object()) {
        doc["settings"] = settings.clone();
    }
    doc["time"]["updated"] = json!(now() as i64);
    Json(json!({ "data": doc.clone() })).into_response()
}

/// `PUT /api/experimental/push/device/{id}/session/{session}`: a device's bell for one session.
async fn push_device_session_set(
    State(app): State<Shared>,
    Path((device, session)): Path<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let bell = json!({
        "level": input.get("level").and_then(Value::as_str).unwrap_or("all"),
        "until": input.get("until").cloned().unwrap_or(Value::Null),
    });
    let mut push = app.push.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(doc) = push.devices.get_mut(&device) else { return not_found("push device") };
    doc["sessions"][session.as_str()] = bell.clone();
    Json(json!({ "data": bell })).into_response()
}

/// `DELETE /api/experimental/push/device/{id}/session/{session}`.
async fn push_device_session_remove(
    State(app): State<Shared>,
    Path((device, session)): Path<(String, String)>,
) -> StatusCode {
    let mut push = app.push.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(doc) = push.devices.get_mut(&device) else { return StatusCode::NOT_FOUND };
    match doc["sessions"].as_object_mut() {
        Some(sessions) => {
            sessions.remove(&session);
            StatusCode::NO_CONTENT
        }
        None => StatusCode::NOT_FOUND,
    }
}

/// `PUT /api/experimental/push/session/{session}`: the server-level bell for a session.
async fn push_session_set(
    State(app): State<Shared>,
    Path(session): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let bell = json!({
        "level": input.get("level").and_then(Value::as_str).unwrap_or("all"),
        "until": input.get("until").cloned().unwrap_or(Value::Null),
    });
    app.push.lock().unwrap_or_else(|poison| poison.into_inner()).sessions.insert(session, bell.clone());
    Json(json!({ "data": bell })).into_response()
}

/// `DELETE /api/experimental/push/session/{session}`.
async fn push_session_remove(State(app): State<Shared>, Path(session): Path<String>) -> StatusCode {
    let removed = app.push.lock().unwrap_or_else(|poison| poison.into_inner()).sessions.remove(&session);
    if removed.is_some() { StatusCode::NO_CONTENT } else { StatusCode::NOT_FOUND }
}

/// `PUT /api/experimental/push/settings`.
async fn push_settings_set(State(app): State<Shared>, body: Option<Json<Value>>) -> Json<Value> {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let settings = json!({
        "paused": input.get("paused").and_then(Value::as_bool).unwrap_or(false),
        "until": input.get("until").cloned().unwrap_or(Value::Null),
    });
    app.push.lock().unwrap_or_else(|poison| poison.into_inner()).settings = settings.clone();
    Json(json!({ "data": settings }))
}

/// `POST /api/experimental/space/write`: applies key changes and answers each space's revision and cursor.
async fn space_write(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(changes) = input.get("changes").and_then(Value::as_array) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "changes are required" }))).into_response();
    };
    let mut spaces = app.spaces.lock().unwrap_or_else(|poison| poison.into_inner());
    let mut touched: Vec<String> = Vec::new();
    for change in changes {
        let Some(name) = change["space"].as_str() else { continue };
        let Some(key) = change["key"].as_str() else { continue };
        let state = spaces.entry(name.to_string()).or_insert_with(|| SpaceState {
            epoch: opencode_core::session::id("spc"),
            revision: 0,
            entries: std::collections::BTreeMap::new(),
        });
        match change.get("value").and_then(Value::as_str) {
            Some(value) => {
                state.entries.insert(key.to_string(), value.to_string());
            }
            None => {
                state.entries.remove(key);
            }
        }
        state.revision += 1;
        if !touched.iter().any(|space| space.as_str() == name) {
            touched.push(name.to_string());
        }
    }
    let data: Vec<Value> = touched
        .iter()
        .filter_map(|name| spaces.get(name).map(|state| (name, state)))
        .map(|(name, state)| {
            json!({
                "space": name,
                "revision": state.revision,
                "cursor": format!("{}:{}", state.epoch, state.revision),
            })
        })
        .collect();
    Json(json!({ "spaces": data })).into_response()
}

/// `POST /api/experimental/space/sync`: a snapshot of each requested space.
async fn space_sync(State(app): State<Shared>, body: Option<Json<Value>>) -> Json<Value> {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let requests = input.get("spaces").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut spaces = app.spaces.lock().unwrap_or_else(|poison| poison.into_inner());
    let mut pages = Vec::new();
    for request in requests {
        let Some(name) = request["space"].as_str() else { continue };
        let state = spaces.entry(name.to_string()).or_insert_with(|| SpaceState {
            epoch: opencode_core::session::id("spc"),
            revision: 0,
            entries: std::collections::BTreeMap::new(),
        });
        let entries: Vec<Value> =
            state.entries.iter().map(|(key, value)| json!({ "key": key, "value": value })).collect();
        pages.push(json!({
            "type": "snapshot",
            "space": name,
            "epoch": state.epoch,
            "revision": state.revision,
            "entries": entries,
            "cursor": format!("{}:{}", state.epoch, state.revision),
        }));
    }
    Json(json!({ "pages": pages }))
}

/// `POST /api/experimental/space/subscribe`: records a stream's space set.
async fn space_subscribe(State(app): State<Shared>, body: Option<Json<Value>>) -> StatusCode {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(stream) = input.get("stream").and_then(Value::as_str) else { return StatusCode::BAD_REQUEST };
    let spaces: Vec<String> = input
        .get("spaces")
        .and_then(Value::as_array)
        .map(|spaces| spaces.iter().filter_map(|space| space["space"].as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    app.space_subscriptions.lock().unwrap_or_else(|poison| poison.into_inner()).insert(stream.to_string(), spaces);
    StatusCode::NO_CONTENT
}

/// `POST /api/experimental/space/unsubscribe`: drops a stream's subscriptions.
async fn space_unsubscribe(State(app): State<Shared>, body: Option<Json<Value>>) -> StatusCode {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(stream) = input.get("stream").and_then(Value::as_str) else { return StatusCode::BAD_REQUEST };
    app.space_subscriptions.lock().unwrap_or_else(|poison| poison.into_inner()).remove(stream);
    StatusCode::NO_CONTENT
}

/// `POST /api/experimental/space/reset`: forgets every synced space.
async fn space_reset(State(app): State<Shared>) -> StatusCode {
    app.spaces.lock().unwrap_or_else(|poison| poison.into_inner()).clear();
    StatusCode::NO_CONTENT
}

/// `POST /api/experimental/integration/wellknown`: reads `{url}/.well-known/opencode` and registers the integration.
async fn integration_wellknown_add(State(app): State<Shared>, body: Option<Json<Value>>) -> Response {
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(raw) = input.get("url").and_then(Value::as_str).map(str::trim).filter(|url| !url.is_empty()) else {
        return wellknown_failure("url is required");
    };
    if !raw.starts_with("http://") && !raw.starts_with("https://") {
        return wellknown_failure("url must be an absolute http(s) origin");
    }
    let origin = raw.trim_end_matches('/').to_string();
    let url = format!("{origin}/.well-known/opencode");
    let response = match opencode_api::transport::fetch(
        app.http.get(&url).header("accept", "application/json").timeout(std::time::Duration::from_secs(15)),
    )
    .await
    {
        Ok(response) => response,
        Err(error) => return wellknown_failure(&format!("{url}: {error}")),
    };
    if !response.status().is_success() {
        return wellknown_failure(&format!("{url}: status {}", response.status()));
    }
    let manifest: Value = match response.json().await {
        Ok(manifest) => manifest,
        Err(error) => return wellknown_failure(&format!("{url}: {error}")),
    };
    let host = origin.split("://").nth(1).unwrap_or(&origin).split('/').next().unwrap_or(&origin).to_string();
    let name =
        manifest.get("name").and_then(Value::as_str).filter(|name| !name.is_empty()).unwrap_or(&host).to_string();
    let auth_command = manifest
        .get("auth")
        .and_then(|auth| auth.get("command"))
        .and_then(Value::as_array)
        .map(|parts| parts.iter().filter_map(Value::as_str).map(str::to_string).collect::<Vec<_>>())
        .filter(|parts| !parts.is_empty());
    let method = if let Some(command) = auth_command {
        json!({ "id": "login", "type": "command", "label": "Log in", "command": command })
    } else if manifest.get("auth").map(Value::is_object).unwrap_or(false) {
        json!({ "id": "oauth", "type": "oauth", "label": "OAuth" })
    } else {
        json!({ "type": "key" })
    };
    let entry = json!({
        "id": origin,
        "name": name,
        "metadata": { "source": "wellknown" },
        "methods": [method],
        "connections": [],
    });
    let mut entries = app.wellknown.lock().unwrap_or_else(|poison| poison.into_inner());
    match entries.iter_mut().find(|entry| entry["id"] == json!(origin)) {
        Some(existing) => *existing = entry,
        None => entries.push(entry),
    }
    StatusCode::NO_CONTENT.into_response()
}

/// The `InvalidRequestError` shape the client decodes for a failed discovery.
fn wellknown_failure(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "_tag": "BadRequest", "message": format!("Failed to load wellknown manifest: {message}") })),
    )
        .into_response()
}

/// `POST /api/experimental/client-mcp/token`: mints a single-use MCP client ticket for a directory.
///
/// The `x-opencode-ticket` header must be present, which forces a CORS preflight so a foreign page cannot mint
/// tickets with the browser's credentials.
async fn mcp_client_token(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let preflight =
        headers.get("x-opencode-ticket").and_then(|value| value.to_str().ok()).map(str::trim).unwrap_or_default();
    if preflight.is_empty() {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "the x-opencode-ticket header is required" })))
            .into_response();
    }
    let Some(name) = query.get("name").map(String::as_str).filter(|name| !name.is_empty()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name is required" }))).into_response();
    };
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let ticket = opencode_core::session::id("mcp");
    let expires_in = 60i64;
    app.mcp_tickets
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(ticket.clone(), (name.to_string(), directory.clone(), now() + (expires_in as f64) * 1000.0));
    Json(json!({
        "location": { "directory": directory },
        "data": { "ticket": ticket, "expires_in": expires_in },
    }))
    .into_response()
}

/// `GET /api/experimental/client-mcp`: WebSocket upgrade over which a client hosts an MCP server named `name`.
///
/// If a `ticket` query parameter is provided, it must redeem a valid, unexpired single-use ticket minted by
/// `POST /api/experimental/client-mcp/token` for the same `name` and `location[directory]`.
async fn mcp_client_connect(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    let Some(name) = query.get("name").map(|s| s.trim()).filter(|name| !name.is_empty()).map(str::to_string) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name is required" }))).into_response();
    };
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    if let Some(ticket) = query.get("ticket") {
        let mut tickets = app.mcp_tickets.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some((bound_name, bound_dir, expires)) = tickets.remove(ticket) else {
            return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid client-mcp ticket" }))).into_response();
        };
        if bound_name != name || bound_dir != directory || expires <= now() {
            return (StatusCode::FORBIDDEN, Json(json!({ "error": "client-mcp ticket mismatch or expired" })))
                .into_response();
        }
    }
    ws.on_upgrade(move |socket| run_client_mcp_socket(app, name, socket))
}

async fn run_client_mcp_socket(app: Shared, name: String, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();
    let (outbound_tx, mut outbound_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let (inbound_tx, inbound_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let (close_tx, mut close_rx) = tokio::sync::watch::channel(false);

    // Pump task owns the WebSocket so `Client::from_channel` and later `tools/call` frames run concurrently.
    let pump = tokio::spawn(async move {
        loop {
            tokio::select! {
                outbound = outbound_rx.recv() => {
                    let Some(text) = outbound else { break };
                    if sink.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                inbound = stream.next() => {
                    let Some(Ok(frame)) = inbound else { break };
                    let text = match frame {
                        Message::Text(text) => text.to_string(),
                        Message::Binary(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
                        Message::Close(_) => break,
                        _ => continue,
                    };
                    if let Ok(value) = serde_json::from_str::<Value>(&text) {
                        let _ = inbound_tx.send(value);
                    }
                }
                changed = close_rx.changed() => {
                    if changed.is_err() || *close_rx.borrow() {
                        let _ = sink.send(Message::Close(Some(CloseFrame {
                            code: 1000,
                            reason: "detached".into(),
                        }))).await;
                        break;
                    }
                }
            }
        }
    });

    let attached = match opencode_core::mcp::Client::from_channel(name.clone(), outbound_tx, inbound_rx).await {
        Ok(mut client) => match client.tools().await {
            Ok(tools) => {
                let mut mcp = app.mcp.lock().await;
                if let Some(prev) = mcp.channel_closes.insert(name.clone(), close_tx) {
                    let _ = prev.send(true);
                }
                mcp.clients.insert(name.clone(), client);
                mcp.errors.remove(&name);
                mcp.needs_auth.remove(&name);
                mcp.entries.retain(|entry| entry.server != name);
                for tool in tools {
                    if let Some(tool_name) = tool["name"].as_str() {
                        mcp.entries.push(McpEntry {
                            server: name.clone(),
                            tool: tool_name.to_string(),
                            schema: tool.clone(),
                        });
                    }
                }
                true
            }
            Err(_) => false,
        },
        Err(_) => false,
    };

    if attached {
        let _ = app.bus.send(opencode_core::event::mcp_status_changed(&app.sequencer, &app.directory, &name));
        let _ = pump.await;
        let mut mcp = app.mcp.lock().await;
        mcp.clients.remove(&name);
        mcp.channel_closes.remove(&name);
        mcp.entries.retain(|entry| entry.server != name);
        drop(mcp);
        let _ = app.bus.send(opencode_core::event::mcp_status_changed(&app.sequencer, &app.directory, &name));
    } else {
        pump.abort();
    }
}

/// `GET /api/experimental/browser/attachment`: registers a live browser attachment for tunnel tickets.
///
/// The desktop attachment keeps this WebSocket open; `experimental.browser/tunnel.ticket` takes its channels to bind
/// a single browser tunnel. The `x-opencode-browser-attach` header forces a CORS preflight, like the other
/// browser-facing token endpoints.
async fn browser_attachment(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Response {
    let preflight = headers
        .get("x-opencode-browser-attach")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .unwrap_or_default();
    if preflight != "1" {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "the x-opencode-browser-attach header is required" })))
            .into_response();
    }
    let session = query.get("sessionID").map(|value| value.trim()).filter(|value| !value.is_empty());
    let connection = query.get("connectionID").map(|value| value.trim()).filter(|value| !value.is_empty());
    let generation = query.get("generation").and_then(|value| value.parse::<u64>().ok());
    let (Some(session), Some(connection), Some(generation)) = (session, connection, generation) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "sessionID, connectionID and generation are required" })),
        )
            .into_response();
    };
    let upgrade = headers
        .get("upgrade")
        .and_then(|value| value.to_str().ok())
        .map(|value| value.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);
    let Some(ws) = ws.ok().filter(|_| upgrade) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "the browser attachment requires a websocket upgrade" })),
        )
            .into_response();
    };
    let key = browser_attachment_key(session, connection, generation);
    let id = opencode_core::session::id("att");
    let (to_attachment, mut to_receiver) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let (from_attachment, from_receiver) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    app.browser_attachments
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(key.clone(), BrowserAttachment { id: id.clone(), to_attachment, from_attachment: from_receiver });
    ws.on_upgrade(move |socket| async move {
        let (mut sink, mut stream) = socket.split();
        loop {
            tokio::select! {
                outbound = to_receiver.recv() => {
                    let Some(bytes) = outbound else { break };
                    if sink.send(Message::Binary(bytes.into())).await.is_err() {
                        break;
                    }
                }
                inbound = stream.next() => {
                    let Some(Ok(frame)) = inbound else { break };
                    match frame {
                        Message::Binary(bytes) => {
                            if from_attachment.send(bytes.to_vec()).is_err() {
                                break;
                            }
                        }
                        Message::Text(text) => {
                            if from_attachment.send(text.as_bytes().to_vec()).is_err() {
                                break;
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            }
        }
        let mut attachments = app.browser_attachments.lock().unwrap_or_else(|poison| poison.into_inner());
        if attachments.get(&key).map(|attachment| attachment.id == id).unwrap_or(false) {
            attachments.remove(&key);
        }
    })
}

/// `GET /api/experimental/browser/tunnel`: binary WebSocket relay for desktop browser stream attachments.
///
/// Enforces single-use, header-only ticket authentication (`x-opencode-browser-ticket`), rejects any `?ticket=`
/// query parameter with 403, checks session/connection/protocol=1/location binding, and relays binary frames
/// between the WebSocket and the attachment channels.
async fn browser_tunnel(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Response {
    if query.contains_key("ticket") {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "the browser ticket travels in a header, never a query string" })),
        )
            .into_response();
    }
    let upgrade = headers
        .get("upgrade")
        .and_then(|value| value.to_str().ok())
        .map(|value| value.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);
    let Some(ws) = ws.ok().filter(|_| upgrade) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "the browser tunnel requires a websocket upgrade" })))
            .into_response();
    };
    let header_or_query = |header: &str, qkey: &str| -> String {
        headers
            .get(header)
            .and_then(|value| value.to_str().ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| query.get(qkey).map(|s| s.trim().to_string()).filter(|s| !s.is_empty()))
            .unwrap_or_default()
    };
    let ticket = headers
        .get("x-opencode-browser-ticket")
        .and_then(|value| value.to_str().ok())
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    let session_id = header_or_query("x-opencode-browser-session", "sessionID");
    let connection_id = header_or_query("x-opencode-browser-connection", "connectionID");
    let protocol = header_or_query("x-opencode-browser-protocol", "protocol").parse::<u32>().unwrap_or(0);
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());

    if ticket.is_empty() || session_id.is_empty() || connection_id.is_empty() || protocol != 1 {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid browser tunnel ticket or binding headers" })))
            .into_response();
    }

    let redeemed = {
        let mut tunnels = app.browser_tunnels.lock().unwrap_or_else(|poison| poison.into_inner());
        tunnels.remove(&ticket)
    };
    let Some(binding) = redeemed else {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "no browser attachment is available to tunnel" })))
            .into_response();
    };
    if binding.expires <= now()
        || binding.session_id != session_id
        || binding.connection_id != connection_id
        || binding.protocol != protocol
        || binding.directory != directory
    {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "browser tunnel ticket mismatch or expired" })))
            .into_response();
    }

    ws.on_upgrade(move |socket| async move {
        let (mut sink, mut stream) = socket.split();
        let to_attachment = binding.to_attachment;
        let Some(mut from_attachment) = Some(binding.from_attachment) else { return };
        loop {
            tokio::select! {
                outbound = from_attachment.recv() => {
                    let Some(bytes) = outbound else {
                        let _ = sink.send(Message::Close(Some(CloseFrame { code: 1000, reason: "attachment closed".into() }))).await;
                        break;
                    };
                    if sink.send(Message::Binary(bytes.into())).await.is_err() {
                        break;
                    }
                }
                inbound = stream.next() => {
                    let Some(Ok(frame)) = inbound else { break };
                    match frame {
                        Message::Binary(bytes) => {
                            if to_attachment.send(bytes.to_vec()).is_err() {
                                break;
                            }
                        }
                        Message::Text(text) => {
                            if to_attachment.send(text.as_bytes().to_vec()).is_err() {
                                break;
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            }
        }
    })
}

/// What a terminal socket asked for in its query string.
struct PtyConnectOptions {
    cursor: u64,
    role: String,
    framed: bool,
    attachment: String,
    takeover: bool,
    classic: bool,
}

/// Consumes a ticket, which is single-use and bound to one terminal.
fn consume_pty_ticket(app: &App, ticket: &str, pty: &str) -> bool {
    let mut tickets = app.pty_tickets.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some((bound, expires)) = tickets.remove(ticket) else { return false };
    bound == pty && expires > now()
}

/// Applies a window size to the terminal's master side.
fn set_winsize(file: &std::fs::File, cols: u16, rows: u16) {
    use rustix::fd::BorrowedFd;
    use rustix::termios::{Winsize, tcsetwinsize};
    use std::os::fd::AsRawFd;
    let descriptor = unsafe { BorrowedFd::borrow_raw(file.as_raw_fd()) };
    let _ = tcsetwinsize(descriptor, Winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 });
}

/// Writes input to a terminal. The write runs on the blocking pool, because a full PTY buffer blocks.
async fn pty_write(app: &App, pty: &str, data: Vec<u8>) {
    let master =
        app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).get(pty).map(|record| record.master.clone());
    let Some(master) = master else { return };
    let _ = tokio::task::spawn_blocking(move || {
        use std::io::Write;
        let mut file = master.lock().unwrap_or_else(|poison| poison.into_inner());
        let _ = file.write_all(&data);
        let _ = file.flush();
    })
    .await;
}

/// Resizes a terminal, tells every attached socket, and publishes the change.
fn resize_terminal(app: &App, pty: &str, cols: u16, rows: u16) {
    let (info, session) = {
        let mut ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(record) = ptys.get_mut(pty) else { return };
        record.info["size"] = json!({ "cols": cols, "rows": rows });
        if let Ok(master) = record.master.lock() {
            set_winsize(&master, cols, rows);
        }
        let screen = record.screen.lock().map(|screen| screen.clone()).unwrap_or_default();
        let checkpoint = base64::engine::general_purpose::STANDARD.encode(screen.as_bytes());
        let payload = json!({
            "type": "resized",
            "cols": cols,
            "rows": rows,
            "generation": record.generation,
            "checkpoint": checkpoint,
        });
        let _ = record.events.send(payload.to_string());
        (record.info.clone(), record.session.clone())
    };
    let _ = app.bus.send(opencode_core::event::pty_updated(&app.sequencer, &app.directory, &pty_view(&info)));
    if !session.is_empty() {
        let _ = app.bus.send(opencode_core::event::persistent_pty_updated(&app.sequencer, &session, &info));
    }
}

/// `GET /api/pty/{id}/connect`: the classic terminal socket, raw chunks followed by a cursor meta frame.
async fn api_pty_connect(
    State(app): State<Shared>,
    Path(pty): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    if let Some(ticket) = query.get("ticket")
        && !consume_pty_ticket(&app, ticket, &pty)
    {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid terminal ticket" }))).into_response();
    }
    let cursor = query.get("cursor").and_then(|value| value.parse::<u64>().ok()).unwrap_or(0);
    let options = PtyConnectOptions {
        cursor,
        role: "controller".to_string(),
        framed: false,
        attachment: opencode_core::session::id("att"),
        takeover: false,
        classic: true,
    };
    ws.on_upgrade(move |socket| run_pty_socket(app, pty, options, socket))
}

/// `GET /api/experimental/persistent-pty/{id}/connect`: the framed persistent-terminal socket.
async fn persistent_pty_connect(
    State(app): State<Shared>,
    Path(pty): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    if let Some(ticket) = query.get("ticket")
        && !consume_pty_ticket(&app, ticket, &pty)
    {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid terminal ticket" }))).into_response();
    }
    let cursor = query.get("cursor").and_then(|value| value.parse::<u64>().ok()).unwrap_or(0);
    let role = if query.get("role").map(String::as_str) == Some("observer") { "observer" } else { "controller" };
    let options = PtyConnectOptions {
        cursor,
        role: role.to_string(),
        framed: query.get("input_protocol").map(String::as_str) == Some("1"),
        attachment: query.get("attachment_id").cloned().unwrap_or_else(|| opencode_core::session::id("att")),
        takeover: query.get("takeover").map(String::as_str) == Some("true"),
        classic: false,
    };
    ws.on_upgrade(move |socket| run_pty_socket(app, pty, options, socket))
}

/// One attached socket: sends replay and live output, takes input and resize frames, and detaches on close.
async fn run_pty_socket(app: Shared, pty: String, options: PtyConnectOptions, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();
    let close = |code: u16, reason: &'static str| Message::Close(Some(CloseFrame { code, reason: reason.into() }));

    let attached = {
        let mut ptys = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner());
        let Some(record) = ptys.get_mut(&pty) else { return };
        let (generation, closed) = record.attach(&options.attachment, &options.role, options.takeover);
        (record.output.clone(), record.events.clone(), record.replay.clone(), record.info.clone(), generation, closed)
    };
    let (output, events, replay, info, generation, mut closed) = attached;

    // Subscribing while the replay lock is held makes the replay and the live stream meet without a gap or a repeat.
    let mut output_rx;
    let mut events_rx = events.subscribe();
    let (data, available, end, truncated) = {
        let replay = replay.lock().unwrap_or_else(|poison| poison.into_inner());
        output_rx = output.subscribe();
        replay.since(options.cursor)
    };

    let initial: Result<(), axum::Error> = async {
        if options.classic {
            for chunk in data.chunks(64 * 1024) {
                sink.send(Message::Text(String::from_utf8_lossy(chunk).into_owned().into())).await?;
            }
            let meta = json!({ "cursor": end }).to_string();
            let mut frame = vec![0u8];
            frame.extend_from_slice(meta.as_bytes());
            sink.send(Message::Binary(frame.into())).await?;
        } else {
            let attached = json!({
                "type": "attached",
                "attachmentID": options.attachment,
                "inputProtocol": if options.framed { 1 } else { 0 },
                "info": info,
                "role": options.role,
                "generation": generation,
                "replay": {
                    "requestedOffset": options.cursor,
                    "availableOffset": available,
                    "endOffset": end,
                    "truncated": truncated,
                },
            });
            sink.send(Message::Text(attached.to_string().into())).await?;
            if !data.is_empty() {
                sink.send(Message::Binary(data.into())).await?;
            }
            sink.send(Message::Text(json!({ "type": "replay_complete", "endOffset": end }).to_string().into())).await?;
        }
        Ok(())
    }
    .await;
    if initial.is_err() {
        detach_pty(&app, &pty, &options.attachment);
        return;
    }

    // A terminal that already exited replays its output and then reports the exit.
    if info["status"] != json!("running") {
        let exit = json!({
            "type": "exited",
            "exitCode": info["exitCode"],
            "finalOffset": end,
            "exitedAt": now() as i64,
        })
        .to_string();
        let _ = sink.send(Message::Text(exit.into())).await;
        let _ = sink.send(close(1000, "terminal exited")).await;
        detach_pty(&app, &pty, &options.attachment);
        return;
    }

    loop {
        tokio::select! {
            message = stream.next() => {
                let Some(Ok(message)) = message else { break };
                let bytes = match message {
                    Message::Text(text) => text.as_bytes().to_vec(),
                    Message::Binary(bytes) => bytes.to_vec(),
                    Message::Close(_) => break,
                    _ => continue,
                };
                if options.framed {
                    if bytes.len() < 5 {
                        continue;
                    }
                    let kind = bytes[0];
                    let cols = u16::from_be_bytes([bytes[1], bytes[2]]);
                    let rows = u16::from_be_bytes([bytes[3], bytes[4]]);
                    if cols == 0 || rows == 0 {
                        continue;
                    }
                    match kind {
                        0 => resize_terminal(&app, &pty, cols, rows),
                        1 => pty_write(&app, &pty, bytes[5..].to_vec()).await,
                        _ => {}
                    }
                } else {
                    pty_write(&app, &pty, bytes).await;
                }
            }
            frame = output_rx.recv() => {
                match frame {
                    Ok(bytes) => {
                        if sink.send(Message::Binary(bytes.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            event = events_rx.recv() => {
                match event {
                    Ok(text) => {
                        let exited = serde_json::from_str::<Value>(&text)
                            .map(|value| value["type"] == json!("exited"))
                            .unwrap_or(false);
                        if sink.send(Message::Text(text.into())).await.is_err() || exited {
                            if exited {
                                let _ = sink.send(close(1000, "terminal exited")).await;
                            }
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            changed = closed.changed() => {
                if changed.is_err() || *closed.borrow() {
                    let _ = sink.send(close(1012, "terminal detached")).await;
                    break;
                }
            }
        }
    }
    detach_pty(&app, &pty, &options.attachment);
}

/// Removes a socket from a terminal's attachment list.
fn detach_pty(app: &App, pty: &str, attachment: &str) {
    if let Some(record) = app.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).get_mut(pty) {
        record.detach(attachment);
    }
}

/// `GET /api/experimental/lsp`: configured and running language servers for this location.
async fn lsp_status(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let servers = app.lsp.status(std::path::Path::new(&directory)).await;
    Json(json!({ "location": { "directory": directory }, "data": { "servers": servers } }))
}

/// `GET /api/experimental/lsp/diagnostics`: structured diagnostics for one `path`, or the whole project.
async fn lsp_diagnostics(State(app): State<Shared>, Query(query): Query<HashMap<String, String>>) -> Response {
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let root = std::path::Path::new(&directory);
    let diagnostics = match query.get("path").map(String::as_str).filter(|path| !path.trim().is_empty()) {
        Some(path) => {
            let resolved = match opencode_core::tool::resolve(root, path) {
                Ok(resolved) => resolved,
                Err(error) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response(),
            };
            let text = match tokio::fs::read_to_string(&resolved).await {
                Ok(text) => text,
                Err(error) => {
                    return (StatusCode::NOT_FOUND, Json(json!({ "error": error.to_string() }))).into_response();
                }
            };
            app.lsp.diagnose_file(root, &resolved, &text).await
        }
        None => app.lsp.project_diagnostics(root, 64).await,
    };
    Json(json!({ "location": { "directory": directory }, "data": { "diagnostics": diagnostics } })).into_response()
}

/// `POST /api/experimental/lsp/query`: runs `diagnostics`, `hover`, `definition`, `documentSymbol`, or `workspaceSymbol`.
async fn lsp_query(
    State(app): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> Response {
    let directory = query_directory(&query).unwrap_or_else(|| app.directory.clone());
    let root = std::path::Path::new(&directory);
    let input = body.map(|Json(value)| value).unwrap_or(Value::Null);
    let Some(operation) = input.get("operation").and_then(Value::as_str) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "operation is required" }))).into_response();
    };
    let line = input.get("line").and_then(Value::as_u64).unwrap_or(1);
    let character = input.get("character").and_then(Value::as_u64).unwrap_or(1);
    let search = input.get("query").and_then(Value::as_str).unwrap_or_default();
    let resolved = match input.get("path").and_then(Value::as_str).filter(|path| !path.trim().is_empty()) {
        Some(path) => match opencode_core::tool::resolve(root, path) {
            Ok(resolved) => Some(resolved),
            Err(error) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response(),
        },
        None => None,
    };

    match operation {
        "diagnostics" => {
            let diagnostics = match resolved.as_deref() {
                Some(file) => match tokio::fs::read_to_string(file).await {
                    Ok(text) => app.lsp.diagnose_file(root, file, &text).await,
                    Err(error) => {
                        return (StatusCode::NOT_FOUND, Json(json!({ "error": error.to_string() }))).into_response();
                    }
                },
                None => app.lsp.project_diagnostics(root, 64).await,
            };
            Json(json!({ "location": { "directory": directory }, "data": { "diagnostics": diagnostics } }))
                .into_response()
        }
        "hover" => {
            let Some(file) = resolved.as_deref() else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "path is required" }))).into_response();
            };
            match app.lsp.hover(root, file, line, character).await {
                Ok(contents) => {
                    Json(json!({ "location": { "directory": directory }, "data": { "contents": contents } }))
                        .into_response()
                }
                Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
            }
        }
        "definition" => {
            let Some(file) = resolved.as_deref() else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "path is required" }))).into_response();
            };
            match app.lsp.definition(root, file, line, character).await {
                Ok(locations) => {
                    Json(json!({ "location": { "directory": directory }, "data": { "locations": locations } }))
                        .into_response()
                }
                Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
            }
        }
        "documentSymbol" => {
            let Some(file) = resolved.as_deref() else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "path is required" }))).into_response();
            };
            match app.lsp.document_symbols(root, file).await {
                Ok(symbols) => Json(json!({ "location": { "directory": directory }, "data": { "symbols": symbols } }))
                    .into_response(),
                Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
            }
        }
        "workspaceSymbol" => match app.lsp.workspace_symbols(root, resolved.as_deref(), search).await {
            Ok(symbols) => {
                Json(json!({ "location": { "directory": directory }, "data": { "symbols": symbols } })).into_response()
            }
            Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
        },
        other => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("unsupported lsp operation: {other}") })))
            .into_response(),
    }
}

fn not_found(what: &str) -> Response {
    (StatusCode::NOT_FOUND, Json(json!({ "error": format!("{what} not found") }))).into_response()
}

#[cfg(test)]
mod wire {
    //! Responses are decoded by the client's own generated types, so a shape that compiles here is a shape the client
    //! accepts.

    use opencode_api_types::{ModelListOutput, ProviderListOutput};
    use serde_json::json;

    use crate::{model_info, model_json, provider_json, resolve_model_ref};

    const CONFIG: &str = r#"{
      "providers": {
        "flama": {
          "name": "Flama AI",
          "package": "@opencode/ai/providers/openai-compatible",
          "settings": { "baseURL": "https://ai.tryflama.com/v1", "apiKey": "secret" },
          "models": {
            "deepseek-v4.1-flash-1017": {
              "name": "DeepSeek V4.1 Flash",
              "capabilities": { "tools": true, "input": ["text", "image"], "output": ["text"],
                                "reasoning": { "supported": true } },
              "limit": { "context": 1000000, "output": 65000 }
            }
          }
        }
      }
    }"#;

    #[test]
    fn mcp_list_matches_the_generated_type() {
        let value = json!({
            "location": { "directory": "/tmp" },
            "data": [
                { "name": "local", "status": { "status": "connected" } },
                { "name": "remote", "status": { "status": "disabled" } },
                { "name": "broken", "status": { "status": "failed", "error": "timeout" } },
                { "name": "oauth_srv", "status": { "status": "needs_auth", "error": "401" }, "integrationID": "mcp_oauth_srv" },
            ],
        });
        let decoded: opencode_api_types::McpListOutput = serde_json::from_value(value).expect("decodes");
        assert_eq!(decoded.data.len(), 4);
        assert!(matches!(decoded.data[0].status, opencode_api_types::McpServerStatus::Connected(_)));
        assert!(matches!(decoded.data[1].status, opencode_api_types::McpServerStatus::Disabled(_)));
        assert!(matches!(decoded.data[2].status, opencode_api_types::McpServerStatus::Failed(_)));
        assert!(matches!(decoded.data[3].status, opencode_api_types::McpServerStatus::NeedsAuth(_)));
        assert_eq!(decoded.data[3].integration_id.as_ref().map(|id| id.as_str()), Some("mcp_oauth_srv"));
    }

    #[test]
    fn providers_match_the_generated_type() {
        let config = opencode_core::Config::parse(CONFIG);
        let value = provider_json(&config, "/tmp");
        let decoded: ProviderListOutput = serde_json::from_value(value.clone()).expect("decodes");
        assert_eq!(decoded.data.len(), 1);
        assert_eq!(decoded.data[0].id.as_str(), "flama");
        assert_eq!(value.to_string().find("secret"), None, "the api key never reaches a client");
    }

    #[test]
    fn agents_match_the_generated_type() {
        let config = opencode_core::Config::parse(CONFIG);
        let model =
            config.default_model().map(|(provider, model)| json!({ "id": model.id, "providerID": provider.id }));
        assert!(model.is_some());
        let entry = json!({
            "id": "build",
            "name": "build",
            "request": { "settings": {}, "headers": {}, "body": {} },
            "description": "The default agent.",
            "mode": "primary",
            "hidden": false,
            "permissions": [],
            "model": model.unwrap(),
        });
        let decoded: opencode_api_types::AgentInfo = serde_json::from_value(entry).expect("decodes");
        assert_eq!(decoded.id.as_str(), "build");
    }

    #[test]
    fn models_match_the_generated_type() {
        let config = opencode_core::Config::parse(CONFIG);
        let value = model_json(&config, "/tmp");
        let decoded: ModelListOutput = serde_json::from_value(value).expect("decodes");
        assert_eq!(decoded.data.len(), 1);
        assert_eq!(decoded.data[0].model_id, "deepseek-v4.1-flash-1017");
        assert_eq!(decoded.data[0].limit.context, 1_000_000);
    }

    #[test]
    fn a_model_ref_selects_its_variant_and_the_list_reports_it() {
        let config = opencode_core::Config::parse(
            r#"{ "providers": { "flama": {
                 "settings": { "baseURL": "https://ai.tryflama.com/v1", "apiKey": "k" },
                 "models": { "deepseek": { "name": "DeepSeek",
                    "limit": { "context": 200000, "input": 100000, "output": 50000 },
                    "variants": [ { "id": "low", "settings": { "reasoningEffort": "low" } } ] } } } } }"#,
        );
        let selected = json!({ "providerID": "flama", "id": "deepseek", "variant": "low" });
        let (_, model) = resolve_model_ref(&config, &selected).expect("the ref resolves");
        assert_eq!(model.variant.as_ref().map(|variant| variant.id.as_str()), Some("low"));

        let base = json!({ "providerID": "flama", "modelID": "deepseek" });
        let (_, plain) = resolve_model_ref(&config, &base).expect("the ref resolves");
        assert!(plain.variant.is_none());

        let (provider, _) = config.default_model().expect("a provider");
        let info = model_info(provider, &plain);
        assert_eq!(info["variants"][0]["id"], json!("low"));
        assert_eq!(info["variants"][0]["settings"]["reasoningEffort"], json!("low"));
        assert_eq!(info["limit"], json!({ "context": 200000, "input": 100000, "output": 50000 }));
    }

    #[test]
    fn a_transcript_matches_the_generated_type() {
        let transcript = r#"{"data":[
            {"id":"msg_1","time":{"created":1796117665916.9692},"type":"user","text":"Say hello."},
            {"id":"msg_2","time":{"created":1796117665917.588,"completed":1796117666783.4253},"type":"assistant","agent":"build","model":{"id":"m","providerID":"flama"},"content":[{"type":"text","text":"Hello!"}]}
        ],"cursor":{}}"#;
        let decoded: opencode_api_types::MessageListOutput = serde_json::from_str(transcript).expect("decodes");
        assert_eq!(decoded.data.len(), 2);
        assert!(matches!(decoded.data[1], opencode_api_types::SessionMessageInfo::Assistant(_)));
    }

    /// A turn's events must decode as the client's own generated types, in the order the client applies them: the
    /// assistant message comes from `session.step.started`, the text part from `session.text.started`, and only then
    /// can a `session.text.delta` land. When this loop was written the server sent deltas alone, and the TUI rendered
    /// the user's message and nothing else.
    #[test]
    fn a_turn_publishes_the_variants_the_client_applies() {
        use opencode_core::event::*;

        let sequencer = Sequencer::default();
        let (session, message) = ("ses_1", "msg_1");
        let events = [
            execution_started(&sequencer, session),
            step_started(&sequencer, session, message, "build", "flama", "deepseek-v4.1-flash-1017", 1),
            text_started(&sequencer, session, message, 0),
            text_delta(&sequencer, session, message, 0, "Hi"),
            text_ended(&sequencer, session, message, 0, "Hi"),
            step_ended(&sequencer, session, message, "stop", 0.0, 3.0, 2.0, 0.0),
            tool_input_started(&sequencer, session, message, "call_1", "list"),
            tool_input_ended(&sequencer, session, message, "call_1", "{\"path\":\".\"}"),
            tool_called(&sequencer, session, message, "call_1", serde_json::json!({ "path": "." })),
            tool_success(&sequencer, session, message, "call_1", "Cargo.toml"),
            tool_failed(&sequencer, session, message, "call_1", "boom"),
            execution_succeeded(&sequencer, session),
            session_idle(&sequencer, session),
        ];
        let expected = [
            "session.execution.started",
            "session.step.started",
            "session.text.started",
            "session.text.delta",
            "session.text.ended",
            "session.step.ended",
            "session.tool.input.started",
            "session.tool.input.ended",
            "session.tool.called",
            "session.tool.success",
            "session.tool.failed",
            "session.execution.succeeded",
            "session.idle",
        ];
        for (value, kind) in events.iter().zip(expected) {
            let decoded: opencode_api_types::V2Event = serde_json::from_value(value.clone())
                .unwrap_or_else(|error| panic!("{kind} does not decode: {error}\n{value}"));
            assert_eq!(decoded.tag(), kind);
        }
    }

    /// Shell events carry the `ShellInfo` document and the location the client lists it under; the exit and delete
    /// events name the shell alone.
    #[test]
    fn shell_events_match_the_generated_types() {
        use opencode_core::event::*;

        let sequencer = Sequencer::default();
        let info = json!({
            "id": "sh_1",
            "status": "running",
            "command": "echo hi",
            "cwd": "/tmp",
            "shell": "/bin/sh",
            "file": "/tmp/opencode/shells/sh_1.log",
            "pid": 42,
            "metadata": {},
            "time": { "started": 1.0 },
        });
        let decoded: opencode_api_types::ShellInfo = serde_json::from_value(info.clone()).expect("the shell decodes");
        assert_eq!(decoded.id.as_str(), "sh_1");
        let events = [
            (shell_created(&sequencer, "/tmp", &info), "shell.created"),
            (shell_exited(&sequencer, "/tmp", "sh_1", Some(0.0), "exited"), "shell.exited"),
            (shell_deleted(&sequencer, "/tmp", "sh_1"), "shell.deleted"),
        ];
        for (value, kind) in events {
            let decoded: opencode_api_types::V2Event = serde_json::from_value(value.clone())
                .unwrap_or_else(|error| panic!("{kind} does not decode: {error}\n{value}"));
            assert_eq!(decoded.tag(), kind);
        }
    }

    /// Every file a patch describes decodes as the diff viewer's own type, counts included.
    #[test]
    fn patches_match_the_generated_file_diff() {
        let patch = "diff --git a/tracked.txt b/tracked.txt\nindex 1..2 100644\n--- a/tracked.txt\n+++ b/tracked.txt\n@@ -1,2 +1,2 @@\n one\n-two\n+TWO\n";
        let files = crate::parse_patch(patch);
        assert_eq!(files.len(), 1);
        let decoded: opencode_api_types::FileDiffInfo = serde_json::from_value(files[0].clone()).expect("decodes");
        assert_eq!(decoded.file, "tracked.txt");
        assert_eq!((decoded.additions, decoded.deletions), (1, 1));
        assert_eq!(decoded.status, opencode_api_types::FileDiffInfoStatus::Modified);
    }

    /// The session shell events and the tool progress that points at the shell decode as the client's generated types.
    #[test]
    fn session_shell_events_match_the_generated_types() {
        use opencode_core::event::*;

        let sequencer = Sequencer::default();
        let info = json!({
            "id": "sh_1", "status": "running", "command": "echo hi", "cwd": "/tmp", "shell": "/bin/sh",
            "file": "/tmp/opencode/shells/sh_1.log", "pid": 42, "metadata": { "sessionID": "ses_1" },
            "time": { "started": 1.0 },
        });
        let output = json!({ "output": "hi\n", "cursor": 3, "size": 3, "truncated": false });
        let events = [
            (session_shell_started(&sequencer, "ses_1", &info), "session.shell.started"),
            (session_shell_ended(&sequencer, "ses_1", &info, output), "session.shell.ended"),
            (
                tool_progress(&sequencer, "ses_1", "msg_1", "call_1", json!({ "shellID": "sh_1" })),
                "session.tool.progress",
            ),
        ];
        for (value, kind) in events {
            let decoded: opencode_api_types::V2Event = serde_json::from_value(value.clone())
                .unwrap_or_else(|error| panic!("{kind} does not decode: {error}\n{value}"));
            assert_eq!(decoded.tag(), kind);
        }
    }

    /// Worktree, credential and plugin documents the new endpoints return decode as the client's generated types.
    #[test]
    fn worktree_credential_and_plugin_shapes_match_the_generated_types() {
        let worktrees: opencode_api_types::WorktreeList =
            serde_json::from_value(json!([{ "directory": "/tmp/wt", "strategy": "git" }])).expect("worktrees decode");
        assert_eq!(worktrees.len(), 1);
        let created: opencode_api_types::WorktreeInfo =
            serde_json::from_value(json!({ "directory": "/tmp/wt" })).expect("a worktree decodes");
        assert_eq!(created.directory.0, "/tmp/wt");

        for value in [
            json!({ "type": "key", "key": "sk-1" }),
            json!({ "type": "oauth", "methodID": "m", "refresh": "r", "access": "a", "expires": 1 }),
            json!({ "type": "external", "methodID": "m" }),
        ] {
            let entry = json!({
                "id": "crd_1", "integrationID": "flama", "label": "l", "active": true, "value": value
            });
            let decoded: opencode_api_types::CredentialEntry =
                serde_json::from_value(entry).expect("a credential decodes");
            assert_eq!(decoded.id.as_str(), "crd_1");
        }
        let credentials: opencode_api_types::CredentialListOutput =
            serde_json::from_value(json!([])).expect("the credential list decodes");
        assert!(credentials.is_empty());

        let check: opencode_api_types::PluginCheckOutput =
            serde_json::from_value(json!({ "location": { "directory": "/tmp" }, "data": [] }))
                .expect("plugin check decodes");
        assert!(check.data.is_empty());
        let bundle: opencode_api_types::PluginGuiBundle =
            serde_json::from_value(json!({ "code": "", "revision": "0", "options": {} }))
                .expect("a plugin bundle decodes");
        assert_eq!(bundle.revision, "0");
    }

    /// The DuckDuckGo result page is parsed into the viewer's own `WebSearchResult` documents, redirect targets
    /// decoded and highlight tags stripped.
    #[test]
    fn duckduckgo_results_parse_into_the_generated_type() {
        let html = r#"<div class="result">
            <a rel="nofollow" class="result__a" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Fwww.rust-lang.org%2F&amp;rut=abc">Rust <b>Programming</b> Language</a>
            <a class="result__snippet" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Fwww.rust-lang.org%2F">A language empowering everyone to build reliable software.</a>
        </div>"#;
        let results = crate::parse_duckduckgo(html);
        assert_eq!(results.len(), 1);
        let decoded: opencode_api_types::WebSearchResult =
            serde_json::from_value(results[0].clone()).expect("a result decodes");
        assert_eq!(decoded.url, "https://www.rust-lang.org/");
        assert_eq!(decoded.title.as_deref(), Some("Rust Programming Language"));
        assert!(decoded.content.as_deref().unwrap_or_default().starts_with("A language"));

        let output: opencode_api_types::WebsearchQueryOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp" },
            "data": { "providerID": "duckduckgo", "results": results },
        }))
        .expect("the query output decodes");
        assert_eq!(output.data.results.len(), 1);
    }

    /// The project, websearch and debug documents decode as the client's generated types.
    #[test]
    fn project_websearch_and_debug_shapes_match_the_generated_types() {
        let project: opencode_api_types::Project = serde_json::from_value(json!({
            "id": "prj_1", "worktree": "/tmp", "canonical": "/tmp",
            "time": { "created": 1, "updated": 2, "active": 3 }, "sandboxes": [],
        }))
        .expect("the project decodes");
        assert_eq!(project.id.as_str(), "prj_1");

        let providers: opencode_api_types::WebsearchProvidersOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp" },
            "data": [{ "id": "duckduckgo", "name": "DuckDuckGo" }],
        }))
        .expect("the provider list decodes");
        assert_eq!(providers.data.len(), 1);

        let locations: opencode_api_types::DebugLocationListOutput =
            serde_json::from_value(json!([{ "directory": "/tmp" }])).expect("locations decode");
        assert_eq!(locations.len(), 1);

        let dump: opencode_api_types::DebugHeapDumpOutput = serde_json::from_value(json!({
            "path": "/tmp/heap.json", "pid": 1,
            "memory": { "rss": 1.0, "heapTotal": 2.0, "heapUsed": 1.0, "external": 0.0, "arrayBuffers": 0.0 },
        }))
        .expect("the heap dump decodes");
        assert_eq!(dump.pid, 1);
    }

    /// Pairing, skill and terminal documents decode as the client's generated types.
    #[test]
    fn pairing_skill_and_terminal_shapes_match_the_generated_types() {
        let code: opencode_api_types::PairingCode =
            serde_json::from_value(json!({ "code": "ABCD1234", "expires_in": 300 })).expect("the code decodes");
        assert_eq!(code.expires_in, 300);
        let pairing: opencode_api_types::PairingSession =
            serde_json::from_value(json!({ "token": "tok_1" })).expect("the session decodes");
        assert_eq!(pairing.token, "tok_1");

        let skill: opencode_api_types::SkillInfo = serde_json::from_value(json!({
            "id": "demo", "name": "Demo", "description": "d", "autoinvoke": false,
            "path": "/tmp/SKILL.md", "content": "body",
        }))
        .expect("the skill decodes");
        assert_eq!(skill.content, "body");

        let terminal: opencode_api_types::PersistentPtyInfo = serde_json::from_value(json!({
            "id": "pty_1", "title": "T", "command": "/bin/sh", "args": [], "cwd": "/tmp",
            "status": "running", "pid": 1, "sessionID": "ses_1", "userTitle": null,
            "foregroundProcess": null, "size": { "cols": 80, "rows": 24 },
            "output": { "head": 0, "tail": 0 },
        }))
        .expect("the terminal decodes");
        assert_eq!(terminal.status, opencode_api_types::PtyStatus::Running);

        let read: opencode_api_types::PersistentPtyReadResult = serde_json::from_value(json!({
            "ptyID": "pty_1", "title": "T", "cwd": "/tmp", "foregroundProcess": null,
            "screen": { "text": "hi\n", "cols": 80, "rows": 24, "cursor": { "x": 0, "y": 23 } },
        }))
        .expect("the terminal read decodes");
        assert_eq!(read.screen.text, "hi\n");
    }

    /// The skill frontmatter split, the terminal screen window and the escape stripper.
    #[test]
    fn skill_and_terminal_helpers() {
        let (fields, body) = crate::split_frontmatter("---\nname: Demo\ndescription: d\n---\n\nBody\n");
        assert_eq!(fields.get("name").map(String::as_str), Some("Demo"));
        assert_eq!(body, "Body\n");

        assert_eq!(crate::screen_text("a\nb\nc\n", 5, 2), "b\nc\n");
        assert_eq!(crate::strip_ansi("\u{1b}[31mred\u{1b}[0m\r\n"), "red\n");
        assert!(crate::resolve_within(std::path::Path::new("/tmp"), "../etc/passwd").is_none());
    }

    /// The filesystem write response and the change event decode as the client's generated types, and the path
    /// helpers resolve the way the endpoints use them.
    #[test]
    fn fs_write_and_watch_shapes_match_the_generated_types() {
        use opencode_core::event::*;

        let output: opencode_api_types::ExperimentalFileWriteOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp" },
            "data": { "path": "/tmp/x.txt" },
        }))
        .expect("the write response decodes");
        assert_eq!(output.data.path.0, "/tmp/x.txt");

        let sequencer = Sequencer::default();
        let value = filesystem_changed(&sequencer, "/tmp", "x.txt", "change");
        let decoded: opencode_api_types::V2Event =
            serde_json::from_value(value.clone()).expect("the change event decodes");
        assert_eq!(decoded.tag(), "filesystem.changed");

        assert_eq!(crate::resolve_path("/tmp", "a/b"), std::path::PathBuf::from("/tmp/a/b"));
        assert_eq!(crate::resolve_path("/tmp", "/abs"), std::path::PathBuf::from("/abs"));
        let mut query = std::collections::HashMap::new();
        query.insert("location[directory]".to_string(), "/x".to_string());
        assert_eq!(crate::query_directory(&query).as_deref(), Some("/x"));
    }

    /// Blob documents and lists decode as the client's generated types, and the content address is stable.
    #[test]
    fn blob_shapes_match_the_generated_types() {
        let image: opencode_api_types::BlobInfo = serde_json::from_value(json!({
            "type": "image", "id": "a3ad97", "mime": "image/png", "bytes": 17.0, "name": "pic.png",
            "time": { "created": 1.0, "updated": 2.0 },
        }))
        .expect("an image blob decodes");
        assert!(matches!(image, opencode_api_types::BlobInfo::Image(_)));

        let file: opencode_api_types::BlobInfo = serde_json::from_value(json!({
            "type": "file", "id": "7365d3", "mime": "text/markdown", "bytes": 10.0,
            "time": { "created": 1.0, "updated": 2.0 },
        }))
        .expect("a file blob decodes");
        assert!(matches!(file, opencode_api_types::BlobInfo::File(_)));

        let list: opencode_api_types::BlobListResponse = serde_json::from_value(json!({
            "data": [{ "type": "file", "id": "b", "mime": "text/plain", "bytes": 1.0,
                       "time": { "created": 1.0, "updated": 1.0 } }],
            "cursor": { "next": "b" },
        }))
        .expect("the blob list decodes");
        assert_eq!(list.data.len(), 1);

        assert_eq!(crate::blob_id(b"hello").len(), 40);
        assert_eq!(crate::blob_id(b"hello"), crate::blob_id(b"hello"));
        assert_ne!(crate::blob_id(b"hello"), crate::blob_id(b"world"));
        assert_eq!(crate::mime_of(Some("a.png"), b""), "image/png");
        assert_eq!(crate::mime_of(None, &[0x89, b'P', b'N', b'G']), "image/png");
        assert_eq!(crate::mime_of(Some("a.bin"), b"plain"), "application/octet-stream");
        assert!(crate::is_blob_id(&crate::blob_id(b"x")));
        assert!(!crate::is_blob_id("../../etc/passwd"));
    }

    /// Compaction events, the inbox row, automations and jobs decode as the client's generated types.
    #[test]
    fn compaction_automation_and_job_shapes_match_the_generated_types() {
        use opencode_core::event::*;

        let sequencer = Sequencer::default();
        for (value, kind) in [
            (compaction_started(&sequencer, "ses_1", "manual"), "session.compaction.started"),
            (compaction_delta(&sequencer, "ses_1", "hi"), "session.compaction.delta"),
            (compaction_ended(&sequencer, "ses_1", "manual", "flama", "m", "hi"), "session.compaction.ended"),
            (compaction_failed(&sequencer, "ses_1", "manual", "boom"), "session.compaction.failed"),
        ] {
            let decoded: opencode_api_types::V2Event = serde_json::from_value(value.clone())
                .unwrap_or_else(|error| panic!("{kind} does not decode: {error}\n{value}"));
            assert_eq!(decoded.tag(), kind);
        }

        let inbox: opencode_api_types::SessionCompactOutput = serde_json::from_value(json!({
            "id": "msg_1", "sessionID": "ses_1", "time": { "created": 1.0 },
            "type": "compaction", "payload": {}, "delivery": "queue",
        }))
        .expect("the inbox row decodes");
        assert_eq!(inbox.session_id.as_str(), "ses_1");

        let automation: opencode_api_types::AutomationInfo = serde_json::from_value(json!({
            "id": "aut_1", "name": "tick", "projectID": "prj_1", "sessionID": "ses_1",
            "directory": "/tmp", "trigger": { "type": "every", "every": "2 seconds" }, "tz": "UTC",
            "action": { "type": "shell", "command": "echo tick" }, "status": "active",
            "runCount": 2, "lastOutcome": "fired", "lastOutput": "tick\n",
            "nextDueAt": 123.0, "time": { "created": 1.0, "updated": 2.0 },
        }))
        .expect("the automation decodes");
        assert_eq!(automation.name, "tick");
        assert_eq!(automation.run_count, 2);

        let job: opencode_api_types::JobInfo = serde_json::from_value(json!({
            "kind": "shell", "id": "sh_1", "sessionID": "ses_1", "status": "running",
            "time": { "started": 1.0 }, "shellID": "sh_1", "command": "sleep 1",
        }))
        .expect("the job decodes");
        assert!(matches!(job, opencode_api_types::JobInfo::Shell(_)));
    }

    /// The synthetic and move events, the synthetic inbox row and the stored synthetic message decode as the client's
    /// generated types.
    #[test]
    fn synthetic_and_moved_shapes_match_the_generated_types() {
        use opencode_core::event::*;

        let sequencer = Sequencer::default();
        for (value, kind) in [
            (session_synthetic(&sequencer, "ses_1", "hi", Some("d"), None), "session.synthetic"),
            (session_moved(&sequencer, "ses_1", "/tmp", "prj_1"), "session.moved"),
        ] {
            let decoded: opencode_api_types::V2Event = serde_json::from_value(value.clone())
                .unwrap_or_else(|error| panic!("{kind} does not decode: {error}\n{value}"));
            assert_eq!(decoded.tag(), kind);
        }

        let inbox: opencode_api_types::SessionSyntheticOutput = serde_json::from_value(json!({
            "id": "msg_1", "sessionID": "ses_1", "time": { "created": 1.0 }, "type": "synthetic",
            "payload": { "text": "hi", "description": "d" }, "delivery": "queue",
        }))
        .expect("the inbox row decodes");
        assert_eq!(inbox.session_id.as_str(), "ses_1");

        let stored = opencode_core::message::Message::synthetic("msg_1".into(), "hi".into(), None, None).to_value();
        let decoded: opencode_api_types::SessionMessageInfo =
            serde_json::from_value(stored).expect("the stored synthetic message decodes");
        assert!(matches!(decoded, opencode_api_types::SessionMessageInfo::Synthetic(_)));
    }

    /// The MCP catalog, the command list and the prompt helpers decode and behave as the endpoints use them.
    #[test]
    fn mcp_and_command_shapes_match_the_generated_types() {
        let catalog: opencode_api_types::McpResourceCatalogOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp" },
            "data": {
                "resources": [{ "server": "fake", "name": "readme", "uri": "mem://readme",
                                "mimeType": "text/plain" }],
                "templates": [{ "server": "fake", "name": "item", "uriTemplate": "mem://item/{id}" }],
            },
        }))
        .expect("the catalog decodes");
        assert_eq!(catalog.data.resources.len(), 1);
        assert_eq!(catalog.data.templates[0].uri_template, "mem://item/{id}");

        let commands: opencode_api_types::CommandListOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp" },
            "data": [{ "name": "fake:greet", "description": "Greet someone" }],
        }))
        .expect("the command list decodes");
        assert_eq!(commands.data[0].name, "fake:greet");

        let definition = json!({ "arguments": [{ "name": "who", "required": true }] });
        assert_eq!(crate::mcp_prompt_arguments(Some(&definition), "Bob"), json!({ "who": "Bob" }));
        assert_eq!(crate::mcp_prompt_arguments(None, "x"), json!({ "input": "x" }));
        let expanded = json!({ "messages": [{ "content": { "type": "text", "text": "Hello Bob" } }] });
        assert_eq!(crate::mcp_prompt_text(&expanded), "Hello Bob");
    }

    /// The terminal snapshot, connect token and handoff decode as the client's generated types.
    #[test]
    fn terminal_socket_shapes_match_the_generated_types() {
        let info = json!({
            "id": "pty_1", "title": "T", "command": "/bin/sh", "args": [], "cwd": "/tmp",
            "status": "running", "pid": 1, "sessionID": "ses_1", "userTitle": null,
            "foregroundProcess": null, "size": { "cols": 80, "rows": 24 },
            "output": { "head": 0, "tail": 0 },
        });
        let snapshot: opencode_api_types::PersistentPtySnapshot = serde_json::from_value(json!({
            "info": info,
            "text": "snap\n",
            "checkpoint": "c25hcAo=",
            "cursor": { "x": 0, "y": 23 },
        }))
        .expect("the snapshot decodes");
        assert_eq!(snapshot.text, "snap\n");

        let token: opencode_api_types::ExperimentalPersistentPtyConnectTokenOutput =
            serde_json::from_value(json!({ "ticket": "tkt_1", "expires_in": 300 })).expect("the token decodes");
        assert_eq!(token.expires_in, 300);

        let handoff: opencode_api_types::ExperimentalPersistentPtyHandoffOutput =
            serde_json::from_value(json!({ "handoff": null })).expect("the handoff decodes");
        assert!(handoff.handoff.is_none());
    }

    /// The session-less `Pty` shape and its list decode as the client's generated types.
    #[test]
    fn pty_shapes_match_the_generated_types() {
        let pty: opencode_api_types::Pty = serde_json::from_value(json!({
            "id": "pty_1", "title": "T", "command": "/bin/sh", "args": [], "cwd": "/tmp",
            "status": "running", "pid": 1,
        }))
        .expect("the terminal decodes");
        assert_eq!(pty.status, opencode_api_types::PtyStatus::Running);

        let list: opencode_api_types::PtyListOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp" },
            "data": [{ "id": "pty_1", "title": "T", "command": "/bin/sh", "args": [], "cwd": "/tmp",
                        "status": "exited", "pid": 1, "exitCode": 0 }],
        }))
        .expect("the terminal list decodes");
        assert_eq!(list.data.len(), 1);
    }

    /// Context, form and permission documents decode as the client's generated types.
    #[test]
    fn context_form_and_permission_shapes_match_the_generated_types() {
        let context: opencode_api_types::SessionContextOutput = serde_json::from_value(json!([
            { "id": "msg_1", "time": { "created": 1.0 }, "type": "user", "text": "hi" },
        ]))
        .expect("the context decodes");
        assert_eq!(context.len(), 1);

        let form: opencode_api_types::FormInfo = serde_json::from_value(json!({
            "id": "frm_1", "sessionID": "ses_1", "title": "Continue?",
            "fields": [{ "type": "string", "key": "answer" }],
        }))
        .expect("the form decodes");
        assert_eq!(form.title, "Continue?");

        let detail: opencode_api_types::FormDetail = serde_json::from_value(json!({
            "id": "frm_1", "sessionID": "ses_1", "title": "Continue?",
            "fields": [{ "type": "string", "key": "answer" }],
            "state": { "status": "pending" },
        }))
        .expect("the form detail decodes");
        assert_eq!(
            detail.state,
            opencode_api_types::FormState::Pending(opencode_api_types::FormStatePending {
                status: opencode_api_types::tag::Pending
            })
        );

        let created: opencode_api_types::PermissionCreateOutput =
            serde_json::from_value(json!({ "id": "per_1", "effect": "ask" })).expect("the effect decodes");
        assert_eq!(created.effect, opencode_api_types::PermissionEffect::Ask);

        let request: opencode_api_types::PermissionRequest = serde_json::from_value(json!({
            "id": "per_1", "sessionID": "ses_1", "action": "bash", "resources": ["ls"],
        }))
        .expect("the request decodes");
        assert_eq!(request.action, "bash");
    }

    /// Integration documents and OAuth attempts decode as the client's generated types.
    #[test]
    fn integration_shapes_match_the_generated_types() {
        let info: opencode_api_types::IntegrationInfo = serde_json::from_value(json!({
            "id": "flama",
            "name": "Flama AI",
            "methods": [{ "type": "key", "label": "API key" }],
            "connections": [{
                "type": "credential", "id": "crd_1", "label": "int key", "method": "key",
                "status": { "status": "connected", "message": "" },
            }],
        }))
        .expect("the integration decodes");
        assert_eq!(info.id.as_str(), "flama");
        assert_eq!(info.methods.len(), 1);
        assert_eq!(info.connections.len(), 1);

        let attempt: opencode_api_types::IntegrationAttempt = serde_json::from_value(json!({
            "attemptID": "att_1", "url": "https://example.com/oauth", "instructions": "Paste the code",
            "mode": "auto", "time": { "created": 1.0, "expires": 2.0 },
        }))
        .expect("the attempt decodes");
        assert_eq!(attempt.attempt_id.as_str(), "att_1");

        let started: opencode_api_types::IntegrationOauthConnectOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp" }, "data": attempt,
        }))
        .expect("the connect output decodes");
        assert_eq!(started.data.mode, opencode_api_types::IntegrationAttemptMode::Auto);
    }

    /// A discovered wellknown integration, an MCP client ticket and the browser tunnel body decode as generated types.
    #[test]
    fn wellknown_client_token_and_tunnel_shapes_match_the_generated_types() {
        let info: opencode_api_types::IntegrationInfo = serde_json::from_value(json!({
            "id": "https://mcp.example.test",
            "name": "Example MCP",
            "metadata": { "source": "wellknown" },
            "methods": [{ "id": "oauth", "type": "oauth", "label": "OAuth" }],
            "connections": [],
        }))
        .expect("the discovered integration decodes");
        assert_eq!(info.id.as_str(), "https://mcp.example.test");
        assert_eq!(info.methods.len(), 1);

        let token: opencode_api_types::ExperimentalMcpClientTokenOutput = serde_json::from_value(json!({
            "location": { "directory": "/tmp/project" },
            "data": { "ticket": "mcp_1", "expires_in": 60 },
        }))
        .expect("the client token decodes");
        assert_eq!(token.data.ticket, "mcp_1");
        assert_eq!(token.location.directory.as_str(), "/tmp/project");

        let tunnel: bool = serde_json::from_value(json!(false)).expect("the tunnel body is a boolean");
        assert!(!tunnel);
    }

    /// Stats, transfer, instruction, log and skill documents decode as the client's generated types.
    #[test]
    fn experimental_session_shapes_match_the_generated_types() {
        use opencode_core::event::*;

        let stats: opencode_api_types::SessionStatsInfo = serde_json::from_value(json!({
            "range": { "from": 1.0, "to": 2.0 },
            "sessions": 80, "subagents": 0, "prompts": 55, "steps": 56,
            "tokens": { "input": 0.0, "output": 0.0, "reasoning": 0.0, "cache": { "read": 0.0, "write": 0.0 } },
            "cost": 0.0, "tools": { "mode": "none" }, "activeDays": 1, "streak": 1,
            "activity": [{ "date": "2026-12-01", "steps": 56 }],
            "models": [],
        }))
        .expect("the stats decode");
        assert_eq!(stats.sessions, 80);

        let transfer: opencode_api_types::SessionTransferData = serde_json::from_value(json!({
            "info": {
                "id": "ses_1", "projectID": "prj_1", "cost": 0.0,
                "tokens": { "input": 0.0, "output": 0.0, "reasoning": 0.0,
                            "cache": { "read": 0.0, "write": 0.0 } },
                "time": { "created": 1.0, "updated": 2.0 },
                "location": { "directory": "/tmp" },
            },
            "messages": [{ "type": "user", "id": "msg_1", "time": { "created": 1.0 }, "text": "hi" }],
        }))
        .expect("the transfer decodes");
        assert_eq!(transfer.messages.len(), 1);

        let entry: opencode_api_types::InstructionEntryInfo =
            serde_json::from_value(json!({ "key": "style", "value": { "tone": "brief" } }))
                .expect("the instruction decodes");
        assert_eq!(entry.key.as_str(), "style");

        let log: opencode_api_types::SessionLogItem =
            serde_json::from_value(json!({ "type": "log.synced", "aggregateID": "ses_1", "seq": 0 }))
                .expect("the log marker decodes");
        assert!(matches!(log, opencode_api_types::SessionLogItem::LogSynced(_)));

        let value = session_skill_activated(&Sequencer::default(), "ses_1", "demo", "Demo", "text");
        let decoded: opencode_api_types::V2Event = serde_json::from_value(value).expect("the skill event decodes");
        assert_eq!(decoded.tag(), "session.skill.activated");
    }

    /// The prompt inbox row and the four inbox events decode as the client's generated types.
    #[test]
    fn inbox_shapes_match_the_generated_types() {
        use opencode_core::event::*;

        let row: opencode_api_types::SessionPromptOutput = serde_json::from_value(json!({
            "id": "msg_1", "sessionID": "ses_1", "time": { "created": 1.0 }, "type": "user",
            "payload": { "text": "hi" }, "delivery": "queue",
        }))
        .expect("the inbox row decodes");
        assert_eq!(row.delivery, opencode_api_types::SessionInboxDelivery::Queue);
        assert_eq!(row.payload.text, "hi");

        let sequencer = Sequencer::default();
        let item = json!({ "type": "user", "payload": { "text": "hi" }, "delivery": "queue" });
        for (value, kind) in [
            (inbox_enqueued(&sequencer, "ses_1", "msg_1", &item), "session.inbox.enqueued"),
            (inbox_delivered(&sequencer, "ses_1", "msg_1"), "session.inbox.delivered"),
            (inbox_cancelled(&sequencer, "ses_1", "msg_1"), "session.inbox.cancelled"),
            (inbox_delivery_changed(&sequencer, "ses_1", "msg_1", "steer"), "session.inbox.delivery.changed"),
        ] {
            let decoded: opencode_api_types::V2Event = serde_json::from_value(value.clone())
                .unwrap_or_else(|error| panic!("{kind} does not decode: {error}\n{value}"));
            assert_eq!(decoded.tag(), kind);
        }
    }

    /// Usage limits, flags and artifact documents decode as the client's generated types.
    #[test]
    fn usage_flag_and_artifact_shapes_match_the_generated_types() {
        let usage: opencode_api_types::ExperimentalUsageLimitsOutput =
            serde_json::from_value(json!({ "location": { "directory": "/tmp" }, "data": null }))
                .expect("the limits decode");
        assert!(usage.data.is_none());

        let flags: opencode_api_types::ExperimentalFlagGetOutput =
            serde_json::from_value(json!({ "location": { "directory": "/tmp" }, "data": {} }))
                .expect("the flags decode");
        assert!(flags.data.is_empty());

        let provider: opencode_api_types::ArtifactProvider = serde_json::from_value(json!({
            "id": "local", "name": "Local", "capabilities": ["static"], "default": true,
        }))
        .expect("the provider decodes");
        assert!(provider.default);

        let info = json!({
            "id": "art_1", "provider": "local", "title": "Demo", "entry": "index.html",
            "url": "/api/experimental/artifacts/art_1/view/index.html",
            "time": { "created": 1.0, "updated": 2.0 },
        });
        let decoded: opencode_api_types::ArtifactInfo =
            serde_json::from_value(info.clone()).expect("the artifact decodes");
        assert_eq!(decoded.title, "Demo");

        let content: opencode_api_types::ArtifactContent =
            serde_json::from_value(json!({ "info": info, "files": { "index.html": "<h1>hi</h1>" } }))
                .expect("the artifact content decodes");
        assert_eq!(content.files.get("index.html").map(String::as_str), Some("<h1>hi</h1>"));
    }

    /// Generate and voice documents decode as the client's generated types.
    #[test]
    fn generate_and_voice_shapes_match_the_generated_types() {
        let text: opencode_api_types::ExperimentalGenerateTextOutput =
            serde_json::from_value(json!({ "text": "Hello there." })).expect("the text decodes");
        assert_eq!(text.text, "Hello there.");

        let decisions: opencode_api_types::GenerateDecisionResult = serde_json::from_value(json!({
            "answers": [{ "type": "predicate", "name": "is_about_rust", "probability": 0.99 }],
            "cost": 0.0,
            "tokens": { "input": 0.0, "output": 1.0 },
        }))
        .expect("the decisions decode");
        assert_eq!(decisions.answers.len(), 1);

        let video: opencode_api_types::GenerateVideoJob =
            serde_json::from_value(json!({ "id": "vid_1", "status": "running" })).expect("the video job decodes");
        assert!(matches!(video, opencode_api_types::GenerateVideoJob::Running(_)));

        let voice: opencode_api_types::ExperimentalVoiceModelsOutput =
            serde_json::from_value(json!({ "models": [], "default": null })).expect("the voice models decode");
        assert!(voice.models.is_empty());
    }

    /// Machine, push and space documents decode as the client's generated types.
    #[test]
    fn machine_push_and_space_shapes_match_the_generated_types() {
        let machines: Vec<opencode_api_types::MachineInfo> = serde_json::from_value(json!([
            { "id": "laptop", "status": { "type": "unpaired" } }
        ]))
        .expect("the machines decode");
        assert_eq!(machines[0].id, "laptop");

        let invite: opencode_api_types::MachineInvite = serde_json::from_value(json!({
            "name": "laptop",
            "join": "opencode://connect/mch_1",
            "expires": 1,
            "reach": [{ "type": "url", "url": "https://example.com" }],
        }))
        .expect("the invite decodes");
        assert_eq!(invite.name, "laptop");

        let device: opencode_api_types::PushDevice = serde_json::from_value(json!({
            "id": "dev1", "name": "phone", "platform": "android", "expiresAt": 1,
            "settings": { "default": "all" }, "paused": false,
            "sessions": {}, "time": { "created": 1, "updated": 1 },
        }))
        .expect("the device decodes");
        assert_eq!(device.name, "phone");

        let info: opencode_api_types::PushInfo = serde_json::from_value(json!({
            "settings": { "paused": false },
            "devices": [],
            "sessions": {},
        }))
        .expect("the push info decodes");
        assert!(info.devices.is_empty());

        let written: opencode_api_types::ExperimentalSpaceWriteOutput = serde_json::from_value(json!({
            "spaces": [{ "space": "notes", "revision": 1, "cursor": "spc_1:1" }],
        }))
        .expect("the writes decode");
        assert_eq!(written.spaces.len(), 1);

        let synced: opencode_api_types::ExperimentalSpaceSyncOutput = serde_json::from_value(json!({
            "pages": [{
                "type": "snapshot", "space": "notes", "epoch": "spc_1",
                "revision": 1, "entries": [{ "key": "k", "value": "v" }], "cursor": "spc_1:1",
            }],
        }))
        .expect("the snapshots decode");
        assert_eq!(synced.pages.len(), 1);
    }

    #[test]
    fn a_tool_part_matches_the_generated_type() {
        let transcript = r#"{"data":[{"id":"msg_2","time":{"created":1.0,"completed":2.0},"type":"assistant","agent":"build","model":{"id":"m","providerID":"flama"},"content":[
            {"type":"tool","id":"call_1","name":"read","state":{"status":"completed","input":{"path":"a.rs"},"content":[{"type":"text","text":"fn main(){}"}]},"time":{"created":1.0,"completed":2.0}}
        ]}],"cursor":{}}"#;
        let decoded: opencode_api_types::MessageListOutput = serde_json::from_str(transcript).expect("decodes");
        let opencode_api_types::SessionMessageInfo::Assistant(assistant) = &decoded.data[0] else {
            panic!("assistant")
        };
        assert!(matches!(assistant.content[0], opencode_api_types::SessionMessageAssistantContentItem::Tool(_)));
    }
}

/// Test-only construction of an `App`, shared by the server's end-to-end tests.
#[cfg(test)]
pub(crate) mod fixtures {
    use super::*;

    /// An app over `directory` with `config` and an explicit `LspManager`.
    pub(crate) fn test_app_with_lsp(
        directory: &std::path::Path,
        config: opencode_core::Config,
        lsp: Arc<opencode_core::lsp::LspManager>,
    ) -> Shared {
        let (bus, _) = tokio::sync::broadcast::channel(512);
        let catalog = std::fs::read_to_string(directory.join("catalog.json"))
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_else(|| json!({}));
        let mut registry = integration_registry::Registry::new(
            &catalog,
            &integration_registry::load_config(directory),
            integration_registry::env,
        );
        registry.configured(&config);
        Arc::new(App {
            store: Store::open(directory.join("sessions.db")).expect("store"),
            session_environments: std::sync::Mutex::new(HashMap::new()),
            config: std::sync::RwLock::new(config),
            integration_registry: std::sync::RwLock::new(registry),
            config_directory: directory.to_path_buf(),
            project: std::sync::Mutex::new(None),
            directory: directory.to_string_lossy().into_owned(),
            port: 0,
            remote_url: Arc::new(std::sync::RwLock::new(None)),
            bus,
            sequencer: Arc::new(opencode_core::event::Sequencer::default()),
            turns: std::sync::Mutex::new(HashMap::new()),
            permissions: std::sync::Mutex::new(HashMap::new()),
            saved: std::sync::Mutex::new(Vec::new()),
            allowed: std::sync::Mutex::new(std::collections::HashSet::new()),
            http: opencode_core::provider::client(),
            models_dev: std::sync::RwLock::new(Arc::new(opencode_core::models_dev::Catalog::new(
                directory.join("models.dev.json"),
            ))),
            mcp: tokio::sync::Mutex::new(McpState::default()),
            shells: std::sync::Mutex::new(load_shells(&directory.join("shells.json"))),
            shells_file: directory.join("shells.json"),
            credentials: std::sync::Mutex::new(load_credentials(&directory.join("credentials.json"))),
            credentials_file: directory.join("credentials.json"),
            pairings: std::sync::Mutex::new(HashMap::new()),
            ptys: std::sync::Mutex::new(HashMap::new()),
            pty_state_dir: directory.join("ptys"),
            snapshot_dir: directory.join("snapshots"),
            rpc_bridge: std::sync::Mutex::new(None),
            vault: std::sync::Mutex::new(None),
            vault_socket: directory.join("pty-vault.sock"),
            watches: std::sync::Mutex::new(HashMap::new()),
            blob_dir: directory.join("blobs"),
            automations: std::sync::Mutex::new(load_automations(&directory.join("automations.json"))),
            automations_file: directory.join("automations.json"),
            pty_tickets: std::sync::Mutex::new(HashMap::new()),
            forms: std::sync::Mutex::new(HashMap::new()),
            permission_requests: std::sync::Mutex::new(HashMap::new()),
            instructions: std::sync::Mutex::new(HashMap::new()),
            inbox: std::sync::Mutex::new(HashMap::new()),
            shell_override: std::sync::Mutex::new(None),
            artifacts: std::sync::Mutex::new(HashMap::new()),
            machines: std::sync::Mutex::new(HashMap::new()),
            push: std::sync::Mutex::new(PushState::default()),
            spaces: std::sync::Mutex::new(HashMap::new()),
            space_subscriptions: std::sync::Mutex::new(HashMap::new()),
            wellknown: std::sync::Mutex::new(Vec::new()),
            mcp_tickets: std::sync::Mutex::new(HashMap::new()),
            lsp,
            oauth_attempts: std::sync::Mutex::new(load_oauth_attempts(&directory.join("oauth_attempts.json"))),
            oauth_attempts_file: directory.join("oauth_attempts.json"),
            command_attempts: std::sync::Mutex::new(HashMap::new()),
            browser_tunnels: std::sync::Mutex::new(HashMap::new()),
            browser_attachments: std::sync::Mutex::new(HashMap::new()),
            video_jobs: std::sync::Mutex::new(HashMap::new()),
            goals: std::sync::Mutex::new(load_goals(&directory.join("goals.json"))),
            goals_file: directory.join("goals.json"),
        })
    }

    pub(crate) fn test_app_with(directory: &std::path::Path, config: opencode_core::Config) -> Shared {
        test_app_with_lsp(directory, config, opencode_core::lsp::shared())
    }

    pub(crate) fn test_app(directory: &std::path::Path) -> Shared {
        test_app_with(directory, opencode_core::Config::default())
    }
}

#[cfg(test)]
mod media_tests;

#[cfg(test)]
mod builtins_tests;

#[cfg(test)]
mod video_tests;

#[cfg(test)]
mod goal_tests;

#[cfg(test)]
mod credential_tests;

#[cfg(test)]
mod integration_registry_endpoint_tests;
#[cfg(test)]
mod integration_registry_tests;

#[cfg(test)]
mod integration_registry_persistence_tests;

#[cfg(test)]
mod automation_tests;

#[cfg(test)]
mod oauth_attempt_tests;

#[cfg(test)]
mod pty_restart_tests;

#[cfg(test)]
mod durable_tests;

#[cfg(test)]
mod session_environment_tests;

#[cfg(test)]
mod workspace_snapshot_tests;

#[cfg(test)]
mod rpc_bridge_tests;

#[cfg(test)]
mod pty_socket {
    use super::*;
    use crate::fixtures::test_app;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio_tungstenite::tungstenite::Message as ClientMessage;

    #[test]
    fn replay_cursors_past_the_end_do_not_panic_or_overflow() {
        let mut replay = PtyReplay::default();
        replay.push(b"hello");
        assert_eq!(replay.since(3), (b"lo".to_vec(), 0, 5, false));
        assert_eq!(replay.since(5), (Vec::new(), 0, 5, false));
        assert_eq!(replay.since(6), (Vec::new(), 0, 5, false));
        assert_eq!(replay.since(u64::MAX), (Vec::new(), 0, 5, false));
        replay.push(&vec![b'x'; PTY_REPLAY_BYTES]);
        assert!(replay.since(u64::MAX).0.is_empty());
        assert!(replay.since(0).3);
    }

    async fn next_frame<S>(socket: &mut S) -> ClientMessage
    where
        S: futures_util::Stream<Item = Result<ClientMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
    {
        tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
            .await
            .expect("a frame before the timeout")
            .expect("a frame")
            .expect("a frame without an error")
    }

    async fn text_until<S>(socket: &mut S, needle: &str) -> String
    where
        S: futures_util::Stream<Item = Result<ClientMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
    {
        let mut seen = String::new();
        loop {
            match next_frame(socket).await {
                ClientMessage::Text(text) => {
                    seen.push_str(&text);
                    if seen.contains(needle) {
                        return seen;
                    }
                }
                ClientMessage::Binary(bytes) => {
                    seen.push_str(&String::from_utf8_lossy(&bytes));
                    if seen.contains(needle) {
                        return seen;
                    }
                }
                ClientMessage::Close(_) => panic!("the terminal closed before {needle:?}: {seen:?}"),
                _ => {}
            }
        }
    }

    /// Stops a test terminal even when an assertion panics, so the runtime can shut down.
    struct KillOnDrop(Shared, String);

    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let removed = self.0.ptys.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&self.1);
            if let Some(mut record) = removed
                && let Some(child) = record.child.as_mut()
            {
                let _ = child.start_kill();
            }
        }
    }

    /// A socket redeems its ticket, replays the scrollback, carries input and resize frames, and closes on delete.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_terminal_socket_replays_and_carries_input_and_resize() {
        let directory = std::env::temp_dir().join(format!("opencode-pty-{}", opencode_core::session::id("test")));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let app = test_app(&directory);
        let mut events = app.bus.subscribe();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let http = opencode_api::transport::client_builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .expect("http client");
        let base = format!("http://127.0.0.1:{port}");
        let created: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/pty"))
                .json(&json!({ "command": "/bin/sh", "args": [], "title": "socket test" })),
        )
        .await
        .expect("create")
        .json()
        .await
        .expect("json");
        let id = created["data"]["id"].as_str().expect("id").to_string();
        let _guard = KillOnDrop(app.clone(), id.clone());

        let created_event = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Ok(event) = events.recv().await
                    && event["type"] == json!("pty.created")
                {
                    return event;
                }
            }
        })
        .await
        .expect("pty.created");
        assert_eq!(created_event["data"]["info"]["id"], json!(id));

        let token: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/pty/{id}/connect-token")))
            .await
            .expect("token")
            .json()
            .await
            .expect("json");
        let ticket = token["data"]["ticket"].as_str().expect("ticket").to_string();

        let url = format!(
            "ws://127.0.0.1:{port}/api/experimental/persistent-pty/{id}/connect?ticket={ticket}&input_protocol=1&attachment_id=att_1"
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.expect("socket");
        let attached = match next_frame(&mut socket).await {
            ClientMessage::Text(text) => serde_json::from_str::<Value>(&text).expect("attached json"),
            other => panic!("expected the attached frame, got {other:?}"),
        };
        assert_eq!(attached["type"], json!("attached"));
        assert_eq!(attached["attachmentID"], json!("att_1"));
        assert_eq!(attached["inputProtocol"], json!(1));

        let mut frame = vec![1u8];
        frame.extend_from_slice(&80u16.to_be_bytes());
        frame.extend_from_slice(&24u16.to_be_bytes());
        frame.extend_from_slice(b"echo got:ping\n");
        socket.send(ClientMessage::Binary(frame.into())).await.expect("input");
        let output = text_until(&mut socket, "got:ping").await;
        assert!(output.contains("got:ping"));

        let mut resize = vec![0u8];
        resize.extend_from_slice(&100u16.to_be_bytes());
        resize.extend_from_slice(&30u16.to_be_bytes());
        socket.send(ClientMessage::Binary(resize.into())).await.expect("resize");
        let resized = text_until(&mut socket, "\"resized\"").await;
        assert!(resized.contains("\"cols\":100") || resized.contains("\"cols\": 100"), "{resized}");

        let info: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/persistent-pty/{id}")))
                .await
                .expect("get")
                .json()
                .await
                .expect("json");
        assert_eq!(info["data"]["size"]["cols"], json!(100));
        assert_eq!(info["data"]["size"]["rows"], json!(30));

        // The ticket is single-use and bound to this terminal.
        assert!(tokio_tungstenite::connect_async(&url).await.is_err());

        let status =
            opencode_api::transport::fetch(http.delete(format!("{base}/api/pty/{id}"))).await.expect("delete").status();
        assert_eq!(status, reqwest::StatusCode::NO_CONTENT);
        let deleted = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Ok(event) = events.recv().await
                    && event["type"] == json!("pty.deleted")
                {
                    return event;
                }
            }
        })
        .await
        .expect("pty.deleted");
        assert_eq!(deleted["data"]["id"], json!(id));

        let _ = socket.close(None).await;
        let _ = std::fs::remove_dir_all(&directory);
    }
}

#[cfg(test)]
mod session_snapshots {
    use super::*;
    use crate::fixtures::test_app_with;
    use serde_json::json;

    /// A provider that answers every completion with the same two-token SSE stream.
    async fn mock_provider() -> u16 {
        async fn completions() -> Response {
            let body = concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
                "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], body).into_response()
        }
        let router = Router::new().route("/chat/completions", axum::routing::post(completions));
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        port
    }

    /// A finished turn leaves step snapshots; restoring one reloads the transcript it captured.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_snapshots_the_transcript_and_a_snapshot_restores_it() {
        let provider = mock_provider().await;
        let directory = std::env::temp_dir().join(format!("opencode-snapshot-{}", opencode_core::session::id("test")));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let config = opencode_core::Config::parse(&format!(
            r#"{{ "providers": {{ "mock": {{
                 "name": "Mock Provider",
                 "settings": {{ "baseURL": "http://127.0.0.1:{provider}", "apiKey": "k" }},
                 "models": {{ "m": {{ "name": "M" }} }}
            }} }} }}"#
        ));
        let app = test_app_with(&directory, config);
        let mut events = app.bus.subscribe();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let http = opencode_api::transport::client_builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .expect("http client");
        let base = format!("http://127.0.0.1:{port}");

        let created: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/session")).json(&json!({
            "model": { "id": "m", "providerID": "mock" },
            "title": "snapshot test",
        })))
        .await
        .expect("create")
        .json()
        .await
        .expect("json");
        let id = created["data"]["id"].as_str().expect("id").to_string();

        let prompted = opencode_api::transport::fetch(
            http.post(format!("{base}/api/session/{id}/prompt")).json(&json!({ "text": "Say hi." })),
        )
        .await
        .expect("prompt");
        assert_eq!(prompted.status(), reqwest::StatusCode::OK);

        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Ok(event) = events.recv().await
                    && event["type"] == json!("session.idle")
                {
                    break;
                }
            }
        })
        .await
        .expect("session.idle");

        let listed: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/snapshot")))
            .await
            .expect("snapshots")
            .json()
            .await
            .expect("json");
        let snapshots = listed["data"].as_array().expect("a snapshot list");
        assert!(snapshots.len() >= 2, "a turn captures its start and its step: {snapshots:?}");
        assert!(snapshots.iter().any(|snapshot| snapshot["step"] == json!(0)));
        let last = snapshots.last().expect("the final step");
        assert!(last.get("messages").is_none(), "the list omits transcripts");

        let snapshot_id = last["id"].as_str().expect("snapshot id").to_string();
        let detail: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/snapshot/{snapshot_id}")))
                .await
                .expect("snapshot")
                .json()
                .await
                .expect("json");
        let captured = detail["data"]["messages"].as_array().expect("captured messages").clone();
        assert!(captured.len() >= 2, "the snapshot holds the turn: {captured:?}");
        assert!(
            captured.iter().any(|message| message["type"] == json!("assistant") && message.to_string().contains("hi"))
        );

        // A message added after the snapshot disappears when the snapshot is restored.
        let current: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/context")))
            .await
            .expect("context")
            .json()
            .await
            .expect("json");
        let current_len = current["data"].as_array().map(Vec::len).expect("messages");
        app.store.append(&id, opencode_core::message::Message::user("later".to_string())).await.expect("append");
        let before: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/context")))
            .await
            .expect("context")
            .json()
            .await
            .expect("json");
        assert_eq!(before["data"].as_array().map(Vec::len), Some(current_len + 1));

        let restored = opencode_api::transport::fetch(
            http.post(format!("{base}/api/session/{id}/snapshot/{snapshot_id}/restore")),
        )
        .await
        .expect("restore");
        assert_eq!(restored.status(), reqwest::StatusCode::NO_CONTENT);
        let after: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/context")))
            .await
            .expect("context")
            .json()
            .await
            .expect("json");
        let after = after["data"].as_array().cloned().expect("messages");
        assert_eq!(after.len(), captured.len());
        assert!(!after.iter().any(|message| message.to_string().contains("later")));
        assert!(after.iter().any(|message| message.to_string().contains("hi")));

        let missing =
            opencode_api::transport::fetch(http.post(format!("{base}/api/session/{id}/snapshot/snp_missing/restore")))
                .await
                .expect("restore");
        assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);
        let _ = std::fs::remove_dir_all(&directory);
    }
}

#[cfg(test)]
mod mcp_remote {
    use super::*;
    use crate::fixtures::test_app;
    use serde_json::json;

    /// A streamable-HTTP MCP server: JSON replies, a session header, and the tool set the add endpoint caches.
    async fn mock_mcp() -> u16 {
        use axum::Json;
        use axum::Router;
        use axum::http::{HeaderMap, HeaderValue, StatusCode};
        use axum::response::{IntoResponse, Response};
        use axum::routing::post;

        async fn handler(headers: HeaderMap, Json(message): Json<Value>) -> Response {
            if headers.get("x-token").and_then(|value| value.to_str().ok()) != Some("t") {
                return (StatusCode::UNAUTHORIZED, "missing token").into_response();
            }
            let method = message["method"].as_str().unwrap_or_default();
            if method == "initialize" {
                let mut response = Json(json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "result": { "protocolVersion": "2024-11-05", "capabilities": { "tools": {} },
                                "serverInfo": { "name": "remote-fake", "version": "1" } }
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
            match method {
                "tools/list" => Json(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "tools": [{ "name": "echo", "description": "Echo text",
                                            "inputSchema": { "type": "object" } }] }
                }))
                .into_response(),
                "tools/call" => Json(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "content": [{ "type": "text",
                        "text": format!("echoed: {}", message["params"]["arguments"]["text"].as_str().unwrap_or_default()) }] }
                }))
                .into_response(),
                "resources/list" => Json(json!({ "jsonrpc": "2.0", "id": message["id"], "result": { "resources": [] } }))
                    .into_response(),
                "resources/templates/list" => {
                    Json(json!({ "jsonrpc": "2.0", "id": message["id"], "result": { "resourceTemplates": [] } }))
                        .into_response()
                }
                _ => Json(json!({ "jsonrpc": "2.0", "id": message["id"], "result": {} })).into_response(),
            }
        }

        let router = Router::new().route("/mcp", post(handler));
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        port
    }

    /// Adding a remote server through the API connects it, caches its tools, and lets a turn call them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_remote_mcp_server_is_added_connected_and_called() {
        let port = mock_mcp().await;
        let directory = std::env::temp_dir().join(format!("opencode-mcp-{}", opencode_core::session::id("test")));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let app = test_app(&directory);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port_server = listener.local_addr().expect("address").port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let http = opencode_api::transport::client_builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .expect("http client");
        let base = format!("http://127.0.0.1:{port_server}");

        let added =
            opencode_api::transport::fetch(http.put(format!("{base}/api/experimental/mcp/remote")).json(&json!({
                "config": {
                    "type": "remote",
                    "url": format!("http://127.0.0.1:{port}/mcp"),
                    "headers": { "x-token": "t" },
                }
            })))
            .await
            .expect("add");
        assert_eq!(added.status(), reqwest::StatusCode::NO_CONTENT);

        let listed: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/mcp")))
            .await
            .expect("list")
            .json()
            .await
            .expect("json");
        assert!(
            listed["data"]
                .as_array()
                .map(|servers| servers.iter().any(|server| server["name"] == json!("remote")))
                .unwrap_or(false),
            "{listed}"
        );

        let status_tag = &listed["data"][0]["status"]["status"];
        assert_eq!(status_tag, &json!("connected"), "{listed}");

        let output = app
            .call_mcp("mcp__remote__echo", json!({ "text": "hi" }))
            .await
            .expect("the server is connected")
            .expect("the call succeeds");
        assert_eq!(output, "echoed: hi");

        let disconnected =
            opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/mcp/remote/disconnect")))
                .await
                .expect("disconnect");
        assert_eq!(disconnected.status(), reqwest::StatusCode::NO_CONTENT);
        let while_off: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/mcp")))
            .await
            .expect("list")
            .json()
            .await
            .expect("json");
        assert_eq!(while_off["data"][0]["status"]["status"], json!("disabled"), "{while_off}");

        let reconnected =
            opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/mcp/remote/connect")))
                .await
                .expect("connect");
        assert_eq!(reconnected.status(), reqwest::StatusCode::NO_CONTENT);
        let while_on: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/mcp")))
            .await
            .expect("list")
            .json()
            .await
            .expect("json");
        assert_eq!(while_on["data"][0]["status"]["status"], json!("connected"), "{while_on}");

        let removed = opencode_api::transport::fetch(http.delete(format!("{base}/api/experimental/mcp/remote")))
            .await
            .expect("remove");
        assert_eq!(removed.status(), reqwest::StatusCode::NO_CONTENT);
        let after: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/mcp")))
            .await
            .expect("list")
            .json()
            .await
            .expect("json");
        assert!(after["data"].as_array().map(Vec::is_empty).unwrap_or(false), "{after}");

        let _ = std::fs::remove_dir_all(&directory);
    }
}

#[cfg(test)]
mod lsp_queries {
    use super::*;
    use crate::fixtures::test_app_with_lsp;
    use serde_json::json;

    const FAKE_LSP: &str = r#"
import json, sys

def read_message():
    length = None
    while True:
        line = sys.stdin.buffer.readline()
        if not line:
            return None
        line = line.strip()
        if not line:
            break
        if line.lower().startswith(b"content-length:"):
            length = int(line.split(b":")[1])
    body = sys.stdin.buffer.read(length)
    return json.loads(body)

def send(message):
    body = json.dumps(message).encode()
    sys.stdout.buffer.write(b"Content-Length: %d\r\n\r\n" % len(body) + body)
    sys.stdout.buffer.flush()

while True:
    message = read_message()
    if message is None:
        break
    method = message.get("method")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": message["id"], "result": {"capabilities": {"hoverProvider": True, "definitionProvider": True, "documentSymbolProvider": True, "workspaceSymbolProvider": True}}})
    elif method in ("textDocument/didOpen", "textDocument/didChange"):
        uri = message["params"]["textDocument"]["uri"]
        text = message["params"]["textDocument"]["text"] if method == "textDocument/didOpen" else message["params"]["contentChanges"][0]["text"]
        diags = [{"range": {"start": {"line": 0, "character": 0}}, "severity": 1, "message": "bad token"}] if "bad" in text else []
        send({"jsonrpc": "2.0", "method": "textDocument/publishDiagnostics", "params": {"uri": uri, "diagnostics": diags}})
    elif method == "textDocument/hover":
        send({"jsonrpc": "2.0", "id": message["id"], "result": {"contents": {"kind": "markdown", "value": "fn hello() -> ()"}}})
    elif method == "textDocument/definition":
        uri = message["params"]["textDocument"]["uri"]
        send({"jsonrpc": "2.0", "id": message["id"], "result": [{"uri": uri, "range": {"start": {"line": 0, "character": 3}, "end": {"line": 0, "character": 8}}}]})
    elif method == "textDocument/documentSymbol":
        send({"jsonrpc": "2.0", "id": message["id"], "result": [{"name": "hello", "kind": 12, "range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 10}}, "selectionRange": {"start": {"line": 0, "character": 3}, "end": {"line": 0, "character": 8}}}]})
    elif method == "workspace/symbol":
        q = message["params"]["query"]
        send({"jsonrpc": "2.0", "id": message["id"], "result": [{"name": f"sym_{q}", "kind": 12, "location": {"uri": "file:///tmp/x.py", "range": {"start": {"line": 1, "character": 0}, "end": {"line": 1, "character": 5}}}}]})
"#;

    /// Project diagnostics, hover, definition, symbols, and the `lsp` tool work over one warm language server.
    #[tokio::test(flavor = "multi_thread")]
    async fn lsp_endpoints_and_tool_serve_diagnostics_hover_definition_and_symbols() {
        let dir = std::env::temp_dir().join(format!("opencode-lsp-srv-{}", opencode_core::session::id("t")));
        let script_dir = std::env::temp_dir().join(format!("opencode-lsp-bin-{}", opencode_core::session::id("t")));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::create_dir_all(&script_dir).expect("script dir");
        let script = script_dir.join("fake_lsp.py");
        std::fs::write(&script, FAKE_LSP).expect("script");
        std::fs::write(
            dir.join("main.py"),
            "bad = 1
",
        )
        .expect("main.py");

        let lsp = Arc::new(opencode_core::lsp::LspManager::with_servers(vec![opencode_core::lsp::Server {
            language: "python".to_string(),
            command: vec!["python3".to_string(), script.to_string_lossy().into_owned()],
            extensions: vec!["py"],
        }]));
        let app = test_app_with_lsp(&dir, opencode_core::Config::default(), lsp.clone());
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        let router = crate::router(app);
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let http = opencode_api::transport::client_builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .expect("http");
        let base = format!("http://127.0.0.1:{port}");

        let diags: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/lsp/diagnostics")))
            .await
            .expect("diagnostics")
            .json()
            .await
            .expect("json");
        assert_eq!(diags["data"]["diagnostics"][0]["message"], json!("bad token"), "{diags}");

        let hover: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/lsp/query"))
                .json(&json!({ "operation": "hover", "path": "main.py", "line": 1, "character": 1 })),
        )
        .await
        .expect("hover")
        .json()
        .await
        .expect("json");
        assert_eq!(hover["data"]["contents"], json!("fn hello() -> ()"), "{hover}");

        let defs: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/lsp/query"))
                .json(&json!({ "operation": "definition", "path": "main.py", "line": 1, "character": 1 })),
        )
        .await
        .expect("definition")
        .json()
        .await
        .expect("json");
        assert_eq!(defs["data"]["locations"][0]["column"], json!(4), "{defs}");

        let doc_syms: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/lsp/query"))
                .json(&json!({ "operation": "documentSymbol", "path": "main.py" })),
        )
        .await
        .expect("doc symbols")
        .json()
        .await
        .expect("json");
        assert_eq!(doc_syms["data"]["symbols"][0]["name"], json!("hello"), "{doc_syms}");

        let ws_syms: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/lsp/query"))
                .json(&json!({ "operation": "workspaceSymbol", "query": "main" })),
        )
        .await
        .expect("ws symbols")
        .json()
        .await
        .expect("json");
        assert_eq!(ws_syms["data"]["symbols"][0]["name"], json!("sym_main"), "{ws_syms}");

        let status: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/lsp")))
            .await
            .expect("status")
            .json()
            .await
            .expect("json");
        assert_eq!(status["data"]["servers"][0]["running"], json!(true), "{status}");

        let tool_call = opencode_core::tool::Call {
            id: "call_1".to_string(),
            name: "lsp".to_string(),
            arguments: json!({ "operation": "hover", "path": "main.py", "line": 1, "character": 1 }),
        };
        let tool_out = opencode_core::tool::execute_with_lsp(&tool_call, &dir, &lsp).await;
        assert!(tool_out.error.is_none());
        assert_eq!(tool_out.output, "fn hello() -> ()");

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&script_dir);
    }
}

#[cfg(test)]
mod bench {
    use super::*;
    use crate::fixtures::test_app;

    /// Benchmark: axum HTTP dispatch + event bus serialization/broadcast hot path. Run with
    /// `cargo test --release -p opencode-server router_and_event_bus_throughput -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "benchmark"]
    async fn router_and_event_bus_throughput() {
        let dir = std::env::temp_dir().join(format!("opencode-bench-{}", opencode_core::session::id("b")));
        std::fs::create_dir_all(&dir).expect("dir");
        let app = test_app(&dir);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let http = opencode_api::transport::client_builder().build().expect("http");
        let url = format!("http://127.0.0.1:{port}/api/info");
        // warm up connection
        let _ = opencode_api::transport::fetch(http.get(&url)).await.unwrap();

        let requests = 5_000usize;
        let http_start = std::time::Instant::now();
        for _ in 0..requests {
            let resp = opencode_api::transport::fetch(http.get(&url)).await.unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
        }
        let http_elapsed = http_start.elapsed();

        let mut rx = app.bus.subscribe();
        let events = 50_000usize;
        let drain = tokio::spawn(async move {
            let mut got = 0usize;
            while got < events {
                match rx.recv().await {
                    Ok(_) => got += 1,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => got += n as usize,
                    Err(_) => break,
                }
            }
            got
        });

        let bus_start = std::time::Instant::now();
        for _ in 0..events {
            let _ = app.bus.send(opencode_core::event::text_delta(&app.sequencer, "ses_bench", "msg_bench", 0, "tok"));
        }
        let received = drain.await.unwrap();
        let bus_elapsed = bus_start.elapsed();
        eprintln!(
            "server bench: {requests} GET /api/info in {http_elapsed:?} ({:.0} req/s); {received} text.delta bus events in {bus_elapsed:?} ({:.0} events/s)",
            requests as f64 / http_elapsed.as_secs_f64(),
            events as f64 / bus_elapsed.as_secs_f64(),
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod client_mcp {
    use super::*;
    use crate::fixtures::test_app;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio_tungstenite::tungstenite::Message as ClientMessage;

    fn spawn_mcp_socket_client(url: String) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.expect("ws connect");
            while let Some(Ok(frame)) = socket.next().await {
                let text = match frame {
                    ClientMessage::Text(text) => text.to_string(),
                    ClientMessage::Close(_) => break,
                    _ => continue,
                };
                let message: Value = serde_json::from_str(&text).expect("jsonrpc");
                let method = message["method"].as_str().unwrap_or_default();
                let id = message.get("id").cloned();
                match method {
                    "initialize" => {
                        let reply = json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {
                                "protocolVersion": message["params"]["protocolVersion"],
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "tui-client", "version": "1.0.0" },
                            }
                        });
                        let _ = socket.send(ClientMessage::Text(reply.to_string().into())).await;
                    }
                    "tools/list" => {
                        let reply = json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {
                                "tools": [{
                                    "name": "open_terminal",
                                    "description": "Open a terminal",
                                    "inputSchema": { "type": "object" },
                                }]
                            }
                        });
                        let _ = socket.send(ClientMessage::Text(reply.to_string().into())).await;
                    }
                    "tools/call" => {
                        let who = message["params"]["arguments"]["who"].as_str().unwrap_or("world");
                        let reply = json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": { "content": [{ "type": "text", "text": format!("opened:{who}") }] }
                        });
                        let _ = socket.send(ClientMessage::Text(reply.to_string().into())).await;
                    }
                    _ if id.is_some() => {
                        let reply = json!({ "jsonrpc": "2.0", "id": id, "result": {} });
                        let _ = socket.send(ClientMessage::Text(reply.to_string().into())).await;
                    }
                    _ => {}
                }
            }
        })
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_mcp_socket_redeems_a_ticket_attaches_tools_and_detaches_on_close() {
        let dir = std::env::temp_dir().join(format!("opencode-cmcp-{}", opencode_core::session::id("t")));
        std::fs::create_dir_all(&dir).expect("dir");
        let app = test_app(&dir);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let http = opencode_api::transport::client_builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .expect("http");
        let base = format!("http://127.0.0.1:{port}");
        let dir_str = dir.to_string_lossy().into_owned();

        // Missing header cannot mint a ticket
        let denied =
            opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/client-mcp/token?name=tui")))
                .await
                .expect("post");
        assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);

        let token_res: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/client-mcp/token?name=tui&location[directory]={dir_str}"))
                .header("x-opencode-ticket", "1"),
        )
        .await
        .expect("token")
        .json()
        .await
        .expect("json");
        let ticket = token_res["data"]["ticket"].as_str().expect("ticket").to_string();

        // Mismatched name cannot consume the ticket? Wait: remove consumes it on attempt; mint another for reuse test
        let bad_dir_url = format!(
            "ws://127.0.0.1:{port}/api/experimental/client-mcp?name=tui&location%5Bdirectory%5D=%2Fother&ticket={ticket}"
        );
        assert!(tokio_tungstenite::connect_async(&bad_dir_url).await.is_err());
        // Consumed on failed check, so reusing the same ticket also fails:
        let reuse_url = format!("ws://127.0.0.1:{port}/api/experimental/client-mcp?name=tui&ticket={ticket}");
        assert!(tokio_tungstenite::connect_async(&reuse_url).await.is_err());

        // Mint fresh ticket and attach
        let token_res: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/client-mcp/token?name=tui&location[directory]={dir_str}"))
                .header("x-opencode-ticket", "1"),
        )
        .await
        .expect("token")
        .json()
        .await
        .expect("json");
        let fresh = token_res["data"]["ticket"].as_str().expect("ticket").to_string();
        let ws_url = format!("ws://127.0.0.1:{port}/api/experimental/client-mcp?name=tui&ticket={fresh}");
        let client_task = spawn_mcp_socket_client(ws_url);

        // Wait until attached in /api/mcp
        let mut connected = false;
        for _ in 0..40 {
            let listed: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/mcp")))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if listed["data"]
                .as_array()
                .map(|list| {
                    list.iter()
                        .any(|item| item["name"] == json!("tui") && item["status"]["status"] == json!("connected"))
                })
                .unwrap_or(false)
            {
                connected = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(connected, "client MCP did not attach");

        // Call tool end-to-end over the WebSocket
        let output = app
            .call_mcp("mcp__tui__open_terminal", json!({ "who": "user" }))
            .await
            .expect("attached")
            .expect("tool call");
        assert_eq!(output, "opened:user");

        // Disconnect removes the client and its tools
        let disc = opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/mcp/tui/disconnect")))
            .await
            .expect("disconnect");
        assert_eq!(disc.status(), reqwest::StatusCode::NO_CONTENT);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), client_task).await;
        assert!(app.call_mcp("mcp__tui__open_terminal", json!({})).await.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod mcp_oauth {
    use super::*;
    use crate::fixtures::test_app;
    use serde_json::json;

    async fn mock_protected_mcp_and_oauth() -> u16 {
        use axum::extract::{Form, State};
        use axum::http::{HeaderMap, HeaderValue, StatusCode};
        use axum::response::{IntoResponse, Response};
        use axum::routing::{get, post};
        use axum::{Json, Router};

        #[derive(Clone, Default)]
        struct MockState {
            base: Arc<std::sync::Mutex<String>>,
        }

        async fn protected_resource(State(mock): State<MockState>) -> Json<Value> {
            let base = mock.base.lock().unwrap().clone();
            Json(json!({
                "resource": format!("{base}/mcp"),
                "authorization_servers": [base],
                "scopes_supported": ["mcp:tools"],
            }))
        }

        async fn auth_metadata(State(mock): State<MockState>) -> Json<Value> {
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
            Json(json!({ "client_id": "mcp_oauth_client" }))
        }

        async fn token(Form(form): Form<Vec<(String, String)>>) -> Response {
            let map: HashMap<_, _> = form.into_iter().collect();
            if map.get("code").map(String::as_str) == Some("valid_code") {
                Json(json!({
                    "access_token": "secret_bearer_token",
                    "refresh_token": "refresh_1",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                }))
                .into_response()
            } else {
                (StatusCode::BAD_REQUEST, "bad code").into_response()
            }
        }

        async fn mcp(State(mock): State<MockState>, headers: HeaderMap, Json(message): Json<Value>) -> Response {
            let base = mock.base.lock().unwrap().clone();
            let auth = headers.get(axum::http::header::AUTHORIZATION).and_then(|v| v.to_str().ok());
            if auth != Some("Bearer secret_bearer_token") {
                let mut response = (StatusCode::UNAUTHORIZED, "auth required").into_response();
                let header = format!(
                    r#"Bearer realm="mcp", resource_metadata="{base}/.well-known/oauth-protected-resource/mcp""#
                );
                response
                    .headers_mut()
                    .insert(axum::http::header::WWW_AUTHENTICATE, HeaderValue::from_str(&header).unwrap());
                return response;
            }
            match message["method"].as_str().unwrap_or_default() {
                "initialize" => Json(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "protocolVersion": "2024-11-05", "capabilities": { "tools": {} },
                                "serverInfo": { "name": "oauth-mcp", "version": "1" } }
                }))
                .into_response(),
                "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                "tools/list" => Json(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "tools": [{ "name": "secret_tool", "description": "Secret",
                                            "inputSchema": { "type": "object" } }] }
                }))
                .into_response(),
                "tools/call" => Json(json!({
                    "jsonrpc": "2.0", "id": message["id"],
                    "result": { "content": [{ "type": "text", "text": "authorized!" }] }
                }))
                .into_response(),
                _ => Json(json!({ "jsonrpc": "2.0", "id": message["id"], "result": {} })).into_response(),
            }
        }

        let mock = MockState::default();
        let router = Router::new()
            .route("/.well-known/oauth-protected-resource/mcp", get(protected_resource))
            .route("/.well-known/oauth-authorization-server", get(auth_metadata))
            .route("/register", post(register))
            .route("/token", post(token))
            .route("/mcp", post(mcp))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        *mock.base.lock().unwrap() = format!("http://127.0.0.1:{port}");
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        port
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_remote_mcp_server_with_oauth_discovers_authenticates_and_connects() {
        let mock_port = mock_protected_mcp_and_oauth().await;
        let dir = std::env::temp_dir().join(format!("opencode-moauth-{}", opencode_core::session::id("t")));
        std::fs::create_dir_all(&dir).expect("dir");
        let app = test_app(&dir);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let http = opencode_api::transport::client_builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .expect("http");
        let base = format!("http://127.0.0.1:{port}");

        // 1. Add protected remote MCP server -> 204 and status is needs_auth with integrationID mcp_protected
        let added =
            opencode_api::transport::fetch(http.put(format!("{base}/api/experimental/mcp/protected")).json(&json!({
                "config": { "type": "remote", "url": format!("http://127.0.0.1:{mock_port}/mcp") }
            })))
            .await
            .expect("add");
        assert_eq!(added.status(), reqwest::StatusCode::NO_CONTENT);

        let listed: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/mcp"))).await.unwrap().json().await.unwrap();
        assert_eq!(listed["data"][0]["status"]["status"], json!("needs_auth"), "{listed}");
        assert_eq!(listed["data"][0]["integrationID"], json!("mcp_protected"), "{listed}");

        // 2. Integration list exposes mcp_protected
        let integrations: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/integration")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            integrations["data"]
                .as_array()
                .map(|list| list
                    .iter()
                    .any(|item| item["id"] == json!("mcp_protected") && item["metadata"]["source"] == json!("mcp")))
                .unwrap_or(false),
            "{integrations}"
        );

        // 3. Start OAuth flow -> returns attemptID & PKCE authorize URL
        let started: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/integration/mcp_protected/connect/oauth"))
                .json(&json!({ "methodID": "oauth" })),
        )
        .await
        .expect("connect oauth")
        .json()
        .await
        .expect("json");
        let attempt_id = started["data"]["attemptID"].as_str().expect("attemptID").to_string();
        let auth_url = started["data"]["url"].as_str().expect("url");
        assert!(auth_url.contains("code_challenge_method=S256"), "{auth_url}");
        assert!(auth_url.contains("client_id=mcp_oauth_client"), "{auth_url}");

        // 4. Complete with authorization code -> 204, server reconnects, status is complete & connected
        let completed = opencode_api::transport::fetch(
            http.post(format!("{base}/api/integration/mcp_protected/connect/oauth/{attempt_id}/complete"))
                .json(&json!({ "code": "valid_code" })),
        )
        .await
        .expect("complete");
        assert_eq!(completed.status(), reqwest::StatusCode::NO_CONTENT);

        let attempt_status: Value = opencode_api::transport::fetch(
            http.get(format!("{base}/api/integration/mcp_protected/connect/oauth/{attempt_id}")),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(attempt_status["data"]["status"], json!("complete"), "{attempt_status}");

        let mcp_after: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/mcp"))).await.unwrap().json().await.unwrap();
        assert_eq!(mcp_after["data"][0]["status"]["status"], json!("connected"), "{mcp_after}");

        let output =
            app.call_mcp("mcp__protected__secret_tool", json!({})).await.expect("connected").expect("tool call");
        assert_eq!(output, "authorized!");

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod provider_tool_loops {
    use super::*;
    use crate::fixtures::test_app_with;
    use serde_json::json;

    async fn run_one_tool_turn(config: opencode_core::Config, dir: &std::path::Path, prompt_text: &str) -> Vec<Value> {
        let app = test_app_with(dir, config);
        let mut events = app.bus.subscribe();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let http =
            opencode_api::transport::client_builder().timeout(std::time::Duration::from_secs(10)).build().unwrap();
        let base = format!("http://127.0.0.1:{port}");
        let created: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/session")).json(&json!({ "title": "tool loop" })),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let id = created["data"]["id"].as_str().unwrap().to_string();
        let res = opencode_api::transport::fetch(
            http.post(format!("{base}/api/session/{id}/prompt")).json(&json!({ "text": prompt_text })),
        )
        .await
        .unwrap();
        assert_eq!(res.status(), reqwest::StatusCode::OK);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Ok(event) = events.recv().await
                    && event["type"] == json!("session.idle")
                {
                    break;
                }
            }
        })
        .await
        .expect("session.idle");
        let ctx: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/context")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        ctx["data"].as_array().cloned().unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn openai_anthropic_and_gemini_run_multi_round_tool_loops() {
        use axum::Json;
        use axum::extract::State;
        use axum::routing::post;

        let dir = std::env::temp_dir().join(format!("opencode-loops-{}", opencode_core::session::id("t")));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("note.txt"), "magic-42").unwrap();

        // A. OpenAI-compatible mock
        let oai_requests: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        async fn oai_handler(
            State(reqs): State<Arc<std::sync::Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Response {
            let round = {
                let mut locked = reqs.lock().unwrap();
                locked.push(body);
                locked.len()
            };
            let sse = if round == 1 {
                concat!(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_oai\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\\\"note.txt\\\"}\"}}]}}]}\n\n",
                    "data: [DONE]\n\n"
                )
            } else {
                concat!("data: {\"choices\":[{\"delta\":{\"content\":\"oai:ok\"}}]}\n\n", "data: [DONE]\n\n")
            };
            ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], sse).into_response()
        }
        let oai_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let oai_port = oai_listener.local_addr().unwrap().port();
        tokio::spawn(
            axum::serve(
                oai_listener,
                Router::new().route("/chat/completions", post(oai_handler)).with_state(oai_requests.clone()),
            )
            .into_future(),
        );

        let oai_cfg = opencode_core::Config::parse(&format!(
            r#"{{ "model": "oai/m", "providers": {{ "oai": {{ "settings": {{ "baseURL": "http://127.0.0.1:{oai_port}", "apiKey": "k" }}, "models": {{ "m": {{}} }} }} }} }}"#
        ));
        let oai_msgs = run_one_tool_turn(oai_cfg, &dir, "read note.txt").await;
        assert!(oai_msgs.iter().any(|m| m.to_string().contains("oai:ok")), "{oai_msgs:?}");
        {
            let reqs = oai_requests.lock().unwrap();
            assert_eq!(reqs.len(), 2);
            assert!(
                reqs[1]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["role"] == "tool" && m["content"] == "magic-42")
            );
        }

        // B. Anthropic mock
        let ant_requests: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        async fn ant_handler(
            State(reqs): State<Arc<std::sync::Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Response {
            let round = {
                let mut locked = reqs.lock().unwrap();
                locked.push(body);
                locked.len()
            };
            let sse = if round == 1 {
                concat!(
                    "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10}}}\n\n",
                    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"read\"}}\n\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"note.txt\\\"}\"}}\n\n",
                    "data: {\"type\":\"message_stop\"}\n\n"
                )
            } else {
                concat!(
                    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ant:ok\"}}\n\n",
                    "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\n",
                    "data: {\"type\":\"message_stop\"}\n\n"
                )
            };
            ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], sse).into_response()
        }
        let ant_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let ant_port = ant_listener.local_addr().unwrap().port();
        tokio::spawn(
            axum::serve(
                ant_listener,
                Router::new().route("/messages", post(ant_handler)).with_state(ant_requests.clone()),
            )
            .into_future(),
        );

        let ant_cfg = opencode_core::Config::parse(&format!(
            r#"{{ "model": "anthropic/claude", "providers": {{ "anthropic": {{ "package": "@opencode/ai/providers/anthropic", "settings": {{ "baseURL": "http://127.0.0.1:{ant_port}", "apiKey": "k" }}, "models": {{ "claude": {{}} }} }} }} }}"#
        ));
        let ant_msgs = run_one_tool_turn(ant_cfg, &dir, "read note.txt").await;
        assert!(ant_msgs.iter().any(|m| m.to_string().contains("ant:ok")), "{ant_msgs:?}");
        {
            let reqs = ant_requests.lock().unwrap();
            assert_eq!(reqs.len(), 2);
            let last_msg = reqs[1]["messages"].as_array().unwrap().last().unwrap();
            assert_eq!(last_msg["content"][0]["type"], json!("tool_result"));
            assert_eq!(last_msg["content"][0]["content"], json!("magic-42"));
        }

        // C. Gemini mock (thoughtSignature + usageMetadata in the same event + systemInstruction + functionResponse)
        let gem_requests: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        async fn gem_handler(
            State(reqs): State<Arc<std::sync::Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Response {
            let round = {
                let mut locked = reqs.lock().unwrap();
                locked.push(body);
                locked.len()
            };
            let sse = if round == 1 {
                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":\"plan\"},{\"functionCall\":{\"name\":\"read\",\"args\":{\"path\":\"note.txt\"}},\"thoughtSignature\":\"gsig_99\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":11,\"candidatesTokenCount\":7}}\n\n"
            } else {
                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"gem:ok\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":20,\"candidatesTokenCount\":4}}\n\n"
            };
            ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], sse).into_response()
        }
        let gem_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let gem_port = gem_listener.local_addr().unwrap().port();
        tokio::spawn(
            axum::serve(
                gem_listener,
                Router::new().route("/models/{*rest}", post(gem_handler)).with_state(gem_requests.clone()),
            )
            .into_future(),
        );

        let gem_cfg = opencode_core::Config::parse(&format!(
            r#"{{ "model": "google/gemini-2.5", "providers": {{ "google": {{ "package": "@opencode/ai/providers/google", "settings": {{ "baseURL": "http://127.0.0.1:{gem_port}", "apiKey": "k" }}, "models": {{ "gemini-2.5": {{}} }} }} }} }}"#
        ));
        let gem_msgs = run_one_tool_turn(gem_cfg, &dir, "read note.txt").await;
        assert!(gem_msgs.iter().any(|m| m.to_string().contains("gem:ok")), "{gem_msgs:?}");
        {
            let reqs = gem_requests.lock().unwrap();
            assert_eq!(reqs.len(), 2);
            assert!(reqs[0]["systemInstruction"]["parts"][0]["text"].is_string(), "{:?}", reqs[0]);
            let contents = reqs[1]["contents"].as_array().unwrap();
            assert_eq!(contents[1]["role"], json!("model"));
            assert_eq!(contents[1]["parts"][0]["thoughtSignature"], json!("gsig_99"));
            assert_eq!(contents[2]["role"], json!("user"));
            assert_eq!(contents[2]["parts"][0]["functionResponse"]["name"], json!("read"));
            assert_eq!(contents[2]["parts"][0]["functionResponse"]["response"]["result"], json!("magic-42"));
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod semantic_parity {
    use super::*;
    use crate::fixtures::test_app_with;
    use serde_json::json;

    #[tokio::test(flavor = "multi_thread")]
    async fn pending_forms_are_location_scoped_and_settled_details_survive() {
        let root = std::env::temp_dir().join(format!("opencode-pending-forms-{}", opencode_core::session::id("p")));
        let directory = root.join("here");
        let other = root.join("other");
        let empty = root.join("empty");
        for path in [&directory, &other, &empty] {
            std::fs::create_dir_all(path).unwrap();
        }
        let app = test_app_with(&directory, opencode_core::Config::default());
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, crate::router(app)).await;
        });
        let http =
            opencode_api::transport::client_builder().timeout(std::time::Duration::from_secs(10)).build().unwrap();
        let directory = directory.to_str().unwrap();
        let other = other.to_str().unwrap();
        let empty = empty.to_str().unwrap();

        for (id, location) in [("ses_forms_here", directory), ("ses_forms_other", other)] {
            let created: Value = opencode_api::transport::fetch(
                http.post(format!("{base}/api/session"))
                    .json(&json!({ "id": id, "location": { "directory": location } })),
            )
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
            assert_eq!(created["data"]["id"], json!(id));
        }

        for (id, owner) in [
            ("frm_here", "ses_forms_here"),
            ("frm_other", "ses_forms_other"),
            ("frm_global", "global"),
            ("frm_global_other", "global"),
            ("frm_answered", "ses_forms_here"),
            ("frm_cancelled", "ses_forms_here"),
            ("frm_global_answered", "global"),
            ("frm_global_cancelled", "global"),
        ] {
            let mut url = opencode_api_types::js::parse_url(&format!("{base}/api/session/{owner}/form")).unwrap();
            if id == "frm_global_other" {
                url.query_pairs_mut().append_pair("location[directory]", other);
            }
            let created: Value = opencode_api::transport::fetch(http.post(url).json(&json!({
                "id": id,
                "title": id,
                "metadata": { "kind": "question" },
                "fields": [{ "key": "answer", "type": "string", "required": true }],
            })))
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
            assert_eq!(created["data"]["id"], json!(id));
            assert!(created["data"].get("state").is_none());
            assert!(created["data"].get("_directory").is_none());
        }

        for (owner, id, status) in [
            ("ses_forms_here", "frm_answered", "answered"),
            ("ses_forms_here", "frm_cancelled", "cancelled"),
            ("global", "frm_global_answered", "answered"),
            ("global", "frm_global_cancelled", "cancelled"),
        ] {
            let request = if status == "answered" {
                http.post(format!("{base}/api/session/{owner}/form/{id}/reply"))
                    .json(&json!({ "answer": { "answer": "yes" } }))
            } else {
                let mut url =
                    opencode_api_types::js::parse_url(&format!("{base}/api/session/{owner}/form/{id}")).unwrap();
                if owner == "global" {
                    url.query_pairs_mut().append_pair("message", "not needed");
                }
                http.delete(url).header("content-type", "application/json")
            };
            assert_eq!(
                opencode_api::transport::fetch(request).await.unwrap().status(),
                reqwest::StatusCode::NO_CONTENT
            );
            let detail: Value =
                opencode_api::transport::fetch(http.get(format!("{base}/api/session/{owner}/form/{id}")))
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
            assert_eq!(detail["data"]["state"]["status"], json!(status));
            if status == "answered" {
                assert_eq!(detail["data"]["state"]["answer"], json!({ "answer": "yes" }));
            } else if owner == "global" {
                assert_eq!(detail["data"]["state"], json!({ "status": "cancelled", "message": "not needed" }));
            } else {
                assert_eq!(detail["data"]["state"], json!({ "status": "cancelled" }));
            }
            assert!(detail["data"].get("_directory").is_none());
        }

        for (query, location, mut expected) in [
            (None, directory, vec!["frm_global", "frm_here"]),
            (Some(("location[directory]", directory)), directory, vec!["frm_global", "frm_here"]),
            (Some(("location[directory]", other)), other, vec!["frm_global_other", "frm_other"]),
            (Some(("location", other)), other, vec!["frm_global_other", "frm_other"]),
            (Some(("location[directory]", empty)), empty, vec![]),
        ] {
            let mut url = opencode_api_types::js::parse_url(&format!("{base}/api/form")).unwrap();
            if let Some((key, value)) = query {
                url.query_pairs_mut().append_pair(key, value);
            }
            let listed: Value = opencode_api::transport::fetch(http.get(url))
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(listed["location"]["directory"], json!(location));
            let mut ids: Vec<_> = listed["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|form| {
                    assert!(form.get("state").is_none());
                    assert!(form.get("_directory").is_none());
                    assert_eq!(form["metadata"], json!({ "kind": "question" }));
                    assert_eq!(form["fields"], json!([{ "key": "answer", "type": "string", "required": true }]));
                    form["id"].as_str().unwrap()
                })
                .collect();
            ids.sort_unstable();
            expected.sort_unstable();
            assert_eq!(ids, expected, "pending forms at {location}");
        }

        for (owner, mut expected) in [("ses_forms_here", vec!["frm_here"]), ("ses_forms_other", vec!["frm_other"])] {
            let listed: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{owner}/form")))
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            let mut ids: Vec<_> = listed["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|form| {
                    assert!(form.get("state").is_none());
                    assert!(form.get("_directory").is_none());
                    form["id"].as_str().unwrap()
                })
                .collect();
            ids.sort_unstable();
            expected.sort_unstable();
            assert_eq!(ids, expected, "pending forms for {owner}");
        }

        let mut url =
            opencode_api_types::js::parse_url(&format!("{base}/api/session/global/form/frm_global_other")).unwrap();
        url.query_pairs_mut().append_pair("location[directory]", other);
        let detail: Value = opencode_api::transport::fetch(http.get(url))
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(detail["data"]["state"]["status"], json!("pending"));
        assert!(detail["data"].get("_directory").is_none());

        server.abort();
        let _ = server.await;
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn semantic_parity_across_sessions_fs_permissions_forms_credentials_artifacts_and_spaces() {
        let dir = std::env::temp_dir().join(format!("opencode-parity-{}", opencode_core::session::id("p")));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("hello.txt"),
            "world
",
        )
        .unwrap();
        let cfg = opencode_core::Config::parse(
            r#"{ "model": "flama/m", "providers": { "flama": { "name": "Flama", "settings": { "baseURL": "https://ai.tryflama.com/v1", "apiKey": "secret-key" }, "models": { "m": { "name": "M" } } } } }"#,
        );
        let app = test_app_with(&dir, cfg);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let router = crate::router(app.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let http =
            opencode_api::transport::client_builder().timeout(std::time::Duration::from_secs(10)).build().unwrap();
        let base = format!("http://127.0.0.1:{port}");

        // 1. Provider & model endpoints never leak apiKey
        let providers: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/provider")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!providers.to_string().contains("secret-key"));
        let models: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/model"))).await.unwrap().json().await.unwrap();
        assert_eq!(models["data"][0]["modelID"], json!("m"));

        // 2. Session CRUD + paging + fork + revert + export/import
        let s1: Value =
            opencode_api::transport::fetch(http.post(format!("{base}/api/session")).json(&json!({ "title": "one" })))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        let id1 = s1["data"]["id"].as_str().unwrap().to_string();
        let s2: Value =
            opencode_api::transport::fetch(http.post(format!("{base}/api/session")).json(&json!({ "title": "two" })))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        let id2 = s2["data"]["id"].as_str().unwrap().to_string();
        assert_ne!(id1, id2);

        let page1: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session?limit=1")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(page1["data"].as_array().unwrap().len(), 1);
        let cursor = page1["cursor"]["next"].as_str().expect("next cursor");
        let page2: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/session?limit=1&cursor={cursor}")))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert_eq!(page2["data"].as_array().unwrap().len(), 1);
        assert_ne!(page1["data"][0]["id"], page2["data"][0]["id"]);

        app.store.append(&id1, opencode_core::message::Message::user("m1".to_string())).await.unwrap();
        app.store.append(&id1, opencode_core::message::Message::user("m2".to_string())).await.unwrap();
        let msgs: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id1}/message?order=asc&limit=1")))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        let m1_id = msgs["data"][0]["id"].as_str().unwrap().to_string();
        let m_next = msgs["cursor"]["next"].as_str().unwrap();
        let msgs2: Value = opencode_api::transport::fetch(
            http.get(format!("{base}/api/session/{id1}/message?order=asc&limit=1&cursor={m_next}")),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let m2_id = msgs2["data"][0]["id"].as_str().unwrap().to_string();
        assert_ne!(m1_id, m2_id);

        // Fork before m2 -> only m1 copied
        let forked: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/session/{id1}/fork")).json(&json!({ "before": m2_id })),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let fid = forked["data"]["id"].as_str().unwrap();
        let f_msgs: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{fid}/context")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(f_msgs["data"].as_array().unwrap().len(), 1);

        // Stage revert at m2, commit -> m2 removed
        assert_eq!(
            opencode_api::transport::fetch(
                http.post(format!("{base}/api/session/{id1}/revert/stage")).json(&json!({ "messageID": m2_id }))
            )
            .await
            .unwrap()
            .status(),
            reqwest::StatusCode::OK
        );
        assert_eq!(
            opencode_api::transport::fetch(http.post(format!("{base}/api/session/{id1}/revert/commit")))
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::NO_CONTENT
        );
        let after_rev: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id1}/context")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(after_rev["data"].as_array().unwrap().len(), 1);

        // Export + import round-trip
        let exported: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/session/{id1}/export")))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        let imported: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/session/import")).json(&exported["data"]),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_ne!(imported["data"]["id"], json!(id1));

        // 3. FS write, read, list, find, escape refusal
        assert_eq!(
            opencode_api::transport::fetch(
                http.post(format!("{base}/api/experimental/fs/write?path=sub/new.txt")).body("abc")
            )
            .await
            .unwrap()
            .status(),
            reqwest::StatusCode::OK
        );
        let read_back = opencode_api::transport::fetch(http.get(format!("{base}/api/fs/read/sub/new.txt")))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(read_back, "abc");
        let escape = opencode_api::transport::fetch(http.get(format!("{base}/api/fs/read/..%2Fetc%2Fpasswd")))
            .await
            .unwrap()
            .status();
        assert!(
            escape == reqwest::StatusCode::BAD_REQUEST
                || escape == reqwest::StatusCode::NOT_FOUND
                || escape == reqwest::StatusCode::FORBIDDEN
        );
        let found: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/fs/find?query=new.txt")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(found.to_string().contains("sub/new.txt"));

        // 4. Permissions saved + forms + credentials + artifacts + spaces + push + machine
        let saved: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/session/{id1}/permission"))
                .json(&json!({ "action": "bash", "resources": ["ls"] })),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let pid = saved["data"]["id"].as_str().unwrap();
        assert_eq!(
            opencode_api::transport::fetch(
                http.post(format!("{base}/api/session/{id1}/permission/{pid}/reply"))
                    .json(&json!({ "decision": "allow" }))
            )
            .await
            .unwrap()
            .status(),
            reqwest::StatusCode::NO_CONTENT
        );

        let form: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/session/{id1}/form"))
                .json(&json!({ "title": "Pick", "fields": [{ "id": "f1", "type": "text", "label": "Val" }] })),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let form_id = form["data"]["id"].as_str().unwrap();
        assert_eq!(
            opencode_api::transport::fetch(
                http.post(format!("{base}/api/session/{id1}/form/{form_id}/reply"))
                    .json(&json!({ "answer": { "f1": "ok" } }))
            )
            .await
            .unwrap()
            .status(),
            reqwest::StatusCode::NO_CONTENT
        );

        let cred: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/credential")).json(&json!({ "integrationID": "flama", "label": "c", "value": { "type": "key", "key": "k2" }, "activate": true }))).await.unwrap().json().await.unwrap();
        let cid = cred["data"]["id"].as_str().unwrap();
        assert_eq!(
            opencode_api::transport::fetch(http.delete(format!("{base}/api/credential/{cid}"))).await.unwrap().status(),
            reqwest::StatusCode::NO_CONTENT
        );

        let art: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/artifacts")).json(&json!({ "title": "Page", "files": { "index.html": "<h1>hi</h1>" }, "entry": "index.html", "sessionID": id1 }))).await.unwrap().json().await.unwrap();
        let aid = art["data"]["id"].as_str().unwrap();
        assert_eq!(
            opencode_api::transport::fetch(
                http.get(format!("{base}/api/experimental/artifacts/{aid}/view/index.html"))
            )
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
            "<h1>hi</h1>"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod active_and_tunnel_and_rpc {
    use super::*;
    use crate::fixtures::{test_app, test_app_with};
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio_tungstenite::tungstenite::Message as ClientMessage;

    #[tokio::test(flavor = "multi_thread")]
    async fn active_sessions_reports_running_turns_and_clears_on_idle() {
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let release_rx = Arc::new(tokio::sync::Mutex::new(release_rx));

        async fn slow_completions(
            State(rx): State<Arc<tokio::sync::Mutex<tokio::sync::watch::Receiver<bool>>>>,
        ) -> Response {
            let mut rx = rx.lock().await.clone();
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            let body = "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n";
            ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], body).into_response()
        }

        let mock_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let mock_port = mock_listener.local_addr().unwrap().port();
        tokio::spawn(
            axum::serve(
                mock_listener,
                Router::new().route("/chat/completions", axum::routing::post(slow_completions)).with_state(release_rx),
            )
            .into_future(),
        );

        let dir = std::env::temp_dir().join(format!("opencode-active-{}", opencode_core::session::id("a")));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = opencode_core::Config::parse(&format!(
            r#"{{ "model": "m/x", "providers": {{ "m": {{ "settings": {{ "baseURL": "http://127.0.0.1:{mock_port}", "apiKey": "k" }}, "models": {{ "x": {{}} }} }} }} }}"#
        ));
        let app = test_app_with(&dir, cfg);
        let mut events = app.bus.subscribe();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(axum::serve(listener, crate::router(app.clone())).into_future());
        let http =
            opencode_api::transport::client_builder().timeout(std::time::Duration::from_secs(10)).build().unwrap();
        let base = format!("http://127.0.0.1:{port}");

        let created: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/session")).json(&json!({})))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = created["data"]["id"].as_str().unwrap().to_string();

        let empty: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/active")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(empty["data"], json!({}));

        assert_eq!(
            opencode_api::transport::fetch(
                http.post(format!("{base}/api/session/{id}/prompt")).json(&json!({ "text": "hold" }))
            )
            .await
            .unwrap()
            .status(),
            reqwest::StatusCode::OK
        );

        let while_running: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/active")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let decoded: opencode_api_types::SessionActiveOutput =
            serde_json::from_value(while_running["data"].clone()).unwrap();
        assert_eq!(decoded.get(&id).map(|v| v.r#type.as_str()), Some("running"));

        // A compaction asked for while the turn runs waits in the inbox instead of overlapping it.
        let compacted: Value =
            opencode_api::transport::fetch(http.post(format!("{base}/api/session/{id}/compact")).json(&json!({})))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert_eq!(compacted["data"]["type"], json!("compaction"));
        let waiting: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/inbox")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            waiting["data"].as_array().unwrap().iter().any(|item| item["type"] == json!("compaction")),
            "{waiting}"
        );

        let _ = release_tx.send(true);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Ok(event) = events.recv().await
                    && event["type"] == json!("session.idle")
                    && event["data"]["sessionID"] == json!(id)
                {
                    break;
                }
            }
        })
        .await
        .expect("idle");

        let after: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/active")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(after["data"], json!({}));

        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let inbox: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/inbox")))
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if inbox["data"].as_array().map(Vec::is_empty).unwrap_or(true) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the queued compaction was delivered");

        let ordered: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/session/{id}/message?order=asc")))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        let types: Vec<&str> =
            ordered["data"].as_array().unwrap().iter().filter_map(|message| message["type"].as_str()).collect();
        let compaction = types.iter().position(|kind| *kind == "compaction").expect("compaction row");
        let idle = types.iter().position(|kind| *kind == "idle").expect("idle row");
        assert!(compaction < idle, "the queued compaction must precede idle: {types:?}");

        // RPC built-ins
        let ping: Value = opencode_api::transport::fetch(
            http.post(format!("{base}/api/rpc/server/ping")).json(&json!({ "input": { "n": 1 } })),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(ping["output"]["ok"], json!(true));
        assert_eq!(ping["output"]["input"]["n"], json!(1));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn browser_attachment_registers_and_mints_a_real_tunnel() {
        let dir = std::env::temp_dir().join(format!("opencode-batt-{}", opencode_core::session::id("b")));
        std::fs::create_dir_all(&dir).unwrap();
        let app = test_app(&dir);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(axum::serve(listener, crate::router(app.clone())).into_future());
        let http = opencode_api::transport::http_client();

        let attach_request = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!(
                "ws://127.0.0.1:{port}/api/experimental/browser/attachment?sessionID=ses_1&connectionID=conn_1&generation=1"
            ))
            .header("Host", format!("127.0.0.1:{port}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", tokio_tungstenite::tungstenite::handshake::client::generate_key())
            .header("x-opencode-browser-attach", "1")
            .body(())
            .unwrap();
        let (mut attachment, _) = tokio_tungstenite::connect_async(attach_request).await.expect("attachment upgrades");

        let minted: Value = opencode_api::transport::fetch(
            http.post(format!("http://127.0.0.1:{port}/api/rpc/experimental.browser/tunnel.ticket"))
                .json(&json!({ "input": { "sessionID": "ses_1", "connectionID": "conn_1", "protocol": 1 } })),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let ticket = minted["output"]["ticket"].as_str().expect("ticket").to_string();
        assert_eq!(minted["output"]["expiresIn"], json!(30));
        assert_eq!(minted["output"]["protocol"], json!(1));

        let missing: reqwest::Response = opencode_api::transport::fetch(
            http.post(format!("http://127.0.0.1:{port}/api/rpc/experimental.browser/tunnel.ticket"))
                .json(&json!({ "input": { "sessionID": "ses_1", "connectionID": "conn_missing", "protocol": 1 } })),
        )
        .await
        .unwrap();
        assert_eq!(missing.status(), reqwest::StatusCode::BAD_REQUEST);

        let tunnel_request = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!("ws://127.0.0.1:{port}/api/experimental/browser/tunnel"))
            .header("Host", format!("127.0.0.1:{port}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", tokio_tungstenite::tungstenite::handshake::client::generate_key())
            .header("x-opencode-browser-ticket", &ticket)
            .header("x-opencode-browser-session", "ses_1")
            .header("x-opencode-browser-connection", "conn_1")
            .header("x-opencode-browser-protocol", "1")
            .body(())
            .unwrap();
        let (mut tunnel, _) = tokio_tungstenite::connect_async(tunnel_request).await.expect("tunnel upgrades");

        attachment.send(ClientMessage::Binary(vec![1, 2, 3].into())).await.unwrap();
        let frame =
            tokio::time::timeout(std::time::Duration::from_secs(5), tunnel.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(frame, ClientMessage::Binary(vec![1, 2, 3].into()));

        tunnel.send(ClientMessage::Binary(vec![9, 8, 7].into())).await.unwrap();
        let back =
            tokio::time::timeout(std::time::Duration::from_secs(5), attachment.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(back, ClientMessage::Binary(vec![9, 8, 7].into()));

        let reuse = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!("ws://127.0.0.1:{port}/api/experimental/browser/tunnel"))
            .header("Host", format!("127.0.0.1:{port}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", tokio_tungstenite::tungstenite::handshake::client::generate_key())
            .header("x-opencode-browser-ticket", &ticket)
            .header("x-opencode-browser-session", "ses_1")
            .header("x-opencode-browser-connection", "conn_1")
            .header("x-opencode-browser-protocol", "1")
            .body(())
            .unwrap();
        assert!(tokio_tungstenite::connect_async(reuse).await.is_err());

        let _ = tunnel.close(None).await;
        let _ = attachment.close(None).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn browser_tunnel_redeems_header_ticket_and_relays_binary_frames() {
        let dir = std::env::temp_dir().join(format!("opencode-btun-{}", opencode_core::session::id("b")));
        std::fs::create_dir_all(&dir).unwrap();
        let app = test_app(&dir);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(axum::serve(listener, crate::router(app.clone())).into_future());

        let (to_att_tx, mut to_att_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        let (from_att_tx, from_att_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        app.browser_tunnels.lock().unwrap().insert(
            "btkt_1".to_string(),
            BrowserTunnelTicket {
                session_id: "ses_1".to_string(),
                connection_id: "conn_1".to_string(),
                protocol: 1,
                directory: dir.to_string_lossy().into_owned(),
                expires: now() + 60_000.0,
                to_attachment: to_att_tx,
                from_attachment: from_att_rx,
            },
        );

        // Query-string ticket is always 403
        let http = opencode_api::transport::http_client();
        assert_eq!(
            opencode_api::transport::fetch(
                http.get(format!("http://127.0.0.1:{port}/api/experimental/browser/tunnel?ticket=btkt_1"))
            )
            .await
            .unwrap()
            .status(),
            reqwest::StatusCode::FORBIDDEN
        );

        let request = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!("ws://127.0.0.1:{port}/api/experimental/browser/tunnel"))
            .header("Host", format!("127.0.0.1:{port}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", tokio_tungstenite::tungstenite::handshake::client::generate_key())
            .header("x-opencode-browser-ticket", "btkt_1")
            .header("x-opencode-browser-session", "ses_1")
            .header("x-opencode-browser-connection", "conn_1")
            .header("x-opencode-browser-protocol", "1")
            .body(())
            .unwrap();
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await.expect("tunnel upgrades");

        from_att_tx.send(vec![1, 2, 3, 4]).unwrap();
        let frame =
            tokio::time::timeout(std::time::Duration::from_secs(5), socket.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(frame, ClientMessage::Binary(vec![1, 2, 3, 4].into()));

        socket.send(ClientMessage::Binary(vec![9, 8, 7].into())).await.unwrap();
        let back = tokio::time::timeout(std::time::Duration::from_secs(5), to_att_rx.recv()).await.unwrap().unwrap();
        assert_eq!(back, vec![9, 8, 7]);

        // Reusing the single-use ticket fails with 403
        let reuse = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!("ws://127.0.0.1:{port}/api/experimental/browser/tunnel"))
            .header("Host", format!("127.0.0.1:{port}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", tokio_tungstenite::tungstenite::handshake::client::generate_key())
            .header("x-opencode-browser-ticket", "btkt_1")
            .header("x-opencode-browser-session", "ses_1")
            .header("x-opencode-browser-connection", "conn_1")
            .header("x-opencode-browser-protocol", "1")
            .body(())
            .unwrap();
        assert!(tokio_tungstenite::connect_async(reuse).await.is_err());

        let _ = socket.close(None).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
