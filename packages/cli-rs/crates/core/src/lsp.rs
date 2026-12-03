//! A persistent LSP client and manager: diagnostics (single-file and project-wide), hover, go-to-definition,
//! document symbols, and workspace symbols.
//!
//! Language servers are kept warm per `(root, language)` inside `LspManager` so edits, diagnostics, and queries reuse
//! an already-indexed process instead of cold-starting on every call. Each server is bounded by timeouts and killed
//! on drop.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::sync::Mutex;

/// How long to wait for published diagnostics after opening or changing a file.
pub const DIAGNOSTIC_WINDOW: Duration = Duration::from_secs(6);
const PROJECT_DIAGNOSTIC_WINDOW: Duration = Duration::from_millis(800);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const SKIPPED: [&str; 7] = [".git", "node_modules", "target", "dist", ".venv", "__pycache__", ".next"];

/// A language server the port knows how to start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Server {
    pub language: String,
    pub command: Vec<String>,
    pub extensions: Vec<&'static str>,
}

/// One structured diagnostic returned by an LSP server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub file: String,
    pub line: u64,
    pub column: u64,
    pub severity: String,
    pub message: String,
}

/// One resolved location (`textDocument/definition`). Lines and columns are 1-based.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Location {
    pub file: String,
    pub line: u64,
    pub column: u64,
}

/// One symbol (`textDocument/documentSymbol` or `workspace/symbol`). Lines and columns are 1-based.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Symbol {
    pub name: String,
    pub kind: String,
    pub file: String,
    pub line: u64,
    pub column: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Runtime status of one known language server for a project root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerStatus {
    pub language: String,
    pub root: String,
    pub available: bool,
    pub running: bool,
}

/// The servers this port knows by default. A binary not installed on `PATH` is skipped at call time.
pub fn servers() -> Vec<Server> {
    vec![
        Server {
            language: "rust".to_string(),
            command: vec!["rust-analyzer".to_string()],
            extensions: vec!["rs"],
        },
        Server {
            language: "typescript".to_string(),
            command: vec!["typescript-language-server".to_string(), "--stdio".to_string()],
            extensions: vec!["ts", "tsx", "js", "jsx", "mjs"],
        },
        Server {
            language: "python".to_string(),
            command: vec!["pyright-langserver".to_string(), "--stdio".to_string()],
            extensions: vec!["py"],
        },
    ]
}

/// The default server for a path's extension, if one matches and its binary exists on `PATH`.
pub fn for_path(path: &Path) -> Option<Server> {
    let extension = path.extension()?.to_str()?;
    servers()
        .into_iter()
        .find(|server| server.extensions.iter().any(|known| *known == extension))
        .filter(|server| which(&server.command[0]))
}

fn which(program: &str) -> bool {
    let candidate = Path::new(program);
    if candidate.is_absolute() || program.contains(std::path::MAIN_SEPARATOR) {
        return candidate.is_file();
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path).any(|directory| directory.join(program).is_file())
}

/// Process-wide persistent LSP manager shared by tools and server endpoints.
pub fn shared() -> Arc<LspManager> {
    static SHARED: OnceLock<Arc<LspManager>> = OnceLock::new();
    SHARED.get_or_init(|| Arc::new(LspManager::default())).clone()
}

/// Formats diagnostics for a file using the shared persistent LSP manager.
///
/// Never fails outward: a missing or broken language server yields `None` so an edit still succeeds.
pub async fn diagnose(root: &Path, path: &Path, text: &str) -> Option<String> {
    let diagnostics = shared().diagnose_file(root, path, text).await;
    if diagnostics.is_empty() {
        return None;
    }
    let mut out = String::from("\n\ndiagnostics:\n");
    for item in diagnostics {
        out.push_str(&format!("{}: {}: {}\n", item.line, item.severity, item.message));
    }
    Some(out)
}

/// Converts a filesystem path into a `file://` URI, canonicalizing when possible so servers match paths cleanly.
pub fn path_to_uri(path: &Path) -> String {
    let absolute = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    url::Url::from_file_path(&absolute)
        .map(|uri| uri.to_string())
        .unwrap_or_else(|()| format!("file://{}", absolute.to_string_lossy()))
}

/// Extracts a filesystem path string from a `file://` URI.
pub fn uri_to_path(uri: &str) -> String {
    url::Url::parse(uri)
        .ok()
        .and_then(|parsed| parsed.to_file_path().ok())
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|| uri.to_string())
}

/// Persistent manager caching warm LSP `Client` instances per `(root, language)`.
pub struct LspManager {
    configured: Vec<Server>,
    check_available: bool,
    clients: Mutex<HashMap<(PathBuf, String), Client>>,
}

impl Default for LspManager {
    fn default() -> Self {
        Self {
            configured: servers(),
            check_available: true,
            clients: Mutex::new(HashMap::new()),
        }
    }
}

impl LspManager {
    /// A manager over an explicit server list (useful for tests or custom server binaries).
    pub fn with_servers(servers: Vec<Server>) -> Self {
        Self {
            configured: servers,
            check_available: false,
            clients: Mutex::new(HashMap::new()),
        }
    }

    fn server_for(&self, path: &Path) -> Option<Server> {
        let extension = path.extension()?.to_str()?;
        self.configured
            .iter()
            .find(|server| server.extensions.iter().any(|known| *known == extension))
            .filter(|server| !self.check_available || which(&server.command[0]))
            .cloned()
    }

    fn language_for(&self, path: &Path) -> String {
        self.server_for(path)
            .map(|server| server.language)
            .unwrap_or_else(|| "plaintext".to_string())
    }

    /// Status of every configured language server for `root`.
    pub async fn status(&self, root: &Path) -> Vec<ServerStatus> {
        let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let mut clients = self.clients.lock().await;
        clients.retain(|_, client| client.is_alive());
        self.configured
            .iter()
            .map(|server| ServerStatus {
                language: server.language.clone(),
                root: canonical.to_string_lossy().into_owned(),
                available: !self.check_available || which(&server.command[0]),
                running: clients.contains_key(&(canonical.clone(), server.language.clone())),
            })
            .collect()
    }

    /// Syncs a single file into its language server and returns structured diagnostics.
    pub async fn diagnose_file(&self, root: &Path, path: &Path, text: &str) -> Vec<Diagnostic> {
        let Some(server) = self.server_for(path) else {
            return Vec::new();
        };
        let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let key = (canonical.clone(), server.language.clone());
        let mut clients = self.clients.lock().await;
        let Ok(client) = ensure_client(&mut clients, &canonical, &server).await else {
            return Vec::new();
        };
        if client.sync_with_language(path, &server.language, text).await.is_err() {
            if !client.is_alive() {
                clients.remove(&key);
            }
            return Vec::new();
        }
        let mut diagnostics = client.collect_for_file(path, DIAGNOSTIC_WINDOW).await;
        if diagnostics.is_empty() {
            diagnostics = client.pull_diagnostics(path).await;
        }
        diagnostics
    }

    /// Walks `root`, syncs matching source files (bounded by `max_files` per server), and collects diagnostics.
    pub async fn project_diagnostics(&self, root: &Path, max_files: usize) -> Vec<Diagnostic> {
        let files = collect_project_files(root, &self.configured, self.check_available, max_files.max(1));
        let mut by_language: HashMap<String, (Server, Vec<PathBuf>)> = HashMap::new();
        for (server, path) in files {
            by_language
                .entry(server.language.clone())
                .or_insert_with(|| (server, Vec::new()))
                .1
                .push(path);
        }
        let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let mut all = Vec::new();
        let mut clients = self.clients.lock().await;
        for (language, (server, paths)) in by_language {
            let key = (canonical.clone(), language.clone());
            let Ok(client) = ensure_client(&mut clients, &canonical, &server).await else {
                continue;
            };
            for path in &paths {
                let Ok(text) = tokio::fs::read_to_string(path).await else { continue };
                if client.sync_with_language(path, &language, &text).await.is_err() {
                    if !client.is_alive() {
                        clients.remove(&key);
                        break;
                    }
                    continue;
                }
                let mut diags = client.collect_for_file(path, PROJECT_DIAGNOSTIC_WINDOW).await;
                if diags.is_empty() {
                    diags = client.pull_diagnostics(path).await;
                }
                all.extend(diags);
            }
        }
        all
    }

    /// Hover documentation at 1-based `(line, character)`.
    pub async fn hover(&self, root: &Path, path: &Path, line: u64, character: u64) -> Result<Option<String>, String> {
        let server = self.server_for(path).ok_or_else(|| format!("no language server for {}", path.display()))?;
        let text = tokio::fs::read_to_string(path).await.map_err(|error| error.to_string())?;
        let language = self.language_for(path);
        let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let key = (canonical.clone(), server.language.clone());
        let mut clients = self.clients.lock().await;
        let client = ensure_client(&mut clients, &canonical, &server).await?;
        let result = match client.sync_with_language(path, &language, &text).await {
            Ok(()) => client.hover(path, line, character).await,
            Err(error) => Err(error),
        };
        if result.is_err() && !client.is_alive() {
            clients.remove(&key);
        }
        result
    }

    /// Go-to-definition locations at 1-based `(line, character)`.
    pub async fn definition(
        &self,
        root: &Path,
        path: &Path,
        line: u64,
        character: u64,
    ) -> Result<Vec<Location>, String> {
        let server = self.server_for(path).ok_or_else(|| format!("no language server for {}", path.display()))?;
        let text = tokio::fs::read_to_string(path).await.map_err(|error| error.to_string())?;
        let language = self.language_for(path);
        let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let key = (canonical.clone(), server.language.clone());
        let mut clients = self.clients.lock().await;
        let client = ensure_client(&mut clients, &canonical, &server).await?;
        let result = match client.sync_with_language(path, &language, &text).await {
            Ok(()) => client.definition(path, line, character).await,
            Err(error) => Err(error),
        };
        if result.is_err() && !client.is_alive() {
            clients.remove(&key);
        }
        result
    }

    /// Symbols declared inside `path`.
    pub async fn document_symbols(&self, root: &Path, path: &Path) -> Result<Vec<Symbol>, String> {
        let server = self.server_for(path).ok_or_else(|| format!("no language server for {}", path.display()))?;
        let text = tokio::fs::read_to_string(path).await.map_err(|error| error.to_string())?;
        let language = self.language_for(path);
        let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let key = (canonical.clone(), server.language.clone());
        let mut clients = self.clients.lock().await;
        let client = ensure_client(&mut clients, &canonical, &server).await?;
        let result = match client.sync_with_language(path, &language, &text).await {
            Ok(()) => client.document_symbols(path).await,
            Err(error) => Err(error),
        };
        if result.is_err() && !client.is_alive() {
            clients.remove(&key);
        }
        result
    }

    /// Workspace-wide symbols matching `query`. When `path` is given, queries that file's language server;
    /// otherwise queries all available/configured servers for `root`.
    pub async fn workspace_symbols(
        &self,
        root: &Path,
        path: Option<&Path>,
        query: &str,
    ) -> Result<Vec<Symbol>, String> {
        let targets: Vec<Server> = match path {
            Some(path) => vec![self
                .server_for(path)
                .ok_or_else(|| format!("no language server for {}", path.display()))?],
            None => self
                .configured
                .iter()
                .filter(|server| !self.check_available || which(&server.command[0]))
                .cloned()
                .collect(),
        };
        if targets.is_empty() {
            return Err("no language server available".to_string());
        }
        let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let mut clients = self.clients.lock().await;
        let mut symbols = Vec::new();
        let mut last_error = None;
        for server in targets {
            let key = (canonical.clone(), server.language.clone());
            match ensure_client(&mut clients, &canonical, &server).await {
                Ok(client) => match client.workspace_symbols(query).await {
                    Ok(found) => symbols.extend(found),
                    Err(error) => {
                        if !client.is_alive() {
                            clients.remove(&key);
                        }
                        last_error = Some(error);
                    }
                },
                Err(error) => last_error = Some(error),
            }
        }
        if symbols.is_empty() {
            if let Some(error) = last_error {
                return Err(error);
            }
        }
        Ok(symbols)
    }
}

async fn ensure_client<'a>(
    clients: &'a mut HashMap<(PathBuf, String), Client>,
    canonical: &Path,
    server: &Server,
) -> Result<&'a mut Client, String> {
    let key = (canonical.to_path_buf(), server.language.clone());
    let dead = clients.get_mut(&key).map(|client| !client.is_alive()).unwrap_or(false);
    if dead {
        clients.remove(&key);
    }
    if !clients.contains_key(&key) {
        let started = Client::start(server, canonical).await?;
        clients.insert(key.clone(), started);
    }
    clients.get_mut(&key).ok_or_else(|| "lsp: client missing".to_string())
}

fn collect_project_files(
    root: &Path,
    configured: &[Server],
    check_available: bool,
    max_per_server: usize,
) -> Vec<(Server, PathBuf)> {
    let available: Vec<&Server> = configured
        .iter()
        .filter(|server| !check_available || which(&server.command[0]))
        .collect();
    if available.is_empty() {
        return Vec::new();
    }
    let mut counts: HashMap<&str, usize> = HashMap::new();
    let mut out = Vec::new();
    let mut queue = VecDeque::from([(root.to_path_buf(), 0usize)]);
    let mut visited = 0usize;
    while let Some((dir, depth)) = queue.pop_front() {
        if depth > 8 || visited >= 20_000 {
            break;
        }
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        for entry in entries.flatten() {
            visited += 1;
            let name = entry.file_name().to_string_lossy().into_owned();
            if SKIPPED.contains(&name.as_str()) {
                continue;
            }
            let path = entry.path();
            if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
                queue.push_back((path, depth + 1));
                continue;
            }
            let Some(ext) = path.extension().and_then(|ext| ext.to_str()) else { continue };
            if let Some(server) = available.iter().find(|server| server.extensions.contains(&ext)) {
                let count = counts.entry(server.language.as_str()).or_default();
                if *count < max_per_server {
                    *count += 1;
                    out.push(((*server).clone(), path));
                }
            }
        }
    }
    out
}

pub struct Client {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next: i64,
    opened: HashMap<PathBuf, i64>,
    diagnostics: HashMap<String, Vec<Diagnostic>>,
    supports_pull_diagnostics: bool,
}

impl Client {
    pub async fn start(server: &Server, root: &Path) -> Result<Self, String> {
        let mut command = tokio::process::Command::new(&server.command[0]);
        command
            .args(&server.command[1..])
            .current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|error| error.to_string())?;
        let stdin = child.stdin.take().ok_or("lsp: no stdin")?;
        let stdout = child.stdout.take().ok_or("lsp: no stdout")?;
        let mut client = Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            next: 0,
            opened: HashMap::new(),
            diagnostics: HashMap::new(),
            supports_pull_diagnostics: false,
        };

        let root_uri = path_to_uri(root);
        let init = client
            .request(
                "initialize",
                json!({
                    "processId": std::process::id(),
                    "rootUri": root_uri,
                    "capabilities": {
                        "textDocument": {
                            "publishDiagnostics": {},
                            "hover": { "contentFormat": ["markdown", "plaintext"] },
                            "definition": {},
                            "documentSymbol": { "hierarchicalDocumentSymbolSupport": true },
                            "diagnostic": {}
                        },
                        "workspace": {
                            "symbol": {}
                        }
                    },
                }),
            )
            .await?;
        client.supports_pull_diagnostics = !init["capabilities"]["diagnosticProvider"].is_null();
        client.notify("initialized", json!({})).await?;
        Ok(client)
    }

    pub fn is_alive(&mut self) -> bool {
        self.child.try_wait().ok().flatten().is_none()
    }

    fn id(&mut self) -> i64 {
        self.next += 1;
        self.next
    }

    async fn send(&mut self, message: Value) -> Result<(), String> {
        let body = message.to_string();
        let frame = format!("Content-Length: {}\r\n\r\n{}", body.len(), body);
        self.stdin.write_all(frame.as_bytes()).await.map_err(|error| error.to_string())?;
        self.stdin.flush().await.map_err(|error| error.to_string())
    }

    pub async fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        self.send(json!({ "jsonrpc": "2.0", "method": method, "params": params })).await
    }

    pub async fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.id();
        self.send(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })).await?;
        let read = async {
            loop {
                let message = self.read().await?.ok_or("lsp: server closed the pipe")?;
                if message.get("method").and_then(Value::as_str) == Some("textDocument/publishDiagnostics") {
                    self.record_diagnostics(&message["params"]);
                    continue;
                }
                if message.get("id").and_then(Value::as_i64) == Some(id) {
                    if let Some(error) = message.get("error") {
                        return Err(error.to_string());
                    }
                    return Ok(message.get("result").cloned().unwrap_or(Value::Null));
                }
            }
        };
        tokio::time::timeout(REQUEST_TIMEOUT, read)
            .await
            .map_err(|_| format!("lsp: {method} timed out"))?
    }

    /// One framed message, or `None` at end of stream.
    async fn read(&mut self) -> Result<Option<Value>, String> {
        let mut length: Option<usize> = None;
        loop {
            let mut header = String::new();
            let read = self.stdout.read_line(&mut header).await.map_err(|error| error.to_string())?;
            if read == 0 {
                return Ok(None);
            }
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.trim().eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().ok();
                }
            }
        }
        let Some(length) = length else { return Err("lsp: frame without Content-Length".to_string()) };
        let mut body = vec![0u8; length];
        self.stdout.read_exact(&mut body).await.map_err(|error| error.to_string())?;
        Ok(serde_json::from_slice(&body).ok())
    }

    fn record_diagnostics(&mut self, params: &Value) -> String {
        let uri = params["uri"].as_str().unwrap_or_default();
        let file = uri_to_path(uri);
        let parsed = parse_diagnostics(&file, params["diagnostics"].as_array().map(Vec::as_slice).unwrap_or(&[]));
        self.diagnostics.insert(file.clone(), parsed);
        file
    }

    pub async fn open(&mut self, path: &Path, text: &str) -> Result<(), String> {
        let language = for_path(path).map(|server| server.language).unwrap_or_else(|| "plaintext".to_string());
        self.sync_with_language(path, &language, text).await
    }

    /// Opens the file on first touch or sends `textDocument/didChange` with an incremented version on updates.
    pub async fn sync_with_language(&mut self, path: &Path, language: &str, text: &str) -> Result<(), String> {
        let canonical = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let uri = path_to_uri(&canonical);
        if let Some(version) = self.opened.get_mut(&canonical) {
            *version += 1;
            let next_version = *version;
            self.notify(
                "textDocument/didChange",
                json!({
                    "textDocument": { "uri": uri, "version": next_version },
                    "contentChanges": [{ "text": text }],
                }),
            )
            .await
        } else {
            self.opened.insert(canonical, 1);
            self.notify(
                "textDocument/didOpen",
                json!({
                    "textDocument": {
                        "uri": uri,
                        "languageId": language,
                        "version": 1,
                        "text": text,
                    }
                }),
            )
            .await
        }
    }

    /// Collects `publishDiagnostics` notifications as human-readable lines until the window closes.
    pub async fn collect(&mut self, window: Duration) -> Vec<String> {
        self.collect_structured(window)
            .await
            .into_iter()
            .map(|item| format!("{}: {}: {}", item.line, item.severity, item.message))
            .collect()
    }

    /// Collects `publishDiagnostics` notifications as structured `Diagnostic` items until any arrive or the window closes.
    pub async fn collect_structured(&mut self, window: Duration) -> Vec<Diagnostic> {
        self.collect_internal(None, window).await
    }

    /// Collects `publishDiagnostics` for `path`, returning immediately once the server publishes for `path` (even if empty).
    pub async fn collect_for_file(&mut self, path: &Path, window: Duration) -> Vec<Diagnostic> {
        let target = path.canonicalize().unwrap_or_else(|_| path.to_path_buf()).to_string_lossy().into_owned();
        self.collect_internal(Some(&target), window).await
    }

    async fn collect_internal(&mut self, target: Option<&str>, window: Duration) -> Vec<Diagnostic> {
        let mut out = Vec::new();
        let deadline = tokio::time::Instant::now() + window;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return out;
            }
            let read = tokio::time::timeout(remaining, self.read()).await;
            let Ok(Ok(Some(message))) = read else { return out };
            if message["method"] != "textDocument/publishDiagnostics" {
                continue;
            }
            let file = self.record_diagnostics(&message["params"]);
            if let Some(list) = self.diagnostics.get(&file) {
                if target.is_none() || target == Some(file.as_str()) {
                    out.extend(list.iter().cloned());
                }
            }
            if target == Some(file.as_str()) || !out.is_empty() {
                return out;
            }
        }
    }

    /// Pull diagnostics (`textDocument/diagnostic`, LSP 3.17) for servers that advertised `diagnosticProvider`.
    pub async fn pull_diagnostics(&mut self, path: &Path) -> Vec<Diagnostic> {
        if !self.supports_pull_diagnostics {
            return Vec::new();
        }
        let uri = path_to_uri(path);
        let Ok(result) = self
            .request("textDocument/diagnostic", json!({ "textDocument": { "uri": uri } }))
            .await
        else {
            return Vec::new();
        };
        let file = path.canonicalize().unwrap_or_else(|_| path.to_path_buf()).to_string_lossy().into_owned();
        parse_diagnostics(&file, result["items"].as_array().map(Vec::as_slice).unwrap_or(&[]))
    }

    /// `textDocument/hover` at 1-based `(line, character)`.
    pub async fn hover(&mut self, path: &Path, line: u64, character: u64) -> Result<Option<String>, String> {
        let result = self
            .request(
                "textDocument/hover",
                json!({
                    "textDocument": { "uri": path_to_uri(path) },
                    "position": { "line": line.saturating_sub(1), "character": character.saturating_sub(1) },
                }),
            )
            .await?;
        if result.is_null() {
            return Ok(None);
        }
        Ok(extract_hover(&result["contents"]))
    }

    /// `textDocument/definition` at 1-based `(line, character)`.
    pub async fn definition(&mut self, path: &Path, line: u64, character: u64) -> Result<Vec<Location>, String> {
        let result = self
            .request(
                "textDocument/definition",
                json!({
                    "textDocument": { "uri": path_to_uri(path) },
                    "position": { "line": line.saturating_sub(1), "character": character.saturating_sub(1) },
                }),
            )
            .await?;
        Ok(parse_locations(&result))
    }

    /// `textDocument/documentSymbol` for `path`.
    pub async fn document_symbols(&mut self, path: &Path) -> Result<Vec<Symbol>, String> {
        let result = self
            .request(
                "textDocument/documentSymbol",
                json!({ "textDocument": { "uri": path_to_uri(path) } }),
            )
            .await?;
        let fallback_file = path.canonicalize().unwrap_or_else(|_| path.to_path_buf()).to_string_lossy().into_owned();
        Ok(parse_symbols(&result, &fallback_file))
    }

    /// `workspace/symbol` matching `query`.
    pub async fn workspace_symbols(&mut self, query: &str) -> Result<Vec<Symbol>, String> {
        let result = self.request("workspace/symbol", json!({ "query": query })).await?;
        Ok(parse_symbols(&result, ""))
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

fn parse_diagnostics(file: &str, items: &[Value]) -> Vec<Diagnostic> {
    items
        .iter()
        .map(|diagnostic| Diagnostic {
            file: file.to_string(),
            line: diagnostic["range"]["start"]["line"].as_u64().unwrap_or_default() + 1,
            column: diagnostic["range"]["start"]["character"].as_u64().unwrap_or_default() + 1,
            severity: match diagnostic["severity"].as_u64() {
                Some(1) => "error",
                Some(2) => "warning",
                _ => "info",
            }
            .to_string(),
            message: diagnostic["message"].as_str().unwrap_or_default().to_string(),
        })
        .collect()
}

fn extract_hover(contents: &Value) -> Option<String> {
    match contents {
        Value::Null => None,
        Value::String(text) => (!text.trim().is_empty()).then(|| text.trim().to_string()),
        Value::Object(map) => map
            .get("value")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(str::to_string),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().filter_map(extract_hover).collect();
            (!parts.is_empty()).then(|| parts.join("\n\n"))
        }
        _ => None,
    }
}

fn parse_locations(value: &Value) -> Vec<Location> {
    let items: &[Value] = match value {
        Value::Array(list) => list.as_slice(),
        Value::Object(_) => std::slice::from_ref(value),
        _ => return Vec::new(),
    };
    items
        .iter()
        .filter_map(|item| {
            let uri = item.get("uri").or_else(|| item.get("targetUri")).and_then(Value::as_str)?;
            let range = item.get("range").or_else(|| item.get("targetSelectionRange")).or_else(|| item.get("targetRange"))?;
            Some(Location {
                file: uri_to_path(uri),
                line: range["start"]["line"].as_u64().unwrap_or_default() + 1,
                column: range["start"]["character"].as_u64().unwrap_or_default() + 1,
            })
        })
        .collect()
}

fn symbol_kind(kind: u64) -> &'static str {
    match kind {
        1 => "file",
        2 => "module",
        3 => "namespace",
        4 => "package",
        5 => "class",
        6 => "method",
        7 => "property",
        8 => "field",
        9 => "constructor",
        10 => "enum",
        11 => "interface",
        12 => "function",
        13 => "variable",
        14 => "constant",
        15 => "string",
        16 => "number",
        17 => "boolean",
        18 => "array",
        19 => "object",
        20 => "key",
        21 => "null",
        22 => "enumMember",
        23 => "struct",
        24 => "event",
        25 => "operator",
        26 => "typeParameter",
        _ => "symbol",
    }
}

fn parse_symbols(value: &Value, fallback_file: &str) -> Vec<Symbol> {
    let Some(items) = value.as_array() else { return Vec::new() };
    let mut out = Vec::new();
    for item in items {
        collect_symbol(item, fallback_file, &mut out);
    }
    out
}

fn collect_symbol(item: &Value, fallback_file: &str, out: &mut Vec<Symbol>) {
    let Some(name) = item.get("name").and_then(Value::as_str) else { return };
    let kind = symbol_kind(item["kind"].as_u64().unwrap_or_default()).to_string();
    let detail = item.get("detail").and_then(Value::as_str).filter(|d| !d.is_empty()).map(str::to_string);
    if let Some(location) = item.get("location") {
        let file = location
            .get("uri")
            .and_then(Value::as_str)
            .map(uri_to_path)
            .unwrap_or_else(|| fallback_file.to_string());
        out.push(Symbol {
            name: name.to_string(),
            kind,
            file,
            line: location["range"]["start"]["line"].as_u64().unwrap_or_default() + 1,
            column: location["range"]["start"]["character"].as_u64().unwrap_or_default() + 1,
            detail,
        });
    } else {
        let range = item.get("selectionRange").or_else(|| item.get("range")).unwrap_or(&Value::Null);
        out.push(Symbol {
            name: name.to_string(),
            kind,
            file: fallback_file.to_string(),
            line: range["start"]["line"].as_u64().unwrap_or_default() + 1,
            column: range["start"]["character"].as_u64().unwrap_or_default() + 1,
            detail,
        });
        if let Some(children) = item.get("children").and_then(Value::as_array) {
            for child in children {
                collect_symbol(child, fallback_file, out);
            }
        }
    }
}

/// A path for a temporary project, used by the tests.
#[cfg(test)]
fn tempdir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir()
        .join(format!("oc-lsp-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fake server: diagnostics on open/change, plus hover, definition, documentSymbol, and workspace/symbol.
    const FAKE: &str = r#"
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
    sys.stdout.buffer.write(b"content-length: %d\r\n\r\n" % len(body) + body)
    sys.stdout.buffer.flush()

opens = 0
changes = 0

while True:
    message = read_message()
    if message is None:
        break
    method = message.get("method")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": message["id"], "result": {"capabilities": {"hoverProvider": True, "definitionProvider": True, "documentSymbolProvider": True, "workspaceSymbolProvider": True}}})
    elif method == "textDocument/didOpen":
        opens += 1
        uri = message["params"]["textDocument"]["uri"]
        text = message["params"]["textDocument"]["text"]
        diags = [{"range": {"start": {"line": 2, "character": 4}}, "severity": 1, "message": "unused variable"}] if "broken" in text else []
        send({"jsonrpc": "2.0", "method": "textDocument/publishDiagnostics", "params": {"uri": uri, "diagnostics": diags}})
    elif method == "textDocument/didChange":
        changes += 1
        uri = message["params"]["textDocument"]["uri"]
        text = message["params"]["contentChanges"][0]["text"]
        diags = [{"range": {"start": {"line": 0, "character": 0}}, "severity": 2, "message": "fixed warning"}] if "warn" in text else []
        send({"jsonrpc": "2.0", "method": "textDocument/publishDiagnostics", "params": {"uri": uri, "diagnostics": diags}})
    elif method == "textDocument/hover":
        send({"jsonrpc": "2.0", "id": message["id"], "result": {"contents": {"kind": "markdown", "value": f"fn answer() -> i32 (opens={opens}, changes={changes})"}}})
    elif method == "textDocument/definition":
        uri = message["params"]["textDocument"]["uri"]
        send({"jsonrpc": "2.0", "id": message["id"], "result": [{"uri": uri, "range": {"start": {"line": 0, "character": 3}, "end": {"line": 0, "character": 9}}}]})
    elif method == "textDocument/documentSymbol":
        send({"jsonrpc": "2.0", "id": message["id"], "result": [
            {"name": "answer", "kind": 12, "detail": "fn() -> i32",
             "range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 15}},
             "selectionRange": {"start": {"line": 0, "character": 3}, "end": {"line": 0, "character": 9}},
             "children": [{"name": "local_x", "kind": 13,
                           "range": {"start": {"line": 1, "character": 4}, "end": {"line": 1, "character": 11}},
                           "selectionRange": {"start": {"line": 1, "character": 4}, "end": {"line": 1, "character": 11}}}]}
        ]})
    elif method == "workspace/symbol":
        q = message["params"]["query"]
        send({"jsonrpc": "2.0", "id": message["id"], "result": [
            {"name": f"match_{q}", "kind": 23,
             "location": {"uri": "file:///tmp/lib.py", "range": {"start": {"line": 4, "character": 2}, "end": {"line": 4, "character": 10}}}}
        ]})
"#;

    #[tokio::test]
    async fn reads_a_published_diagnostic() {
        let dir = tempdir();
        let script_dir = tempdir();
        let script = script_dir.join("fake_lsp.py");
        std::fs::write(&script, FAKE).unwrap();
        let server = Server {
            language: "fake".to_string(),
            command: vec!["python3".to_string(), script.to_string_lossy().into_owned()],
            extensions: vec!["py"],
        };
        let mut client = Client::start(&server, &dir).await.expect("starts");
        let file = dir.join("a.py");
        std::fs::write(&file, "broken = 1\n").unwrap();
        client.open(&file, "broken = 1\n").await.expect("opens");
        let diagnostics = client.collect(Duration::from_secs(5)).await;
        assert_eq!(diagnostics, vec!["3: error: unused variable".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&script_dir);
    }

    #[tokio::test]
    async fn manager_reuses_client_for_diagnostics_hover_definition_and_symbols() {
        let dir = tempdir();
        let script_dir = tempdir();
        let script = script_dir.join("fake_lsp.py");
        std::fs::write(&script, FAKE).unwrap();
        let server = Server {
            language: "fake".to_string(),
            command: vec!["python3".to_string(), script.to_string_lossy().into_owned()],
            extensions: vec!["py"],
        };
        let manager = LspManager::with_servers(vec![server]);
        let file_a = dir.join("a.py");
        let file_b = dir.join("sub").join("b.py");
        std::fs::create_dir_all(file_b.parent().unwrap()).unwrap();
        std::fs::write(&file_a, "broken = 1\n").unwrap();
        std::fs::write(&file_b, "clean = 2\n").unwrap();

        let project = manager.project_diagnostics(&dir, 16).await;
        assert_eq!(project.len(), 1, "expected only broken file diagnostic: {project:?}");
        assert_eq!(project[0].severity, "error");
        assert_eq!(project[0].column, 5);

        // Second sync uses didChange, not a cold restart, and hover reports opens=2 (a+b), changes=1.
        std::fs::write(&file_a, "warn = 1\n").unwrap();
        let updated = manager.diagnose_file(&dir, &file_a, "warn = 1\n").await;
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].severity, "warning");

        let hover = manager.hover(&dir, &file_a, 1, 4).await.expect("hover").expect("contents");
        assert!(hover.contains("opens=2") && hover.contains("changes=2"), "expected cached client reuse: {hover}");

        let defs = manager.definition(&dir, &file_a, 1, 4).await.expect("definition");
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].line, 1);
        assert_eq!(defs[0].column, 4);

        let doc_syms = manager.document_symbols(&dir, &file_a).await.expect("doc symbols");
        assert_eq!(doc_syms.len(), 2);
        assert_eq!(doc_syms[0].name, "answer");
        assert_eq!(doc_syms[0].kind, "function");
        assert_eq!(doc_syms[1].name, "local_x");

        let ws_syms = manager.workspace_symbols(&dir, Some(&file_a), "Cfg").await.expect("ws symbols");
        assert_eq!(ws_syms.len(), 1);
        assert_eq!(ws_syms[0].name, "match_Cfg");
        assert_eq!(ws_syms[0].kind, "struct");
        assert_eq!(ws_syms[0].line, 5);

        let status = manager.status(&dir).await;
        assert_eq!(status.len(), 1);
        assert!(status[0].running);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn picks_a_server_by_extension() {
        let server = for_path(Path::new("a.rs"));
        // rust-analyzer is installed in the sandbox; the mapping is what this asserts, not the binary.
        assert!(server.map(|server| server.language == "rust").unwrap_or(true));
        assert!(for_path(Path::new("a.unknown")).is_none());
    }

    #[tokio::test]
    #[ignore = "requires a real rust-analyzer binary"]
    async fn real_rust_analyzer_reports_a_type_error_and_hover() {
        let Ok(output) = std::process::Command::new("rustup").args(["which", "rust-analyzer"]).output() else {
            return;
        };
        if !output.status.success() {
            return;
        }
        let binary = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !Path::new(&binary).exists() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("opencode-lsp-real-{}", crate::session::id("t")));
        std::fs::create_dir_all(dir.join("src")).expect("project");
        std::fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname = \"probe\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .expect("manifest");
        let source = "fn main() {\n    let value: i32 = \"text\";\n    println!(\"{value}\");\n}\n\nfn answer() -> i32 {\n    42\n}\n";
        let file = dir.join("src/main.rs");
        std::fs::write(&file, source).expect("source");

        let manager = LspManager::with_servers(vec![Server {
            language: "rust".to_string(),
            command: vec![binary],
            extensions: vec!["rs"],
        }]);
        let mut diagnostics = Vec::new();
        for _ in 0..15 {
            diagnostics = manager.diagnose_file(&dir, &file, source).await;
            if !diagnostics.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1000)).await;
        }
        assert!(!diagnostics.is_empty(), "rust-analyzer reported no diagnostics");
        assert!(
            diagnostics.iter().any(|diagnostic| diagnostic.message.contains("mismatched types")),
            "expected the type error: {diagnostics:?}"
        );
        let mut hover = None;
        for _ in 0..15 {
            hover = manager.hover(&dir, &file, 6, 4).await.expect("hover");
            if hover.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(hover.as_ref().is_some_and(|text| text.contains("i32")), "expected a hover type: {hover:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
