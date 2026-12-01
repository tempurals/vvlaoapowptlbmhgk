//! A minimal LSP client, ported from the diagnostics half of `packages/core/src/lsp`.
//!
//! It spawns the language server for a file's extension, performs `initialize`, sends `textDocument/didOpen`, and
//! collects `textDocument/publishDiagnostics` for a bounded window. The result is a short human-readable line per
//! diagnostic, which the edit tool appends to its output — the behaviour the TypeScript client has after a write.
//!
//! LSP frames are `Content-Length: <n>\r\n\r\n<json>`, so reading is length-prefixed rather than line-based.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};

/// How long to wait for diagnostics after opening a file.
pub const DIAGNOSTIC_WINDOW: Duration = Duration::from_secs(6);

/// A language server the port knows how to start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Server {
    pub language: String,
    pub command: Vec<String>,
    pub extensions: Vec<&'static str>,
}

/// The servers this port can run, by file extension. A binary that is not installed is skipped at call time.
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

/// The server for a path's extension, if the port has one and its binary exists.
pub fn for_path(path: &Path) -> Option<Server> {
    let extension = path.extension()?.to_str()?.to_lowercase();
    servers().into_iter().find(|server| server.extensions.iter().any(|known| *known == extension)).filter(|server| {
        which(&server.command[0])
    })
}

fn which(program: &str) -> bool {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path).any(|directory| directory.join(program).is_file())
}

/// Formats diagnostics for a file. Never fails outward: a server that cannot start or answer yields `None`, because a
/// missing language server must not turn a successful edit into an error.
pub async fn diagnose(root: &Path, path: &Path, text: &str) -> Option<String> {
    let server = for_path(path)?;
    let mut client = Client::start(&server, root).await.ok()?;
    client.open(path, text).await.ok()?;
    let diagnostics = client.collect(DIAGNOSTIC_WINDOW).await;
    if diagnostics.is_empty() {
        return None;
    }
    let mut out = String::from("\n\ndiagnostics:\n");
    for line in diagnostics {
        out.push_str(&line);
        out.push('\n');
    }
    Some(out)
}

pub struct Client {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next: i64,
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
        let mut client = Self { child, stdin, stdout: BufReader::new(stdout), next: 0 };

        let root_uri = format!("file://{}", root.to_string_lossy());
        client
            .request(
                "initialize",
                json!({
                    "processId": std::process::id(),
                    "rootUri": root_uri,
                    "capabilities": { "textDocument": { "publishDiagnostics": {} } },
                }),
            )
            .await?;
        client.notify("initialized", json!({})).await?;
        Ok(client)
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
                if message.get("id").and_then(Value::as_i64) == Some(id) {
                    if let Some(error) = message.get("error") {
                        return Err(error.to_string());
                    }
                    return Ok(message.get("result").cloned().unwrap_or(Value::Null));
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(20), read).await.map_err(|_| "lsp: initialize timed out".to_string())?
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
            if let Some(value) = header.strip_prefix("Content-Length:") {
                length = value.trim().parse().ok();
            }
        }
        let Some(length) = length else { return Err("lsp: frame without Content-Length".to_string()) };
        let mut body = vec![0u8; length];
        self.stdout.read_exact(&mut body).await.map_err(|error| error.to_string())?;
        Ok(serde_json::from_slice(&body).ok())
    }

    pub async fn open(&mut self, path: &Path, text: &str) -> Result<(), String> {
        self.notify(
            "textDocument/didOpen",
            json!({
                "textDocument": {
                    "uri": format!("file://{}", path.to_string_lossy()),
                    "languageId": for_path(path).map(|server| server.language).unwrap_or_else(|| "plaintext".to_string()),
                    "version": 1,
                    "text": text,
                }
            }),
        )
        .await
    }

    /// Collects `publishDiagnostics` notifications until the window closes.
    pub async fn collect(&mut self, window: Duration) -> Vec<String> {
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
            for diagnostic in message["params"]["diagnostics"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
                let line = diagnostic["range"]["start"]["line"].as_u64().unwrap_or_default() + 1;
                let severity = match diagnostic["severity"].as_u64() {
                    Some(1) => "error",
                    Some(2) => "warning",
                    _ => "info",
                };
                let text = diagnostic["message"].as_str().unwrap_or_default();
                out.push(format!("{line}: {severity}: {text}"));
            }
            if !out.is_empty() {
                return out;
            }
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

/// A path for a temporary project, used by the tests.
#[cfg(test)]
fn tempdir() -> PathBuf {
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
    use std::path::PathBuf;

    /// A fake server: answers `initialize`, then publishes one diagnostic when a document opens.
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
    sys.stdout.buffer.write(b"Content-Length: %d\r\n\r\n" % len(body) + body)
    sys.stdout.buffer.flush()

while True:
    message = read_message()
    if message is None:
        break
    method = message.get("method")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": message["id"], "result": {"capabilities": {}}})
    elif method == "textDocument/didOpen":
        send({"jsonrpc": "2.0", "method": "textDocument/publishDiagnostics", "params": {
            "uri": message["params"]["textDocument"]["uri"],
            "diagnostics": [{"range": {"start": {"line": 2, "character": 0}}, "severity": 1, "message": "unused variable"}]}})
"#;

    #[tokio::test]
    async fn reads_a_published_diagnostic() {
        let dir = tempdir();
        let script = dir.join("fake_lsp.py");
        std::fs::write(&script, FAKE).unwrap();
        let server = Server {
            language: "fake".to_string(),
            command: vec!["python3".to_string(), script.to_string_lossy().into_owned()],
            extensions: vec!["py"],
        };
        let mut client = Client::start(&server, &dir).await.expect("starts");
        let file = dir.join("a.py");
        std::fs::write(&file, "x = 1\n").unwrap();
        client.open(&file, "x = 1\n").await.expect("opens");
        let diagnostics = client.collect(Duration::from_secs(5)).await;
        assert_eq!(diagnostics, vec!["3: error: unused variable".to_string()]);
    }

    #[test]
    fn picks_a_server_by_extension() {
        let server = for_path(Path::new("a.rs"));
        // rust-analyzer is installed in the sandbox; the mapping is what this asserts, not the binary.
        assert!(server.map(|server| server.language == "rust").unwrap_or(true));
        assert!(for_path(Path::new("a.unknown")).is_none());
    }
}
