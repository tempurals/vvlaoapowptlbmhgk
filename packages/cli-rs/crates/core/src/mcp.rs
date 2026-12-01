//! The MCP client: a local Model Context Protocol server over stdio, ported from `packages/core/src/mcp`.
//!
//! MCP speaks JSON-RPC 2.0 with one JSON document per line. The client spawns the server's command, performs the
//! `initialize` handshake, then offers `tools/list` and `tools/call`. Every read is bounded by a timeout so a server
//! that hangs cannot hold a turn open, and the child is killed when the client drops.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};

/// How long a request may take before the server is considered broken.
pub const TIMEOUT: Duration = Duration::from_secs(30);

/// One configured server, from the `mcp` section of `opencode.jsonc`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Server {
    pub name: String,
    /// `command` is the program and its arguments; `command[0]` is the program.
    pub command: Vec<String>,
    pub environment: BTreeMap<String, String>,
}

impl Server {
    /// Reads the `mcp` map. A `remote` entry needs a transport this port does not have yet, so it is skipped.
    pub fn from_config(value: &Value) -> Vec<Self> {
        let Some(map) = value.get("mcp").and_then(Value::as_object) else { return Vec::new() };
        map.iter()
            .filter_map(|(name, entry)| {
                let kind = entry.get("type").and_then(Value::as_str).unwrap_or("local");
                if kind != "local" {
                    return None;
                }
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
                Some(Self { name: name.clone(), command, environment })
            })
            .collect()
    }
}

/// A running server and its JSON-RPC state.
pub struct Client {
    name: String,
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next: i64,
}

impl Client {
    /// Spawns the server and runs the `initialize` handshake.
    pub async fn start(server: &Server) -> Result<Self, String> {
        let mut command = tokio::process::Command::new(&server.command[0]);
        command
            .args(&server.command[1..])
            .envs(&server.environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|error| format!("{}: {error}", server.name))?;
        let stdin = child.stdin.take().ok_or("mcp: no stdin")?;
        let stdout = child.stdout.take().ok_or("mcp: no stdout")?;
        let mut client = Self { name: server.name.clone(), child, stdin, stdout: BufReader::new(stdout), next: 0 };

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

    async fn write(&mut self, message: Value) -> Result<(), String> {
        let mut line = message.to_string();
        line.push('\n');
        self.stdin.write_all(line.as_bytes()).await.map_err(|error| error.to_string())?;
        self.stdin.flush().await.map_err(|error| error.to_string())
    }

    pub async fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        self.write(json!({ "jsonrpc": "2.0", "method": method, "params": params })).await
    }

    /// Sends a request and waits for the reply with its id, skipping notifications and unrelated replies.
    pub async fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.id();
        self.write(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })).await?;
        let read = async {
            let mut line = String::new();
            loop {
                line.clear();
                let read = self.stdout.read_line(&mut line).await.map_err(|error| error.to_string())?;
                if read == 0 {
                    return Err(format!("{}: server closed the pipe", self.name));
                }
                let Ok(message) = serde_json::from_str::<Value>(line.trim()) else { continue };
                if message.get("id").and_then(Value::as_i64) != Some(id) {
                    continue;
                }
                if let Some(error) = message.get("error") {
                    return Err(format!("{}: {error}", self.name));
                }
                return Ok(message.get("result").cloned().unwrap_or(Value::Null));
            }
        };
        tokio::time::timeout(TIMEOUT, read).await.map_err(|_| format!("{}: timed out", self.name))?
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

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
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
        Server {
            name: "fake".to_string(),
            command: vec!["python3".to_string(), script.to_string_lossy().into_owned()],
            environment: BTreeMap::new(),
        }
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
    async fn reads_only_local_servers_from_config() {
        let config = json!({
            "mcp": {
                "local-one": { "type": "local", "command": ["node", "server.js"], "environment": { "TOKEN": "x" } },
                "remote-one": { "type": "remote", "url": "https://example.com/mcp" },
                "broken": { "type": "local" }
            }
        });
        let servers = Server::from_config(&config);
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].name, "local-one");
        assert_eq!(servers[0].command, vec!["node", "server.js"]);
        assert_eq!(servers[0].environment.get("TOKEN").map(String::as_str), Some("x"));
    }
}
