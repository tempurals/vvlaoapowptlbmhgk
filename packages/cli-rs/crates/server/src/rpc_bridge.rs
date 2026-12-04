//! External plugin RPC hosts. A host process connects to a Unix socket and registers an id with the methods it
//! handles; `POST /api/rpc/{id}/{method}` then forwards the call to that host and returns its output.
//!
//! Protocol: one JSON object per line. Host to server:
//!   {"op":"register","id":"demo","methods":["echo"]}  -> {"ok":true}
//!   {"op":"unregister","id":"demo"}                    -> {"ok":true}
//!   {"callID":"…","output":…} or {"callID":"…","error":{"type":…,"message":…,"data":…}}
//! Server to host:
//!   {"op":"call","callID":"…","id":"demo","method":"echo","input":…}
//!
//! Registrations stack per id: the newest one handles calls, and disposing it falls back to the previous one,
//! matching the in-process registry's latest-handler semantics. A host that disconnects loses its registrations and
//! any call still waiting on it fails as internal.

use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot};

const CALL_TIMEOUT: Duration = Duration::from_secs(30);

pub struct Bridge {
    registrations: Mutex<HashMap<String, Vec<Registration>>>,
    pending: Mutex<HashMap<String, (oneshot::Sender<Reply>, u64)>>,
    connections: AtomicU64,
}

struct Registration {
    methods: Vec<String>,
    calls: mpsc::Sender<Value>,
    connection: u64,
}

enum Reply {
    Output(Value),
    HostError { kind: String, message: String, data: Option<Value> },
}

/// Why a dispatched call did not produce an output.
pub enum Failure {
    Unavailable(String),
    MethodNotFound(String),
    HostError { kind: String, message: String, data: Option<Value> },
    Internal,
}

impl Bridge {
    /// Binds `socket` and accepts plugin hosts until the process ends.
    pub async fn serve(socket: PathBuf) -> std::io::Result<Arc<Self>> {
        let _ = std::fs::remove_file(&socket);
        if let Some(parent) = socket.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let listener = UnixListener::bind(&socket)?;
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600));
        }
        let bridge = Arc::new(Self {
            registrations: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            connections: AtomicU64::new(0),
        });
        let acceptor = bridge.clone();
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        tokio::spawn(handle(stream, acceptor.clone()));
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(bridge)
    }

    /// Forwards one call to the host registered for `id`. The last registration wins.
    pub async fn call(&self, id: &str, method: &str, input: Value) -> Result<Value, Failure> {
        let (calls, methods, connection) = {
            let registrations = self.registrations.lock().unwrap_or_else(|poison| poison.into_inner());
            let Some(registration) = registrations.get(id).and_then(|entries| entries.last()) else {
                return Err(Failure::Unavailable(format!("RPC is unavailable: {id}")));
            };
            (registration.calls.clone(), registration.methods.clone(), registration.connection)
        };
        if !methods.iter().any(|candidate| candidate == method) {
            return Err(Failure::MethodNotFound(format!("Unknown RPC method: {id}.{method}")));
        }
        let call_id = opencode_core::session::id("rpc");
        let (sender, receiver) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(call_id.clone(), (sender, connection));
        let request = json!({
            "op": "call",
            "callID": call_id,
            "id": id,
            "method": method,
            "input": input,
        });
        if calls.send(request).await.is_err() {
            self.pending.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&call_id);
            return Err(Failure::Unavailable(format!("RPC is unavailable: {id}")));
        }
        match tokio::time::timeout(CALL_TIMEOUT, receiver).await {
            Ok(Ok(Reply::Output(output))) => Ok(output),
            Ok(Ok(Reply::HostError { kind, message, data })) => {
                Err(Failure::HostError { kind, message, data })
            }
            _ => {
                self.pending.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&call_id);
                Err(Failure::Internal)
            }
        }
    }

}


/// Delivers a host's reply to the call waiting on `callID`.
fn resolve(bridge: &Bridge, message: &Value) {
    let Some(call_id) = message["callID"].as_str() else { return };
    let sender = bridge
        .pending
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .remove(call_id);
    let Some((sender, _)) = sender else { return };
    let reply = if let Some(error) = message.get("error") {
        Reply::HostError {
            kind: error["type"].as_str().unwrap_or("rpc.failed").to_string(),
            message: error["message"].as_str().unwrap_or("RPC call failed").to_string(),
            data: error.get("data").filter(|data| !data.is_null()).cloned(),
        }
    } else {
        Reply::Output(message.get("output").cloned().unwrap_or(Value::Null))
    };
    let _ = sender.send(reply);
}

async fn handle(stream: UnixStream, bridge: Arc<Bridge>) {
    let connection = bridge.connections.fetch_add(1, Ordering::Relaxed);
    let (read, mut write) = stream.into_split();
    let (sender, mut outbox) = mpsc::channel::<Value>(64);
    tokio::spawn(async move {
        while let Some(message) = outbox.recv().await {
            let mut line = message.to_string();
            line.push('\n');
            if write.write_all(line.as_bytes()).await.is_err() {
                break;
            }
        }
    });

    let mut lines = BufReader::new(read).lines();
    let mut owned: Vec<String> = Vec::new();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(message) = serde_json::from_str::<Value>(&line) else { continue };
        match message["op"].as_str().unwrap_or_default() {
            "register" => {
                let Some(id) = message["id"].as_str().filter(|id| !id.is_empty()) else { continue };
                let methods: Vec<String> = message["methods"]
                    .as_array()
                    .map(|methods| methods.iter().filter_map(Value::as_str).map(str::to_string).collect())
                    .unwrap_or_default();
                if methods.is_empty() {
                    let _ = sender.send(json!({ "ok": false, "error": "no methods" })).await;
                    continue;
                }
                bridge
                    .registrations
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .entry(id.to_string())
                    .or_default()
                    .push(Registration { methods, calls: sender.clone(), connection });
                owned.push(id.to_string());
                let _ = sender.send(json!({ "ok": true })).await;
            }
            "unregister" => {
                let Some(id) = message["id"].as_str() else { continue };
                {
                    let mut registrations = bridge.registrations.lock().unwrap_or_else(|poison| poison.into_inner());
                    if let Some(entries) = registrations.get_mut(id) {
                        entries.retain(|registration| registration.connection != connection);
                        if entries.is_empty() {
                            registrations.remove(id);
                            owned.retain(|owned| owned != id);
                        }
                    }
                }
                let _ = sender.send(json!({ "ok": true })).await;
            }
            "result" | "" if message.get("callID").is_some() => resolve(&bridge, &message),
            _ => {}
        }
    }

    {
        let mut registrations = bridge.registrations.lock().unwrap_or_else(|poison| poison.into_inner());
        registrations.retain(|_, entries| {
            entries.retain(|registration| registration.connection != connection);
            !entries.is_empty()
        });
    }
    let mut pending = bridge.pending.lock().unwrap_or_else(|poison| poison.into_inner());
    pending.retain(|_, (_, owner)| *owner != connection);
}
