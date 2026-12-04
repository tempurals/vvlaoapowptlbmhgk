//! A tiny PTY vault process: it holds only duplicated PTY master descriptors, so a restarted server can reclaim them
//! and resume terminals whose children outlived the server. Metadata rides along as JSON.
//!
//! Protocol (one JSON line per sendmsg, optional SCM_RIGHTS descriptor):
//!   handoff {id, info, session} + fd  -> {ok}
//!   reclaim {id}                      <- {ok, info, session} + fd
//!   list                              <- {ok, entries: [{id, info, session}]}
//!   forget {id}                       -> {ok}
//!   shutdown                          -> {ok}, then exit

use std::collections::HashMap;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::{Arc, Mutex};

use rustix::net::{
    recvmsg, sendmsg, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags,
};
use serde_json::{json, Value};

const MAX_MESSAGE: usize = 64 * 1024;

pub struct Client {
    stream: Mutex<UnixStream>,
}

struct Entry {
    info: Value,
    session: String,
    fd: OwnedFd,
}

impl Client {
    pub fn connect(path: &Path) -> io::Result<Self> {
        let stream = UnixStream::connect(path)?;
        stream.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(std::time::Duration::from_secs(5)))?;
        Ok(Self { stream: Mutex::new(stream) })
    }

    fn request(&self, request: &Value, fd: Option<BorrowedFd>) -> io::Result<(Value, Option<OwnedFd>)> {
        let stream = self.stream.lock().unwrap_or_else(|poison| poison.into_inner());
        let line = serde_json::to_vec(request).map_err(io::Error::other)?;
        send(&stream, &line, fd)?;
        let (line, fd) = recv(&stream)?;
        let value = serde_json::from_slice(&line).map_err(io::Error::other)?;
        Ok((value, fd))
    }

    pub fn handoff(&self, id: &str, info: &Value, session: &str, fd: BorrowedFd) -> io::Result<()> {
        let request = json!({ "op": "handoff", "id": id, "info": info, "session": session });
        let (response, _) = self.request(&request, Some(fd))?;
        if response["ok"] != json!(true) {
            return Err(io::Error::other("pty vault refused the handoff"));
        }
        Ok(())
    }

    pub fn reclaim(&self, id: &str) -> io::Result<Option<(Value, String, OwnedFd)>> {
        let (response, fd) = self.request(&json!({ "op": "reclaim", "id": id }), None)?;
        if response["ok"] != json!(true) {
            return Ok(None);
        }
        let Some(fd) = fd else { return Ok(None) };
        Ok(Some((
            response["info"].clone(),
            response["session"].as_str().unwrap_or_default().to_string(),
            fd,
        )))
    }

    pub fn list(&self) -> io::Result<Vec<Value>> {
        let (response, _) = self.request(&json!({ "op": "list" }), None)?;
        Ok(response["entries"].as_array().cloned().unwrap_or_default())
    }

    pub fn forget(&self, id: &str) -> io::Result<()> {
        let _ = self.request(&json!({ "op": "forget", "id": id }), None)?;
        Ok(())
    }

    pub fn shutdown(&self) -> io::Result<()> {
        let _ = self.request(&json!({ "op": "shutdown" }), None)?;
        Ok(())
    }
}

/// Connects to the vault at `socket`, starting one if needed.
pub fn ensure(socket: &Path) -> io::Result<Arc<Client>> {
    if let Ok(client) = Client::connect(socket) {
        return Ok(Arc::new(client));
    }
    if let Some(parent) = socket.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let exe = std::env::current_exe()?;
    let mut command = std::process::Command::new(exe);
    command
        .arg("--pty-daemon")
        .arg(socket)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    command.spawn()?;
    for _ in 0..150 {
        std::thread::sleep(std::time::Duration::from_millis(20));
        if let Ok(client) = Client::connect(socket) {
            return Ok(Arc::new(client));
        }
    }
    Err(io::Error::other("the pty vault did not start"))
}

/// Runs the vault until killed. One lock serializes metadata and descriptors.
pub fn serve(socket: &Path) -> io::Result<()> {
    let _ = std::fs::remove_file(socket);
    if let Some(parent) = socket.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let listener = UnixListener::bind(socket)?;
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600));
    }
    let entries: Arc<Mutex<HashMap<String, Entry>>> = Arc::new(Mutex::new(HashMap::new()));
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let entries = entries.clone();
        std::thread::spawn(move || handle(stream, entries));
    }
    Ok(())
}

fn handle(stream: UnixStream, entries: Arc<Mutex<HashMap<String, Entry>>>) {
    loop {
        let (line, fd) = match recv(&stream) {
            Ok(message) => message,
            Err(_) => return,
        };
        let Ok(request) = serde_json::from_slice::<Value>(&line) else { continue };
        let id = request["id"].as_str().unwrap_or_default().to_string();
        let response = match request["op"].as_str().unwrap_or_default() {
            "handoff" => match fd {
                Some(fd) => {
                    entries.lock().unwrap_or_else(|poison| poison.into_inner()).insert(
                        id,
                        Entry {
                            info: request["info"].clone(),
                            session: request["session"].as_str().unwrap_or_default().to_string(),
                            fd,
                        },
                    );
                    json!({ "ok": true })
                }
                None => json!({ "ok": false, "error": "no descriptor" }),
            },
            "reclaim" => {
                let entry = entries.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&id);
                match entry {
                    Some(entry) => {
                        let response = json!({ "ok": true, "info": entry.info, "session": entry.session });
                        let _ = send(&stream, response.to_string().as_bytes(), Some(entry.fd.as_fd()));
                        continue;
                    }
                    None => json!({ "ok": false }),
                }
            }
            "list" => {
                let entries = entries.lock().unwrap_or_else(|poison| poison.into_inner());
                let list: Vec<Value> = entries
                    .iter()
                    .map(|(id, entry)| json!({ "id": id, "info": entry.info, "session": entry.session }))
                    .collect();
                json!({ "ok": true, "entries": list })
            }
            "forget" => {
                entries.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&id);
                json!({ "ok": true })
            }
            "shutdown" => {
                entries.lock().unwrap_or_else(|poison| poison.into_inner()).clear();
                let _ = send(&stream, json!({ "ok": true }).to_string().as_bytes(), None);
                std::thread::sleep(std::time::Duration::from_millis(50));
                std::process::exit(0);
            }
            _ => json!({ "ok": false, "error": "unknown operation" }),
        };
        if send(&stream, response.to_string().as_bytes(), None).is_err() {
            return;
        }
    }
}

fn send(stream: &UnixStream, line: &[u8], fd: Option<BorrowedFd>) -> io::Result<()> {
    let mut framed = Vec::with_capacity(line.len() + 1);
    framed.extend_from_slice(line);
    framed.push(b'\n');
    let iov = [io::IoSlice::new(&framed)];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    let descriptors = fd.map(|fd| [fd]);
    if let Some(descriptors) = &descriptors {
        if !control.push(SendAncillaryMessage::ScmRights(descriptors)) {
            return Err(io::Error::other("could not attach the terminal descriptor"));
        }
    }
    sendmsg(stream, &iov, &mut control, SendFlags::empty())?;
    Ok(())
}

fn recv(stream: &UnixStream) -> io::Result<(Vec<u8>, Option<OwnedFd>)> {
    let mut line = Vec::new();
    let mut descriptor = None;
    loop {
        let mut buffer = [0u8; MAX_MESSAGE];
        let mut iov = [io::IoSliceMut::new(&mut buffer)];
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = RecvAncillaryBuffer::new(&mut space);
        let message = recvmsg(stream, &mut iov, &mut control, RecvFlags::empty())?;
        if message.bytes == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the vault peer closed"));
        }
        for ancillary in control.drain() {
            if let RecvAncillaryMessage::ScmRights(mut fds) = ancillary {
                descriptor = descriptor.or_else(|| fds.next());
            }
        }
        line.extend_from_slice(&buffer[..message.bytes]);
        if line.contains(&b'\n') {
            break;
        }
        if line.len() > MAX_MESSAGE {
            return Err(io::Error::other("the vault message was too large"));
        }
    }
    if let Some(position) = line.iter().position(|byte| *byte == b'\n') {
        line.truncate(position);
    }
    Ok((line, descriptor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn descriptors_round_trip_through_the_vault_process() {
        let binary = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/release/opencode-server");
        if !binary.exists() {
            return;
        }
        let root = std::env::temp_dir().join(opencode_core::session::id("vault-test"));
        std::fs::create_dir_all(&root).unwrap();
        let socket = root.join("vault.sock");
        let mut daemon = std::process::Command::new(binary)
            .arg("--pty-daemon")
            .arg(&socket)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let client = {
            let mut found = None;
            for _ in 0..100 {
                if let Ok(client) = Client::connect(&socket) {
                    found = Some(client);
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            found.expect("vault starts")
        };
        let file = std::fs::File::open("/dev/null").unwrap();
        client.handoff("pty_1", &serde_json::json!({"status": "running"}), "ses_1", file.as_fd()).expect("handoff");
        let entries = client.list().expect("list");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["id"], "pty_1");
        let (info, session, fd) = client.reclaim("pty_1").expect("reclaim").expect("entry");
        assert_eq!(info["status"], "running");
        assert_eq!(session, "ses_1");
        drop(fd);
        assert!(client.list().unwrap().is_empty());
        client.shutdown().unwrap();
        let _ = daemon.wait();
        let _ = std::fs::remove_dir_all(root);
    }
}
