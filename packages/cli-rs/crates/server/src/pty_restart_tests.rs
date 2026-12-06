use super::*;
use futures_util::{SinkExt, StreamExt};
use std::process::{Child, Command, Stdio};
use tokio_tungstenite::tungstenite::Message as ClientMessage;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn server_binary() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/release/opencode-server")
}

fn spawn(root: &std::path::Path, port: u16, directory: &std::path::Path) -> Child {
    let mut command = Command::new(server_binary());
    command
        .arg("--port")
        .arg(port.to_string())
        .arg("--directory")
        .arg(directory)
        .env("HOME", root.join("home"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command.spawn().expect("server")
}

async fn ready(base: &str) {
    for _ in 0..200 {
        if opencode_api::transport::fetch(opencode_core::provider::client().get(format!("{base}/api/info")))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("server did not start");
}

async fn wait_for(
    socket: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    needle: &str,
) -> String {
    let mut seen = String::new();
    for _ in 0..100 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), socket.next())
            .await
            .expect("frame")
            .expect("open")
            .expect("ok");
        match frame {
            ClientMessage::Text(text) => seen.push_str(&text),
            ClientMessage::Binary(bytes) => seen.push_str(&String::from_utf8_lossy(&bytes)),
            ClientMessage::Close(_) => break,
            _ => {}
        }
        if seen.contains(needle) {
            return seen;
        }
    }
    seen
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_terminal_survives_a_server_restart() {
    if !server_binary().exists() {
        return;
    }
    let root = std::env::temp_dir().join(opencode_core::session::id("pty-vault-test"));
    let directory = root.join("proj");
    std::fs::create_dir_all(&directory).unwrap();
    let http = opencode_core::provider::client();

    let port = free_port();
    let mut first = spawn(&root, port, &directory);
    let base = format!("http://127.0.0.1:{port}");
    ready(&base).await;
    let created: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/pty")).json(&json!({
        "command": "/bin/sh",
        "args": ["-c", "printf 'before\\n'; while IFS= read -r line; do printf 'got:%s\\n' \"$line\"; done"],
        "title": "survivor"
    })))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let id = created["data"]["id"].as_str().unwrap().to_string();
    let pid = created["data"]["pid"].as_i64().unwrap();
    let mut seen = String::new();
    for _ in 0..100 {
        let snapshot: Value =
            opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/persistent-pty/{id}/snapshot")))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        seen = snapshot["data"]["text"].as_str().unwrap_or_default().to_string();
        if seen.contains("before") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(seen.contains("before"), "terminal never started: {seen:?}");

    let _ = first.kill();
    let _ = first.wait();
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;

    let port = free_port();
    let mut second = spawn(&root, port, &directory);
    let base = format!("http://127.0.0.1:{port}");
    ready(&base).await;
    let listed: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/pty"))).await.unwrap().json().await.unwrap();
    let restored =
        listed["data"].as_array().unwrap().iter().find(|entry| entry["id"] == json!(id)).expect("terminal restored");
    assert_eq!(restored["status"], "running", "the shell process must still be running");
    assert_eq!(restored["pid"], json!(pid));

    let snapshot: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/persistent-pty/{id}/snapshot")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    assert!(snapshot["data"]["text"].as_str().unwrap().contains("before"));

    let token: Value = opencode_api::transport::fetch(
        http.post(format!("{base}/api/pty/{id}/connect-token")).header("x-opencode-ticket", "1"),
    )
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    let ticket = token["data"]["ticket"].as_str().unwrap();
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/api/pty/{id}/connect?ticket={ticket}"))
            .await
            .expect("terminal socket");
    socket.send(ClientMessage::Binary(b"hello\n".to_vec().into())).await.unwrap();
    let output = wait_for(&mut socket, "got:hello").await;
    assert!(output.contains("got:hello"), "the reclaimed shell did not answer: {output:?}");

    assert_eq!(
        opencode_api::transport::fetch(http.delete(format!("{base}/api/pty/{id}"))).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    let _ = opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/persistent-pty/shutdown"))).await;
    let _ = second.kill();
    let _ = second.wait();
    let _ = std::fs::remove_dir_all(root);
}
