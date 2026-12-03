use super::*;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

#[tokio::test]
async fn terminal_snapshots_survive_a_restart() {
    let directory = std::env::temp_dir().join(opencode_core::session::id("pty-restart-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let http = opencode_core::provider::client();

    let app = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    let (base, server) = serve(crate::router(app.clone())).await;
    let created: Value = http
        .post(format!("{base}/api/pty"))
        .json(&json!({
            "command": "/bin/sh",
            "args": ["-c", "printf 'persist-output\\n'"],
            "title": "persisted terminal"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["data"]["id"].as_str().unwrap().to_string();

    let mut text = String::new();
    for _ in 0..60 {
        let snapshot: Value = http
            .get(format!("{base}/api/experimental/persistent-pty/{id}/snapshot"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        text = snapshot["data"]["text"].as_str().unwrap_or_default().to_string();
        if text.contains("persist-output") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(text.contains("persist-output"), "the terminal never printed: {text:?}");
    assert!(directory.join("ptys").join(format!("{id}.json")).exists());

    server.abort();
    if let Some(mut record) = app.ptys.lock().unwrap().remove(&id) {
        if let Some(child) = record.child.as_mut() {
            let _ = child.start_kill();
        }
    }
    drop(app);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let restarted = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    let (base, server) = serve(crate::router(restarted.clone())).await;
    let listed: Value = http.get(format!("{base}/api/pty")).send().await.unwrap().json().await.unwrap();
    let entry = listed["data"].as_array().unwrap().iter().find(|entry| entry["id"] == json!(id)).expect("restored terminal");
    assert_eq!(entry["status"], "exited");

    let restored: Value = http
        .get(format!("{base}/api/experimental/persistent-pty/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(restored["data"]["status"], "exited");
    let snapshot: Value = http
        .get(format!("{base}/api/experimental/persistent-pty/{id}/snapshot"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(snapshot["data"]["text"].as_str().unwrap().contains("persist-output"));

    assert_eq!(
        http.delete(format!("{base}/api/experimental/persistent-pty/{id}")).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    server.abort();
    drop(restarted);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let after = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    let (base, server) = serve(crate::router(after.clone())).await;
    let listed: Value = http.get(format!("{base}/api/pty")).send().await.unwrap().json().await.unwrap();
    assert!(listed["data"].as_array().unwrap().iter().all(|entry| entry["id"] != json!(id)));
    server.abort();
    drop(after);
    let _ = std::fs::remove_dir_all(directory);
}
