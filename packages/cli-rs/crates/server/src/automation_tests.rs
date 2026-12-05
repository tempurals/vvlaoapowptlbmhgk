use super::*;
use std::os::unix::fs::PermissionsExt;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

#[tokio::test]
async fn automations_survive_restart_pause_and_delete() {
    let directory = std::env::temp_dir().join(opencode_core::session::id("automation-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let http = opencode_core::provider::client();

    let app = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    let (base, server) = serve(crate::router(app.clone())).await;
    let created: Value =
        opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/automation")).json(&json!({
            "name": "persisted",
            "directory": directory.to_string_lossy(),
            "trigger": { "type": "every", "every": "1 hour" },
            "action": { "type": "shell", "command": "true" }
        })))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(created["data"]["status"], "active");
    let path = directory.join("automations.json");
    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored.as_array().unwrap().len(), 1);

    server.abort();
    drop(app);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let restarted = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert_eq!(restarted.automations.lock().unwrap().len(), 1);
    let (base, server) = serve(crate::router(restarted.clone())).await;
    let listed: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/automation")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["data"][0]["id"], json!(id));
    assert_eq!(listed["data"][0]["status"], "active");

    let paused: Value =
        opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/automation/{id}/pause")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(paused["data"]["status"], "paused");
    server.abort();
    drop(restarted);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let after_pause = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert_eq!(after_pause.automations.lock().unwrap()[&id]["status"], "paused");
    let (base, server) = serve(crate::router(after_pause.clone())).await;
    assert_eq!(
        opencode_api::transport::fetch(http.delete(format!("{base}/api/experimental/automation/{id}")))
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    server.abort();
    drop(after_pause);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let after_delete = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert!(after_delete.automations.lock().unwrap().is_empty());
    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored, json!([]));

    drop(after_delete);
    let _ = std::fs::remove_dir_all(directory);
}
