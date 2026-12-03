use super::*;
use std::os::unix::fs::PermissionsExt;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

#[tokio::test]
async fn credentials_survive_restart_and_deletion() {
    let directory = std::env::temp_dir().join(opencode_core::session::id("cred-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let http = opencode_core::provider::client();

    let app = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    let (base, server) = serve(crate::router(app.clone())).await;
    let created: Value = http
        .post(format!("{base}/api/credential"))
        .json(&json!({
            "integrationID": "flama",
            "label": "persisted key",
            "value": { "type": "key", "key": "secret-value" },
            "activate": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let credential_id = created["data"]["id"].as_str().unwrap().to_string();
    let list: Value = http.get(format!("{base}/api/credential")).send().await.unwrap().json().await.unwrap();
    assert_eq!(list["data"].as_array().unwrap().len(), 1);

    let path = directory.join("credentials.json");
    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "credentials are owner-only");
    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored[0]["value"]["key"], "secret-value");

    server.abort();
    drop(app);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let restarted = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert_eq!(restarted.credentials.lock().unwrap().len(), 1);
    let credentials = restarted.credentials.lock().unwrap();
    assert_eq!(credentials[0]["id"], json!(credential_id));
    assert_eq!(credentials[0]["value"]["key"], "secret-value");
    assert_eq!(credentials[0]["active"], json!(true));
    drop(credentials);

    let (base, server) = serve(crate::router(restarted.clone())).await;
    let deleted = http
        .delete(format!("{base}/api/credential/{credential_id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    server.abort();
    drop(restarted);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let after = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert!(after.credentials.lock().unwrap().is_empty());
    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored, json!([]));

    drop(after);
    let _ = std::fs::remove_dir_all(directory);
}
