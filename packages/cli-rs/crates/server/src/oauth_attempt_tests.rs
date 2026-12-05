use super::*;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

fn attempt(id: &str, expires: f64) -> Value {
    json!({
        "attemptID": id,
        "integration": "alpha",
        "discovery": {
            "resource": "https://alpha.test",
            "authorization_server": "https://auth.alpha.test",
            "metadata": {
                "issuer": "https://auth.alpha.test",
                "authorization_endpoint": "https://auth.alpha.test/authorize",
                "token_endpoint": "https://auth.alpha.test/token"
            },
            "resource_scopes": []
        },
        "clientId": "client_1",
        "clientSecret": null,
        "redirectUri": "http://127.0.0.1/callback",
        "codeVerifier": "verifier",
        "status": "pending",
        "error": null,
        "created": 1.0,
        "expires": expires,
        "label": "alpha login"
    })
}

#[tokio::test]
async fn oauth_attempts_survive_restart_and_expire_durably() {
    let directory = std::env::temp_dir().join(opencode_core::session::id("oauth-attempt-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("oauth_attempts.json");
    let now = opencode_core::session::now();
    std::fs::write(
        &path,
        json!([attempt("att_pending", now + 600_000.0), attempt("att_expired", now - 1.0)]).to_string(),
    )
    .unwrap();

    let app = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert_eq!(app.oauth_attempts.lock().unwrap().len(), 2);
    let (base, server) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();

    let pending: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/integration/alpha/connect/oauth/att_pending")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(pending["data"]["status"], "pending");
    let expired: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/integration/alpha/connect/oauth/att_expired")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(expired["data"]["status"], "expired");

    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let expired_stored =
        stored.as_array().unwrap().iter().find(|entry| entry["attemptID"] == json!("att_expired")).unwrap();
    assert_eq!(expired_stored["status"], "expired");

    let deleted =
        opencode_api::transport::fetch(http.delete(format!("{base}/api/integration/alpha/connect/oauth/att_pending")))
            .await
            .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    let missing =
        opencode_api::transport::fetch(http.get(format!("{base}/api/integration/alpha/connect/oauth/att_pending")))
            .await
            .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    server.abort();
    drop(app);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let restarted = crate::fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert_eq!(restarted.oauth_attempts.lock().unwrap().len(), 1);
    assert_eq!(restarted.oauth_attempts.lock().unwrap()["att_expired"].status, "expired");

    drop(restarted);
    let _ = std::fs::remove_dir_all(directory);
}
