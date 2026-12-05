use super::*;
use crate::fixtures::test_app_with;
use axum::routing::post;
use base64::engine::general_purpose::STANDARD;

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nimage";

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

#[tokio::test]
async fn image_handler_uses_active_credentials_and_returns_inline_images() {
    let (provider_base, provider_task) = serve(Router::new().route(
        "/images/generations",
        post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer active-key");
            assert_eq!(body["model"], "gpt-image-2");
            Json(json!({"data":[{"b64_json": STANDARD.encode(PNG)}],"usage":{"input_tokens":2,"output_tokens":3}}))
        }),
    ))
    .await;
    let directory = std::env::temp_dir().join(opencode_core::session::id("media-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let config = opencode_core::Config::from_value(
        &json!({"providers":{"test":{"package":"@ai-sdk/openai","settings":{"baseURL":provider_base,"apiKey":"inactive-key"},"models":{"gpt-image-2":{"type":"image"},"chat":{"type":"chat"}}}}}),
    );
    let app = test_app_with(&directory, config);
    app.credentials
        .lock()
        .unwrap()
        .push(json!({"integrationID":"test","active":true,"value":{"type":"key","key":"active-key"}}));
    let (base, server_task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();
    let response = opencode_api::transport::fetch(
        http.post(format!("{base}/api/experimental/generate/image"))
            .json(&json!({"model":{"providerID":"test","id":"gpt-image-2"},"prompt":"garden"})),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let result: Value = response.json().await.unwrap();
    let decoded: opencode_api_types::GenerateImageResult = serde_json::from_value(result["data"].clone()).unwrap();
    assert_eq!(decoded.images.len(), 1);
    assert_eq!(decoded.images[0].mime, "image/png");
    assert_eq!(result["data"]["images"][0]["data"], STANDARD.encode(PNG));
    let sessions = app.store.list().await;
    assert!(sessions.is_empty(), "stateless generation must not create sessions");
    let chat_list: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/model"))).await.unwrap().json().await.unwrap();
    assert!(chat_list["data"].as_array().unwrap().iter().all(|entry| entry["type"] == "chat"));
    let model_list: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/model?types=image")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        model_list["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["id"] == "gpt-image-2" && entry["type"] == "image")
    );
    let all_types: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/model?types=image&types=chat&types=image")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(all_types["data"].as_array().unwrap().len(), 2);
    assert_eq!(all_types["data"][0]["type"], "image");
    assert_eq!(all_types["data"][1]["type"], "chat");
    server_task.abort();
    provider_task.abort();
    drop(app);
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn image_handler_reports_missing_wrong_and_invalid_models_without_fallback() {
    let directory = std::env::temp_dir().join(opencode_core::session::id("media-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let config = opencode_core::Config::from_value(
        &json!({"providers":{"test":{"settings":{"baseURL":"http://127.0.0.1:1"},"models":{"image":{"type":"image"},"chat":{"type":"chat"}}}}}),
    );
    let app = test_app_with(&directory, config);
    let (base, task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();
    for (input, status, tag) in [
        (json!({"prompt":"x"}), StatusCode::BAD_REQUEST, "InvalidRequestError"),
        (
            json!({"prompt":"x","model":{"providerID":"test","id":"missing"}}),
            StatusCode::NOT_FOUND,
            "ModelNotFoundError",
        ),
        (
            json!({"prompt":"x","model":{"providerID":"test","id":"chat"}}),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UnsupportedModelError",
        ),
        (
            json!({"prompt":"x","model":{"providerID":"test","id":"image","variant":"missing"}}),
            StatusCode::BAD_REQUEST,
            "InvalidRequestError",
        ),
        (
            json!({"prompt":"x","model":{"providerID":"test","id":"image"},"n":0}),
            StatusCode::BAD_REQUEST,
            "InvalidRequestError",
        ),
    ] {
        let response =
            opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/generate/image")).json(&input))
                .await
                .unwrap();
        assert_eq!(response.status(), status, "{input}");
        assert_eq!(response.json::<Value>().await.unwrap()["_tag"], tag);
    }
    task.abort();
    drop(app);
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn integration_command_auth_discovers_runs_fails_and_cancels() {
    let (wk_base, wk_task) = serve(Router::new().route(
        "/.well-known/opencode",
        get(|| async {
            Json(json!({
                "auth": { "command": ["/bin/sh", "-c", "printf 'wk_secret_token\\n'"], "env": "WK_TOKEN" }
            }))
        }),
    ))
    .await;
    let directory = std::env::temp_dir().join(opencode_core::session::id("cmd-auth-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let app = test_app_with(&directory, opencode_core::Config::default());
    let (base, server_task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();

    let added = opencode_api::transport::fetch(
        http.post(format!("{base}/api/experimental/integration/wellknown")).json(&json!({ "url": wk_base })),
    )
    .await
    .unwrap();
    assert_eq!(added.status(), StatusCode::NO_CONTENT);

    let list: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/integration")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entry = list["data"].as_array().unwrap().iter().find(|entry| entry["id"] == json!(wk_base)).unwrap();
    assert_eq!(entry["methods"][0]["type"], json!("command"));
    assert_eq!(entry["methods"][0]["id"], json!("login"));

    let encoded_id: String = wk_base
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect();
    let started = opencode_api::transport::fetch(
        http.post(format!("{base}/api/integration/{encoded_id}/connect/command"))
            .json(&json!({ "methodID": "login", "label": "wellknown cli" })),
    )
    .await
    .unwrap();
    assert_eq!(started.status(), StatusCode::OK);
    let started_body: opencode_api_types::IntegrationCommandConnectOutput = started.json().await.unwrap();
    let attempt_id = started_body.data.attempt_id.as_str().to_string();

    let mut final_status = None;
    for _ in 0..50 {
        let res: opencode_api_types::IntegrationCommandStatusOutput = opencode_api::transport::fetch(
            http.get(format!("{base}/api/integration/{encoded_id}/connect/command/{attempt_id}")),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        if matches!(res.data, opencode_api_types::IntegrationCommandAttemptStatus::Complete(_)) {
            final_status = Some(res);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(final_status.is_some(), "command auth attempt did not complete");

    let creds: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/credential"))).await.unwrap().json().await.unwrap();
    assert!(
        creds["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["integrationID"] == json!(wk_base) && c["active"] == json!(true))
    );

    let refreshed: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/integration/{encoded_id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(refreshed["data"]["connections"].as_array().unwrap().len(), 1);
    assert_eq!(refreshed["data"]["connections"][0]["status"]["status"], json!("connected"));

    // Failing command reports stderr message and cancel kills a long-running command.
    app.wellknown.lock().unwrap().push(json!({
        "id": "cmd_fail",
        "name": "Fail",
        "methods": [
            { "id": "fail", "type": "command", "label": "Fail", "command": ["/bin/sh", "-c", "echo bad-auth >&2; exit 2"] },
            { "id": "slow", "type": "command", "label": "Slow", "command": ["/bin/sh", "-c", "sleep 30"] }
        ],
        "connections": [],
    }));
    let failed_start: Value = opencode_api::transport::fetch(
        http.post(format!("{base}/api/integration/cmd_fail/connect/command")).json(&json!({ "methodID": "fail" })),
    )
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let fail_id = failed_start["data"]["attemptID"].as_str().unwrap().to_string();
    let mut failed_msg = None;
    for _ in 0..50 {
        let status: Value = opencode_api::transport::fetch(
            http.get(format!("{base}/api/integration/cmd_fail/connect/command/{fail_id}")),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        if status["data"]["status"] == json!("failed") {
            failed_msg = status["data"]["message"].as_str().map(str::to_string);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(failed_msg.as_deref(), Some("bad-auth"));

    let slow_start: Value = opencode_api::transport::fetch(
        http.post(format!("{base}/api/integration/cmd_fail/connect/command")).json(&json!({ "methodID": "slow" })),
    )
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let slow_id = slow_start["data"]["attemptID"].as_str().unwrap().to_string();
    let cancelled = opencode_api::transport::fetch(
        http.delete(format!("{base}/api/integration/cmd_fail/connect/command/{slow_id}")),
    )
    .await
    .unwrap();
    assert_eq!(cancelled.status(), StatusCode::NO_CONTENT);
    let after_cancel =
        opencode_api::transport::fetch(http.get(format!("{base}/api/integration/cmd_fail/connect/command/{slow_id}")))
            .await
            .unwrap();
    assert_eq!(after_cancel.status(), StatusCode::NOT_FOUND);

    server_task.abort();
    wk_task.abort();
    drop(app);
    let _ = std::fs::remove_dir_all(directory);
}
