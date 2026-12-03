use super::*;
use axum::routing::{get, post};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const VIDEO: &[u8] = b"\x00\x00\x00\x18ftypmp42fake-video";

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

#[tokio::test]
async fn video_job_polls_the_provider_and_materializes_the_video_blob() {
    let polls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let status_polls = polls.clone();
    let provider = Router::new()
        .route(
            "/videos/generations",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["authorization"], "Bearer video-key");
                assert_eq!(body["model"], "grok-video");
                assert_eq!(body["prompt"], "a fox");
                assert_eq!(body["duration"], 2);
                Json(json!({ "request_id": "req_1" }))
            }),
        )
        .route(
            "/videos/req_1",
            get(move || {
                let polls = status_polls.clone();
                async move {
                    if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                        Json(json!({ "status": "pending" }))
                    } else {
                        Json(json!({
                            "status": "done",
                            "video": { "url": format!("http://127.0.0.1:{port}/asset") }
                        }))
                    }
                }
            }),
        )
        .route("/asset", get(|| async { VIDEO }));
    let provider_task = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });

    let directory = std::env::temp_dir().join(opencode_core::session::id("video-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let config = opencode_core::Config::from_value(&json!({
        "providers": {
            "xai": {
                "package": "@opencode/ai/providers/xai",
                "settings": {
                    "baseURL": format!("http://127.0.0.1:{port}"),
                    "apiKey": "inactive"
                },
                "models": { "grok-video": { "type": "video" }, "chat": { "type": "chat" } }
            }
        }
    }));
    let app = crate::fixtures::test_app_with(&directory, config);
    app.credentials.lock().unwrap().push(json!({
        "integrationID": "xai", "active": true, "value": { "type": "key", "key": "video-key" }
    }));
    let (base, server_task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();

    let started: Value = http
        .post(format!("{base}/api/experimental/generate/video"))
        .json(&json!({
            "model": { "providerID": "xai", "id": "grok-video" },
            "prompt": "a fox",
            "duration": 2
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = started["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(started["data"]["status"], "running");
    assert!(id.starts_with("video_"));
    let hex = &id["video_".len()..];
    assert_eq!(hex.len(), 26);
    assert!(hex[..12].bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert!(hex[12..].bytes().all(|byte| byte.is_ascii_alphanumeric()));

    let first: Value = http
        .get(format!("{base}/api/experimental/generate/video/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["data"]["status"], "running");

    let done: Value = http
        .get(format!("{base}/api/experimental/generate/video/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(done["data"]["status"], "completed");
    let blob = done["data"]["blobs"][0]["id"].as_str().unwrap();
    let bytes = http
        .get(format!("{base}/api/experimental/blob/{blob}/content"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), VIDEO);

    let wrong: reqwest::Response = http
        .post(format!("{base}/api/experimental/generate/video"))
        .json(&json!({ "model": { "providerID": "xai", "id": "chat" }, "prompt": "x" }))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(wrong.json::<Value>().await.unwrap()["_tag"], "UnsupportedModelError");
    assert_eq!(polls.load(Ordering::SeqCst), 2);

    let missing = http
        .get(format!("{base}/api/experimental/generate/video/video_00000000000000000000000000"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    server_task.abort();
    provider_task.abort();
    drop(app);
    let _ = std::fs::remove_dir_all(directory);
}
