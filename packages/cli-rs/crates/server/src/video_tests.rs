use super::*;
use axum::routing::{get, post};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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

    let started: Value =
        opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/generate/video")).json(&json!({
            "model": { "providerID": "xai", "id": "grok-video" },
            "prompt": "a fox",
            "duration": 2
        })))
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

    let first: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/generate/video/{id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["data"]["status"], "running");

    let done: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/generate/video/{id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(done["data"]["status"], "completed");
    let blob = done["data"]["blobs"][0]["id"].as_str().unwrap();
    let bytes = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/blob/{blob}/content")))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), VIDEO);

    let wrong: reqwest::Response = opencode_api::transport::fetch(
        http.post(format!("{base}/api/experimental/generate/video"))
            .json(&json!({ "model": { "providerID": "xai", "id": "chat" }, "prompt": "x" })),
    )
    .await
    .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(wrong.json::<Value>().await.unwrap()["_tag"], "UnsupportedModelError");
    assert_eq!(polls.load(Ordering::SeqCst), 2);

    let missing = opencode_api::transport::fetch(
        http.get(format!("{base}/api/experimental/generate/video/video_00000000000000000000000000")),
    )
    .await
    .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    server_task.abort();
    provider_task.abort();
    drop(app);
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn openrouter_video_jobs_submit_poll_and_download_with_the_provider_key() {
    let polls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let status_polls = polls.clone();
    let provider = Router::new()
        .route(
            "/videos",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["authorization"], "Bearer video-key");
                assert_eq!(body["model"], "google/veo-3");
                assert_eq!(body["prompt"], "a garden");
                assert_eq!(body["duration"], 8.0);
                Json(json!({ "id": "job_1", "status": "pending" }))
            }),
        )
        .route(
            "/videos/job_1",
            get(move || {
                let polls = status_polls.clone();
                async move {
                    if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                        Json(json!({ "status": "in_progress" }))
                    } else {
                        Json(json!({
                            "status": "completed",
                            "unsigned_urls": [format!("http://127.0.0.1:{port}/asset")]
                        }))
                    }
                }
            }),
        )
        .route(
            "/asset",
            get(|headers: HeaderMap| async move {
                assert_eq!(headers["authorization"], "Bearer video-key");
                ([(axum::http::header::CONTENT_TYPE, "video/mp4")], VIDEO)
            }),
        );
    let provider_task = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });

    let directory = std::env::temp_dir().join(opencode_core::session::id("openrouter-video-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let config = opencode_core::Config::from_value(&json!({
        "providers": {
            "openrouter": {
                "package": "@opencode/ai/providers/openrouter/videos",
                "settings": {
                    "baseURL": format!("http://127.0.0.1:{port}"),
                    "apiKey": "inactive"
                },
                "models": { "google/veo-3": { "type": "video" } }
            }
        }
    }));
    let app = crate::fixtures::test_app_with(&directory, config);
    app.credentials.lock().unwrap().push(json!({
        "integrationID": "openrouter", "active": true, "value": { "type": "key", "key": "video-key" }
    }));
    let (base, server_task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();

    let started: Value =
        opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/generate/video")).json(&json!({
            "model": { "providerID": "openrouter", "id": "google/veo-3" },
            "prompt": "a garden",
            "duration": 8
        })))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = started["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(started["data"]["status"], "running");

    let first: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/generate/video/{id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["data"]["status"], "running");

    let done: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/generate/video/{id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(done["data"]["status"], "completed");
    assert_eq!(done["data"]["blobs"][0]["mime"], "video/mp4");
    let blob = done["data"]["blobs"][0]["id"].as_str().unwrap();
    let bytes = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/blob/{blob}/content")))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), VIDEO);

    server_task.abort();
    provider_task.abort();
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn hailuo_tasks_retrieve_their_file_before_downloading() {
    let polls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let status_polls = polls.clone();
    let provider = Router::new()
        .route(
            "/v1/video_generation",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["authorization"], "Bearer hailuo-key");
                assert_eq!(body["model"], "minimax-hailuo-02");
                assert_eq!(body["prompt"], "a crane");
                assert_eq!(body["first_frame_image"], "https://example.com/first.png");
                Json(json!({ "task_id": "task_1", "base_resp": { "status_code": 0 } }))
            }),
        )
        .route(
            "/v1/query/video_generation",
            get({
                let polls = status_polls.clone();
                move || {
                    let polls = polls.clone();
                    async move {
                        if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                            Json(json!({ "status": "Processing", "base_resp": { "status_code": 0 } }))
                        } else {
                            Json(json!({
                                "status": "Success",
                                "file_id": "file_1",
                                "video_width": 1280,
                                "video_height": 720,
                                "base_resp": { "status_code": 0 }
                            }))
                        }
                    }
                }
            }),
        )
        .route(
            "/v1/files/retrieve",
            get(move || async move {
                Json(json!({
                    "file": { "download_url": format!("http://127.0.0.1:{port}/asset") },
                    "base_resp": { "status_code": 0 }
                }))
            }),
        )
        .route(
            "/asset",
            get(|headers: HeaderMap| async move {
                assert!(headers.get("authorization").is_none(), "Hailuo downloads are unauthenticated");
                ([(axum::http::header::CONTENT_TYPE, "video/mp4")], VIDEO)
            }),
        );
    let provider_task = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });

    let directory = std::env::temp_dir().join(opencode_core::session::id("hailuo-video-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let config = opencode_core::Config::from_value(&json!({
        "providers": {
            "minimax": {
                "package": "@opencode/ai/providers/minimax/videos",
                "settings": {
                    "baseURL": format!("http://127.0.0.1:{port}"),
                    "apiKey": "inactive"
                },
                "models": { "minimax-hailuo-02": { "type": "video" } }
            }
        }
    }));
    let app = crate::fixtures::test_app_with(&directory, config);
    app.credentials.lock().unwrap().push(json!({
        "integrationID": "minimax", "active": true, "value": { "type": "key", "key": "hailuo-key" }
    }));
    let (base, server_task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();

    let started: Value =
        opencode_api::transport::fetch(http.post(format!("{base}/api/experimental/generate/video")).json(&json!({
            "model": { "providerID": "minimax", "id": "minimax-hailuo-02" },
            "prompt": "a crane",
            "start": { "url": "https://example.com/first.png" }
        })))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = started["data"]["id"].as_str().unwrap().to_string();

    let first: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/generate/video/{id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["data"]["status"], "running");

    let done: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/generate/video/{id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(done["data"]["status"], "completed");
    let blob = done["data"]["blobs"][0]["id"].as_str().unwrap();
    let bytes = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/blob/{blob}/content")))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), VIDEO);

    server_task.abort();
    provider_task.abort();
    let _ = std::fs::remove_dir_all(directory);
}
