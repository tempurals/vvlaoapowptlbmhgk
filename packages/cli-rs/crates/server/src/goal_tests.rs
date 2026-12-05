use super::*;
use axum::routing::post;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

async fn goal_get(base: &str, session: &str) -> Value {
    opencode_api::transport::fetch(
        opencode_core::provider::client()
            .post(format!("{base}/api/rpc/opencode.goal/get"))
            .json(&json!({ "input": { "sessionID": session } })),
    )
    .await
    .unwrap()
    .json()
    .await
    .unwrap()
}

async fn command(base: &str, session: &str, text: &str) -> reqwest::StatusCode {
    opencode_api::transport::fetch(
        opencode_core::provider::client()
            .post(format!("{base}/api/session/{session}/command"))
            .json(&json!({ "name": "goal", "text": text })),
    )
    .await
    .unwrap()
    .status()
}

#[tokio::test(flavor = "multi_thread")]
async fn goal_command_creates_rounds_pauses_resumes_and_clears() {
    let (mock_base, mock_task) = serve(Router::new().route(
        "/chat/completions",
        post(|| async {
            (
                [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n",
            )
        }),
    ))
    .await;
    let directory = std::env::temp_dir().join(opencode_core::session::id("goal-test"));
    std::fs::create_dir_all(&directory).unwrap();
    let config = opencode_core::Config::parse(&format!(
        r#"{{ "model": "m/x", "providers": {{ "m": {{ "settings": {{ "baseURL": "{mock_base}", "apiKey": "k" }}, "models": {{ "x": {{}} }} }} }} }}"#
    ));
    let app = crate::fixtures::test_app_with(&directory, config);
    let (base, server_task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();

    let first: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/session")).json(&json!({})))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let first = first["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(command(&base, &first, "make the tests pass").await, StatusCode::NO_CONTENT);
    let active = goal_get(&base, &first).await;
    assert_eq!(active["output"]["status"], "active");
    assert_eq!(active["output"]["objective"], "make the tests pass");

    let paused = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let state = goal_get(&base, &first).await;
            if state["output"]["status"] == json!("paused") {
                return state;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("goal reached its round limit");
    assert_eq!(paused["output"]["reason"], "Reached the round limit");

    let messages: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/session/{first}/message?order=asc&limit=500")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    let synthetic =
        messages["data"].as_array().unwrap().iter().filter(|message| message["type"] == json!("synthetic")).count();
    assert_eq!(synthetic, crate::GOAL_MAX_ROUNDS as usize, "one prompt per goal round: {synthetic}");

    let second: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/session")).json(&json!({})))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let second = second["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(command(&base, &second, "second goal").await, StatusCode::NO_CONTENT);
    assert_eq!(command(&base, &second, "pause").await, StatusCode::NO_CONTENT);
    let paused = goal_get(&base, &second).await;
    assert_eq!(paused["output"]["status"], "paused");
    assert_eq!(paused["output"]["reason"], "Paused by the user");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(goal_get(&base, &second).await["output"]["status"], "paused");

    assert_eq!(command(&base, &second, "resume").await, StatusCode::NO_CONTENT);
    assert_eq!(goal_get(&base, &second).await["output"]["status"], "active");
    assert_eq!(command(&base, &second, "clear").await, StatusCode::NO_CONTENT);
    assert!(goal_get(&base, &second).await["output"].is_null());

    let third: Value = opencode_api::transport::fetch(http.post(format!("{base}/api/session")).json(&json!({})))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let third = third["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(command(&base, &third, "pause").await, StatusCode::BAD_REQUEST);
    assert_eq!(command(&base, &first, "clear").await, StatusCode::NO_CONTENT);
    assert!(goal_get(&base, &first).await["output"].is_null());

    server_task.abort();
    mock_task.abort();
    drop(app);
    let _ = std::fs::remove_dir_all(directory);
}
