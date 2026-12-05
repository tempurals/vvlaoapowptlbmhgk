use super::*;

#[tokio::test]
async fn a_snapshot_captures_and_restores_workspace_files() {
    let root = std::env::temp_dir().join(opencode_core::session::id("workspace-snapshot-test"));
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("notes.txt"), "v1").unwrap();
    std::fs::write(root.join("src/keep.txt"), "nested").unwrap();
    std::fs::write(root.join("big.bin"), vec![0u8; 2 * 1024 * 1024]).unwrap();
    std::fs::create_dir_all(root.join("target")).unwrap();
    std::fs::write(root.join("target/ignored.txt"), "build output").unwrap();
    let app = crate::fixtures::test_app(&root);
    let session = opencode_core::session::Session::new(root.to_string_lossy());
    let session_id = session.id.clone();
    app.store.create(session).await.unwrap();

    capture_snapshot(&app, &session_id, "msg_workspace", 1).await;
    let listed = app.store.snapshots(&session_id).await;
    let id = listed.first().expect("snapshot")["id"].as_str().unwrap().to_string();
    assert_eq!(workspace::files(&app.snapshot_dir, &id), Some(2));

    std::fs::write(root.join("notes.txt"), "v2").unwrap();
    std::fs::remove_file(root.join("src/keep.txt")).unwrap();
    std::fs::write(root.join("late.txt"), "after").unwrap();
    let restored = workspace::restore(&root, &app.snapshot_dir, &id).unwrap();
    assert_eq!(restored, 2);
    assert_eq!(std::fs::read_to_string(root.join("notes.txt")).unwrap(), "v1");
    assert_eq!(std::fs::read_to_string(root.join("src/keep.txt")).unwrap(), "nested");
    assert_eq!(std::fs::read_to_string(root.join("late.txt")).unwrap(), "after");

    let (base, task) = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = crate::router(app.clone());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (base, task)
    };
    let http = opencode_core::provider::client();
    let snapshots: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/session/{session_id}/snapshot")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(snapshots["data"][0]["files"], 2);
    let one: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/session/{session_id}/snapshot/{id}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(one["data"]["files"], 2);
    task.abort();
    let _ = std::fs::remove_dir_all(root);
}
