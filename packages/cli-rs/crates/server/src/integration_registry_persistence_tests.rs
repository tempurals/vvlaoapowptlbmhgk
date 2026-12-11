use super::*;

struct Directory(std::path::PathBuf);

impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(opencode_core::session::id("credential-persistence"));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn original() -> Vec<Value> {
    vec![
        json!({"id":"selected","integrationID":"exa","label":"Selected","active":true,"value":{"type":"key","key":"first"}}),
        json!({"id":"alternate","integrationID":"exa","label":"Alternate","active":false,"value":{"type":"key","key":"second"}}),
        json!({"id":"other","integrationID":"tavily","label":"Other","active":true,"value":{"type":"key","key":"other"}}),
    ]
}

fn app(directory: &Directory) -> Shared {
    save_credentials(&directory.0.join("credentials.json"), &original()).unwrap();
    fixtures::test_app(&directory.0)
}

fn reject_saves(app: &App) {
    // Fails opening the temporary file, even when the tests run as root. The durable file stays readable.
    std::fs::create_dir(app.credentials_file.with_extension("json.tmp")).unwrap();
}

fn assert_unchanged(app: &App) {
    assert_eq!(*app.credentials.lock().unwrap(), original(), "a rejected change must not become live");
    let durable: Vec<Value> = serde_json::from_slice(&std::fs::read(&app.credentials_file).unwrap()).unwrap();
    assert_eq!(durable, original(), "a rejected change must preserve the durable selection");
}

#[tokio::test]
async fn failed_create_keeps_the_previous_live_and_durable_selection() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    let response = credential_create(
        State(app.clone()),
        Some(Json(json!({"integrationID":"exa","value":{"type":"key","key":"new"}}))),
    )
    .await;
    assert_unchanged(&app);
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn failed_update_keeps_the_previous_live_and_durable_label() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    let response =
        credential_update(State(app.clone()), Path("selected".into()), Some(Json(json!({"label":"Changed"})))).await;
    assert_unchanged(&app);
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn failed_activation_keeps_the_previous_live_and_durable_selection() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    let response = credential_activate(State(app.clone()), Path("alternate".into())).await;
    assert_unchanged(&app);
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn failed_removal_keeps_the_selected_credential_and_its_replacement_inactive() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    let status = credential_remove(State(app.clone()), Path("selected".into())).await;
    assert_unchanged(&app);
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn failed_key_connect_keeps_the_previous_live_and_durable_selection() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    let response =
        integration_connect_key(State(app.clone()), Path("exa".into()), Some(Json(json!({"key":"new","label":"New"}))))
            .await;
    assert_unchanged(&app);
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn missing_credentials_keep_their_existing_statuses_when_saving_is_unavailable() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    assert_eq!(
        credential_update(State(app.clone()), Path("missing".into()), Some(Json(json!({"label":"Changed"}))))
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(credential_activate(State(app.clone()), Path("missing".into())).await.status(), StatusCode::NOT_FOUND);
    assert_eq!(credential_remove(State(app.clone()), Path("missing".into())).await, StatusCode::NOT_FOUND);
    assert_unchanged(&app);
}

fn run<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(future)
}

#[tokio::test]
async fn concurrent_key_connect_and_activation_preserve_both_acknowledged_changes() {
    let directory = Directory::new();
    let app = app(&directory);
    let start = Arc::new(std::sync::Barrier::new(3));
    // Both operations start while the credential lock is held; either serial order is valid.
    let held = app.credentials.lock().unwrap();
    let connect_app = app.clone();
    let connect_start = start.clone();
    let connect = std::thread::spawn(move || {
        connect_start.wait();
        run(integration_connect_key(
            State(connect_app),
            Path("exa".into()),
            Some(Json(json!({"key":"new","label":"New"}))),
        ))
        .status()
    });
    let activate_app = app.clone();
    let activate_start = start.clone();
    let activate = std::thread::spawn(move || {
        activate_start.wait();
        run(credential_activate(State(activate_app), Path("alternate".into()))).status()
    });
    start.wait();
    drop(held);
    let connected = connect.join().unwrap();
    let activated = activate.join().unwrap();
    assert_eq!(connected, StatusCode::NO_CONTENT);
    assert_eq!(activated, StatusCode::NO_CONTENT);
    let live = app.credentials.lock().unwrap().clone();
    let durable: Vec<Value> = serde_json::from_slice(&std::fs::read(&app.credentials_file).unwrap()).unwrap();
    assert_eq!(durable, live, "restarting must retain the same selection and every acknowledged key");
    assert_eq!(live.len(), 4);
    let active: Vec<_> =
        live.iter().filter(|entry| entry["integrationID"] == "exa" && entry["active"] == true).collect();
    assert_eq!(active.len(), 1);
    assert!(active[0]["id"] == "alternate" || active[0]["value"]["key"] == "new");
    assert!(live.iter().any(|entry| entry["value"]["key"] == "new"));
    assert_eq!(live.iter().find(|entry| entry["id"] == "other").unwrap(), &original()[2]);
    assert!(!app.credentials_file.with_extension("json.tmp").exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn blocked_save_serializes_readers_and_rolls_back_a_failed_rename() {
    use rustix::fs::{CWD, Mode, OFlags, inotify};
    use std::io::{Read, Write};
    use std::os::unix::fs::OpenOptionsExt;

    let directory = Directory::new();
    let app = app(&directory);
    let temporary = app.credentials_file.with_extension("json.tmp");
    rustix::fs::mkfifoat(CWD, &temporary, Mode::RUSR | Mode::WUSR).unwrap();
    let mut reader =
        std::fs::OpenOptions::new().read(true).custom_flags(OFlags::NONBLOCK.bits() as i32).open(&temporary).unwrap();
    let mut fill =
        std::fs::OpenOptions::new().write(true).custom_flags(OFlags::NONBLOCK.bits() as i32).open(&temporary).unwrap();
    // Fill the actual FIFO to its capacity; no capacity assumptions or timing sleeps are needed.
    for size in [4096, 1] {
        loop {
            match fill.write(&[0; 4096][..size]) {
                Ok(0) => panic!("FIFO accepted no bytes"),
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("filling FIFO: {error}"),
            }
        }
    }
    drop(fill);
    let watch = inotify::init(inotify::CreateFlags::empty()).unwrap();
    inotify::add_watch(&watch, &temporary, inotify::WatchFlags::OPEN).unwrap();
    let writer_app = app.clone();
    let writer =
        std::thread::spawn(move || run(credential_activate(State(writer_app), Path("alternate".into()))).status());
    let mut events = [std::mem::MaybeUninit::uninit(); 512];
    // OPEN is generated only once save_credentials has opened the full FIFO. Its write cannot finish.
    inotify::Reader::new(&watch, &mut events).next().unwrap();
    let serialized = match app.credentials.try_lock() {
        Err(std::sync::TryLockError::WouldBlock) => true,
        Ok(_) => false,
        Err(std::sync::TryLockError::Poisoned(_)) => panic!("credential mutex poisoned"),
    };
    // Remove the temporary name before draining so the writer reaches a real rename error.
    std::fs::remove_file(&temporary).unwrap();
    rustix::fs::fcntl_setfl(&reader, OFlags::empty()).unwrap();
    reader.read_to_end(&mut Vec::new()).unwrap();
    let status = writer.join().unwrap();
    assert!(serialized, "a blocked save must retain the credential lock until the durable operation finishes");
    assert_unchanged(&app);
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn oauth_persistence_failure_marks_the_attempt_failed_without_publishing_tokens() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/token",
                axum::routing::post(|| async { Json(json!({"access_token":"new-token","token_type":"Bearer"})) }),
            ),
        )
        .await
        .unwrap();
    });
    let discovery = serde_json::from_value(json!({
        "resource":base,
        "authorization_server":base,
        "metadata":{"issuer":base,"authorization_endpoint":format!("{base}/authorize"),"token_endpoint":format!("{base}/token")},
        "resource_scopes":[]
    }))
    .unwrap();
    app.oauth_attempts.lock().unwrap().insert(
        "oauth-test".into(),
        OAuthAttempt {
            integration: "exa".into(),
            server_name: None,
            discovery,
            client_id: "client".into(),
            client_secret: None,
            redirect_uri: format!("{base}/callback"),
            code_verifier: "verifier".into(),
            status: "pending".into(),
            error: None,
            created: now(),
            expires: now() + 60_000.0,
            label: Some("OAuth".into()),
        },
    );
    let result = finish_oauth_attempt(&app, "oauth-test", "code").await;
    server.abort();
    assert_unchanged(&app);
    assert_eq!(result, Err("credential persistence failed".into()));
    let attempts = load_oauth_attempts(&app.oauth_attempts_file);
    assert_eq!(attempts["oauth-test"].status, "failed");
    assert_eq!(attempts["oauth-test"].error.as_deref(), Some("credential persistence failed"));
    assert_eq!(app.oauth_attempts.lock().unwrap()["oauth-test"].status, "failed");
}

#[cfg(unix)]
#[tokio::test]
async fn command_persistence_failure_marks_the_attempt_failed_without_publishing_the_key() {
    let directory = Directory::new();
    let app = app(&directory);
    reject_saves(&app);
    app.wellknown.lock().unwrap().push(json!({
        "id":"command-test","name":"Command test",
        "methods":[{"id":"command","type":"command","command":["/bin/sh","-c","printf synthetic-token"]}]
    }));
    let response = integration_command_connect(
        State(app.clone()),
        Path("command-test".into()),
        Some(Json(json!({"methodID":"command"}))),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 65536).await.unwrap()).unwrap();
    let id = body["data"]["attemptID"].as_str().unwrap();
    let attempt = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let attempt = app.command_attempts.lock().unwrap()[id].clone();
            if attempt.status != "pending" {
                break attempt;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("authentication command should finish");
    assert_unchanged(&app);
    assert_eq!(attempt.status, "failed");
    assert_eq!(attempt.message.as_deref(), Some("credential persistence failed"));
}
