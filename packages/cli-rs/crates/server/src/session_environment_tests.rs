//! Real request decoding and child processes; only the explicitly seeded synthetic variables are observed.
#![cfg(unix)]

use super::*;

const INHERITED: &str = "OPENCODE_PARITY_ENV_SERVER";
const CHILD: &str = "OPENCODE_PARITY_ENV_TEST_CHILD";
const PROBE: &str = "printf '%s|%s|%s|%s|%s' \"${OPENCODE_PARITY_ENV_VALUE-unset}\" \"${OPENCODE_PARITY_ENV_OLD-unset}\" \"${OPENCODE_PARITY_ENV_SERVER-unset}\" \"${TERM-unset}\" \"${OPENCODE_TERMINAL-unset}\"";

struct Fixture {
    app: Shared,
    directory: std::path::PathBuf,
    base: String,
    http: reqwest::Client,
    server: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn new() -> Self {
        let directory = std::env::temp_dir().join(opencode_core::session::id("session-environment-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let app = crate::fixtures::test_app(&directory);
        *app.shell_override.lock().unwrap() = Some("/bin/sh".to_string());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = crate::router(app.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let http =
            opencode_api::transport::client_builder().timeout(std::time::Duration::from_secs(10)).build().unwrap();
        Self { app, directory, base, http, server }
    }

    async fn create(&self) -> String {
        let session = Session::new(self.directory.to_string_lossy());
        let id = session.id.clone();
        self.app.store.create(session).await.unwrap();
        id
    }

    async fn upload(&self, session: &str, variables: Value) {
        let request = self
            .http
            .put(format!("{}/api/session/{session}/environment", self.base))
            .json(&json!({ "variables": variables }));
        let response = opencode_api::transport::fetch(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(response.bytes().await.unwrap().is_empty());
    }

    async fn output(&self, session: Option<&str>) -> String {
        self.output_on(&self.app, session).await
    }

    async fn output_on(&self, app: &Shared, session: Option<&str>) -> String {
        let metadata = session.map(|id| json!({ "sessionID": id })).unwrap_or_else(|| json!({}));
        let (id, _, done) =
            start_shell(app, PROBE, &self.directory.to_string_lossy(), Some(5_000), metadata, false).await.unwrap();
        let exit = tokio::time::timeout(std::time::Duration::from_secs(10), done).await.unwrap().unwrap().unwrap();
        assert_eq!(exit.status, "exited");
        assert_eq!(exit.exit, Some(0.0));
        shell_text(app, &id).await.0
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
        for record in self.app.shells.lock().unwrap().values() {
            let _ = std::fs::remove_file(&record.file);
        }
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The parent never changes its environment. The child has a minimal environment with a synthetic inherited value.
/// On the audited stub, the first output assertion fails even though the upload returned 204.
#[test]
fn uploaded_environment_controls_shells_in_an_isolated_process() {
    if std::env::var_os(CHILD).is_some() {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(exercise());
        return;
    }
    let directory = std::env::temp_dir().join(opencode_core::session::id("session-environment-child"));
    std::fs::create_dir_all(&directory).unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "session_environment_tests::uploaded_environment_controls_shells_in_an_isolated_process",
            "--nocapture",
        ])
        .env_clear()
        .env(CHILD, "1")
        .env(INHERITED, "server-only")
        .env("PATH", "/usr/bin:/bin")
        .env("SHELL", "/bin/sh")
        .env("HOME", &directory)
        .env("TMPDIR", &directory)
        .env("XDG_CONFIG_HOME", directory.join("config"))
        .env("XDG_DATA_HOME", directory.join("data"))
        .env("XDG_STATE_HOME", directory.join("state"))
        .env("XDG_CACHE_HOME", directory.join("cache"))
        .output()
        .unwrap();
    let _ = std::fs::remove_dir_all(directory);
    assert!(
        result.status.success(),
        "isolated session environment regression failed:\n{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr),
    );
}

async fn exercise() {
    assert_eq!(std::env::var(INHERITED).unwrap(), "server-only");
    let fixture = Fixture::new().await;
    let first = fixture.create().await;
    let second = fixture.create().await;

    fixture
        .upload(
            &first,
            json!({
                "OPENCODE_PARITY_ENV_VALUE": "first",
                "OPENCODE_PARITY_ENV_OLD": "old",
                "TERM": "overridden",
                "OPENCODE_TERMINAL": "overridden",
            }),
        )
        .await;
    assert_eq!(fixture.output(Some(&first)).await, "first|old|unset|xterm-256color|1");
    assert_eq!(fixture.output(Some(&second)).await, "unset|unset|server-only|xterm-256color|1");

    fixture.upload(&first, json!({ "OPENCODE_PARITY_ENV_VALUE": "replacement" })).await;
    fixture.upload(&second, json!({ "OPENCODE_PARITY_ENV_VALUE": "second" })).await;
    let (a, b, inherited) =
        tokio::join!(fixture.output(Some(&first)), fixture.output(Some(&second)), fixture.output(None),);
    assert_eq!(a, "replacement|unset|unset|xterm-256color|1");
    assert_eq!(b, "second|unset|unset|xterm-256color|1");
    assert_eq!(inherited, "unset|unset|server-only|xterm-256color|1");
    assert_eq!(std::env::var(INHERITED).unwrap(), "server-only");
    assert!(std::env::var_os("OPENCODE_PARITY_ENV_VALUE").is_none());

    let endpoint = format!("{}/api/session/{first}/environment", fixture.base);
    for body in [
        json!(null),
        json!([]),
        json!({}),
        json!({ "variables": null }),
        json!({ "variables": [] }),
        json!({ "variables": { "BAD": 1 } }),
        json!({ "variables": { "BAD": false } }),
        json!({ "variables": { "BAD": null } }),
        json!({ "variables": { "BAD": {} } }),
        json!({ "variables": { "BAD": [] } }),
    ] {
        let response = opencode_api::transport::fetch(fixture.http.put(&endpoint).json(&body)).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
        let error: Value = response.json().await.unwrap();
        assert_eq!(error["_tag"], "InvalidRequestError");
        assert_eq!(error["kind"], "Payload");
    }
    for body in ["", "{"] {
        let request = fixture.http.put(&endpoint).header("content-type", "application/json").body(body);
        let response = opencode_api::transport::fetch(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(fixture.output(Some(&first)).await, "replacement|unset|unset|xterm-256color|1");
    let request = fixture
        .http
        .put(format!("{}/api/session/not-a-session/environment", fixture.base))
        .json(&json!({ "variables": {} }));
    let invalid = opencode_api::transport::fetch(request).await.unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    assert_eq!(invalid.json::<Value>().await.unwrap()["kind"], "Params");
    let missing_id = "ses_environment_missing";
    let request = fixture
        .http
        .put(format!("{}/api/session/{missing_id}/environment", fixture.base))
        .json(&json!({ "variables": {} }));
    let missing = opencode_api::transport::fetch(request).await.unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        missing.json::<Value>().await.unwrap(),
        json!({
            "_tag": "SessionNotFoundError", "sessionID": missing_id,
            "message": format!("Session not found: {missing_id}"),
        })
    );

    let request =
        fixture.http.post(format!("{}/api/session/{first}/shell", fixture.base)).json(&json!({ "command": PROBE }));
    let response = opencode_api::transport::fetch(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let messages = fixture.app.store.messages(&first).await;
    let shell = messages.iter().find(|message| message["type"] == "shell").expect("session shell message");
    assert_eq!(shell["output"]["output"], "replacement|unset|unset|xterm-256color|1");

    let request = fixture.http.post(format!("{}/api/session/{first}/fork", fixture.base)).json(&json!({}));
    let fork = opencode_api::transport::fetch(request).await.unwrap();
    assert_eq!(fork.status(), StatusCode::OK);
    let fork: Value = fork.json().await.unwrap();
    assert_eq!(
        fixture.output(Some(fork["data"]["id"].as_str().unwrap())).await,
        "unset|unset|server-only|xterm-256color|1"
    );

    let reload = opencode_api::transport::fetch(fixture.http.post(format!("{}/api/location/reload", fixture.base)))
        .await
        .unwrap();
    assert_eq!(reload.status(), StatusCode::NO_CONTENT);
    assert_eq!(fixture.output(Some(&first)).await, "replacement|unset|unset|xterm-256color|1");
    let restarted = crate::fixtures::test_app(&fixture.directory);
    assert!(restarted.store.get(&first).await.is_some());
    *restarted.shell_override.lock().unwrap() = Some("/bin/sh".to_string());
    assert_eq!(fixture.output_on(&restarted, Some(&first)).await, "unset|unset|server-only|xterm-256color|1");
    assert!(fixture.app.store.get(&first).await.unwrap().get("variables").is_none());
    drop(restarted);

    fixture.upload(&first, json!({})).await;
    assert_eq!(fixture.output(Some(&first)).await, "unset|unset|unset|xterm-256color|1");
    fixture.upload(&first, json!({ "OPENCODE_PARITY_ENV_VALUE": "before-delete" })).await;
    let deleted = opencode_api::transport::fetch(fixture.http.delete(format!("{}/api/session/{first}", fixture.base)))
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    assert_eq!(fixture.output(Some(&first)).await, "unset|unset|server-only|xterm-256color|1");
    let rejected =
        opencode_api::transport::fetch(fixture.http.put(&endpoint).json(&json!({ "variables": {} }))).await.unwrap();
    assert_eq!(rejected.status(), StatusCode::NOT_FOUND);
    assert_eq!(fixture.output(Some(&second)).await, "second|unset|unset|xterm-256color|1");
}
