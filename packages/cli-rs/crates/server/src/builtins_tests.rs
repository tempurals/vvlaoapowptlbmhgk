use super::*;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

fn fixture(flags: &str) -> (std::path::PathBuf, Shared) {
    let directory = std::env::temp_dir().join(opencode_core::session::id("builtins-test"));
    std::fs::create_dir_all(&directory).unwrap();
    if !flags.is_empty() {
        std::fs::write(directory.join("opencode.jsonc"), flags).unwrap();
    }
    let app = crate::fixtures::test_app(&directory);
    (directory, app)
}

#[tokio::test]
async fn builtin_skills_commands_and_references_are_served() {
    let (directory, app) = fixture(r#"{ "experimental": { "home_memory": true, "full_codemode": true } }"#);
    let (base, task) = serve(crate::router(app.clone())).await;
    let http = opencode_core::provider::client();

    let skills: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/skill"))).await.unwrap().json().await.unwrap();
    let data = skills["data"].as_array().unwrap();
    let opencode = data.iter().find(|skill| skill["id"] == "opencode").unwrap();
    assert_eq!(opencode["path"], "skill://opencode/SKILL.md");
    assert!(opencode["content"].as_str().unwrap().contains("## [OpenCode configuration]"));
    let report = data.iter().find(|skill| skill["id"] == "report").unwrap();
    assert!(report["content"].as_str().unwrap().contains("## Runtime Diagnostics Snapshot"));
    assert!(report["content"].as_str().unwrap().contains(VERSION));
    assert!(data.iter().any(|skill| skill["id"] == "codemode-agents"));
    assert!(data.iter().any(|skill| skill["id"] == "browser"));

    let commands: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/command"))).await.unwrap().json().await.unwrap();
    let names: Vec<&str> = commands["data"].as_array().unwrap().iter().filter_map(|c| c["name"].as_str()).collect();
    assert_eq!(names, ["init", "review", "goal", "automation"]);

    let file = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/skill/report/file/SKILL.md")))
        .await
        .unwrap();
    assert_eq!(file.status(), StatusCode::OK);
    assert!(file.headers()["content-type"].to_str().unwrap().starts_with("text/markdown"));
    let api = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/skill/opencode/file/api.md")))
        .await
        .unwrap();
    assert_eq!(api.status(), StatusCode::OK);

    let references: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/reference"))).await.unwrap().json().await.unwrap();
    let files = &references["data"][0];
    assert_eq!(files["name"], "files");
    assert_eq!(files["source"]["type"], "local");
    assert!(files["description"].as_str().unwrap().contains("Your personal workspace"));

    let flags: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/flag")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(flags["data"]["full_codemode"], json!(true));

    task.abort();
    drop(app);
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn embedded_builtins_keep_the_typescript_text_and_api_switch() {
    let plain = crate::builtins::opencode_content(false);
    assert!(plain.contains("opencode api get /api/info"));
    let api = crate::builtins::opencode_content(true);
    assert!(api.contains(r#"fetch("opencode:///api/session/current")"#));
    assert!(!api.contains("Only fall back to `opencode api`"));
    assert!(api.contains("## [Client]") && api.contains("## [API]"));
    assert!(crate::builtins::command_template("init").unwrap().contains("AGENTS.md"));
    assert!(crate::builtins::command_template("review").unwrap().contains("code review"));
    assert!(crate::builtins::command_template("automation").unwrap().contains("$ARGUMENTS"));
    assert!(crate::builtins::command_template("missing").is_none());
    let report = crate::builtins::report_content("9.9.9", "local", "/tmp/log");
    for line in ["- opencode version: 9.9.9", "- install/channel: local", "- Log directory: /tmp/log"] {
        assert!(report.contains(line), "{line} missing");
    }
}
