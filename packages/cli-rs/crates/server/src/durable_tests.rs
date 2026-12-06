use super::*;
use axum::Router;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

fn directory(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(opencode_core::session::id(name));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[tokio::test]
async fn finished_shells_and_their_output_survive_a_restart() {
    let root = directory("durable-shell-test");
    let app = crate::fixtures::test_app(&root);
    let cwd = root.to_string_lossy().into_owned();
    let (id, _, done) =
        start_shell(&app, "printf durable-shell", &cwd, None, json!({ "sessionID": "ses_durable" }), false)
            .await
            .unwrap();
    let exit = done.await.unwrap().expect("exit");
    assert_eq!(exit.status, "exited");

    let restarted = crate::fixtures::test_app(&root);
    let record = shell_record(&restarted, &id).expect("shell restored");
    assert_eq!(record["status"], "exited");
    assert_eq!(record["exit"].as_f64(), Some(0.0));
    let (text, size) = shell_text(&restarted, &id).await;
    assert_eq!(text, "durable-shell");
    assert!(size > 0);

    let (base, task) = serve(crate::router(restarted.clone())).await;
    let http = opencode_core::provider::client();
    let listed: Value =
        opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/job?sessionID=ses_durable")))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(listed["data"].as_array().unwrap().len(), 1);
    assert_eq!(listed["data"][0]["status"], "completed");
    assert_eq!(listed["data"][0]["kind"], "shell");
    let running: Value = opencode_api::transport::fetch(
        http.get(format!("{base}/api/experimental/job?sessionID=ses_durable&status=running")),
    )
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert!(running["data"].as_array().unwrap().is_empty());
    let wrong_kind: Value = opencode_api::transport::fetch(http.get(format!("{base}/api/experimental/job?kind=video")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(wrong_kind["data"].as_array().unwrap().is_empty());
    task.abort();
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn a_running_shell_keeps_its_pid_across_a_restart_and_is_marked_killed_when_gone() {
    let root = directory("durable-running-shell-test");
    let app = crate::fixtures::test_app(&root);
    let cwd = root.to_string_lossy().into_owned();
    let (id, _, _done) =
        start_shell(&app, "sleep 30", &cwd, None, json!({ "sessionID": "ses_live" }), false).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let restarted = crate::fixtures::test_app(&root);
    let record = shell_record(&restarted, &id).expect("shell restored");
    assert_eq!(record["status"], "running");
    let pid = record["pid"].as_i64().expect("pid");
    let pid = rustix::process::Pid::from_raw(pid as i32).expect("valid pid");
    rustix::process::kill_process(pid, rustix::process::Signal::KILL).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let third = crate::fixtures::test_app(&root);
    let record = shell_record(&third, &id).expect("shell restored");
    assert_eq!(record["status"], "killed");
    assert!(record["time"]["completed"].as_f64().is_some());
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn goal_pause_and_clear_survive_a_restart() {
    let root = directory("durable-goal-test");
    let app = crate::fixtures::test_app(&root);
    app.goals.lock().unwrap().insert(
        "ses_goal".to_string(),
        json!({
            "id": "goal_1",
            "objective": "port the rest",
            "status": "active",
            "rounds": 1,
            "maxRounds": 10,
            "reason": Value::Null,
            "createdAt": 1.0,
            "updatedAt": 1.0,
        }),
    );
    let response = session_goal_command(&app, "ses_goal", "pause").await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let restarted = crate::fixtures::test_app(&root);
    let goal = restarted.goals.lock().unwrap().get("ses_goal").cloned().expect("goal restored");
    assert_eq!(goal["status"], "paused");
    assert_eq!(goal["reason"], "Paused by the user");

    let response = session_goal_command(&restarted, "ses_goal", "clear").await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let third = crate::fixtures::test_app(&root);
    assert!(third.goals.lock().unwrap().is_empty());
    let _ = std::fs::remove_dir_all(root);
}
