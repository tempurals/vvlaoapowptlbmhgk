//! One assistant turn: stream the answer, run the tools it asks for, stream again, until the model stops asking.
//!
//! Every step is published as an event and reflected in the stored transcript, so a client that reloads the session
//! sees the same tool calls the live one watched. The event order matters: a client creates the assistant message from
//! `session.step.started`, a text part from `session.text.started`, and only then applies `session.text.delta`. A turn
//! that publishes a delta into a message the client never heard of renders nothing.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use opencode_core::event;
use opencode_core::message::ToolPart;
use opencode_core::provider::{self, Chunk};
use opencode_core::tool::{self, Call};

use crate::{App, capture_snapshot};

/// How many tool rounds one turn may run before it stops; matches the TypeScript agent's step ceiling.
const MAX_ROUNDS: usize = 12;

/// How long a permission request waits for a reply before it is refused.
const PERMISSION_TIMEOUT: Duration = Duration::from_secs(300);

/// The agent a turn runs as, until agent selection is stored.
const AGENT: &str = "build";

pub async fn run(
    app: Arc<App>,
    session: String,
    provider: opencode_core::Provider,
    model: opencode_core::config::Model,
    mut cancel: tokio::sync::watch::Receiver<bool>,
    message_id: String,
) {
    let mut messages: Vec<Value> = vec![json!({ "role": "system", "content": provider::SYSTEM })];
    for (role, text) in app.store.conversation(&session).await {
        if text.is_empty() {
            continue;
        }
        messages.push(json!({ "role": role, "content": text }));
    }

    let instructions =
        app.instructions.lock().unwrap_or_else(|poison| poison.into_inner()).get(&session).cloned().unwrap_or_default();
    if !instructions.is_empty() {
        messages.push(json!({ "role": "system", "content": format!("Session instructions: {}", json!(instructions)) }));
    }

    let definitions = app.definitions().await;
    let mut text = String::new();
    // A text or reasoning part counts the parts before it in the assistant message.
    let mut text_ordinal: i64 = 0;
    let mut reasoning_ordinal: i64 = 0;
    let mut total_input: i64 = 0;
    let mut total_output: i64 = 0;
    let mut was_interrupted = false;

    let _ = app.bus.send(event::execution_started(&app.sequencer, &session));
    let started_at = opencode_core::session::now();
    let _ = app.store.update(&session, move |session| session.busy = Some(started_at)).await;
    // Step 0 is the transcript as the turn found it; step N is the state after round N.
    capture_snapshot(&app, &session, &message_id, 0).await;

    for _round in 0..MAX_ROUNDS {
        if *cancel.borrow() {
            was_interrupted = true;
            break;
        }

        let _ = app.bus.send(event::step_started(
            &app.sequencer,
            &session,
            &message_id,
            AGENT,
            &provider.id,
            &model.id,
            now_ms(),
        ));

        let bus = app.bus.clone();
        let sequencer = app.sequencer.clone();
        let published_session = session.clone();
        let published_message = message_id.clone();
        let mut started_text = false;
        let mut part_text = String::new();
        let mut started_reasoning = false;
        let mut part_reasoning = String::new();

        let streamed =
            provider::stream(&app.http, &provider, &model, &messages, Some(&definitions), &mut cancel, |chunk| {
                match chunk {
                    Chunk::Text(delta) => {
                        if !started_text {
                            let _ = bus.send(event::text_started(
                                &sequencer,
                                &published_session,
                                &published_message,
                                text_ordinal,
                            ));
                            started_text = true;
                        }
                        part_text.push_str(delta);
                        let _ = bus.send(event::text_delta(
                            &sequencer,
                            &published_session,
                            &published_message,
                            text_ordinal,
                            delta,
                        ));
                    }
                    Chunk::Reasoning(delta) => {
                        if !started_reasoning {
                            let _ = bus.send(event::reasoning_started(
                                &sequencer,
                                &published_session,
                                &published_message,
                                reasoning_ordinal,
                            ));
                            started_reasoning = true;
                        }
                        part_reasoning.push_str(delta);
                        let _ = bus.send(event::reasoning_delta(
                            &sequencer,
                            &published_session,
                            &published_message,
                            reasoning_ordinal,
                            delta,
                        ));
                    }
                    _ => {}
                }
            })
            .await;

        if started_text {
            let _ = app.bus.send(event::text_ended(&app.sequencer, &session, &message_id, text_ordinal, &part_text));
            text_ordinal += 1;
        }
        if started_reasoning {
            let _ = app.bus.send(event::reasoning_ended(
                &app.sequencer,
                &session,
                &message_id,
                reasoning_ordinal,
                &part_reasoning,
            ));
            reasoning_ordinal += 1;
        }

        let streamed = match streamed {
            Ok(streamed) => streamed,
            Err(error) => {
                text.push_str(&format!("\n[provider error] {error}"));
                app.store.set_text(&session, &message_id, &text).await;
                let _ =
                    app.bus.send(event::step_ended(&app.sequencer, &session, &message_id, "error", 0.0, 0.0, 0.0, 0.0));
                capture_snapshot(&app, &session, &message_id, _round as i64 + 1).await;
                break;
            }
        };

        total_input += streamed.input;
        total_output += streamed.output;
        text.push_str(&streamed.text);
        app.store.set_text(&session, &message_id, &text).await;

        let finish = if streamed.tool_calls.is_empty() { "stop" } else { "tool-calls" };
        let _ = app.bus.send(event::step_ended(
            &app.sequencer,
            &session,
            &message_id,
            finish,
            0.0,
            streamed.input as f64,
            streamed.output as f64,
            0.0,
        ));
        capture_snapshot(&app, &session, &message_id, _round as i64 + 1).await;

        if streamed.tool_calls.is_empty() {
            break;
        }

        // The assistant's tool calls go back as the endpoint's own shape, then one `tool` message per result.
        let calls: Vec<Value> = streamed
            .tool_calls
            .iter()
            .map(|call| {
                let mut entry = json!({
                    "id": call.id,
                    "type": "function",
                    "function": { "name": call.name, "arguments": call.arguments.to_string() },
                });
                if let Some(sig) = streamed.thought_signatures.get(&call.id) {
                    entry["thought_signature"] = json!(sig);
                }
                entry
            })
            .collect();
        messages.push(json!({ "role": "assistant", "content": streamed.text, "tool_calls": calls }));

        for call in streamed.tool_calls {
            let input = if call.arguments.is_object() { call.arguments.clone() } else { json!({}) };
            let _ =
                app.bus.send(event::tool_input_started(&app.sequencer, &session, &message_id, &call.id, &call.name));
            let _ = app.bus.send(event::tool_input_ended(
                &app.sequencer,
                &session,
                &message_id,
                &call.id,
                &call.arguments.to_string(),
            ));

            let _ = app
                .store
                .push_tool(
                    &session,
                    &message_id,
                    ToolPart::running(call.id.clone(), call.name.clone(), call.arguments.clone()),
                )
                .await;

            let allowed = tool::read_only(&call.name) || ask_permission(&app, &session, &call).await;
            let outcome = if !allowed {
                opencode_core::tool::Outcome { output: String::new(), error: Some("rejected by the user".to_string()) }
            } else {
                let _ = app.bus.send(event::tool_called(&app.sequencer, &session, &message_id, &call.id, input));
                if call.name == "bash" {
                    run_bash(&app, &session, &message_id, &call).await
                } else if let Some(result) = app.call_mcp(&call.name, call.arguments.clone()).await {
                    match result {
                        Ok(output) => opencode_core::tool::Outcome { output, error: None },
                        Err(error) => opencode_core::tool::Outcome { output: String::new(), error: Some(error) },
                    }
                } else {
                    tool::execute_with_lsp(&call, Path::new(&app.directory), &app.lsp).await
                }
            };

            let settled = match (&outcome.error, &outcome.output) {
                (Some(error), _) => Err(error.clone()),
                (None, output) => Ok(output.clone()),
            };
            app.store.finish_tool(&session, &message_id, &call.id, settled).await;
            match &outcome.error {
                Some(error) => {
                    let _ = app.bus.send(event::tool_failed(&app.sequencer, &session, &message_id, &call.id, error));
                }
                None => {
                    let _ = app.bus.send(event::tool_success(
                        &app.sequencer,
                        &session,
                        &message_id,
                        &call.id,
                        &outcome.output,
                    ));
                }
            }

            let mut result = json!({
                "role": "tool",
                "tool_call_id": call.id,
                "content": if outcome.output.is_empty() { outcome.error.clone().unwrap_or_default() } else { outcome.output },
            });
            if matches!(
                provider::kind_for(&provider, &model),
                provider::Kind::Anthropic | provider::Kind::AzureAnthropic | provider::Kind::BedrockConverse
            ) {
                result["is_error"] = json!(outcome.error.is_some());
            }
            messages.push(result);
        }

        if streamed.interrupted {
            was_interrupted = true;
            break;
        }
    }

    let _ = app.store.complete(&session, &message_id, total_input, total_output).await;
    let outcome = if was_interrupted { "interrupted" } else { "succeeded" };
    // A compaction queued while this turn ran belongs before the idle row, as TypeScript records it.
    let _ = crate::deliver_front_compaction(&app, &session).await;
    let _ = app.store.append(&session, opencode_core::message::Message::idle(outcome)).await;
    let finished_at = opencode_core::session::now();
    let _ = app
        .store
        .update(&session, move |session| {
            session.idle = Some(finished_at);
            session.outcome = Some(outcome.to_string());
        })
        .await;
    // Clear the active map before `session.idle`: a client that reads `/api/session/active` when idle arrives must
    // not see the turn it just saw end.
    app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&session);
    let _ = app.bus.send(event::execution_succeeded(&app.sequencer, &session));
    let _ = app.bus.send(event::session_idle(&app.sequencer, &session));
    tokio::spawn(crate::drain_inbox(app.clone(), session.clone()));
}

/// The wall clock in milliseconds, which is what the event schemas carry.
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

#[allow(clippy::items_after_test_module)]
#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;

    #[cfg(unix)]
    #[tokio::test]
    async fn bash_uses_the_uploaded_session_environment() {
        let directory = std::env::temp_dir().join(opencode_core::session::id("bash-environment-test"));
        std::fs::create_dir_all(&directory).unwrap();
        let app = crate::fixtures::test_app(&directory);
        *app.shell_override.lock().unwrap() = Some("/bin/sh".to_string());
        let session = opencode_core::Session::new(directory.to_string_lossy());
        let session_id = session.id.clone();
        app.store.create(session).await.unwrap();
        let assistant = opencode_core::Message::assistant(json!({ "providerID": "test", "id": "test" }));
        let message_id = assistant.id().to_string();
        app.store.append(&session_id, assistant).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/api/session/{session_id}/environment", listener.local_addr().unwrap());
        let router = crate::router(app.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let http = opencode_api::transport::client_builder().timeout(Duration::from_secs(10)).build().unwrap();
        for (index, (variables, value, agent)) in [
            (json!({ "OPENCODE_PARITY_ENV_VALUE": "agent-bash" }), "agent-bash", "opencode"),
            (json!({ "OPENCODE_PARITY_ENV_VALUE": "agent-bash", "AGENT": "0", "OPENCODE": "0", "AI_AGENT": "", "OPENCODE_SESSION_ID": "stale" }), "agent-bash", "opencode"),
            (json!({ "OPENCODE_PARITY_ENV_VALUE": "custom", "AI_AGENT": "custom-agent" }), "custom", "custom-agent"),
            (json!({}), "unset", "opencode"),
        ].into_iter().enumerate() {
            let request = http.put(&endpoint).json(&json!({ "variables": variables }));
            let response = opencode_api::transport::fetch(request).await.unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::NO_CONTENT);
            let call = Call {
                id: format!("environment-call-{index}"),
                name: "bash".to_string(),
                arguments: json!({ "command": "printf '%s|%s|%s|%s|%s' \"${OPENCODE_PARITY_ENV_VALUE-unset}\" \"${AGENT-unset}\" \"${OPENCODE-unset}\" \"${AI_AGENT-unset}\" \"${OPENCODE_SESSION_ID-unset}\"" }),
            };
            let outcome = tokio::time::timeout(
                Duration::from_secs(10),
                run_bash(&app, &session_id, &message_id, &call),
            ).await.unwrap();
            assert_eq!(outcome.error, None);
            assert_eq!(outcome.output, format!("{value}|1|1|{agent}|{session_id}"));
        }
        server.abort();
        for record in app.shells.lock().unwrap().values() {
            let _ = std::fs::remove_file(&record.file);
        }
        drop(app);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn failed_and_successful_tools_keep_their_status_in_provider_requests() {
        for protocol in ["anthropic", "bedrock"] {
            let requests = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
            let captured = requests.clone();
            let endpoint = if protocol == "bedrock" { "/model/test/converse-stream" } else { "/messages" };
            let router = axum::Router::new().route(endpoint, axum::routing::post(move |axum::Json(request): axum::Json<Value>| {
                let captured = captured.clone();
                async move {
                    let first = {
                        let mut requests = captured.lock().unwrap();
                        requests.push(request);
                        requests.len() == 1
                    };
                    let calls = [
                        ("t1", json!({ "path": "missing.txt" })),
                        ("t2", json!({ "path": "present.txt" })),
                    ];
                    if protocol == "bedrock" {
                        let mut bytes = Vec::new();
                        let mut frame = |kind: &str, payload: Value| {
                            bytes.extend(opencode_core::bedrock::frame(
                                &[(":message-type", "event"), (":event-type", kind)],
                                &serde_json::to_vec(&payload).unwrap(),
                            ));
                        };
                        if first {
                            for (index, (id, input)) in calls.iter().enumerate() {
                                frame("contentBlockStart", json!({ "contentBlockIndex": index, "start": { "toolUse": { "toolUseId": id, "name": "read" } } }));
                                frame("contentBlockDelta", json!({ "contentBlockIndex": index, "delta": { "toolUse": { "input": input.to_string() } } }));
                            }
                        }
                        frame("messageStop", json!({ "stopReason": if first { "tool_use" } else { "end_turn" } }));
                        ([(axum::http::header::CONTENT_TYPE, "application/vnd.amazon.eventstream")], bytes).into_response()
                    } else {
                        let mut events = Vec::new();
                        if first {
                            for (index, (id, input)) in calls.iter().enumerate() {
                                events.push(json!({ "type": "content_block_start", "index": index, "content_block": { "type": "tool_use", "id": id, "name": "read" } }));
                                events.push(json!({ "type": "content_block_delta", "index": index, "delta": { "type": "input_json_delta", "partial_json": input.to_string() } }));
                            }
                        }
                        events.push(json!({ "type": "message_stop" }));
                        let body = events.iter().map(|event| format!("data: {event}\n\n")).collect::<String>();
                        ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], body).into_response()
                    }
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let directory = std::env::temp_dir().join(opencode_core::session::id("tool-status-test"));
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("present.txt"), "tool success marker").unwrap();
            let config = opencode_core::Config::from_value(&json!({ "providers": { "test": {
                "package": format!("@opencode/ai/providers/{protocol}"),
                "settings": { "baseURL": base, "apiKey": "fixture" },
                "models": { "test": {} }
            } } }));
            let (provider, model) = config.default_model().unwrap();
            let (provider, model) = (provider.clone(), model.clone());
            let app = crate::fixtures::test_app_with(&directory, config);
            let session = opencode_core::Session::new(directory.to_string_lossy());
            let session_id = session.id.clone();
            app.store.create(session).await.unwrap();
            app.store.append(&session_id, opencode_core::Message::user("read both files")).await.unwrap();
            let assistant = opencode_core::Message::assistant(json!({ "providerID": "test", "id": "test" }));
            let message_id = assistant.id().to_string();
            app.store.append(&session_id, assistant).await.unwrap();
            let (_cancel, receiver) = tokio::sync::watch::channel(false);
            tokio::time::timeout(
                Duration::from_secs(10),
                run(app.clone(), session_id, provider, model, receiver, message_id),
            )
            .await
            .unwrap();
            {
                let requests = requests.lock().unwrap();
                assert_eq!(requests.len(), 2, "{protocol}: {requests:?}");
                let blocks = &requests[1]["messages"][2]["content"];
                assert_eq!(blocks.as_array().unwrap().len(), 2, "{protocol}: {blocks}");
                if protocol == "bedrock" {
                    assert_eq!(blocks[0]["toolResult"]["status"], "error");
                    assert_eq!(blocks[1]["toolResult"]["status"], "success");
                    assert!(
                        blocks[1]["toolResult"]["content"][0]["text"].as_str().unwrap().contains("tool success marker")
                    );
                } else {
                    assert_eq!(blocks[0]["is_error"], true);
                    assert!(blocks[1].get("is_error").is_none());
                    assert!(blocks[1]["content"].as_str().unwrap().contains("tool success marker"));
                }
            }
            server.abort();
            drop(app);
            std::fs::remove_dir_all(directory).unwrap();
        }
    }
}

/// Runs a `bash` call through the shell manager, so the transcript's shell message and the tool view stream the same
/// output from `GET /api/shell/{id}/output`.
async fn run_bash(app: &Arc<App>, session: &str, message: &str, call: &Call) -> opencode_core::tool::Outcome {
    let Some(command) = call.arguments.get("command").and_then(Value::as_str).filter(|text| !text.trim().is_empty())
    else {
        return opencode_core::tool::Outcome::failed("bash needs a command");
    };
    let seconds = call.arguments.get("timeout").and_then(Value::as_u64).unwrap_or(30).clamp(1, 120);
    let started = crate::start_shell(
        app,
        command,
        &app.directory,
        Some((seconds * 1000) as i64),
        json!({ "sessionID": session }),
        true,
    )
    .await;
    let (id, info, done) = match started {
        Ok(started) => started,
        Err(error) => return opencode_core::tool::Outcome::failed(error),
    };

    let _ = app.store.append(session, opencode_core::message::Message::shell(id.clone(), &info)).await;
    let _ = app.bus.send(event::session_shell_started(&app.sequencer, session, &info));
    let _ = app.bus.send(event::tool_progress(&app.sequencer, session, message, &call.id, json!({ "shellID": id })));

    let exit = done.await.ok().flatten();
    let (text, size) = crate::shell_text(app, &id).await;
    let info = crate::shell_record(app, &id).unwrap_or(info);
    let output = crate::shell_output_value(&text, size);
    app.store.finish_shell(session, &id, info.clone(), output.clone()).await;
    let _ = app.bus.send(event::session_shell_ended(&app.sequencer, session, &info, output));

    match exit {
        Some(exit) if exit.status == "exited" => {
            let output =
                if text.trim().is_empty() { format!("(exit {})", exit.exit.unwrap_or(-1.0) as i64) } else { text };
            opencode_core::tool::Outcome::ok(output)
        }
        Some(_) => opencode_core::tool::Outcome::failed(format!("command timed out after {seconds}s")),
        None => opencode_core::tool::Outcome::failed("command was killed".to_string()),
    }
}

/// Asks the user, through `permission.asked`, whether a tool may run.
async fn ask_permission(app: &Arc<App>, session: &str, call: &Call) -> bool {
    let action = call.name.clone();
    if app.allowed.lock().unwrap_or_else(|poison| poison.into_inner()).contains(&action) {
        return true;
    }

    let request = opencode_core::session::id("per");
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let resources = resources(call);
    {
        let mut permissions = app.permissions.lock().unwrap_or_else(|poison| poison.into_inner());
        permissions.insert(request.clone(), (sender, action.clone(), resources.clone()));
    }

    let summary = format!("{}: {}", call.name, resources.join(", "));
    let _ =
        app.bus.send(event::permission_asked(&app.sequencer, session, &request, &action, &resources, Some(&summary)));

    match tokio::time::timeout(PERMISSION_TIMEOUT, receiver).await {
        Ok(Ok(decision)) => {
            if decision == "always" {
                app.allowed.lock().unwrap_or_else(|poison| poison.into_inner()).insert(action);
            }
            decision != "reject"
        }
        _ => {
            app.permissions.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&request);
            false
        }
    }
}

/// What a request shows the user: the path a file tool touches, the command a shell tool runs.
fn resources(call: &Call) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(path) = call.arguments.get("path").and_then(Value::as_str) {
        out.push(path.to_string());
    }
    if let Some(command) = call.arguments.get("command").and_then(Value::as_str) {
        out.push(command.to_string());
    }
    if out.is_empty() {
        out.push(call.name.clone());
    }
    out
}
