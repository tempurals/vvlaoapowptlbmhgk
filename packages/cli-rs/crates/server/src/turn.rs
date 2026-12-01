//! One assistant turn: stream the answer, run the tools it asks for, stream again, until the model stops asking.
//!
//! Every step is published as an event and reflected in the stored transcript, so a client that reloads the session
//! sees the same tool calls the live one watched.

use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use opencode_core::event;
use opencode_core::message::{Message, ToolPart};
use opencode_core::provider::{self, Chunk};
use opencode_core::tool::{self, Call};

use crate::App;

/// How many tool rounds one turn may run before it stops; matches the TypeScript agent's step ceiling.
const MAX_ROUNDS: usize = 12;

/// How long a permission request waits for a reply before it is refused.
const PERMISSION_TIMEOUT: Duration = Duration::from_secs(300);

pub async fn run(
    app: Arc<App>,
    session: String,
    provider: opencode_core::Provider,
    model: opencode_core::config::Model,
    mut cancel: tokio::sync::watch::Receiver<bool>,
) {
    let reference = json!({ "id": model.id, "providerID": provider.id });
    let mut messages: Vec<Value> = vec![json!({ "role": "system", "content": provider::SYSTEM })];
    for (role, text) in app.store.conversation(&session).await {
        if text.is_empty() {
            continue;
        }
        messages.push(json!({ "role": role, "content": text }));
    }

    let assistant = Message::assistant(reference);
    let message_id = assistant.id().to_string();
    if let Err(error) = app.store.append(&session, assistant).await {
        eprintln!("turn: appending the assistant message failed: {error}");
        return;
    }

    let definitions = app.definitions().await;
    let ordinal = Arc::new(AtomicI64::new(0));
    let mut text = String::new();

    for _round in 0..MAX_ROUNDS {
        if *cancel.borrow() {
            break;
        }

        let bus = app.bus.clone();
        let sequencer = app.sequencer.clone();
        let published_session = session.clone();
        let published_message = message_id.clone();
        let counter = ordinal.clone();
        let streamed = provider::stream(
            &app.http,
            &provider,
            &model,
            &messages,
            Some(&definitions),
            &mut cancel,
            move |chunk| match chunk {
                Chunk::Text(delta) => {
                    let index = counter.fetch_add(1, Ordering::Relaxed);
                    let _ = bus.send(event::text_delta(&sequencer, &published_session, &published_message, index, delta));
                }
                Chunk::Reasoning(delta) => {
                    let index = counter.fetch_add(1, Ordering::Relaxed);
                    let _ = bus.send(event::reasoning_delta(&sequencer, &published_session, &published_message, index, delta));
                }
                _ => {}
            },
        )
        .await;

        let streamed = match streamed {
            Ok(streamed) => streamed,
            Err(error) => {
                text.push_str(&format!("\n[provider error] {error}"));
                app.store.set_text(&session, &message_id, &text).await;
                break;
            }
        };

        text.push_str(&streamed.text);
        app.store.set_text(&session, &message_id, &text).await;

        if streamed.tool_calls.is_empty() {
            break;
        }

        // The assistant's tool calls go back as the endpoint's own shape, then one `tool` message per result.
        let calls: Vec<Value> = streamed
            .tool_calls
            .iter()
            .map(|call| {
                json!({
                    "id": call.id,
                    "type": "function",
                    "function": { "name": call.name, "arguments": call.arguments.to_string() },
                })
            })
            .collect();
        messages.push(json!({ "role": "assistant", "content": streamed.text, "tool_calls": calls }));

        for call in streamed.tool_calls {
            let _ = app.store
                .push_tool(&session, &message_id, ToolPart::running(call.id.clone(), call.name.clone(), call.arguments.clone()))
                .await;
            publish_snapshot(&app, &session, &message_id).await;

            let allowed = tool::read_only(&call.name) || ask_permission(&app, &session, &call).await;
            let outcome = if !allowed {
                opencode_core::tool::Outcome { output: String::new(), error: Some("rejected by the user".to_string()) }
            } else if let Some(result) = app.call_mcp(&call.name, call.arguments.clone()).await {
                match result {
                    Ok(output) => opencode_core::tool::Outcome { output, error: None },
                    Err(error) => opencode_core::tool::Outcome { output: String::new(), error: Some(error) },
                }
            } else {
                tool::execute(&call, Path::new(&app.directory)).await
            };

            let settled = match (&outcome.error, &outcome.output) {
                (Some(error), _) => Err(error.clone()),
                (None, output) => Ok(output.clone()),
            };
            app.store.finish_tool(&session, &message_id, &call.id, settled).await;
            publish_snapshot(&app, &session, &message_id).await;

            messages.push(json!({
                "role": "tool",
                "tool_call_id": call.id,
                "content": if outcome.output.is_empty() { outcome.error.clone().unwrap_or_default() } else { outcome.output },
            }));
        }

        if streamed.interrupted {
            break;
        }
    }

    let _ = app.store.complete(&session, &message_id).await;
    publish_snapshot(&app, &session, &message_id).await;
    let _ = app.bus.send(event::session_idle(&app.sequencer, &session));
    app.turns.lock().unwrap_or_else(|poison| poison.into_inner()).remove(&session);
}

/// Sends the assistant message as it now stands, so a client that does not stitch deltas still sees the tool states.
async fn publish_snapshot(app: &Arc<App>, session: &str, message: &str) {
    let Some(value) = app.store.message_value(session, message).await else { return };
    let content = value["content"].clone();
    let _ = app.bus.send(event::message_content_updated(&app.sequencer, session, message, content));
}

/// Asks the user, through `permission.asked`, whether a tool may run.
async fn ask_permission(app: &Arc<App>, session: &str, call: &Call) -> bool {
    let action = call.name.clone();
    if app.allowed.lock().unwrap_or_else(|poison| poison.into_inner()).contains(&action) {
        return true;
    }

    let request = opencode_core::session::id("per");
    let (sender, receiver) = tokio::sync::oneshot::channel();
    {
        let mut permissions = app.permissions.lock().unwrap_or_else(|poison| poison.into_inner());
        permissions.insert(request.clone(), sender);
    }

    let resources = resources(call);
    let summary = format!("{}: {}", call.name, resources.join(", "));
    let _ = app.bus.send(event::permission_asked(
        &app.sequencer,
        session,
        &request,
        &action,
        &resources,
        Some(&summary),
    ));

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
