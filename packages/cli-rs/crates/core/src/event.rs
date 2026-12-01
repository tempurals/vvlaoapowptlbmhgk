//! Events published on `/api/event`, in the client's `V2Event` envelope: `{id, created, type, durable?, data}`.
//!
//! Durability carries `aggregateID` (the session), a per-session `seq`, and a `version` the client compares; a client
//! that reconnects replays by sequence, which is why the server keeps a counter per session rather than a wall clock.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

use serde_json::{json, Value};

use crate::session::{id, now};

#[derive(Default)]
pub struct Sequencer {
    counts: Mutex<HashMap<String, i64>>,
    clock: AtomicI64,
}

impl Sequencer {
    /// The next sequence for a session, `seq` in `SessionCreatedDurable`.
    pub fn next(&self, aggregate: &str) -> i64 {
        let mut counts = self.counts.lock().unwrap_or_else(|poison| poison.into_inner());
        let entry = counts.entry(aggregate.to_string()).or_insert(0);
        *entry += 1;
        *entry
    }

    /// A wall-clock value that never repeats within the process, for ordering fallbacks.
    pub fn tick(&self) -> f64 {
        let counter = self.clock.fetch_add(1, Ordering::Relaxed);
        now() + (counter % 1000) as f64 / 1000.0
    }
}

fn envelope(sequencer: &Sequencer, kind: &str, session: &str, data: Value) -> Value {
    json!({
        "id": id("evt"),
        "created": sequencer.tick(),
        "version": 1,
        "type": kind,
        "durable": { "aggregateID": session, "seq": sequencer.next(session), "version": 1 },
        "data": data,
    })
}

/// `session.message.content.updated`: the assistant message's content, whole, after an edit.
pub fn message_content_updated(sequencer: &Sequencer, session: &str, message: &str, content: Value) -> Value {
    envelope(
        sequencer,
        "session.message.content.updated",
        session,
        json!({ "sessionID": session, "messageID": message, "content": content }),
    )
}

/// `session.text.delta`: one chunk of the assistant's text, numbered from zero per message.
pub fn text_delta(sequencer: &Sequencer, session: &str, message: &str, ordinal: i64, delta: &str) -> Value {
    envelope(
        sequencer,
        "session.text.delta",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "ordinal": ordinal, "delta": delta }),
    )
}

/// `session.reasoning.delta`: one chunk of the model's reasoning.
pub fn reasoning_delta(sequencer: &Sequencer, session: &str, message: &str, ordinal: i64, delta: &str) -> Value {
    envelope(
        sequencer,
        "session.reasoning.delta",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "ordinal": ordinal, "delta": delta }),
    )
}

/// `session.idle`: the assistant message is finished.
pub fn session_idle(sequencer: &Sequencer, session: &str) -> Value {
    envelope(sequencer, "session.idle", session, json!({ "sessionID": session }))
}

/// `permission.asked`: a tool needs the user's decision before it runs.
pub fn permission_asked(
    sequencer: &Sequencer,
    session: &str,
    request: &str,
    action: &str,
    resources: &[String],
    message: Option<&str>,
) -> Value {
    let mut data = json!({
        "id": request,
        "sessionID": session,
        "action": action,
        "resources": resources,
    });
    if let Some(message) = message {
        data["message"] = json!(message);
    }
    let mut event = envelope(sequencer, "permission.asked", session, data);
    // `PermissionAsked` carries no `durable` field: the request lives only while the turn waits on it.
    event.as_object_mut().map(|object| object.remove("durable"));
    event
}

/// `permission.replied`: the user's decision, `once` | `always` | `reject`.
pub fn permission_replied(sequencer: &Sequencer, session: &str, request: &str, reply: &str) -> Value {
    let mut event = envelope(
        sequencer,
        "permission.replied",
        session,
        json!({ "sessionID": session, "requestID": request, "reply": reply }),
    );
    event.as_object_mut().map(|object| object.remove("durable"));
    event
}


/// `session.execution.started`: a turn began. The client's spinner and `time.busy` follow this, not the deltas.
pub fn execution_started(sequencer: &Sequencer, session: &str) -> Value {
    envelope(sequencer, "session.execution.started", session, json!({ "sessionID": session }))
}

/// `session.execution.succeeded`: the turn ended without an error.
pub fn execution_succeeded(sequencer: &Sequencer, session: &str) -> Value {
    envelope(sequencer, "session.execution.succeeded", session, json!({ "sessionID": session }))
}

/// `session.step.started`: one model step began, and the assistant message it belongs to. The client creates the
/// message from this event, so a delta that arrives before it has nowhere to land.
pub fn step_started(
    sequencer: &Sequencer,
    session: &str,
    message: &str,
    agent: &str,
    provider: &str,
    model: &str,
    started: i64,
) -> Value {
    envelope(
        sequencer,
        "session.step.started",
        session,
        json!({
            "sessionID": session,
            "assistantMessageID": message,
            "agent": agent,
            "model": { "id": model, "providerID": provider },
            "started": started,
        }),
    )
}

/// `session.step.ended`: the step's finish reason and usage.
pub fn step_ended(
    sequencer: &Sequencer,
    session: &str,
    message: &str,
    finish: &str,
    cost: f64,
    input: f64,
    output: f64,
    reasoning: f64,
) -> Value {
    envelope(
        sequencer,
        "session.step.ended",
        session,
        json!({
            "sessionID": session,
            "assistantMessageID": message,
            "finish": finish,
            "cost": cost,
            "tokens": {
                "input": input,
                "output": output,
                "reasoning": reasoning,
                "cache": { "read": 0, "write": 0 },
            },
        }),
    )
}

/// `session.text.started`: a text part of the assistant message opened. `ordinal` counts the message's text parts.
pub fn text_started(sequencer: &Sequencer, session: &str, message: &str, ordinal: i64) -> Value {
    envelope(
        sequencer,
        "session.text.started",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "ordinal": ordinal }),
    )
}

/// `session.text.ended`: the part's whole text, so a client that missed deltas still has the answer.
pub fn text_ended(sequencer: &Sequencer, session: &str, message: &str, ordinal: i64, text: &str) -> Value {
    envelope(
        sequencer,
        "session.text.ended",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "ordinal": ordinal, "text": text }),
    )
}

/// `session.reasoning.started`: a reasoning part opened.
pub fn reasoning_started(sequencer: &Sequencer, session: &str, message: &str, ordinal: i64) -> Value {
    envelope(
        sequencer,
        "session.reasoning.started",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "ordinal": ordinal }),
    )
}

/// `session.reasoning.ended`: the part's whole reasoning text.
pub fn reasoning_ended(sequencer: &Sequencer, session: &str, message: &str, ordinal: i64, text: &str) -> Value {
    envelope(
        sequencer,
        "session.reasoning.ended",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "ordinal": ordinal, "text": text }),
    )
}


/// `session.tool.input.started`: a tool call began, and its part in the assistant message.
pub fn tool_input_started(sequencer: &Sequencer, session: &str, message: &str, id: &str, name: &str) -> Value {
    envelope(
        sequencer,
        "session.tool.input.started",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "id": id, "name": name }),
    )
}

/// `session.tool.input.ended`: the call's whole arguments as text. A provider that hands them over in one piece has no
/// deltas to send.
pub fn tool_input_ended(sequencer: &Sequencer, session: &str, message: &str, id: &str, text: &str) -> Value {
    envelope(
        sequencer,
        "session.tool.input.ended",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "id": id, "text": text }),
    )
}

/// `session.tool.called`: the call was handed to the tool. `input` is the arguments object.
pub fn tool_called(sequencer: &Sequencer, session: &str, message: &str, id: &str, input: Value) -> Value {
    envelope(
        sequencer,
        "session.tool.called",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "id": id, "input": input, "executed": true }),
    )
}

/// `session.tool.success`: the tool's output, as text content.
pub fn tool_success(sequencer: &Sequencer, session: &str, message: &str, id: &str, output: &str) -> Value {
    envelope(
        sequencer,
        "session.tool.success",
        session,
        json!({
            "sessionID": session,
            "assistantMessageID": message,
            "id": id,
            "content": [{ "type": "text", "text": output }],
            "executed": true,
        }),
    )
}

/// `session.tool.failed`: the tool's error.
pub fn tool_failed(sequencer: &Sequencer, session: &str, message: &str, id: &str, error: &str) -> Value {
    envelope(
        sequencer,
        "session.tool.failed",
        session,
        json!({
            "sessionID": session,
            "assistantMessageID": message,
            "id": id,
            "error": { "type": "unknown", "message": error },
            "executed": true,
        }),
    )
}


/// `shell.created`: a shell command started. `info` is the `ShellInfo` document; the client lists it under the
/// location in `location`.
pub fn shell_created(sequencer: &Sequencer, location: &str, info: &Value) -> Value {
    let mut event = envelope(sequencer, "shell.created", location, json!({ "info": info }));
    event.as_object_mut().map(|object| {
        object.remove("durable");
        object.insert("location".into(), json!({ "directory": location }));
    });
    event
}

/// `shell.exited`: the process ended, with its code and one of `exited` | `timeout` | `killed`.
pub fn shell_exited(sequencer: &Sequencer, location: &str, shell: &str, exit: Option<f64>, status: &str) -> Value {
    let mut event = envelope(
        sequencer,
        "shell.exited",
        location,
        json!({ "id": shell, "exit": exit, "status": status }),
    );
    event.as_object_mut().map(|object| {
        object.remove("durable");
        object.insert("location".into(), json!({ "directory": location }));
    });
    event
}

/// `shell.deleted`: the shell was removed.
pub fn shell_deleted(sequencer: &Sequencer, location: &str, shell: &str) -> Value {
    let mut event = envelope(sequencer, "shell.deleted", location, json!({ "id": shell }));
    event.as_object_mut().map(|object| {
        object.remove("durable");
        object.insert("location".into(), json!({ "directory": location }));
    });
    event
}


/// `session.shell.started`: a shell a session runs, as part of a tool call. The client inserts a shell message from it
/// and streams the output from `GET /api/shell/{id}/output`.
pub fn session_shell_started(sequencer: &Sequencer, session: &str, shell: &Value) -> Value {
    envelope(sequencer, "session.shell.started", session, json!({ "sessionID": session, "shell": shell }))
}

/// `session.shell.ended`: the shell exited, with the output the client keeps.
pub fn session_shell_ended(sequencer: &Sequencer, session: &str, shell: &Value, output: Value) -> Value {
    envelope(
        sequencer,
        "session.shell.ended",
        session,
        json!({ "sessionID": session, "shell": shell, "output": output }),
    )
}

/// `session.tool.progress`: where a running tool's live output is. `metadata.shellID` is what the shell tool view
/// reads to poll the shell's output.
pub fn tool_progress(
    sequencer: &Sequencer,
    session: &str,
    message: &str,
    id: &str,
    metadata: Value,
) -> Value {
    envelope(
        sequencer,
        "session.tool.progress",
        session,
        json!({ "sessionID": session, "assistantMessageID": message, "id": id, "metadata": metadata }),
    )
}


/// A location-scoped event: the client reads `location`, and the event carries no durable aggregate.
fn location_event(sequencer: &Sequencer, kind: &str, location: &str, data: Value) -> Value {
    let mut value = envelope(sequencer, kind, location, data);
    if let Some(object) = value.as_object_mut() {
        object.remove("durable");
        object.insert("location".into(), json!({ "directory": location }));
    }
    value
}

/// `pty.created`: a terminal started.
pub fn pty_created(sequencer: &Sequencer, location: &str, info: &Value) -> Value {
    location_event(sequencer, "pty.created", location, json!({ "info": info }))
}

/// `pty.updated`: a terminal was renamed or resized.
pub fn pty_updated(sequencer: &Sequencer, location: &str, info: &Value) -> Value {
    location_event(sequencer, "pty.updated", location, json!({ "info": info }))
}

/// `pty.exited`: a terminal's process ended.
pub fn pty_exited(sequencer: &Sequencer, location: &str, id: &str, exit_code: i64) -> Value {
    location_event(sequencer, "pty.exited", location, json!({ "id": id, "exitCode": exit_code }))
}

/// `pty.deleted`: a terminal was removed.
pub fn pty_deleted(sequencer: &Sequencer, location: &str, id: &str) -> Value {
    location_event(sequencer, "pty.deleted", location, json!({ "id": id }))
}

/// `persistent-pty.added`: a session's terminal started.
pub fn persistent_pty_added(sequencer: &Sequencer, session: &str, terminal: &Value) -> Value {
    envelope(sequencer, "persistent-pty.added", session, json!({ "sessionID": session, "terminal": terminal }))
}

/// `persistent-pty.updated`: a session's terminal was renamed or resized.
pub fn persistent_pty_updated(sequencer: &Sequencer, session: &str, terminal: &Value) -> Value {
    envelope(sequencer, "persistent-pty.updated", session, json!({ "sessionID": session, "terminal": terminal }))
}

/// `persistent-pty.removed`: a session's terminal was removed.
pub fn persistent_pty_removed(sequencer: &Sequencer, session: &str, pty: &str) -> Value {
    envelope(sequencer, "persistent-pty.removed", session, json!({ "sessionID": session, "ptyID": pty }))
}

/// `mcp.status.changed`: an MCP server connected, failed or disconnected.
pub fn mcp_status_changed(sequencer: &Sequencer, location: &str, server: &str) -> Value {
    location_event(sequencer, "mcp.status.changed", location, json!({ "server": server }))
}

/// `filesystem.changed`: a watched path changed. `file` is relative to the location when it is inside it.
pub fn filesystem_changed(sequencer: &Sequencer, location: &str, file: &str, event: &str) -> Value {
    let mut value = envelope(sequencer, "filesystem.changed", location, json!({ "file": file, "event": event }));
    value.as_object_mut().map(|object| {
        // `FilesystemChanged` has no durable field.
        object.remove("durable");
        object.insert("location".into(), json!({ "directory": location }));
    });
    value
}


/// `session.compaction.started`: a compaction began. The client inserts the running compaction row from this event.
pub fn compaction_started(sequencer: &Sequencer, session: &str, reason: &str) -> Value {
    envelope(
        sequencer,
        "session.compaction.started",
        session,
        json!({ "sessionID": session, "reason": reason }),
    )
}

/// `session.compaction.delta`: a chunk of the summary as it streams.
pub fn compaction_delta(sequencer: &Sequencer, session: &str, text: &str) -> Value {
    let mut value = envelope(
        sequencer,
        "session.compaction.delta",
        session,
        json!({ "sessionID": session, "text": text }),
    );
    // `SessionCompactionDelta` has no durable field.
    value.as_object_mut().map(|object| object.remove("durable"));
    value
}

/// `session.compaction.ended`: the finished summary.
pub fn compaction_ended(
    sequencer: &Sequencer,
    session: &str,
    reason: &str,
    provider: &str,
    model: &str,
    text: &str,
) -> Value {
    envelope(
        sequencer,
        "session.compaction.ended",
        session,
        json!({
            "sessionID": session,
            "reason": reason,
            "model": { "id": model, "providerID": provider },
            "text": text,
            "cost": 0.0,
            "tokens": { "input": 0, "output": 0, "reasoning": 0, "cache": { "read": 0, "write": 0 } },
        }),
    )
}

/// `session.compaction.failed`: compaction could not finish.
pub fn compaction_failed(sequencer: &Sequencer, session: &str, reason: &str, message: &str) -> Value {
    envelope(
        sequencer,
        "session.compaction.failed",
        session,
        json!({
            "sessionID": session,
            "reason": reason,
            "error": { "type": "unknown", "message": message },
        }),
    )
}


/// `session.synthetic`: server-injected text the client shows as a synthetic message.
pub fn session_synthetic(
    sequencer: &Sequencer,
    session: &str,
    text: &str,
    description: Option<&str>,
    metadata: Option<Value>,
) -> Value {
    let mut data = json!({ "sessionID": session, "text": text });
    if let Some(description) = description {
        data["description"] = json!(description);
    }
    if let Some(metadata) = metadata {
        data["metadata"] = metadata;
    }
    envelope(sequencer, "session.synthetic", session, data)
}

/// `session.moved`: the session's directory changed.
pub fn session_moved(sequencer: &Sequencer, session: &str, directory: &str, project: &str) -> Value {
    envelope(
        sequencer,
        "session.moved",
        session,
        json!({
            "sessionID": session,
            "location": { "directory": directory },
            "projectID": project,
        }),
    )
}


/// `form.created`: a form the user has to answer.
pub fn form_created(sequencer: &Sequencer, session: &str, form: &Value) -> Value {
    let mut value = envelope(sequencer, "form.created", session, json!({ "form": form }));
    value.as_object_mut().map(|object| object.remove("durable"));
    value
}

/// `form.replied`: the answers to a form.
pub fn form_replied(sequencer: &Sequencer, session: &str, form: &str, answer: &Value) -> Value {
    let mut value = envelope(
        sequencer,
        "form.replied",
        session,
        json!({ "id": form, "sessionID": session, "answer": answer }),
    );
    value.as_object_mut().map(|object| object.remove("durable"));
    value
}

/// `form.cancelled`: a form the user dismissed.
pub fn form_cancelled(sequencer: &Sequencer, session: &str, form: &str) -> Value {
    let mut value = envelope(
        sequencer,
        "form.cancelled",
        session,
        json!({ "id": form, "sessionID": session }),
    );
    value.as_object_mut().map(|object| object.remove("durable"));
    value
}


/// `session.skill.activated`: a skill was attached to the session.
pub fn session_skill_activated(
    sequencer: &Sequencer,
    session: &str,
    id: &str,
    name: &str,
    text: &str,
) -> Value {
    envelope(
        sequencer,
        "session.skill.activated",
        session,
        json!({ "sessionID": session, "id": id, "name": name, "text": text }),
    )
}


/// `session.inbox.enqueued`: a prompt waited behind the running turn.
pub fn inbox_enqueued(sequencer: &Sequencer, session: &str, inbox: &str, item: &Value) -> Value {
    envelope(
        sequencer,
        "session.inbox.enqueued",
        session,
        json!({ "sessionID": session, "inboxID": inbox, "item": item }),
    )
}

/// `session.inbox.delivered`: a queued prompt started its turn.
pub fn inbox_delivered(sequencer: &Sequencer, session: &str, inbox: &str) -> Value {
    envelope(
        sequencer,
        "session.inbox.delivered",
        session,
        json!({ "sessionID": session, "inboxID": inbox }),
    )
}

/// `session.inbox.cancelled`: a queued prompt was withdrawn.
pub fn inbox_cancelled(sequencer: &Sequencer, session: &str, inbox: &str) -> Value {
    envelope(
        sequencer,
        "session.inbox.cancelled",
        session,
        json!({ "sessionID": session, "inboxID": inbox }),
    )
}

/// `session.inbox.delivery.changed`: a queued prompt's delivery changed.
pub fn inbox_delivery_changed(sequencer: &Sequencer, session: &str, inbox: &str, delivery: &str) -> Value {
    envelope(
        sequencer,
        "session.inbox.delivery.changed",
        session,
        json!({ "sessionID": session, "inboxID": inbox, "delivery": delivery }),
    )
}

/// `session.created`: the client's store learns a session exists from this event, not from the POST's reply, so a
/// prompt submitted before it arrives waits.
pub fn session_created(sequencer: &Sequencer, session: &Value) -> Value {
    let mut data = json!({
        "sessionID": session["id"],
        "projectID": session["projectID"],
        "location": session["location"],
        "slug": session["id"],
        // `SessionCreatedData.version` is the session's schema version, a string, not the event's.
        "version": "1",
    });
    if let Some(parent) = session.get("parentID") {
        data["parentID"] = parent.clone();
    }
    if let Some(title) = session.get("title") {
        data["title"] = title.clone();
    }
    json!({
        "id": id("evt"),
        "created": sequencer.tick(),
        "version": 1,
        "type": "session.created",
        "durable": { "aggregateID": session["id"], "seq": sequencer.next(session["id"].as_str().unwrap_or_default()), "version": 1 },
        "data": data,
    })
}


/// `session.renamed`: the session's title changed. The client's tab and session list take the new one from this event.
pub fn session_renamed(sequencer: &Sequencer, session: &str, title: &str) -> Value {
    envelope(sequencer, "session.renamed", session, json!({ "sessionID": session, "title": title }))
}

/// `session.deleted`.
pub fn session_deleted(sequencer: &Sequencer, session: &str) -> Value {
    json!({
        "id": id("evt"),
        "created": sequencer.tick(),
        "version": 1,
        "type": "session.deleted",
        "durable": { "aggregateID": session, "seq": sequencer.next(session), "version": 1 },
        "data": { "sessionID": session },
    })
}

/// `session.status`: whether a turn is running. The client's spinner and its "waiting" state come from this, not from
/// `session.idle` alone.
pub fn session_status(sequencer: &Sequencer, session: &str, status: &str) -> Value {
    json!({
        "id": id("evt"),
        "created": sequencer.tick(),
        "version": 1,
        "type": "session.status",
        "durable": { "aggregateID": session, "seq": sequencer.next(session), "version": 1 },
        "data": { "sessionID": session, "status": { "type": status } },
    })
}
