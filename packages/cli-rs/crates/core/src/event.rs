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
