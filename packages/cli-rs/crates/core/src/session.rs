//! The session record as the server sends it (`SessionInfo` in `@opencode/protocol`).
//!
//! Only the fields a client requires are built here; anything optional stays absent rather than `null`, which some
//! decoders read as a real value.

use serde_json::{Map, Value, json};

/// Milliseconds since the epoch, as the protocol sends its timestamps (a JS number).
pub fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64() * 1000.0)
        .unwrap_or_default()
}

/// A fresh identifier with a prefix, `ses_` + 24 hex digits like the TypeScript ids.
pub fn id(prefix: &str) -> String {
    let mut bytes = [0u8; 12];
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or_default()
        ^ (u64::from(std::process::id()) << 32);
    let mut state = seed | 1;
    for chunk in bytes.iter_mut() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *chunk = (state & 0xff) as u8;
    }
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("{prefix}_{hex}")
}

/// A stable project id for a directory: the path's hash until `.git` identity is ported.
pub fn project_id(directory: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in directory.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    format!("prj_{hash:016x}")
}

#[derive(Clone, Debug)]
pub struct Session {
    pub id: String,
    pub parent_id: Option<String>,
    pub title: Option<String>,
    pub directory: String,
    pub agent: Option<String>,
    pub model: Option<Value>,
    pub created: f64,
    pub updated: f64,
    /// Start of the most recent execution; `idle` keeps the previous execution's end while it runs.
    pub busy: Option<f64>,
    /// End of the most recent completed execution.
    pub idle: Option<f64>,
    /// Outcome of the last completed execution: `succeeded`, `failed`, or `interrupted`.
    pub outcome: Option<String>,
    pub archived: Option<f64>,
    /// A staged revert (`SessionRevert`), cleared once committed or discarded.
    pub revert: Option<Value>,
    /// Fork origin metadata (`SessionInfoFork`), set when forked from another session.
    pub fork: Option<Value>,
}

impl Session {
    pub fn new(directory: impl Into<String>) -> Self {
        let now = now();
        Self {
            id: id("ses"),
            parent_id: None,
            title: None,
            directory: directory.into(),
            agent: None,
            model: None,
            created: now,
            updated: now,
            busy: None,
            idle: None,
            outcome: None,
            archived: None,
            revert: None,
            fork: None,
        }
    }

    pub fn from_value(value: &Value) -> Option<Self> {
        Some(Self {
            id: value.get("id")?.as_str()?.to_string(),
            parent_id: value.get("parentID").and_then(Value::as_str).map(str::to_string),
            title: value.get("title").and_then(Value::as_str).map(str::to_string),
            directory: value.get("location")?.get("directory")?.as_str()?.to_string(),
            agent: value.get("agent").and_then(Value::as_str).map(str::to_string),
            model: value.get("model").cloned(),
            created: value["time"]["created"].as_f64().unwrap_or_default(),
            updated: value["time"]["updated"].as_f64().unwrap_or_default(),
            busy: value["time"].get("busy").and_then(Value::as_f64),
            idle: value["time"].get("idle").and_then(Value::as_f64),
            outcome: value.get("outcome").and_then(Value::as_str).map(str::to_string),
            archived: value["time"].get("archived").and_then(Value::as_f64),
            revert: value.get("revert").cloned(),
            fork: value.get("fork").cloned(),
        })
    }

    /// The wire `SessionInfo`. Required fields are always present so the client always decodes it.
    pub fn to_value(&self) -> Value {
        let mut object = Map::new();
        object.insert("id".into(), json!(self.id));
        object.insert("projectID".into(), json!(project_id(&self.directory)));
        object.insert("cost".into(), json!(0.0));
        object.insert(
            "tokens".into(),
            json!({"input": 0.0, "output": 0.0, "reasoning": 0.0, "cache": {"read": 0.0, "write": 0.0}}),
        );
        let mut time = Map::new();
        time.insert("created".into(), json!(self.created));
        time.insert("updated".into(), json!(self.updated));
        if let Some(busy) = self.busy {
            time.insert("busy".into(), json!(busy));
        }
        if let Some(idle) = self.idle {
            time.insert("idle".into(), json!(idle));
        }
        if let Some(archived) = self.archived {
            time.insert("archived".into(), json!(archived));
        }
        object.insert("time".into(), Value::Object(time));
        object.insert("location".into(), json!({"directory": self.directory}));
        if let Some(outcome) = &self.outcome {
            object.insert("outcome".into(), json!(outcome));
        }
        if let Some(parent) = &self.parent_id {
            object.insert("parentID".into(), json!(parent));
        }
        if let Some(title) = &self.title {
            object.insert("title".into(), json!(title));
        }
        if let Some(agent) = &self.agent {
            object.insert("agent".into(), json!(agent));
        }
        if let Some(model) = &self.model {
            object.insert("model".into(), model.clone());
        }
        if let Some(revert) = &self.revert {
            object.insert("revert".into(), revert.clone());
        }
        if let Some(fork) = &self.fork {
            object.insert("fork".into(), fork.clone());
        }
        Value::Object(object)
    }
}
