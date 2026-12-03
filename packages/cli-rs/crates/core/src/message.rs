//! Transcript messages in the wire shape (`Session.Message.Info`): a user turn, and the assistant turn that answers
//! it — text, reasoning, and the tools it called.
//!
//! Tool parts carry their whole state (`running`, `completed`, `error`) so a transcript reloaded from disk renders the
//! same as one watched live.

use serde_json::{json, Value};

use crate::session::{id, now};

#[derive(Clone, Debug, PartialEq)]
pub struct ToolPart {
    pub id: String,
    pub name: String,
    pub input: Value,
    pub output: Option<String>,
    pub error: Option<String>,
    pub created: f64,
    pub completed: Option<f64>,
}

impl ToolPart {
    pub fn running(id: String, name: String, input: Value) -> Self {
        Self { id, name, input, output: None, error: None, created: now(), completed: None }
    }

    fn to_value(&self) -> Value {
        let mut time = json!({ "created": self.created });
        if let Some(completed) = self.completed {
            time["completed"] = json!(completed);
        }
        let state = match (&self.output, &self.error) {
            (_, Some(error)) => json!({
                "status": "error",
                "input": self.input,
                "error": { "type": "error", "message": error },
            }),
            (Some(output), None) => json!({
                "status": "completed",
                "input": self.input,
                "content": [{ "type": "text", "text": output }],
            }),
            (None, None) => json!({
                "status": "running",
                "input": self.input,
                "metadata": {},
            }),
        };
        json!({
            "type": "tool",
            "id": self.id,
            "name": self.name,
            "state": state,
            "time": time,
        })
    }
}

#[derive(Clone, Debug)]
pub enum Message {
    User { id: String, created: f64, text: String },
    Assistant {
        id: String,
        created: f64,
        completed: Option<f64>,
        agent: String,
        model: Value,
        parts: Vec<Part>,
        /// Input and output tokens the provider reported across the turn's rounds.
        usage: Option<(i64, i64)>,
    },
    /// A synthetic user turn (`SessionMessageSynthetic`): server-injected text the model answers like a prompt.
    Synthetic {
        id: String,
        created: f64,
        text: String,
        description: Option<String>,
        metadata: Option<Value>,
    },
    /// A compaction (`SessionMessageCompaction`): the summary that replaces the earlier transcript.
    Compaction {
        id: String,
        created: f64,
        completed: Option<f64>,
        reason: String,
        status: String,
        summary: String,
        error: Option<String>,
    },
    /// A shell a turn ran (`SessionMessageShell`): its own transcript row, replayed on reload like a tool part.
    Shell {
        id: String,
        created: f64,
        completed: Option<f64>,
        shell: String,
        command: String,
        status: String,
        exit: Option<f64>,
        output: Option<Value>,
    },
    /// The end of an execution (`SessionMessageIdle`): its outcome, after the assistant's last part.
    Idle { id: String, created: f64, completed: Option<f64>, outcome: String },
}

#[derive(Clone, Debug)]
pub enum Part {
    Text(String),
    Tool(ToolPart),
}

impl Message {
    pub fn user(text: impl Into<String>) -> Self {
        Self::User { id: id("msg"), created: now(), text: text.into() }
    }

    pub fn assistant(model: Value) -> Self {
        Self::Assistant {
            id: id("msg"),
            created: now(),
            completed: None,
            agent: "build".to_string(),
            model,
            // The client appends a streaming delta to an existing text part; a message with no part would swallow
            // every delta of its turn.
            parts: vec![Part::Text(String::new())],
            usage: None,
        }
    }

    /// A `session.shell.started` row: the command as it starts, with no output yet.
    pub fn shell(id: String, info: &Value) -> Self {
        Self::Shell {
            id,
            created: info["time"]["started"].as_f64().unwrap_or_else(now),
            completed: None,
            shell: info["id"].as_str().unwrap_or_default().to_string(),
            command: info["command"].as_str().unwrap_or_default().to_string(),
            status: info["status"].as_str().unwrap_or("running").to_string(),
            exit: info["exit"].as_f64(),
            output: None,
        }
    }

    /// A running compaction row; `finish_compaction` gives it its summary.
    pub fn compaction(id: String, reason: &str) -> Self {
        Self::Compaction {
            id,
            created: now(),
            completed: None,
            reason: reason.to_string(),
            status: "running".to_string(),
            summary: String::new(),
            error: None,
        }
    }

    /// A synthetic turn: a user-role message the client shows as `synthetic`.
    pub fn synthetic(id: String, text: String, description: Option<String>, metadata: Option<Value>) -> Self {
        Self::Synthetic { id, created: now(), text, description, metadata }
    }

    /// The end of an execution, recorded in the transcript with its outcome.
    pub fn idle(outcome: &str) -> Self {
        let at = now();
        Self::Idle { id: id("msg"), created: at, completed: Some(at), outcome: outcome.to_string() }
    }

    pub fn id(&self) -> &str {
        match self {
            Self::User { id, .. }
            | Self::Assistant { id, .. }
            | Self::Synthetic { id, .. }
            | Self::Shell { id, .. }
            | Self::Compaction { id, .. }
            | Self::Idle { id, .. } => id,
        }
    }

    pub fn parts_mut(&mut self) -> Option<&mut Vec<Part>> {
        match self {
            Self::Assistant { parts, .. } => Some(parts),
            Self::User { .. }
            | Self::Synthetic { .. }
            | Self::Shell { .. }
            | Self::Compaction { .. }
            | Self::Idle { .. } => None,
        }
    }

    /// The parts as one string: what the provider sees when this message is replayed.
    pub fn text(&self) -> String {
        match self {
            Self::User { text, .. } => text.clone(),
            Self::Assistant { parts, .. } => parts
                .iter()
                .filter_map(|part| match part {
                    Part::Text(text) => Some(text.as_str()),
                    Part::Tool(_) => None,
                })
                .collect::<Vec<_>>()
                .join(""),
            Self::Shell { output, .. } => {
                output.as_ref().and_then(|output| output["output"].as_str()).unwrap_or_default().to_string()
            }
            Self::Compaction { summary, .. } => summary.clone(),
            Self::Synthetic { text, .. } => text.clone(),
            Self::Idle { .. } => String::new(),
        }
    }

    pub fn role(&self) -> &'static str {
        match self {
            Self::User { .. } => "user",
            Self::Assistant { .. } => "assistant",
            Self::Shell { .. } => "shell",
            Self::Compaction { .. } => "compaction",
            Self::Idle { .. } => "idle",
            // Synthetic text is what the model answers, so it enters the request as a user turn.
            Self::Synthetic { .. } => "user",
        }
    }

    /// `SessionMessageUser` / `SessionMessageAssistant`.
    pub fn to_value(&self) -> Value {
        match self {
            Self::User { id, created, text } => {
                json!({ "id": id, "time": { "created": created }, "type": "user", "text": text })
            }
            Self::Synthetic { id, created, text, description, metadata } => {
                let mut value = json!({
                    "id": id,
                    "time": { "created": created },
                    "type": "synthetic",
                    "text": text,
                });
                if let Some(description) = description {
                    value["description"] = json!(description);
                }
                if let Some(metadata) = metadata {
                    value["metadata"] = metadata.clone();
                }
                value
            }
            Self::Compaction { id, created, completed: _, reason, status, summary, error } => {
                let mut value = json!({
                    "id": id,
                    "time": { "created": created },
                    "type": "compaction",
                    "cost": 0.0,
                    "tokens": {
                        "input": 0,
                        "output": 0,
                        "reasoning": 0,
                        "cache": { "read": 0, "write": 0 },
                    },
                    "status": status,
                    "reason": reason,
                    "summary": summary,
                });
                if let Some(error) = error {
                    value["error"] = json!({ "type": "unknown", "message": error });
                }
                value
            }
            Self::Shell { id, created, completed, shell, command, status, exit, output } => {
                let mut time = json!({ "created": created });
                if let Some(completed) = completed {
                    time["completed"] = json!(completed);
                }
                let mut value = json!({
                    "id": id,
                    "time": time,
                    "type": "shell",
                    "shellID": shell,
                    "command": command,
                    "status": status,
                });
                if let Some(exit) = exit {
                    value["exit"] = json!(exit);
                }
                if let Some(output) = output {
                    value["output"] = output.clone();
                }
                value
            }
            Self::Idle { id, created, completed: _, outcome } => {
                json!({ "id": id, "time": { "created": created }, "type": "idle", "outcome": outcome })
            }
            Self::Assistant { id, created, completed, agent, model, parts, usage } => {
                let mut time = json!({ "created": created });
                if let Some(completed) = completed {
                    time["completed"] = json!(completed);
                }
                let content: Vec<Value> = parts
                    .iter()
                    .map(|part| match part {
                        Part::Text(text) => json!({ "type": "text", "text": text }),
                        Part::Tool(tool) => tool.to_value(),
                    })
                    .collect();
                let (input, output) = usage.unwrap_or((0, 0));
                json!({
                    "id": id,
                    "time": time,
                    "type": "assistant",
                    "agent": agent,
                    "model": model,
                    "cost": 0.0,
                    "tokens": {
                        "input": input,
                        "output": output,
                        "reasoning": 0,
                        "cache": { "read": 0, "write": 0 },
                    },
                    "content": content,
                })
            }
        }
    }

    /// Rebuilds a message from its stored JSON; `None` for a kind this server does not write.
    pub fn from_value(value: &Value) -> Option<Self> {
        let id = value.get("id")?.as_str()?.to_string();
        let created = value.get("time")?.get("created")?.as_f64().unwrap_or_default();
        match value.get("type")?.as_str()? {
            "user" => Some(Self::User { id, created, text: value.get("text")?.as_str()?.to_string() }),
            "assistant" => {
                let parts = value
                    .get("content")
                    .and_then(Value::as_array)
                    .map(|content| content.iter().filter_map(Part::from_value).collect())
                    .unwrap_or_default();
                Some(Self::Assistant {
                    id,
                    created,
                    completed: value["time"].get("completed").and_then(Value::as_f64),
                    agent: value.get("agent").and_then(Value::as_str).unwrap_or("build").to_string(),
                    model: value.get("model").cloned().unwrap_or(Value::Null),
                    parts,
                    usage: value
                        .get("tokens")
                        .and_then(|tokens| {
                            Some((tokens.get("input")?.as_i64()?, tokens.get("output")?.as_i64()?))
                        }),
                })
            }
            "synthetic" => Some(Self::Synthetic {
                id,
                created,
                text: value.get("text")?.as_str()?.to_string(),
                description: value.get("description").and_then(Value::as_str).map(str::to_string),
                metadata: value.get("metadata").cloned(),
            }),
            "compaction" => Some(Self::Compaction {
                id,
                created,
                completed: value["time"].get("completed").and_then(Value::as_f64),
                reason: value.get("reason")?.as_str()?.to_string(),
                status: value.get("status")?.as_str()?.to_string(),
                summary: value.get("summary")?.as_str()?.to_string(),
                error: value["error"]["message"].as_str().map(str::to_string),
            }),
            "shell" => Some(Self::Shell {
                id,
                created,
                completed: value["time"].get("completed").and_then(Value::as_f64),
                shell: value.get("shellID")?.as_str()?.to_string(),
                command: value.get("command")?.as_str()?.to_string(),
                status: value.get("status")?.as_str()?.to_string(),
                exit: value.get("exit").and_then(Value::as_f64),
                output: value.get("output").cloned(),
            }),
            "idle" => Some(Self::Idle {
                id,
                created,
                completed: value["time"].get("completed").and_then(Value::as_f64),
                outcome: value.get("outcome")?.as_str()?.to_string(),
            }),
            _ => None,
        }
    }
}

impl Part {
    fn from_value(value: &Value) -> Option<Self> {
        match value.get("type")?.as_str()? {
            "text" => Some(Self::Text(value.get("text")?.as_str()?.to_string())),
            "tool" => {
                let state = value.get("state")?;
                let output = state["content"]
                    .as_array()
                    .and_then(|content| content.first())
                    .and_then(|item| item.get("text"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                Some(Self::Tool(ToolPart {
                    id: value.get("id")?.as_str()?.to_string(),
                    name: value.get("name")?.as_str()?.to_string(),
                    input: state.get("input").cloned().unwrap_or(Value::Null),
                    output,
                    error: state["error"]["message"].as_str().map(str::to_string),
                    created: value["time"]["created"].as_f64().unwrap_or_default(),
                    completed: value["time"].get("completed").and_then(Value::as_f64),
                }))
            }
            _ => None,
        }
    }
}
