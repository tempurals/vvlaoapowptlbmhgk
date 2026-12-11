//! The provider conversation and the SSE reply it streams back.
//!
//! Three wire shapes answer the same [`stream`] call: OpenAI-compatible `chat/completions` (what every
//! `@opencode/ai/providers/openai-compatible` provider speaks, Flama included), Anthropic's `messages`, and Gemini's
//! `streamGenerateContent`. [`kind`] picks the shape from the provider's package, name, or endpoint, so a config
//! entry is enough to route a turn.
//!
//! Messages are raw JSON: the shapes that carry tool calls belong to the endpoint, not to the transcript, and keeping
//! them here means one place translates between the two.
//!
//! Requests carry a browser `user-agent`: `ai.tryflama.com` answers the default client signature with Cloudflare's
//! error 1010, so a request without one never reaches the API.

use serde_json::{Value, json};

use crate::config::{Model, Provider};
use crate::tool::Call;

/// The client's default instruction, matching the TypeScript `build` agent's opening line.
pub const SYSTEM: &str = "You are opencode, an AI coding agent. Answer in the language the user writes in, concisely.";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("provider has no api key")]
    MissingKey,
    #[error("request failed: {0}")]
    Transport(String),
    #[error("provider answered {status}: {body}")]
    Status { status: u16, body: String },
}

/// Which wire shape a provider speaks. Azure speaks the OpenAI shapes with a different auth header and URL, and
/// Anthropic Messages on Azure Foundry takes the resource key as `x-api-key`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    OpenAi,
    Anthropic,
    Gemini,
    Responses,
    /// Azure's chat-completions deployment: `api-key` auth and a resource-derived URL.
    Azure,
    /// Azure's Responses deployment.
    AzureResponses,
    /// Anthropic Messages on Azure Foundry: `x-api-key` auth and the `services.ai.azure.com` host.
    AzureAnthropic,
    /// Google Vertex: the Gemini shape on a project/location host, with OAuth or an Express-mode key.
    Vertex,
    /// Amazon Bedrock's Converse protocol: its own body and a binary event stream.
    BedrockConverse,
}

/// Routes by package, name, or endpoint, in that order of confidence.
pub fn kind(provider: &Provider) -> Kind {
    kind_of(&provider.package, provider)
}

/// Routes a model whose own package may override the provider's.
pub fn kind_for(provider: &Provider, model: &Model) -> Kind {
    if model.package == "@opencode/ai/providers/cloudflare-ai-gateway" {
        return if model.id.starts_with("openai/") {
            Kind::Responses
        } else if model.id.starts_with("anthropic/") {
            Kind::Anthropic
        } else {
            Kind::OpenAi
        };
    }
    kind_of(&model.package, provider)
}

fn kind_of(package: &str, provider: &Provider) -> Kind {
    let haystack = format!("{package} {} {}", provider.name, provider.base_url).to_lowercase();
    if crate::vertex::is_vertex(provider) {
        return Kind::Vertex;
    }
    if crate::transport::is_bedrock(provider) {
        return Kind::BedrockConverse;
    }
    if crate::transport::is_azure(provider) {
        let anthropic = if package.starts_with("@opencode/ai/providers/") {
            package.contains("anthropic") || package.ends_with("/messages")
        } else {
            haystack.contains("anthropic") || haystack.contains("claude")
        };
        return if anthropic {
            Kind::AzureAnthropic
        } else if package.trim_end_matches('/').ends_with("/responses") {
            Kind::AzureResponses
        } else {
            Kind::Azure
        };
    }
    if haystack.contains("anthropic") || haystack.contains("claude") {
        return Kind::Anthropic;
    }
    if haystack.contains("google") || haystack.contains("gemini") || haystack.contains("generativelanguage") {
        return Kind::Gemini;
    }
    let package = package.trim_end_matches('/');
    let root = package.strip_suffix("/responses").unwrap_or(package);
    let name = root.rsplit('/').next().unwrap_or(root);
    if package.ends_with("/responses")
        || package == "@ai-sdk/openai"
        || (root.starts_with("@opencode/ai/providers/") && matches!(name, "openai" | "xai" | "meta"))
    {
        return Kind::Responses;
    }
    Kind::OpenAi
}

/// One event decoded from a reply.
#[derive(Clone, Debug, PartialEq)]
pub enum Chunk {
    Text(String),
    /// The model's reasoning, which some endpoints stream before the answer.
    Reasoning(String),
    /// A streamed tool call fragment, keyed by its index in the reply.
    ToolCall {
        index: usize,
        id: Option<String>,
        name: Option<String>,
        arguments: String,
    },
    /// A complete tool call part (used by protocols like Gemini that emit whole calls per part).
    CompleteToolCall {
        id: Option<String>,
        name: String,
        arguments: String,
        thought_signature: Option<String>,
    },
    Usage {
        input: i64,
        output: i64,
    },
    Done,
}

/// What a streamed turn produced.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Streamed {
    pub text: String,
    pub reasoning: String,
    pub input: i64,
    pub output: i64,
    pub interrupted: bool,
    pub tool_calls: Vec<Call>,
    /// Preserved per-call Gemini `thoughtSignature` tokens so multi-round thinking + tool loops round-trip cleanly.
    pub thought_signatures: std::collections::HashMap<String, String>,
}

/// Buffers bytes into complete lines. Chunks arrive on arbitrary boundaries — including inside a UTF-8 character — so
/// only whole lines are decoded.
#[derive(Default)]
pub struct Lines {
    pending: Vec<u8>,
}

impl Lines {
    /// Scans all complete lines in one forward pass and drains the consumed prefix once.
    fn take(&mut self, bytes: &[u8]) -> Vec<String> {
        self.pending.extend_from_slice(bytes);
        let mut out = Vec::new();
        let mut start = 0usize;
        for (index, byte) in self.pending.iter().enumerate() {
            if *byte == b'\n' {
                let slice = &self.pending[start..index];
                let trimmed = String::from_utf8_lossy(slice).trim().to_string();
                out.push(trimmed);
                start = index + 1;
            }
        }
        if start > 0 {
            self.pending.drain(..start);
        }
        out
    }
}

fn payload(line: &str) -> Option<&str> {
    line.strip_prefix("data:").map(str::trim)
}

/// OpenAI-compatible `data: {...}` per chunk, `data: [DONE]` at the end, `: apix {...}` for usage.
pub fn openai_chunks(line: &str, out: &mut Vec<Chunk>) {
    if let Some(usage) = line.strip_prefix(": apix ") {
        let Ok(value) = serde_json::from_str::<Value>(usage) else { return };
        let usage = &value["usage"];
        out.push(Chunk::Usage {
            input: usage["input"].as_i64().unwrap_or_default(),
            output: usage["output"].as_i64().unwrap_or_default(),
        });
        return;
    }
    let Some(data) = payload(line) else { return };
    if data == "[DONE]" {
        out.push(Chunk::Done);
        return;
    }
    let Ok(value) = serde_json::from_str::<Value>(data) else { return };
    if let Some(usage) = value.get("usage").filter(|usage| usage.is_object()) {
        let input = usage["prompt_tokens"].as_i64().unwrap_or_default();
        let output = usage["completion_tokens"].as_i64().unwrap_or_default();
        if input > 0 || output > 0 {
            out.push(Chunk::Usage { input, output });
        }
    }
    let Some(delta) = value["choices"].get(0).and_then(|choice| choice.get("delta")) else { return };
    if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            out.push(Chunk::ToolCall {
                index: call.get("index").and_then(Value::as_u64).unwrap_or_default() as usize,
                id: call.get("id").and_then(Value::as_str).map(str::to_string),
                name: call["function"].get("name").and_then(Value::as_str).map(str::to_string),
                arguments: call["function"].get("arguments").and_then(Value::as_str).unwrap_or_default().to_string(),
            });
        }
    }
    if let Some(reasoning) = delta
        .get("reasoning_content")
        .or_else(|| delta.get("reasoning"))
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        out.push(Chunk::Reasoning(reasoning.to_string()));
    }
    if let Some(text) = delta.get("content").and_then(Value::as_str).filter(|text| !text.is_empty()) {
        out.push(Chunk::Text(text.to_string()));
    }
}

pub fn openai_chunk(line: &str) -> Option<Chunk> {
    let mut chunks = Vec::new();
    openai_chunks(line, &mut chunks);
    chunks.into_iter().next()
}

/// Anthropic SSE events: `message_start` input tokens, `content_block_start`, `text_delta`, `thinking_delta`,
/// `input_json_delta`, `message_delta`, `message_stop`.
pub fn anthropic_chunks(line: &str, out: &mut Vec<Chunk>) {
    let Some(data) = payload(line) else { return };
    let Ok(value) = serde_json::from_str::<Value>(data) else { return };
    match value["type"].as_str().unwrap_or_default() {
        "message_start" => {
            let input = value["message"]["usage"]["input_tokens"].as_i64().unwrap_or_default();
            if input > 0 {
                out.push(Chunk::Usage { input, output: 0 });
            }
        }
        "content_block_start" => {
            let block = &value["content_block"];
            if block["type"] == "tool_use" {
                out.push(Chunk::ToolCall {
                    index: value["index"].as_u64().unwrap_or_default() as usize,
                    id: block["id"].as_str().map(str::to_string),
                    name: block["name"].as_str().map(str::to_string),
                    arguments: String::new(),
                });
            }
        }
        "content_block_delta" => match value["delta"]["type"].as_str().unwrap_or_default() {
            "text_delta" => {
                if let Some(text) = value["delta"]["text"].as_str().filter(|text| !text.is_empty()) {
                    out.push(Chunk::Text(text.to_string()));
                }
            }
            "thinking_delta" => {
                if let Some(text) = value["delta"]["thinking"].as_str().filter(|text| !text.is_empty()) {
                    out.push(Chunk::Reasoning(text.to_string()));
                }
            }
            "input_json_delta" => out.push(Chunk::ToolCall {
                index: value["index"].as_u64().unwrap_or_default() as usize,
                id: None,
                name: None,
                arguments: value["delta"]["partial_json"].as_str().unwrap_or_default().to_string(),
            }),
            _ => {}
        },
        "message_delta" => out.push(Chunk::Usage {
            input: value["usage"]["input_tokens"].as_i64().unwrap_or_default(),
            output: value["usage"]["output_tokens"].as_i64().unwrap_or_default(),
        }),
        "message_stop" => out.push(Chunk::Done),
        _ => {}
    }
}

pub fn anthropic_chunk(line: &str) -> Option<Chunk> {
    let mut chunks = Vec::new();
    anthropic_chunks(line, &mut chunks);
    chunks.into_iter().next()
}

/// Gemini `streamGenerateContent`: emits every `text`, `thought`, and `functionCall` part plus `usageMetadata` and
/// `finishReason` from one SSE event without early-returning.
pub fn gemini_chunks(line: &str, out: &mut Vec<Chunk>) {
    let Some(data) = payload(line) else { return };
    let Ok(value) = serde_json::from_str::<Value>(data) else { return };
    if let Some(usage) = value.get("usageMetadata") {
        let input = usage["promptTokenCount"].as_i64().unwrap_or_default();
        let output = usage["candidatesTokenCount"].as_i64().unwrap_or_default();
        if input > 0 || output > 0 {
            out.push(Chunk::Usage { input, output });
        }
    }
    let Some(candidate) = value["candidates"].get(0) else { return };
    for part in candidate["content"]["parts"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
        if let Some(call) = part.get("functionCall") {
            let Some(name) = call.get("name").and_then(Value::as_str).filter(|name| !name.is_empty()) else {
                continue;
            };
            let id = call.get("id").and_then(Value::as_str).map(str::to_string);
            let arguments = call.get("args").map(|args| args.to_string()).unwrap_or_else(|| "{}".to_string());
            let thought_signature = part
                .get("thoughtSignature")
                .or_else(|| part.get("thought_signature"))
                .and_then(Value::as_str)
                .map(str::to_string);
            out.push(Chunk::CompleteToolCall { id, name: name.to_string(), arguments, thought_signature });
            continue;
        }
        if let Some(text) = part.get("text").and_then(Value::as_str).filter(|text| !text.is_empty()) {
            if part.get("thought").and_then(Value::as_bool) == Some(true) {
                out.push(Chunk::Reasoning(text.to_string()));
            } else {
                out.push(Chunk::Text(text.to_string()));
            }
        }
    }
    if candidate["finishReason"].as_str().is_some() {
        out.push(Chunk::Done);
    }
}

pub fn gemini_chunk(line: &str) -> Option<Chunk> {
    let mut chunks = Vec::new();
    gemini_chunks(line, &mut chunks);
    chunks.into_iter().next()
}

/// The transcript as OpenAI Responses input items.
fn responses_input(messages: &[Value]) -> Vec<Value> {
    let mut input = Vec::new();
    for message in messages {
        match message["role"].as_str().unwrap_or_default() {
            "system" | "developer" => {
                let text = message["content"].as_str().unwrap_or_default();
                if !text.is_empty() {
                    input.push(json!({ "type": "message", "role": "developer", "content": text }));
                }
            }
            "user" => {
                let text = message["content"].as_str().unwrap_or_default();
                input.push(json!({
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": text }],
                }));
            }
            "assistant" => {
                if let Some(text) = message["content"].as_str().filter(|text| !text.is_empty()) {
                    input.push(json!({
                        "type": "message",
                        "role": "assistant",
                        "status": "completed",
                        "content": [{ "type": "output_text", "text": text }],
                    }));
                }
                for call in message.get("tool_calls").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]) {
                    input.push(json!({
                        "type": "function_call",
                        "call_id": call["id"].as_str().unwrap_or_default(),
                        "name": call["function"]["name"].as_str().unwrap_or_default(),
                        "arguments": call["function"]["arguments"].as_str().unwrap_or("{}"),
                    }));
                }
            }
            "tool" => {
                input.push(json!({
                    "type": "function_call_output",
                    "call_id": message["tool_call_id"].as_str().unwrap_or_default(),
                    "output": message["content"].as_str().unwrap_or_default(),
                }));
            }
            _ => {}
        }
    }
    input
}

/// Chat Completions tool declarations in the Responses shape.
fn responses_tools(tools: &Value) -> Value {
    let converted = tools
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| {
                    let function = tool.get("function")?;
                    Some(json!({
                        "type": "function",
                        "name": function["name"].as_str().unwrap_or_default(),
                        "description": function["description"].as_str().unwrap_or_default(),
                        "parameters": function.get("parameters").cloned().unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
                    }))
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    Value::Array(converted)
}

/// Bedrock's frames are binary, so its stream is decoded by [`bedrock_chunks`] instead of a line parser.
fn no_chunks(_: &str, _: &mut Vec<Chunk>) {}

/// Maps one Converse event onto the chunks the turn collects: text and reasoning deltas, tool calls, usage and the
/// end of the message. An exception frame fails the turn with its type and message.
fn bedrock_chunks(event: &crate::bedrock::Event, out: &mut Vec<Chunk>) -> Result<(), Error> {
    if let Some(exception) = &event.exception {
        let message = event.payload["message"]
            .as_str()
            .or_else(|| event.payload["originalMessage"].as_str())
            .unwrap_or("Bedrock reported an error");
        return Err(Error::Transport(format!("{exception}: {message}")));
    }
    match event.kind.as_str() {
        "contentBlockStart" => {
            let start = &event.payload;
            if let Some(tool) = start["start"]["toolUse"].as_object() {
                out.push(Chunk::ToolCall {
                    index: start["contentBlockIndex"].as_u64().unwrap_or_default() as usize,
                    id: tool.get("toolUseId").and_then(Value::as_str).map(str::to_string),
                    name: tool.get("name").and_then(Value::as_str).map(str::to_string),
                    arguments: String::new(),
                });
            }
        }
        "contentBlockDelta" => {
            let delta = &event.payload["delta"];
            let index = event.payload["contentBlockIndex"].as_u64().unwrap_or_default() as usize;
            if let Some(text) = delta["text"].as_str().filter(|text| !text.is_empty()) {
                out.push(Chunk::Text(text.to_string()));
            } else if let Some(input) = delta["toolUse"]["input"].as_str().filter(|input| !input.is_empty()) {
                out.push(Chunk::ToolCall { index, id: None, name: None, arguments: input.to_string() });
            } else if let Some(reasoning) = delta["reasoningContent"]["text"].as_str().filter(|text| !text.is_empty()) {
                out.push(Chunk::Reasoning(reasoning.to_string()));
            }
        }
        "metadata" => {
            let usage = &event.payload["usage"];
            if usage.is_object() {
                out.push(Chunk::Usage {
                    input: ["inputTokens", "cacheReadInputTokens", "cacheWriteInputTokens"]
                        .iter()
                        .filter_map(|key| usage[key].as_i64())
                        .fold(0i64, i64::saturating_add),
                    output: usage["outputTokens"].as_i64().unwrap_or_default(),
                });
            }
        }
        "messageStop" => {
            let reason = event.payload["stopReason"].as_str().unwrap_or_default();
            if matches!(reason, "malformed_model_output" | "malformed_tool_use") {
                return Err(Error::Transport(format!("Bedrock Converse stopped with {reason}")));
            }
        }
        _ => {}
    }
    Ok(())
}

/// OpenAI Responses stream events, which carry text, reasoning summaries, function-call argument deltas and usage.
fn responses_chunks(line: &str, out: &mut Vec<Chunk>) {
    let Some(data) = line.strip_prefix("data:") else { return };
    let data = data.trim();
    if data == "[DONE]" {
        out.push(Chunk::Done);
        return;
    }
    let Ok(value) = serde_json::from_str::<Value>(data) else { return };
    match value["type"].as_str().unwrap_or_default() {
        "response.output_text.delta" => {
            if let Some(delta) = value["delta"].as_str().filter(|delta| !delta.is_empty()) {
                out.push(Chunk::Text(delta.to_string()));
            }
        }
        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" | "response.reasoning.delta" => {
            if let Some(delta) = value["delta"].as_str().filter(|delta| !delta.is_empty()) {
                out.push(Chunk::Reasoning(delta.to_string()));
            }
        }
        "response.output_item.added" => {
            let item = &value["item"];
            if item["type"] == "function_call" {
                out.push(Chunk::ToolCall {
                    index: value["output_index"].as_u64().unwrap_or_default() as usize,
                    id: item["call_id"].as_str().map(str::to_string),
                    name: item["name"].as_str().map(str::to_string),
                    arguments: String::new(),
                });
            }
        }
        "response.function_call_arguments.delta" => {
            if let Some(delta) = value["delta"].as_str().filter(|delta| !delta.is_empty()) {
                out.push(Chunk::ToolCall {
                    index: value["output_index"].as_u64().unwrap_or_default() as usize,
                    id: None,
                    name: None,
                    arguments: delta.to_string(),
                });
            }
        }
        "response.completed" | "response.incomplete" => {
            let usage = &value["response"]["usage"];
            if let (Some(input), Some(output)) = (usage["input_tokens"].as_i64(), usage["output_tokens"].as_i64()) {
                out.push(Chunk::Usage { input, output });
            }
            out.push(Chunk::Done);
        }
        "response.failed" | "error" => out.push(Chunk::Done),
        _ => {}
    }
}

/// Reads the socket and the cancel flag together, so an interrupt lands between chunks.
struct Reader {
    stream: std::pin::Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
    cancel: tokio::sync::watch::Receiver<bool>,
    interrupted: bool,
    /// The longest gap allowed between chunks; a stalled stream fails the turn instead of hanging it.
    chunk: Option<u64>,
}

impl Reader {
    /// `None` at the end of the reply or once the turn is interrupted.
    async fn next(&mut self) -> Option<Result<Vec<u8>, Error>> {
        use futures_util::StreamExt;
        loop {
            let watching_cancel = self.cancel.has_changed().is_ok();
            if *self.cancel.borrow() {
                self.interrupted = true;
                return None;
            }
            let next = tokio::select! {
                next = async {
                    match self.chunk {
                        Some(millis) => tokio::time::timeout(
                            std::time::Duration::from_millis(millis), self.stream.next(),
                        ).await.map_err(|_| Error::Transport("stream chunk timed out".into())),
                        None => Ok(self.stream.next().await),
                    }
                } => next,
                _ = self.cancel.changed(), if watching_cancel => continue,
            };
            match next {
                Ok(Some(Ok(bytes))) => return Some(Ok(bytes.to_vec())),
                Ok(Some(Err(error))) => return Some(Err(Error::Transport(error.to_string()))),
                Ok(None) => return None,
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

/// One tool call as the stream assembles it: `(id, name, arguments, thought signature)`.
type PartialToolCall = (Option<String>, Option<String>, String, Option<String>);

/// Collects chunks into the turn's result.
struct Turn {
    result: Streamed,
    partial: Vec<PartialToolCall>,
}

impl Turn {
    fn new() -> Self {
        Self { result: Streamed::default(), partial: Vec::new() }
    }

    fn feed(&mut self, chunk: Chunk, on_delta: &mut impl FnMut(&Chunk)) {
        match chunk {
            Chunk::Text(text) => {
                self.result.text.push_str(&text);
                on_delta(&Chunk::Text(text));
            }
            Chunk::Reasoning(reasoning) => {
                self.result.reasoning.push_str(&reasoning);
                on_delta(&Chunk::Reasoning(reasoning));
            }
            Chunk::ToolCall { index, id, name, arguments } => {
                while self.partial.len() <= index {
                    self.partial.push((None, None, String::new(), None));
                }
                let slot = &mut self.partial[index];
                if let Some(id) = id {
                    slot.0 = Some(id);
                }
                if let Some(name) = name {
                    slot.1 = Some(name);
                }
                slot.2.push_str(&arguments);
            }
            Chunk::CompleteToolCall { id, name, arguments, thought_signature } => {
                self.partial.push((id, Some(name), arguments, thought_signature));
            }
            Chunk::Usage { input, output } => {
                if input > 0 {
                    self.result.input = input;
                }
                if output > 0 {
                    self.result.output = output;
                }
            }
            Chunk::Done => {}
        }
    }

    fn finish(mut self, interrupted: bool) -> Streamed {
        self.result.interrupted = interrupted;
        for (index, (id, name, arguments, thought_signature)) in self.partial.into_iter().enumerate() {
            let Some(name) = name else { continue };
            let call_id = id.unwrap_or_else(|| format!("call_{index}"));
            if let Some(sig) = thought_signature {
                self.result.thought_signatures.insert(call_id.clone(), sig);
            }
            self.result.tool_calls.push(Call {
                id: call_id,
                name,
                arguments: serde_json::from_str(&arguments).unwrap_or(Value::Null),
            });
        }
        if self.result.output == 0 {
            self.result.output = self.result.text.split_whitespace().count() as i64;
        }
        self.result
    }
}

/// OpenAI tool definitions → Anthropic `{name, description, input_schema}`.
fn anthropic_tools(tools: &Value) -> Option<Value> {
    let list = tools.as_array()?;
    let mapped: Vec<Value> = list
        .iter()
        .filter_map(|tool| {
            let function = tool.get("function")?;
            Some(json!({
                "name": function.get("name")?.as_str()?,
                "description": function.get("description").and_then(Value::as_str).unwrap_or_default(),
                "input_schema": function
                    .get("parameters")
                    .cloned()
                    .unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
            }))
        })
        .collect();
    (!mapped.is_empty()).then_some(Value::Array(mapped))
}

fn clean_gemini_schema(value: Value) -> Value {
    match value {
        Value::Object(mut map) => {
            map.remove("$schema");
            map.remove("additionalProperties");
            let cleaned: serde_json::Map<String, Value> =
                map.into_iter().map(|(k, v)| (k, clean_gemini_schema(v))).collect();
            Value::Object(cleaned)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(clean_gemini_schema).collect()),
        other => other,
    }
}

/// OpenAI tool definitions → Gemini `functionDeclarations`.
fn gemini_tools(tools: &Value) -> Option<Value> {
    let list = tools.as_array()?;
    let declarations: Vec<Value> = list
        .iter()
        .filter_map(|tool| {
            let function = tool.get("function")?;
            let parameters = clean_gemini_schema(
                function.get("parameters").cloned().unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
            );
            Some(json!({
                "name": function.get("name")?.as_str()?,
                "description": function.get("description").and_then(Value::as_str).unwrap_or_default(),
                "parameters": parameters,
            }))
        })
        .collect();
    (!declarations.is_empty()).then(|| json!([{ "functionDeclarations": declarations }]))
}

/// The id → tool name mapping of a transcript, which Gemini needs to name a `functionResponse`.
fn tool_names(messages: &[Value]) -> std::collections::HashMap<String, String> {
    let mut names = std::collections::HashMap::new();
    for message in messages {
        let calls = message.get("tool_calls").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
        for call in calls {
            let id = call["id"].as_str().unwrap_or_default().to_string();
            let name = call["function"]["name"].as_str().unwrap_or_default().to_string();
            names.insert(id, name);
        }
    }
    names
}

/// The transcript in Anthropic's shape: `system` text blocks, and `messages` whose assistant turns carry `tool_use`
/// blocks and whose tool results are `tool_result` blocks merged into one user turn.
fn anthropic_messages(messages: &[Value]) -> (Option<Value>, Vec<Value>) {
    let mut system = messages
        .iter()
        .filter(|message| message["role"] == "system")
        .filter_map(|message| message["content"].as_str())
        .collect::<Vec<_>>();
    if system.is_empty() {
        system.push(SYSTEM);
    }
    let system = system
        .into_iter()
        .filter(|text| !text.is_empty())
        .map(|text| json!({ "type": "text", "text": text }))
        .collect::<Vec<_>>();

    let mut out: Vec<Value> = Vec::new();
    for message in messages {
        match message["role"].as_str().unwrap_or_default() {
            "user" => {
                let text = message["content"].as_str().unwrap_or_default();
                out.push(json!({ "role": "user", "content": [{ "type": "text", "text": text }] }));
            }
            "assistant" => {
                let mut content: Vec<Value> = Vec::new();
                if let Some(text) = message["content"].as_str().filter(|text| !text.is_empty()) {
                    content.push(json!({ "type": "text", "text": text }));
                }
                let calls = message.get("tool_calls").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
                for call in calls {
                    let input = call["function"]["arguments"]
                        .as_str()
                        .and_then(|arguments| serde_json::from_str::<Value>(arguments).ok())
                        .unwrap_or_else(|| json!({}));
                    content.push(json!({
                        "type": "tool_use",
                        "id": call["id"].as_str().unwrap_or_default(),
                        "name": call["function"]["name"].as_str().unwrap_or_default(),
                        "input": input,
                    }));
                }
                if !content.is_empty() {
                    out.push(json!({ "role": "assistant", "content": content }));
                }
            }
            "tool" => {
                let mut block = json!({
                    "type": "tool_result",
                    "tool_use_id": message["tool_call_id"].as_str().unwrap_or_default(),
                    "content": message["content"].as_str().unwrap_or_default(),
                });
                if message["is_error"] == true {
                    block["is_error"] = json!(true);
                }
                let merge = matches!(out.last(), Some(last)
                    if last["role"] == "user"
                        && last["content"].as_array().map(|blocks| blocks.iter().all(|block| block["type"] == "tool_result")).unwrap_or(false));
                if merge {
                    if let Some(blocks) = out.last_mut().and_then(|last| last["content"].as_array_mut()) {
                        blocks.push(block);
                    }
                } else {
                    out.push(json!({ "role": "user", "content": [block] }));
                }
            }
            _ => {}
        }
    }
    ((!system.is_empty()).then(|| json!(system)), out)
}

/// The transcript in Gemini's shape: optional `systemInstruction` plus `contents` of `parts`, with
/// `functionCall` (preserving any `thoughtSignature`) and `functionResponse` parts.
fn gemini_system_and_contents(messages: &[Value]) -> (Option<String>, Vec<Value>) {
    let mut system_parts: Vec<String> = Vec::new();
    let names = tool_names(messages);
    let mut out: Vec<Value> = Vec::new();
    for message in messages {
        match message["role"].as_str().unwrap_or_default() {
            "system" => {
                if let Some(text) = message["content"].as_str().filter(|text| !text.is_empty()) {
                    system_parts.push(text.to_string());
                }
            }
            "user" => {
                let text = message["content"].as_str().unwrap_or_default();
                out.push(json!({ "role": "user", "parts": [{ "text": text }] }));
            }
            "assistant" => {
                let mut parts: Vec<Value> = Vec::new();
                if let Some(text) = message["content"].as_str().filter(|text| !text.is_empty()) {
                    parts.push(json!({ "text": text }));
                }
                let calls = message.get("tool_calls").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
                for call in calls {
                    let args = call["function"]["arguments"]
                        .as_str()
                        .and_then(|arguments| serde_json::from_str::<Value>(arguments).ok())
                        .unwrap_or_else(|| json!({}));
                    let mut part = json!({
                        "functionCall": { "name": call["function"]["name"].as_str().unwrap_or_default(), "args": args }
                    });
                    if let Some(sig) = call.get("thought_signature").and_then(Value::as_str) {
                        part["thoughtSignature"] = json!(sig);
                    }
                    parts.push(part);
                }
                if !parts.is_empty() {
                    out.push(json!({ "role": "model", "parts": parts }));
                }
            }
            "tool" => {
                let id = message["tool_call_id"].as_str().unwrap_or_default();
                let name = names.get(id).cloned().unwrap_or_else(|| "tool".to_string());
                let result = message["content"].as_str().unwrap_or_default();
                let part = json!({ "functionResponse": { "name": name, "response": { "result": result } } });
                let merge = matches!(out.last(), Some(last) if last["role"] == "user"
                    && last["parts"].as_array().map(|parts| parts.iter().all(|part| part.get("functionResponse").is_some())).unwrap_or(false));
                if merge {
                    if let Some(parts) = out.last_mut().and_then(|last| last["parts"].as_array_mut()) {
                        parts.push(part);
                    }
                } else {
                    out.push(json!({ "role": "user", "parts": [part] }));
                }
            }
            _ => {}
        }
    }
    let system = (!system_parts.is_empty()).then(|| system_parts.join("\n\n"));
    (system, out)
}

/// How a request authenticates: a key in the provider's header, or AWS SigV4 over the exact body bytes.
enum Auth<'a> {
    Key(std::borrow::Cow<'a, str>, Kind),
    /// An OAuth bearer token minted for this request.
    Bearer(String),
    Gateway(String),
    Aws {
        credentials: crate::transport::AwsCredentials,
        region: String,
        service: &'static str,
    },
}

/// Sends one request, then fails on a non-success status so the caller only ever sees a live stream.
async fn send(
    http: &reqwest::Client,
    url: &str,
    body: &[u8],
    headers: &[(String, String)],
    auth: Auth<'_>,
    settings: &Value,
) -> Result<reqwest::Response, Error> {
    // A provider with a client certificate gets its own client; everyone else shares the pooled one.
    let client = match crate::encoding::identity_pem(settings) {
        Some((cert, key)) => opencode_api::transport::client_builder_with_identity(&cert, &key)
            .build()
            .map_err(|error| Error::Transport(error.to_string()))?,
        None => http.clone(),
    };
    let mut request = client.post(url).header(reqwest::header::CONTENT_TYPE, "application/json").body(body.to_vec());
    for (name, value) in headers {
        request = request.header(name, value);
    }
    match auth {
        Auth::Key(key, Kind::Anthropic) => {
            request = request.header("x-api-key", key.as_ref()).header("anthropic-version", "2023-06-01");
        }
        Auth::Key(key, Kind::AzureAnthropic) => {
            request = request.header("x-api-key", key.as_ref()).header("anthropic-version", "2023-06-01");
        }
        Auth::Key(key, Kind::Azure | Kind::AzureResponses) => request = request.header("api-key", key.as_ref()),
        Auth::Key(_, Kind::Gemini | Kind::BedrockConverse) => {}
        Auth::Key(key, Kind::Vertex) => request = request.header("x-goog-api-key", key.as_ref()),
        Auth::Key(key, Kind::OpenAi | Kind::Responses) => request = request.bearer_auth(key.as_ref()),
        Auth::Bearer(token) => request = request.bearer_auth(token),
        Auth::Gateway(token) => request = request.header("cf-aig-authorization", format!("Bearer {token}")),
        Auth::Aws { credentials, region, service } => {
            let signed = crate::transport::sigv4_headers(
                "POST",
                url,
                body,
                &region,
                service,
                &credentials,
                headers,
                std::time::SystemTime::now(),
            )
            .ok_or_else(|| Error::Transport("SigV4 signing failed".into()))?;
            for (name, value) in signed {
                request = request.header(name, value);
            }
        }
    }
    let response =
        opencode_api::transport::fetch(request).await.map_err(|error| Error::Transport(error.to_string()))?;
    if !response.status().is_success() {
        let status = response.status().as_u16();
        let bytes = response.bytes().await.map_err(|error| Error::Transport(error.to_string()))?;
        return Err(Error::Status { status, body: String::from_utf8_lossy(&bytes).chars().take(400).collect() });
    }
    Ok(response)
}

/// The request a provider style needs: its URL, its body, and the parser for its event stream.
type ProviderRequest = (String, Value, fn(&str, &mut Vec<Chunk>));

/// `stream` over whichever shape the provider speaks (OpenAI-compatible, Anthropic, or Gemini, including
/// multi-round tool calls and tool results on all three).
pub async fn stream(
    http: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    messages: &[Value],
    tools: Option<&Value>,
    cancel: &mut tokio::sync::watch::Receiver<bool>,
    mut on_delta: impl FnMut(&Chunk),
) -> Result<Streamed, Error> {
    let style = kind_for(provider, model);
    let settings = provider.merged_settings(model);
    let key = provider.api_key.as_deref().unwrap_or_default();
    if provider.api_key.is_none() && !matches!(style, Kind::Gemini | Kind::Vertex | Kind::BedrockConverse) {
        return Err(Error::MissingKey);
    }
    let azure_base = match style {
        // Compatible packages receive an exact catalog/model endpoint; only Azure packages construct /v1.
        Kind::Azure | Kind::AzureResponses | Kind::AzureAnthropic
            if !model.package.starts_with("@opencode/ai/providers/azure") =>
        {
            settings.get("baseURL").and_then(Value::as_str).map(str::to_owned)
        }
        Kind::Azure | Kind::AzureResponses => crate::transport::azure_endpoint(provider, model, &settings),
        Kind::AzureAnthropic => crate::transport::azure_messages_endpoint(provider, &settings),
        _ => None,
    };
    if matches!(style, Kind::Azure | Kind::AzureResponses | Kind::AzureAnthropic) && azure_base.is_none() {
        return Err(Error::Transport("Azure needs a resourceName or baseURL".into()));
    }
    let vertex_base = (style == Kind::Vertex)
        .then(|| crate::vertex::endpoint(&settings, &model.id, crate::vertex::api_key(&settings).is_some()))
        .flatten();
    let gateway = model.package == "@opencode/ai/providers/cloudflare-ai-gateway";
    let native_gateway = gateway && settings.get("baseURL").is_none();
    let gateway_id = settings
        .get("gatewayId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("default");
    let gateway_base = if native_gateway {
        let account = settings
            .get("accountId")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| Error::Transport("Cloudflare AI Gateway needs accountId or baseURL".into()))?;
        let account = opencode_api_types::js::encode_component(account);
        Some(match style {
            Kind::Responses | Kind::Anthropic => format!(
                "https://gateway.ai.cloudflare.com/v1/{account}/{}/{}",
                opencode_api_types::js::encode_component(gateway_id),
                if style == Kind::Responses { "openai" } else { "anthropic/v1" }
            ),
            _ => format!("https://api.cloudflare.com/client/v4/accounts/{account}/ai/v1"),
        })
    } else {
        None
    };
    let base = gateway_base
        .as_deref()
        .or_else(|| settings.get("baseURL").and_then(Value::as_str))
        .unwrap_or(&provider.base_url);

    let (url, mut body, parse): ProviderRequest = match style {
        Kind::OpenAi | Kind::Azure => {
            let mut body = json!({ "model": model.id, "messages": messages, "stream": true, "stream_options": { "include_usage": true } });
            if let Some(tools) = tools {
                body["tools"] = tools.clone();
                body["tool_choice"] = json!("auto");
            }
            let base = azure_base.as_deref().unwrap_or(base);
            (crate::transport::with_path(base, "/chat/completions"), body, openai_chunks)
        }
        Kind::Responses | Kind::AzureResponses => {
            let mut body = json!({
                "model": model.id,
                "input": responses_input(messages),
                "stream": true,
                "store": false,
                "include": ["reasoning.encrypted_content"],
            });
            if let Some(tools) = tools {
                body["tools"] = responses_tools(tools);
                body["tool_choice"] = json!("auto");
            }
            let base = azure_base.as_deref().unwrap_or(base);
            (crate::transport::with_path(base, "/responses"), body, responses_chunks)
        }
        Kind::Anthropic | Kind::AzureAnthropic => {
            let (system, conversation) = anthropic_messages(messages);
            let mut body = json!({
                "model": model.id,
                "max_tokens": model.output.min(8_192),
                "messages": conversation,
                "stream": true,
            });
            if let Some(system) = system {
                body["system"] = system;
            }
            if let Some(declarations) = tools.and_then(anthropic_tools) {
                body["tools"] = declarations;
            }
            let base = azure_base.as_deref().unwrap_or(base);
            (crate::transport::with_path(base, "/messages"), body, anthropic_chunks)
        }
        Kind::Gemini => {
            let (system, contents) = gemini_system_and_contents(messages);
            let mut body = json!({ "contents": contents });
            if let Some(system) = system {
                body["systemInstruction"] = json!({ "parts": [{ "text": system }] });
            }
            if let Some(declarations) = tools.and_then(gemini_tools) {
                body["tools"] = declarations;
            }
            let url = format!("{}/models/{}:streamGenerateContent?alt=sse&key={key}", provider.base_url, model.id);
            (url, body, gemini_chunks)
        }
        Kind::BedrockConverse => {
            let url = crate::bedrock::url(&crate::transport::bedrock_endpoint(&settings), &model.id);
            (url, crate::bedrock::body(model, messages, tools), no_chunks)
        }
        Kind::Vertex => {
            let (system, contents) = gemini_system_and_contents(messages);
            let mut body = json!({ "contents": contents });
            if let Some(system) = system {
                body["systemInstruction"] = json!({ "parts": [{ "text": system }] });
            }
            if let Some(declarations) = tools.and_then(gemini_tools) {
                body["tools"] = declarations;
            }
            if let Some(labels) = settings.get("labels").and_then(Value::as_object) {
                body["labels"] = Value::Object(labels.clone());
            }
            let base = vertex_base.as_deref().ok_or_else(|| {
                Error::Transport("Google Vertex needs a project (or baseURL), or an Express-mode apiKey".into())
            })?;
            let path = if crate::vertex::is_endpoint_model(&model.id) {
                format!("/{}:streamGenerateContent?alt=sse", model.id)
            } else {
                format!("/models/{}:streamGenerateContent?alt=sse", model.id)
            };
            (crate::transport::with_path(base, &path), body, gemini_chunks)
        }
    };

    if gateway {
        let model_id = if native_gateway && style == Kind::Responses {
            model.id.strip_prefix("openai/").unwrap_or(&model.id).to_owned()
        } else if native_gateway && style == Kind::Anthropic {
            model.id.strip_prefix("anthropic/").unwrap_or(&model.id).replace('.', "-")
        } else if style == Kind::OpenAi {
            model.id.strip_prefix("workers-ai/").unwrap_or(&model.id).to_owned()
        } else {
            model.id.clone()
        };
        body["model"] = json!(model_id);
    }
    apply_body(&mut body, &model.body);
    apply_variant(model, style, &mut body);
    let mut headers = model.headers.clone();
    if gateway {
        if !native_gateway || style == Kind::OpenAi {
            headers.push(("cf-aig-gateway-id".into(), gateway_id.into()));
        }
        if style == Kind::Anthropic {
            headers.push(("anthropic-version".into(), "2023-06-01".into()));
        }
    }
    if let Some(variant) = &model.variant {
        headers.extend(variant.headers.iter().cloned());
    }
    let payload = serde_json::to_vec(&body).map_err(|error| Error::Transport(error.to_string()))?;
    let payload = crate::encoding::encode(&settings, payload);
    let bedrock = crate::transport::is_bedrock(provider)
        && !matches!(style, Kind::Azure | Kind::AzureResponses | Kind::AzureAnthropic);
    let bearer = if bedrock {
        crate::bedrock::bearer_token(
            &settings,
            provider.api_key.as_deref(),
            std::env::var("AWS_BEARER_TOKEN_BEDROCK").ok(),
        )
        .map_err(Error::Transport)?
    } else {
        None
    };
    let credentials = if bedrock && bearer.is_none() {
        Some(
            crate::transport::AwsCredentials::resolve(&settings)
                .ok_or_else(|| Error::Transport("Amazon Bedrock needs AWS credentials".into()))?,
        )
    } else {
        None
    };
    let region = bedrock.then(|| crate::transport::bedrock_region(&settings));
    let auth = match (bearer, credentials, region) {
        _ if gateway => {
            let key = settings.get("gatewayApiKey").and_then(Value::as_str).unwrap_or(key).to_owned();
            if native_gateway && matches!(style, Kind::Responses | Kind::Anthropic) {
                Auth::Gateway(key)
            } else {
                Auth::Bearer(key)
            }
        }
        (Some(token), _, _) => Auth::Bearer(token),
        (_, Some(credentials), Some(region)) => Auth::Aws { credentials, region, service: "bedrock" },
        _ if style == Kind::Vertex => match crate::vertex::api_key(&settings) {
            Some(key) => Auth::Key(std::borrow::Cow::Owned(key), Kind::Vertex),
            None => Auth::Bearer(crate::vertex::access_token(http, &settings).await.map_err(Error::Transport)?),
        },
        _ => Auth::Key(std::borrow::Cow::Borrowed(key), style),
    };
    let timeouts = crate::transport::Timeouts::resolve(&settings, model.family.as_deref());
    if let Some(encoding) = payload.encoding {
        headers.push(("content-encoding".to_string(), encoding.to_string()));
    }
    if style == Kind::BedrockConverse {
        headers.push(("accept".to_string(), "application/vnd.amazon.eventstream".to_string()));
    }
    let response = match timeouts.headers {
        Some(millis) => tokio::time::timeout(
            std::time::Duration::from_millis(millis),
            send(http, &url, &payload.body, &headers, auth, &settings),
        )
        .await
        .map_err(|_| Error::Transport("request headers timed out".into()))??,
        None => send(http, &url, &payload.body, &headers, auth, &settings).await?,
    };
    let mut reader = Reader {
        stream: Box::pin(response.bytes_stream()),
        cancel: cancel.clone(),
        interrupted: false,
        chunk: timeouts.chunk,
    };
    let mut lines = Lines::default();
    let mut turn = Turn::new();
    let mut decoded = Vec::new();
    if style == Kind::BedrockConverse {
        let mut frames = crate::bedrock::Frames::default();
        let mut stopped = false;
        while let Some(bytes) = reader.next().await {
            let bytes = bytes?;
            decoded.clear();
            for event in frames.push(&bytes).map_err(Error::Transport)? {
                stopped |= event.kind == "messageStop";
                bedrock_chunks(&event, &mut decoded)?;
            }
            for chunk in decoded.drain(..) {
                turn.feed(chunk, &mut on_delta);
            }
        }
        if !reader.interrupted {
            frames.finish().map_err(Error::Transport)?;
            if !stopped {
                return Err(Error::Transport("Bedrock event stream ended without messageStop".into()));
            }
            turn.feed(Chunk::Done, &mut on_delta);
        }
        return Ok(turn.finish(reader.interrupted));
    }
    'outer: loop {
        let Some(bytes) = reader.next().await else { break };
        let bytes = bytes?;
        for line in lines.take(&bytes) {
            decoded.clear();
            parse(&line, &mut decoded);
            let mut done = false;
            for chunk in decoded.drain(..) {
                if chunk == Chunk::Done {
                    done = true;
                }
                turn.feed(chunk, &mut on_delta);
            }
            if done {
                break 'outer;
            }
        }
    }
    Ok(turn.finish(reader.interrupted))
}

/// Merges a selected variant into the request body: its body fields, plus the protocol options a variant settings
/// block carries (`reasoningEffort` for an OpenAI-compatible chat request). The model's own fields are the defaults.
fn apply_variant(model: &Model, style: Kind, body: &mut Value) {
    let Some(variant) = &model.variant else { return };
    let Some(body) = body.as_object_mut() else { return };
    merge_object(body, &variant.body);
    if style != Kind::OpenAi {
        return;
    }
    if let Some(effort) =
        variant.settings.as_ref().and_then(|settings| settings.get("reasoningEffort")).and_then(Value::as_str)
    {
        body.insert("reasoning_effort".to_string(), json!(effort));
    }
}

/// Deep-merges an overlay into a JSON object, as the client merges provider, model and variant bodies.
fn apply_body(target: &mut Value, overlay: &serde_json::Map<String, Value>) {
    let Some(target) = target.as_object_mut() else { return };
    merge_object(target, overlay);
}

fn merge_object(target: &mut serde_json::Map<String, Value>, overlay: &serde_json::Map<String, Value>) {
    for (key, value) in overlay {
        if let (Some(Value::Object(left)), Value::Object(right)) = (target.get_mut(key), value) {
            merge_object(left, right);
        } else {
            target.insert(key.clone(), value.clone());
        }
    }
}

/// The client the server shares across turns. The workspace builds reqwest against rustls with no default provider,
/// so `ring` is installed once, before the first client exists.
pub fn client() -> reqwest::Client {
    let _ = rustls::crypto::ring::default_provider().install_default();
    opencode_api::transport::client_builder()
        .user_agent(
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36",
        )
        .build()
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn serve(router: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (base, task)
    }

    fn provider_with(settings: Value, package: &str, base_url: &str) -> Provider {
        let mut provider = Provider {
            id: "p".into(),
            name: "Provider".into(),
            package: package.into(),
            headers: Vec::new(),
            body: Default::default(),
            base_url: base_url.into(),
            api_key: Some("secret".into()),
            settings,
            models: Vec::new(),
        };
        provider.models.push(Model {
            id: "m".into(),
            name: "m".into(),
            package: package.into(),
            headers: Vec::new(),
            body: Default::default(),
            settings: None,
            model_type: "chat".into(),
            family: None,
            status: "active".into(),
            released: 0,
            cost: json!([]),
            compatibility: None,
            context: 128_000,
            input_limit: None,
            output: 8_192,
            tools: true,
            input: vec!["text".into()],
            output_modalities: vec!["text".into()],
            reasoning: false,
            temperature: true,
            variants: Vec::new(),
            variant: None,
        });
        provider
    }

    #[tokio::test]
    async fn azure_requests_use_the_resource_url_and_api_key_header() {
        use axum::routing::post;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None::<(String, String, String)>));
        let record = seen.clone();
        let (base, task) = serve(axum::Router::new().route(
            "/chat/completions",
            post(move |headers: axum::http::HeaderMap, uri: axum::http::Uri| {
                let record = record.clone();
                async move {
                    let key =
                        headers.get("api-key").and_then(|value| value.to_str().ok()).unwrap_or_default().to_string();
                    let bearer = headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    *record.lock().unwrap() = Some((key, bearer, uri.query().unwrap_or_default().to_string()));
                    axum::response::Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(axum::body::Body::from(
                            "data: [DONE]

",
                        ))
                        .unwrap()
                }
            }),
        ))
        .await;
        for (query_params, expected_query) in
            [(json!({}), ""), (json!({"api-version":"2024-10-21"}), "api-version=2024-10-21")]
        {
            let provider = provider_with(
                json!({ "baseURL": base, "apiKey": "secret", "apiVersion": "2024-10-21", "queryParams": query_params }),
                "@opencode/ai/providers/azure",
                &base,
            );
            let model = provider.models[0].clone();
            let (_tx, mut cancel) = tokio::sync::watch::channel(false);
            stream(&crate::provider::client(), &provider, &model, &[], None, &mut cancel, |_| {}).await.unwrap();
            let (key, bearer, query) = seen.lock().unwrap().clone().unwrap();
            assert_eq!(key, "secret");
            assert_eq!(bearer, "");
            assert_eq!(query, expected_query);
        }
        task.abort();
    }

    /// `encoding: gzip` sends the compressed bytes with the header, and the server can inflate them back to the JSON.
    #[tokio::test]
    async fn a_gzip_encoding_setting_compresses_the_wire_body() {
        use axum::routing::post;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None::<(String, String, Vec<u8>)>));
        let record = seen.clone();
        let (base, task) = serve(axum::Router::new().route(
            "/v1/chat/completions",
            post(move |uri: axum::http::Uri, headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                let record = record.clone();
                async move {
                    let encoding = headers
                        .get("content-encoding")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    *record.lock().unwrap() = Some((uri.path().to_owned(), encoding, body.to_vec()));
                    axum::response::Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(axum::body::Body::from("data: [DONE]\n\n"))
                        .unwrap()
                }
            }),
        ))
        .await;
        let provider = provider_with(
            json!({ "baseURL": format!("{base}/v1"), "apiKey": "secret", "encoding": "gzip" }),
            "@opencode/ai/providers/openai-compatible",
            &base,
        );
        let model = provider.models[0].clone();
        let (_tx, mut cancel) = tokio::sync::watch::channel(false);
        stream(
            &crate::provider::client(),
            &provider,
            &model,
            &[json!({ "role": "user", "content": "hello" })],
            None,
            &mut cancel,
            |_| {},
        )
        .await
        .unwrap();
        let (path, encoding, body) = seen.lock().unwrap().clone().unwrap();
        assert_eq!(path, "/v1/chat/completions");
        assert_eq!(encoding, "gzip");
        assert_eq!(&body[..2], &[0x1f, 0x8b], "gzip's magic number");
        let mut decoder = flate2::read::GzDecoder::new(&body[..]);
        let mut decoded = Vec::new();
        std::io::Read::read_to_end(&mut decoder, &mut decoded).unwrap();
        let json: Value = serde_json::from_slice(&decoded).unwrap();
        assert_eq!(json["messages"][0]["content"], "hello");
        assert_eq!(json["model"], "m");
        task.abort();
    }

    /// Vertex builds a project/location URL, sends the OAuth token as a bearer, and puts labels in the body.
    #[tokio::test]
    async fn vertex_requests_use_the_project_host_bearer_and_labels() {
        use axum::routing::post;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None::<(String, String, Value)>));
        let record = seen.clone();
        let (base, task) = serve(axum::Router::new().route(
            "/v1beta1/projects/p1/locations/europe-west4/publishers/google/models/m:streamGenerateContent",
            post(move |headers: axum::http::HeaderMap, uri: axum::http::Uri, axum::Json(body): axum::Json<Value>| {
                let record = record.clone();
                async move {
                    let authorization = headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    *record.lock().unwrap() = Some((authorization, uri.query().unwrap_or_default().to_string(), body));
                    axum::response::Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(axum::body::Body::from("data: [DONE]\n\n"))
                        .unwrap()
                }
            }),
        ))
        .await;
        let provider = provider_with(
            json!({
                "baseURL": format!("{base}/v1beta1/projects/p1/locations/europe-west4/publishers/google"),
                "accessToken": "oauth-token",
                "labels": { "team": "core" }
            }),
            "@opencode/ai/providers/google-vertex",
            &base,
        );
        let model = provider.models[0].clone();
        let (_tx, mut cancel) = tokio::sync::watch::channel(false);
        stream(
            &crate::provider::client(),
            &provider,
            &model,
            &[json!({ "role": "user", "content": "hi" })],
            None,
            &mut cancel,
            |_| {},
        )
        .await
        .unwrap();
        let (authorization, query, body) = seen.lock().unwrap().clone().unwrap();
        assert_eq!(authorization, "Bearer oauth-token");
        assert_eq!(query, "alt=sse");
        assert_eq!(body["labels"], json!({ "team": "core" }));
        assert_eq!(body["contents"][0]["role"], "user");
        task.abort();
    }

    /// The Express-mode key goes in `x-goog-api-key` against the publisher host, with no bearer token.
    #[tokio::test]
    async fn vertex_express_mode_sends_the_api_key_header() {
        use axum::routing::post;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None::<(String, String)>));
        let record = seen.clone();
        let (base, task) = serve(axum::Router::new().route(
            "/v1/publishers/google/models/m:streamGenerateContent",
            post(move |headers: axum::http::HeaderMap| {
                let record = record.clone();
                async move {
                    let key = headers
                        .get("x-goog-api-key")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    let bearer = headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    *record.lock().unwrap() = Some((key, bearer));
                    axum::response::Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(axum::body::Body::from("data: [DONE]\n\n"))
                        .unwrap()
                }
            }),
        ))
        .await;
        let provider = provider_with(
            json!({ "baseURL": format!("{base}/v1/publishers/google"), "apiKey": "express" }),
            "@opencode/ai/providers/google-vertex",
            &base,
        );
        let model = provider.models[0].clone();
        let (_tx, mut cancel) = tokio::sync::watch::channel(false);
        stream(&crate::provider::client(), &provider, &model, &[], None, &mut cancel, |_| {}).await.unwrap();
        let (key, bearer) = seen.lock().unwrap().clone().unwrap();
        assert_eq!(key, "express");
        assert_eq!(bearer, "");
        task.abort();
    }

    /// Bedrock speaks Converse: SigV4 over the body, the deployment path, and frames that stream text and usage.
    #[tokio::test]
    async fn bedrock_requests_are_signed_and_stream_converse_frames() {
        use axum::routing::post;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None::<(String, String, String, String)>));
        let record = seen.clone();
        let (base, task) = serve(axum::Router::new().route(
            "/model/m/converse-stream",
            post(move |headers: axum::http::HeaderMap, body: String| {
                let record = record.clone();
                async move {
                    let get = |name: &str| {
                        headers.get(name).and_then(|value| value.to_str().ok()).unwrap_or_default().to_string()
                    };
                    *record.lock().unwrap() =
                        Some((get("authorization"), get("x-amz-security-token"), get("accept"), body));
                    let frames = [
                        crate::bedrock::frame(
                            &[(":event-type", "messageStart"), (":content-type", "application/json")],
                            br#"{"role":"assistant"}"#,
                        ),
                        crate::bedrock::frame(
                            &[(":event-type", "contentBlockDelta")],
                            br#"{"contentBlockIndex":0,"delta":{"text":"hi"}}"#,
                        ),
                        crate::bedrock::frame(&[(":event-type", "messageStop")], br#"{"stopReason":"end_turn"}"#),
                        crate::bedrock::frame(
                            &[(":event-type", "metadata")],
                            br#"{"usage":{"inputTokens":7,"outputTokens":2}}"#,
                        ),
                    ];
                    let stream = futures_util::stream::unfold(frames.into_iter(), |mut frames| async move {
                        let frame = frames.next()?;
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        Some((Ok::<_, std::io::Error>(frame), frames))
                    });
                    axum::response::Response::builder()
                        .header("content-type", "application/vnd.amazon.eventstream")
                        .body(axum::body::Body::from_stream(stream))
                        .unwrap()
                }
            }),
        ))
        .await;
        let mut provider = provider_with(
            json!({
                "baseURL": base,
                "region": "eu-west-1",
                "credentials": { "accessKeyId": "AKIDEXAMPLE", "secretAccessKey": "SECRET", "sessionToken": "TOKEN" }
            }),
            "@opencode/ai/providers/amazon-bedrock",
            &base,
        );
        provider.api_key = None;
        let model = provider.models[0].clone();
        let (_tx, mut cancel) = tokio::sync::watch::channel(false);
        let streamed = stream(
            &crate::provider::client(),
            &provider,
            &model,
            &[json!({ "role": "user", "content": "hi" })],
            None,
            &mut cancel,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(streamed.text, "hi");
        assert_eq!(streamed.input, 7);
        assert_eq!(streamed.output, 2);
        let (authorization, token, accept, body) = seen.lock().unwrap().clone().unwrap();
        assert!(authorization.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"), "{authorization}");
        assert!(authorization.contains("/eu-west-1/bedrock/aws4_request"), "{authorization}");
        assert_eq!(token, "TOKEN");
        assert_eq!(accept, "application/vnd.amazon.eventstream");
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["messages"][0]["content"][0]["text"], "hi");
        assert_eq!(body["inferenceConfig"]["maxTokens"], 8_192);
        task.abort();
    }
    #[tokio::test]
    async fn bedrock_bearer_requests_need_no_aws_credentials_or_signature() {
        use axum::routing::post;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, bool)>::new()));
        let record = seen.clone();
        let (base, task) = serve(axum::Router::new().route(
            "/model/m/converse-stream",
            post(move |headers: axum::http::HeaderMap| {
                let record = record.clone();
                async move {
                    record.lock().unwrap().push((
                        headers.get("authorization").unwrap().to_str().unwrap().to_string(),
                        headers.contains_key("x-amz-date") || headers.contains_key("x-amz-security-token"),
                    ));
                    let frames = [
                        crate::bedrock::frame(
                            &[(":event-type", "contentBlockDelta")],
                            br#"{"contentBlockIndex":0,"delta":{"text":"bearer"}}"#,
                        ),
                        crate::bedrock::frame(&[(":event-type", "messageStop")], br#"{"stopReason":"end_turn"}"#),
                    ];
                    axum::response::Response::builder()
                        .header("content-type", "application/vnd.amazon.eventstream")
                        .body(axum::body::Body::from(frames.concat()))
                        .unwrap()
                }
            }),
        ))
        .await;
        for mode in [None, Some("bearer")] {
            let mut provider = provider_with(
                json!({ "baseURL": base, "credentials": { "invalid": true } }),
                "@opencode/ai/providers/amazon-bedrock",
                &base,
            );
            provider.api_key = Some("bedrock-token".into());
            if let Some(mode) = mode {
                provider.settings["auth"] = json!(mode);
            }
            let model = provider.models[0].clone();
            let (_sender, mut cancel) = tokio::sync::watch::channel(false);
            let streamed = stream(&client(), &provider, &model, &[], None, &mut cancel, |_| {}).await.unwrap();
            assert_eq!(streamed.text, "bearer");
        }
        assert_eq!(*seen.lock().unwrap(), vec![("Bearer bedrock-token".into(), false); 2]);
        task.abort();
    }

    #[tokio::test]
    async fn bedrock_stream_errors_are_not_successful_partial_turns() {
        use axum::routing::post;
        let text = crate::bedrock::frame(
            &[(":event-type", "contentBlockDelta")],
            br#"{"contentBlockIndex":0,"delta":{"text":"partial"}}"#,
        );
        let mut truncated = text.clone();
        truncated.pop();
        let exception = crate::bedrock::frame(
            &[(":message-type", "exception"), (":exception-type", "throttlingException")],
            br#"{"message":"slow down"}"#,
        );
        for (bytes, expected) in [
            (text, "without messageStop"),
            (truncated, "incomplete frame"),
            (exception, "throttlingException: slow down"),
        ] {
            let (base, task) = serve(axum::Router::new().route(
                "/model/m/converse-stream",
                post(move || {
                    let bytes = bytes.clone();
                    async move { bytes }
                }),
            ))
            .await;
            let provider = provider_with(
                json!({
                    "baseURL": base,
                    "region": "us-east-1",
                    "credentials": { "accessKeyId": "test", "secretAccessKey": "test" }
                }),
                "@opencode/ai/providers/amazon-bedrock",
                &base,
            );
            let (_tx, mut cancel) = tokio::sync::watch::channel(false);
            let result = stream(&client(), &provider, &provider.models[0], &[], None, &mut cancel, |_| {}).await;
            task.abort();
            assert!(result.unwrap_err().to_string().contains(expected), "{expected}");
        }
    }

    #[tokio::test]
    async fn cancelling_a_stalled_stream_marks_it_interrupted_with_and_without_timeouts() {
        for chunk in [Some(1_000), None] {
            let (cancel, receiver) = tokio::sync::watch::channel(false);
            let mut reader = Reader {
                stream: Box::pin(futures_util::stream::pending()),
                cancel: receiver,
                interrupted: false,
                chunk,
            };
            let task = tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                cancel.send(true).unwrap();
            });
            assert!(tokio::time::timeout(std::time::Duration::from_secs(1), reader.next()).await.unwrap().is_none());
            assert!(reader.interrupted);
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn closing_the_cancel_channel_does_not_drop_the_stream() {
        for chunk in [Some(1_000), None] {
            let (cancel, receiver) = tokio::sync::watch::channel(false);
            drop(cancel);
            let mut reader = Reader {
                stream: Box::pin(futures_util::stream::once(async { Ok(bytes::Bytes::from_static(b"response")) })),
                cancel: receiver,
                interrupted: false,
                chunk,
            };
            assert_eq!(reader.next().await.unwrap().unwrap(), b"response");
            assert!(reader.next().await.is_none());
            assert!(!reader.interrupted);
        }
    }

    #[tokio::test]
    async fn cancellation_survives_the_sender_dropping_during_a_pending_read() {
        for chunk in [Some(1_000), None] {
            let (cancel, receiver) = tokio::sync::watch::channel(false);
            let mut cancel = Some(cancel);
            let mut reader = Reader {
                stream: Box::pin(futures_util::stream::poll_fn(move |_| {
                    if let Some(cancel) = cancel.take() {
                        cancel.send(true).unwrap();
                    }
                    std::task::Poll::Pending
                })),
                cancel: receiver,
                interrupted: false,
                chunk,
            };
            assert!(tokio::time::timeout(std::time::Duration::from_secs(1), reader.next()).await.unwrap().is_none());
            assert!(reader.interrupted);
        }
    }

    #[test]
    fn converse_chunks_collect_reasoning_tool_input_and_cached_usage() {
        let events = [
            (
                "contentBlockDelta",
                json!({ "contentBlockIndex": 0, "delta": { "reasoningContent": { "text": "checking" } } }),
            ),
            (
                "contentBlockStart",
                json!({ "contentBlockIndex": 1, "start": { "toolUse": { "toolUseId": "call-1", "name": "read" } } }),
            ),
            ("contentBlockDelta", json!({ "contentBlockIndex": 1, "delta": { "toolUse": { "input": "{\"path\":" } } })),
            ("contentBlockDelta", json!({ "contentBlockIndex": 1, "delta": { "toolUse": { "input": "\"a.txt\"}" } } })),
            (
                "metadata",
                json!({ "usage": { "inputTokens": 7, "cacheReadInputTokens": 3, "cacheWriteInputTokens": 2, "outputTokens": 4 } }),
            ),
            ("messageStop", json!({ "stopReason": "tool_use" })),
        ];
        let mut turn = Turn::new();
        for (kind, payload) in events {
            let event = crate::bedrock::Event { kind: kind.into(), payload, exception: None };
            let mut chunks = Vec::new();
            bedrock_chunks(&event, &mut chunks).unwrap();
            for chunk in chunks {
                turn.feed(chunk, &mut |_| {});
            }
        }
        let turn = turn.finish(false);
        assert_eq!(turn.reasoning, "checking");
        assert_eq!((turn.input, turn.output), (12, 4));
        assert_eq!(turn.tool_calls.len(), 1);
        assert_eq!(turn.tool_calls[0].id, "call-1");
        assert_eq!(turn.tool_calls[0].name, "read");
        assert_eq!(turn.tool_calls[0].arguments, json!({ "path": "a.txt" }));
        for reason in ["malformed_model_output", "malformed_tool_use"] {
            let event = crate::bedrock::Event {
                kind: "messageStop".into(),
                payload: json!({ "stopReason": reason }),
                exception: None,
            };
            assert!(bedrock_chunks(&event, &mut Vec::new()).unwrap_err().to_string().contains(reason));
        }
    }

    #[test]
    fn decodes_gemini_tools_thought_signatures_and_usage_in_one_event() {
        let line = concat!(
            "data: {",
            "\"candidates\":[{\"content\":{\"parts\":[",
            "{\"thought\":true,\"text\":\"thinking\"},",
            "{\"functionCall\":{\"name\":\"read\",\"args\":{\"path\":\"a.txt\"}},\"thoughtSignature\":\"sig_1\"},",
            "{\"functionCall\":{\"name\":\"list\",\"args\":{}}}",
            "]},\"finishReason\":\"STOP\"}],",
            "\"usageMetadata\":{\"promptTokenCount\":12,\"candidatesTokenCount\":8}",
            "}"
        );
        let mut turn = Turn::new();
        let mut chunks = Vec::new();
        gemini_chunks(line, &mut chunks);
        let mut reasons = String::new();
        for chunk in chunks {
            turn.feed(chunk, &mut |c| {
                if let Chunk::Reasoning(r) = c {
                    reasons.push_str(r);
                }
            });
        }
        let streamed = turn.finish(false);
        assert_eq!(reasons, "thinking");
        assert_eq!(streamed.input, 12);
        assert_eq!(streamed.output, 8);
        assert_eq!(streamed.tool_calls.len(), 2);
        assert_eq!(streamed.tool_calls[0].name, "read");
        assert_eq!(streamed.tool_calls[1].name, "list");
        assert_eq!(streamed.thought_signatures.get(&streamed.tool_calls[0].id).map(String::as_str), Some("sig_1"));

        let messages = vec![
            json!({ "role": "system", "content": "Be concise." }),
            json!({ "role": "user", "content": "Check a.txt" }),
            json!({
                "role": "assistant",
                "content": "",
                "tool_calls": [{
                    "id": "call_0",
                    "type": "function",
                    "function": { "name": "read", "arguments": "{\"path\":\"a.txt\"}" },
                    "thought_signature": "sig_1",
                }, {
                    "id": "call_1",
                    "type": "function",
                    "function": { "name": "list", "arguments": "{}" },
                }],
            }),
            json!({ "role": "tool", "tool_call_id": "call_0", "content": "hello" }),
            json!({ "role": "tool", "tool_call_id": "call_1", "content": "a.txt" }),
        ];
        let (system, contents) = gemini_system_and_contents(&messages);
        assert_eq!(system.as_deref(), Some("Be concise."));
        assert_eq!(contents.len(), 3);
        assert_eq!(contents[1]["role"], json!("model"));
        assert_eq!(contents[1]["parts"][0]["thoughtSignature"], json!("sig_1"));
        assert_eq!(contents[1]["parts"][1]["functionCall"]["name"], json!("list"));
        assert_eq!(contents[2]["role"], json!("user"));
        assert_eq!(contents[2]["parts"][0]["functionResponse"]["name"], json!("read"));
        assert_eq!(contents[2]["parts"][1]["functionResponse"]["name"], json!("list"));
    }

    #[test]
    fn a_selected_variant_overrides_body_fields() {
        let mut model = Model {
            id: "m".to_string(),
            name: "M".to_string(),
            package: String::new(),
            headers: Vec::new(),
            body: Default::default(),
            settings: None,
            model_type: "chat".to_string(),
            family: None,
            status: "active".to_string(),
            released: 0,
            cost: serde_json::json!([]),
            compatibility: None,
            input_limit: None,
            context: 1,
            output: 1,
            tools: true,
            input: vec![],
            output_modalities: vec![],
            reasoning: false,
            temperature: true,
            variants: vec![],
            variant: Some(crate::config::Variant {
                id: "fast".to_string(),
                headers: vec![],
                body: [("reasoning_effort".to_string(), json!("low"))].into_iter().collect(),
                settings: None,
            }),
        };
        let mut body = json!({ "model": "m", "reasoning_effort": "high" });
        apply_variant(&model, Kind::OpenAi, &mut body);
        assert_eq!(body["reasoning_effort"], json!("low"));
        assert_eq!(body["model"], json!("m"));

        model.variant.as_mut().unwrap().settings = Some(json!({ "reasoningEffort": "xhigh" }));
        apply_variant(&model, Kind::OpenAi, &mut body);
        assert_eq!(body["reasoning_effort"], json!("xhigh"));

        model.variant.as_mut().unwrap().body.clear();
        let mut anthropic = json!({ "model": "m" });
        apply_variant(&model, Kind::Anthropic, &mut anthropic);
        assert!(anthropic.get("reasoning_effort").is_none());

        model.variant = None;
        let mut plain = json!({ "reasoning_effort": "high" });
        apply_variant(&model, Kind::OpenAi, &mut plain);
        assert_eq!(plain["reasoning_effort"], json!("high"));
    }

    #[test]
    fn splits_chunks_across_lines() {
        let mut lines = Lines::default();
        assert!(lines.take(b"data: {\"choices\":[{\"delta\":{\"content\":\"he").is_empty());
        let parsed: Vec<Chunk> = lines.take(b"llo\"}}]}\n\n").iter().filter_map(|line| openai_chunk(line)).collect();
        assert_eq!(parsed, vec![Chunk::Text("hello".to_string())]);
    }

    #[test]
    fn keeps_a_split_utf8_character_whole() {
        let mut lines = Lines::default();
        let line = "data: {\"choices\":[{\"delta\":{\"content\":\"é\"}}]}\n".as_bytes().to_vec();
        let cut = line.iter().position(|byte| *byte == 0xc3).expect("utf8 prefix") + 1;
        assert!(lines.take(&line[..cut]).is_empty());
        let parsed: Vec<Chunk> = lines.take(&line[cut..]).iter().filter_map(|line| openai_chunk(line)).collect();
        assert_eq!(parsed, vec![Chunk::Text("é".to_string())]);
    }

    #[test]
    fn reads_usage_and_done() {
        assert_eq!(
            openai_chunk(": apix {\"usage\":{\"input\":37,\"output\":40}}"),
            Some(Chunk::Usage { input: 37, output: 40 })
        );
        assert_eq!(openai_chunk("data: [DONE]"), Some(Chunk::Done));
    }

    #[test]
    fn reads_reasoning_before_the_answer() {
        let line = "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"hm\"}}]}";
        assert_eq!(openai_chunk(line), Some(Chunk::Reasoning("hm".to_string())));
    }

    #[test]
    fn reads_a_tool_call_in_two_chunks() {
        let first = "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}";
        let second = "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a.txt\\\"}\"}}]}}]}";
        let mut turn = Turn::new();
        let mut sink = |_: &Chunk| {};
        turn.feed(openai_chunk(first).unwrap(), &mut sink);
        turn.feed(openai_chunk(second).unwrap(), &mut sink);
        let streamed = turn.finish(false);
        assert_eq!(streamed.tool_calls[0].name, "read");
        assert_eq!(streamed.tool_calls[0].arguments["path"], "a.txt");
    }

    #[test]
    fn reads_anthropic_text_thinking_and_tools() {
        let text =
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}";
        assert_eq!(anthropic_chunk(text), Some(Chunk::Text("hi".to_string())));
        let thinking = "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"hmm\"}}";
        assert_eq!(anthropic_chunk(thinking), Some(Chunk::Reasoning("hmm".to_string())));
        let start = "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"read\"}}";
        assert_eq!(
            anthropic_chunk(start),
            Some(Chunk::ToolCall {
                index: 1,
                id: Some("toolu_1".into()),
                name: Some("read".into()),
                arguments: String::new()
            })
        );
        let delta = "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"a.txt\\\"}\"}}";
        assert_eq!(
            anthropic_chunk(delta),
            Some(Chunk::ToolCall { index: 1, id: None, name: None, arguments: "{\"path\":\"a.txt\"}".into() })
        );
        assert_eq!(anthropic_chunk("data: {\"type\":\"message_stop\"}"), Some(Chunk::Done));
    }

    #[test]
    fn reads_gemini_text_and_usage() {
        let text = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hey\"}]}}]}";
        assert_eq!(gemini_chunk(text), Some(Chunk::Text("hey".to_string())));
        let usage = "data: {\"candidates\":[{\"content\":{\"parts\":[]}}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":5}}";
        assert_eq!(gemini_chunk(usage), Some(Chunk::Usage { input: 3, output: 5 }));
        let done = "data: {\"candidates\":[{\"finishReason\":\"STOP\",\"content\":{\"parts\":[]}}]}";
        assert_eq!(gemini_chunk(done), Some(Chunk::Done));
    }

    fn openai_tools() -> Value {
        json!([{
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a file",
                "parameters": { "type": "object", "properties": { "path": { "type": "string" } } }
            }
        }])
    }

    #[test]
    fn translates_tool_definitions_per_shape() {
        let anthropic = anthropic_tools(&openai_tools()).expect("anthropic tools");
        assert_eq!(anthropic[0]["name"], "read");
        assert_eq!(anthropic[0]["input_schema"]["properties"]["path"]["type"], "string");

        let gemini = gemini_tools(&openai_tools()).expect("gemini tools");
        assert_eq!(gemini[0]["functionDeclarations"][0]["name"], "read");
    }

    #[test]
    fn anthropic_preserves_every_system_instruction_and_the_empty_override() {
        let messages = [
            json!({ "role": "system", "content": SYSTEM }),
            json!({ "role": "user", "content": "hello" }),
            json!({ "role": "system", "content": "Session instructions: preserve the source files" }),
        ];
        let (system, conversation) = anthropic_messages(&messages);
        assert_eq!(
            system,
            Some(json!([
                { "type": "text", "text": SYSTEM },
                { "type": "text", "text": "Session instructions: preserve the source files" },
            ]))
        );
        assert_eq!(conversation.len(), 1);
        assert_eq!(anthropic_messages(&[]).0, Some(json!([{ "type": "text", "text": SYSTEM }])));
        assert_eq!(anthropic_messages(&[json!({ "role": "system", "content": "" })]).0, None);
    }

    #[test]
    fn translates_a_tool_round_trip_for_anthropic() {
        let messages = vec![
            json!({ "role": "system", "content": "be brief" }),
            json!({ "role": "user", "content": "read a.txt" }),
            json!({ "role": "assistant", "content": "", "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": { "name": "read", "arguments": "{\"path\":\"a.txt\"}" }
            }]}),
            json!({ "role": "tool", "tool_call_id": "call_1", "content": "hello" }),
            json!({ "role": "tool", "tool_call_id": "call_1", "content": "again" }),
        ];
        let (system, conversation) = anthropic_messages(&messages);
        assert_eq!(system, Some(json!([{ "type": "text", "text": "be brief" }])));
        assert_eq!(conversation.len(), 3, "system is lifted out and results merge into one user turn");
        assert_eq!(conversation[1]["content"][0]["type"], "tool_use");
        assert_eq!(conversation[1]["content"][0]["input"]["path"], "a.txt");
        let results = conversation[2]["content"].as_array().unwrap();
        assert_eq!(results.len(), 2, "consecutive tool results share one user message");
        assert_eq!(results[0]["type"], "tool_result");
    }

    #[test]
    fn translates_a_tool_round_trip_for_gemini() {
        let messages = vec![
            json!({ "role": "user", "content": "read a.txt" }),
            json!({ "role": "assistant", "content": "Reading.", "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": { "name": "read", "arguments": "{\"path\":\"a.txt\"}" }
            }]}),
            json!({ "role": "tool", "tool_call_id": "call_1", "content": "hello" }),
        ];
        let (_, contents) = gemini_system_and_contents(&messages);
        assert_eq!(contents[1]["role"], "model");
        assert_eq!(contents[1]["parts"][1]["functionCall"]["name"], "read");
        assert_eq!(contents[2]["parts"][0]["functionResponse"]["name"], "read");
        assert_eq!(contents[2]["parts"][0]["functionResponse"]["response"]["result"], "hello");
    }

    #[test]
    fn reads_a_gemini_function_call() {
        let line = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"read\",\"args\":{\"path\":\"a.txt\"}}}]}}]}";
        assert_eq!(
            gemini_chunk(line),
            Some(Chunk::CompleteToolCall {
                id: None,
                name: "read".to_string(),
                arguments: "{\"path\":\"a.txt\"}".to_string(),
                thought_signature: None,
            })
        );
    }

    #[test]
    fn responses_events_carry_text_reasoning_tool_calls_and_usage() {
        let mut chunks = Vec::new();
        responses_chunks(r#"data: {"type":"response.output_text.delta","delta":"he"}"#, &mut chunks);
        responses_chunks(r#"data: {"type":"response.reasoning_summary_text.delta","delta":"hm"}"#, &mut chunks);
        responses_chunks(
            r#"data: {"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","call_id":"c1","name":"read"}}"#,
            &mut chunks,
        );
        responses_chunks(
            r#"data: {"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"path\":\"a\"}"}"#,
            &mut chunks,
        );
        responses_chunks(
            r#"data: {"type":"response.completed","response":{"usage":{"input_tokens":7,"output_tokens":3}}}"#,
            &mut chunks,
        );
        assert_eq!(chunks[0], Chunk::Text("he".into()));
        assert_eq!(chunks[1], Chunk::Reasoning("hm".into()));
        assert_eq!(
            chunks[2],
            Chunk::ToolCall { index: 1, id: Some("c1".into()), name: Some("read".into()), arguments: String::new() }
        );
        assert_eq!(chunks[3], Chunk::ToolCall { index: 1, id: None, name: None, arguments: "{\"path\":\"a\"}".into() });
        assert_eq!(chunks[4], Chunk::Usage { input: 7, output: 3 });
        assert_eq!(chunks[5], Chunk::Done);
        let mut tools = Vec::new();
        responses_chunks(r#"data: {"type":"response.completed","response":{"usage":{}}}"#, &mut tools);
        assert_eq!(tools, vec![Chunk::Done]);
    }
    #[test]
    fn routes_by_package_name_and_endpoint() {
        let mut provider = Provider {
            id: "p".into(),
            name: "Provider".into(),
            package: String::new(),
            headers: Vec::new(),
            body: Default::default(),
            base_url: "https://api.example.com/v1".into(),
            api_key: None,
            settings: serde_json::Value::Null,
            models: Vec::new(),
        };
        assert_eq!(kind(&provider), Kind::OpenAi);
        provider.package = "@opencode/ai/providers/anthropic".into();
        assert_eq!(kind(&provider), Kind::Anthropic);
        provider.package = String::new();
        provider.base_url = "https://generativelanguage.googleapis.com/v1beta".into();
        assert_eq!(kind(&provider), Kind::Gemini);
    }
    #[test]
    #[ignore = "benchmark"]
    fn provider_stream_chunk_throughput() {
        let mut payload = String::new();
        for index in 0..100_000 {
            payload.push_str("data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n");
            if index % 10_000 == 0 {
                payload.push_str(": apix {\"usage\":{\"input\":10,\"output\":5}}\n\n");
            }
        }
        payload.push_str("data: [DONE]\n\n");
        let bytes = payload.as_bytes();
        let mut lines = Lines::default();
        let mut turn = Turn::new();
        let mut deltas = 0usize;
        let started = std::time::Instant::now();
        for chunk in bytes.chunks(16 * 1024) {
            for line in lines.take(chunk) {
                if let Some(parsed) = openai_chunk(&line) {
                    let done = parsed == Chunk::Done;
                    turn.feed(parsed, &mut |_| deltas += 1);
                    if done {
                        break;
                    }
                }
            }
        }
        let elapsed = started.elapsed();
        let streamed = turn.finish(false);
        eprintln!(
            "provider stream: {deltas} deltas in {elapsed:?} ({:.0} chunks/s, {:.1} MB/s)",
            deltas as f64 / elapsed.as_secs_f64(),
            bytes.len() as f64 / elapsed.as_secs_f64() / 1_000_000.0
        );
        assert_eq!(deltas, 100_000);
        assert_eq!(streamed.text.len(), 300_000);
    }
}
