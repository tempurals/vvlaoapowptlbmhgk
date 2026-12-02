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

use serde_json::{json, Value};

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

/// Which wire shape a provider speaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    OpenAi,
    Anthropic,
    Gemini,
}

/// Routes by package, name, or endpoint, in that order of confidence.
pub fn kind(provider: &Provider) -> Kind {
    let haystack = format!("{} {} {}", provider.package, provider.name, provider.base_url).to_lowercase();
    if haystack.contains("anthropic") || haystack.contains("claude") {
        Kind::Anthropic
    } else if haystack.contains("google") || haystack.contains("gemini") || haystack.contains("generativelanguage") {
        Kind::Gemini
    } else {
        Kind::OpenAi
    }
}

/// One event decoded from a reply.
#[derive(Clone, Debug, PartialEq)]
pub enum Chunk {
    Text(String),
    /// The model's reasoning, which some endpoints stream before the answer.
    Reasoning(String),
    /// A streamed tool call, keyed by its index in the reply.
    ToolCall { index: usize, id: Option<String>, name: Option<String>, arguments: String },
    Usage { input: i64, output: i64 },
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
pub fn openai_chunk(line: &str) -> Option<Chunk> {
    if let Some(usage) = line.strip_prefix(": apix ") {
        let value: Value = serde_json::from_str(usage).ok()?;
        let usage = &value["usage"];
        return Some(Chunk::Usage {
            input: usage["input"].as_i64().unwrap_or_default(),
            output: usage["output"].as_i64().unwrap_or_default(),
        });
    }
    let data = payload(line)?;
    if data == "[DONE]" {
        return Some(Chunk::Done);
    }
    let value: Value = serde_json::from_str(data).ok()?;
    let delta = value["choices"].get(0)?.get("delta")?;
    if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
        let call = calls.first()?;
        return Some(Chunk::ToolCall {
            index: call.get("index").and_then(Value::as_u64).unwrap_or_default() as usize,
            id: call.get("id").and_then(Value::as_str).map(str::to_string),
            name: call["function"].get("name").and_then(Value::as_str).map(str::to_string),
            arguments: call["function"].get("arguments").and_then(Value::as_str).unwrap_or_default().to_string(),
        });
    }
    let reasoning = delta
        .get("reasoning_content")
        .or_else(|| delta.get("reasoning"))
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty());
    if let Some(reasoning) = reasoning {
        return Some(Chunk::Reasoning(reasoning.to_string()));
    }
    let text = delta.get("content").and_then(Value::as_str)?;
    (!text.is_empty()).then(|| Chunk::Text(text.to_string()))
}

/// Anthropic `content_block_delta` events: `text_delta`, `thinking_delta`, and `input_json_delta` for tool use.
pub fn anthropic_chunk(line: &str) -> Option<Chunk> {
    let data = payload(line)?;
    let value: Value = serde_json::from_str(data).ok()?;
    match value["type"].as_str()? {
        "content_block_start" => {
            let block = &value["content_block"];
            if block["type"] == "tool_use" {
                return Some(Chunk::ToolCall {
                    index: value["index"].as_u64().unwrap_or_default() as usize,
                    id: block["id"].as_str().map(str::to_string),
                    name: block["name"].as_str().map(str::to_string),
                    arguments: String::new(),
                });
            }
            None
        }
        "content_block_delta" => match value["delta"]["type"].as_str()? {
            "text_delta" => {
                let text = value["delta"]["text"].as_str()?;
                (!text.is_empty()).then(|| Chunk::Text(text.to_string()))
            }
            "thinking_delta" => {
                let text = value["delta"]["thinking"].as_str()?;
                (!text.is_empty()).then(|| Chunk::Reasoning(text.to_string()))
            }
            "input_json_delta" => Some(Chunk::ToolCall {
                index: value["index"].as_u64().unwrap_or_default() as usize,
                id: None,
                name: None,
                arguments: value["delta"]["partial_json"].as_str().unwrap_or_default().to_string(),
            }),
            _ => None,
        },
        "message_delta" => Some(Chunk::Usage {
            input: value["usage"]["input_tokens"].as_i64().unwrap_or_default(),
            output: value["usage"]["output_tokens"].as_i64().unwrap_or_default(),
        }),
        "message_stop" => Some(Chunk::Done),
        _ => None,
    }
}

/// Gemini `streamGenerateContent`: `candidates[].content.parts[].text` per event, `usageMetadata` for counts.
pub fn gemini_chunk(line: &str) -> Option<Chunk> {
    let data = payload(line)?;
    let value: Value = serde_json::from_str(data).ok()?;
    let candidate = value["candidates"].get(0)?;
    if let Some(usage) = value.get("usageMetadata") {
        let input = usage["promptTokenCount"].as_i64().unwrap_or_default();
        let output = usage["candidatesTokenCount"].as_i64().unwrap_or_default();
        if input > 0 || output > 0 {
            return Some(Chunk::Usage { input, output });
        }
    }
    let text = candidate["content"]["parts"]
        .as_array()
        .map(|parts| parts.iter().filter_map(|part| part["text"].as_str()).collect::<String>())
        .unwrap_or_default();
    for part in candidate["content"]["parts"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
        if let Some(call) = part.get("functionCall") {
            return Some(Chunk::ToolCall {
                index: 0,
                id: None,
                name: call["name"].as_str().map(str::to_string),
                arguments: call.get("args").map(|args| args.to_string()).unwrap_or_else(|| "{}".to_string()),
            });
        }
    }
    if !text.is_empty() {
        return Some(Chunk::Text(text));
    }
    candidate["finishReason"].as_str().is_some().then_some(Chunk::Done)
}

/// Reads the socket and the cancel flag together, so an interrupt lands between chunks.
struct Reader {
    stream: std::pin::Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
    cancel: tokio::sync::watch::Receiver<bool>,
    interrupted: bool,
}

impl Reader {
    /// `None` at the end of the reply or once the turn is interrupted.
    async fn next(&mut self) -> Option<Result<Vec<u8>, Error>> {
        use futures_util::StreamExt;
        loop {
            if *self.cancel.borrow() {
                self.interrupted = true;
                return None;
            }
            let next = tokio::select! {
                chunk = self.stream.next() => chunk,
                _ = self.cancel.changed() => continue,
            };
            match next {
                Some(Ok(bytes)) => return Some(Ok(bytes.to_vec())),
                Some(Err(error)) => return Some(Err(Error::Transport(error.to_string()))),
                None => return None,
            }
        }
    }
}

/// Collects chunks into the turn's result.
struct Turn {
    result: Streamed,
    partial: Vec<(Option<String>, Option<String>, String)>,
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
                    self.partial.push((None, None, String::new()));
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
            Chunk::Usage { input, output } => {
                self.result.input = input;
                self.result.output = output;
            }
            Chunk::Done => {}
        }
    }

    fn finish(mut self, interrupted: bool) -> Streamed {
        self.result.interrupted = interrupted;
        for (index, (id, name, arguments)) in self.partial.into_iter().enumerate() {
            let Some(name) = name else { continue };
            self.result.tool_calls.push(Call {
                id: id.unwrap_or_else(|| format!("call_{index}")),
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

/// OpenAI tool definitions → Gemini `functionDeclarations`.
fn gemini_tools(tools: &Value) -> Option<Value> {
    let list = tools.as_array()?;
    let declarations: Vec<Value> = list
        .iter()
        .filter_map(|tool| {
            let function = tool.get("function")?;
            Some(json!({
                "name": function.get("name")?.as_str()?,
                "description": function.get("description").and_then(Value::as_str).unwrap_or_default(),
                "parameters": function
                    .get("parameters")
                    .cloned()
                    .unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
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

/// The transcript in Anthropic's shape: a `system` string, and `messages` whose assistant turns carry `tool_use`
/// blocks and whose tool results are `tool_result` blocks merged into one user turn.
fn anthropic_messages(messages: &[Value]) -> (String, Vec<Value>) {
    let system = messages
        .iter()
        .find(|message| message["role"] == "system")
        .and_then(|message| message["content"].as_str())
        .unwrap_or(SYSTEM)
        .to_string();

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
                let block = json!({
                    "type": "tool_result",
                    "tool_use_id": message["tool_call_id"].as_str().unwrap_or_default(),
                    "content": message["content"].as_str().unwrap_or_default(),
                });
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
    (system, out)
}

/// The transcript in Gemini's shape: `contents` of `parts`, with `functionCall` and `functionResponse` parts.
fn gemini_contents(messages: &[Value]) -> Vec<Value> {
    let names = tool_names(messages);
    let mut out: Vec<Value> = Vec::new();
    for message in messages {
        match message["role"].as_str().unwrap_or_default() {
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
                    parts.push(json!({
                        "functionCall": { "name": call["function"]["name"].as_str().unwrap_or_default(), "args": args }
                    }));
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
    out
}

async fn send(request: reqwest::RequestBuilder, key: &str, style: Kind) -> Result<reqwest::Response, Error> {
    let request = match style {
        Kind::Anthropic => request
            .header("x-api-key", key)
            .header("anthropic-version", "2023-06-01"),
        Kind::Gemini => request,
        Kind::OpenAi => request.bearer_auth(key),
    };
    let response = request.send().await.map_err(|error| Error::Transport(error.to_string()))?;
    if !response.status().is_success() {
        let status = response.status().as_u16();
        let bytes = response.bytes().await.map_err(|error| Error::Transport(error.to_string()))?;
        return Err(Error::Status { status, body: String::from_utf8_lossy(&bytes).chars().take(400).collect() });
    }
    Ok(response)
}

/// `stream` over whichever shape the provider speaks.
///
/// Tool calls are decoded for OpenAI-compatible and Anthropic endpoints; Gemini's tool frames are not ported yet, so
/// a turn against Gemini answers in text and asks for no tools.
pub async fn stream(
    http: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    messages: &[Value],
    tools: Option<&Value>,
    cancel: &mut tokio::sync::watch::Receiver<bool>,
    mut on_delta: impl FnMut(&Chunk),
) -> Result<Streamed, Error> {
    let key = provider.api_key.as_deref().ok_or(Error::MissingKey)?;
    let style = kind(provider);

    let (url, mut body, parse): (String, Value, fn(&str) -> Option<Chunk>) = match style {
        Kind::OpenAi => {
            let mut body = json!({ "model": model.id, "messages": messages, "stream": true });
            if let Some(tools) = tools {
                body["tools"] = tools.clone();
                body["tool_choice"] = json!("auto");
            }
            (format!("{}/chat/completions", provider.base_url), body, openai_chunk)
        }
        Kind::Anthropic => {
            let (system, conversation) = anthropic_messages(messages);
            let mut body = json!({
                "model": model.id,
                "max_tokens": model.output.min(8_192),
                "system": system,
                "messages": conversation,
                "stream": true,
            });
            if let Some(declarations) = tools.and_then(anthropic_tools) {
                body["tools"] = declarations;
            }
            (format!("{}/messages", provider.base_url), body, anthropic_chunk)
        }
        Kind::Gemini => {
            let mut body = json!({ "contents": gemini_contents(messages) });
            if let Some(declarations) = tools.and_then(gemini_tools) {
                body["tools"] = declarations;
            }
            let url = format!("{}/models/{}:streamGenerateContent?alt=sse&key={key}", provider.base_url, model.id);
            (url, body, gemini_chunk)
        }
    };

    apply_variant(model, style, &mut body);
    let mut request = http.post(url).json(&body);
    if let Some(variant) = &model.variant {
        for (header, value) in &variant.headers {
            request = request.header(header, value);
        }
    }
    let response = send(request, key, style).await?;
    let mut reader = Reader { stream: Box::pin(response.bytes_stream()), cancel: cancel.clone(), interrupted: false };
    let mut lines = Lines::default();
    let mut turn = Turn::new();
    'outer: loop {
        let Some(bytes) = reader.next().await else { break };
        let bytes = bytes?;
        for line in lines.take(&bytes) {
            if let Some(chunk) = parse(&line) {
                let done = chunk == Chunk::Done;
                turn.feed(chunk, &mut on_delta);
                if done {
                    break 'outer;
                }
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
    for (key, value) in &variant.body {
        body.insert(key.clone(), value.clone());
    }
    if style != Kind::OpenAi {
        return;
    }
    if let Some(effort) = variant.settings.as_ref().and_then(|settings| settings.get("reasoningEffort")).and_then(Value::as_str) {
        body.insert("reasoning_effort".to_string(), json!(effort));
    }
}

/// The client the server shares across turns. The workspace builds reqwest against rustls with no default provider,
/// so `ring` is installed once, before the first client exists.
pub fn client() -> reqwest::Client {
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36")
        .build()
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_selected_variant_overrides_body_fields() {
        let mut model = Model {
            id: "m".to_string(),
            name: "M".to_string(),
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
        let parsed: Vec<Chunk> = lines
            .take(b"llo\"}}]}\n\n")
            .iter()
            .filter_map(|line| openai_chunk(line))
            .collect();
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
        let text = "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}";
        assert_eq!(anthropic_chunk(text), Some(Chunk::Text("hi".to_string())));
        let thinking = "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"hmm\"}}";
        assert_eq!(anthropic_chunk(thinking), Some(Chunk::Reasoning("hmm".to_string())));
        let start = "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"read\"}}";
        assert_eq!(
            anthropic_chunk(start),
            Some(Chunk::ToolCall { index: 1, id: Some("toolu_1".into()), name: Some("read".into()), arguments: String::new() })
        );
        let delta = "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"a.txt\\\"}\"}}";
        assert_eq!(
            anthropic_chunk(delta),
            Some(Chunk::ToolCall { index: 1, id: None, name: None, arguments: "{\"path\":\"a.txt\"}".into() })
        );
        assert_eq!(
            anthropic_chunk("data: {\"type\":\"message_stop\"}"),
            Some(Chunk::Done)
        );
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
        assert_eq!(system, "be brief");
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
        let contents = gemini_contents(&messages);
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
            Some(Chunk::ToolCall {
                index: 0,
                id: None,
                name: Some("read".to_string()),
                arguments: "{\"path\":\"a.txt\"}".to_string()
            })
        );
    }

    #[test]
    fn routes_by_package_name_and_endpoint() {
        let mut provider = Provider {
            id: "p".into(),
            name: "Provider".into(),
            package: String::new(),
            base_url: "https://api.example.com/v1".into(),
            api_key: None,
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
