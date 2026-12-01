//! The provider conversation as the OpenAI-compatible endpoint takes it, and the SSE reply it streams back.
//!
//! Messages are raw JSON: the shapes that carry tool calls (`assistant.tool_calls`, `tool.tool_call_id`) belong to the
//! endpoint, not to the transcript, and keeping them here means one place translates between the two.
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

/// One event decoded from the endpoint's SSE reply.
#[derive(Clone, Debug, PartialEq)]
pub enum Chunk {
    Text(String),
    /// The model's reasoning, which the endpoint streams before the answer.
    Reasoning(String),
    /// A streamed tool call, keyed by its index in the reply.
    ToolCall { index: usize, id: Option<String>, name: Option<String>, arguments: String },
    Usage { input: i64, output: i64 },
    Done,
}

/// The reply's line splitter. Chunks arrive on arbitrary byte boundaries — including inside a UTF-8 character — so
/// bytes are buffered until a newline arrives and only complete lines are decoded.
#[derive(Default)]
pub struct SseParser {
    pending: Vec<u8>,
}

impl SseParser {
    pub fn feed(&mut self, bytes: &[u8]) -> Vec<Chunk> {
        self.pending.extend_from_slice(bytes);
        let mut out = Vec::new();
        while let Some(newline) = self.pending.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=newline).collect();
            if let Some(chunk) = Self::parse_line(&String::from_utf8_lossy(&line)) {
                out.push(chunk);
            }
        }
        out
    }

    fn parse_line(line: &str) -> Option<Chunk> {
        let line = line.trim();
        if let Some(usage) = line.strip_prefix(": apix ") {
            let value: Value = serde_json::from_str(usage).ok()?;
            let usage = &value["usage"];
            return Some(Chunk::Usage {
                input: usage["input"].as_i64().unwrap_or_default(),
                output: usage["output"].as_i64().unwrap_or_default(),
            });
        }
        let data = line.strip_prefix("data:")?.trim();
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
        // The endpoint names reasoning `reasoning_content`; other OpenAI-compatible servers use `reasoning`.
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
}

/// What a streamed turn produced.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Streamed {
    pub text: String,
    pub reasoning: String,
    /// `usage.input` and `usage.output` when the endpoint reports them; the port's own counters otherwise.
    pub input: i64,
    pub output: i64,
    /// True when the turn was stopped by `interrupt`.
    pub interrupted: bool,
    /// The tools the model asked to run, in call order.
    pub tool_calls: Vec<Call>,
}

/// `stream: true` over the endpoint's SSE reply.
///
/// Cancellation is a `watch` channel: the read waits on the socket and the flag together, so an interrupt lands
/// between chunks instead of after the whole reply.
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
    let mut body = json!({ "model": model.id, "messages": messages, "stream": true });
    if let Some(tools) = tools {
        body["tools"] = tools.clone();
        body["tool_choice"] = json!("auto");
    }
    let response = http
        .post(format!("{}/chat/completions", provider.base_url))
        .bearer_auth(key)
        .json(&body)
        .send()
        .await
        .map_err(|error| Error::Transport(error.to_string()))?;
    let status = response.status();
    if !status.is_success() {
        let bytes = response.bytes().await.map_err(|error| Error::Transport(error.to_string()))?;
        return Err(Error::Status {
            status: status.as_u16(),
            body: String::from_utf8_lossy(&bytes).chars().take(400).collect(),
        });
    }

    let mut stream = response.bytes_stream();
    let mut parser = SseParser::default();
    let mut result = Streamed::default();
    let mut partial: Vec<(Option<String>, Option<String>, String)> = Vec::new();
    let mut interrupted = false;
    'outer: loop {
        let chunk = tokio::select! {
            chunk = futures_util::StreamExt::next(&mut stream) => chunk,
            _ = cancel.changed() => {
                if *cancel.borrow() {
                    interrupted = true;
                    break 'outer;
                }
                continue;
            }
        };
        let Some(chunk) = chunk else { break };
        let chunk = chunk.map_err(|error| Error::Transport(error.to_string()))?;
        for event in parser.feed(&chunk) {
            match event {
                Chunk::Text(text) => {
                    result.text.push_str(&text);
                    on_delta(&Chunk::Text(text));
                }
                Chunk::Reasoning(reasoning) => {
                    result.reasoning.push_str(&reasoning);
                    on_delta(&Chunk::Reasoning(reasoning));
                }
                Chunk::ToolCall { index, id, name, arguments } => {
                    while partial.len() <= index {
                        partial.push((None, None, String::new()));
                    }
                    let slot = &mut partial[index];
                    if let Some(id) = id {
                        slot.0 = Some(id);
                    }
                    if let Some(name) = name {
                        slot.1 = Some(name);
                    }
                    slot.2.push_str(&arguments);
                }
                Chunk::Usage { input, output } => {
                    result.input = input;
                    result.output = output;
                }
                Chunk::Done => break 'outer,
            }
        }
    }
    result.interrupted = interrupted;
    for (index, (id, name, arguments)) in partial.into_iter().enumerate() {
        let Some(name) = name else { continue };
        result.tool_calls.push(Call {
            id: id.unwrap_or_else(|| format!("call_{index}")),
            name,
            arguments: serde_json::from_str(&arguments).unwrap_or(Value::Null),
        });
    }
    if result.output == 0 {
        result.output = result.text.split_whitespace().count() as i64;
    }
    Ok(result)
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
    fn splits_chunks_across_lines() {
        let mut parser = SseParser::default();
        let a = b"data: {\"choices\":[{\"delta\":{\"content\":\"he";
        let b = b"llo\"}}]}\n\n";
        assert!(parser.feed(a).is_empty());
        assert_eq!(parser.feed(b), vec![Chunk::Text("hello".to_string())]);
    }

    #[test]
    fn keeps_a_split_utf8_character_whole() {
        let mut parser = SseParser::default();
        let line = "data: {\"choices\":[{\"delta\":{\"content\":\"é\"}}]}\n".as_bytes().to_vec();
        let cut = line.iter().position(|byte| *byte == 0xc3).expect("utf8 prefix") + 1;
        assert!(parser.feed(&line[..cut]).is_empty());
        assert_eq!(parser.feed(&line[cut..]), vec![Chunk::Text("é".to_string())]);
    }

    #[test]
    fn reads_usage_and_done() {
        let mut parser = SseParser::default();
        let bytes = b": apix {\"usage\":{\"input\":37,\"output\":40}}\ndata: [DONE]\n";
        assert_eq!(parser.feed(bytes), vec![Chunk::Usage { input: 37, output: 40 }, Chunk::Done]);
    }

    #[test]
    fn reads_reasoning_before_the_answer() {
        let mut parser = SseParser::default();
        let bytes = b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"hm\"}}]}\n: ping\n\ndata: {\"choices\":[]}\n";
        assert_eq!(parser.feed(bytes), vec![Chunk::Reasoning("hm".to_string())]);
    }

    #[test]
    fn reads_a_tool_call_in_two_chunks() {
        let mut parser = SseParser::default();
        let first = b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}\n";
        let second = b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a.txt\\\"}\"}}]}}]}\n";
        assert_eq!(
            parser.feed(first),
            vec![Chunk::ToolCall {
                index: 0,
                id: Some("call_a".to_string()),
                name: Some("read".to_string()),
                arguments: "{\"path\":".to_string()
            }]
        );
        assert_eq!(
            parser.feed(second),
            vec![Chunk::ToolCall {
                index: 0,
                id: None,
                name: None,
                arguments: "\"a.txt\"}".to_string()
            }]
        );
    }
}
