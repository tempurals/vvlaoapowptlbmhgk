//! Amazon Bedrock's Converse protocol: the request body, the endpoint, and the binary event stream it answers with.
//!
//! Bedrock does not serve OpenAI's `chat/completions`: the model name travels in the URL as
//! `/model/{id}/converse-stream`, and the reply is `application/vnd.amazon.eventstream` — length-prefixed frames with
//! CRC32 checksums, each carrying an `:event-type` header and a JSON payload. This module builds the body and parses
//! the frames; [`crate::provider`] maps the events onto its chunks.

use serde_json::{Map, Value, json};

use crate::config::Model;
use crate::provider::SYSTEM;

pub fn bearer_token(
    settings: &Value,
    configured: Option<&str>,
    ambient: Option<String>,
) -> Result<Option<String>, String> {
    let configured = settings.get("apiKey").and_then(Value::as_str).or(configured);
    match settings.get("auth").and_then(Value::as_str) {
        Some("sigv4") if configured.is_some() => Err("Amazon Bedrock SigV4 auth does not accept apiKey".into()),
        Some("sigv4") => Ok(None),
        None | Some("bearer") => {
            let token = configured.map(str::to_string).or(ambient);
            if settings["auth"] == "bearer" && token.is_none() {
                return Err("Amazon Bedrock bearer auth requires apiKey".into());
            }
            Ok(token)
        }
        Some(_) => Err("Amazon Bedrock auth must be bearer or sigv4".into()),
    }
}

/// The Converse request for a transcript, as `packages/ai/src/protocols/bedrock-converse.ts` builds it.
pub fn body(model: &Model, messages: &[Value], tools: Option<&Value>) -> Value {
    let mut system = messages
        .iter()
        .filter(|message| message["role"] == "system")
        .filter_map(|message| message["content"].as_str())
        .collect::<Vec<_>>();
    if system.is_empty() {
        system.push(SYSTEM);
    }
    let system =
        system.into_iter().filter(|text| !text.is_empty()).map(|text| json!({ "text": text })).collect::<Vec<_>>();
    let mut out: Vec<Value> = Vec::new();
    for message in messages {
        match message["role"].as_str().unwrap_or_default() {
            "assistant" => {
                let mut content: Vec<Value> = Vec::new();
                if let Some(text) = message["content"].as_str().filter(|text| !text.is_empty()) {
                    content.push(json!({ "text": text }));
                }
                let calls = message.get("tool_calls").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
                for call in calls {
                    let mut input = call["function"]["arguments"]
                        .as_str()
                        .and_then(|arguments| serde_json::from_str::<Value>(arguments).ok())
                        .unwrap_or_else(|| json!({}));
                    remove_empty_input_keys(&mut input);
                    content.push(json!({
                        "toolUse": {
                            "toolUseId": call["id"].as_str().unwrap_or_default(),
                            "name": call["function"]["name"].as_str().unwrap_or_default(),
                            "input": input,
                        }
                    }));
                }
                if !content.is_empty() {
                    out.push(json!({ "role": "assistant", "content": content }));
                }
            }
            "user" | "tool" => {
                let text = message["content"].as_str().unwrap_or_default();
                let block = if message["role"] == "user" {
                    json!({ "text": text })
                } else {
                    json!({
                        "toolResult": {
                            "toolUseId": message["tool_call_id"].as_str().unwrap_or_default(),
                            "content": [{ "text": text }],
                            "status": if message["is_error"] == true { "error" } else { "success" },
                        }
                    })
                };
                if let Some(blocks) =
                    out.last_mut().filter(|last| last["role"] == "user").and_then(|last| last["content"].as_array_mut())
                {
                    blocks.push(block);
                } else {
                    out.push(json!({ "role": "user", "content": [block] }));
                }
            }
            _ => {}
        }
    }
    let mut request = json!({
        "messages": out,
        "inferenceConfig": { "maxTokens": model.output.min(8_192) },
    });
    if !system.is_empty() {
        request["system"] = json!(system);
    }
    if let Some(declarations) = tools.and_then(tool_config) {
        request["toolConfig"] = declarations;
    }
    request
}

fn remove_empty_input_keys(input: &mut Value) {
    match input {
        Value::Object(fields) => {
            fields.remove("");
            fields.values_mut().for_each(remove_empty_input_keys);
        }
        Value::Array(items) => items.iter_mut().for_each(remove_empty_input_keys),
        _ => {}
    }
}

/// Converse's `toolConfig`, from the OpenAI-shaped tool definitions this port keeps.
fn tool_config(tools: &Value) -> Option<Value> {
    let tools = tools.as_array()?;
    let tools = tools
        .iter()
        .filter_map(|tool| {
            let function = tool.get("function").unwrap_or(tool);
            let name = function["name"].as_str()?;
            let mut spec = Map::new();
            spec.insert("name".into(), json!(name));
            if let Some(description) = function["description"].as_str() {
                spec.insert("description".into(), json!(description));
            }
            spec.insert(
                "inputSchema".into(),
                json!({ "json": function.get("parameters").cloned().unwrap_or_else(|| json!({ "type": "object" })) }),
            );
            Some(json!({ "toolSpec": Value::Object(spec) }))
        })
        .collect::<Vec<_>>();
    (!tools.is_empty()).then(|| json!({ "tools": tools }))
}

/// `/model/{id}/converse-stream` under the provider's endpoint, with the model id percent-encoded as `fetch`'s
/// template literal would encode it.
pub fn url(endpoint: &str, model: &str) -> String {
    let encoded = model
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (byte as char).to_string(),
            _ => format!("%{byte:02X}"),
        })
        .collect::<String>();
    crate::transport::with_path(endpoint, &format!("/model/{encoded}/converse-stream"))
}

/// One frame from the event stream.
#[derive(Debug, PartialEq)]
pub struct Event {
    /// The `:event-type` header (`messageStart`, `contentBlockDelta`, `metadata`, …).
    pub kind: String,
    pub payload: Value,
    /// The `:exception-type` header, when the frame reports an error instead of an event.
    pub exception: Option<String>,
}

/// An incremental parser for `application/vnd.amazon.eventstream`: bytes arrive in arbitrary chunks, and complete
/// frames are yielded as soon as they are buffered.
#[derive(Default)]
pub struct Frames {
    buffer: Vec<u8>,
}

impl Frames {
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Event>, String> {
        self.buffer.extend_from_slice(bytes);
        let mut events = Vec::new();
        let mut consumed = 0;
        loop {
            let frame = &self.buffer[consumed..];
            if frame.len() < 12 {
                break;
            }
            let prelude_crc = u32::from_be_bytes([frame[8], frame[9], frame[10], frame[11]]);
            if crc32(&frame[..8]) != prelude_crc {
                return Err("Bedrock event stream has an invalid prelude checksum".into());
            }
            let total = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
            let headers = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
            if total < 16 || headers > total - 16 {
                return Err("Bedrock event stream has invalid frame lengths".into());
            }
            if frame.len() < total {
                break;
            }
            let message_crc =
                u32::from_be_bytes([frame[total - 4], frame[total - 3], frame[total - 2], frame[total - 1]]);
            if crc32(&frame[..total - 4]) != message_crc {
                return Err("Bedrock event stream has an invalid message checksum".into());
            }
            let header_bytes = &frame[12..12 + headers];
            let payload = &frame[12 + headers..total - 4];
            events.push(event_from(header_bytes, payload)?);
            consumed += total;
        }
        if consumed > 0 {
            self.buffer.drain(..consumed);
        }
        Ok(events)
    }

    pub fn finish(&self) -> Result<(), String> {
        if self.buffer.is_empty() { Ok(()) } else { Err("Bedrock event stream ended with an incomplete frame".into()) }
    }
}

/// Reads one frame's headers and payload into an [`Event`].
fn event_from(headers: &[u8], payload: &[u8]) -> Result<Event, String> {
    let mut kind = String::new();
    let mut exception = None;
    let mut message_type = "";
    let mut error_code = "";
    let mut error_message = "";
    let mut i = 0;
    while i < headers.len() {
        let name_len = headers[i] as usize;
        if name_len == 0 || i + 1 + name_len >= headers.len() {
            return Err("Bedrock event stream has an incomplete header".into());
        }
        let name = std::str::from_utf8(&headers[i + 1..i + 1 + name_len])
            .map_err(|_| "Bedrock event stream has an invalid header name")?;
        i += 1 + name_len;
        let value_type = headers[i];
        i += 1;
        let (value, consumed) = header_value(value_type, &headers[i..])?;
        i += consumed;
        match name {
            ":event-type" => kind = value.to_string(),
            ":exception-type" => exception = Some(value.to_string()),
            ":message-type" => message_type = value,
            ":error-code" => error_code = value,
            ":error-message" => error_message = value,
            _ => {}
        }
    }
    if message_type == "error" {
        return Err(format!("Bedrock event stream error: {error_code}: {error_message}"));
    }
    if kind.is_empty() && exception.is_none() {
        return Err("Bedrock event stream is missing its event type".into());
    }
    let payload = if payload.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(payload).map_err(|error| format!("Bedrock event stream has invalid JSON: {error}"))?
    };
    Ok(Event { kind, payload, exception })
}

/// One header value and how many bytes it consumed. Only strings and byte arrays carry text here.
fn header_value(value_type: u8, bytes: &[u8]) -> Result<(&str, usize), String> {
    let consumed = match value_type {
        0 | 1 => 0,
        2..=5 => 1 << (value_type - 2),
        6 | 7 => {
            let length = bytes.get(..2).ok_or("Bedrock event stream has an incomplete header value")?;
            2 + u16::from_be_bytes([length[0], length[1]]) as usize
        }
        8 => 8,
        9 => 16,
        _ => return Err("Bedrock event stream has an unknown header type".into()),
    };
    let value = bytes.get(..consumed).ok_or("Bedrock event stream has an incomplete header value")?;
    let text = if value_type == 7 {
        std::str::from_utf8(&value[2..]).map_err(|_| "Bedrock event stream has an invalid string header")?
    } else {
        ""
    };
    Ok((text, consumed))
}

fn crc32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

/// Builds one frame, for tests and for the mock side of parity: headers as `(name, string value)`.
pub fn frame(headers: &[(&str, &str)], payload: &[u8]) -> Vec<u8> {
    let mut header_bytes = Vec::new();
    for (name, value) in headers {
        header_bytes.push(name.len() as u8);
        header_bytes.extend_from_slice(name.as_bytes());
        header_bytes.push(7);
        header_bytes.extend_from_slice(&(value.len() as u16).to_be_bytes());
        header_bytes.extend_from_slice(value.as_bytes());
    }
    let total = 12 + header_bytes.len() + payload.len() + 4;
    let mut frame = Vec::with_capacity(total);
    frame.extend_from_slice(&(total as u32).to_be_bytes());
    frame.extend_from_slice(&(header_bytes.len() as u32).to_be_bytes());
    let prelude_crc = crc32(&frame[..8]);
    frame.extend_from_slice(&prelude_crc.to_be_bytes());
    frame.extend_from_slice(&header_bytes);
    frame.extend_from_slice(payload);
    let message_crc = crc32(&frame);
    frame.extend_from_slice(&message_crc.to_be_bytes());
    frame
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_auth_precedence_and_explicit_modes() {
        let rows = [
            (json!({}), None, None, None),
            (json!({}), None, Some("ambient"), Some("ambient")),
            (json!({}), Some("stored"), Some("ambient"), Some("stored")),
            (json!({ "apiKey": "model" }), Some("stored"), Some("ambient"), Some("model")),
            (json!({ "auth": "sigv4" }), None, Some("ambient"), None),
            (json!({ "auth": "bearer" }), None, Some("ambient"), Some("ambient")),
            (json!({ "apiKey": "" }), None, Some("ambient"), Some("")),
        ];
        for (settings, configured, ambient, expected) in rows {
            assert_eq!(bearer_token(&settings, configured, ambient.map(str::to_string)).unwrap().as_deref(), expected);
        }
        assert!(bearer_token(&json!({ "auth": "bearer" }), None, None).is_err());
        assert!(bearer_token(&json!({ "auth": "sigv4", "apiKey": "key" }), None, None).is_err());
        assert!(bearer_token(&json!({ "auth": "sigv4" }), Some("stored"), None).is_err());
        assert!(bearer_token(&json!({ "auth": "unknown" }), None, None).is_err());
    }
    use crate::config::Model;

    fn model() -> Model {
        Model {
            id: "anthropic.claude".into(),
            name: "claude".into(),
            package: String::new(),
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
            output: 4_096,
            tools: true,
            input: vec!["text".into()],
            output_modalities: vec!["text".into()],
            reasoning: false,
            temperature: true,
            variants: Vec::new(),
            variant: None,
        }
    }

    #[test]
    fn the_body_uses_converse_blocks_system_and_tools() {
        let messages = vec![
            json!({ "role": "user", "content": "hi" }),
            json!({ "role": "assistant", "content": "checking", "tool_calls": [
                { "id": "t1", "function": { "name": "read", "arguments": "{\"path\":\"a\"}" } }
            ] }),
            json!({ "role": "tool", "tool_call_id": "t1", "content": "body" }),
        ];
        let tools = json!([{ "type": "function", "function": {
            "name": "read", "description": "Read a file", "parameters": { "type": "object", "properties": {} }
        } }]);
        let body = body(&model(), &messages, Some(&tools));
        assert_eq!(body["system"], json!([{ "text": SYSTEM }]));
        assert_eq!(body["messages"][0], json!({ "role": "user", "content": [{ "text": "hi" }] }));
        assert_eq!(
            body["messages"][1]["content"][1],
            json!({ "toolUse": { "toolUseId": "t1", "name": "read", "input": { "path": "a" } } })
        );
        assert_eq!(
            body["messages"][2]["content"][0],
            json!({ "toolResult": { "toolUseId": "t1", "content": [{ "text": "body" }], "status": "success" } })
        );
        assert_eq!(body["inferenceConfig"]["maxTokens"], 4_096);
        assert_eq!(body["toolConfig"]["tools"][0]["toolSpec"]["name"], "read");
        assert_eq!(body["toolConfig"]["tools"][0]["toolSpec"]["inputSchema"]["json"]["type"], "object");
    }

    #[test]
    fn adjacent_user_and_tool_results_keep_their_order_in_one_message() {
        let messages = [
            json!({ "role": "user", "content": "first" }),
            json!({ "role": "user", "content": "second" }),
            json!({ "role": "assistant", "content": "checking", "tool_calls": [
                { "id": "t1", "function": { "name": "read", "arguments": "{}" } },
                { "id": "t2", "function": { "name": "list", "arguments": "{}" } }
            ] }),
            json!({ "role": "tool", "tool_call_id": "t1", "content": "file" }),
            json!({ "role": "tool", "tool_call_id": "t2", "content": "directory" }),
            json!({ "role": "user", "content": "also check this" }),
        ];
        let request = body(&model(), &messages, None);
        assert_eq!(request["messages"].as_array().unwrap().len(), 3);
        assert_eq!(
            request["messages"][0],
            json!({
                "role": "user", "content": [{ "text": "first" }, { "text": "second" }],
            })
        );
        assert_eq!(
            request["messages"][2],
            json!({
                "role": "user", "content": [
                    { "toolResult": { "toolUseId": "t1", "content": [{ "text": "file" }], "status": "success" } },
                    { "toolResult": { "toolUseId": "t2", "content": [{ "text": "directory" }], "status": "success" } },
                    { "text": "also check this" },
                ],
            })
        );
    }

    #[test]
    fn outbound_tool_inputs_drop_empty_keys_recursively_without_changing_history() {
        let input = json!({
            "path": "file.ts",
            "edits": [
                { "oldText": "a", "newText": "b", "": "" }, null, true, 7, "text",
                ["kept", { "": false, "nested": { "": null, "value": "ok" } }]
            ],
            "nested": { "": "drop", "empty": {}, "onlyEmpty": { "": 1 } },
            " ": "preserve whitespace key",
            "": "drop"
        });
        let messages = [json!({ "role": "assistant", "tool_calls": [
            { "id": "tool_1", "function": { "name": "edit", "arguments": input.to_string() } },
            { "id": "tool_empty_key", "function": { "name": "first", "arguments": "{\"\":{\"value\":true}}" } },
            { "id": "tool_empty_object", "function": { "name": "second", "arguments": "{}" } }
        ] })];
        let original = messages.clone();
        let request = body(&model(), &messages, None);
        assert_eq!(
            request["messages"][0]["content"][0]["toolUse"]["input"],
            json!({
                "path": "file.ts",
                "edits": [
                    { "oldText": "a", "newText": "b" }, null, true, 7, "text",
                    ["kept", { "nested": { "value": "ok" } }]
                ],
                "nested": { "empty": {}, "onlyEmpty": {} },
                " ": "preserve whitespace key"
            })
        );
        assert_eq!(request["messages"][0]["content"][1]["toolUse"]["input"], json!({}));
        assert_eq!(request["messages"][0]["content"][2]["toolUse"]["input"], json!({}));
        assert_eq!(messages, original);
    }

    #[test]
    fn urls_encode_the_model_id_as_a_path_segment() {
        assert_eq!(
            url("https://bedrock-runtime.eu-west-1.amazonaws.com/", "eu.amazon.nova-lite-v1:0"),
            "https://bedrock-runtime.eu-west-1.amazonaws.com/model/eu.amazon.nova-lite-v1%3A0/converse-stream"
        );
        assert_eq!(
            url("https://example.com/prefix?gateway=1#fragment", "arn:aws:bedrock:us-east-1:123:inference-profile/a"),
            "https://example.com/prefix/model/arn%3Aaws%3Abedrock%3Aus-east-1%3A123%3Ainference-profile%2Fa/converse-stream?gateway=1"
        );
    }

    #[test]
    fn every_system_instruction_reaches_converse() {
        let messages = [
            json!({ "role": "system", "content": SYSTEM }),
            json!({ "role": "user", "content": "hello" }),
            json!({ "role": "system", "content": "Session instructions: preserve the source files" }),
        ];
        let request = body(&model(), &messages, None);
        assert_eq!(
            request["system"],
            json!([
                { "text": SYSTEM },
                { "text": "Session instructions: preserve the source files" },
            ])
        );
        let empty = body(&model(), &[json!({ "role": "system", "content": "" })], None);
        assert!(empty.get("system").is_none());
    }

    #[test]
    fn frames_reassemble_across_arbitrary_chunk_boundaries() {
        let stream = [
            frame(
                &[(":event-type", "messageStart"), (":content-type", "application/json")],
                br#"{"role":"assistant"}"#,
            ),
            frame(&[(":event-type", "contentBlockDelta")], br#"{"contentBlockIndex":0,"delta":{"text":"he"}}"#),
            frame(&[(":event-type", "contentBlockDelta")], br#"{"contentBlockIndex":0,"delta":{"text":"llo"}}"#),
            frame(&[(":event-type", "metadata")], br#"{"usage":{"inputTokens":4,"outputTokens":2}}"#),
            frame(&[(":event-type", "messageStop")], b"{}"),
        ]
        .concat();
        for chunk_size in [1usize, 3, 7, 64, stream.len()] {
            let mut frames = Frames::default();
            let mut events = Vec::new();
            for chunk in stream.chunks(chunk_size) {
                events.extend(frames.push(chunk).unwrap());
            }
            frames.finish().unwrap();
            let payloads = events
                .iter()
                .map(|event| {
                    (
                        event.kind.as_str(),
                        event.payload["delta"]["text"]
                            .as_str()
                            .or_else(|| event.payload["usage"]["inputTokens"].as_i64().map(|_| "usage")),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(
                payloads,
                vec![
                    ("messageStart", None),
                    ("contentBlockDelta", Some("he")),
                    ("contentBlockDelta", Some("llo")),
                    ("metadata", Some("usage")),
                    ("messageStop", None),
                ],
                "chunk size {chunk_size}"
            );
        }
    }

    #[test]
    fn a_corrupted_frame_terminates_the_stream() {
        let mut broken = frame(&[(":event-type", "contentBlockDelta")], br#"{"delta":{"text":"bad"}}"#);
        broken[15] ^= 0xff;
        let good = frame(&[(":event-type", "contentBlockDelta")], br#"{"delta":{"text":"ok"}}"#);
        let stream = [broken, good].concat();
        assert!(Frames::default().push(&stream).unwrap_err().contains("message checksum"));
    }

    #[test]
    fn exception_frames_name_their_type() {
        let stream = frame(
            &[(":message-type", "exception"), (":exception-type", "throttlingException")],
            br#"{"message":"slow down"}"#,
        );
        let events = Frames::default().push(&stream).unwrap();
        assert_eq!(events[0].exception.as_deref(), Some("throttlingException"));
        assert_eq!(events[0].payload["message"], "slow down");
    }

    #[test]
    fn invalid_preludes_are_rejected_before_buffering_the_declared_frame() {
        let mut bytes = frame(&[(":event-type", "messageStart")], b"{}");
        bytes[..4].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(Frames::default().push(&bytes[..12]).unwrap_err().contains("prelude checksum"));
        for (total, headers) in [(15u32, 0u32), (16, 1), (32, u32::MAX)] {
            let mut prelude = Vec::new();
            prelude.extend_from_slice(&total.to_be_bytes());
            prelude.extend_from_slice(&headers.to_be_bytes());
            let checksum = crc32(&prelude);
            prelude.extend_from_slice(&checksum.to_be_bytes());
            assert!(Frames::default().push(&prelude).unwrap_err().contains("frame lengths"));
        }
    }

    #[test]
    fn truncated_frames_headers_and_invalid_json_are_errors() {
        let bytes = frame(&[(":event-type", "messageStart")], b"{}");
        for length in 1..bytes.len() {
            let mut frames = Frames::default();
            assert!(frames.push(&bytes[..length]).unwrap().is_empty());
            assert!(frames.finish().unwrap_err().contains("incomplete frame"));
        }
        for headers in [&[4, b'a'][..], &[1, b'a', 7, 0, 4, b'b'], &[1, b'a', 5, 0], &[1, b'a', 10]] {
            assert!(event_from(headers, b"{}").is_err());
        }
        for value_type in 0..=9 {
            let bytes = [0u8; 18];
            assert!(header_value(value_type, &bytes).is_ok());
        }
        let bytes = frame(&[(":event-type", "messageStart")], b"{");
        assert!(Frames::default().push(&bytes).unwrap_err().contains("invalid JSON"));
    }

    #[test]
    fn service_error_headers_are_reported_without_a_json_body() {
        let bytes = frame(
            &[(":message-type", "error"), (":error-code", "InternalFailure"), (":error-message", "try again")],
            b"",
        );
        assert!(Frames::default().push(&bytes).unwrap_err().contains("InternalFailure: try again"));
    }
}
