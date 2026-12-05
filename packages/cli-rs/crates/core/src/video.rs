//! Video providers besides xAI: OpenRouter, MiniMax (H3 and Hailuo), Google Interactions and Seedance (Volcengine
//! Ark / BytePlus). Each is a queued job: submit returns a token, and polling returns running, completed (a URL or
//! inline bytes) or a failure reason. The server owns job storage and blob materialization.

use serde_json::{Map, Value, json};

use crate::{Model, Provider};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Xai,
    OpenRouter,
    MinimaxH3,
    MinimaxHailuo,
    GoogleInteractions,
    Seedance,
}

impl Protocol {
    pub fn name(self) -> &'static str {
        match self {
            Protocol::Xai => "xai",
            Protocol::OpenRouter => "openrouter",
            Protocol::MinimaxH3 => "minimax-h3",
            Protocol::MinimaxHailuo => "minimax-hailuo",
            Protocol::GoogleInteractions => "google-interactions",
            Protocol::Seedance => "seedance",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "xai" => Protocol::Xai,
            "openrouter" => Protocol::OpenRouter,
            "minimax-h3" => Protocol::MinimaxH3,
            "minimax-hailuo" => Protocol::MinimaxHailuo,
            "google-interactions" => Protocol::GoogleInteractions,
            "seedance" => Protocol::Seedance,
            _ => return None,
        })
    }
}

pub enum Poll {
    Running,
    Completed { url: Option<String>, data: Option<(String, Vec<u8>)> },
    Failed { reason: &'static str, message: String },
    Cancelled,
}

/// Picks the protocol a configured provider and video model speak.
pub fn protocol(provider: &Provider, model: &Model) -> Option<Protocol> {
    let package = provider.package.to_lowercase();
    let base = provider.base_url.to_lowercase();
    if package.contains("xai") || base.contains("x.ai") {
        return Some(Protocol::Xai);
    }
    if package.contains("openrouter") || base.contains("openrouter.ai") {
        return Some(Protocol::OpenRouter);
    }
    if package.contains("minimax") || base.contains("minimax") {
        return Some(if is_hailuo(&model.id) { Protocol::MinimaxHailuo } else { Protocol::MinimaxH3 });
    }
    if package.contains("volcengine") || package.contains("byteplus") || base.contains("ark.") {
        return Some(Protocol::Seedance);
    }
    if package.contains("google") || base.contains("generativelanguage") || base.contains("aiplatform") {
        return Some(Protocol::GoogleInteractions);
    }
    None
}

/// MiniMax's legacy v1 API serves Hailuo and the `*-01` models; everything newer is v2.
pub fn is_hailuo(model: &str) -> bool {
    let model = model.to_lowercase();
    model.starts_with("minimax-hailuo-")
        || model.starts_with("t2v-01")
        || model.starts_with("i2v-01")
        || model.starts_with("s2v-01")
        || model.starts_with("video-01")
}

fn media_url(file: &Value) -> Option<String> {
    if let Some(url) = file.get("url").and_then(Value::as_str) {
        return Some(url.to_string());
    }
    let data = file.get("data").and_then(Value::as_str)?;
    let mime = file.get("mime").and_then(Value::as_str)?;
    Some(format!("data:{mime};base64,{data}"))
}

fn seconds(input: &Value) -> Option<f64> {
    input.get("duration").and_then(Value::as_f64).filter(|duration| *duration > 0.0)
}

fn media_item(file: &Value, kind: &str, role: &str) -> Value {
    let url = media_url(file).unwrap_or_default();
    match kind {
        "video" => json!({ "type": "video_url", "video_url": { "url": url }, "role": role }),
        "audio" => json!({ "type": "audio_url", "audio_url": { "url": url }, "role": role }),
        _ => json!({ "type": "image_url", "image_url": { "url": url }, "role": role }),
    }
}

fn reference_kind(file: &Value) -> &'static str {
    match file.get("mime").and_then(Value::as_str).unwrap_or_default() {
        mime if mime.starts_with("video/") => "video",
        mime if mime.starts_with("audio/") => "audio",
        _ => "image",
    }
}

fn references(input: &Value) -> Vec<Value> {
    input.get("references").and_then(Value::as_array).cloned().unwrap_or_default()
}

fn upper_resolution(input: &Value) -> Option<String> {
    input.get("resolution").and_then(Value::as_str).map(str::to_uppercase)
}

fn aspect(input: &Value) -> Option<String> {
    input.get("aspect").and_then(Value::as_str).filter(|aspect| *aspect != "auto").map(str::to_string)
}

/// The submit body for a protocol, before provider-native variant fields are merged.
pub fn body(protocol: Protocol, model: &Model, input: &Value) -> Result<Value, String> {
    let prompt = input.get("prompt").and_then(Value::as_str).unwrap_or_default();
    let start = input.get("start").filter(|file| file.is_object());
    let end = input.get("end").filter(|file| file.is_object());
    let mut body = match protocol {
        Protocol::Xai => {
            let mut body = json!({ "model": model.id, "prompt": prompt });
            if let Some(file) = start {
                body["image"] = json!({ "url": media_url(file).unwrap_or_default() });
            }
            if let Some(file) = end {
                body["last_frame"] = json!({ "url": media_url(file).unwrap_or_default() });
            }
            let images: Vec<Value> = references(input)
                .iter()
                .filter(|file| reference_kind(file) == "image")
                .map(|file| json!({ "url": media_url(file).unwrap_or_default() }))
                .collect();
            if !images.is_empty() {
                body["reference_images"] = json!(images);
            }
            if let Some(duration) = seconds(input) {
                body["duration"] = if duration.fract() == 0.0 { json!(duration as i64) } else { json!(duration) };
            }
            if let Some(aspect) = aspect(input) {
                body["aspect_ratio"] = json!(aspect);
            }
            if let Some(resolution) = input.get("resolution").and_then(Value::as_str) {
                body["resolution"] = json!(resolution);
            }
            if let Some(sound) = input.get("sound").and_then(Value::as_bool) {
                body["generate_audio"] = json!(sound);
            }
            body
        }
        Protocol::OpenRouter => {
            let mut frames = Vec::new();
            if let Some(file) = start {
                frames.push(json!({
                    "type": "image_url",
                    "image_url": { "url": media_url(file).unwrap_or_default() },
                    "frame_type": "first_frame"
                }));
            }
            if let Some(file) = end {
                frames.push(json!({
                    "type": "image_url",
                    "image_url": { "url": media_url(file).unwrap_or_default() },
                    "frame_type": "last_frame"
                }));
            }
            let inputs: Vec<Value> = references(input)
                .iter()
                .map(|file| {
                    let url = media_url(file).unwrap_or_default();
                    match reference_kind(file) {
                        "video" => json!({ "type": "video_url", "video_url": { "url": url } }),
                        "audio" => json!({ "type": "audio_url", "audio_url": { "url": url } }),
                        _ => json!({ "type": "image_url", "image_url": { "url": url } }),
                    }
                })
                .collect();
            let mut body = json!({ "model": model.id, "prompt": prompt });
            if !frames.is_empty() {
                body["frame_images"] = json!(frames);
            }
            if !inputs.is_empty() {
                body["input_references"] = json!(inputs);
            }
            if let Some(duration) = seconds(input) {
                body["duration"] = json!(duration);
            }
            if let Some(aspect) = aspect(input) {
                body["aspect_ratio"] = json!(aspect);
            }
            if let Some(resolution) = input.get("resolution").and_then(Value::as_str) {
                body["resolution"] = json!(if resolution.len() == 2 && resolution.ends_with('k') {
                    resolution.to_uppercase()
                } else {
                    resolution.to_string()
                });
            }
            if let Some(sound) = input.get("sound").and_then(Value::as_bool) {
                body["generate_audio"] = json!(sound);
            }
            body
        }
        Protocol::MinimaxH3 => {
            let mut content = vec![json!({ "type": "text", "text": prompt })];
            if let Some(file) = start {
                content.push(media_item(file, "image", "first_frame"));
            }
            if let Some(file) = end {
                content.push(media_item(file, "image", "last_frame"));
            }
            for file in references(input) {
                let kind = reference_kind(&file);
                content.push(media_item(
                    &file,
                    kind,
                    match kind {
                        "video" => "reference_video",
                        "audio" => "reference_audio",
                        _ => "reference_image",
                    },
                ));
            }
            let ratio = if content.len() == 1 {
                Some(aspect(input).unwrap_or_else(|| "16:9".to_string()))
            } else if input.get("aspect").and_then(Value::as_str) == Some("auto") {
                Some("adaptive".to_string())
            } else {
                aspect(input)
            };
            let mut body = json!({ "model": model.id, "content": content });
            if let Some(resolution) = upper_resolution(input) {
                body["resolution"] = json!(resolution);
            }
            if let Some(duration) = seconds(input) {
                body["duration"] = json!(duration);
            }
            if let Some(ratio) = ratio {
                body["ratio"] = json!(ratio);
            }
            body
        }
        Protocol::MinimaxHailuo => {
            if input.get("aspect").and_then(Value::as_str).is_some_and(|aspect| aspect != "auto") {
                return Err("MiniMax Hailuo has no aspect ratio input".to_string());
            }
            if references(input).iter().any(|file| reference_kind(file) != "image") {
                return Err("MiniMax Hailuo takes only image references".to_string());
            }
            let mut body = json!({ "model": model.id, "prompt": prompt });
            if let Some(file) = start {
                body["first_frame_image"] = json!(media_url(file).unwrap_or_default());
            }
            if let Some(file) = end {
                body["last_frame_image"] = json!(media_url(file).unwrap_or_default());
            }
            let subjects: Vec<Value> = references(input)
                .iter()
                .map(|file| json!({ "type": "character", "image": [media_url(file).unwrap_or_default()] }))
                .collect();
            if !subjects.is_empty() {
                body["subject_reference"] = json!(subjects);
            }
            if let Some(duration) = seconds(input) {
                body["duration"] = json!(duration);
            }
            if let Some(resolution) = upper_resolution(input) {
                body["resolution"] = json!(resolution);
            }
            body
        }
        Protocol::GoogleInteractions => {
            if end.is_some() && start.is_none() {
                return Err("Google Interactions reads a lone image as the start frame; send start too".to_string());
            }
            let mut media = Vec::new();
            for file in [start, end].into_iter().flatten().chain(references(input).iter()) {
                let mime = file.get("mime").and_then(Value::as_str).unwrap_or("image/png");
                if let Some(data) = file.get("data").and_then(Value::as_str) {
                    media.push(json!({ "type": "image", "data": data, "mime_type": mime }));
                } else if let Some(url) = file.get("url").and_then(Value::as_str) {
                    media.push(json!({ "type": "image", "uri": url, "mime_type": mime }));
                }
            }
            media.push(json!({ "type": "text", "text": prompt }));
            let frames = start.is_some() || end.is_some();
            let references = !references(input).is_empty();
            let task = if frames && !references {
                Some("image_to_video")
            } else if references && !frames {
                Some("reference_to_video")
            } else {
                None
            };
            let mut response_format = Map::new();
            if let Some(aspect) = aspect(input) {
                response_format.insert("aspect_ratio".to_string(), json!(aspect));
            }
            if let Some(resolution) = input.get("resolution").and_then(Value::as_str) {
                response_format.insert("resolution".to_string(), json!(resolution.to_lowercase()));
            }
            if let Some(duration) = seconds(input) {
                response_format.insert("duration".to_string(), json!(format!("{duration}s")));
            }
            let mut body = json!({
                "model": model.id,
                "input": media,
                "background": true,
            });
            if !response_format.is_empty() {
                response_format.insert("type".to_string(), json!("video"));
                body["response_format"] = Value::Object(response_format);
            }
            if let Some(task) = task {
                body["generation_config"] = json!({ "video_config": { "task": task } });
            }
            body
        }
        Protocol::Seedance => {
            let mut content = Vec::new();
            if !prompt.is_empty() {
                content.push(json!({ "type": "text", "text": prompt }));
            }
            for (file, role) in [(start, "first_frame"), (end, "last_frame")] {
                if let Some(file) = file {
                    content.push(json!({
                        "type": "image_url",
                        "image_url": { "url": media_url(file).unwrap_or_default() },
                        "role": role
                    }));
                }
            }
            for file in references(input) {
                let kind = reference_kind(&file);
                let role = match kind {
                    "video" => "reference_video",
                    "audio" => "reference_audio",
                    _ => "reference_image",
                };
                content.push(media_item(&file, kind, role));
            }
            let mut body = json!({ "model": model.id, "content": content });
            if let Some(duration) = seconds(input) {
                body["duration"] = json!(duration);
            }
            if let Some(aspect) = aspect(input) {
                body["ratio"] = json!(aspect);
            } else if input.get("aspect").and_then(Value::as_str) == Some("auto") {
                body["ratio"] = json!("adaptive");
            }
            if let Some(resolution) = input.get("resolution").and_then(Value::as_str) {
                body["resolution"] = json!(resolution);
            }
            if let Some(sound) = input.get("sound").and_then(Value::as_bool) {
                body["generate_audio"] = json!(sound);
            }
            body
        }
    };
    if let Some(object) = body.as_object_mut() {
        *object = crate::config::merge_records(object, &model.body);
    }
    if let Some(variant) = &model.variant
        && let Some(object) = body.as_object_mut()
    {
        object.extend(variant.body.clone());
    }
    Ok(body)
}

/// Where a protocol submits and polls, relative to the provider's base URL.
pub fn paths(protocol: Protocol) -> (&'static str, &'static str) {
    match protocol {
        Protocol::Xai => ("/videos/generations", "/videos/{token}"),
        Protocol::OpenRouter => ("/videos", "/videos/{token}"),
        Protocol::MinimaxH3 => ("/v2/video_generation", "/v2/query/video_generation/{token}"),
        Protocol::MinimaxHailuo => ("/v1/video_generation", "/v1/query/video_generation?task_id={token}"),
        Protocol::GoogleInteractions => ("/interactions", "/interactions/{token}"),
        Protocol::Seedance => ("/contents/generations/tasks", "/contents/generations/tasks/{token}"),
    }
}

/// The token of a successful submit response.
pub fn token(protocol: Protocol, response: &Value) -> Result<String, String> {
    let field = match protocol {
        Protocol::Xai => "request_id",
        Protocol::OpenRouter | Protocol::Seedance | Protocol::GoogleInteractions => "id",
        Protocol::MinimaxH3 | Protocol::MinimaxHailuo => "task_id",
    };
    if let Some(code) = response["base_resp"]["status_code"].as_i64()
        && code != 0
    {
        return Err(response["base_resp"]["status_msg"].as_str().unwrap_or("MiniMax refused the task").to_string());
    }
    response[field]
        .as_str()
        .filter(|token| !token.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("Video provider returned no {field}"))
}

/// Reads a poll document into a normalized state. History reads (Hailuo's file lookup) are done by the caller.
pub fn decode(protocol: Protocol, document: &Value) -> Poll {
    match protocol {
        Protocol::Xai => match document["status"].as_str().unwrap_or_default() {
            "pending" | "processing" | "running" => Poll::Running,
            "done" | "completed" => match document["video"]["url"].as_str() {
                Some(url) => Poll::Completed { url: Some(url.to_string()), data: None },
                None => Poll::Failed { reason: "failed", message: "Video provider returned no video".to_string() },
            },
            "failed" | "expired" => Poll::Failed {
                reason: if document["status"] == json!("expired") { "expired" } else { "failed" },
                message: document["error"]["message"].as_str().unwrap_or("Video generation failed").to_string(),
            },
            other => {
                Poll::Failed { reason: "failed", message: format!("Video provider returned unknown status: {other}") }
            }
        },
        Protocol::OpenRouter => match document["status"].as_str().unwrap_or_default() {
            "pending" | "in_progress" => Poll::Running,
            "completed" => {
                match document["unsigned_urls"].as_array().and_then(|urls| urls.first()).and_then(Value::as_str) {
                    Some(url) => Poll::Completed { url: Some(url.to_string()), data: None },
                    None => Poll::Failed {
                        reason: "failed",
                        message: "OpenRouter completed without a video URL".to_string(),
                    },
                }
            }
            "failed" => Poll::Failed {
                reason: "failed",
                message: match document["error"].as_str() {
                    Some(error) => format!("OpenRouter generation failed: {error}"),
                    None => "OpenRouter generation failed".to_string(),
                },
            },
            "cancelled" | "expired" => Poll::Cancelled,
            other => Poll::Failed { reason: "failed", message: format!("OpenRouter returned unknown status: {other}") },
        },
        Protocol::MinimaxH3 => {
            let task = document.get("task").filter(|task| task.is_object()).unwrap_or(document);
            match task["status"].as_str().unwrap_or_default() {
                "queued" | "running" => Poll::Running,
                "succeeded" => match task["content"]["url"].as_str() {
                    Some(url) => Poll::Completed { url: Some(url.to_string()), data: None },
                    None => {
                        Poll::Failed { reason: "failed", message: "MiniMax completed without a video URL".to_string() }
                    }
                },
                "failed" => Poll::Failed {
                    reason: "failed",
                    message: match task["error"]["message"].as_str() {
                        Some(message) => format!("MiniMax generation failed: {message}"),
                        None => "MiniMax generation failed".to_string(),
                    },
                },
                "cancelled" => Poll::Cancelled,
                other => {
                    Poll::Failed { reason: "failed", message: format!("MiniMax returned unknown status: {other}") }
                }
            }
        }
        Protocol::MinimaxHailuo => match document["status"].as_str().unwrap_or_default() {
            "Preparing" | "Queueing" | "Processing" => Poll::Running,
            "Fail" => Poll::Failed {
                reason: "failed",
                message: document["base_resp"]["status_msg"]
                    .as_str()
                    .unwrap_or("MiniMax Hailuo generation failed")
                    .to_string(),
            },
            _ => Poll::Running,
        },
        Protocol::GoogleInteractions => match document["status"].as_str().unwrap_or_default() {
            "in_progress" | "requires_action" | "requires_continuation" => Poll::Running,
            "completed" | "incomplete" => {
                let contents: Vec<&Value> = document["steps"]
                    .as_array()
                    .map(|steps| {
                        steps
                            .iter()
                            .filter(|step| step["type"] == json!("model_output"))
                            .filter_map(|step| step["content"].as_array())
                            .flatten()
                            .collect()
                    })
                    .unwrap_or_default();
                for content in contents {
                    if content["type"] != json!("video") {
                        continue;
                    }
                    if let Some(data) = content["data"].as_str() {
                        use base64::Engine;
                        if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(data) {
                            let mime = content["mime_type"].as_str().unwrap_or("video/mp4").to_string();
                            return Poll::Completed { url: None, data: Some((mime, bytes)) };
                        }
                    }
                    if let Some(uri) = content["uri"].as_str() {
                        return Poll::Completed { url: Some(uri.to_string()), data: None };
                    }
                }
                Poll::Failed { reason: "failed", message: "Google returned no video".to_string() }
            }
            "failed" => Poll::Failed {
                reason: "failed",
                message: match document["errors"].as_array().and_then(|errors| errors.first()) {
                    Some(error) => {
                        format!("Google generation failed: {}", error["message"].as_str().unwrap_or("provider error"))
                    }
                    None => "Google generation failed".to_string(),
                },
            },
            "cancelled" => Poll::Cancelled,
            other => Poll::Failed { reason: "failed", message: format!("Google returned unknown status: {other}") },
        },
        Protocol::Seedance => match document["status"].as_str().unwrap_or_default() {
            "queued" | "running" => Poll::Running,
            "succeeded" => match document["content"]["video_url"].as_str() {
                Some(url) => Poll::Completed { url: Some(url.to_string()), data: None },
                None => {
                    Poll::Failed { reason: "failed", message: "Seedance completed without a video URL".to_string() }
                }
            },
            "failed" => Poll::Failed {
                reason: "failed",
                message: match document["error"]["message"].as_str() {
                    Some(message) => format!("Seedance generation failed: {message}"),
                    None => "Seedance generation failed".to_string(),
                },
            },
            "cancelled" | "expired" => Poll::Cancelled,
            other => Poll::Failed { reason: "failed", message: format!("Seedance returned unknown status: {other}") },
        },
    }
}

/// A Hailuo task names a file; its download URL takes a second lookup.
pub fn hailuo_file(document: &Value) -> Option<String> {
    if document["status"] != json!("Success") {
        return None;
    }
    document["file_id"].as_str().filter(|file| !file.is_empty()).map(str::to_string)
}

pub fn hailuo_download(document: &Value) -> Option<String> {
    document["file"]["download_url"].as_str().map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Model, Variant};

    fn model(id: &str) -> Model {
        Model {
            id: id.to_string(),
            name: id.to_string(),
            package: String::new(),
            headers: Vec::new(),
            body: Default::default(),
            settings: None,
            model_type: "video".to_string(),
            family: None,
            status: "active".to_string(),
            released: 0,
            cost: serde_json::json!([]),
            compatibility: None,
            context: 0,
            input_limit: None,
            output: 0,
            tools: false,
            input: Vec::new(),
            output_modalities: Vec::new(),
            reasoning: false,
            temperature: false,
            variants: Vec::<Variant>::new(),
            variant: None,
        }
    }

    fn provider(package: &str, base_url: &str) -> Provider {
        Provider {
            id: package.to_string(),
            name: package.to_string(),
            package: package.to_string(),
            headers: Vec::new(),
            body: Default::default(),
            base_url: base_url.to_string(),
            api_key: None,
            settings: serde_json::Value::Null,
            models: Vec::new(),
        }
    }

    #[test]
    fn providers_are_routed_to_their_protocols() {
        assert_eq!(
            protocol(&provider("@opencode/ai/providers/xai", "https://api.x.ai/v1"), &model("grok-video")),
            Some(Protocol::Xai)
        );
        assert_eq!(
            protocol(
                &provider("@opencode/ai/providers/openrouter/videos", "https://openrouter.ai/api/v1"),
                &model("google/veo")
            ),
            Some(Protocol::OpenRouter)
        );
        assert_eq!(
            protocol(
                &provider("@opencode/ai/providers/minimax/videos", "https://api.minimax.io"),
                &model("minimax-h3")
            ),
            Some(Protocol::MinimaxH3)
        );
        assert_eq!(
            protocol(
                &provider("@opencode/ai/providers/minimax/videos", "https://api.minimax.io"),
                &model("minimax-hailuo-02")
            ),
            Some(Protocol::MinimaxHailuo)
        );
        assert_eq!(
            protocol(
                &provider("@opencode/ai/providers/volcengine/videos", "https://ark.cn-beijing.volces.com/api/v3"),
                &model("seedance-1")
            ),
            Some(Protocol::Seedance)
        );
        assert_eq!(
            protocol(
                &provider("@opencode/ai/providers/google/videos", "https://generativelanguage.googleapis.com/v1beta"),
                &model("omni")
            ),
            Some(Protocol::GoogleInteractions)
        );
        assert_eq!(
            protocol(&provider("@opencode/ai/providers/openai", "https://api.openai.com/v1"), &model("sora")),
            None
        );
    }

    #[test]
    fn openrouter_bodies_carry_frames_references_and_upper_case_resolutions() {
        let input = json!({
            "prompt": "a garden",
            "start": { "data": "AAA", "mime": "image/png" },
            "end": { "url": "https://example.com/end.png" },
            "references": [{ "url": "https://example.com/ref.mp4", "mime": "video/mp4" }],
            "duration": 8.0,
            "aspect": "16:9",
            "resolution": "2k",
            "sound": true
        });
        let request = body(Protocol::OpenRouter, &model("google/veo"), &input).unwrap();
        assert_eq!(request["prompt"], "a garden");
        assert_eq!(request["frame_images"][0]["frame_type"], "first_frame");
        assert_eq!(request["frame_images"][0]["image_url"]["url"], "data:image/png;base64,AAA");
        assert_eq!(request["frame_images"][1]["frame_type"], "last_frame");
        assert_eq!(request["input_references"][0]["type"], "video_url");
        assert_eq!(request["duration"], 8.0);
        assert_eq!(request["resolution"], "2K");
        assert_eq!(request["generate_audio"], true);
    }

    #[test]
    fn minimax_h3_puts_everything_in_content_and_defaults_text_only_to_sixteen_by_nine() {
        let request = body(Protocol::MinimaxH3, &model("minimax-h3"), &json!({ "prompt": "sea" })).unwrap();
        assert_eq!(request["content"], json!([{ "type": "text", "text": "sea" }]));
        assert_eq!(request["ratio"], "16:9");
        assert!(request.get("resolution").is_none());
        let with_frame = body(
            Protocol::MinimaxH3,
            &model("minimax-h3"),
            &json!({ "prompt": "sea", "start": { "url": "https://example.com/a.png" }, "aspect": "auto", "resolution": "720p" }),
        )
        .unwrap();
        assert_eq!(with_frame["ratio"], "adaptive");
        assert_eq!(with_frame["resolution"], "720P");
        assert_eq!(with_frame["content"][1]["image_url"]["url"], "https://example.com/a.png");
        assert_eq!(with_frame["content"][1]["role"], "first_frame");
    }

    #[test]
    fn hailuo_rejects_what_its_api_cannot_express() {
        let error =
            body(Protocol::MinimaxHailuo, &model("minimax-hailuo-02"), &json!({ "prompt": "x", "aspect": "16:9" }));
        assert!(matches!(error, Err(message) if message.contains("aspect")));
        let error = body(
            Protocol::MinimaxHailuo,
            &model("minimax-hailuo-02"),
            &json!({ "prompt": "x", "references": [{ "url": "https://example.com/a.mp4", "mime": "video/mp4" }] }),
        );
        assert!(matches!(error, Err(message) if message.contains("image")));
        let request = body(
            Protocol::MinimaxHailuo,
            &model("minimax-hailuo-02"),
            &json!({ "prompt": "x", "start": { "url": "https://example.com/a.png" }, "resolution": "1080p" }),
        )
        .unwrap();
        assert_eq!(request["first_frame_image"], "https://example.com/a.png");
        assert_eq!(request["resolution"], "1080P");
    }

    #[test]
    fn google_bodies_use_response_format_and_task_hints() {
        let request = body(
            Protocol::GoogleInteractions,
            &model("omni"),
            &json!({ "prompt": "a kite", "start": { "data": "AAA", "mime": "image/png" }, "duration": 8.0, "resolution": "720p" }),
        )
        .unwrap();
        assert_eq!(request["background"], true);
        assert_eq!(request["response_format"]["type"], "video");
        assert_eq!(request["response_format"]["duration"], "8s");
        assert_eq!(request["response_format"]["resolution"], "720p");
        assert_eq!(request["generation_config"]["video_config"]["task"], "image_to_video");
        assert_eq!(request["input"][0]["type"], "image");
        assert_eq!(request["input"][1]["text"], "a kite");
        let error = body(
            Protocol::GoogleInteractions,
            &model("omni"),
            &json!({ "prompt": "x", "end": { "url": "https://example.com/a.png" } }),
        );
        assert!(matches!(error, Err(message) if message.contains("start")));
    }

    #[test]
    fn seedance_bodies_list_content_items_with_roles() {
        let request = body(
            Protocol::Seedance,
            &model("seedance-1"),
            &json!({
                "prompt": "waves",
                "start": { "url": "https://example.com/a.png" },
                "references": [{ "url": "https://example.com/b.mp4", "mime": "video/mp4" }],
                "aspect": "auto",
                "sound": false
            }),
        )
        .unwrap();
        assert_eq!(request["content"][0], json!({ "type": "text", "text": "waves" }));
        assert_eq!(request["content"][1]["role"], "first_frame");
        assert_eq!(request["content"][2]["type"], "video_url");
        assert_eq!(request["content"][2]["role"], "reference_video");
        assert_eq!(request["ratio"], "adaptive");
        assert_eq!(request["generate_audio"], false);
    }

    #[test]
    fn tokens_come_from_each_protocols_own_field() {
        assert_eq!(token(Protocol::Xai, &json!({ "request_id": "r1" })).unwrap(), "r1");
        assert_eq!(token(Protocol::OpenRouter, &json!({ "id": "o1" })).unwrap(), "o1");
        assert_eq!(token(Protocol::MinimaxH3, &json!({ "task_id": "m1" })).unwrap(), "m1");
        assert_eq!(
            token(Protocol::MinimaxHailuo, &json!({ "task_id": "h1", "base_resp": { "status_code": 0 } })).unwrap(),
            "h1"
        );
        assert!(
            token(Protocol::MinimaxHailuo, &json!({ "base_resp": { "status_code": 1004, "status_msg": "denied" } }))
                .is_err()
        );
        assert!(token(Protocol::Seedance, &json!({})).is_err());
    }

    #[test]
    fn poll_documents_map_to_running_completed_failures_and_cancellation() {
        assert!(matches!(decode(Protocol::OpenRouter, &json!({ "status": "in_progress" })), Poll::Running));
        assert!(matches!(
            decode(Protocol::OpenRouter, &json!({ "status": "completed", "unsigned_urls": ["https://cdn/v.mp4"] })),
            Poll::Completed { url: Some(url), .. } if url == "https://cdn/v.mp4"
        ));
        assert!(matches!(
            decode(Protocol::MinimaxH3, &json!({ "task": { "status": "succeeded", "content": { "url": "https://cdn/m.mp4" } } })),
            Poll::Completed { url: Some(url), .. } if url == "https://cdn/m.mp4"
        ));
        assert!(matches!(decode(Protocol::Seedance, &json!({ "status": "expired" })), Poll::Cancelled));
        assert!(matches!(
            decode(Protocol::GoogleInteractions, &json!({ "status": "completed", "steps": [{ "type": "model_output", "content": [{ "type": "video", "data": "AAEC", "mime_type": "video/mp4" }] }] })),
            Poll::Completed { data: Some((mime, bytes)), .. } if mime == "video/mp4" && bytes == vec![0, 1, 2]
        ));
        assert!(matches!(
            decode(Protocol::Xai, &json!({ "status": "failed", "error": { "message": "nope" } })),
            Poll::Failed { message, .. } if message == "nope"
        ));
    }

    #[test]
    fn hailuo_completion_names_a_file_to_retrieve() {
        assert_eq!(hailuo_file(&json!({ "status": "Success", "file_id": "f1" })).as_deref(), Some("f1"));
        assert_eq!(hailuo_file(&json!({ "status": "Processing", "file_id": "f1" })), None);
        assert_eq!(
            hailuo_download(&json!({ "file": { "download_url": "https://cdn/h.mp4" } })).as_deref(),
            Some("https://cdn/h.mp4")
        );
    }
}
