use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::{Model, Provider};

pub(crate) const MAX_MEDIA_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

pub(crate) struct ImageSource {
    pub mime: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{message}")]
    Invalid { message: String, field: Option<&'static str> },
    #[error("{0}")]
    Unsupported(String),
    #[error("{message}")]
    Provider { message: String, reason: &'static str, status: Option<u16>, retry_after_ms: Option<u64> },
}

pub(crate) fn invalid(field: &'static str, message: impl Into<String>) -> Error {
    Error::Invalid { message: message.into(), field: Some(field) }
}

pub(crate) fn request_error(message: impl Into<String>) -> Error {
    Error::Invalid { message: message.into(), field: None }
}

pub(crate) fn provider_error(message: impl Into<String>) -> Error {
    Error::Provider { message: message.into(), reason: "provider", status: None, retry_after_ms: None }
}

pub(crate) fn invalid_output(status: u16, message: impl Into<String>) -> Error {
    Error::Provider { message: message.into(), reason: "provider", status: Some(status), retry_after_ms: None }
}

pub(crate) fn endpoint(base: &str, path: &str) -> Result<url::Url, Error> {
    let mut url = opencode_api_types::js::parse_url(base).map_err(|_| invalid("model", "Invalid provider base URL"))?;
    if !matches!(url.scheme(), "http" | "https") || !url.username().is_empty() || url.password().is_some() {
        return Err(invalid("model", "Provider URL must use HTTP(S) without embedded credentials"));
    }
    url.set_path(&format!("{}{path}", url.path().trim_end_matches('/')));
    url.set_fragment(None);
    Ok(url)
}

fn image_size(model: &str, input: &Value) -> Result<Option<String>, Error> {
    if input.get("aspect").is_none() && input.get("resolution").is_none() {
        return Ok(None);
    }
    let aspect = input
        .get("aspect")
        .map(|value| value.as_str().ok_or_else(|| invalid("aspect", "aspect must be width:height")))
        .transpose()?
        .unwrap_or("1:1");
    let decimal = |part: &str| {
        !part.is_empty()
            && part.split('.').count() <= 2
            && part.split('.').all(|digits| !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()))
    };
    let (width, height) = aspect
        .split_once(':')
        .filter(|(width, height)| decimal(width) && decimal(height))
        .ok_or_else(|| invalid("aspect", "aspect must be positive width:height"))?;
    let width: f64 = width.parse().map_err(|_| invalid("aspect", "Invalid aspect"))?;
    let height: f64 = height.parse().map_err(|_| invalid("aspect", "Invalid aspect"))?;
    let ratio = width / height;
    if !ratio.is_finite() || width <= 0.0 || height <= 0.0 {
        return Err(invalid("aspect", "aspect must be positive and finite"));
    }
    let resolution = input
        .get("resolution")
        .map(|value| value.as_str().ok_or_else(|| invalid("resolution", "resolution must be a string")))
        .transpose()?
        .unwrap_or("1K");
    let tier = resolution
        .strip_suffix('K')
        .or_else(|| resolution.strip_suffix('k'))
        .filter(|tier| decimal(tier))
        .and_then(|tier| tier.parse::<f64>().ok())
        .unwrap_or(1.0);
    let area = (tier * 1024.0).powi(2);
    if !area.is_finite() || area <= 0.0 {
        return Err(invalid("resolution", "resolution must be positive and finite"));
    }
    let model = model.rsplit('/').next().unwrap_or(model);
    let fixed = if model.starts_with("dall-e-2") {
        vec![(256.0, 256.0), (512.0, 512.0), (1024.0, 1024.0)]
    } else if model.starts_with("dall-e-3") {
        vec![(1024.0, 1024.0), (1792.0, 1024.0), (1024.0, 1792.0)]
    } else if model.starts_with("gpt-image-1") || model.starts_with("chatgpt-image") {
        vec![(1024.0, 1024.0), (1536.0, 1024.0), (1024.0, 1536.0)]
    } else {
        Vec::new()
    };
    let (width, height) = if !fixed.is_empty() {
        let distance =
            |width: f64, height: f64| ((width / height / ratio).ln().abs(), (width * height / area).ln().abs());
        fixed
            .into_iter()
            .reduce(|best, candidate| {
                let previous = distance(best.0, best.1);
                let next = distance(candidate.0, candidate.1);
                if (next.0 - previous.0).abs() > 1e-9 {
                    if next.0 < previous.0 { candidate } else { best }
                } else if next.1 < previous.1 {
                    candidate
                } else {
                    best
                }
            })
            .expect("fixed sizes are nonempty")
    } else {
        let limited = model.starts_with("gpt-image-");
        let ratio = if limited { ratio.clamp(1.0 / 3.0, 3.0) } else { ratio };
        let width = (area * ratio).sqrt();
        let height = (area / ratio).sqrt();
        let up = if limited { (655_360.0 / area).sqrt() } else { 0.0 };
        let scaled = up.max(1.0);
        let down = if limited {
            (3840.0 / (width.max(height) * scaled)).min((8_294_400.0 / area).sqrt() / scaled)
        } else {
            f64::INFINITY
        };
        let snap = |edge: f64| {
            let value = ((edge * scaled * down.min(1.0) / 16.0) * 1e6).round() / 1e6;
            let rounded = if down <= 1.0 {
                value.floor()
            } else if up >= 1.0 {
                value.ceil()
            } else {
                value.round()
            };
            (rounded * 16.0).max(16.0)
        };
        (snap(width), snap(height))
    };
    if !width.is_finite() || !height.is_finite() || width > u32::MAX as f64 || height > u32::MAX as f64 {
        return Err(invalid("resolution", "Requested image dimensions are too large"));
    }
    Ok(Some(format!("{}x{}", width as u32, height as u32)))
}

async fn response_bytes(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, Error> {
    if response.content_length().is_some_and(|length| length > limit as u64) {
        return Err(provider_error("Image response exceeds the size limit"));
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| provider_error("Failed to read image response"))?;
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(provider_error("Image response exceeds the size limit"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(crate) async fn checked_bytes(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, Error> {
    let status = response.status();
    if status.is_success() {
        return response_bytes(response, limit).await;
    }
    let retry_after_ms = response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(|seconds| seconds.checked_mul(1000));
    let reason = match status.as_u16() {
        401 | 403 => "authentication",
        429 => "rate_limit",
        400 | 422 => "invalid_request",
        503 | 529 => "overloaded",
        _ => "provider",
    };
    Err(Error::Provider {
        message: format!("Image provider returned HTTP {}", status.as_u16()),
        reason,
        status: Some(status.as_u16()),
        retry_after_ms,
    })
}

pub(crate) fn image_mime(bytes: &[u8], hint: Option<&str>, status: u16) -> Result<String, Error> {
    if let Some(format) = hint {
        return match format {
            "png" => Ok("image/png".into()),
            "jpeg" | "jpg" => Ok("image/jpeg".into()),
            "webp" => Ok("image/webp".into()),
            "gif" => Ok("image/gif".into()),
            "avif" => Ok("image/avif".into()),
            _ => Err(invalid_output(status, "Image provider returned an unknown image format")),
        };
    }
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Ok("image/png".into())
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Ok("image/jpeg".into())
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Ok("image/webp".into())
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Ok("image/gif".into())
    } else if bytes.get(4..8) == Some(b"ftyp") && bytes.windows(4).any(|window| window == b"avif" || window == b"avis")
    {
        Ok("image/avif".into())
    } else {
        Err(invalid_output(status, "Image provider returned bytes without a recognizable image format"))
    }
}

fn edit_body(fields: &serde_json::Map<String, Value>, images: &[(String, Vec<u8>)]) -> (String, Vec<u8>) {
    let boundary = crate::session::id("form");
    let mut body = Vec::new();
    for (name, value) in fields {
        if matches!(name.as_str(), "image" | "image[]" | "images" | "mask")
            || !name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            || value.is_null()
        {
            continue;
        }
        let value = value.as_str().map(str::to_string).unwrap_or_else(|| value.to_string());
        body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n").as_bytes(),
        );
    }
    for (index, (mime, bytes)) in images.iter().enumerate() {
        body.extend_from_slice(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"image[]\"; filename=\"image-{index}\"\r\nContent-Type: {mime}\r\n\r\n").as_bytes());
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    (format!("multipart/form-data; boundary={boundary}"), body)
}

pub(crate) fn image_prompt(input: &Value) -> Result<&str, Error> {
    input.get("prompt").and_then(Value::as_str).ok_or_else(|| invalid("prompt", "prompt must be a string"))
}

pub(crate) fn image_count(input: &Value) -> Result<Option<u64>, Error> {
    input
        .get("n")
        .map(|count| {
            count
                .as_f64()
                .filter(|count| {
                    count.is_finite() && *count > 0.0 && count.fract() == 0.0 && *count <= 9_007_199_254_740_991.0
                })
                .map(|count| count as u64)
                .ok_or_else(|| invalid("n", "n must be a positive safe integer"))
        })
        .transpose()
}

pub(crate) fn image_sources(input: &Value) -> Result<Vec<ImageSource>, Error> {
    let sources = input
        .get("images")
        .map(|images| images.as_array().ok_or_else(|| invalid("images", "images must be an array")))
        .transpose()?;
    let mut images = Vec::new();
    let mut total = 0usize;
    for source in sources.into_iter().flatten() {
        let mime = source
            .get("mime")
            .and_then(Value::as_str)
            .filter(|mime| {
                mime.starts_with("image/")
                    && mime
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'.' | b'+'))
            })
            .ok_or_else(|| invalid("images", "Image references need a valid image MIME type"))?;
        let data = source
            .get("data")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("images", "Image references need base64 data"))?;
        if data.len() > MAX_MEDIA_BYTES * 4 / 3 + 4 {
            return Err(invalid("images", "Image references exceed the size limit"));
        }
        let bytes = STANDARD.decode(data).map_err(|_| invalid("images", "Invalid base64 image reference"))?;
        total = total.saturating_add(bytes.len());
        if bytes.is_empty() || total > MAX_MEDIA_BYTES {
            return Err(invalid("images", "Image references are empty or exceed the size limit"));
        }
        images.push(ImageSource { mime: mime.to_string(), bytes });
    }
    Ok(images)
}

pub(crate) fn data_url(source: &ImageSource) -> String {
    format!("data:{};base64,{}", source.mime, STANDARD.encode(&source.bytes))
}

pub async fn image(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
) -> Result<Value, Error> {
    if model.model_type != "image" {
        return Err(Error::Unsupported(format!(
            "{}/{} is a {} model, not an image model",
            provider.id, model.id, model.model_type
        )));
    }
    if let Some(protocol) = super::image_protocols::select(provider) {
        return super::image_protocols::image(protocol, client, provider, model, input).await;
    }
    image_openai(client, provider, model, input).await
}

async fn image_openai(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
) -> Result<Value, Error> {
    if !matches!(
        provider.package.as_str(),
        "" | "@ai-sdk/openai"
            | "@ai-sdk/openai-compatible"
            | "@opencode/ai/providers/openai/images"
            | "@opencode/ai/providers/openai-compatible/images"
    ) {
        return Err(Error::Unsupported("This provider's image protocol is not implemented".into()));
    }
    let prompt = image_prompt(input)?;
    let count = image_count(input)?;
    let mut fields = serde_json::Map::new();
    if let Some(count) = count {
        fields.insert("n".into(), json!(count));
    }
    if let Some(size) = image_size(&model.id, input)? {
        fields.insert("size".into(), json!(size));
    }
    fields = crate::config::merge_records(&fields, &model.body);
    if let Some(variant) = &model.variant {
        fields = crate::config::merge_records(&fields, &variant.body);
    }
    if fields.contains_key("mask") {
        return Err(invalid("model.variant", "Image masks in variant bodies are not supported"));
    }
    fields.insert("model".into(), json!(model.id));
    fields.insert("prompt".into(), json!(prompt));
    let images = image_sources(input)?.into_iter().map(|source| (source.mime, source.bytes)).collect::<Vec<_>>();
    let settings = provider.merged_settings(model);
    let path = if images.is_empty() { "/images/generations" } else { "/images/edits" };
    let base =
        crate::transport::azure_endpoint(provider, model, &settings).unwrap_or_else(|| provider.base_url.clone());
    let mut request = client.post(endpoint(&base, path)?).timeout(std::time::Duration::from_millis(
        crate::transport::Timeouts::resolve(&settings, model.family.as_deref()).total.unwrap_or(180_000),
    ));
    if let Some(key) = &provider.api_key {
        request = if crate::transport::is_azure(provider) {
            request.header(crate::transport::azure_auth_header(false), key)
        } else {
            request.bearer_auth(key)
        };
    }
    for (name, value) in &model.headers {
        request = request.header(name, value);
    }
    if let Some(variant) = &model.variant {
        for (name, value) in &variant.headers {
            request = request.header(name, value);
        }
    }
    request = if images.is_empty() {
        request.json(&fields)
    } else {
        let (content_type, body) = edit_body(&fields, &images);
        request.header(reqwest::header::CONTENT_TYPE, content_type).body(body)
    };
    let response =
        opencode_api::transport::fetch(request).await.map_err(|_| provider_error("Image provider request failed"))?;
    let response_status = response.status().as_u16();
    let bytes = checked_bytes(response, MAX_RESPONSE_BYTES).await?;
    let document: Value = serde_json::from_slice(&bytes)
        .map_err(|_| invalid_output(response_status, "Image provider returned invalid JSON"))?;
    let outputs = document
        .get("data")
        .and_then(Value::as_array)
        .filter(|outputs| !outputs.is_empty())
        .ok_or_else(|| invalid_output(response_status, "Image provider returned no images"))?;
    let mut results = Vec::new();
    let mut total = 0usize;
    for output in outputs {
        let bytes = if let Some(data) = output.get("b64_json").and_then(Value::as_str) {
            STANDARD
                .decode(data)
                .map_err(|_| invalid_output(response_status, "Image provider returned invalid base64"))?
        } else if let Some(address) = output.get("url").and_then(Value::as_str) {
            let url = opencode_api_types::js::parse_url(address)
                .map_err(|_| invalid_output(response_status, "Image provider returned an invalid image URL"))?;
            if !matches!(url.scheme(), "http" | "https") || !url.username().is_empty() || url.password().is_some() {
                return Err(invalid_output(response_status, "Image URL must use HTTP(S) without embedded credentials"));
            }
            let response = opencode_api::transport::fetch(client.get(url).timeout(std::time::Duration::from_secs(60)))
                .await
                .map_err(|_| provider_error("Image download failed"))?;
            checked_bytes(response, MAX_MEDIA_BYTES.saturating_sub(total)).await?
        } else {
            return Err(invalid_output(response_status, "Image result has neither base64 data nor a URL"));
        };
        total = total.saturating_add(bytes.len());
        if bytes.is_empty() || total > MAX_MEDIA_BYTES {
            return Err(invalid_output(response_status, "Generated images are empty or exceed the size limit"));
        }
        let mime = image_mime(&bytes, document.get("output_format").and_then(Value::as_str), response_status)?;
        results.push(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }));
    }
    let mut result = json!({ "images": results });
    let mut tokens = serde_json::Map::new();
    for (native, public) in [("input_tokens", "input"), ("output_tokens", "output")] {
        if let Some(number) = document["usage"][native].as_f64().filter(|number| number.is_finite()) {
            tokens.insert(public.into(), json!(number));
        }
    }
    if !tokens.is_empty() {
        result["tokens"] = Value::Object(tokens);
    }
    let mut native = serde_json::Map::new();
    for (source, destination) in
        [("output_format", "outputFormat"), ("size", "size"), ("quality", "quality"), ("background", "background")]
    {
        if let Some(value) = document.get(source).filter(|value| value.is_string()) {
            native.insert(destination.into(), value.clone());
        }
    }
    let native_provider = if provider.package.contains("openai-compatible") { "openai-compatible" } else { "openai" };
    result["native"] = json!({ native_provider: native });
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::Bytes,
        extract::State,
        http::HeaderMap,
        routing::{get, post},
    };
    use std::sync::{Arc, Mutex};

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nimage";

    fn provider(base: &str) -> (Provider, Model) {
        let config = crate::Config::from_value(
            &json!({"providers":{"test":{"package":"@ai-sdk/openai", "settings":{"baseURL":base,"apiKey":"secret"},"models":{"gpt-image-2":{"type":"image","capabilities":{"output":["image"]}}}}}}),
        );
        let provider = config.providers[0].clone();
        let model = provider.models[0].clone();
        (provider, model)
    }

    async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (base, task)
    }

    #[test]
    fn sizes_follow_upstream_fixed_and_free_limits() {
        for (model, input, expected) in [
            ("gpt-image-2", json!({"aspect":"1:1","resolution":"2K"}), "2048x2048"),
            ("gpt-image-1", json!({"aspect":"16:9","resolution":"2K"}), "1536x1024"),
            ("dall-e-3", json!({"aspect":"9:16"}), "1024x1792"),
            ("dall-e-2", json!({"resolution":"0.5K"}), "512x512"),
            ("gpt-image-2", json!({"resolution":"4K"}), "2880x2880"),
        ] {
            assert_eq!(image_size(model, &input).unwrap().as_deref(), Some(expected));
        }
        assert!(image_size("gpt-image-2", &json!({"aspect":"1:0"})).is_err());
        assert!(image_size("gpt-image-2", &json!({"aspect":"NaN:1"})).is_err());
    }

    #[tokio::test]
    async fn generation_preserves_auth_query_size_usage_and_native_metadata() {
        let (base, task) = serve(Router::new().route("/v1/images/generations", post(|headers: HeaderMap, axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String,String>>, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer secret");
            assert_eq!(headers["x-variant"], "yes");
            assert_eq!(query["api-version"], "v1");
            assert_eq!(body, json!({"model":"gpt-image-2","prompt":"garden","n":2,"size":"2048x2048","quality":"high"}));
            axum::Json(json!({"data":[{"b64_json":STANDARD.encode(PNG)},{"b64_json":STANDARD.encode(PNG)}],"usage":{"input_tokens":4,"output_tokens":8},"output_format":"png","size":"2048x2048","quality":"high"}))
        }))).await;
        let (provider, mut model) = provider(&format!("{base}/v1?api-version=v1"));
        model.variant = Some(crate::config::Variant {
            headers: vec![("x-variant".into(), "yes".into())],
            body: serde_json::from_value(json!({"quality":"high"})).unwrap(),
            ..Default::default()
        });
        let result = image(
            &crate::provider::client(),
            &provider,
            &model,
            &json!({"prompt":"garden","n":2,"aspect":"1:1","resolution":"2K"}),
        )
        .await
        .unwrap();
        assert_eq!(result["images"].as_array().unwrap().len(), 2);
        assert_eq!(result["images"][0]["mime"], "image/png");
        assert_eq!(result["tokens"], json!({"input":4.0,"output":8.0}));
        assert_eq!(result["native"]["openai"]["outputFormat"], "png");
        task.abort();
    }

    #[tokio::test]
    async fn edits_upload_inline_images_as_multipart() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (base, task) = serve(
            Router::new()
                .route(
                    "/images/edits",
                    post(|State(seen): State<Arc<Mutex<Vec<u8>>>>, headers: HeaderMap, body: Bytes| async move {
                        assert!(
                            headers["content-type"].to_str().unwrap().starts_with("multipart/form-data; boundary=")
                        );
                        assert_eq!(headers["authorization"], "Bearer secret");
                        *seen.lock().unwrap() = body.to_vec();
                        axum::Json(json!({"data":[{"b64_json":STANDARD.encode(PNG)}]}))
                    }),
                )
                .with_state(seen.clone()),
        )
        .await;
        let (provider, model) = provider(&base);
        image(
            &crate::provider::client(),
            &provider,
            &model,
            &json!({"prompt":"edit","images":[{"mime":"image/png","data":STANDARD.encode(PNG)}]}),
        )
        .await
        .unwrap();
        let body = seen.lock().unwrap();
        assert!(body.windows(PNG.len()).any(|window| window == PNG));
        assert!(String::from_utf8_lossy(&body).contains("name=\"image[]\"; filename=\"image-0\""));
        task.abort();
    }

    #[tokio::test]
    async fn url_results_download_without_leaking_bearer_tokens_and_detect_mime() {
        let (base, task) = serve(
            Router::new()
                .route(
                    "/images/generations",
                    post(|headers: HeaderMap| async move {
                        let host = headers["host"].to_str().unwrap();
                        axum::Json(json!({"data":[{"url":format!("http://{host}/result")}]}))
                    }),
                )
                .route(
                    "/result",
                    get(|headers: HeaderMap| async move {
                        assert!(!headers.contains_key("authorization"));
                        PNG
                    }),
                ),
        )
        .await;
        let (provider, model) = provider(&base);
        let result = image(&crate::provider::client(), &provider, &model, &json!({"prompt":"garden"})).await.unwrap();
        assert_eq!(result["images"][0]["data"], STANDARD.encode(PNG));
        assert_eq!(result["images"][0]["mime"], "image/png");
        task.abort();
    }

    #[tokio::test]
    async fn failures_keep_status_and_retry_after_without_echoing_secrets() {
        let (base, task) = serve(Router::new().route(
            "/images/generations",
            post(|| async {
                (axum::http::StatusCode::TOO_MANY_REQUESTS, [("retry-after", "2")], "secret provider diagnostic")
            }),
        ))
        .await;
        let (provider, model) = provider(&base);
        let error =
            image(&crate::provider::client(), &provider, &model, &json!({"prompt":"garden"})).await.unwrap_err();
        assert!(matches!(
            &error,
            Error::Provider { reason: "rate_limit", status: Some(429), retry_after_ms: Some(2000), .. }
        ));
        assert!(!error.to_string().contains("secret"));
        task.abort();
    }

    #[tokio::test]
    async fn invalid_requests_are_rejected_before_network_access() {
        let (provider, model) = provider("http://127.0.0.1:1");
        for input in [
            json!({"prompt":"x","n":0}),
            json!({"prompt":"x","images":[{"mime":"image/png","data":"bad"}]}),
            json!({"prompt":"x","images":[{"mime":"image/png\r\nx-bad: yes","data":"AQID"}]}),
            json!({"prompt":"x","images":{}}),
        ] {
            assert!(matches!(
                image(&crate::provider::client(), &provider, &model, &input).await,
                Err(Error::Invalid { .. })
            ));
        }
    }

    #[tokio::test]
    async fn invalid_and_empty_provider_results_fail_instead_of_succeeding() {
        for document in [
            json!({"data":[]}),
            json!({"data":[{"b64_json":"invalid"}]}),
            json!({"data":[{"b64_json":"AQID"}]}),
            json!({"data":[{"url":"file:///etc/passwd"}]}),
        ] {
            let (base, task) = serve(Router::new().route(
                "/images/generations",
                post(move || {
                    let document = document.clone();
                    async move { axum::Json(document) }
                }),
            ))
            .await;
            let (provider, model) = provider(&base);
            assert!(matches!(
                image(&crate::provider::client(), &provider, &model, &json!({"prompt":"x"})).await,
                Err(Error::Provider { .. })
            ));
            task.abort();
        }
    }

    #[tokio::test]
    async fn bounded_responses_reject_declared_and_chunked_oversize_bodies() {
        let (base, task) = serve(Router::new().route("/declared", get(|| async { "123456" })).route(
            "/chunked",
            get(|| async {
                axum::body::Body::from_stream(futures_util::stream::iter([
                    Ok::<_, std::io::Error>(Bytes::from_static(b"123")),
                    Ok::<_, std::io::Error>(Bytes::from_static(b"456")),
                ]))
            }),
        ))
        .await;
        let client = crate::provider::client();
        for path in ["/declared", "/chunked"] {
            let response = opencode_api::transport::fetch(client.get(format!("{base}{path}"))).await.unwrap();
            assert!(matches!(response_bytes(response, 4).await, Err(Error::Provider { .. })));
        }
        task.abort();
    }
}
