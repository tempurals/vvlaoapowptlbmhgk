//! Image protocols beyond OpenAI's `images/generations`: xAI, Google, Z.ai, Alibaba, MiniMax, Meta and
//! Cloudflare Workers AI. Each builds its own body, auth header, sizing and response mapping, mirroring the
//! TypeScript route modules so the public image result and provider request compare exactly.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Map, Value, json};

use crate::media::{self, Error, ImageSource, MAX_MEDIA_BYTES, MAX_RESPONSE_BYTES};
use crate::{Model, Provider};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Xai,
    Google,
    Zai,
    Alibaba,
    Minimax,
    Meta,
    Cloudflare,
}

pub fn select(provider: &Provider) -> Option<Protocol> {
    let package = provider.package.to_lowercase();
    let base = provider.base_url.to_lowercase();
    if package.contains("cloudflare-workers-ai") || base.contains("api.cloudflare.com") {
        return Some(Protocol::Cloudflare);
    }
    if package.contains("xai") || base.contains("api.x.ai") {
        return Some(Protocol::Xai);
    }
    if package.contains("google") || base.contains("generativelanguage") {
        return Some(Protocol::Google);
    }
    if package.contains("zai") || package.contains("z.ai") || base.contains("z.ai") {
        return Some(Protocol::Zai);
    }
    if package.contains("alibaba") || base.contains("dashscope") {
        return Some(Protocol::Alibaba);
    }
    if package.contains("minimax") || base.contains("minimax") {
        return Some(Protocol::Minimax);
    }
    if package.contains("meta") || base.contains("api.meta.ai") {
        return Some(Protocol::Meta);
    }
    None
}

pub async fn image(
    protocol: Protocol,
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
) -> Result<Value, Error> {
    let prompt = media::image_prompt(input)?.to_string();
    let count = media::image_count(input)?;
    let sources = media::image_sources(input)?;
    match protocol {
        Protocol::Xai => xai(client, provider, model, input, &prompt, count, &sources).await,
        Protocol::Google => google(client, provider, model, input, &prompt, count, &sources).await,
        Protocol::Zai => zai(client, provider, model, input, &prompt, count, &sources).await,
        Protocol::Alibaba => alibaba(client, provider, model, input, &prompt, count, &sources).await,
        Protocol::Minimax => minimax(client, provider, model, input, &prompt, count, &sources).await,
        Protocol::Meta => meta(client, provider, model, input, &prompt, count, &sources).await,
        Protocol::Cloudflare => cloudflare(client, provider, model, input, &prompt, count, &sources).await,
    }
}

struct Shape {
    ratio: f64,
    tier: Option<f64>,
}

fn tier(resolution: &str) -> Option<f64> {
    let value = resolution.strip_suffix('k').or_else(|| resolution.strip_suffix('K'))?;
    if value.is_empty()
        || value.split('.').count() > 2
        || !value.split('.').all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return None;
    }
    value.parse::<f64>().ok().filter(|value| value.is_finite())
}

fn shape(input: &Value) -> Result<Option<Shape>, Error> {
    if input.get("aspect").is_none() && input.get("resolution").is_none() {
        return Ok(None);
    }
    let aspect = input
        .get("aspect")
        .map(|value| value.as_str().ok_or_else(|| media::invalid("aspect", "aspect must be width:height")))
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
        .ok_or_else(|| media::invalid("aspect", "aspect must be positive width:height"))?;
    let width: f64 = width.parse().map_err(|_| media::invalid("aspect", "Invalid aspect"))?;
    let height: f64 = height.parse().map_err(|_| media::invalid("aspect", "Invalid aspect"))?;
    let ratio = width / height;
    if !ratio.is_finite() || width <= 0.0 || height <= 0.0 {
        return Err(media::invalid("aspect", "aspect must be positive and finite"));
    }
    let resolution = input
        .get("resolution")
        .map(|value| value.as_str().ok_or_else(|| media::invalid("resolution", "resolution must be a string")))
        .transpose()?;
    Ok(Some(Shape { ratio, tier: resolution.and_then(tier) }))
}

#[derive(Clone, Copy)]
struct Limits {
    multiple: f64,
    min_edge: f64,
    max_edge: f64,
    min_pixels: f64,
    max_pixels: f64,
    max_ratio: f64,
}

impl Limits {
    const fn new(multiple: f64) -> Self {
        Self {
            multiple,
            min_edge: 0.0,
            max_edge: f64::INFINITY,
            min_pixels: 0.0,
            max_pixels: f64::INFINITY,
            max_ratio: f64::INFINITY,
        }
    }
    const fn edges(mut self, min: f64, max: f64) -> Self {
        self.min_edge = min;
        self.max_edge = max;
        self
    }
    const fn pixels(mut self, min: f64, max: f64) -> Self {
        self.min_pixels = min;
        self.max_pixels = max;
        self
    }
}

fn fit(aspect: &Shape, limits: Limits) -> (u64, u64) {
    let ratio = aspect.ratio.clamp(1.0 / limits.max_ratio, limits.max_ratio);
    let area = (aspect.tier.unwrap_or(1.0) * 1024.0).powi(2);
    let width = (area * ratio).sqrt();
    let height = (area / ratio).sqrt();
    let up = (limits.min_edge / width.min(height)).max((limits.min_pixels / area).sqrt()).max(1.0);
    let down = (limits.max_edge / (width.max(height) * up)).min((limits.max_pixels / area).sqrt() / up);
    let rounding_up = (limits.min_edge / width.min(height)).max((limits.min_pixels / area).sqrt()) >= 1.0;
    let round: fn(f64) -> f64 = if down <= 1.0 {
        f64::floor
    } else if rounding_up {
        f64::ceil
    } else {
        f64::round
    };
    let snap = |edge: f64| {
        let value = ((edge * up * down.min(1.0) / limits.multiple) * 1e6).round() / 1e6;
        ((round(value) * limits.multiple).max(limits.multiple)) as u64
    };
    (snap(width), snap(height))
}

fn gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn describe(size: (u64, u64)) -> String {
    let divisor = gcd(size.0, size.1);
    let width = size.0 / divisor;
    let height = size.1 / divisor;
    let ratio = if width <= 32 && height <= 32 {
        format!("{width}:{height}")
    } else {
        format!("{:.2}:1", size.0 as f64 / size.1 as f64)
    };
    format!("{}x{} ({ratio})", size.0, size.1)
}

fn missed(shape: &Shape, size: (u64, u64), aspect: bool, resolution: bool) -> bool {
    let aspect_missed = aspect && (size.0 as f64 / size.1 as f64 / shape.ratio).ln().abs() > 0.02;
    let resolution_missed = resolution
        && shape.tier.is_none_or(|tier| (((size.0 * size.1) as f64).sqrt() / (tier * 1024.0)).log2().abs() > 0.5);
    aspect_missed || resolution_missed
}

fn exact(name: &str, input: &Value, limits: Limits) -> Result<Option<(u64, u64)>, Error> {
    let Some(shape) = shape(input)? else { return Ok(None) };
    let size = fit(&shape, limits);
    let has_aspect = input.get("aspect").is_some();
    if missed(&shape, size, has_aspect, input.get("resolution").is_some()) {
        let requested = [input.get("aspect").and_then(Value::as_str), input.get("resolution").and_then(Value::as_str)]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join(" at ");
        return Err(media::request_error(format!(
            "{name} can't render {requested}; the closest size it takes is {}. Change aspect or resolution, or set the size in providerOptions",
            describe(size)
        )));
    }
    Ok(Some(size))
}

fn nearest(aspect: &Shape, sizes: &[(u64, u64)]) -> (u64, u64) {
    sizes
        .iter()
        .copied()
        .min_by(|left, right| {
            let left_ratio = ((left.0 as f64 / left.1 as f64).ln() - aspect.ratio.ln()).abs();
            let right_ratio = ((right.0 as f64 / right.1 as f64).ln() - aspect.ratio.ln()).abs();
            if (left_ratio - right_ratio).abs() > 1e-9 {
                return left_ratio.partial_cmp(&right_ratio).unwrap_or(std::cmp::Ordering::Equal);
            }
            (left.0 * left.1).cmp(&(right.0 * right.1))
        })
        .expect("sizes are nonempty")
}

fn auth(request: reqwest::RequestBuilder, provider: &Provider, google: bool) -> reqwest::RequestBuilder {
    match &provider.api_key {
        Some(key) if google => request.header("x-goog-api-key", key),
        Some(key) if crate::transport::is_azure(provider) => {
            request.header(crate::transport::azure_auth_header(false), key)
        }
        Some(key) => request.bearer_auth(key),
        None => request,
    }
}

fn variant_fields(model: &Model, fields: &mut Map<String, Value>) {
    let merged = crate::config::merge_records(fields, &model.body);
    *fields = match &model.variant {
        Some(variant) => crate::config::merge_records(&merged, &variant.body),
        None => merged,
    };
}

fn variant_headers(mut request: reqwest::RequestBuilder, model: &Model) -> reqwest::RequestBuilder {
    for (name, value) in &model.headers {
        request = request.header(name, value);
    }
    if let Some(variant) = &model.variant {
        for (name, value) in &variant.headers {
            request = request.header(name, value);
        }
    }
    request
}

async fn post_json(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    path: &str,
    body: &Value,
    google: bool,
) -> Result<(u16, Value), Error> {
    let settings = provider.merged_settings(model);
    let total = crate::transport::Timeouts::resolve(&settings, model.family.as_deref()).total.unwrap_or(180_000);
    let request =
        client.post(media::endpoint(&provider.base_url, path)?).timeout(std::time::Duration::from_millis(total));
    let request = variant_headers(auth(request, provider, google), model);
    let response = opencode_api::transport::fetch(request.json(body))
        .await
        .map_err(|_| media::provider_error("Image provider request failed"))?;
    let status = response.status().as_u16();
    let bytes = media::checked_bytes(response, MAX_RESPONSE_BYTES).await?;
    let document = serde_json::from_slice(&bytes)
        .map_err(|_| media::invalid_output(status, "Image provider returned invalid JSON"))?;
    Ok((status, document))
}

async fn download(client: &reqwest::Client, address: &str, declared: Option<&str>) -> Result<(Vec<u8>, String), Error> {
    let url = opencode_api_types::js::parse_url(address)
        .map_err(|_| media::provider_error("Image provider returned an invalid image URL"))?;
    if !matches!(url.scheme(), "http" | "https") || !url.username().is_empty() || url.password().is_some() {
        return Err(media::provider_error("Image URL must use HTTP(S) without embedded credentials"));
    }
    let response = opencode_api::transport::fetch(client.get(url).timeout(std::time::Duration::from_secs(60)))
        .await
        .map_err(|_| media::provider_error("Image download failed"))?;
    let status = response.status().as_u16();
    let bytes = media::checked_bytes(response, MAX_MEDIA_BYTES).await?;
    if bytes.is_empty() {
        return Err(media::invalid_output(status, "Generated images are empty or exceed the size limit"));
    }
    let mime = media::image_mime(&bytes, declared, status)?;
    Ok((bytes, mime))
}

async fn image_from_item(
    client: &reqwest::Client,
    status: u16,
    item: &Value,
    declared_mime: Option<&str>,
) -> Result<Value, Error> {
    let declared = declared_mime.filter(|mime| mime.starts_with("image/"));
    let (bytes, mime) = if let Some(data) = item.get("b64_json").and_then(Value::as_str) {
        let bytes = STANDARD
            .decode(data)
            .map_err(|_| media::invalid_output(status, "Image provider returned invalid base64"))?;
        let mime = match declared {
            Some(mime) => mime.to_string(),
            None => media::image_mime(&bytes, None, status)?,
        };
        (bytes, mime)
    } else if let Some(address) = item.get("url").and_then(Value::as_str) {
        let (bytes, mime) = download(client, address, None).await?;
        (bytes, declared.map(str::to_string).unwrap_or(mime))
    } else {
        return Err(media::invalid_output(status, "Image result has neither base64 data nor a URL"));
    };
    if bytes.is_empty() || bytes.len() > MAX_MEDIA_BYTES {
        return Err(media::invalid_output(status, "Generated images are empty or exceed the size limit"));
    }
    Ok(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }))
}

fn insert_present(target: &mut Map<String, Value>, key: &str, value: Option<Value>) {
    if let Some(value) = value.filter(|value| !value.is_null()) {
        target.insert(key.to_string(), value);
    }
}

async fn xai(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
    prompt: &str,
    count: Option<u64>,
    sources: &[ImageSource],
) -> Result<Value, Error> {
    let mut fields = Map::new();
    fields.insert("model".into(), json!(model.id));
    fields.insert("prompt".into(), json!(prompt));
    if let Some(count) = count {
        fields.insert("n".into(), json!(count));
    }
    if let Some(aspect) = input.get("aspect").and_then(Value::as_str) {
        fields.insert("aspect_ratio".into(), json!(aspect));
    }
    if let Some(resolution) = input.get("resolution").and_then(Value::as_str) {
        fields.insert("resolution".into(), json!(if tier(resolution).unwrap_or(1.0) < 1.5 { "1k" } else { "2k" }));
    }
    let references =
        sources.iter().map(|source| json!({ "url": media::data_url(source), "type": "image_url" })).collect::<Vec<_>>();
    if references.len() == 1 {
        fields.insert("image".into(), references[0].clone());
    } else if references.len() > 1 {
        fields.insert("images".into(), json!(references));
    }
    fields.insert("response_format".into(), json!("b64_json"));
    variant_fields(model, &mut fields);
    let path = if sources.is_empty() { "/images/generations" } else { "/images/edits" };
    let (status, document) = post_json(client, provider, model, path, &Value::Object(fields), false).await?;
    let outputs = document
        .get("data")
        .and_then(Value::as_array)
        .filter(|outputs| !outputs.is_empty())
        .ok_or_else(|| media::invalid_output(status, "xAI Images returned no images"))?;
    let mut images = Vec::new();
    for output in outputs {
        let declared = output.get("mime_type").and_then(Value::as_str).filter(|mime| mime.starts_with("image/"));
        let (bytes, mime) = if let Some(data) = output.get("b64_json").and_then(Value::as_str) {
            let bytes = STANDARD
                .decode(data)
                .map_err(|_| media::invalid_output(status, "xAI Images returned invalid base64"))?;
            let mime = match declared {
                Some(mime) => mime.to_string(),
                None => media::image_mime(&bytes, None, status)?,
            };
            (bytes, mime)
        } else if let Some(address) = output.get("url").and_then(Value::as_str) {
            let (bytes, mime) = download(client, address, None).await?;
            (bytes, declared.map(str::to_string).unwrap_or(mime))
        } else {
            return Err(media::invalid_output(status, "xAI Images result has neither image data nor a URL"));
        };
        images.push(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }));
    }
    let mut result = json!({ "images": images });
    if let Some(usage) = document.get("usage").filter(|usage| usage.is_object()) {
        result["native"] = json!({ "xai": { "usage": usage } });
    }
    Ok(result)
}

async fn google(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
    prompt: &str,
    count: Option<u64>,
    sources: &[ImageSource],
) -> Result<Value, Error> {
    if count.is_some_and(|count| count > 1) {
        return Err(media::request_error(
            "Google Images generates one image per request; call it once per image instead of n>1",
        ));
    }
    let mut parts = vec![json!({ "text": prompt })];
    for source in sources {
        parts.push(json!({ "inlineData": { "mimeType": source.mime, "data": STANDARD.encode(&source.bytes) } }));
    }
    let mut generation = Map::new();
    generation.insert("responseModalities".into(), json!(["IMAGE"]));
    let mut image_config = Map::new();
    if let Some(aspect) = input.get("aspect").and_then(Value::as_str) {
        image_config.insert("aspectRatio".into(), json!(aspect));
    }
    if let Some(resolution) = input.get("resolution").and_then(Value::as_str) {
        let upper = resolution.to_uppercase();
        image_config.insert("imageSize".into(), json!(if upper == "0.5K" { "512".to_string() } else { upper }));
    }
    if !image_config.is_empty() {
        generation.insert("imageConfig".into(), Value::Object(image_config));
    }
    let mut fields = Map::new();
    fields.insert("contents".into(), json!([{ "role": "user", "parts": parts }]));
    fields.insert("generationConfig".into(), Value::Object(generation));
    variant_fields(model, &mut fields);
    let path = format!("/models/{}:generateContent", model.id);
    let (status, document) = post_json(client, provider, model, &path, &Value::Object(fields), true).await?;
    let candidates = document.get("candidates").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut images = Vec::new();
    let mut candidate_metadata = Vec::new();
    for (candidate_index, candidate) in candidates.iter().enumerate() {
        let index = candidate.get("index").and_then(Value::as_u64).unwrap_or(candidate_index as u64);
        let parts = candidate.pointer("/content/parts").and_then(Value::as_array).cloned().unwrap_or_default();
        let mut metadata_parts = Vec::new();
        for part in &parts {
            let thought = part.get("thought").cloned();
            let signature = part.get("thoughtSignature").cloned();
            if let Some(inline) = part.get("inlineData") {
                let mime = inline.get("mimeType").and_then(Value::as_str).unwrap_or("image/png");
                let data = inline.get("data").and_then(Value::as_str).unwrap_or_default();
                if part.get("thought").and_then(Value::as_bool) != Some(true) {
                    let bytes = STANDARD
                        .decode(data)
                        .map_err(|_| media::invalid_output(status, "Google Images returned invalid base64"))?;
                    images.push(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }));
                }
                let mut entry = Map::new();
                entry.insert("type".into(), json!("inlineData"));
                entry.insert("mediaType".into(), json!(mime));
                insert_present(&mut entry, "thought", thought);
                insert_present(&mut entry, "thoughtSignature", signature);
                metadata_parts.push(Value::Object(entry));
            } else {
                let mut entry = Map::new();
                entry.insert("type".into(), json!("text"));
                insert_present(&mut entry, "text", part.get("text").cloned());
                insert_present(&mut entry, "thought", thought);
                insert_present(&mut entry, "thoughtSignature", signature);
                metadata_parts.push(Value::Object(entry));
            }
        }
        let mut entry = Map::new();
        entry.insert("index".into(), json!(index));
        insert_present(&mut entry, "finishReason", candidate.get("finishReason").cloned());
        insert_present(&mut entry, "finishMessage", candidate.get("finishMessage").cloned());
        insert_present(&mut entry, "safetyRatings", candidate.get("safetyRatings").cloned());
        insert_present(&mut entry, "citationMetadata", candidate.get("citationMetadata").cloned());
        insert_present(&mut entry, "groundingMetadata", candidate.get("groundingMetadata").cloned());
        entry.insert("parts".into(), Value::Array(metadata_parts));
        candidate_metadata.push(Value::Object(entry));
    }
    if images.is_empty() {
        let filtered = candidates
            .iter()
            .filter_map(|candidate| candidate.get("finishReason").and_then(Value::as_str))
            .any(|reason| {
                matches!(
                    reason,
                    "IMAGE_SAFETY"
                        | "RECITATION"
                        | "SAFETY"
                        | "BLOCKLIST"
                        | "PROHIBITED_CONTENT"
                        | "SPII"
                        | "MODEL_ARMOR"
                        | "IMAGE_PROHIBITED_CONTENT"
                        | "IMAGE_RECITATION"
                        | "LANGUAGE"
                )
            });
        let reasons = candidates
            .iter()
            .filter_map(|candidate| candidate.get("finishReason").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(", ");
        if filtered {
            return Err(Error::Provider {
                message: format!("Google Images withheld its images (finish reasons: {reasons})"),
                reason: "content_filter",
                status: Some(status),
                retry_after_ms: None,
            });
        }
        return Err(media::invalid_output(
            status,
            format!(
                "Google Images returned no final images{}",
                if reasons.is_empty() { String::new() } else { format!(" (finish reasons: {reasons})") }
            ),
        ));
    }
    let mut result = json!({ "images": images });
    if let Some(usage) = document.get("usageMetadata") {
        let input_tokens = usage.get("promptTokenCount").and_then(Value::as_f64);
        let output_tokens = usage
            .get("candidatesTokenCount")
            .and_then(Value::as_f64)
            .map(|count| count + usage.get("thoughtsTokenCount").and_then(Value::as_f64).unwrap_or(0.0));
        if input_tokens.is_some() || output_tokens.is_some() {
            let mut tokens = Map::new();
            insert_present(&mut tokens, "input", input_tokens.map(|value| json!(value)));
            insert_present(&mut tokens, "output", output_tokens.map(|value| json!(value)));
            result["tokens"] = Value::Object(tokens);
        }
    }
    let mut native = Map::new();
    insert_present(&mut native, "modelVersion", document.get("modelVersion").cloned());
    insert_present(&mut native, "responseId", document.get("responseId").cloned());
    insert_present(&mut native, "promptFeedback", document.get("promptFeedback").cloned());
    native.insert("candidates".into(), Value::Array(candidate_metadata));
    result["native"] = json!({ "google": native });
    Ok(result)
}

async fn zai(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
    prompt: &str,
    count: Option<u64>,
    sources: &[ImageSource],
) -> Result<Value, Error> {
    if !sources.is_empty() {
        return Err(media::request_error("Z.ai Images does not take input images"));
    }
    if count.is_some() {
        return Err(media::request_error("Z.ai Images does not take n; call it once per image"));
    }
    let limits = if model.id.starts_with("glm-image") {
        Limits::new(32.0).edges(1024.0, 2048.0).pixels(0.0, 2f64.powi(22))
    } else {
        Limits::new(16.0).edges(512.0, 2048.0).pixels(0.0, 2f64.powi(21))
    };
    let mut fields = Map::new();
    fields.insert("model".into(), json!(model.id));
    fields.insert("prompt".into(), json!(prompt));
    if let Some((width, height)) = exact("Z.ai Images", input, limits)? {
        fields.insert("size".into(), json!(format!("{width}x{height}")));
    }
    variant_fields(model, &mut fields);
    let (status, document) =
        post_json(client, provider, model, "/images/generations", &Value::Object(fields), false).await?;
    let outputs = document
        .get("data")
        .and_then(Value::as_array)
        .filter(|outputs| !outputs.is_empty())
        .ok_or_else(|| media::invalid_output(status, "Z.ai Images returned no images"))?;
    let mut images = Vec::new();
    for output in outputs {
        let address = output
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| media::invalid_output(status, "Z.ai Images result has no URL"))?;
        let (bytes, mime) = download(client, address, None).await?;
        images.push(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }));
    }
    let mut native = Map::new();
    insert_present(&mut native, "created", document.get("created").cloned());
    insert_present(&mut native, "id", document.get("id").cloned());
    insert_present(&mut native, "requestID", document.get("request_id").cloned());
    insert_present(&mut native, "contentFilter", document.get("content_filter").cloned());
    Ok(json!({ "images": images, "native": { "zai": native } }))
}

async fn alibaba(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
    prompt: &str,
    count: Option<u64>,
    sources: &[ImageSource],
) -> Result<Value, Error> {
    let limits = Limits::new(16.0).pixels(512.0 * 512.0, 2048.0 * 2048.0);
    let size = exact("Alibaba Images", input, limits)?;
    let mut content = sources.iter().map(|source| json!({ "image": media::data_url(source) })).collect::<Vec<_>>();
    content.push(json!({ "text": prompt }));
    let mut parameters = Map::new();
    if let Some((width, height)) = size {
        parameters.insert("size".into(), json!(format!("{width}*{height}")));
    }
    if let Some(count) = count {
        parameters.insert("n".into(), json!(count));
    }
    let mut fields = Map::new();
    fields.insert("model".into(), json!(model.id));
    fields.insert("input".into(), json!({ "messages": [{ "role": "user", "content": content }] }));
    fields.insert("parameters".into(), Value::Object(parameters));
    variant_fields(model, &mut fields);
    let (status, document) = post_json(
        client,
        provider,
        model,
        "/services/aigc/multimodal-generation/generation",
        &Value::Object(fields),
        false,
    )
    .await?;
    let choices = document
        .pointer("/output/choices")
        .and_then(Value::as_array)
        .ok_or_else(|| media::invalid_output(status, "Alibaba Images returned no images"))?;
    let mut images = Vec::new();
    for choice in choices {
        for item in choice.pointer("/message/content").and_then(Value::as_array).into_iter().flatten() {
            if let Some(address) = item.get("image").and_then(Value::as_str) {
                let (bytes, mime) = download(client, address, None).await?;
                images.push(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }));
            }
        }
    }
    if images.is_empty() {
        return Err(media::invalid_output(status, "Alibaba Images returned no images"));
    }
    let mut native = Map::new();
    insert_present(&mut native, "requestID", document.get("request_id").cloned());
    insert_present(&mut native, "usage", document.get("usage").cloned());
    Ok(json!({ "images": images, "native": { "alibaba": native } }))
}

const MINIMAX_PRESETS: [(&str, (u64, u64)); 8] = [
    ("1:1", (1024, 1024)),
    ("16:9", (1280, 720)),
    ("4:3", (1152, 864)),
    ("3:2", (1248, 832)),
    ("2:3", (832, 1248)),
    ("3:4", (864, 1152)),
    ("9:16", (720, 1280)),
    ("21:9", (1344, 576)),
];

fn minimax_presets(model: &str) -> Vec<(&'static str, (u64, u64))> {
    if model == "image-01" {
        MINIMAX_PRESETS.to_vec()
    } else {
        MINIMAX_PRESETS.into_iter().filter(|(name, _)| *name != "21:9").collect()
    }
}

async fn minimax(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
    prompt: &str,
    count: Option<u64>,
    sources: &[ImageSource],
) -> Result<Value, Error> {
    if sources.len() > 1 {
        return Err(media::request_error("MiniMax Images takes one subject reference image"));
    }
    let mut fields = Map::new();
    fields.insert("model".into(), json!(model.id));
    fields.insert("prompt".into(), json!(prompt));
    if let Some(source) = sources.first() {
        fields.insert(
            "subject_reference".into(),
            json!([{ "type": "character", "image_file": media::data_url(source) }]),
        );
    }
    if let Some(count) = count {
        fields.insert("n".into(), json!(count));
    }
    if input.get("aspect").is_some() || input.get("resolution").is_some() {
        let aspect = input.get("aspect").and_then(Value::as_str).unwrap_or("1:1");
        let presets = minimax_presets(&model.id);
        let preset = presets.iter().find(|(name, _)| *name == aspect).map(|(_, size)| *size);
        let requested_tier = input.get("resolution").and_then(Value::as_str).and_then(tier);
        if preset.is_some() && (input.get("resolution").is_none() || requested_tier == Some(1.0)) {
            fields.insert("aspect_ratio".into(), json!(aspect));
        } else if model.id == "image-01" {
            let (width, height) =
                exact("MiniMax Images", input, Limits::new(8.0).edges(512.0, 2048.0))?.expect("a shape was requested");
            fields.insert("width".into(), json!(width));
            fields.insert("height".into(), json!(height));
        } else {
            let shape = shape(input)?.expect("a shape was requested");
            let closest = nearest(&shape, &presets.iter().map(|(_, size)| *size).collect::<Vec<_>>());
            let name = presets.iter().find(|(_, size)| *size == closest).map(|(name, _)| *name).unwrap_or("");
            let requested =
                [input.get("aspect").and_then(Value::as_str), input.get("resolution").and_then(Value::as_str)]
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>()
                    .join(" at ");
            return Err(media::request_error(format!(
                "{} can't render {requested}; the closest size it takes is {}x{} ({name}). Change aspect or resolution, or set aspect_ratio in providerOptions",
                model.id, closest.0, closest.1
            )));
        }
    }
    fields.insert("response_format".into(), json!("base64"));
    variant_fields(model, &mut fields);
    let (status, document) =
        post_json(client, provider, model, "/image_generation", &Value::Object(fields), false).await?;
    if let Some(code) = document.pointer("/base_resp/status_code").and_then(Value::as_f64).filter(|code| *code != 0.0) {
        let message = format!(
            "MiniMax Images failed ({code}): {}",
            document.pointer("/base_resp/status_msg").and_then(Value::as_str).unwrap_or("unknown error")
        );
        let reason = match code as i64 {
            1002 => "rate_limit",
            1004 | 2049 => "authentication",
            2013 => "invalid_request",
            1026 => "content_filter",
            1008 => "rate_limit",
            _ => "provider",
        };
        return Err(Error::Provider { message, reason, status: Some(status), retry_after_ms: None });
    }
    let mut images = Vec::new();
    for data in document.pointer("/data/image_base64").and_then(Value::as_array).into_iter().flatten() {
        if let Some(data) = data.as_str() {
            let bytes = STANDARD
                .decode(data)
                .map_err(|_| media::invalid_output(status, "MiniMax Images returned invalid base64"))?;
            let mime = media::image_mime(&bytes, None, status)?;
            images.push(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }));
        }
    }
    for address in document.pointer("/data/image_urls").and_then(Value::as_array).into_iter().flatten() {
        if let Some(address) = address.as_str() {
            let (bytes, mime) = download(client, address, None).await?;
            images.push(json!({ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }));
        }
    }
    let failed = document
        .pointer("/metadata/failed_count")
        .and_then(|value| value.as_f64().or_else(|| value.as_str().and_then(|value| value.parse().ok())))
        .unwrap_or(0.0);
    if images.is_empty() {
        if failed > 0.0 {
            return Err(Error::Provider {
                message: format!("MiniMax Images blocked {failed} image(s) for content safety"),
                reason: "content_filter",
                status: Some(status),
                retry_after_ms: None,
            });
        }
        return Err(media::invalid_output(status, "MiniMax Images returned no images"));
    }
    let mut native = Map::new();
    insert_present(&mut native, "id", document.get("id").cloned());
    insert_present(&mut native, "successCount", document.pointer("/metadata/success_count").cloned());
    insert_present(&mut native, "failedCount", document.pointer("/metadata/failed_count").cloned());
    Ok(json!({ "images": images, "native": { "minimax": native } }))
}

async fn meta(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
    prompt: &str,
    count: Option<u64>,
    sources: &[ImageSource],
) -> Result<Value, Error> {
    let mut fields = Map::new();
    fields.insert("model".into(), json!(model.id));
    fields.insert("prompt".into(), json!(prompt));
    if !sources.is_empty() {
        fields.insert(
            "images".into(),
            json!(sources.iter().map(|source| json!({ "image_url": media::data_url(source) })).collect::<Vec<_>>()),
        );
    }
    if let Some(count) = count {
        fields.insert("n".into(), json!(count));
    }
    if let Some(aspect) = input.get("aspect").and_then(Value::as_str)
        && let Some((width, height)) = aspect.split_once(':')
        && let (Ok(width), Ok(height)) = (width.parse::<f64>(), height.parse::<f64>())
        && width > 0.0
        && height > 0.0
        && width.is_finite()
        && height.is_finite()
    {
        let (width, height) = fit(&Shape { ratio: width / height, tier: None }, Limits::new(16.0));
        fields.insert("size".into(), json!(format!("{width}x{height}")));
    }
    variant_fields(model, &mut fields);
    let path = if sources.is_empty() { "/images/generations" } else { "/images/edits" };
    let (status, document) = post_json(client, provider, model, path, &Value::Object(fields), false).await?;
    let format = document.get("output_format").and_then(Value::as_str).unwrap_or("webp").to_string();
    let mime = format!("image/{format}");
    let outputs = document
        .get("data")
        .and_then(Value::as_array)
        .filter(|outputs| !outputs.is_empty())
        .ok_or_else(|| media::invalid_output(status, "Meta Images returned no images"))?;
    let mut images = Vec::new();
    for output in outputs {
        images.push(image_from_item(client, status, output, Some(&mime)).await?);
    }
    let mut result = json!({ "images": images, "native": { "meta": { "outputFormat": format } } });
    if let Some(usage) = document.get("usage") {
        let input_tokens = usage.get("input_tokens").and_then(Value::as_f64);
        let output_tokens = usage.get("output_tokens").and_then(Value::as_f64);
        if input_tokens.is_some() || output_tokens.is_some() {
            let mut tokens = Map::new();
            insert_present(&mut tokens, "input", input_tokens.map(|value| json!(value)));
            insert_present(&mut tokens, "output", output_tokens.map(|value| json!(value)));
            result["tokens"] = Value::Object(tokens);
        }
    }
    Ok(result)
}

async fn cloudflare(
    client: &reqwest::Client,
    provider: &Provider,
    model: &Model,
    input: &Value,
    prompt: &str,
    count: Option<u64>,
    sources: &[ImageSource],
) -> Result<Value, Error> {
    if count.is_some_and(|count| count > 1) {
        return Err(media::request_error(
            "Cloudflare Workers AI generates one image per request; call it once per image",
        ));
    }
    let size = exact("Cloudflare Workers AI", input, Limits::new(16.0).edges(256.0, 2048.0))?;
    let mut fields = Map::new();
    fields.insert("prompt".into(), json!(prompt));
    if let Some((width, height)) = size {
        fields.insert("width".into(), json!(width));
        fields.insert("height".into(), json!(height));
    }
    let base = provider.base_url.trim_end_matches('/');
    let Some(root) = base.strip_suffix("/ai/v1") else {
        return Err(media::request_error(
            "Cloudflare Workers AI needs accountId or a baseURL ending in /ai/v1 to derive the Run API base"
                .to_string(),
        ));
    };
    let path = format!("/ai/run/{}", model.id);
    let request = client.post(media::endpoint(root, &path)?).timeout(std::time::Duration::from_secs(180));
    let request = variant_headers(auth(request, provider, false), model);
    let (status, content_type, bytes) = if model.id.starts_with("@cf/black-forest-labs/flux-2-") {
        let mut form = fields.clone();
        variant_fields(model, &mut form);
        form.remove("prompt");
        let boundary = crate::session::id("form");
        let mut body = Vec::new();
        body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\n{prompt}\r\n").as_bytes(),
        );
        for (name, value) in &form {
            if value.is_null() {
                continue;
            }
            let value = value.as_str().map(str::to_string).unwrap_or_else(|| value.to_string());
            body.extend_from_slice(
                format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n")
                    .as_bytes(),
            );
        }
        for (index, source) in sources.iter().enumerate() {
            body.extend_from_slice(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"input_image_{index}\"; filename=\"image_{index}\"\r\nContent-Type: {}\r\n\r\n", source.mime).as_bytes());
            body.extend_from_slice(&source.bytes);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        let response = opencode_api::transport::fetch(
            request
                .header(reqwest::header::CONTENT_TYPE, format!("multipart/form-data; boundary={boundary}"))
                .body(body),
        )
        .await
        .map_err(|_| media::provider_error("Image provider request failed"))?;
        let status = response.status().as_u16();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        (status, content_type, media::checked_bytes(response, MAX_RESPONSE_BYTES).await?)
    } else {
        if sources.len() > 1 {
            return Err(media::request_error(format!("{} takes one input image as image_b64", model.id)));
        }
        if let Some(source) = sources.first() {
            fields.insert("image_b64".into(), json!(STANDARD.encode(&source.bytes)));
        }
        variant_fields(model, &mut fields);
        let response = opencode_api::transport::fetch(request.json(&Value::Object(fields)))
            .await
            .map_err(|_| media::provider_error("Image provider request failed"))?;
        let status = response.status().as_u16();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        (status, content_type, media::checked_bytes(response, MAX_RESPONSE_BYTES).await?)
    };
    if !content_type.starts_with("application/json") {
        let mime = media::image_mime(&bytes, None, status)?;
        return Ok(json!({ "images": [{ "type": "image", "data": STANDARD.encode(&bytes), "mime": mime }] }));
    }
    let document: Value = serde_json::from_slice(&bytes)
        .map_err(|_| media::invalid_output(status, "Cloudflare Workers AI returned invalid JSON"))?;
    let data = document
        .pointer("/result/image")
        .and_then(Value::as_str)
        .ok_or_else(|| media::invalid_output(status, "Cloudflare Workers AI returned no image"))?;
    let decoded = STANDARD
        .decode(data)
        .map_err(|_| media::invalid_output(status, "Cloudflare Workers AI returned invalid base64"))?;
    let mime = media::image_mime(&decoded, None, status)?;
    let mut result = json!({ "images": [{ "type": "image", "data": STANDARD.encode(&decoded), "mime": mime }] });
    if let Some(usage) = document.pointer("/result/usage") {
        result["native"] = json!({ "cloudflare-workers-ai": { "usage": usage } });
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        extract::State,
        http::HeaderMap,
        routing::{get, post},
    };
    use std::sync::{Arc, Mutex};

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nimage";

    fn setup(package: &str, base: &str, id: &str) -> (Provider, Model) {
        let mut config =
            json!({"providers":{"test":{"package":package,"settings":{"baseURL":base,"apiKey":"secret"},"models":{}}}});
        config["providers"]["test"]["models"][id] = json!({"type":"image"});
        let config = crate::Config::from_value(&config);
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
    fn protocols_follow_the_provider_package() {
        let provider = |package: &str| {
            crate::Config::from_value(&json!({"providers":{"p":{"package":package,"settings":{"baseURL":"https://example.com"},"models":{}}}})).providers[0].clone()
        };
        assert_eq!(select(&provider("@opencode/ai/providers/xai/images")), Some(Protocol::Xai));
        assert_eq!(select(&provider("@opencode/ai/providers/google/images")), Some(Protocol::Google));
        assert_eq!(select(&provider("@opencode/ai/providers/zai/images")), Some(Protocol::Zai));
        assert_eq!(select(&provider("@opencode/ai/providers/alibaba/images")), Some(Protocol::Alibaba));
        assert_eq!(select(&provider("@opencode/ai/providers/minimax/images")), Some(Protocol::Minimax));
        assert_eq!(select(&provider("@opencode/ai/providers/meta/images")), Some(Protocol::Meta));
        assert_eq!(
            select(&provider("@opencode/ai/providers/cloudflare-workers-ai/images")),
            Some(Protocol::Cloudflare)
        );
        assert_eq!(select(&provider("@opencode/ai/providers/openai/images")), None);
    }

    #[tokio::test]
    async fn xai_sends_references_as_edit_body_and_keeps_usage() {
        let (base, task) = serve(Router::new().route("/v1/images/edits", post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer secret");
            assert_eq!(body, json!({
                "model":"grok-image","prompt":"garden","n":2,"aspect_ratio":"16:9","resolution":"2k",
                "image":{"url":format!("data:image/png;base64,{}", STANDARD.encode(PNG)),"type":"image_url"},
                "response_format":"b64_json",
            }));
            axum::Json(json!({"data":[{"b64_json":STANDARD.encode(PNG),"mime_type":"image/png"}],"usage":{"cost_in_usd_ticks":1}}))
        }))).await;
        let (provider, model) = setup("@opencode/ai/providers/xai/images", &format!("{base}/v1"), "grok-image");
        let result = image(Protocol::Xai, &crate::provider::client(), &provider, &model, &json!({"prompt":"garden","n":2,"aspect":"16:9","resolution":"2K","images":[{"mime":"image/png","data":STANDARD.encode(PNG)}]})).await.unwrap();
        assert_eq!(result["images"][0]["data"], STANDARD.encode(PNG));
        assert_eq!(result["native"]["xai"]["usage"]["cost_in_usd_ticks"], 1);
        task.abort();
    }

    #[tokio::test]
    async fn google_posts_generate_content_and_maps_usage_and_candidates() {
        let (base, task) = serve(Router::new().route("/v1beta/models/gemini-image:generateContent", post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(headers["x-goog-api-key"], "secret");
            assert!(!headers.contains_key("authorization"));
            assert_eq!(body, json!({
                "contents":[{"role":"user","parts":[{"text":"garden"},{"inlineData":{"mimeType":"image/png","data":STANDARD.encode(PNG)}}]}],
                "generationConfig":{"responseModalities":["IMAGE"],"imageConfig":{"aspectRatio":"4:3","imageSize":"2K"}}
            }));
            axum::Json(json!({
                "candidates":[{"index":0,"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":STANDARD.encode(PNG)},"thoughtSignature":"sig"}]},"finishReason":"STOP"}],
                "usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":5,"thoughtsTokenCount":2,"totalTokenCount":10},
                "modelVersion":"gemini-3","responseId":"r1"
            }))
        }))).await;
        let (provider, model) =
            setup("@opencode/ai/providers/google/images", &format!("{base}/v1beta"), "gemini-image");
        let result = image(Protocol::Google, &crate::provider::client(), &provider, &model, &json!({"prompt":"garden","aspect":"4:3","resolution":"2K","images":[{"mime":"image/png","data":STANDARD.encode(PNG)}]})).await.unwrap();
        assert_eq!(result["images"][0]["mime"], "image/png");
        assert_eq!(result["tokens"], json!({"input":3.0,"output":7.0}));
        assert_eq!(result["native"]["google"]["candidates"][0]["parts"][0]["thoughtSignature"], "sig");
        assert_eq!(result["native"]["google"]["responseId"], "r1");
        task.abort();
    }

    #[tokio::test]
    async fn zai_converts_the_shape_to_an_exact_size_and_downloads_urls() {
        let (base, task) = serve(Router::new().route("/api/paas/v4/images/generations", post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer secret");
            assert_eq!(body, json!({"model":"glm-image","prompt":"garden","size":"1024x1024"}));
            let host = headers["host"].to_str().unwrap();
            axum::Json(json!({"data":[{"url":format!("http://{host}/result")}],"created":1,"id":"i","request_id":"r"}))
        })).route("/result", get(|| async { PNG }))).await;
        let (provider, model) = setup("@opencode/ai/providers/zai/images", &format!("{base}/api/paas/v4"), "glm-image");
        let result = image(
            Protocol::Zai,
            &crate::provider::client(),
            &provider,
            &model,
            &json!({"prompt":"garden","aspect":"1:1","resolution":"1K"}),
        )
        .await
        .unwrap();
        assert_eq!(result["images"][0]["data"], STANDARD.encode(PNG));
        assert_eq!(result["native"]["zai"]["requestID"], "r");
        task.abort();
    }
    #[tokio::test]
    async fn alibaba_posts_one_message_and_collects_choice_images() {
        let (base, task) = serve(Router::new().route("/services/aigc/multimodal-generation/generation", post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer secret");
            assert_eq!(body, json!({
                "model":"qwen-image","input":{"messages":[{"role":"user","content":[
                    {"image":format!("data:image/png;base64,{}", STANDARD.encode(PNG))},{"text":"garden"}]}]},
                "parameters":{"size":"2352*1760","n":2}
            }));
            let host = headers["host"].to_str().unwrap();
            axum::Json(json!({"output":{"choices":[{"message":{"content":[{"image":format!("http://{host}/result")}]}}]},"request_id":"r","usage":{"image_count":2}}))
        })).route("/result", get(|| async { PNG }))).await;
        let (provider, model) = setup("@opencode/ai/providers/alibaba/images", &base, "qwen-image");
        let result = image(Protocol::Alibaba, &crate::provider::client(), &provider, &model, &json!({"prompt":"garden","n":2,"aspect":"4:3","resolution":"2K","images":[{"mime":"image/png","data":STANDARD.encode(PNG)}]})).await.unwrap();
        assert_eq!(result["images"][0]["data"], STANDARD.encode(PNG));
        assert_eq!(result["native"]["alibaba"]["requestID"], "r");
        task.abort();
    }

    #[tokio::test]
    async fn minimax_uses_a_preset_and_decodes_inline_images() {
        let (base, task) = serve(Router::new().route("/v1/image_generation", post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer secret");
            assert_eq!(body, json!({"model":"image-01","prompt":"sea","n":1,"aspect_ratio":"16:9","response_format":"base64"}));
            axum::Json(json!({"id":"i","data":{"image_base64":[STANDARD.encode(b"GIF89a...")]},"metadata":{"success_count":1,"failed_count":0},"base_resp":{"status_code":0}}))
        }))).await;
        let (provider, model) = setup("@opencode/ai/providers/minimax/images", &format!("{base}/v1"), "image-01");
        let result = image(
            Protocol::Minimax,
            &crate::provider::client(),
            &provider,
            &model,
            &json!({"prompt":"sea","n":1,"aspect":"16:9","resolution":"1K"}),
        )
        .await
        .unwrap();
        assert_eq!(result["images"][0]["mime"], "image/gif");
        assert_eq!(result["native"]["minimax"]["successCount"], 1);
        task.abort();
    }

    #[tokio::test]
    async fn meta_sends_a_size_hint_and_uses_the_output_format_as_the_mime() {
        let (base, task) = serve(Router::new().route("/v1/images/generations", post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(body, json!({"model":"meta-image","prompt":"garden","n":2,"size":"1024x1024"}));
            let host = headers["host"].to_str().unwrap();
            axum::Json(json!({"data":[{"url":format!("http://{host}/result")}],"output_format":"png","usage":{"input_tokens":1,"output_tokens":2}}))
        })).route("/result", get(|| async { PNG }))).await;
        let (provider, model) = setup("@opencode/ai/providers/meta/images", &format!("{base}/v1"), "meta-image");
        let result = image(
            Protocol::Meta,
            &crate::provider::client(),
            &provider,
            &model,
            &json!({"prompt":"garden","n":2,"aspect":"1:1"}),
        )
        .await
        .unwrap();
        assert_eq!(result["images"][0]["mime"], "image/png");
        assert_eq!(result["tokens"], json!({"input":1.0,"output":2.0}));
        assert_eq!(result["native"]["meta"]["outputFormat"], "png");
        task.abort();
    }

    #[tokio::test]
    async fn cloudflare_decodes_the_run_envelope_and_raw_bodies() {
        let (base, task) = serve(
            Router::new()
                .route(
                    "/ai/run/flux-1-schnell",
                    post(|| async {
                        axum::Json(json!({"result":{"image":STANDARD.encode(PNG),"usage":{"neurons":1}}}))
                    }),
                )
                .route("/ai/run/stable-diffusion", post(|| async { PNG })),
        )
        .await;
        let client = crate::provider::client();
        let (provider, model) =
            setup("@opencode/ai/providers/cloudflare-workers-ai/images", &format!("{base}/ai/v1"), "flux-1-schnell");
        let result =
            image(Protocol::Cloudflare, &client, &provider, &model, &json!({"prompt":"garden"})).await.unwrap();
        assert_eq!(result["images"][0]["mime"], "image/png");
        assert_eq!(result["native"]["cloudflare-workers-ai"]["usage"]["neurons"], 1);
        let (provider, model) =
            setup("@opencode/ai/providers/cloudflare-workers-ai/images", &format!("{base}/ai/v1"), "stable-diffusion");
        let result =
            image(Protocol::Cloudflare, &client, &provider, &model, &json!({"prompt":"garden"})).await.unwrap();
        assert_eq!(result["images"][0]["mime"], "image/png");
        task.abort();
    }

    #[tokio::test]
    async fn cloudflare_flux_2_uploads_multipart_images() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (base, task) = serve(Router::new().route("/ai/run/@cf/black-forest-labs/flux-2-pro", post(|State(seen): State<Arc<Mutex<Vec<u8>>>>, headers: HeaderMap, body: axum::body::Bytes| async move {
            assert!(headers["content-type"].to_str().unwrap().starts_with("multipart/form-data; boundary="));
            *seen.lock().unwrap() = body.to_vec();
            axum::Json(json!({"result":{"image":STANDARD.encode(PNG)}}))
        })).with_state(seen.clone())).await;
        let (provider, model) = setup(
            "@opencode/ai/providers/cloudflare-workers-ai/images",
            &format!("{base}/ai/v1"),
            "@cf/black-forest-labs/flux-2-pro",
        );
        image(
            Protocol::Cloudflare,
            &crate::provider::client(),
            &provider,
            &model,
            &json!({"prompt":"garden","images":[{"mime":"image/png","data":STANDARD.encode(PNG)}]}),
        )
        .await
        .unwrap();
        let body = seen.lock().unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("name=\"prompt\""));
        assert!(text.contains("name=\"input_image_0\"; filename=\"image_0\""));
        assert!(body.windows(PNG.len()).any(|window| window == PNG));
        task.abort();
    }
}
