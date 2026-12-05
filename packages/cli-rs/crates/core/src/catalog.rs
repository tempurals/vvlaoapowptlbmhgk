//! The bundled models.dev v2 catalog: provider and model metadata the client ships with, decoded into the fields
//! `Config` and `ModelInfo` need. No network access; the snapshot is compiled into the binary.
use serde_json::{Map, Value, json};

const SNAPSHOT: &str = include_str!("../assets/models.json");

#[derive(Clone, Debug)]
pub struct Provider {
    pub id: String,
    pub name: String,
    pub env: Vec<String>,
    pub models: Vec<Model>,
}

#[derive(Clone, Debug)]
pub struct Model {
    pub id: String,
    pub name: String,
    pub model_type: String,
    pub family: Option<String>,
    pub released: i64,
    pub status: String,
    pub input: Vec<String>,
    pub output: Vec<String>,
    pub tools: bool,
    pub temperature: bool,
    pub reasoning: Vec<String>,
    pub context: i64,
    pub input_limit: Option<i64>,
    pub output_limit: i64,
    pub cost: Value,
    pub compatibility: Option<Value>,
    pub base_url: Option<String>,
    pub package: Option<String>,
    pub free: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    pub providers: Vec<Provider>,
}

impl Catalog {
    pub fn bundled() -> Self {
        let value: Value = serde_json::from_str(SNAPSHOT).unwrap_or(Value::Null);
        Self::from_value(&value)
    }

    pub fn from_value(value: &Value) -> Self {
        let Some(providers) = value.as_object() else { return Self::default() };
        let mut decoded = providers
            .iter()
            .map(|(id, provider)| {
                let models = provider
                    .get("models")
                    .and_then(Value::as_object)
                    .map(|models| models.values().filter_map(decode_model).collect())
                    .unwrap_or_default();
                Provider {
                    id: id.clone(),
                    name: provider.get("name").and_then(Value::as_str).unwrap_or(id).to_string(),
                    env: provider
                        .get("env")
                        .and_then(Value::as_array)
                        .map(|env| env.iter().filter_map(Value::as_str).map(str::to_string).collect())
                        .unwrap_or_default(),
                    models,
                }
            })
            .collect::<Vec<_>>();
        decoded.sort_by(|left, right| left.id.cmp(&right.id));
        Self { providers: decoded }
    }
}

fn decode_model(value: &Value) -> Option<Model> {
    let id = value.get("id").and_then(Value::as_str)?.to_string();
    let api_key = value
        .get("recommended_api")
        .and_then(Value::as_str)
        .filter(|key| value.get("api").and_then(|api| api.get(*key)).is_some())
        .or_else(|| value.get("api").and_then(Value::as_object).and_then(|api| api.keys().next().map(String::as_str)));
    let api = api_key.and_then(|key| value.get("api").and_then(|api| api.get(key)));
    let cost = value.get("cost").and_then(|cost| cost.get("text"));
    let price =
        |kind: &str| cost.and_then(|cost| cost.get(kind)).and_then(|kind| kind.get("price")).and_then(Value::as_f64);
    let input_price = price("input").unwrap_or(0.0);
    let output_price = price("output").unwrap_or(0.0);
    let cache = |kind: &str| {
        cost.and_then(|cost| cost.get(kind)).and_then(|kind| kind.get("cache")).cloned().unwrap_or(Value::Null)
    };
    let reasoning = value
        .pointer("/capabilities/reasoning")
        .filter(|reasoning| reasoning.get("supported").and_then(Value::as_bool).unwrap_or(false))
        .and_then(|reasoning| reasoning.get("effort"))
        .and_then(Value::as_array)
        .map(|effort| effort.iter().filter_map(Value::as_str).map(str::to_string).collect::<Vec<String>>())
        .unwrap_or_default();
    let compatibility = api
        .and_then(|api| api.get("compatibility"))
        .and_then(|compatibility| compatibility.get("reasoning_field"))
        .and_then(Value::as_str)
        .map(|field| json!({ "reasoningField": field }))
        .or_else(|| if reasoning.is_empty() { None } else { Some(json!({ "reasoningField": "reasoning_content" })) });
    Some(Model {
        id,
        name: value.get("name").and_then(Value::as_str).unwrap_or_default().to_string(),
        model_type: value.get("type").and_then(Value::as_str).unwrap_or("chat").to_string(),
        family: value.get("family").and_then(Value::as_str).map(str::to_string),
        released: value.get("release_date").and_then(Value::as_str).map(released).unwrap_or(0),
        status: value.get("status").and_then(Value::as_str).unwrap_or("active").to_string(),
        input: modalities(value.pointer("/modalities/input")),
        output: modalities(value.pointer("/modalities/output")),
        tools: value.pointer("/capabilities/tools/supported").and_then(Value::as_bool).unwrap_or(false),
        temperature: value.pointer("/capabilities/temperature").and_then(Value::as_bool).unwrap_or(false),
        reasoning,
        context: value.pointer("/limit/context").and_then(Value::as_i64).unwrap_or(128_000),
        input_limit: value.pointer("/limit/input").and_then(Value::as_i64),
        output_limit: value.pointer("/limit/output").and_then(Value::as_i64).unwrap_or(8_192),
        cost: json!([{
            "input": input_price,
            "output": output_price,
            "cache": {
                "read": cache("input").get("read").and_then(Value::as_f64).unwrap_or(0.0),
                "write": cache("input").get("write").and_then(Value::as_f64).unwrap_or(0.0),
            },
        }]),
        compatibility,
        base_url: api.and_then(|api| api.get("base_url")).and_then(Value::as_str).map(str::to_string),
        package: api.and_then(|api| api.pointer("/sdk/opencodeai")).and_then(Value::as_str).map(str::to_string),
        free: input_price == 0.0 && output_price == 0.0,
    })
}

fn modalities(value: Option<&Value>) -> Vec<String> {
    let mut out = Vec::new();
    for item in value.and_then(Value::as_array).into_iter().flatten() {
        let Some(item) = item.as_str() else { continue };
        let modality = match item {
            "application/pdf" => "pdf",
            "text" => "text",
            other => other.split('/').next().unwrap_or(other),
        };
        if !out.iter().any(|existing| existing == modality) {
            out.push(modality.to_string());
        }
    }
    out
}

/// `YYYY-MM-DD` or `YYYY-MM` at UTC midnight, in epoch milliseconds.
fn released(value: &str) -> i64 {
    let mut parts = value.split('-');
    let year: i64 = parts.next().and_then(|part| part.parse().ok()).unwrap_or(1970);
    let month: i64 = parts.next().and_then(|part| part.parse().ok()).unwrap_or(1);
    let day: i64 = parts.next().and_then(|part| part.parse().ok()).unwrap_or(1);
    days_from_civil(year, month, day) * 86_400_000
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let adjusted_month = (month + 9) % 12;
    let day_of_year = (153 * adjusted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

impl Catalog {
    pub fn model(&self, provider: &str, id: &str) -> Option<(&Provider, &Model)> {
        let entry = self.providers.iter().find(|entry| entry.id == provider)?;
        Some((entry, entry.models.iter().find(|model| model.id == id)?))
    }
}

/// Provider settings are JavaScript objects; keep the shape useful for callers that only need the map.
pub fn object(value: &Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

const CATALOG_URL: &str = "https://models.opencode.ai/experimental/v2.0/api.json?type=chat,decision,image,video,realtime,embedding,transcription&include=openai-codex,openai-chatgpt";
const REFRESH: std::time::Duration = std::time::Duration::from_secs(60 * 60);

impl Catalog {
    /// The live catalog when it can be fetched, its cached copy when fresh or the fetch fails, and the bundled
    /// snapshot as the last resort. One startup fetch at most; a cache younger than an hour avoids the network.
    pub fn load(data: &std::path::Path) -> Self {
        let directory = data.to_path_buf();
        let body_path = directory.join("catalog.json");
        let etag_path = directory.join("catalog.etag");
        let fresh = std::fs::metadata(&body_path)
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age < REFRESH);
        let cached = std::fs::read_to_string(&body_path).ok();
        if fresh && let Some(text) = &cached {
            let decoded = Self::from_text(text);
            if !decoded.providers.is_empty() {
                return decoded;
            }
        }
        let etag = std::fs::read_to_string(&etag_path)
            .ok()
            .map(|etag| etag.trim().to_string())
            .filter(|etag| !etag.is_empty());
        let fetched = std::thread::spawn(move || fetch(etag)).join().ok().flatten();
        if let Some((text, etag)) = fetched {
            let _ = std::fs::create_dir_all(&directory);
            let _ = std::fs::write(&body_path, &text);
            match etag {
                Some(etag) => {
                    let _ = std::fs::write(&etag_path, etag);
                }
                None => {
                    let _ = std::fs::remove_file(&etag_path);
                }
            }
            let decoded = Self::from_text(&text);
            if !decoded.providers.is_empty() {
                return decoded;
            }
        }
        cached
            .and_then(|text| Some(Self::from_text(&text)).filter(|catalog| !catalog.providers.is_empty()))
            .unwrap_or_else(Self::bundled)
    }

    fn from_text(text: &str) -> Self {
        serde_json::from_str::<Value>(text).map(|value| Self::from_value(&value)).unwrap_or_default()
    }
}

fn fetch(etag: Option<String>) -> Option<(String, Option<String>)> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().ok()?;
    runtime.block_on(async move {
        let request = opencode_api::transport::http_client()
            .get(CATALOG_URL)
            .timeout(std::time::Duration::from_secs(15))
            .header("user-agent", "opencode-rs");
        let request = match etag {
            Some(etag) => request.header("if-none-match", etag),
            None => request,
        };
        let response = opencode_api::transport::fetch(request).await.ok()?;
        if response.status() == reqwest::StatusCode::NOT_MODIFIED {
            return None;
        }
        if !response.status().is_success() {
            return None;
        }
        let etag = response.headers().get("etag").and_then(|value| value.to_str().ok()).map(str::to_string);
        Some((response.text().await.ok()?, etag))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bundled_catalog_decodes_providers_and_free_models() {
        let catalog = Catalog::bundled();
        assert!(catalog.providers.len() > 100);
        let opencode = catalog.providers.iter().find(|provider| provider.id == "opencode").expect("opencode");
        let free = opencode.models.iter().filter(|model| model.free && model.status != "deprecated").count();
        assert!(free > 5);
        assert!(opencode.models.iter().any(|model| model.id == "big-pickle"));
        let seaglass = opencode.models.iter().find(|model| model.id == "seaglass-alpha-free").expect("seaglass");
        assert_eq!(seaglass.model_type, "chat");
        assert!(seaglass.released > 1_700_000_000_000);
        assert_eq!(seaglass.package.as_deref(), Some("@opencode/ai/providers/openai-compatible"));
        assert!(seaglass.compatibility.is_some());
        assert!(!seaglass.reasoning.is_empty());
    }

    #[test]
    fn a_month_release_date_is_its_first_day() {
        assert_eq!(released("1970-01"), 0);
        assert_eq!(released("1970-01-02"), 86_400_000);
    }
}
