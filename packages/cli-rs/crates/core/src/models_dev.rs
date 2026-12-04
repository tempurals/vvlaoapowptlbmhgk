//! The models.dev voice catalog: which realtime models answer in speech, by the API they speak. The catalog is
//! fetched once, cached in the state directory with its ETag, and revalidated at most hourly; a failed fetch serves
//! the stale copy.

use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

const CATALOG_URL: &str = "https://models.opencode.ai/experimental/v2.0/api.json?type=realtime";
const REFRESH: Duration = Duration::from_secs(3600);

/// One realtime model that answers in speech, as the voice routes list it.
#[derive(Clone, Debug, PartialEq)]
pub struct Voice {
    pub id: String,
    pub name: String,
    /// The models.dev API the model speaks: `live`, `realtime`, `bidi-generate-content`.
    pub api: String,
    pub release_date: String,
}

pub struct Catalog {
    pub cache: PathBuf,
    pub etag: PathBuf,
    fetched: std::sync::Mutex<Option<Cached>>,
}

struct Cached {
    at: SystemTime,
    voices: Vec<ProviderVoices>,
}

#[derive(Clone, Debug)]
pub struct ProviderVoices {
    pub provider: String,
    pub voices: Vec<Voice>,
}

impl Catalog {
    pub fn new(cache: PathBuf) -> Self {
        let etag = cache.with_extension("etag");
        Self { cache, etag, fetched: std::sync::Mutex::new(None) }
    }

    /// A catalog already in memory, so an embedder or a test does not need the network.
    pub fn seeded(providers: Vec<ProviderVoices>) -> Self {
        Self {
            cache: PathBuf::new(),
            etag: PathBuf::new(),
            fetched: std::sync::Mutex::new(Some(Cached { at: SystemTime::now(), voices: providers })),
        }
    }

    /// The voice models per provider, fetching or revalidating when the cache is older than an hour. A failed fetch
    /// serves the stale copy and keeps quiet until the next hour.
    pub async fn voices(&self, client: &reqwest::Client) -> Vec<ProviderVoices> {
        if let Some(cached) = self.cached() {
            return cached;
        }
        match self.refresh(client).await {
            Ok(voices) => {
                *self.fetched.lock().unwrap_or_else(|poison| poison.into_inner()) =
                    Some(Cached { at: SystemTime::now(), voices: voices.clone() });
                voices
            }
            Err(_) => self
                .cached_any_age()
                .or_else(|| self.load().ok())
                .unwrap_or_default(),
        }
    }

    fn cached(&self) -> Option<Vec<ProviderVoices>> {
        let fetched = self.fetched.lock().unwrap_or_else(|poison| poison.into_inner());
        let cached = fetched.as_ref()?;
        if cached.at.elapsed().map(|elapsed| elapsed < REFRESH).unwrap_or(true) {
            Some(cached.voices.clone())
        } else {
            None
        }
    }

    fn cached_any_age(&self) -> Option<Vec<ProviderVoices>> {
        self.fetched
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .as_ref()
            .map(|cached| cached.voices.clone())
    }

    async fn refresh(&self, client: &reqwest::Client) -> Result<Vec<ProviderVoices>, String> {
        let mut request = client.get(CATALOG_URL).timeout(Duration::from_secs(15));
        if let Ok(tag) = std::fs::read_to_string(&self.etag) {
            let tag = tag.trim();
            if !tag.is_empty() {
                request = request.header("if-none-match", tag);
            }
        }
        let response = request.send().await.map_err(|error| error.to_string())?;
        if response.status() == reqwest::StatusCode::NOT_MODIFIED {
            return self.load().map_err(|error| error.to_string());
        }
        let status = response.status();
        if !status.is_success() {
            return Err(format!("models.dev returned HTTP {status}"));
        }
        let tag = response
            .headers()
            .get("etag")
            .and_then(|tag| tag.to_str().ok())
            .map(str::to_string);
        let body = response.bytes().await.map_err(|error| error.to_string())?;
        if let Some(tag) = tag {
            let _ = std::fs::write(&self.etag, tag);
        }
        if let Some(parent) = self.cache.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        std::fs::write(&self.cache, &body).map_err(|error| error.to_string())?;
        Ok(decode(&body))
    }

    fn load(&self) -> Result<Vec<ProviderVoices>, std::io::Error> {
        let body = std::fs::read(&self.cache)?;
        Ok(decode(&body))
    }
}

/// The voice models of a models.dev v2 catalog body: every realtime model that answers in speech and calls tools.
pub fn decode(body: &[u8]) -> Vec<ProviderVoices> {
    let Ok(value) = serde_json::from_slice::<Value>(body) else { return Vec::new() };
    let Some(catalog) = value.as_object() else { return Vec::new() };
    let mut providers: Vec<ProviderVoices> = catalog
        .iter()
        .filter_map(|(provider, entry)| {
            let models = entry.get("models")?.as_object()?;
            let mut voices: Vec<Voice> = models
                .iter()
                .filter_map(|(model_id, model)| {
                    let speaks = model
                        .get("modalities")?
                        .get("output")?
                        .as_array()?
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|output| output.starts_with("audio"));
                    let api = model.get("api")?.as_object()?.keys().next()?.clone();
                    let tools = model["capabilities"]["tools"]["supported"].as_bool().unwrap_or(false);
                    let status = model.get("status").and_then(Value::as_str).unwrap_or_default();
                    if model.get("type")?.as_str()? != "realtime" || !speaks || !tools || status == "deprecated" {
                        return None;
                    }
                    Some(Voice {
                        id: model.get("id").and_then(Value::as_str).unwrap_or(model_id).to_string(),
                        name: model.get("name").and_then(Value::as_str).unwrap_or(model_id).to_string(),
                        api,
                        release_date: model.get("release_date").and_then(Value::as_str).unwrap_or_default().to_string(),
                    })
                })
                .collect();
            if voices.is_empty() {
                return None;
            }
            voices.sort_by(|a, b| b.release_date.cmp(&a.release_date).then(a.id.cmp(&b.id)));
            Some(ProviderVoices { provider: provider.clone(), voices })
        })
        .collect();
    providers.sort_by(|a, b| a.provider.cmp(&b.provider));
    providers
}

/// The catalog as a JSON document the tests and diagnostics can read.
pub fn to_value(providers: &[ProviderVoices]) -> Value {
    json!(providers
        .iter()
        .map(|provider| {
            json!({
                "provider": provider.provider,
                "voices": provider.voices.iter().map(|voice| json!({
                    "id": voice.id,
                    "name": voice.name,
                    "api": voice.api,
                    "releaseDate": voice.release_date,
                })).collect::<Vec<_>>(),
            })
        })
        .collect::<Vec<_>>())
}

#[cfg(test)]
mod tests {
    use super::*;

    const CATALOG: &[u8] = br#"{
      "openai": {
        "id": "openai",
        "name": "OpenAI",
        "env": ["OPENAI_API_KEY"],
        "models": {
          "gpt-realtime-2.1": {
            "id": "gpt-realtime-2.1",
            "name": "GPT-Realtime-2.1",
            "type": "realtime",
            "api": { "realtime": {} },
            "modalities": { "input": ["text", "audio"], "output": ["text", "audio"] },
            "capabilities": { "tools": { "supported": true } },
            "release_date": "2026-02-01"
          },
          "gpt-live-1": {
            "id": "gpt-live-1",
            "name": "GPT-Live 1",
            "type": "realtime",
            "api": { "live": {} },
            "modalities": { "input": ["text", "audio"], "output": ["audio"] },
            "capabilities": { "tools": { "supported": true } },
            "release_date": "2026-03-01"
          },
          "gpt-realtime-old": {
            "id": "gpt-realtime-old",
            "name": "Old",
            "type": "realtime",
            "api": { "realtime": {} },
            "modalities": { "output": ["audio"] },
            "capabilities": { "tools": { "supported": true } },
            "status": "deprecated",
            "release_date": "2025-01-01"
          },
          "whisper": {
            "id": "whisper",
            "type": "transcription",
            "modalities": { "output": ["text"] }
          },
          "gpt-5": {
            "id": "gpt-5",
            "type": "chat",
            "modalities": { "output": ["text"] }
          }
        }
      },
      "xai": {
        "id": "xai",
        "name": "xAI",
        "env": [],
        "models": {
          "grok-voice": {
            "id": "grok-voice",
            "name": "Grok Voice",
            "type": "realtime",
            "api": { "realtime": {} },
            "modalities": { "output": ["audio"] },
            "capabilities": { "tools": { "supported": false } },
            "release_date": "2026-01-01"
          }
        }
      },
      "empty": { "id": "empty", "name": "Empty", "env": [], "models": {} }
    }"#;

    #[test]
    fn the_catalog_keeps_only_speaking_tool_calling_realtime_models() {
        let providers = decode(CATALOG);
        assert_eq!(providers.len(), 1, "xai's voice does not call tools and the empty provider is dropped");
        let openai = &providers[0];
        assert_eq!(openai.provider, "openai");
        let ids: Vec<&str> = openai.voices.iter().map(|voice| voice.id.as_str()).collect();
        assert_eq!(ids, vec!["gpt-live-1", "gpt-realtime-2.1"], "newest first; deprecated is skipped");
        assert_eq!(openai.voices[0].api, "live");
        assert_eq!(openai.voices[1].api, "realtime");
        assert_eq!(openai.voices[1].name, "GPT-Realtime-2.1");
        assert_eq!(openai.voices[1].release_date, "2026-02-01");
    }

    #[test]
    fn a_malformed_catalog_is_empty_rather_than_fatal() {
        assert!(decode(b"not json").is_empty());
        assert!(decode(br#"{"openai": {"models": "no"}}"#).is_empty());
        assert!(decode(br#"[]"#).is_empty());
    }

    #[tokio::test]
    async fn a_seeded_catalog_answers_without_the_network() {
        let catalog = Catalog::seeded(decode(CATALOG));
        let client = crate::provider::client();
        let voices = catalog.voices(&client).await;
        assert_eq!(voices.len(), 1);
        let value = to_value(&voices);
        assert_eq!(value[0]["provider"], "openai");
        assert_eq!(value[0]["voices"][1]["releaseDate"], "2026-02-01");
    }
}
