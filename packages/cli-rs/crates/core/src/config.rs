//! The client's `opencode.jsonc`, read the way the TypeScript `Config` reads it: `providers` maps an id to its
//! package and settings, and each provider's `models` map describes what the client may offer.
//!
//! Comments are stripped before parsing; a `providers` entry missing a `settings.baseURL` is skipped rather than
//! failing the whole file, so one broken provider does not take the client down.

use crate::catalog::Catalog;
use serde_json::{Map, Value, json};

/// One configured model, in the fields the wire `ModelInfo` needs.
#[derive(Clone, Debug, PartialEq)]
pub struct Model {
    pub id: String,
    pub name: String,
    /// The model's package: its own override, else the provider's.
    pub package: String,
    /// Provider headers overlaid with the model's own, keyed case-insensitively.
    pub headers: Vec<(String, String)>,
    /// Provider body fields deep-merged with the model's own.
    pub body: Map<String, Value>,
    pub settings: Option<Value>,
    pub model_type: String,
    pub family: Option<String>,
    pub status: String,
    pub released: i64,
    pub cost: Value,
    pub compatibility: Option<Value>,
    pub context: i64,
    /// The input-token limit, when the model declares one separately from its context window.
    pub input_limit: Option<i64>,
    pub output: i64,
    pub tools: bool,
    pub input: Vec<String>,
    pub output_modalities: Vec<String>,
    pub reasoning: bool,
    pub temperature: bool,
    /// Alternate request shapes a session may select by id (extra body fields and headers).
    pub variants: Vec<Variant>,
    /// The variant this handle selected; `None` sends the model as configured.
    pub variant: Option<Variant>,
}

/// One selectable request shape for a model: extra body fields, headers, and provider settings.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Variant {
    pub id: String,
    pub headers: Vec<(String, String)>,
    pub body: serde_json::Map<String, Value>,
    pub settings: Option<Value>,
}

/// One configured provider and its models.
#[derive(Clone, Debug, PartialEq)]
pub struct Provider {
    pub id: String,
    pub name: String,
    pub package: String,
    pub headers: Vec<(String, String)>,
    pub body: Map<String, Value>,
    pub base_url: String,
    pub api_key: Option<String>,
    /// The provider's own `settings` block, which carries its transport policy (timeouts, query, encoding).
    pub settings: Value,
    pub models: Vec<Model>,
}

impl Provider {
    pub fn model(&self, model: &str) -> Option<&Model> {
        self.models.iter().find(|entry| entry.id == model)
    }

    /// The `settings` a request uses: the provider's, with the model's own settings overlaid.
    pub fn merged_settings(&self, model: &Model) -> Value {
        let mut merged = self.settings.as_object().cloned().unwrap_or_default();
        if let Some(settings) = model.settings.as_ref().and_then(Value::as_object) {
            for (key, value) in settings {
                merged.insert(key.clone(), value.clone());
            }
        }
        Value::Object(merged)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Config {
    pub providers: Vec<Provider>,
    /// The top-level `model`, `provider/model`, chosen when a session names none.
    pub default: Option<(String, String)>,
    /// Local MCP servers the agent may call.
    pub mcp: Vec<crate::mcp::Server>,
}

impl Config {
    pub fn provider(&self, id: &str) -> Option<&Provider> {
        self.providers.iter().find(|provider| provider.id == id)
    }

    /// The configured default, else the first model of the first provider.
    pub fn default_model(&self) -> Option<(&Provider, &Model)> {
        if let Some((provider, model)) =
            self.default.as_ref().and_then(|(p, m)| self.model(p, m)).filter(|(_, model)| model.model_type == "chat")
        {
            return Some((provider, model));
        }
        self.providers.iter().find_map(|provider| {
            provider.models.iter().find(|model| model.model_type == "chat").map(|model| (provider, model))
        })
    }

    pub fn model(&self, provider: &str, model: &str) -> Option<(&Provider, &Model)> {
        let found = self.provider(provider)?;
        Some((found, found.model(model)?))
    }

    pub fn parse(text: &str) -> Self {
        let Ok(value) = serde_json::from_str::<Value>(&strip_comments(text)) else { return Self::default() };
        Self::from_value(&value)
    }

    pub fn from_value(value: &Value) -> Self {
        let Some(map) = value.get("providers").or_else(|| value.get("provider")).and_then(Value::as_object) else {
            return Self::default();
        };
        let mut providers = Vec::new();
        for (id, entry) in map {
            let settings = entry.get("settings").cloned().unwrap_or(Value::Null);
            let Some(base_url) = settings.get("baseURL").and_then(Value::as_str) else { continue };
            let package = entry.get("package").and_then(Value::as_str).unwrap_or_default().to_string();
            let headers = headers_from(entry.get("headers"));
            let body = body_from(entry.get("body"));
            let models = entry
                .get("models")
                .and_then(Value::as_object)
                .map(|models| {
                    models
                        .iter()
                        .filter_map(|(id, model)| Model::from_value(id, model, &package, &headers, &body))
                        .collect()
                })
                .unwrap_or_default();
            providers.push(Provider {
                id: id.clone(),
                name: entry.get("name").and_then(Value::as_str).unwrap_or(id).to_string(),
                package,
                headers,
                body,
                base_url: base_url.trim_end_matches('/').to_string(),
                api_key: settings.get("apiKey").and_then(Value::as_str).map(str::to_string),
                settings,
                models,
            });
        }
        providers.sort_by(|a, b| a.id.cmp(&b.id));
        let default = value
            .get("model")
            .and_then(Value::as_str)
            .and_then(|model| model.split_once('/'))
            .map(|(provider, model)| (provider.to_string(), model.to_string()))
            .filter(|(provider, model)| {
                providers.iter().any(|entry| entry.id == *provider && entry.model(model).is_some())
            });
        let mcp = crate::mcp::Server::from_config(value);
        Self { providers, default, mcp }
    }
}

impl Config {
    /// Adds catalog providers the client can use: opencode's public free models and any provider whose env key is
    /// set, plus configured providers keep their explicit models. The catalog never overrides a config entry.
    pub fn merge_catalog(&mut self, catalog: &Catalog, env: impl Fn(&str) -> Option<String>) {
        self.merge_catalog_with_keys(catalog, |provider| provider.env.iter().find_map(|name| env(name)));
    }

    /// Stored integration selections can enable a catalog provider before it has an explicit config entry.
    pub fn merge_catalog_with_keys(
        &mut self,
        catalog: &Catalog,
        key: impl Fn(&crate::catalog::Provider) -> Option<String>,
    ) {
        for provider in &catalog.providers {
            if let Some(configured) = self.providers.iter_mut().find(|configured| configured.id == provider.id) {
                if configured.models.is_empty() {
                    configured.models = provider
                        .models
                        .iter()
                        .filter(|model| model.status != "deprecated")
                        .filter(|model| {
                            matches!(
                                model.model_type.as_str(),
                                "chat" | "image" | "video" | "embedding" | "transcription" | "realtime"
                            )
                        })
                        .map(Model::from_catalog)
                        .collect();
                } else {
                    for model in &mut configured.models {
                        if let Some(entry) = provider.models.iter().find(|entry| entry.id == model.id) {
                            model.enrich(entry);
                        }
                    }
                }
                continue;
            }
            let configured_key = key(provider);
            let public = provider.id == "opencode";
            if !public && configured_key.is_none() {
                continue;
            }
            let mut models = Vec::new();
            let mut base_url = None;
            let mut package = None;
            for model in &provider.models {
                if model.status == "deprecated" || (public && configured_key.is_none() && !model.free) {
                    continue;
                }
                if !matches!(
                    model.model_type.as_str(),
                    "chat" | "image" | "video" | "embedding" | "transcription" | "realtime"
                ) {
                    continue;
                }
                if base_url.is_none() {
                    base_url = model.base_url.clone();
                    package = model.package.clone();
                }
                models.push(Model::from_catalog(model));
            }
            let Some(base_url) = base_url else { continue };
            self.providers.push(Provider {
                id: provider.id.clone(),
                name: provider.name.clone(),
                package: package.unwrap_or_default(),
                headers: Vec::new(),
                body: Map::new(),
                base_url: base_url.trim_end_matches('/').to_string(),
                api_key: configured_key.or_else(|| public.then(|| "public".to_string())),
                settings: json!({ "baseURL": base_url }),
                models,
            });
        }
        self.providers.sort_by(|left, right| left.id.cmp(&right.id));
    }
}

/// Reasoning variants spelled the way the model's route expects: Responses adds an automatic summary and encrypted
/// reasoning, while chat-completions only varies the effort.
fn catalog_variants(package: Option<&str>, efforts: &[String]) -> Vec<Variant> {
    let responses = package.is_some_and(|package| package.to_lowercase().contains("/responses"));
    efforts
        .iter()
        .map(|effort| Variant {
            id: effort.clone(),
            headers: Vec::new(),
            body: Map::new(),
            settings: Some(if responses {
                json!({ "reasoningEffort": effort, "reasoningSummary": "auto", "include": ["reasoning.encrypted_content"] })
            } else {
                json!({ "reasoningEffort": effort })
            }),
        })
        .collect()
}

impl Model {
    /// Fills the fields an explicit config left at their defaults from the catalog's entry for the same model.
    fn enrich(&mut self, value: &crate::catalog::Model) {
        if self.name == self.id {
            self.name = value.name.clone();
        }
        if self.family.is_none() {
            self.family = value.family.clone();
        }
        if self.released == 0 {
            self.released = value.released;
        }
        if self.cost.as_array().is_none_or(|cost| cost.is_empty()) {
            self.cost = value.cost.clone();
        }
        if self.compatibility.is_none() {
            self.compatibility = value.compatibility.clone();
        }
        if self.variants.is_empty() && !value.reasoning.is_empty() {
            self.variants = catalog_variants(value.package.as_deref(), &value.reasoning);
        }
        if self.context == 128_000 && self.input_limit.is_none() && self.output == 8_192 {
            self.context = value.context;
            self.input_limit = value.input_limit;
            self.output = value.output_limit;
        }
        if self.tools && self.temperature && self.input == ["text"] && self.output_modalities == ["text"] {
            self.tools = value.tools;
            self.temperature = value.temperature;
            self.input = value.input.clone();
            self.output_modalities = value.output.clone();
        }
    }
    fn from_catalog(value: &crate::catalog::Model) -> Self {
        let variants = catalog_variants(value.package.as_deref(), &value.reasoning);
        Self {
            id: value.id.clone(),
            name: value.name.clone(),
            package: value.package.clone().unwrap_or_default(),
            headers: Vec::new(),
            body: Map::new(),
            settings: None,
            model_type: value.model_type.clone(),
            family: value.family.clone(),
            status: value.status.clone(),
            released: value.released,
            cost: value.cost.clone(),
            compatibility: value.compatibility.clone(),
            context: value.context,
            input_limit: value.input_limit,
            output: value.output_limit,
            tools: value.tools,
            input: value.input.clone(),
            output_modalities: value.output.clone(),
            reasoning: !value.reasoning.is_empty(),
            temperature: value.temperature,
            variants,
            variant: None,
        }
    }
    fn from_value(
        id: &str,
        value: &Value,
        provider_package: &str,
        provider_headers: &[(String, String)],
        provider_body: &Map<String, Value>,
    ) -> Option<Self> {
        let capabilities = value.get("capabilities");
        let limit = value.get("limit");
        let model_type = value.get("type").and_then(Value::as_str).unwrap_or("chat");
        let strings = |key: &str| -> Vec<String> {
            capabilities
                .and_then(|caps| caps.get(key))
                .and_then(Value::as_array)
                .map(|list| list.iter().filter_map(Value::as_str).map(str::to_string).collect())
                .unwrap_or_else(|| {
                    vec![if key == "output" && matches!(model_type, "image" | "video") {
                        model_type.to_string()
                    } else {
                        "text".to_string()
                    }]
                })
        };
        let headers = merge_headers(provider_headers, &headers_from(value.get("headers")));
        let body = merge_records(provider_body, &body_from(value.get("body")));
        Some(Self {
            id: id.to_string(),
            name: value.get("name").and_then(Value::as_str).unwrap_or(id).to_string(),
            package: value.get("package").and_then(Value::as_str).unwrap_or(provider_package).to_string(),
            headers,
            body,
            settings: value.get("settings").cloned().filter(|settings| settings.is_object()),
            model_type: model_type.to_string(),
            family: value.get("family").and_then(Value::as_str).map(str::to_string),
            status: value.get("status").and_then(Value::as_str).unwrap_or("active").to_string(),
            released: 0,
            cost: json!([]),
            compatibility: None,
            context: limit.and_then(|limit| limit.get("context")).and_then(Value::as_i64).unwrap_or(128_000),
            input_limit: limit.and_then(|limit| limit.get("input")).and_then(Value::as_i64),
            output: limit.and_then(|limit| limit.get("output")).and_then(Value::as_i64).unwrap_or(8_192),
            tools: capabilities.and_then(|caps| caps.get("tools")).and_then(Value::as_bool).unwrap_or(true),
            input: strings("input"),
            output_modalities: strings("output"),
            reasoning: capabilities
                .and_then(|caps| caps.get("reasoning"))
                .map(|reasoning| reasoning.get("supported").and_then(Value::as_bool).unwrap_or(true))
                .unwrap_or(false),
            temperature: capabilities.and_then(|caps| caps.get("temperature")).and_then(Value::as_bool).unwrap_or(true),
            variants: variants_from(value),
            variant: None,
        })
    }
}

fn headers_from(value: Option<&Value>) -> Vec<(String, String)> {
    value
        .and_then(Value::as_object)
        .map(|headers| {
            headers
                .iter()
                .filter_map(|(name, value)| value.as_str().map(|value| (name.clone(), value.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

fn body_from(value: Option<&Value>) -> Map<String, Value> {
    value.and_then(Value::as_object).cloned().unwrap_or_default()
}

/// Later headers win case-insensitively, as the client merges provider and model headers.
fn merge_headers(base: &[(String, String)], overlay: &[(String, String)]) -> Vec<(String, String)> {
    let mut merged = std::collections::BTreeMap::new();
    for (name, value) in base.iter().chain(overlay) {
        merged.insert(name.to_lowercase(), (name.clone(), value.clone()));
    }
    merged.into_values().collect()
}

/// Deep JSON merge, as the client merges provider and model body overlays.
pub(crate) fn merge_records(base: &Map<String, Value>, overlay: &Map<String, Value>) -> Map<String, Value> {
    let mut merged = base.clone();
    for (key, value) in overlay {
        match (merged.get(key), value) {
            (Some(Value::Object(left)), Value::Object(right)) => {
                merged.insert(key.clone(), Value::Object(merge_records(left, right)));
            }
            _ => {
                merged.insert(key.clone(), value.clone());
            }
        }
    }
    merged
}

/// The `variants` array of a model entry: each names extra body fields, headers and settings.
fn variants_from(value: &Value) -> Vec<Variant> {
    value
        .get("variants")
        .and_then(Value::as_array)
        .map(|variants| {
            variants
                .iter()
                .filter_map(|variant| {
                    let id = variant.get("id").and_then(Value::as_str)?;
                    let headers = variant
                        .get("headers")
                        .and_then(Value::as_object)
                        .map(|headers| {
                            headers
                                .iter()
                                .filter_map(|(name, value)| {
                                    value.as_str().map(|value| (name.clone(), value.to_string()))
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    let body = variant.get("body").and_then(Value::as_object).cloned().unwrap_or_default();
                    let settings = variant.get("settings").filter(|settings| settings.is_object()).cloned();
                    Some(Variant { id: id.to_string(), headers, body, settings })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Removes `//` and `/* */` comments outside string literals. JSONC has no other extension this file needs.
pub fn strip_comments(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut index = 0;
    let mut in_string = false;
    let mut escaped = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            out.push(byte as char);
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        match byte {
            b'"' => {
                in_string = true;
                out.push('"');
                index += 1;
            }
            b'/' if bytes.get(index + 1) == Some(&b'/') => {
                while index < bytes.len() && bytes[index] != b'\n' {
                    index += 1;
                }
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index += 2;
                while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/') {
                    index += 1;
                }
                index = (index + 2).min(bytes.len());
            }
            _ => {
                out.push(byte as char);
                index += 1;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLAMA: &str = r#"
    {
      // the provider the port is tested against
      "model": "flama/deepseek-v4.1-flash-1017",
      "providers": {
        "flama": {
          "name": "Flama AI",
          "package": "@opencode/ai/providers/openai-compatible",
          "settings": { "baseURL": "https://ai.tryflama.com/v1/", "apiKey": "k" },
          "models": {
            "deepseek-v4.1-flash-1017": {
              "name": "DeepSeek V4.1 Flash",
              "capabilities": { "tools": true, "input": ["text", "image"], "output": ["text"],
                                "reasoning": { "supported": true } },
              "limit": { "context": 1000000, "output": 65000 }
            }
          }
        }
      }
    }"#;

    #[test]
    fn reads_a_provider_and_its_models() {
        let config = Config::parse(FLAMA);
        let (provider, model) = config.default_model().expect("a provider");
        assert_eq!(provider.id, "flama");
        assert_eq!(provider.base_url, "https://ai.tryflama.com/v1");
        assert_eq!(model.id, "deepseek-v4.1-flash-1017");
        assert_eq!(model.context, 1_000_000);
        assert!(model.reasoning && model.tools);
        assert_eq!(config.default.as_ref().map(|(provider, _)| provider.as_str()), Some("flama"));
    }

    #[test]
    fn reads_model_variants() {
        let config = Config::parse(
            r#"{ "providers": { "p": { "settings": { "baseURL": "https://x" },
                 "models": { "m": { "variants": [
                    { "id": "fast", "body": { "reasoning_effort": "low" },
                      "headers": { "x-mode": "fast" }, "settings": { "encoding": "json" } }
                 ] } } } } }"#,
        );
        let (_, model) = config.default_model().expect("a model");
        assert_eq!(model.variants.len(), 1);
        assert_eq!(model.variants[0].id, "fast");
        assert_eq!(model.variants[0].body["reasoning_effort"], serde_json::json!("low"));
        assert_eq!(model.variants[0].headers, vec![("x-mode".to_string(), "fast".to_string())]);
        assert!(model.variant.is_none());
    }

    #[test]
    fn keeps_urls_in_strings_and_drops_comments() {
        let stripped = strip_comments(r#"{"a": "http://x//y", "b": 1 /* c */}"#);
        assert_eq!(stripped, r#"{"a": "http://x//y", "b": 1 }"#);
    }
    #[test]
    fn merges_provider_and_model_overlays_case_insensitively_and_deeply() {
        let config = Config::parse(
            r#"{ "providers": { "p": {
                 "package": "root", "headers": { "X-Mode": "base", "x-keep": "1" },
                 "body": { "temperature": 1, "nested": { "left": true } },
                 "settings": { "baseURL": "https://x" },
                 "models": { "m": {
                    "package": "override", "headers": { "x-mode": "model" },
                    "body": { "nested": { "right": true } },
                    "settings": { "reasoningEffort": "low" } } } } } }"#,
        );
        let (provider, model) = config.default_model().expect("a model");
        assert_eq!(provider.package, "root");
        assert_eq!(provider.headers.len(), 2);
        assert_eq!(model.package, "override");
        assert_eq!(
            model.headers,
            vec![("x-keep".to_string(), "1".to_string()), ("x-mode".to_string(), "model".to_string())]
        );
        assert_eq!(model.body["temperature"], serde_json::json!(1));
        assert_eq!(model.body["nested"]["left"], serde_json::json!(true));
        assert_eq!(model.body["nested"]["right"], serde_json::json!(true));
        assert_eq!(
            model.settings.as_ref().and_then(|value| value.get("reasoningEffort")),
            Some(&serde_json::json!("low"))
        );
        assert_eq!(provider.base_url, "https://x");
    }

    #[test]
    fn the_catalog_adds_public_free_models_and_credentialed_providers_only() {
        let catalog = crate::catalog::Catalog::from_value(&serde_json::json!({
            "opencode": {"name": "OpenCode", "env": ["OPENCODE_API_KEY"], "models": {
                "free": {"id": "free", "type": "chat", "name": "Free", "release_date": "2024-01-02",
                    "modalities": {"input": ["text", "image/png"], "output": ["text"]},
                    "capabilities": {"tools": {"supported": true}, "temperature": true,
                        "reasoning": {"supported": true, "effort": ["low", "high"]}},
                    "limit": {"context": 100, "input": 50, "output": 10},
                    "cost": {"text": {"input": {"price": 0}, "output": {"price": 0}}},
                    "api": {"chat-completions": {"base_url": "https://opencode.test/v1",
                        "sdk": {"opencodeai": "@opencode/ai/providers/openai-compatible"}}},
                    "recommended_api": "chat-completions"},
                "paid": {"id": "paid", "type": "chat", "name": "Paid", "release_date": "2024-01-01",
                    "limit": {"context": 1}, "cost": {"text": {"input": {"price": 1}, "output": {"price": 1}}},
                    "api": {"chat-completions": {"base_url": "https://opencode.test/v1",
                        "sdk": {"opencodeai": "@opencode/ai/providers/openai-compatible"}}}},
                "old": {"id": "old", "type": "chat", "name": "Old", "status": "deprecated",
                    "cost": {"text": {"input": {"price": 0}, "output": {"price": 0}}},
                    "api": {"chat-completions": {"base_url": "https://opencode.test/v1"}}}
            }},
            "anthropic": {"name": "Anthropic", "env": ["ANTHROPIC_API_KEY"], "models": {
                "claude": {"id": "claude", "type": "chat", "name": "Claude", "limit": {"context": 200},
                    "api": {"messages": {"base_url": "https://anthropic.test", "sdk": {"opencodeai": "@opencode/ai/providers/anthropic"}}}}
            }}
        }));
        let mut config = Config::default();
        config.merge_catalog(&catalog, |_| None);
        assert!(config.provider("anthropic").is_none());
        let opencode = config.provider("opencode").expect("public models");
        assert_eq!(opencode.api_key.as_deref(), Some("public"));
        assert_eq!(opencode.models.len(), 1);
        let free = &opencode.models[0];
        assert_eq!(free.id, "free");
        assert_eq!(free.context, 100);
        assert_eq!(free.input_limit, Some(50));
        assert_eq!(free.output, 10);
        assert_eq!(free.input, vec!["text".to_string(), "image".to_string()]);
        assert_eq!(free.package, "@opencode/ai/providers/openai-compatible");
        assert_eq!(free.released, 1_704_153_600_000);
        assert_eq!(free.variants.iter().map(|variant| variant.id.as_str()).collect::<Vec<_>>(), vec!["low", "high"]);

        let mut config = Config::default();
        config.merge_catalog(&catalog, |name| (name == "ANTHROPIC_API_KEY").then(|| "key".to_string()));
        let anthropic = config.provider("anthropic").expect("credentialed provider");
        assert_eq!(anthropic.api_key.as_deref(), Some("key"));
    }

    #[test]
    fn catalog_metadata_fills_configured_defaults_and_an_empty_model_list() {
        let catalog = crate::catalog::Catalog::from_value(&serde_json::json!({
            "xai": {"name": "xAI", "models": {
                "grok-test": {"id": "grok-test", "type": "chat", "name": "Grok Test", "family": "grok",
                    "release_date": "2025-06-01", "modalities": {"input": ["text", "image/png"], "output": ["text"]},
                    "capabilities": {"tools": {"supported": true}, "temperature": true,
                        "reasoning": {"supported": true, "effort": ["low"]}},
                    "limit": {"context": 500000, "input": 100000, "output": 20000},
                    "cost": {"text": {"input": {"price": 2}, "output": {"price": 4}}},
                    "api": {"responses": {"base_url": "https://api.x.ai/v1", "sdk": {"opencodeai": "@opencode/ai/providers/xai"}}}}
            }}
        }));
        let mut config = Config::parse(
            r#"{ "providers": { "xai": {
            "package": "@opencode/ai/providers/xai", "settings": { "baseURL": "https://api.x.ai/v1", "apiKey": "k" },
            "models": { "grok-test": {} } } } }"#,
        );
        config.merge_catalog(&catalog, |_| None);
        let model = &config.provider("xai").expect("provider").models[0];
        assert_eq!(model.name, "Grok Test");
        assert_eq!(model.family.as_deref(), Some("grok"));
        assert_eq!((model.context, model.input_limit, model.output), (500000, Some(100000), 20000));
        assert_eq!(model.input, vec!["text".to_string(), "image".to_string()]);
        assert_eq!(model.released, 1_748_736_000_000);
        assert_eq!(model.variants.len(), 1);

        let mut config = Config::parse(
            r#"{ "providers": { "xai": {
            "package": "@opencode/ai/providers/xai", "settings": { "baseURL": "https://api.x.ai/v1", "apiKey": "k" } } } }"#,
        );
        config.merge_catalog(&catalog, |_| None);
        assert_eq!(config.provider("xai").expect("provider").models.len(), 1);
    }
}
