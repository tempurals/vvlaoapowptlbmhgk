//! The client's `opencode.jsonc`, read the way the TypeScript `Config` reads it: `providers` maps an id to its
//! package and settings, and each provider's `models` map describes what the client may offer.
//!
//! Comments are stripped before parsing; a `providers` entry missing a `settings.baseURL` is skipped rather than
//! failing the whole file, so one broken provider does not take the client down.

use serde_json::Value;

/// One configured model, in the fields the wire `ModelInfo` needs.
#[derive(Clone, Debug, PartialEq)]
pub struct Model {
    pub id: String,
    pub name: String,
    pub context: i64,
    pub output: i64,
    pub tools: bool,
    pub input: Vec<String>,
    pub output_modalities: Vec<String>,
    pub reasoning: bool,
    pub temperature: bool,
}

/// One configured provider and its models.
#[derive(Clone, Debug, PartialEq)]
pub struct Provider {
    pub id: String,
    pub name: String,
    pub package: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub models: Vec<Model>,
}

impl Provider {
    pub fn model(&self, model: &str) -> Option<&Model> {
        self.models.iter().find(|entry| entry.id == model)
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
        if let Some((provider, model)) = self.default.as_ref().and_then(|(p, m)| self.model(p, m)) {
            return Some((provider, model));
        }
        let provider = self.providers.first()?;
        Some((provider, provider.models.first()?))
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
            let models = entry
                .get("models")
                .and_then(Value::as_object)
                .map(|models| models.iter().filter_map(|(id, model)| Model::from_value(id, model)).collect())
                .unwrap_or_default();
            providers.push(Provider {
                id: id.clone(),
                name: entry.get("name").and_then(Value::as_str).unwrap_or(id).to_string(),
                package: entry.get("package").and_then(Value::as_str).unwrap_or_default().to_string(),
                base_url: base_url.trim_end_matches('/').to_string(),
                api_key: settings.get("apiKey").and_then(Value::as_str).map(str::to_string),
                models,
            });
        }
        providers.sort_by(|a, b| a.id.cmp(&b.id));
        let default = value
            .get("model")
            .and_then(Value::as_str)
            .and_then(|model| model.split_once('/'))
            .map(|(provider, model)| (provider.to_string(), model.to_string()))
            .filter(|(provider, model)| providers.iter().any(|entry| entry.id == *provider && entry.model(model).is_some()));
        let mcp = crate::mcp::Server::from_config(value);
        Self { providers, default, mcp }
    }
}

impl Model {
    fn from_value(id: &str, value: &Value) -> Option<Self> {
        let capabilities = value.get("capabilities");
        let limit = value.get("limit");
        let strings = |key: &str| -> Vec<String> {
            capabilities
                .and_then(|caps| caps.get(key))
                .and_then(Value::as_array)
                .map(|list| list.iter().filter_map(Value::as_str).map(str::to_string).collect())
                .unwrap_or_else(|| vec!["text".to_string()])
        };
        Some(Self {
            id: id.to_string(),
            name: value.get("name").and_then(Value::as_str).unwrap_or(id).to_string(),
            context: limit.and_then(|limit| limit.get("context")).and_then(Value::as_i64).unwrap_or(128_000),
            output: limit.and_then(|limit| limit.get("output")).and_then(Value::as_i64).unwrap_or(8_192),
            tools: capabilities.and_then(|caps| caps.get("tools")).and_then(Value::as_bool).unwrap_or(true),
            input: strings("input"),
            output_modalities: strings("output"),
            reasoning: capabilities
                .and_then(|caps| caps.get("reasoning"))
                .map(|reasoning| reasoning.get("supported").and_then(Value::as_bool).unwrap_or(true))
                .unwrap_or(false),
            temperature: capabilities.and_then(|caps| caps.get("temperature")).and_then(Value::as_bool).unwrap_or(true),
        })
    }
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
    fn keeps_urls_in_strings_and_drops_comments() {
        let stripped = strip_comments(r#"{"a": "http://x//y", "b": 1 /* c */}"#);
        assert_eq!(stripped, r#"{"a": "http://x//y", "b": 1 }"#);
    }
}
