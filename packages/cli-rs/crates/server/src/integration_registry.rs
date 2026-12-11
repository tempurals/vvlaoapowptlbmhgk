//! Key/environment integrations are discoverable before a model provider is available.
//! OAuth and external builtins belong to their implementing modules, not this registry.
use std::collections::BTreeMap;

use serde_json::{Value, json};

#[derive(Clone, Default)]
pub(crate) struct Registry {
    entries: BTreeMap<String, Value>,
    catalog: opencode_core::catalog::Catalog,
    configured: BTreeMap<String, Value>,
}

impl Registry {
    pub(crate) fn new(catalog: &Value, config: &Value, env: impl Fn(&str) -> Option<String>) -> Self {
        let mut registry = Self {
            catalog: opencode_core::catalog::Catalog::from_value(catalog),
            configured: config
                .get("providers")
                .or_else(|| config.get("provider"))
                .and_then(Value::as_object)
                .map(|providers| providers.iter().map(|(id, value)| (id.clone(), value.clone())).collect())
                .unwrap_or_default(),
            ..Self::default()
        };
        if let Some(providers) = catalog.as_object() {
            for (id, provider) in providers {
                let Some(names) = provider.get("env").and_then(Value::as_array) else { continue };
                // models.dev rejects malformed environment lists, rather than inventing variable names.
                if names.is_empty() || names.iter().any(|name| !name.is_string()) {
                    continue;
                }
                registry.rename(id, provider.get("name").and_then(Value::as_str).unwrap_or(id));
                registry.method(id, json!({"type":"key"}));
                registry.method(id, json!({"type":"env","names":names}));
            }
        }
        let providers = config.get("providers").or_else(|| config.get("provider")).and_then(Value::as_object);
        let settings =
            |id: &str| providers.and_then(|p| p.get(id)).and_then(|p| p.get("settings")).cloned().unwrap_or_default();
        let present = |name: &str| env(name).is_some_and(|value| !value.is_empty());
        registry.method("amazon-bedrock", json!({"type":"env","names":["AWS_BEARER_TOKEN_BEDROCK"]}));
        registry.method("amazon-bedrock", json!({"type":"key","label":"Bedrock API key"}));
        registry.method("azure", json!({"type":"env","names":["AZURE_API_KEY","AZURE_COGNITIVE_SERVICES_API_KEY"]}));
        let azure = settings("azure");
        let mut key = json!({"type":"key","label":"API key"});
        if !azure.get("baseURL").is_some_and(Value::is_string)
            && !azure.get("resourceName").is_some_and(|v| v.as_str().is_some_and(|s| !s.is_empty()))
            && !present("AZURE_RESOURCE_NAME")
            && !present("AZURE_COGNITIVE_SERVICES_RESOURCE_NAME")
        {
            key["form"] = json!([field("resourceName", "Enter Azure Resource Name", "e.g. my-models")]);
        }
        registry.method("azure", key);
        let gateway = settings("cloudflare-ai-gateway");
        let mut fields = Vec::new();
        if !gateway.get("baseURL").is_some_and(Value::is_string) {
            if !gateway.get("accountId").is_some_and(Value::is_string) && !present("CLOUDFLARE_ACCOUNT_ID") {
                fields.push(field(
                    "accountId",
                    "Enter your Cloudflare Account ID",
                    "e.g. 1234567890abcdef1234567890abcdef",
                ));
            }
            if !gateway.get("gatewayId").is_some_and(Value::is_string) && !present("CLOUDFLARE_GATEWAY_ID") {
                fields.push(field("gatewayId", "Enter your Cloudflare AI Gateway ID", "e.g. my-gateway"));
            }
        }
        let mut key = json!({"type":"key","label":"Gateway API token"});
        if !fields.is_empty() {
            key["form"] = json!(fields);
        }
        registry.method("cloudflare-ai-gateway", key);
        registry.method(
            "cloudflare-workers-ai",
            json!({"type":"env","names":["CLOUDFLARE_API_KEY","CLOUDFLARE_WORKERS_AI_TOKEN","CLOUDFLARE_API_TOKEN"]}),
        );
        let workers = settings("cloudflare-workers-ai");
        let mut key = json!({"type":"key","label":"API key"});
        if !workers.get("baseURL").is_some_and(Value::is_string)
            && !workers.get("accountId").is_some_and(Value::is_string)
            && !present("CLOUDFLARE_ACCOUNT_ID")
        {
            key["form"] = json!([field(
                "accountId",
                "Enter your Cloudflare Account ID",
                "e.g. 1234567890abcdef1234567890abcdef"
            )]);
        }
        registry.method("cloudflare-workers-ai", key);
        for (id, names) in [
            ("databricks", vec!["DATABRICKS_TOKEN"]),
            ("github-copilot", vec!["COPILOT_GITHUB_TOKEN"]),
            ("google-vertex", vec!["GOOGLE_VERTEX_API_KEY"]),
            ("neon", vec!["NEON_AI_GATEWAY_TOKEN"]),
        ] {
            if id == "github-copilot"
                && let Some(entry) = registry.entries.get_mut(id)
            {
                entry["methods"].as_array_mut().unwrap().retain(|m| m["type"] != "key");
            }
            registry.method(id, json!({"type":"env","names":names}));
        }
        registry.rename("opencode", "OpenCode");
        registry.method("opencode", json!({"type":"key","label":"API key (service account)"}));
        registry.method("snowflake-cortex", json!({"type":"key","label":"Paste PAT or bearer token","form":[field("account", "Snowflake account", "myorg-myaccount")]}));
        registry.method(
            "snowflake-cortex",
            json!({"type":"env","names":["SNOWFLAKE_CORTEX_TOKEN","SNOWFLAKE_CORTEX_PAT"]}),
        );
        registry.rename("xai", "xAI");
        registry.method("xai", json!({"type":"key","label":"Manually enter API Key"}));
        for (id, name, variable) in [
            ("exa", "Exa", "EXA_API_KEY"),
            ("firecrawl", "Firecrawl", "FIRECRAWL_API_KEY"),
            ("parallel", "Parallel", "PARALLEL_API_KEY"),
            ("tavily", "Tavily", "TAVILY_API_KEY"),
            ("tinyfish", "TinyFish", "TINYFISH_API_KEY"),
        ] {
            registry.rename(id, name);
            registry.method(id, json!({"type":"key"}));
            registry.method(id, json!({"type":"env","names":[variable]}));
        }
        if let Some(providers) = providers {
            for (id, provider) in providers {
                // Config's env field is optional array<string>; null and null elements are invalid.
                if provider
                    .get("env")
                    .is_some_and(|env| env.as_array().is_none_or(|names| names.iter().any(|n| !n.is_string())))
                {
                    continue;
                }
                if !registry.entries.contains_key(id) {
                    registry.method(id, json!({"type":"key","label":"Manually enter API Key"}));
                }
                if let Some(name) = provider.get("name").and_then(Value::as_str).filter(|name| !name.is_empty()) {
                    registry.rename(id, name);
                }
                if let Some(names) = provider.get("env") {
                    registry.method(id, json!({"type":"env","names":names}));
                }
            }
        }
        registry
    }

    fn rename(&mut self, id: &str, name: &str) {
        let entry = self.entries.entry(id.into()).or_insert_with(|| json!({"id":id,"name":id,"methods":[]}));
        entry["name"] = json!(name);
    }

    /// Updating a method preserves its registration position, as the TS editor does.
    pub(crate) fn method(&mut self, id: &str, method: Value) {
        let entry = self.entries.entry(id.into()).or_insert_with(|| json!({"id":id,"name":id,"methods":[]}));
        let methods = entry["methods"].as_array_mut().unwrap();
        if let Some(existing) = methods.iter_mut().find(|existing| {
            existing["type"] == method["type"]
                && (existing.get("id").is_none() || method.get("id").is_none() || existing["id"] == method["id"])
        }) {
            *existing = method;
        } else {
            methods.push(method);
        }
    }

    pub(crate) fn get(&self, id: &str) -> Option<&Value> {
        self.entries.get(id)
    }

    #[cfg(test)]
    pub(crate) fn configured(&mut self, config: &opencode_core::Config) {
        for provider in &config.providers {
            if !self.entries.contains_key(&provider.id) {
                self.rename(&provider.id, &provider.name);
                self.method(&provider.id, json!({"type":"key","label":"Manually enter API Key"}));
            }
        }
    }

    pub(crate) fn entries(&self, credentials: &[Value], env: impl Fn(&str) -> Option<String>) -> Vec<Value> {
        let mut entries: Vec<_> = self.entries.values().cloned().collect();
        for entry in &mut entries {
            entry["connections"] = json!(connections(entry, credentials, &env));
        }
        sort(&mut entries);
        entries
    }

    pub(crate) fn key(&self, id: &str, credentials: &[Value], env: impl Fn(&str) -> Option<String>) -> Option<Value> {
        let connection = connections(self.get(id)?, credentials, &env).into_iter().next()?;
        resolve(&connection, credentials, env).filter(|value| value["type"] == "key")
    }
}

fn field(key: &str, title: &str, placeholder: &str) -> Value {
    json!({"key":key,"title":title,"required":true,"type":"string","placeholder":placeholder})
}

pub(crate) fn sort(entries: &mut [Value]) {
    entries.sort_by_key(|entry| entry["name"].as_str().unwrap_or_default().to_lowercase());
}

/// Selected stored credentials precede newer unselected ones, followed by declared live env names.
pub(crate) fn connections(entry: &Value, credentials: &[Value], env: impl Fn(&str) -> Option<String>) -> Vec<Value> {
    let mut stored: Vec<_> =
        credentials.iter().enumerate().filter(|(_, c)| c["integrationID"] == entry["id"]).collect();
    stored.sort_by_key(|(index, c)| (std::cmp::Reverse(c["active"] == true), std::cmp::Reverse(*index)));
    let mut connections: Vec<_> = stored
        .into_iter()
        .map(|(_, c)| {
            json!({
                "type":"credential","id":c["id"],"label":c["label"],"method":c["value"]["type"]
            })
        })
        .collect();
    for method in entry["methods"].as_array().into_iter().flatten().filter(|m| m["type"] == "env") {
        for name in method["names"].as_array().into_iter().flatten().filter_map(Value::as_str) {
            if env(name).is_some_and(|value| !value.is_empty()) {
                connections.push(json!({"type":"env","name":name}));
            }
        }
    }
    connections
}

/// Resolve the requested connection itself; an explicit env choice never falls back to a stored credential.
pub(crate) fn resolve(
    connection: &Value,
    credentials: &[Value],
    env: impl Fn(&str) -> Option<String>,
) -> Option<Value> {
    match connection["type"].as_str()? {
        "env" => env(connection["name"].as_str()?)
            .filter(|value| !value.is_empty())
            .map(|key| json!({"type":"key","key":key})),
        "credential" => credentials.iter().find(|c| c["id"] == connection["id"]).map(|c| c["value"].clone()),
        _ => None,
    }
}

pub(crate) fn env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

pub(crate) fn load_config(directory: &std::path::Path) -> Value {
    ["opencode.jsonc", "opencode.json"]
        .into_iter()
        .find_map(|name| {
            std::fs::read_to_string(directory.join(name))
                .ok()
                .and_then(|text| serde_json::from_str(&opencode_core::config::strip_comments(&text)).ok())
        })
        .unwrap_or_default()
}

pub(crate) fn load_catalog(data: &std::path::Path) -> Value {
    let path = data.join("catalog.json");
    let cached = std::fs::read_to_string(&path).ok();
    let _ = opencode_core::catalog::Catalog::load(data);
    std::fs::read_to_string(path)
        .ok()
        .into_iter()
        .chain(cached)
        .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
        .find(|value| !opencode_core::catalog::Catalog::from_value(value).providers.is_empty())
        .unwrap_or_else(|| serde_json::from_str(include_str!("../../core/assets/models.json")).unwrap_or_default())
}

pub(crate) fn apply(config: &mut opencode_core::Config, registry: &Registry, credentials: &[Value]) {
    // Core's parser requires a baseURL, while these packages construct it from resource/account settings.
    // Seed only missing configured providers; the temporary empty URL is removed below before requests.
    for (id, entry) in &registry.configured {
        if !endpoint_integration(id) || config.provider(id).is_some() {
            continue;
        }
        let mut entry = entry.clone();
        if !entry["settings"].is_object() {
            entry["settings"] = json!({});
        }
        if entry["settings"].get("baseURL").is_none() {
            entry["settings"]["baseURL"] = json!("");
        }
        let mut parsed = opencode_core::Config::from_value(&json!({"providers":{id:entry}}));
        config.providers.append(&mut parsed.providers);
    }
    config.merge_catalog_with_keys(&registry.catalog, |provider| {
        registry.key(&provider.id, credentials, env).and_then(|value| value["key"].as_str().map(str::to_owned))
    });
    for provider in &mut config.providers {
        let credential = registry.key(&provider.id, credentials, env);
        if let Some(credential) = &credential {
            provider.api_key = credential["key"].as_str().map(str::to_owned);
            for settings in std::iter::once(&mut provider.settings)
                .chain(provider.models.iter_mut().filter_map(|m| m.settings.as_mut()))
            {
                if let Some(settings) = settings.as_object_mut() {
                    for name in ["apiKey", "authToken", "accessToken"] {
                        settings.remove(name);
                    }
                }
            }
            if !provider.settings.is_object() {
                provider.settings = json!({});
            }
            provider.settings["apiKey"] = credential["key"].clone();
        }
        if endpoint_integration(&provider.id) {
            apply_endpoints(provider, registry, credential.as_ref());
            if provider.id == "snowflake-cortex"
                && let Some(token) = env("SNOWFLAKE_CORTEX_TOKEN").or_else(|| env("SNOWFLAKE_CORTEX_PAT"))
                && !token.is_empty()
            {
                provider.api_key = Some(token.clone());
                provider.settings["apiKey"] = json!(token);
            }
        }
    }
}

fn endpoint_integration(id: &str) -> bool {
    matches!(id, "azure" | "cloudflare-workers-ai" | "cloudflare-ai-gateway" | "snowflake-cortex")
}

fn apply_endpoints(provider: &mut opencode_core::config::Provider, registry: &Registry, credential: Option<&Value>) {
    let configured = registry.configured.get(&provider.id);
    let catalog = registry.catalog.providers.iter().find(|entry| entry.id == provider.id);
    let catalog_base = catalog.and_then(|entry| entry.models.iter().find_map(|model| model.base_url.as_deref()));
    // A typed Config supplied without its raw document can still carry an explicit endpoint.
    let explicit = configured.and_then(|entry| entry.pointer("/settings/baseURL")).cloned().or_else(|| {
        provider
            .settings
            .get("baseURL")
            .filter(|base| base.as_str().is_some_and(|base| !base.is_empty() && Some(base) != catalog_base))
            .cloned()
    });
    let mut settings = provider.settings.as_object().cloned().unwrap_or_default();
    settings.remove("baseURL");
    if let Some(configured) = configured.and_then(|entry| entry.get("settings")).and_then(Value::as_object) {
        for (name, value) in configured {
            if !matches!(name.as_str(), "apiKey" | "authToken" | "accessToken") {
                settings.insert(name.clone(), value.clone());
            }
        }
    }
    let metadata = credential.and_then(|credential| credential.get("metadata"));
    let names: &[(&str, &[&str])] = match provider.id.as_str() {
        "azure" => &[("resourceName", &["AZURE_RESOURCE_NAME", "AZURE_COGNITIVE_SERVICES_RESOURCE_NAME"])],
        "cloudflare-workers-ai" => &[("accountId", &["CLOUDFLARE_ACCOUNT_ID"])],
        "cloudflare-ai-gateway" => {
            &[("accountId", &["CLOUDFLARE_ACCOUNT_ID"]), ("gatewayId", &["CLOUDFLARE_GATEWAY_ID"])]
        }
        _ => &[],
    };
    for (name, variables) in names {
        // The Cloudflare plugins leave an explicit provider URL (and its account settings) alone.
        if explicit.is_some() && provider.id != "azure" {
            continue;
        }
        let saved = metadata
            .and_then(|metadata| metadata.get(*name))
            .and_then(Value::as_str)
            .filter(|value| if provider.id == "azure" { !value.trim().is_empty() } else { !value.is_empty() });
        let current = settings
            .get(*name)
            .and_then(Value::as_str)
            .filter(|value| provider.id != "azure" || !value.trim().is_empty());
        if let Some(value) = saved
            .map(str::to_owned)
            .or_else(|| current.map(str::to_owned))
            .or_else(|| variables.iter().find_map(|name| env(name)))
        {
            settings.insert((*name).into(), json!(value));
        }
    }
    if provider.id == "snowflake-cortex" {
        // Unlike Azure/Cloudflare, the Snowflake account environment override precedes saved metadata.
        let account = env("SNOWFLAKE_ACCOUNT")
            .or_else(|| {
                metadata.and_then(|metadata| metadata.get("account")).and_then(Value::as_str).map(str::to_owned)
            })
            .or_else(|| settings.get("account").and_then(Value::as_str).map(str::to_owned));
        if let Some(account) = account {
            settings.insert("account".into(), json!(normalize_snowflake_account(&account)));
        }
    }
    provider.settings = Value::Object(settings);
    if let Some(base) = explicit.as_ref().and_then(Value::as_str) {
        provider.settings["baseURL"] =
            json!(if matches!(provider.id.as_str(), "cloudflare-workers-ai" | "cloudflare-ai-gateway") {
                base.to_owned()
            } else {
                expand_endpoint(base, &provider.id, &provider.settings)
            });
        provider.base_url = provider.settings["baseURL"].as_str().unwrap().trim_end_matches('/').into();
    }
    let provider_settings = provider.settings.clone();
    for model in &mut provider.models {
        let configured_model =
            configured.and_then(|entry| entry.get("models")).and_then(|models| models.get(&model.id));
        if let Some(package) = configured_model
            .and_then(|entry| entry.get("package"))
            .or_else(|| configured.and_then(|entry| entry.get("package")))
            .and_then(Value::as_str)
        {
            model.package = package.into();
        }
        let explicit_model = configured_model
            .and_then(|model| model.pointer("/settings/baseURL"))
            .cloned()
            .or_else(|| model.settings.as_ref().and_then(|settings| settings.get("baseURL")).cloned());
        let mut settings = provider_settings.clone();
        if let Some(model_settings) = model.settings.as_ref().and_then(Value::as_object) {
            settings.as_object_mut().unwrap().extend(model_settings.clone());
        }
        let package = model.package.as_str();
        let builds_url = package.starts_with("@opencode/ai/providers/azure/")
            || package == "@opencode/ai/providers/cloudflare-workers-ai"
            || package == "@opencode/ai/providers/cloudflare-ai-gateway";
        let base = explicit_model
            .as_ref()
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| explicit.as_ref().and_then(Value::as_str).map(str::to_owned))
            .or_else(|| {
                if builds_url {
                    return None;
                }
                catalog
                    .and_then(|entry| entry.models.iter().find(|entry| entry.id == model.id))
                    .and_then(|model| model.base_url.clone())
            });
        if let Some(base) = base {
            settings["baseURL"] = json!(if (explicit.is_some() || explicit_model.is_some())
                && matches!(provider.id.as_str(), "cloudflare-workers-ai" | "cloudflare-ai-gateway")
            {
                base
            } else {
                expand_endpoint(&base, &provider.id, &settings)
            });
        } else if provider.id == "cloudflare-workers-ai"
            && let Some(account) = settings.get("accountId").and_then(Value::as_str).filter(|value| !value.is_empty())
        {
            settings["baseURL"] = json!(format!(
                "https://api.cloudflare.com/client/v4/accounts/{}/ai/v1",
                opencode_api_types::js::encode_component(account)
            ));
        }
        // Native Azure and Gateway packages must see no catalog baseURL, so they can select their own protocol URL.
        model.settings = Some(settings);
    }
    if explicit.is_none() {
        if provider.id == "cloudflare-ai-gateway"
            && let Some(account) =
                provider.settings.get("accountId").and_then(Value::as_str).filter(|value| !value.is_empty())
        {
            provider.base_url = format!(
                "https://api.cloudflare.com/client/v4/accounts/{}/ai/v1",
                opencode_api_types::js::encode_component(account)
            );
        }
        if let Some(base) = provider.models.first().and_then(|model| {
            model.settings.as_ref().and_then(|settings| settings.get("baseURL")).and_then(Value::as_str)
        }) {
            provider.base_url = base.trim_end_matches('/').into();
        } else if provider.id == "azure"
            && let Some(model) = provider.models.first()
        {
            let settings = provider.merged_settings(model);
            let base = if matches!(
                opencode_core::provider::kind_for(provider, model),
                opencode_core::provider::Kind::AzureAnthropic
            ) {
                opencode_core::transport::azure_messages_endpoint(provider, &settings)
            } else {
                opencode_core::transport::azure_endpoint(provider, model, &settings)
            };
            if let Some(base) = base {
                provider.base_url = base;
            }
        }
        if provider.id == "snowflake-cortex"
            && let Some(account) =
                provider.settings.get("account").and_then(Value::as_str).filter(|value| !value.is_empty())
        {
            provider.base_url = format!("https://{account}.snowflakecomputing.com/api/v2/cortex/v1");
            provider.settings["baseURL"] = json!(provider.base_url);
        }
    }
}

fn expand_endpoint(base: &str, id: &str, settings: &Value) -> String {
    let replacements: &[(&str, &str)] = match id {
        "azure" => {
            &[("${AZURE_RESOURCE_NAME}", "resourceName"), ("${AZURE_COGNITIVE_SERVICES_RESOURCE_NAME}", "resourceName")]
        }
        "cloudflare-workers-ai" | "cloudflare-ai-gateway" => {
            &[("${CLOUDFLARE_ACCOUNT_ID}", "accountId"), ("${CLOUDFLARE_GATEWAY_ID}", "gatewayId")]
        }
        "snowflake-cortex" => &[("${SNOWFLAKE_ACCOUNT}", "account")],
        _ => &[],
    };
    replacements.iter().fold(base.to_owned(), |base, (placeholder, name)| {
        match settings.get(*name).and_then(Value::as_str).filter(|value| !value.is_empty()) {
            Some(value) => base.replace(placeholder, value),
            None => base,
        }
    })
}

fn normalize_snowflake_account(value: &str) -> String {
    let value = value.trim();
    let value = if value.get(..8).is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://")) {
        &value[8..]
    } else if value.get(..7).is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://")) {
        &value[7..]
    } else {
        value
    };
    let value = value.trim_end_matches('/');
    let suffix = ".snowflakecomputing.com";
    if value.to_ascii_lowercase().ends_with(suffix) { value[..value.len() - suffix.len()].into() } else { value.into() }
}

pub(crate) fn key_answer(method: &Value, answer: &Value) -> Result<(), &'static str> {
    let Some(answer) = answer.as_object() else { return Err("answer must be an object") };
    let Some(form) = method.get("form").and_then(Value::as_array) else {
        return if answer.is_empty() { Ok(()) } else { Err("Key method does not accept a form answer") };
    };
    if answer.keys().any(|key| !form.iter().any(|f| f["key"] == key.as_str())) {
        return Err("Unknown form answer");
    }
    for field in form {
        let name = field["key"].as_str().unwrap_or_default();
        let value = answer.get(name);
        if field["required"] == true && value.is_none_or(|v| v.as_str().is_none_or(|s| s.is_empty())) {
            return Err("Required form answer is missing");
        }
        if value.is_some_and(|v| !v.is_string()) {
            return Err("Form answer must be a string");
        }
    }
    Ok(())
}
