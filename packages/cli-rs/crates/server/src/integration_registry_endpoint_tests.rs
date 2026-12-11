//! Endpoint regressions use public baseline APIs, so the same file can run before the production patches.
//! Source expectations: packages/core/src/models-dev.ts:200-217, 262-273, 696-699;
//! plugin/provider/{azure,cloudflare-workers-ai,cloudflare-ai-gateway,snowflake-cortex}.ts;
//! packages/ai/src/providers/{azure,cloudflare-ai-gateway,cloudflare-shared}.ts.
use super::integration_registry;
use opencode_core::{Config, provider, transport};
use serde_json::{Value, json};

fn model(id: &str, package: &str, base: &str) -> Value {
    json!({"id":id,"name":id,"type":"chat","modalities":{"input":["text"],"output":["text"]},
        "limit":{"context":200000,"output":8192},
        "api":{"fixture":{"base_url":base,"sdk":{"opencodeai":package}}}})
}

fn catalog() -> Value {
    json!({
        "azure":{"name":"Azure","env":["AZURE_API_KEY"],"models":{
            "chat":model("chat", "@opencode/ai/providers/azure/chat", "https://${AZURE_RESOURCE_NAME}.openai.azure.com/openai/v1"),
            "messages":model("messages", "@opencode/ai/providers/anthropic-compatible", "https://${AZURE_RESOURCE_NAME}.services.ai.azure.com/anthropic/v1")}},
        "cloudflare-workers-ai":{"name":"Cloudflare Workers AI","env":["CLOUDFLARE_API_KEY"],"models":{
            "chat":model("chat", "@opencode/ai/providers/cloudflare-workers-ai", "https://api.cloudflare.com/client/v4/accounts/${CLOUDFLARE_ACCOUNT_ID}/ai/v1")}},
        "cloudflare-ai-gateway":{"name":"Cloudflare AI Gateway","env":["CLOUDFLARE_API_TOKEN"],"models":{
            "openai/gpt":model("openai/gpt", "@opencode/ai/providers/cloudflare-ai-gateway", "https://gateway.ai.cloudflare.com/v1/${CLOUDFLARE_ACCOUNT_ID}/${CLOUDFLARE_GATEWAY_ID}/openai"),
            "anthropic/claude-4.5":model("anthropic/claude-4.5", "@opencode/ai/providers/cloudflare-ai-gateway", "https://gateway.ai.cloudflare.com/v1/${CLOUDFLARE_ACCOUNT_ID}/${CLOUDFLARE_GATEWAY_ID}/anthropic/v1")}},
        "snowflake-cortex":{"name":"Snowflake Cortex","env":["SNOWFLAKE_CORTEX_PAT"],"models":{
            "chat":model("chat", "@opencode/ai/providers/openai-compatible", "https://${SNOWFLAKE_ACCOUNT}.snowflakecomputing.com/api/v2/cortex/v1")}}
    })
}

fn credentials() -> Vec<Value> {
    [
        ("azure", json!({"resourceName":"saved-resource"})),
        ("cloudflare-workers-ai", json!({"accountId":"saved-account"})),
        ("cloudflare-ai-gateway", json!({"accountId":"saved-account","gatewayId":"saved-gateway"})),
        ("snowflake-cortex", json!({"account":" https://saved-org-account.snowflakecomputing.com/// "})),
    ]
    .into_iter()
    .map(|(id, metadata)| {
        json!({"id":id,"integrationID":id,"active":true,"value":{
            "type":"key","key":"fixture-key","metadata":metadata}})
    })
    .collect()
}

fn applied(raw: &Value, credentials: &[Value]) -> Config {
    let registry = integration_registry::Registry::new(&catalog(), raw, |_| None);
    let mut config = Config::from_value(raw);
    integration_registry::apply(&mut config, &registry, credentials);
    config
}

#[test]
fn registry_endpoints_stored_metadata_reaches_protocol_endpoints() {
    let config = applied(&json!({}), &credentials());
    let azure = config.provider("azure").unwrap();
    let chat = azure.model("chat").unwrap();
    assert_eq!(
        transport::with_path(
            &transport::azure_endpoint(azure, chat, &azure.merged_settings(chat)).unwrap(),
            "/chat/completions"
        ),
        "https://saved-resource.openai.azure.com/openai/v1/chat/completions?api-version=v1"
    );
    let messages = azure.model("messages").unwrap();
    assert_eq!(provider::kind_for(azure, messages), provider::Kind::AzureAnthropic);
    assert_eq!(
        transport::with_path(
            &transport::azure_messages_endpoint(azure, &azure.merged_settings(messages)).unwrap(),
            "/messages"
        ),
        "https://saved-resource.services.ai.azure.com/anthropic/v1/messages"
    );
    let workers = config.provider("cloudflare-workers-ai").unwrap();
    assert_eq!(
        workers.merged_settings(workers.model("chat").unwrap())["baseURL"],
        "https://api.cloudflare.com/client/v4/accounts/saved-account/ai/v1"
    );
    let gateway = config.provider("cloudflare-ai-gateway").unwrap();
    let responses = gateway.model("openai/gpt").unwrap();
    assert_eq!(provider::kind_for(gateway, responses), provider::Kind::Responses);
    let settings = gateway.merged_settings(responses);
    assert!(settings.get("baseURL").is_none(), "native gateway chooses its passthrough URL from IDs");
    assert_eq!(settings["accountId"], "saved-account");
    assert_eq!(settings["gatewayId"], "saved-gateway");
    assert_eq!(provider::kind_for(gateway, gateway.model("anthropic/claude-4.5").unwrap()), provider::Kind::Anthropic);
    let snowflake = config.provider("snowflake-cortex").unwrap();
    assert_eq!(
        snowflake.merged_settings(snowflake.model("chat").unwrap())["baseURL"],
        "https://saved-org-account.snowflakecomputing.com/api/v2/cortex/v1"
    );
}

#[test]
fn registry_endpoints_accept_resource_only_config_and_preserve_package_overrides() {
    let config = applied(
        &json!({"providers":{
            "azure":{"settings":{"resourceName":"configured-resource"}},
            "cloudflare-workers-ai":{"settings":{"accountId":"configured-account"}},
            "cloudflare-ai-gateway":{"settings":{"accountId":"configured-account","gatewayId":"configured-gateway"}},
            "snowflake-cortex":{"settings":{"account":"configured-org-account"}}
        }}),
        &credentials(),
    );
    let azure = config.provider("azure").unwrap();
    assert_eq!(azure.settings["resourceName"], "saved-resource", "saved Azure resource precedes configuration");
    let workers = config.provider("cloudflare-workers-ai").unwrap();
    assert_eq!(workers.settings["accountId"], "saved-account");
    let raw = json!({"providers":{"cloudflare-workers-ai":{
        "package":"@opencode/ai/providers/openai-compatible", "settings":{"baseURL":"https://custom.invalid/v1"}
    }}});
    let config = applied(&raw, &credentials());
    let workers = config.provider("cloudflare-workers-ai").unwrap();
    assert_eq!(workers.models[0].package, "@opencode/ai/providers/openai-compatible");
    assert_eq!(workers.merged_settings(&workers.models[0])["baseURL"], "https://custom.invalid/v1");
}

#[derive(Clone, Debug)]
struct Seen {
    path: String,
    headers: axum::http::HeaderMap,
    body: Value,
}

fn local_client() -> reqwest::Client {
    // Install the production TLS provider, then bypass the parent's deliberately invalid network proxies.
    let _ = opencode_core::provider::client();
    opencode_api::transport::client_builder().no_proxy().build().unwrap()
}

#[tokio::test]
async fn registry_endpoints_explicit_model_urls_reach_actual_http_requests() {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Seen>::new()));
    let record = seen.clone();
    let router = axum::Router::new().fallback(
        move |uri: axum::http::Uri, headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
            let record = record.clone();
            async move {
                record.lock().unwrap().push(Seen { path: uri.to_string(), headers, body });
                axum::response::Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(axum::body::Body::from("data: [DONE]\n\n"))
                    .unwrap()
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let cases = [
        ("azure", "chat", "@opencode/ai/providers/azure/chat", "/azure-chat/chat/completions", "api-key"),
        ("azure", "messages", "@opencode/ai/providers/azure/messages", "/azure-messages/messages", "x-api-key"),
        (
            "cloudflare-workers-ai",
            "chat",
            "@opencode/ai/providers/cloudflare-workers-ai",
            "/workers/chat/completions",
            "authorization",
        ),
        (
            "cloudflare-ai-gateway",
            "openai/gpt",
            "@opencode/ai/providers/cloudflare-ai-gateway",
            "/gateway-openai/responses",
            "authorization",
        ),
        (
            "cloudflare-ai-gateway",
            "anthropic/claude-4.5",
            "@opencode/ai/providers/cloudflare-ai-gateway",
            "/gateway-anthropic/messages",
            "authorization",
        ),
        (
            "snowflake-cortex",
            "chat",
            "@opencode/ai/providers/openai-compatible",
            "/snowflake/chat/completions",
            "authorization",
        ),
    ];
    for (id, model_id, package, path, auth) in cases {
        let model_base = path
            .strip_suffix("/chat/completions")
            .or_else(|| path.strip_suffix("/responses"))
            .or_else(|| path.strip_suffix("/messages"))
            .unwrap();
        for override_model in [false, true] {
            let raw = json!({"providers":{id:{"package":package,"settings":{"baseURL":format!("{base}{model_base}")},
            "models":{model_id:{"package":package,"settings": if override_model { json!({"baseURL":format!("{base}{model_base}/model")}) } else { json!({}) }}}}}});
            let config = applied(&raw, &credentials());
            let provider = config.provider(id).unwrap();
            let model = provider.model(model_id).unwrap();
            let (_tx, mut cancel) = tokio::sync::watch::channel(false);
            let result = opencode_core::provider::stream(
                &local_client(),
                provider,
                model,
                &[json!({"role":"user","content":"hello"})],
                None,
                &mut cancel,
                |_| {},
            )
            .await;
            assert!(result.is_ok(), "{id}/{model_id}: {result:?}");
            let request = seen.lock().unwrap().last().unwrap().clone();
            let expected =
                if override_model { path.replacen(model_base, &format!("{model_base}/model"), 1) } else { path.into() };
            assert_eq!(request.path, expected, "{id}/{model_id}: explicit URL path/query follows the pinned package");
            assert_eq!(
                request.headers.get(auth).unwrap(),
                if auth == "authorization" { "Bearer fixture-key" } else { "fixture-key" }
            );
            assert_eq!(request.body["model"], model_id, "a custom gateway URL retains its provider-prefixed model ID");
            if id == "cloudflare-ai-gateway" {
                assert_eq!(
                    request.headers["cf-aig-gateway-id"], "default",
                    "explicit provider URL bypasses saved gateway metadata"
                );
            }
        }
    }
    task.abort();
}

#[tokio::test]
async fn registry_endpoints_key_form_persistence_reaches_outbound_http() {
    use super::{Json, Path, State, StatusCode, fixtures, integration_connect_key};
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Seen>::new()));
    let record = seen.clone();
    let router = axum::Router::new().fallback(
        move |uri: axum::http::Uri, headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
            let record = record.clone();
            async move {
                record.lock().unwrap().push(Seen { path: uri.to_string(), headers, body });
                axum::response::Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(axum::body::Body::from("data: [DONE]\n\n"))
                    .unwrap()
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    for (id, model_id, package, path, answer, expected) in [
        (
            "azure",
            "chat",
            "@opencode/ai/providers/azure/chat",
            "/azure/${AZURE_RESOURCE_NAME}",
            json!({"resourceName":"form-resource"}),
            "/azure/form-resource/chat/completions",
        ),
        (
            "cloudflare-workers-ai",
            "chat",
            "@opencode/ai/providers/cloudflare-workers-ai",
            "/workers",
            json!({"accountId":"form-account"}),
            "/workers/chat/completions",
        ),
        (
            "cloudflare-ai-gateway",
            "openai/gpt",
            "@opencode/ai/providers/cloudflare-ai-gateway",
            "/gateway",
            json!({"accountId":"form-account","gatewayId":"form-gateway"}),
            "/gateway/responses",
        ),
        (
            "snowflake-cortex",
            "chat",
            "@opencode/ai/providers/openai-compatible",
            "/snowflake/${SNOWFLAKE_ACCOUNT}",
            json!({"account":" https://form-org-account.snowflakecomputing.com/// "}),
            "/snowflake/form-org-account/chat/completions",
        ),
    ] {
        let directory = std::env::temp_dir().join(opencode_core::session::id("registry-endpoint-key"));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("catalog.json"), catalog().to_string()).unwrap();
        // The fixture supplies typed transport config independently of the registry's unconfigured key form.
        // This lets the real key handler accept setup answers while every outbound request stays on loopback.
        let config = Config::from_value(&json!({"providers":{id:{"package":package,
            "settings":{"baseURL":format!("{base}{path}")},"models":{model_id:{"package":package}}}}}));
        let app = fixtures::test_app_with(&directory, config.clone());
        let response = integration_connect_key(
            State(app.clone()),
            Path(id.into()),
            Some(Json(json!({
                "key":"fixture-key","label":"Endpoint fixture","answer":answer
            }))),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT, "{id}: real key form handler");
        drop(app);
        let restarted = fixtures::test_app_with(&directory, config);
        assert_eq!(restarted.credentials.lock().unwrap()[0]["value"]["metadata"], answer);
        let config = restarted.config();
        let provider = config.provider(id).unwrap();
        let model = provider.model(model_id).unwrap();
        let (_tx, mut cancel) = tokio::sync::watch::channel(false);
        let result = opencode_core::provider::stream(
            &local_client(),
            provider,
            model,
            &[json!({"role":"user","content":"hello"})],
            None,
            &mut cancel,
            |_| {},
        )
        .await;
        assert!(result.is_ok(), "{id}: persisted key reached real sender: {result:?}");
        let request = seen.lock().unwrap().last().unwrap().clone();
        assert_eq!(request.path, expected, "{id}: setup metadata must reach the outgoing request URL");
        assert_eq!(request.body["model"], model_id);
        let auth = if id == "azure" { "api-key" } else { "authorization" };
        assert_eq!(request.headers[auth], if id == "azure" { "fixture-key" } else { "Bearer fixture-key" });
        drop(restarted);
        std::fs::remove_dir_all(directory).unwrap();
    }
    task.abort();
}

#[test]
fn registry_endpoints_env_fallback() {
    if std::env::var("REGISTRY_ENDPOINT_ENV_FIXTURE").as_deref() != Ok("1") {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "integration_registry_endpoint_tests::registry_endpoints_env_fallback",
                "--nocapture",
                "--color",
                "never",
            ])
            .env_clear();
        for name in [
            "PATH",
            "HOME",
            "USERPROFILE",
            "TMPDIR",
            "TMP",
            "TEMP",
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "XDG_STATE_HOME",
            "XDG_CACHE_HOME",
            "SystemRoot",
            "WINDIR",
            "LD_LIBRARY_PATH",
            "DYLD_LIBRARY_PATH",
            "DYLD_FALLBACK_LIBRARY_PATH",
        ] {
            if let Some(value) = std::env::var_os(name) {
                child.env(name, value);
            }
        }
        let output = child
            .envs([
                ("REGISTRY_ENDPOINT_ENV_FIXTURE", "1"),
                ("AZURE_API_KEY", "fixture-key"),
                ("AZURE_COGNITIVE_SERVICES_RESOURCE_NAME", "env-resource"),
                ("CLOUDFLARE_API_KEY", "fixture-key"),
                ("CLOUDFLARE_API_TOKEN", "fixture-key"),
                ("CLOUDFLARE_ACCOUNT_ID", "env-account"),
                ("CLOUDFLARE_GATEWAY_ID", "env-gateway"),
                ("SNOWFLAKE_CORTEX_PAT", "fixture-key"),
                ("SNOWFLAKE_ACCOUNT", "https://env-org-account.snowflakecomputing.com///"),
            ])
            .output()
            .expect("spawn isolated endpoint environment test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "isolated endpoint environment test failed: {}\n{stdout}\n{stderr}",
            output.status
        );
        assert!(
            stdout.contains("1 passed"),
            "isolated endpoint environment test did not execute its exact case:\n{stdout}\n{stderr}"
        );
        return;
    }
    let config = applied(&json!({}), &[]);
    let azure = config.provider("azure").unwrap();
    let chat = azure.model("chat").unwrap();
    assert_eq!(
        transport::azure_endpoint(azure, chat, &azure.merged_settings(chat)).unwrap(),
        "https://env-resource.openai.azure.com/openai/v1?api-version=v1"
    );
    let workers = config.provider("cloudflare-workers-ai").unwrap();
    assert_eq!(
        workers.merged_settings(&workers.models[0])["baseURL"],
        "https://api.cloudflare.com/client/v4/accounts/env-account/ai/v1"
    );
    let gateway = config.provider("cloudflare-ai-gateway").unwrap();
    assert_eq!(gateway.settings["accountId"], "env-account");
    assert_eq!(gateway.settings["gatewayId"], "env-gateway");
    let snowflake = config.provider("snowflake-cortex").unwrap();
    assert_eq!(snowflake.base_url, "https://env-org-account.snowflakecomputing.com/api/v2/cortex/v1");
    let stored = applied(&json!({}), &credentials());
    assert_eq!(
        stored.provider("snowflake-cortex").unwrap().base_url,
        "https://env-org-account.snowflakecomputing.com/api/v2/cortex/v1",
        "Snowflake env account overrides stored metadata"
    );
    assert_eq!(stored.provider("azure").unwrap().settings["resourceName"], "saved-resource");
}
