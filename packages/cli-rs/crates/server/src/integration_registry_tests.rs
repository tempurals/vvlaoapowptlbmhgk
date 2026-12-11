use super::*;

fn directory() -> std::path::PathBuf {
    let path = std::env::temp_dir().join(opencode_core::session::id("integration-registry"));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[tokio::test]
async fn builtin_registry_exists_without_any_model_provider() {
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    let entries = integration_entries(&app).await;
    for id in ["exa", "firecrawl", "parallel", "tavily", "tinyfish"] {
        let entry = entries.iter().find(|entry| entry["id"] == id).expect("builtin key/env integration");
        assert_eq!(entry["methods"][0]["type"], "key");
        assert_eq!(entry["methods"][1]["type"], "env");
    }
    assert!(
        entries
            .iter()
            .flat_map(|entry| entry["methods"].as_array().unwrap())
            .all(|method| { matches!(method["type"].as_str(), Some("key" | "env")) }),
        "this slice must not invent builtin OAuth/external implementations"
    );
}

#[tokio::test]
async fn builtin_key_storage_does_not_require_an_active_provider() {
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert!(app.config().providers.is_empty());
    let result = integration_connect_key(
        State(app.clone()),
        Path("exa".into()),
        Some(Json(json!({
            "key": "synthetic-key", "label": "Search"
        }))),
    )
    .await;
    assert_eq!(result.status(), StatusCode::NO_CONTENT);
    let entries = integration_entries(&app).await;
    let exa = entries.iter().find(|entry| entry["id"] == "exa").unwrap();
    assert_eq!(exa["connections"][0]["label"], "Search");
    let restarted = fixtures::test_app_with(&directory, opencode_core::Config::default());
    assert_eq!(restarted.credentials.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_and_config_env_survive_unavailable_models() {
    let directory = directory();
    std::fs::write(
        directory.join("catalog.json"),
        json!({
            "catalog-only": {"name": "Catalog only", "env": ["REGISTRY_FIRST"], "models": {}}
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(directory.join("opencode.json"), json!({"providers": {
        "custom": {"name": "Custom", "env": ["REGISTRY_SECOND", "REGISTRY_FIRST", "REGISTRY_EMPTY", "REGISTRY_MISSING"]}
    }}).to_string()).unwrap();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    let entries = integration_entries(&app).await;
    let catalog = entries.iter().find(|entry| entry["id"] == "catalog-only").expect("unavailable catalog integration");
    assert_eq!(catalog["methods"], json!([{"type":"key"},{"type":"env","names":["REGISTRY_FIRST"]}]));
    let configured =
        entries.iter().find(|entry| entry["id"] == "custom").expect("configured integration without model");
    assert_eq!(configured["methods"][0], json!({"type":"key","label":"Manually enter API Key"}));
    assert_eq!(
        configured["connections"],
        json!([{"type":"env","name":"REGISTRY_SECOND"},{"type":"env","name":"REGISTRY_FIRST"}])
    );
}

#[tokio::test]
async fn activating_one_integration_preserves_the_other_selection() {
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    *app.credentials.lock().unwrap() = vec![
        json!({"id":"first","integrationID":"one","label":"One","active":true,"value":{"type":"key","key":"one"}}),
        json!({"id":"second","integrationID":"two","label":"Two","active":true,"value":{"type":"key","key":"two"}}),
    ];
    assert_eq!(credential_activate(State(app.clone()), Path("first".into())).await.status(), StatusCode::NO_CONTENT);
    assert_eq!(app.credentials.lock().unwrap()[1]["active"], true);
}

#[test]
fn production_typescript_key_env_oracles_match_registry_and_connections() {
    let oracle: Value = serde_json::from_str(include_str!("integration_registry_oracle.json")).unwrap();
    for case in oracle["cases"].as_array().unwrap() {
        let env = |name: &str| {
            if case["name"] == "search-env" {
                match name {
                    "EXA_API_KEY" => return Some("search:exa".to_owned()),
                    "FIRECRAWL_API_KEY" => return Some("search:firecrawl".to_owned()),
                    "PARALLEL_API_KEY" => return Some("search:parallel".to_owned()),
                    "TAVILY_API_KEY" => return Some("search:tavily".to_owned()),
                    "TINYFISH_API_KEY" => return Some("search:tinyfish".to_owned()),
                    _ => {}
                }
            }
            integration_registry::env(name)
        };
        let registry = integration_registry::Registry::new(&case["catalog"], &case["config"], env);
        if case["validConfig"] == false {
            assert!(registry.get("custom").is_none(), "null env lists/names must not become registrations");
            continue;
        }
        let actual = registry.entries(&[], env);
        for expected in case["registry"].as_array().unwrap() {
            let methods: Vec<_> = expected["methods"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|method| matches!(method["type"].as_str(), Some("key" | "env")))
                .cloned()
                .collect();
            if methods.is_empty() {
                continue;
            }
            let actual = actual.iter().find(|entry| entry["id"] == expected["id"]).expect("TS key/env identity");
            assert_eq!(actual["name"], expected["name"], "{}", case["name"]);
            assert_eq!(actual["methods"], json!(methods), "{} / {}", case["name"], expected["id"]);
            assert_eq!(actual["connections"], expected["connections"], "{} / {}", case["name"], expected["id"]);
        }
        if case["name"] == "search-env" {
            let connections = case["searchConnections"].as_array().unwrap();
            assert_eq!(connections.len(), 5);
            for expected in connections {
                let id = expected["id"].as_str().unwrap();
                let resolved = json!({"type":"key","key":expected["resolved"]});
                assert_eq!(integration_registry::resolve(&expected["connection"], &[], env), Some(resolved.clone()));
                assert_eq!(registry.key(id, &[], env), Some(resolved.clone()));
                let stored = json!({"type":"key","key":"stored-search-key"});
                let saved = vec![
                    json!({"id":"stored-search","integrationID":id,"label":"Stored","active":true,"value":stored}),
                ];
                assert_eq!(registry.key(id, &saved, env), Some(stored));
                assert_eq!(integration_registry::resolve(&expected["connection"], &saved, env), Some(resolved));
            }
        }
    }
    let case = &oracle["connections"];
    let entry = json!({"id":"priority","methods":[{"type":"key"},{"type":"env","names":["REGISTRY_FIRST","REGISTRY_SECOND","REGISTRY_EMPTY","REGISTRY_MISSING",""]}]});
    assert_eq!(
        json!(integration_registry::connections(&entry, &[], integration_registry::env)),
        case["envOnly"]["connections"]
    );
    let older = &case["activated"]["active"];
    let newer = &case["latest"]["active"];
    let saved = vec![
        json!({"id":older["id"],"integrationID":"priority","label":"Older","active":true,"value":{"type":"key","key":"older"}}),
        json!({"id":newer["id"],"integrationID":"priority","label":"Newer","active":false,"value":{"type":"key","key":"newer"}}),
    ];
    assert_eq!(
        json!(integration_registry::connections(&entry, &saved, integration_registry::env)),
        case["activated"]["connections"]
    );
    let selected = integration_registry::resolve(
        &json!({"type":"env","name":"REGISTRY_SECOND"}),
        &saved,
        integration_registry::env,
    )
    .unwrap();
    assert!(selected["key"] == "synthetic-second", "explicit env must resolve its own key");
    for name in ["REGISTRY_EMPTY", "REGISTRY_MISSING", ""] {
        assert!(
            integration_registry::resolve(&json!({"type":"env","name":name}), &saved, integration_registry::env)
                .is_none()
        );
    }
}

#[tokio::test]
async fn key_forms_labels_metadata_and_restart_use_the_registry() {
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    for input in [json!({"key":"synthetic"}), json!({"key":"synthetic","answer":{"resourceName":null}})] {
        assert_eq!(
            integration_connect_key(State(app.clone()), Path("azure".into()), Some(Json(input))).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    for _ in 0..2 {
        assert_eq!(
            integration_connect_key(
                State(app.clone()),
                Path("azure".into()),
                Some(Json(json!({
                    "key":"synthetic","answer":{"resourceName":"fixture-resource"}
                })))
            )
            .await
            .status(),
            StatusCode::NO_CONTENT
        );
    }
    {
        let saved = app.credentials.lock().unwrap();
        assert_eq!(saved[0]["label"], "azure");
        assert_eq!(saved[1]["label"], "azure 2");
        assert_eq!(saved[1]["value"]["metadata"], json!({"resourceName":"fixture-resource"}));
    }
    assert_eq!(
        integration_connect_key(
            State(app.clone()),
            Path("exa".into()),
            Some(Json(json!({"key":"synthetic","answer":{"extra":"bad"}})))
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        integration_connect_key(State(app.clone()), Path("databricks".into()), Some(Json(json!({"key":"synthetic"}))))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        integration_connect_key(
            State(app.clone()),
            Path("not-registered".into()),
            Some(Json(json!({"key":"synthetic"})))
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
}

#[test]
fn selected_stored_keys_override_environment_and_configured_model_secrets() {
    let catalog = json!({"custom":{"name":"Custom","env":["REGISTRY_FIRST"],"models":{}}});
    let config = json!({"providers":{"custom":{"settings":{"baseURL":"https://fixture.invalid","apiKey":"configured"},"models":{"chat":{"settings":{"apiKey":"model"}}}}}});
    let registry = integration_registry::Registry::new(&catalog, &config, integration_registry::env);
    let mut parsed = opencode_core::Config::from_value(&config);
    let saved = vec![
        json!({"id":"stored","integrationID":"custom","label":"Stored","active":true,"value":{"type":"key","key":"stored"}}),
    ];
    integration_registry::apply(&mut parsed, &registry, &saved);
    let provider = parsed.provider("custom").unwrap();
    assert!(provider.api_key.as_deref() == Some("stored"));
    assert!(provider.merged_settings(&provider.models[0])["apiKey"] == "stored");
    let mut parsed = opencode_core::Config::from_value(&config);
    integration_registry::apply(&mut parsed, &registry, &[]);
    assert!(parsed.provider("custom").unwrap().api_key.as_deref() == Some("synthetic-first"));
}

#[test]
fn stored_key_enables_a_catalog_provider_without_config_or_environment() {
    let catalog = json!({"unavailable":{"name":"Unavailable","env":["REGISTRY_MISSING"],"models":{"chat":{
        "id":"chat","name":"Chat","api":{"chat-completions":{"base_url":"https://fixture.invalid","sdk":{"opencodeai":"@opencode/ai/providers/openai/chat"}}}
    }}}});
    let registry = integration_registry::Registry::new(&catalog, &json!({}), integration_registry::env);
    let saved = vec![
        json!({"id":"stored","integrationID":"unavailable","label":"Stored","active":true,"value":{"type":"key","key":"stored"}}),
    ];
    let mut config = opencode_core::Config::default();
    integration_registry::apply(&mut config, &registry, &saved);
    assert!(config.provider("unavailable").unwrap().api_key.as_deref() == Some("stored"));
}

#[test]
fn full23_typescript_capture_matches_all_supported_method_identities() {
    let oracle: Value = serde_json::from_str(include_str!("integration_registry_full23.json")).unwrap();
    assert_eq!(oracle["data"].as_array().unwrap().len(), 23);
    let registry =
        integration_registry::Registry::new(&json!({}), &json!({"providers":{"fixture":{"name":"Fixture"}}}), |_| None);
    let actual = registry.entries(&[], |_| None);
    let expected: Vec<_> = oracle["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| {
            let methods: Vec<_> = entry["methods"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| matches!(m["type"].as_str(), Some("key" | "env")))
                .cloned()
                .collect();
            (!methods.is_empty())
                .then(|| json!({"id":entry["id"],"name":entry["name"],"methods":methods,"connections":[]}))
        })
        .collect();
    assert_eq!(actual, expected, "compare every supported entry and method, not just the first list element");
    assert_eq!(actual.len(), 17);
    assert_eq!(actual.iter().map(|entry| entry["methods"].as_array().unwrap().len()).sum::<usize>(), 26);
}

#[tokio::test]
async fn persistence_failure_is_reported_without_changing_live_selection() {
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    std::fs::create_dir(&app.credentials_file).unwrap();
    let response =
        integration_connect_key(State(app.clone()), Path("exa".into()), Some(Json(json!({"key":"synthetic"})))).await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(app.credentials.lock().unwrap().is_empty());
}

#[tokio::test]
async fn wellknown_methods_forms_and_environment_connections_are_preserved() {
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    let methods = json!([
        {"type":"key","label":"Tenant key","form":[{"type":"string","key":"tenant","required":true}]},
        {"type":"env","names":["REGISTRY_SECOND"]},
        {"type":"oauth","id":"registered","label":"Existing OAuth"}
    ]);
    app.wellknown
        .lock()
        .unwrap()
        .push(json!({"id":"wellknown","name":"Wellknown","methods":methods,"metadata":{"source":"wellknown"}}));
    let entries = integration_entries(&app).await;
    let entry = entries.iter().find(|entry| entry["id"] == "wellknown").unwrap();
    assert_eq!(entry["methods"], methods);
    assert_eq!(entry["connections"], json!([{"type":"env","name":"REGISTRY_SECOND"}]));
    assert_eq!(entry["metadata"]["source"], "wellknown");
    let response = integration_connect_key(
        State(app.clone()),
        Path("wellknown".into()),
        Some(Json(json!({"key":"synthetic","answer":{"tenant":"fixture"}}))),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(app.credentials.lock().unwrap()[0]["value"]["metadata"], json!({"tenant":"fixture"}));
}

#[tokio::test]
async fn removing_selected_credential_promotes_the_newest_remaining_one() {
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    *app.credentials.lock().unwrap() = vec![
        json!({"id":"older","integrationID":"exa","label":"Older","active":true,"value":{"type":"key","key":"one"}}),
        json!({"id":"newer","integrationID":"exa","label":"Newer","active":false,"value":{"type":"key","key":"two"}}),
    ];
    assert_eq!(credential_remove(State(app.clone()), Path("older".into())).await, StatusCode::NO_CONTENT);
    assert_eq!(app.credentials.lock().unwrap()[0]["active"], true);
}

#[tokio::test]
async fn review_default_labels_match_production_typescript() {
    let oracle: Value = serde_json::from_str(include_str!("integration_registry_oracle.json")).unwrap();
    let expected = &oracle["cases"].as_array().unwrap().iter().find(|case| case["name"] == "catalog-absent").unwrap()["labelSequence"];
    assert_eq!(expected.as_array().unwrap().len(), 4);
    let directory = directory();
    let app = fixtures::test_app_with(&directory, opencode_core::Config::default());
    for _ in expected.as_array().unwrap() {
        assert_eq!(
            integration_connect_key(State(app.clone()), Path("exa".into()), Some(Json(json!({"key":"synthetic"}))))
                .await
                .status(),
            StatusCode::NO_CONTENT
        );
    }
    let actual: Vec<_> = app.credentials.lock().unwrap().iter().map(|entry| entry["label"].clone()).collect();
    assert_eq!(json!(actual), *expected);
}

#[test]
fn review_invalid_cached_catalog_retains_bundled_integrations_and_models() {
    let directory = directory();
    let expected: Value = serde_json::from_str(include_str!("../../core/assets/models.json")).unwrap();
    for invalid in ["{}", "[]", "null", "invalid json"] {
        std::fs::write(directory.join("catalog.json"), invalid).unwrap();
        let loaded = integration_registry::load_catalog(&directory);
        assert!(loaded == expected, "invalid cached catalog: {invalid}");
        let catalog = opencode_core::catalog::Catalog::from_value(&loaded);
        assert!(catalog.providers.len() > 100);
        assert!(catalog.providers.iter().any(|provider| provider.id == "opencode" && !provider.models.is_empty()));
    }
    let valid = json!({"custom":{"name":"Custom","env":["CUSTOM_KEY"],"models":{}}});
    std::fs::write(directory.join("catalog.json"), valid.to_string()).unwrap();
    assert_eq!(integration_registry::load_catalog(&directory), valid);
}
