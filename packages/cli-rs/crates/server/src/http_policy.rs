use axum::Router;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::IntoResponse;

fn allowed_origin(origin: &str, extra: &[String]) -> bool {
    origin.is_empty()
        || origin.starts_with("http://localhost:")
        || origin.starts_with("http://127.0.0.1:")
        || origin.starts_with("oc://renderer")
        || matches!(origin, "tauri://localhost" | "http://tauri.localhost" | "https://tauri.localhost")
        || origin.strip_prefix("https://").is_some_and(|host| {
            (host == "opencode.ai" || host.ends_with(".opencode.ai"))
                && host.split('.').all(|label| {
                    !label.is_empty()
                        && label.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
                })
        })
        || extra.iter().any(|allowed| allowed == origin)
}

fn allowed_request_origin(origin: &str, host: &str, extra: &[String]) -> bool {
    allowed_origin(origin, extra)
        || (!host.is_empty()
            && opencode_api_types::js::parse_url(origin).is_ok_and(|url| {
                let Some(origin_host) = url.host_str() else { return false };
                let authority = match url.port() {
                    Some(port) => format!("{origin_host}:{port}"),
                    None => origin_host.to_owned(),
                };
                authority == host
            }))
}

fn rejected(headers: &HeaderMap, path: &str, extra: &[String]) -> bool {
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    if !matches!(header("sec-fetch-site"), Some("cross-site" | "same-site"))
        || !(path == "/api" || path.starts_with("/api/"))
    {
        return false;
    }
    if path.strip_prefix("/api/experimental/artifacts/").is_some_and(|tail| {
        tail.split_once('/').is_some_and(|(id, rest)| !id.is_empty() && (rest == "view" || rest.starts_with("view/")))
    }) {
        return false;
    }
    header("sec-fetch-mode") == Some("navigate")
        || header("origin")
            .is_some_and(|origin| !allowed_request_origin(origin, header("host").unwrap_or_default(), extra))
}

pub fn apply(router: Router, extra: Vec<String>) -> Router {
    let extra = std::sync::Arc::new(extra);
    router.layer(axum::middleware::from_fn(move |request: axum::extract::Request, next: axum::middleware::Next| {
        let extra = extra.clone();
        async move {
            if rejected(request.headers(), request.uri().path(), &extra) {
                return (
                    StatusCode::FORBIDDEN,
                    axum::Json(serde_json::json!({ "_tag": "ForbiddenError", "message": "Cross-site requests to the API are not allowed" })),
                ).into_response();
            }
            let route = request.extensions().get::<axum::extract::MatchedPath>().map(|path| path.as_str()).unwrap_or_default();
            let terminal_token = matches!(route, "/api/pty/{pty}/connect-token" | "/api/experimental/persistent-pty/{pty}/connect-token");
            let mcp_token = route == "/api/experimental/client-mcp/token";
            let ticket_route = terminal_token || mcp_token || matches!(route, "/api/pty/{pty}/connect" | "/api/experimental/persistent-pty/{pty}/connect" | "/api/experimental/client-mcp" | "/api/experimental/browser/tunnel");
            let origin_allowed = request.headers().get("origin").is_none_or(|origin| {
                origin.to_str().is_ok_and(|origin| allowed_request_origin(origin, request.headers().get("host").and_then(|host| host.to_str().ok()).unwrap_or_default(), &extra))
            });
            if request.method() != Method::OPTIONS && ((ticket_route && !origin_allowed) || ((terminal_token || mcp_token) && request.headers().get("x-opencode-ticket").is_none_or(|value| value != "1"))) {
                let message = if mcp_token { "Invalid client MCP connect token request" } else if terminal_token { "Invalid PTY connect token request" } else { "Invalid connection origin" };
                return (StatusCode::FORBIDDEN, axum::Json(serde_json::json!({ "_tag": "ForbiddenError", "message": message }))).into_response();
            }
            let origin = request.headers().get("origin").filter(|value| value.to_str().is_ok_and(|origin| allowed_origin(origin, &extra))).cloned();
            let requested_headers = request.headers().get("access-control-request-headers").cloned();
            let preflight = request.method() == Method::OPTIONS && request.headers().contains_key("access-control-request-method");
            let mut response = if preflight { StatusCode::NO_CONTENT.into_response() } else { next.run(request).await };
            let headers = response.headers_mut();
            headers.append("vary", HeaderValue::from_static("Origin"));
            if let Some(origin) = origin {
                headers.insert("access-control-allow-origin", origin);
            }
            if preflight {
                headers.append("vary", HeaderValue::from_static("Access-Control-Request-Headers"));
                headers.insert("access-control-allow-methods", HeaderValue::from_static("GET, HEAD, PUT, PATCH, POST, DELETE"));
                headers.insert("access-control-max-age", HeaderValue::from_static("86400"));
                if let Some(requested) = requested_headers {
                    headers.insert("access-control-allow-headers", requested);
                }
            }
            response
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cors_and_request_site_match_the_server_policy() {
        let extra = vec!["https://custom.example".to_owned()];
        for origin in [
            "",
            "http://localhost:8000",
            "http://127.0.0.1:8000",
            "https://opencode.ai",
            "https://app.opencode.ai",
            "https://custom.example",
        ] {
            assert!(allowed_origin(origin, &extra), "{origin}");
        }
        for origin in [
            "null",
            "https://opencode.ai.evil",
            "https://opencode.ai:443",
            "https://UPPER.opencode.ai",
            "https://.opencode.ai",
            "https://untrusted.example",
        ] {
            assert!(!allowed_origin(origin, &extra), "{origin}");
        }
        assert!(allowed_request_origin("http://server.example:4096", "server.example:4096", &extra));
        assert!(!allowed_request_origin("http://server.example:4097", "server.example:4096", &extra));
        let mut headers = HeaderMap::new();
        headers.insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
        headers.insert("sec-fetch-mode", HeaderValue::from_static("navigate"));
        assert!(rejected(&headers, "/api/info", &extra));
        assert!(!rejected(&headers, "/auth/connect/code", &extra));
        assert!(!rejected(&headers, "/api/experimental/artifacts/id/view/index.html", &extra));
        assert!(rejected(&headers, "/api/experimental/artifacts/id/viewer", &extra));
        headers.insert("sec-fetch-mode", HeaderValue::from_static("cors"));
        headers.insert("origin", HeaderValue::from_static("https://untrusted.example"));
        assert!(rejected(&headers, "/api/info", &extra));
        headers.insert("origin", HeaderValue::from_static("https://custom.example"));
        assert!(!rejected(&headers, "/api/info", &extra));

        let router = super::apply(
            crate::startup_authorization(
                Router::new()
                    .route("/api/info", axum::routing::get(|| async { "ok" }))
                    .route("/api/pty/{pty}/connect-token", axum::routing::post(|| async { "ticket" })),
                Some("secret".into()),
            ),
            extra,
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let client = opencode_api::transport::http_client();
        let preflight = opencode_api::transport::fetch(
            client
                .request(Method::OPTIONS, format!("{base}/api/info"))
                .header("origin", "https://custom.example")
                .header("access-control-request-method", "POST")
                .header("access-control-request-headers", "authorization,x-opencode-ticket"),
        )
        .await
        .unwrap();
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(preflight.headers()["access-control-allow-origin"], "https://custom.example");
        assert_eq!(preflight.headers()["access-control-allow-headers"], "authorization,x-opencode-ticket");
        let ticket_preflight = opencode_api::transport::fetch(
            client
                .request(Method::OPTIONS, format!("{base}/api/pty/id/connect-token"))
                .header("origin", "https://custom.example")
                .header("access-control-request-method", "POST")
                .header("access-control-request-headers", "authorization,x-opencode-ticket"),
        )
        .await
        .unwrap();
        assert_eq!(ticket_preflight.status(), StatusCode::NO_CONTENT);
        let denied = opencode_api::transport::fetch(
            client
                .get(format!("{base}/api/info"))
                .basic_auth("opencode", Some("secret"))
                .header("sec-fetch-site", "cross-site")
                .header("sec-fetch-mode", "navigate"),
        )
        .await
        .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let accepted = opencode_api::transport::fetch(
            client
                .get(format!("{base}/api/info"))
                .basic_auth("opencode", Some("secret"))
                .header("origin", "https://custom.example"),
        )
        .await
        .unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
        assert_eq!(accepted.headers()["access-control-allow-origin"], "https://custom.example");
        let missing_header = opencode_api::transport::fetch(
            client.post(format!("{base}/api/pty/id/connect-token")).basic_auth("opencode", Some("secret")),
        )
        .await
        .unwrap();
        assert_eq!(missing_header.status(), StatusCode::FORBIDDEN);
        let foreign_token = opencode_api::transport::fetch(
            client
                .post(format!("{base}/api/pty/id/connect-token"))
                .basic_auth("opencode", Some("secret"))
                .header("x-opencode-ticket", "1")
                .header("origin", "https://untrusted.example"),
        )
        .await
        .unwrap();
        assert_eq!(foreign_token.status(), StatusCode::FORBIDDEN);
        let allowed_token = opencode_api::transport::fetch(
            client
                .post(format!("{base}/api/pty/id/connect-token"))
                .basic_auth("opencode", Some("secret"))
                .header("x-opencode-ticket", "1")
                .header("origin", "https://custom.example"),
        )
        .await
        .unwrap();
        assert_eq!(allowed_token.status(), StatusCode::OK);
        server.abort();
    }
}
