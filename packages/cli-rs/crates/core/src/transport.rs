//! Transport policy from provider and model settings, and the auth styles that need more than a bearer token.
//!
//! The client reads a few settings itself and leaves the rest to the provider package: `timeout`, `headerTimeout`
//! and `chunkTimeout` bound a request, `query`/`queryParams` append parameters, and `tls` presents a client
//! certificate. Azure and Bedrock additionally resolve their endpoint and signing from settings, so one config entry
//! works from a resource name or an AWS region without a hand-written base URL.

use serde_json::Value;

use crate::config::{Model, Provider};

/// Applied to `headerTimeout` when the provider leaves it unset.
pub const DEFAULT_HEADER_TIMEOUT_MS: u64 = 300_000;
/// Replaces the default for families that can send no headers for minutes (Gemini thinking, DeepSeek queueing).
pub const LONG_HEADER_TIMEOUT_MS: u64 = 600_000;
/// Applied to `chunkTimeout` when the provider leaves it unset: DeepSeek asked clients for at least 15 minutes.
pub const DEFAULT_CHUNK_TIMEOUT_MS: u64 = 900_000;

/// Per-phase limits in milliseconds; `None` leaves a phase unbounded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timeouts {
    pub total: Option<u64>,
    pub headers: Option<u64>,
    pub chunk: Option<u64>,
}

impl Timeouts {
    /// The `settings` of a provider and model, resolved as the client resolves them. `family` picks the header default.
    pub fn resolve(settings: &Value, family: Option<&str>) -> Self {
        let family = family.unwrap_or_default();
        let long = ["gemini", "deepseek"].iter().any(|prefix| family.starts_with(prefix));
        Self {
            total: setting(settings.get("timeout")).limit(),
            headers: setting(settings.get("headerTimeout")).or(if long {
                LONG_HEADER_TIMEOUT_MS
            } else {
                DEFAULT_HEADER_TIMEOUT_MS
            }),
            chunk: setting(settings.get("chunkTimeout")).or(DEFAULT_CHUNK_TIMEOUT_MS),
        }
    }
}

/// One timeout setting, keeping the difference between unset and an explicit `false` (unbounded).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Setting {
    Unset,
    Disabled,
    Limit(u64),
}

impl Setting {
    /// The default applies only when the setting is absent; `false` disables the phase.
    fn or(self, default: u64) -> Option<u64> {
        match self {
            Setting::Unset => Some(default),
            Setting::Disabled => None,
            Setting::Limit(millis) => Some(millis),
        }
    }

    fn limit(self) -> Option<u64> {
        match self {
            Setting::Limit(millis) => Some(millis),
            _ => None,
        }
    }
}

/// A positive number of milliseconds, `false` for unbounded, and anything else as unset.
fn setting(value: Option<&Value>) -> Setting {
    match value {
        Some(Value::Bool(false)) => Setting::Disabled,
        Some(Value::Number(number)) => {
            number.as_u64().filter(|millis| *millis > 0).map(Setting::Limit).unwrap_or(Setting::Unset)
        }
        _ => Setting::Unset,
    }
}

/// Appends `pairs` to a URL's query, replacing parameters already present.
pub fn with_query(url: &str, pairs: &[(String, String)]) -> String {
    if pairs.is_empty() {
        return url.to_string();
    }
    let mut parsed = match opencode_api_types::js::parse_url(url) {
        Ok(parsed) => parsed,
        Err(_) => return url.to_string(),
    };
    {
        let mut existing = parsed.query_pairs_mut();
        existing.clear();
        for (key, value) in pairs {
            existing.append_pair(key, value);
        }
    }
    parsed.to_string()
}

/// Appends a route path to a URL that may already carry a query (`…?api-version=v1`), inserting the path before the
/// query. A `?query` inside `path` replaces the URL's own query, which is how the Gemini routes spell `alt=sse`.
pub fn with_path(url: &str, path: &str) -> String {
    let (path, query) = match path.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (path, None),
    };
    let Ok(mut parsed) = opencode_api_types::js::parse_url(url) else {
        return format!("{}{path}", url.trim_end_matches('/'));
    };
    parsed.set_path(&format!("{}{path}", parsed.path().trim_end_matches('/')));
    parsed.set_fragment(None);
    if let Some(query) = query {
        parsed.set_query(Some(query));
    }
    parsed.to_string()
}

/// Whether the provider is Azure, by package, name, or endpoint.
pub fn is_azure(provider: &Provider) -> bool {
    let haystack = format!("{} {} {}", provider.package, provider.name, provider.base_url).to_lowercase();
    haystack.contains("azure")
}

/// Whether the provider is Amazon Bedrock, by package, name, or endpoint.
pub fn is_bedrock(provider: &Provider) -> bool {
    let haystack = format!("{} {} {}", provider.package, provider.name, provider.base_url).to_lowercase();
    haystack.contains("bedrock") || haystack.contains("amazonaws.com")
}

/// Azure's request URL for a model, as `packages/ai/src/providers/azure.ts` builds it: a resource name becomes
/// `https://{name}.openai.azure.com/openai`, deployments and the `v1` prefix follow the settings, and the
/// `api-version` query is added with `queryParams`. The query travels with the URL, so `with_path` appends the
/// operation after it.
pub fn azure_endpoint(provider: &Provider, model: &Model, settings: &Value) -> Option<String> {
    if !is_azure(provider) {
        return None;
    }
    let resource = settings.get("resourceName").and_then(Value::as_str).filter(|name| valid_resource(name));
    let base = match settings.get("baseURL").and_then(Value::as_str) {
        Some(base) => base.trim_end_matches('/').to_string(),
        None => format!("https://{}.openai.azure.com/openai", resource?.trim()),
    };
    let deployment = settings.get("useDeploymentBasedUrls").and_then(Value::as_bool).unwrap_or(false);
    let base = if deployment {
        format!("{base}/deployments/{}", model.id)
    } else if settings.get("baseURL").and_then(Value::as_str).is_some() && !is_azure_host(&base) {
        // The pinned Azure package adds no implicit api-version on a custom host.
        let query: Vec<_> = settings
            .get("queryParams")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_owned())))
            .collect();
        return Some(with_query(&base, &query));
    } else {
        format!("{base}/v1")
    };
    let mut query = vec![("api-version".to_string(), "v1".to_string())];
    if let Some(version) = settings.get("apiVersion").and_then(Value::as_str) {
        query[0].1 = version.to_string();
    }
    if let Some(extra) = settings.get("queryParams").and_then(Value::as_object) {
        query.extend(extra.iter().filter_map(|(key, value)| value.as_str().map(|v| (key.clone(), v.to_string()))));
    }
    Some(with_query(&base, &query))
}

/// Azure's Anthropic Messages URL: a resource name becomes `https://{name}.services.ai.azure.com/anthropic/v1`, and
/// only the caller's own `queryParams` are added (no default `api-version`).
pub fn azure_messages_endpoint(provider: &Provider, settings: &Value) -> Option<String> {
    if !is_azure(provider) {
        return None;
    }
    let resource = settings.get("resourceName").and_then(Value::as_str).filter(|name| valid_resource(name));
    let base = match settings.get("baseURL").and_then(Value::as_str) {
        Some(base) => base.trim_end_matches('/').to_string(),
        None => format!("https://{}.services.ai.azure.com/anthropic/v1", resource?.trim()),
    };
    let query: Vec<(String, String)> = settings
        .get("queryParams")
        .and_then(Value::as_object)
        .map(|extra| {
            extra.iter().filter_map(|(key, value)| value.as_str().map(|v| (key.clone(), v.to_string()))).collect()
        })
        .unwrap_or_default();
    Some(with_query(&base, &query))
}

/// Azure allows only letters, digits and hyphens in a resource name, which becomes a hostname label.
fn valid_resource(name: &str) -> bool {
    let name = name.trim();
    !name.is_empty()
        && name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
}

fn is_azure_host(url: &str) -> bool {
    opencode_api_types::js::parse_url(url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(|host| host.to_lowercase().ends_with(".openai.azure.com")))
        .unwrap_or(false)
}

/// The header Azure takes the key in: `api-key`, except Anthropic Messages on Foundry, which takes `x-api-key`.
pub fn azure_auth_header(anthropic: bool) -> &'static str {
    if anthropic { "x-api-key" } else { "api-key" }
}

/// Bedrock's region: the setting, else `AWS_REGION`/`AWS_DEFAULT_REGION`, else `us-east-1`.
pub fn bedrock_region(settings: &Value) -> String {
    settings
        .get("region")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| std::env::var("AWS_REGION").ok())
        .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
        .unwrap_or_else(|| "us-east-1".to_string())
}

/// Bedrock's endpoint: the configured `baseURL`, else the regional runtime host.
pub fn bedrock_endpoint(settings: &Value) -> String {
    settings
        .get("baseURL")
        .and_then(Value::as_str)
        .map(|base| base.trim_end_matches('/').to_string())
        .unwrap_or_else(|| format!("https://bedrock-runtime.{}.amazonaws.com", bedrock_region(settings)))
}

/// AWS credentials for SigV4 signing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl AwsCredentials {
    /// The `settings.credentials` block, else the environment variables the AWS chain starts with.
    pub fn resolve(settings: &Value) -> Option<Self> {
        if let Some(credentials) = settings.get("credentials") {
            let access_key_id = credentials.get("accessKeyId").and_then(Value::as_str)?.to_string();
            let secret_access_key = credentials.get("secretAccessKey").and_then(Value::as_str)?.to_string();
            let session_token = credentials.get("sessionToken").and_then(Value::as_str).map(str::to_string);
            return Some(Self { access_key_id, secret_access_key, session_token });
        }
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID").ok()?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY").ok()?;
        let session_token = std::env::var("AWS_SESSION_TOKEN").ok();
        Some(Self { access_key_id, secret_access_key, session_token })
    }
}

/// The headers SigV4 adds to a request, matching `aws4fetch`'s `AwsV4Signer`: `authorization` and `x-amz-date`, plus
/// `x-amz-security-token` when the credentials carry one. Every header present is signed except the ones `aws4fetch`
/// excludes (`authorization`, `content-type`, `content-length`, `user-agent`, and the like), so pass the request's
/// other headers and they are covered too.
#[allow(clippy::too_many_arguments)]
pub fn sigv4_headers(
    method: &str,
    url: &str,
    body: &[u8],
    region: &str,
    service: &str,
    credentials: &AwsCredentials,
    request_headers: &[(String, String)],
    now: std::time::SystemTime,
) -> Option<Vec<(String, String)>> {
    let parsed = opencode_api_types::js::parse_url(url).ok()?;
    let host = match parsed.port() {
        Some(port) => format!("{}:{port}", parsed.host_str()?),
        None => parsed.host_str()?.to_string(),
    };
    let path = signing_path(parsed.path());
    let pairs = parsed.query_pairs().map(|(key, value)| (key.into_owned(), value.into_owned()));
    let query = canonical_query(pairs);

    let amz_date = amz_timestamp(now);
    let date = &amz_date[..8];
    let mut headers: Vec<(String, String)> =
        vec![("host".to_string(), host), ("x-amz-date".to_string(), amz_date.clone())];
    if let Some(token) = &credentials.session_token {
        headers.push(("x-amz-security-token".to_string(), token.clone()));
    }
    for (name, value) in request_headers {
        let name = name.to_lowercase();
        if unsigned_header(&name) || headers.iter().any(|(existing, _)| *existing == name) {
            continue;
        }
        headers.push((name, value.split_whitespace().collect::<Vec<_>>().join(" ")));
    }
    headers.sort_by(|left, right| left.0.cmp(&right.0));
    let canonical_headers = headers.iter().map(|(name, value)| format!("{name}:{value}\n")).collect::<String>();
    let signed_headers = headers.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(";");
    let payload = hex(&sha256(body));
    let canonical_request = format!("{method}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload}");
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", hex(&sha256(canonical_request.as_bytes())));
    let mut key = hmac(format!("AWS4{}", credentials.secret_access_key).as_bytes(), date.as_bytes());
    for part in [region, service, "aws4_request"] {
        key = hmac(&key, part.as_bytes());
    }
    let signature = hex(&hmac(&key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key_id
    );
    let mut signed = vec![("authorization".to_string(), authorization), ("x-amz-date".to_string(), amz_date)];
    if let Some(token) = &credentials.session_token {
        signed.push(("x-amz-security-token".to_string(), token.clone()));
    }
    Some(signed)
}

/// The headers `aws4fetch` leaves out of the signature.
fn unsigned_header(name: &str) -> bool {
    matches!(
        name,
        "authorization"
            | "content-type"
            | "content-length"
            | "user-agent"
            | "presigned-expires"
            | "expect"
            | "x-amzn-trace-id"
            | "range"
            | "connection"
    )
}

/// The canonical path, encoded the way `aws4fetch` encodes it: `encodeURIComponent` over the URL's own path (which
/// turns `:` and `@` into escapes), slashes restored, then the four characters `encodeRfc3986` adds.
fn signing_path(path: &str) -> String {
    let collapsed = path.split('/').filter(|segment| !segment.is_empty()).collect::<Vec<_>>().join("/");
    let path = format!("/{collapsed}");
    let mut encoded = String::new();
    for byte in path.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'!' | b'\'' | b'(' | b')' | b'*' => {
                encoded.push(byte as char)
            }
            b'/' => encoded.push('/'),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
        .replace("%2F", "/")
        .replace("%2f", "/")
        .replace('!', "%21")
        .replace('\'', "%27")
        .replace('(', "%28")
        .replace(')', "%29")
        .replace('*', "%2A")
}

/// Sorted, percent-encoded `key=value` pairs, as SigV4's canonical query string wants them. The pairs arrive decoded
/// (`a%20b` as `a b`), because `aws4fetch` re-encodes each one.
fn canonical_query(pairs: impl Iterator<Item = (String, String)>) -> String {
    let mut pairs = pairs.collect::<Vec<_>>();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(key, value)| format!("{}={}", encode_component(&key), encode_component(&value)))
        .collect::<Vec<_>>()
        .join("&")
}

fn encode_component(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (byte as char).to_string(),
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// `YYYYMMDDTHHMMSSZ` for the request's `x-amz-date`, as `aws4fetch` writes it.
fn amz_timestamp(now: std::time::SystemTime) -> String {
    let seconds = now.duration_since(std::time::UNIX_EPOCH).map(|elapsed| elapsed.as_secs()).unwrap_or(0);
    let (year, month, day, hour, minute, second) = civil(seconds as i64);
    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

fn civil(seconds: i64) -> (i64, i64, i64, i64, i64, i64) {
    let days = seconds.div_euclid(86_400);
    let remainder = seconds.rem_euclid(86_400);
    let (hour, minute, second) = (remainder / 3600, (remainder % 3600) / 60, remainder % 60);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    (year, month, day, hour, minute, second)
}

fn sha256(bytes: &[u8]) -> Vec<u8> {
    use ring::digest;
    digest::digest(&digest::SHA256, bytes).as_ref().to_vec()
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    use ring::hmac;
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&key, data).as_ref().to_vec()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[allow(dead_code)]
    fn provider(package: &str, base_url: &str) -> Provider {
        Provider {
            id: "p".into(),
            name: "Provider".into(),
            package: package.into(),
            headers: Vec::new(),
            body: Default::default(),
            base_url: base_url.into(),
            api_key: None,
            settings: Value::Null,
            models: Vec::new(),
        }
    }

    fn model(id: &str) -> Model {
        Model {
            id: id.into(),
            name: id.into(),
            package: String::new(),
            headers: Vec::new(),
            body: Default::default(),
            settings: None,
            model_type: "chat".into(),
            family: None,
            status: "active".into(),
            released: 0,
            cost: json!([]),
            compatibility: None,
            context: 128_000,
            input_limit: None,
            output: 8_192,
            tools: true,
            input: vec!["text".into()],
            output_modalities: vec!["text".into()],
            reasoning: false,
            temperature: true,
            variants: Vec::new(),
            variant: None,
        }
    }

    #[test]
    fn timeouts_default_by_family_and_honor_explicit_settings() {
        let defaults = Timeouts::resolve(&json!({}), None);
        assert_eq!(defaults.total, None);
        assert_eq!(defaults.headers, Some(DEFAULT_HEADER_TIMEOUT_MS));
        assert_eq!(defaults.chunk, Some(DEFAULT_CHUNK_TIMEOUT_MS));
        assert_eq!(Timeouts::resolve(&json!({}), Some("deepseek-v4")).headers, Some(LONG_HEADER_TIMEOUT_MS));
        assert_eq!(Timeouts::resolve(&json!({}), Some("gemini-4")).headers, Some(LONG_HEADER_TIMEOUT_MS));
        let explicit = Timeouts::resolve(&json!({ "timeout": 1000, "headerTimeout": false, "chunkTimeout": 0 }), None);
        assert_eq!(explicit.total, Some(1000));
        assert_eq!(explicit.headers, None);
        assert_eq!(explicit.chunk, Some(DEFAULT_CHUNK_TIMEOUT_MS));
    }

    #[test]
    fn azure_endpoints_follow_resource_deployment_and_custom_hosts() {
        let azure = provider("@opencode/ai/providers/azure", "https://example.test");
        assert!(is_azure(&azure));
        let endpoint = azure_endpoint(&azure, &model("gpt-5.1"), &json!({ "resourceName": "contoso" })).unwrap();
        assert_eq!(endpoint, "https://contoso.openai.azure.com/openai/v1?api-version=v1");
        let endpoint = azure_endpoint(
            &azure,
            &model("gpt-5.1"),
            &json!({ "resourceName": "contoso", "useDeploymentBasedUrls": true, "apiVersion": "2024-10-21" }),
        )
        .unwrap();
        assert_eq!(endpoint, "https://contoso.openai.azure.com/openai/deployments/gpt-5.1?api-version=2024-10-21");
        let endpoint =
            azure_endpoint(&azure, &model("gpt-5.1"), &json!({ "baseURL": "https://gateway.test/azure" })).unwrap();
        assert_eq!(endpoint, "https://gateway.test/azure");
        let endpoint = azure_endpoint(
            &azure,
            &model("gpt-5.1"),
            &json!({ "baseURL": "https://gateway.test/azure", "queryParams": {"api-version":"2024-10-21"} }),
        )
        .unwrap();
        assert_eq!(endpoint, "https://gateway.test/azure?api-version=2024-10-21");
        assert!(azure_endpoint(&azure, &model("m"), &json!({ "resourceName": "bad name" })).is_none());
        assert_eq!(azure_auth_header(false), "api-key");
        assert_eq!(azure_auth_header(true), "x-api-key");
    }

    #[test]
    fn bedrock_endpoints_and_credentials_resolve_from_settings() {
        let bedrock =
            provider("@opencode/ai/providers/amazon-bedrock", "https://bedrock-runtime.us-east-1.amazonaws.com");
        assert!(is_bedrock(&bedrock));
        assert_eq!(
            bedrock_endpoint(&json!({ "region": "eu-west-1" })),
            "https://bedrock-runtime.eu-west-1.amazonaws.com"
        );
        assert_eq!(
            bedrock_endpoint(&json!({ "baseURL": "https://proxy.test/bedrock/" })),
            "https://proxy.test/bedrock"
        );
        let credentials = AwsCredentials::resolve(&json!({
            "credentials": { "accessKeyId": "AKID", "secretAccessKey": "SECRET", "sessionToken": "TOKEN" }
        }))
        .unwrap();
        assert_eq!(credentials.access_key_id, "AKID");
        assert_eq!(credentials.session_token.as_deref(), Some("TOKEN"));
    }

    /// Pins the signing against `aws4fetch` 1.0.20, the package the TypeScript provider signs with: same body,
    /// headers, credentials and timestamp must give the same `authorization` header.
    #[test]
    fn sigv4_matches_aws4fetch() {
        let body = br#"{"messages":[{"role":"user","content":[{"text":"hi"}]}]}"#;
        let credentials = AwsCredentials {
            access_key_id: "AKIDEXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        };
        let now = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_440_938_160);
        let request_headers = vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("x-custom".to_string(), "  spaced   value ".to_string()),
        ];
        let headers = sigv4_headers(
            "POST",
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude/converse-stream",
            body,
            "us-east-1",
            "bedrock",
            &credentials,
            &request_headers,
            now,
        )
        .unwrap();
        let authorization = headers.iter().find(|(name, _)| name == "authorization").unwrap().1.clone();
        assert_eq!(
            authorization,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/bedrock/aws4_request, \
             SignedHeaders=host;x-amz-date;x-custom, Signature=371cd56a0b43e5f800bbde925f1d9ca370632d955b2ed401eba4768d1f791999"
        );
        let date = headers.iter().find(|(name, _)| name == "x-amz-date").unwrap().1.clone();
        assert_eq!(date, "20150830T123600Z");

        let with_token = AwsCredentials { session_token: Some("SESSION".into()), ..credentials.clone() };
        let headers = sigv4_headers(
            "POST",
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude/converse-stream",
            body,
            "us-east-1",
            "bedrock",
            &with_token,
            &request_headers,
            now,
        )
        .unwrap();
        assert_eq!(
            headers.iter().find(|(name, _)| name == "authorization").unwrap().1,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/bedrock/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-security-token;x-custom, Signature=9acadc3a69b38ca412d74b0ddad3514a0f3222fb6af21bf8835660ecb85d3f29"
        );

        let headers = sigv4_headers(
            "POST",
            "https://bedrock-runtime.eu-west-1.amazonaws.com/model/eu.amazon.nova-lite-v1:0/converse-stream?foo=a%20b&bar=2",
            body,
            "eu-west-1",
            "bedrock",
            &credentials,
            &request_headers,
            now,
        )
        .unwrap();
        assert_eq!(
            headers.iter().find(|(name, _)| name == "authorization").unwrap().1,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/eu-west-1/bedrock/aws4_request, \
             SignedHeaders=host;x-amz-date;x-custom, Signature=f4609f6b24410fbdff15a08be843815c53330927d81fdd3d7d020bda776809a4"
        );
    }
}
