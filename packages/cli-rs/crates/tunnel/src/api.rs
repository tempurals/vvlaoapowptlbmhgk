use std::time::Duration;

use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use url::Url;

use crate::certificate;
use crate::protocol::USER_AGENT;
use crate::{Error, Identity, Pending, ProxyConfig, Storage};

#[derive(Clone)]
pub struct Api {
    base: Url,
    storage: Storage,
    proxy: ProxyConfig,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct Created {
    tunnel: CreatedTunnel,
    token: String,
}

#[derive(Deserialize)]
struct CreatedTunnel {
    id: String,
    hostname: String,
}

#[derive(Deserialize)]
struct Certificate {
    state: CertificateState,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CertificateState {
    Challenge { token: String, key: String },
    Issuing,
    Ready { certificate: String, chain: String, expiry: String },
    Failed { reason: String },
}

impl Api {
    pub fn new(base: Url, storage: Storage, proxy: ProxyConfig) -> Result<Self, Error> {
        if !matches!(base.scheme(), "http" | "https")
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
        {
            return Err(Error::Invalid("Invalid tunnel API URL".into()));
        }
        let client = proxy.http_client(&base)?;
        Ok(Self { base, storage, proxy, client })
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }
    pub(crate) fn proxy(&self) -> &ProxyConfig {
        &self.proxy
    }

    pub(crate) fn endpoint(&self, id: &str, suffix: &str) -> Result<Url, Error> {
        // WHATWG URL parsing also normalizes percent-encoded dot segments.
        if id.is_empty() || matches!(id, "." | "..") {
            return Err(Error::Invalid("Invalid tunnel ID".into()));
        }
        let id = percent_encoding::utf8_percent_encode(id, percent_encoding::NON_ALPHANUMERIC);
        opencode_api::js::join_url(&self.base, &format!("/api/tunnel/{id}{suffix}"))
            .map_err(|_| Error::Invalid("Invalid tunnel API endpoint".into()))
    }

    pub(crate) fn bridge_url(&self, id: &str) -> Result<Url, Error> {
        let mut url = self.endpoint(id, "/connect")?;
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme).map_err(|_| Error::Invalid("Invalid bridge URL".into()))?;
        Ok(url)
    }

    /// Always bounded, including callers other than the foreground CLI wrapper.
    pub async fn ensure(&self) -> Result<Identity, Error> {
        tokio::time::timeout(Duration::from_secs(300), self.ensure_inner()).await.map_err(|_| Error::Timeout)?
    }

    async fn ensure_inner(&self) -> Result<Identity, Error> {
        // A pending CSR also takes precedence during a key rotation: tunnel.json can still describe the old key.
        if let Some(pending) = self.storage.load_pending().await? {
            return self.complete(pending).await;
        }
        if let Some(existing) = self.storage.load().await? {
            let state = match self.certificate(&existing).await {
                Ok(state) => state,
                Err(error) if transient(&error) && existing.expiry_ms()? > now_ms() => return Ok(existing),
                Err(error) => return Err(error),
            };
            return match state {
                CertificateState::Ready { certificate, chain, expiry } if certificate != existing.certificate => {
                    let renewed = Identity { certificate, chain, certificate_expiry: expiry, ..existing };
                    certificate::config(&renewed)?;
                    self.storage.save(&renewed).await?;
                    Ok(renewed)
                }
                CertificateState::Failed { .. } => {
                    // Keep the committed certificate/key pair intact until pending metadata is published.
                    let (private_key, csr) =
                        certificate::request_with_key(&existing.hostname, Some(&existing.private_key))?;
                    let pending = Pending {
                        id: existing.id,
                        hostname: existing.hostname,
                        token: existing.token,
                        private_key,
                        csr,
                    };
                    self.storage.save_pending(&pending).await?;
                    self.complete(pending).await
                }
                _ => Ok(existing),
            };
        }
        let endpoint = opencode_api::js::join_url(&self.base, "/api/tunnel")
            .map_err(|_| Error::Invalid("Invalid tunnel API endpoint".into()))?;
        let created: Created =
            serde_json::from_value(self.request("POST", endpoint, None, Some(json!({})), false).await?)?;
        self.provision(created.tunnel.id, created.tunnel.hostname, created.token).await
    }

    async fn provision(&self, id: String, hostname: String, token: String) -> Result<Identity, Error> {
        let (private_key, csr) = certificate::request(&hostname)?;
        let pending = Pending { id, hostname, token, private_key, csr };
        self.storage.save_pending(&pending).await?;
        self.complete(pending).await
    }

    async fn complete(&self, pending: Pending) -> Result<Identity, Error> {
        match self
            .request(
                "POST",
                self.endpoint(&pending.id, "/certificate")?,
                Some(&pending.token),
                Some(json!({ "csr": pending.csr })),
                true,
            )
            .await
        {
            Ok(_) => {}
            Err(Error::Api { status: 409, tag, .. }) if tag == "CertificateInProgressError" => {}
            Err(error) => return Err(error),
        }
        loop {
            let response = self
                .request("GET", self.endpoint(&pending.id, "/certificate")?, Some(&pending.token), None, true)
                .await?;
            match serde_json::from_value::<Certificate>(response)?.state {
                CertificateState::Ready { certificate, chain, expiry } => {
                    let identity = Identity {
                        id: pending.id,
                        hostname: pending.hostname,
                        token: pending.token,
                        private_key: pending.private_key,
                        certificate,
                        chain,
                        certificate_expiry: expiry,
                    };
                    certificate::config(&identity)?;
                    self.storage.save(&identity).await?;
                    return Ok(identity);
                }
                CertificateState::Failed { reason } => {
                    return Err(Error::Fatal(format!("Certificate issuance failed: {reason}")));
                }
                CertificateState::Challenge { token, key } => {
                    drop((token, key));
                }
                CertificateState::Issuing => {}
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    async fn certificate(&self, identity: &Identity) -> Result<CertificateState, Error> {
        let response = self
            .request("GET", self.endpoint(&identity.id, "/certificate")?, Some(&identity.token), None, true)
            .await?;
        Ok(serde_json::from_value::<Certificate>(response)?.state)
    }

    pub(crate) async fn renewed(&self, identity: &Identity) -> Result<Option<Identity>, Error> {
        if let CertificateState::Ready { certificate, chain, expiry } = self.certificate(identity).await?
            && certificate != identity.certificate
        {
            let renewed = Identity { certificate, chain, certificate_expiry: expiry, ..identity.clone() };
            certificate::config(&renewed)?;
            self.storage.save(&renewed).await?;
            return Ok(Some(renewed));
        }
        Ok(None)
    }

    async fn request(
        &self,
        method: &str,
        url: Url,
        token: Option<&str>,
        body: Option<Value>,
        idempotent: bool,
    ) -> Result<Value, Error> {
        for attempt in 0..=6 {
            let method = reqwest::Method::from_bytes(method.as_bytes())
                .map_err(|_| Error::Invalid("Invalid API method".into()))?;
            let mut request = self.client.request(method, url.clone()).header("user-agent", USER_AGENT);
            if let Some(token) = token {
                request = request.bearer_auth(token);
            }
            if let Some(body) = &body {
                request = request.json(body);
            }
            let response = match opencode_api::transport::fetch(request).await {
                Ok(response) => response,
                Err(error) => {
                    // is_connect means the request never reached its HTTP peer. Do not replay an ambiguous create.
                    let before_send =
                        matches!(&error, opencode_api::transport::FetchError::Request(error) if error.is_connect());
                    if attempt < 6 && (idempotent || before_send) {
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(Error::Transport);
                }
            };
            let status = response.status().as_u16();
            let retry = if idempotent {
                status == 429 || (500..=599).contains(&status)
            } else {
                [429, 503, 521, 522, 523, 525].contains(&status)
            };
            if attempt < 6 && retry {
                let delay =
                    retry_delay(attempt, response.headers().get("retry-after").and_then(|value| value.to_str().ok()));
                drop(response);
                tokio::time::sleep(delay).await;
                continue;
            }
            let mut stream = response.bytes_stream();
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|_| Error::Transport)?;
                if bytes.len() + chunk.len() > 2 * 1024 * 1024 {
                    return Err(Error::Invalid("Tunnel API response exceeds 2 MiB".into()));
                }
                bytes.extend_from_slice(&chunk);
            }
            let value = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
            if !(200..300).contains(&status) {
                let tag = value.get("_tag").and_then(Value::as_str).unwrap_or("HTTPError").to_owned();
                let message = value
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Tunnel API request failed")
                    .chars()
                    .take(200)
                    .collect();
                return Err(Error::Api { status, tag, message });
            }
            if value.is_null() {
                return Err(Error::Invalid("Invalid tunnel API response".into()));
            }
            return Ok(value);
        }
        Err(Error::Transport)
    }
}

fn transient(error: &Error) -> bool {
    matches!(error, Error::Transport | Error::Api { status: 429 | 500..=599, .. })
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis().min(i64::MAX as u128) as i64)
}

pub(crate) fn retry_delay(attempt: u32, retry_after: Option<&str>) -> Duration {
    if let Some(seconds) = retry_after.map(str::trim).filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
    {
        return Duration::from_millis(seconds.parse::<u64>().unwrap_or(u64::MAX).saturating_mul(1000).min(8000));
    }
    let base = (250_u64 * (1 << attempt.min(16))).min(8000);
    Duration::from_millis(rand::random_range(base / 2..=base))
}
