use std::collections::BTreeMap;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;

use base64::Engine;
use percent_encoding::percent_decode_str;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use url::Url;

use crate::Error;
use crate::protocol::USER_AGENT;

pub(crate) trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
pub(crate) type Stream = Pin<Box<dyn Io>>;
pub(crate) type Socket = WebSocketStream<Stream>;

/// Capture environment once, before asynchronous tunnel work starts. Debug intentionally omitted.
#[derive(Clone, Default)]
pub struct ProxyConfig {
    env: BTreeMap<String, String>,
    explicit: Option<Url>,
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl ProxyConfig {
    pub fn from_env() -> Self {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let names = [
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
            "NO_PROXY",
            "no_proxy",
        ];
        Self {
            env: names.into_iter().filter_map(|name| var(name).map(|value| (name.into(), value))).collect(),
            ..Self::default()
        }
    }

    pub fn direct() -> Self {
        Self::default()
    }

    pub fn explicit(value: &str) -> Result<Self, Error> {
        Ok(Self { explicit: Some(parse(value, "The proxy option")?), ..Self::default() })
    }

    /// Use an application's explicit trust roots for both the API and all layers of a proxied WebSocket.
    pub fn with_tls_config(mut self, config: Arc<rustls::ClientConfig>) -> Self {
        self.tls = Some(config);
        self
    }

    pub(crate) fn selected(&self, url: &Url) -> Result<Option<Url>, Error> {
        if let Some(proxy) = &self.explicit {
            return Ok(Some(proxy.clone()));
        }
        let names = if matches!(url.scheme(), "https" | "wss") {
            ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
        } else {
            ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"]
        };
        let Some((name, value)) = names
            .into_iter()
            .find_map(|name| self.env.get(name).filter(|value| !value.trim().is_empty()).map(|value| (name, value)))
        else {
            return Ok(None);
        };
        let bypass = self.env.get("NO_PROXY").filter(|value| !value.is_empty()).or_else(|| self.env.get("no_proxy"));
        if bypass.is_some_and(|value| bypasses(url, value)) {
            return Ok(None);
        }
        Ok(Some(parse(value, name)?))
    }

    pub(crate) fn http_client(&self, url: &Url) -> Result<reqwest::Client, Error> {
        // Resolve NO_PROXY ourselves, so API calls and the bridge agree on CIDR and port semantics.
        let mut builder = opencode_api::transport::client_builder()
            .no_proxy()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(30));
        if let Some(config) = &self.tls {
            builder = builder.tls_backend_preconfigured(rustls::ClientConfig::clone(config));
        }
        if let Some(proxy) = self.selected(url)? {
            let proxy = reqwest::Proxy::all(proxy.as_str())
                .map_err(|_| Error::Fatal("Invalid HTTP proxy configuration".into()))?;
            builder = builder.proxy(proxy);
        }
        builder.build().map_err(|_| Error::Transport)
    }

    pub(crate) async fn connect(&self, url: &Url) -> Result<Socket, Error> {
        let host = url.host_str().ok_or_else(|| Error::Invalid("Bridge URL has no host".into()))?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = url.port_or_known_default().ok_or_else(|| Error::Invalid("Bridge URL has no port".into()))?;
        let mut stream: Stream;
        if let Some(proxy) = self.selected(url)? {
            let proxy_host = proxy.host_str().ok_or_else(|| Error::Fatal("Proxy URL has no host".into()))?;
            let proxy_host = proxy_host.trim_start_matches('[').trim_end_matches(']');
            let socket = TcpStream::connect((proxy_host, proxy.port_or_known_default().unwrap_or(80)))
                .await
                .map_err(|_| Error::Transport)?;
            socket.set_nodelay(true)?;
            stream = Box::pin(socket);
            if proxy.scheme() == "https" {
                stream = tls(stream, proxy_host, self.tls.clone()).await?;
            }
            let authority = authority(host, port);
            let mut request =
                format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nUser-Agent: {USER_AGENT}\r\n");
            if !proxy.username().is_empty() || proxy.password().is_some() {
                let user = percent_decode_str(proxy.username()).decode_utf8_lossy();
                let password = percent_decode_str(proxy.password().unwrap_or("")).decode_utf8_lossy();
                let auth = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
                request.push_str(&format!("Proxy-Authorization: Basic {auth}\r\n"));
            }
            request.push_str("\r\n");
            stream.write_all(request.as_bytes()).await.map_err(|_| Error::Transport)?;
            stream.flush().await.map_err(|_| Error::Transport)?;
            // Read only through the CONNECT header; consuming beyond it could discard TLS bytes.
            let mut header = Vec::new();
            loop {
                if header.len() >= 16384 {
                    return Err(Error::Fatal("HTTP proxy response headers are too large".into()));
                }
                header.push(stream.read_u8().await.map_err(|_| Error::Transport)?);
                if !header.ends_with(b"\r\n\r\n") {
                    continue;
                }
                let text =
                    std::str::from_utf8(&header).map_err(|_| Error::Fatal("Invalid HTTP proxy response".into()))?;
                let mut status = text.lines().next().unwrap_or_default().split_whitespace();
                if !matches!(status.next(), Some("HTTP/1.0" | "HTTP/1.1")) {
                    return Err(Error::Fatal("Invalid HTTP proxy response".into()));
                }
                let code = status.next().and_then(|value| value.parse::<u16>().ok()).unwrap_or(0);
                if !(200..300).contains(&code) {
                    return Err(if matches!(code, 400 | 401 | 403 | 407) {
                        Error::Fatal(format!("HTTP proxy refused CONNECT (HTTP {code})"))
                    } else {
                        Error::Invalid(format!("HTTP proxy refused CONNECT (HTTP {code})"))
                    });
                }
                break;
            }
        } else {
            let socket = TcpStream::connect((host, port)).await.map_err(|_| Error::Transport)?;
            socket.set_nodelay(true)?;
            stream = Box::pin(socket);
        }
        if url.scheme() == "wss" {
            stream = tls(stream, host, self.tls.clone()).await?;
        }
        let mut request =
            url.as_str().into_client_request().map_err(|_| Error::Invalid("Invalid bridge URL".into()))?;
        request.headers_mut().insert("sec-websocket-protocol", "opentunnel".parse().expect("static header"));
        request.headers_mut().insert("user-agent", USER_AGENT.parse().expect("static header"));
        let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
            .max_write_buffer_size(crate::protocol::OUTGOING_BYTES)
            .max_message_size(Some(8 * 1024 * 1024 + 4))
            .max_frame_size(Some(8 * 1024 * 1024 + 4));
        let (socket, response) = tokio_tungstenite::client_async_with_config(request, stream, Some(config))
            .await
            .map_err(|_| Error::Transport)?;
        if response.headers().get("sec-websocket-protocol").and_then(|value| value.to_str().ok()) != Some("opentunnel")
        {
            return Err(Error::Fatal("Bridge did not select the opentunnel WebSocket subprotocol".into()));
        }
        Ok(socket)
    }
}

fn parse(value: &str, source: &str) -> Result<Url, Error> {
    let value = value.trim();
    let value = if value.contains("://") { value.into() } else { format!("http://{value}") };
    let url =
        opencode_api::js::parse_url(&value).map_err(|_| Error::Fatal(format!("{source} is not a valid proxy URL")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(Error::Fatal(format!(
            "{source} uses an unsupported proxy scheme: OpenTunnel connects through http:// and https:// proxies"
        )));
    }
    if url.host_str().is_none() {
        return Err(Error::Fatal(format!("{source} is not a valid proxy URL")));
    }
    Ok(url)
}

fn authority(host: &str, port: u16) -> String {
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

async fn tls(stream: Stream, host: &str, config: Option<Arc<rustls::ClientConfig>>) -> Result<Stream, Error> {
    let name = rustls::pki_types::ServerName::try_from(host.to_owned())
        .map_err(|_| Error::Invalid("Invalid TLS server name".into()))?;
    let connector = tokio_rustls::TlsConnector::from(config.unwrap_or_else(opencode_api::transport::tls_config));
    let stream = connector.connect(name, stream).await.map_err(|_| Error::Transport)?;
    Ok(Box::pin(stream))
}

pub(crate) fn bypasses(url: &Url, no_proxy: &str) -> bool {
    let host = url.host_str().unwrap_or_default().trim_start_matches('[').trim_end_matches(']').to_ascii_lowercase();
    let port = url.port_or_known_default().unwrap_or(0);
    no_proxy.split(|c: char| c == ',' || c.is_whitespace()).filter(|entry| !entry.is_empty()).any(|entry| {
        if entry == "*" {
            return true;
        }
        let entry = entry.to_ascii_lowercase();
        let (entry, entry_port) = if let Some(rest) = entry.strip_prefix('[') {
            let Some((ip, suffix)) = rest.split_once(']') else { return false };
            let entry_port = match suffix {
                "" => None,
                text => match text.strip_prefix(':').and_then(|value| value.parse::<u16>().ok()) {
                    Some(port) => Some(port),
                    None => return false,
                },
            };
            (ip, entry_port)
        } else if entry.matches(':').count() == 1 {
            let (entry, suffix) = entry.rsplit_once(':').expect("one colon");
            let Ok(port) = suffix.parse::<u16>() else { return false };
            (entry, Some(port))
        } else {
            (entry.as_str(), None)
        };
        if entry_port.is_some_and(|expected| expected != port) {
            return false;
        }
        if let Some((network, prefix)) = entry.split_once('/') {
            return match (network.parse::<IpAddr>(), host.parse::<IpAddr>(), prefix.parse::<u32>()) {
                (Ok(IpAddr::V4(network)), Ok(IpAddr::V4(host)), Ok(prefix)) if prefix <= 32 => {
                    let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
                    u32::from(network) & mask == u32::from(host) & mask
                }
                (Ok(IpAddr::V6(network)), Ok(IpAddr::V6(host)), Ok(prefix)) if prefix <= 128 => {
                    let mask = u128::MAX.checked_shl(128 - prefix).unwrap_or(0);
                    u128::from(network) & mask == u128::from(host) & mask
                }
                _ => false,
            };
        }
        if let (Ok(entry), Ok(host)) = (entry.parse::<IpAddr>(), host.parse::<IpAddr>()) {
            return entry == host;
        }
        let domain = entry.strip_prefix("*.").or_else(|| entry.strip_prefix('.')).unwrap_or(entry);
        !domain.is_empty() && (host == domain || host.ends_with(&format!(".{domain}")))
    })
}
