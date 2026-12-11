//! Loopback-only fixtures. No process environment mutation, real tunnel API, or user identity files.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;

use crate::{Api, Error, Identity, Options, Pending, ProxyConfig, Storage, Tunnel, certificate, protocol, proxy};

fn url(value: &str) -> url::Url {
    opencode_api::js::parse_url(value).unwrap()
}

fn issuer() -> (rcgen::Issuer<'static, rcgen::KeyPair>, rustls::pki_types::CertificateDer<'static>) {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign, rcgen::KeyUsagePurpose::DigitalSignature];
    let certificate = params.self_signed(&key).unwrap();
    (rcgen::Issuer::new(params, key), certificate.der().clone())
}

pub(super) fn ready_identity() -> Identity {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let params = rcgen::CertificateParams::new(vec!["t0.test".into(), "*.t0.test".into()]).unwrap();
    let certificate = params.self_signed(&key).unwrap();
    Identity {
        id: "t0".into(),
        hostname: "t0.test".into(),
        token: "synthetic-token".into(),
        private_key: key.serialize_pem(),
        certificate: certificate.pem(),
        chain: String::new(),
        certificate_expiry: "2099-01-01T00:00:00.000Z".into(),
    }
}

#[test]
fn routing_and_binary_frames_match_the_sdk() {
    assert!(protocol::validate_route("@").is_ok());
    assert!(protocol::validate_route("0123456789abcdef").is_ok());
    for invalid in ["", "UPPER", "a.b", "-a", "a-", &"a".repeat(64)] {
        assert!(protocol::validate_route(invalid).is_err());
    }
    assert_eq!(protocol::route_for_sni("API.T0.TEST", "t0.test").as_deref(), Some("api"));
    assert_eq!(protocol::route_for_sni("t0.test", "t0.test").as_deref(), Some("@"));
    assert!(protocol::route_for_sni("x.y.t0.test", "t0.test").is_none());
    assert!(protocol::route_for_sni("api.other.test", "t0.test").is_none());
    let target = protocol::Target::parse("[::1]:4096").unwrap();
    assert_eq!((target.host.as_str(), target.port), ("::1", 4096));
    assert!(protocol::Target::parse("127.0.0.1:0").is_err());
    assert_eq!(protocol::data_frame(0x01020304, b"tls").as_slice(), b"\x01\x02\x03\x04tls");
}

// Only the test fixture decodes ASN.1. It consumes every field, checks the requested
// algorithms, and independently verifies the signature over the original request bytes.
fn take_der<'a>(input: &mut &'a [u8], tag: u8) -> Result<&'a [u8], &'static str> {
    let (&actual, rest) = input.split_first().ok_or("Missing DER tag")?;
    let (&first, mut rest) = rest.split_first().ok_or("Missing DER length")?;
    if actual != tag {
        return Err("Unexpected DER tag");
    }
    let length = if first < 128 {
        usize::from(first)
    } else {
        let count = usize::from(first & 0x7f);
        if count == 0 || count > std::mem::size_of::<usize>() {
            return Err("Invalid DER length");
        }
        let bytes = rest.get(..count).ok_or("Truncated DER length")?;
        if bytes[0] == 0 {
            return Err("Nonminimal DER length");
        }
        rest = &rest[count..];
        let length = bytes
            .iter()
            .try_fold(0_usize, |length, byte| length.checked_mul(256)?.checked_add(usize::from(*byte)))
            .ok_or("DER length overflow")?;
        if length < 128 {
            return Err("Nonminimal DER length");
        }
        length
    };
    let value = rest.get(..length).ok_or("Truncated DER value")?;
    *input = &rest[length..];
    Ok(value)
}

fn only_der(mut input: &[u8], tag: u8) -> Result<&[u8], &'static str> {
    let value = take_der(&mut input, tag)?;
    if !input.is_empty() {
        return Err("Trailing DER data");
    }
    Ok(value)
}

struct CsrPublicKey(Vec<u8>);

impl rcgen::PublicKeyData for CsrPublicKey {
    fn der_bytes(&self) -> &[u8] {
        &self.0
    }

    fn algorithm(&self) -> &'static rcgen::SignatureAlgorithm {
        &rcgen::PKCS_ECDSA_P256_SHA256
    }
}

struct VerifiedCsr {
    params: rcgen::CertificateParams,
    public_key: CsrPublicKey,
}

impl VerifiedCsr {
    fn signed_by(&self, issuer: &rcgen::Issuer<'_, rcgen::KeyPair>) -> Result<rcgen::Certificate, rcgen::Error> {
        self.params.signed_by(&self.public_key, issuer)
    }
}

fn verified_csr(pem: &str) -> Result<VerifiedCsr, &'static str> {
    use rustls::pki_types::pem::PemObject;
    let der = rustls::pki_types::CertificateSigningRequestDer::from_pem_slice(pem.as_bytes())
        .map_err(|_| "Invalid CSR PEM")?;
    verified_csr_der(der.as_ref())
}

fn verified_csr_der(der: &[u8]) -> Result<VerifiedCsr, &'static str> {
    let mut request = only_der(der, 0x30)?;
    let original = request;
    let mut info = take_der(&mut request, 0x30)?;
    let signed = &original[..original.len() - request.len()];
    if take_der(&mut info, 0x02)? != [0] {
        return Err("Unexpected CSR version");
    }
    let subject = only_der(take_der(&mut info, 0x30)?, 0x31)?;
    let mut name = only_der(subject, 0x30)?;
    if take_der(&mut name, 0x06)? != [0x55, 0x04, 0x03] {
        return Err("Expected common name");
    }
    let common_name = std::str::from_utf8(take_der(&mut name, 0x0c)?).map_err(|_| "Invalid common name")?;

    let mut spki = take_der(&mut info, 0x30)?;
    let mut algorithm = take_der(&mut spki, 0x30)?;
    if take_der(&mut algorithm, 0x06)? != [0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]
        || take_der(&mut algorithm, 0x06)? != [0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07]
    {
        return Err("Expected P-256 public key");
    }
    let public_key = take_der(&mut spki, 0x03)?.strip_prefix(&[0]).ok_or("Invalid public key BIT STRING")?;
    if public_key.len() != 65 || public_key[0] != 4 {
        return Err("Expected uncompressed P-256 point");
    }

    let mut attribute = only_der(take_der(&mut info, 0xa0)?, 0x30)?;
    if take_der(&mut attribute, 0x06)? != [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x09, 0x0e] {
        return Err("Expected extension request");
    }
    let extensions = only_der(take_der(&mut attribute, 0x31)?, 0x30)?;
    let mut extension = only_der(extensions, 0x30)?;
    if take_der(&mut extension, 0x06)? != [0x55, 0x1d, 0x11] {
        return Err("Expected subject alternative names");
    }
    let mut names = only_der(take_der(&mut extension, 0x04)?, 0x30)?;
    let hostname = std::str::from_utf8(take_der(&mut names, 0x82)?).map_err(|_| "Invalid DNS name")?;
    let wildcard = std::str::from_utf8(take_der(&mut names, 0x82)?).map_err(|_| "Invalid DNS name")?;

    let mut signature_algorithm = take_der(&mut request, 0x30)?;
    if take_der(&mut signature_algorithm, 0x06)? != [0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02] {
        return Err("Expected ECDSA-SHA256 signature");
    }
    let signature = take_der(&mut request, 0x03)?.strip_prefix(&[0]).ok_or("Invalid signature BIT STRING")?;
    if [name, algorithm, spki, attribute, extension, names, info, signature_algorithm, request]
        .iter()
        .any(|remaining| !remaining.is_empty())
    {
        return Err("Trailing CSR fields");
    }
    ring::signature::UnparsedPublicKey::new(&ring::signature::ECDSA_P256_SHA256_ASN1, public_key)
        .verify(signed, signature)
        .map_err(|_| "Invalid CSR signature")?;
    if common_name != hostname || wildcard != format!("*.{hostname}") {
        return Err("CSR common name and SANs do not match");
    }
    let mut params = rcgen::CertificateParams::new(vec![hostname.to_owned(), wildcard.to_owned()])
        .map_err(|_| "Invalid CSR DNS names")?;
    params.distinguished_name = rcgen::DistinguishedName::new();
    params.distinguished_name.push(rcgen::DnType::CommonName, common_name);
    Ok(VerifiedCsr { params, public_key: CsrPublicKey(public_key.to_vec()) })
}

#[tokio::test]
async fn csr_is_verified_and_requests_hostname_and_wildcard() {
    use rustls::pki_types::pem::PemObject;
    for hostname in ["t0.test".to_owned(), format!("{}.{}.test", "a".repeat(63), "b".repeat(63))] {
        let (key, csr) = certificate::request(&hostname).unwrap();
        assert!(key.contains("BEGIN PRIVATE KEY"));
        let parsed = verified_csr(&csr).unwrap();
        assert_eq!(
            parsed.params.distinguished_name.get(&rcgen::DnType::CommonName),
            Some(&rcgen::DnValue::Utf8String(hostname.clone()))
        );
        assert_eq!(
            parsed.params.subject_alt_names,
            vec![
                rcgen::SanType::DnsName(hostname.clone().try_into().unwrap()),
                rcgen::SanType::DnsName(format!("*.{hostname}").try_into().unwrap()),
            ]
        );
        let der = rustls::pki_types::CertificateSigningRequestDer::from_pem_slice(csr.as_bytes()).unwrap();
        let mut altered = der.as_ref().to_vec();
        let offset = altered.windows(hostname.len()).position(|bytes| bytes == hostname.as_bytes()).unwrap();
        altered[offset] ^= 1;
        assert_eq!(verified_csr_der(&altered).err(), Some("Invalid CSR signature"));
        let mut altered = der.as_ref().to_vec();
        *altered.last_mut().unwrap() ^= 1;
        assert_eq!(verified_csr_der(&altered).err(), Some("Invalid CSR signature"));
        assert!(verified_csr_der(&der.as_ref()[..der.as_ref().len() - 1]).is_err());
        let mut trailing = der.as_ref().to_vec();
        trailing.push(0);
        assert!(verified_csr_der(&trailing).is_err());

        let (reused, renewed) = certificate::request_with_key(&hostname, Some(&key)).unwrap();
        assert!(reused == key);
        assert_eq!(verified_csr(&renewed).unwrap().public_key.0, parsed.public_key.0);
        let (issuer, root) = issuer();
        let certificate = parsed.signed_by(&issuer).unwrap();
        let identity = Identity {
            hostname: hostname.clone(),
            private_key: key,
            certificate: certificate.pem(),
            ..ready_identity()
        };
        let acceptor = tokio_rustls::TlsAcceptor::from(certificate::config(&identity).unwrap());
        assert!(certificate::config(&Identity { private_key: ready_identity().private_key, ..identity }).is_err());
        let mut roots = rustls::RootCertStore::empty();
        roots.add(root).unwrap();
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        tokio::time::timeout(Duration::from_secs(5), async {
            for name in [hostname.clone(), format!("sub.{hostname}")] {
                let (client, server) = tokio::io::duplex(16384);
                let (client, server) =
                    tokio::join!(connector.connect(name.try_into().unwrap(), client), acceptor.accept(server),);
                let mut client = client.unwrap();
                let mut server = server.unwrap();
                client.write_all(b"matching key").await.unwrap();
                let mut data = [0; 12];
                server.read_exact(&mut data).await.unwrap();
                assert_eq!(&data, b"matching key");
            }
        })
        .await
        .unwrap();

        if hostname == "t0.test"
            && let Some(directory) = std::env::var_os("OPENCODE_TUNNEL_CSR_ORACLE_DIR")
        {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("native-csr.pem"), &csr).unwrap();
            std::fs::write(
                directory.join("expected.json"),
                json!({
                    "hostname": hostname,
                    "commonName": hostname,
                    "subjectAltNames": [hostname, format!("*.{hostname}")],
                })
                .to_string(),
            )
            .unwrap();
        }
    }
}

#[test]
fn csr_reuses_existing_p256_pkcs8_and_rejects_invalid_keys() {
    let existing = ready_identity().private_key;
    let (reused, csr) = certificate::request_with_key("t0.test", Some(&existing)).unwrap();
    assert!(reused == existing);
    let key = rcgen::KeyPair::from_pem(&existing).unwrap();
    assert_eq!(verified_csr(&csr).unwrap().public_key.0, rcgen::PublicKeyData::der_bytes(&key));
    let unsupported = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap().serialize_pem();
    for invalid in ["invalid PEM", "-----BEGIN PRIVATE KEY-----\nAA==\n-----END PRIVATE KEY-----", &unsupported] {
        assert!(certificate::request_with_key("t0.test", Some(invalid)).is_err());
    }
}

#[test]
fn proxy_selection_respects_precedence_ports_cidr_and_redaction() {
    let env = BTreeMap::from([
        ("HTTPS_PROXY", "http://upper:secret@proxy.test:8080"),
        ("https_proxy", "http://lower.test:8080"),
        ("ALL_PROXY", "socks5://fallback.test"),
        ("NO_PROXY", ".internal.test,10.0.0.0/8,[::1]:443"),
    ]);
    let config = ProxyConfig::from_vars(|name| env.get(name).map(|value| (*value).into()));
    assert_eq!(config.selected(&url("wss://api.test")).unwrap().unwrap().host_str(), Some("proxy.test"));
    for destination in ["https://sub.internal.test", "https://10.2.3.4", "https://[::1]"] {
        assert!(config.selected(&url(destination)).unwrap().is_none());
    }
    assert!(config.selected(&url("https://[::1]:8443")).unwrap().is_some());
    assert!(proxy::bypasses(&url("https://[2001:db8::5]"), "2001:db8::/32"));
    assert!(proxy::bypasses(&url("https://[::1]"), "0:0:0:0:0:0:0:1"));
    assert!(!proxy::bypasses(&url("https://notinternal.test"), "internal.test"));
    let error = ProxyConfig::explicit("socks5://private:secret@proxy.test").err().unwrap().to_string();
    assert!(error.contains("unsupported proxy scheme"));
    assert!(!error.contains("private") && !error.contains("secret"));
}

#[test]
fn api_retry_windows_are_bounded() {
    assert_eq!(crate::api::retry_delay(0, Some("120")), Duration::from_secs(8));
    assert_eq!(crate::api::retry_delay(0, Some("0")), Duration::ZERO);
    for attempt in 0..8 {
        let delay = crate::api::retry_delay(attempt, Some("not-seconds"));
        let cap = (250_u64 * (1 << attempt)).min(8000);
        assert!((Duration::from_millis(cap / 2)..=Duration::from_millis(cap)).contains(&delay));
    }
}

#[tokio::test]
async fn storage_preserves_default_profile_layout_pending_and_private_modes() {
    let temp = opencode_util::temp::tempdir().unwrap();
    let storage = Storage::new(temp.path().join("opentunnel/default"));
    assert!(storage.load().await.unwrap().is_none());
    let (private_key, csr) = certificate::request("t0.test").unwrap();
    storage
        .save_pending(&Pending {
            id: "t0".into(),
            hostname: "t0.test".into(),
            token: "synthetic-token".into(),
            private_key,
            csr,
        })
        .await
        .unwrap();
    let pending = storage.load_pending().await.unwrap().unwrap();
    assert_eq!(pending.token, "synthetic-token");
    assert!(storage.load().await.unwrap().is_none());
    let identity = ready_identity();
    storage.save(&identity).await.unwrap();
    assert!(storage.load_pending().await.unwrap().is_none());
    let loaded = storage.load().await.unwrap().unwrap();
    assert_eq!(loaded.certificate, identity.certificate);
    assert_eq!(loaded.chain, "");
    let metadata: Value =
        serde_json::from_str(&tokio::fs::read_to_string(storage.root().join("tunnel.json")).await.unwrap()).unwrap();
    assert_eq!(metadata, json!({"id":"t0", "hostname":"t0.test", "certificateExpiry":"2099-01-01T00:00:00.000Z"}));
    assert_eq!(tokio::fs::read_to_string(storage.root().join("token")).await.unwrap(), "synthetic-token\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(tokio::fs::metadata(storage.root()).await.unwrap().permissions().mode() & 0o777, 0o700);
        for name in ["token", "private-key.pem", "certificate.pem", "chain.pem", "tunnel.json"] {
            assert_eq!(
                tokio::fs::metadata(storage.root().join(name)).await.unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
    tokio::fs::remove_file(storage.root().join("token")).await.unwrap();
    assert!(storage.load().await.is_err());
}

struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Value,
}

async fn request<T: AsyncRead + Unpin>(stream: &mut T) -> Request {
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        assert!(header.len() < 16384);
        header.push(stream.read_u8().await.unwrap());
    }
    let text = String::from_utf8(header).unwrap();
    let mut lines = text.split("\r\n");
    let first = lines.next().unwrap().split_whitespace().collect::<Vec<_>>();
    let headers: BTreeMap<String, String> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().into()))
        .collect();
    let length = headers.get("content-length").and_then(|value| value.parse().ok()).unwrap_or(0);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.unwrap();
    Request {
        method: first[0].into(),
        path: first[1].into(),
        headers,
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
    }
}

async fn response<T: AsyncWrite + Unpin>(stream: &mut T, status: u16, body: Value) {
    let body = body.to_string();
    let header = format!(
        "HTTP/1.1 {status} Fixture\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await.unwrap();
    stream.write_all(body.as_bytes()).await.unwrap();
    stream.shutdown().await.unwrap();
}

async fn websocket<T: AsyncRead + AsyncWrite + Unpin>(
    mut stream: T,
    request: &Request,
) -> tokio_tungstenite::WebSocketStream<T> {
    assert_eq!(request.headers.get("sec-websocket-protocol").map(String::as_str), Some("opentunnel"));
    let accept =
        tokio_tungstenite::tungstenite::handshake::derive_accept_key(request.headers["sec-websocket-key"].as_bytes());
    stream.write_all(format!("HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-protocol: opentunnel\r\nsec-websocket-accept: {accept}\r\n\r\n").as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    tokio_tungstenite::WebSocketStream::from_raw_socket(
        stream,
        tokio_tungstenite::tungstenite::protocol::Role::Server,
        None,
    )
    .await
}

async fn control<T: AsyncRead + AsyncWrite + Unpin>(socket: &mut tokio_tungstenite::WebSocketStream<T>) -> Value {
    loop {
        match socket.next().await.unwrap().unwrap() {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Ping(payload) => socket.send(Message::Pong(payload)).await.unwrap(),
            other => panic!("expected JSON control, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn api_creation_issues_verified_csr_and_commits_identity() {
    let temp = opencode_util::temp::tempdir().unwrap();
    let storage = Storage::new(temp.path().join("default"));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = url(&format!("http://{}", listener.local_addr().unwrap()));
    let api = Api::new(base, storage.clone(), ProxyConfig::direct()).unwrap();
    let fixture = tokio::spawn(async move {
        let (issuer, _) = issuer();
        let mut certificate = None;
        let mut seen = Vec::new();
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = request(&mut stream).await;
            assert_eq!(request.headers.get("user-agent").map(String::as_str), Some("opentunnel-sdk/0.6.1"));
            seen.push((request.method.clone(), request.path.clone()));
            match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/api/tunnel") => {
                    assert_eq!(request.body, json!({}));
                    assert!(!request.headers.contains_key("authorization"));
                    response(&mut stream, 201, json!({"tunnel":{"id":"t0", "hostname":"t0.test", "state":"offline"}, "token":"synthetic-token"})).await;
                }
                ("POST", "/api/tunnel/t0/certificate") => {
                    assert_eq!(request.headers["authorization"], "Bearer synthetic-token");
                    let csr = verified_csr(request.body["csr"].as_str().unwrap()).unwrap();
                    certificate = Some(csr.signed_by(&issuer).unwrap().pem());
                    response(&mut stream, 202, json!({"id":"cert0", "state":{"type":"issuing"}})).await;
                }
                ("GET", "/api/tunnel/t0/certificate") => {
                    assert_eq!(request.headers["authorization"], "Bearer synthetic-token");
                    response(&mut stream, 200, json!({"id":"cert0", "state":{"type":"ready", "certificate":certificate, "chain":"", "expiry":"2099-01-01T00:00:00.000Z"}})).await;
                }
                _ => panic!("unexpected API request"),
            }
        }
        seen
    });
    let identity = tokio::time::timeout(Duration::from_secs(10), api.ensure()).await.unwrap().unwrap();
    assert_eq!(identity.hostname, "t0.test");
    certificate::config(&identity).unwrap();
    assert!(storage.load_pending().await.unwrap().is_none());
    assert_eq!(fixture.await.unwrap().len(), 3);
}

#[tokio::test]
async fn pending_resume_accepts_in_progress_without_creating_another_tunnel() {
    let temp = opencode_util::temp::tempdir().unwrap();
    let storage = Storage::new(temp.path().join("default"));
    let (private_key, csr) = certificate::request("t0.test").unwrap();
    let (issuer, _) = issuer();
    let certificate = verified_csr(&csr).unwrap().signed_by(&issuer).unwrap().pem();
    storage
        .save_pending(&Pending {
            id: "t0".into(),
            hostname: "t0.test".into(),
            token: "synthetic-token".into(),
            private_key,
            csr: csr.clone(),
        })
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api =
        Api::new(url(&format!("http://{}", listener.local_addr().unwrap())), storage.clone(), ProxyConfig::direct())
            .unwrap();
    let fixture = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let received = request(&mut stream).await;
        assert_eq!(received.method, "POST");
        assert_eq!(received.path, "/api/tunnel/t0/certificate");
        assert_eq!(received.body["csr"], csr);
        response(
            &mut stream,
            409,
            json!({"_tag":"CertificateInProgressError", "message":"Already issuing", "tunnelID":"t0"}),
        )
        .await;
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(request(&mut stream).await.method, "GET");
        response(&mut stream, 200, json!({"id":"cert0", "state":{"type":"ready", "certificate":certificate, "chain":"", "expiry":"2099-01-01T00:00:00.000Z"}})).await;
    });
    let resumed = tokio::time::timeout(Duration::from_secs(10), api.ensure()).await.unwrap().unwrap();
    assert_eq!(resumed.id, "t0");
    assert!(storage.load_pending().await.unwrap().is_none());
    fixture.await.unwrap();
}

#[tokio::test]
async fn failed_issuance_preserves_pending_and_does_not_publish_an_identity() {
    let temp = opencode_util::temp::tempdir().unwrap();
    let storage = Storage::new(temp.path().join("default"));
    let (private_key, csr) = certificate::request("t0.test").unwrap();
    storage
        .save_pending(&Pending {
            id: "t0".into(),
            hostname: "t0.test".into(),
            token: "synthetic-token".into(),
            private_key,
            csr,
        })
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api =
        Api::new(url(&format!("http://{}", listener.local_addr().unwrap())), storage.clone(), ProxyConfig::direct())
            .unwrap();
    let fixture = tokio::spawn(async move {
        for state in [json!({"type":"issuing"}), json!({"type":"failed", "reason":"fixture refusal"})] {
            let (mut stream, _) = listener.accept().await.unwrap();
            request(&mut stream).await;
            response(&mut stream, 200, json!({"id":"cert0", "state":state})).await;
        }
    });
    let result = tokio::time::timeout(Duration::from_secs(10), api.ensure()).await.unwrap();
    assert!(matches!(result, Err(Error::Fatal(_))));
    assert!(storage.load().await.unwrap().is_none());
    assert!(storage.load_pending().await.unwrap().is_some());
    fixture.await.unwrap();
}

#[tokio::test]
async fn bridge_decrypts_visitor_tls_to_tcp_and_clears_url_on_shutdown() {
    let temp = opencode_util::temp::tempdir().unwrap();
    let storage = Storage::new(temp.path().join("default"));
    let identity = ready_identity();
    storage.save(&identity).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let options = Options {
        api: url(&format!("http://{}", listener.local_addr().unwrap())),
        storage,
        proxy: ProxyConfig::direct(),
    };
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = upstream.local_addr().unwrap().to_string();
    let local = tokio::spawn(async move {
        let (mut stream, _) = upstream.accept().await.unwrap();
        let mut data = [0; 12];
        stream.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"visitor data");
        stream.write_all(b"local reply").await.unwrap();
        stream.shutdown().await.unwrap();
    });
    let (finished, complete) = oneshot::channel();
    let relay = tokio::spawn(async move {
        let mut requests = tokio::task::JoinSet::new();
        let identity = Arc::new(identity);
        let finish = Arc::new(Mutex::new(Some(finished)));
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let identity = identity.clone();
            let finish = finish.clone();
            requests.spawn(async move {
                let request = request(&mut stream).await;
                if !request.path.ends_with("/connect") {
                    response(&mut stream, 200, json!({"id":"cert0", "state":{"type":"ready", "certificate":identity.certificate, "chain":"", "expiry":identity.certificate_expiry}})).await;
                    return;
                }
                let mut socket = websocket(stream, &request).await;
                let attach = control(&mut socket).await;
                assert_eq!(attach["token"], "synthetic-token");
                assert_eq!(attach["routes"], json!(["secret"]));
                assert_eq!(attach["client"], json!({"version":"0.1.0", "max_conns":256}));
                socket.send(Message::Text(json!({"type":"attached", "session":"fixture", "routes":["secret"], "heartbeat_ms":15000, "idle_timeout_ms":45000}).to_string().into())).await.unwrap();
                socket.send(Message::Text(json!({"type":"open", "conn":7, "peer":"192.0.2.1:4321", "sni":"secret.t0.test", "alpn":"http/1.1"}).to_string().into())).await.unwrap();
                let (raw, mut forwarded) = tokio::io::duplex(65536);
                let mut roots = rustls::RootCertStore::empty();
                use rustls::pki_types::pem::PemObject;
                roots.add(rustls::pki_types::CertificateDer::from_pem_slice(identity.certificate.as_bytes()).unwrap()).unwrap();
                let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                    .with_safe_default_protocol_versions().unwrap().with_root_certificates(roots).with_no_client_auth();
                let visitor = tokio::spawn(async move {
                    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
                    let mut stream = connector.connect("secret.t0.test".try_into().unwrap(), raw).await.unwrap();
                    stream.write_all(b"visitor data").await.unwrap();
                    let mut reply = [0; 11];
                    stream.read_exact(&mut reply).await.unwrap();
                    assert_eq!(&reply, b"local reply");
                    stream.shutdown().await.unwrap();
                });
                let mut bytes = [0; 32768];
                loop {
                    tokio::select! {
                        count = forwarded.read(&mut bytes) => {
                            let count = count.unwrap();
                            if count == 0 { break; }
                            socket.send(Message::Binary(protocol::data_frame(7, &bytes[..count]).into())).await.unwrap();
                        }
                        frame = socket.next() => {
                            match frame.unwrap().unwrap() {
                                Message::Binary(data) => {
                                    assert_eq!(&data[..4], &7_u32.to_be_bytes());
                                    forwarded.write_all(&data[4..]).await.unwrap();
                                }
                                Message::Text(text) => {
                                    let control: Value = serde_json::from_str(&text).unwrap();
                                    if control["type"] == "end" { forwarded.shutdown().await.unwrap(); }
                                    assert_ne!(control["type"], "reset");
                                }
                                Message::Close(_) => return,
                                _ => {}
                            }
                        }
                    }
                    if visitor.is_finished() { break; }
                }
                visitor.await.unwrap();
                if let Some(finish) = finish.lock().unwrap().take() { let _ = finish.send(()); }
                while let Some(frame) = socket.next().await {
                    if matches!(frame, Ok(Message::Close(_))) { break; }
                }
            });
        }
    });
    let urls = Arc::new(RwLock::new(None));
    let tunnel = Tunnel::start(options, "secret".into(), target, urls.clone()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), complete).await.unwrap().unwrap();
    assert_eq!(urls.read().unwrap().as_deref(), Some("https://secret.t0.test"));
    tokio::time::timeout(Duration::from_secs(5), tunnel.close()).await.unwrap();
    assert!(urls.read().unwrap().is_none());
    local.await.unwrap();
    relay.abort();
    let _ = relay.await;
}

#[tokio::test]
async fn websocket_uses_http_connect_and_proxy_basic_auth() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ProxyConfig::explicit(&format!("http://user:p%40ss@{}", listener.local_addr().unwrap())).unwrap();
    let fixture = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let connect = request(&mut stream).await;
        assert_eq!(connect.method, "CONNECT");
        assert_eq!(connect.path, "bridge.test:80");
        use base64::Engine;
        assert_eq!(
            connect.headers["proxy-authorization"],
            format!("Basic {}", base64::engine::general_purpose::STANDARD.encode("user:p@ss"))
        );
        stream.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await.unwrap();
        let upgrade = request(&mut stream).await;
        assert_eq!(upgrade.path, "/api/tunnel/t0/connect");
        let mut socket = websocket(stream, &upgrade).await;
        assert_eq!(socket.next().await.unwrap().unwrap(), Message::Text("fixture".into()));
    });
    let mut socket =
        tokio::time::timeout(Duration::from_secs(5), config.connect(&url("ws://bridge.test/api/tunnel/t0/connect")))
            .await
            .unwrap()
            .unwrap();
    socket.send(Message::Text("fixture".into())).await.unwrap();
    fixture.await.unwrap();
}

#[tokio::test]
async fn certificate_refresh_reuses_key_and_commits_new_leaf() {
    let temp = opencode_util::temp::tempdir().unwrap();
    let storage = Storage::new(temp.path().join("default"));
    let identity = ready_identity();
    storage.save(&identity).await.unwrap();
    let key = rcgen::KeyPair::from_pem(&identity.private_key).unwrap();
    let mut params = rcgen::CertificateParams::new(vec!["t0.test".into(), "*.t0.test".into()]).unwrap();
    params.serial_number = Some(42_u64.into());
    let certificate = params.self_signed(&key).unwrap().pem();
    let expected = certificate.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api =
        Api::new(url(&format!("http://{}", listener.local_addr().unwrap())), storage.clone(), ProxyConfig::direct())
            .unwrap();
    let fixture = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let received = request(&mut stream).await;
        assert_eq!(received.method, "GET");
        assert_eq!(received.headers["authorization"], "Bearer synthetic-token");
        response(&mut stream, 200, json!({"id":"cert0", "state":{"type":"ready", "certificate":certificate, "chain":"", "expiry":"2099-03-01T00:00:00Z"}})).await;
    });
    let renewed = tokio::time::timeout(Duration::from_secs(5), api.renewed(&identity)).await.unwrap().unwrap().unwrap();
    assert_eq!(renewed.private_key, identity.private_key);
    assert_eq!(renewed.certificate, expected);
    let loaded = storage.load().await.unwrap().unwrap();
    assert_eq!(loaded.certificate_expiry, "2099-03-01T00:00:00.000Z");
    fixture.await.unwrap();
}

#[tokio::test]
async fn bridge_answers_heartbeat_rejects_unknown_route_reconnects_on_drain_and_stops_on_bad_token() {
    let temp = opencode_util::temp::tempdir().unwrap();
    let identity = ready_identity();
    let storage = Storage::new(temp.path().join("default"));
    storage.save(&identity).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api =
        Api::new(url(&format!("http://{}", listener.local_addr().unwrap())), storage, ProxyConfig::direct()).unwrap();
    let leaf = identity.certificate.clone();
    let fixture = tokio::spawn(async move {
        let mut connections = 0;
        while connections < 2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let received = request(&mut stream).await;
            if !received.path.ends_with("/connect") {
                response(&mut stream, 200, json!({"id":"cert0", "state":{"type":"ready", "certificate":leaf, "chain":"", "expiry":"2099-01-01T00:00:00Z"}})).await;
                continue;
            }
            connections += 1;
            let mut socket = websocket(stream, &received).await;
            assert_eq!(control(&mut socket).await["routes"], json!(["secret"]));
            if connections == 2 {
                socket
                    .send(Message::Text(json!({"type":"attach_error", "code":"bad_token"}).to_string().into()))
                    .await
                    .unwrap();
                break;
            }
            socket.send(Message::Text(json!({"type":"attached", "session":"first", "routes":["secret"], "heartbeat_ms":1000, "idle_timeout_ms":5000}).to_string().into())).await.unwrap();
            socket.send(Message::Text(json!({"type":"ping", "time_sent":1234}).to_string().into())).await.unwrap();
            assert_eq!(control(&mut socket).await, json!({"type":"pong", "time_sent":1234.0}));
            socket
                .send(Message::Text(
                    json!({"type":"open", "conn":10, "peer":"192.0.2.1:1", "sni":"unknown.t0.test", "alpn":""})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            assert_eq!(control(&mut socket).await, json!({"type":"reset", "conn":10, "code":"unknown_route"}));
            socket
                .send(Message::Text(json!({"type":"drain", "reason":"fixture restart"}).to_string().into()))
                .await
                .unwrap();
        }
    });
    let routes = BTreeMap::from([("secret".to_owned(), protocol::Target::parse("127.0.0.1:9").unwrap())]);
    let urls = Arc::new(RwLock::new(None));
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        crate::bridge::run(&api, identity, &routes, &urls, &crate::Cancel::new()),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Attach(code)) if code == "bad_token"));
    // The outer service owns clearing URL publication, and intentionally holds it across reconnects.
    assert_eq!(urls.read().unwrap().as_deref(), Some("https://secret.t0.test"));
    fixture.await.unwrap();
}

#[tokio::test]
async fn ensure_deadline_is_five_minutes_for_a_stalled_local_api() {
    // Only the response stalls; real loopback setup completes before the clock is paused.
    let temp = opencode_util::temp::tempdir().unwrap();
    let storage = Storage::new(temp.path().join("default"));
    let (private_key, csr) = certificate::request("t0.test").unwrap();
    storage
        .save_pending(&Pending {
            id: "t0".into(),
            hostname: "t0.test".into(),
            token: "synthetic-token".into(),
            private_key,
            csr,
        })
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api =
        Api::new(url(&format!("http://{}", listener.local_addr().unwrap())), storage.clone(), ProxyConfig::direct())
            .unwrap();
    let task = tokio::spawn(async move { api.ensure().await });
    // Accept establishes that the real request began; the peer deliberately never replies.
    let (stream, _) = listener.accept().await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(301)).await;
    assert!(matches!(task.await.unwrap(), Err(Error::Timeout)));
    assert!(storage.load_pending().await.unwrap().is_some());
    assert!(storage.load().await.unwrap().is_none());
    drop(stream);
}

#[tokio::test]
async fn secure_websocket_uses_verified_tls_inside_verified_https_proxy() {
    let (issuer, root) = issuer();
    let server_config = |name: &str| {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
        let leaf = params.signed_by(&key, &issuer).unwrap();
        certificate::config(&Identity {
            private_key: key.serialize_pem(),
            certificate: leaf.pem(),
            chain: String::new(),
            ..ready_identity()
        })
        .unwrap()
    };
    let proxy_acceptor = tokio_rustls::TlsAcceptor::from(server_config("127.0.0.1"));
    let bridge_acceptor = tokio_rustls::TlsAcceptor::from(server_config("bridge.test"));
    let mut roots = rustls::RootCertStore::empty();
    roots.add(root).unwrap();
    let trust = Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy =
        ProxyConfig::explicit(&format!("https://{}", listener.local_addr().unwrap())).unwrap().with_tls_config(trust);
    let fixture = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut outer_tls = proxy_acceptor.accept(stream).await.unwrap();
        let connect = request(&mut outer_tls).await;
        assert_eq!((connect.method.as_str(), connect.path.as_str()), ("CONNECT", "bridge.test:443"));
        outer_tls.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await.unwrap();
        outer_tls.flush().await.unwrap();
        let mut inner_tls = bridge_acceptor.accept(outer_tls).await.unwrap();
        let upgrade = request(&mut inner_tls).await;
        let mut socket = websocket(inner_tls, &upgrade).await;
        assert_eq!(socket.next().await.unwrap().unwrap(), Message::Text("nested TLS".into()));
    });
    let mut socket =
        tokio::time::timeout(Duration::from_secs(10), proxy.connect(&url("wss://bridge.test/api/tunnel/t0/connect")))
            .await
            .unwrap()
            .unwrap();
    socket.send(Message::Text("nested TLS".into())).await.unwrap();
    fixture.await.unwrap();
}
