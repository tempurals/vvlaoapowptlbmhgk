//! Request-body compression and mutual-TLS client certificates, from merged provider settings.
//!
//! `encoding` compresses a JSON body the way the TypeScript `jsonPost` does: `gzip`, `zstd`, or `none`. Compression is
//! an optimization, so a failure sends the plain body instead of failing the request. `tls` presents a client
//! certificate for gateways that require mutual TLS; its `cert`/`key` are PEM text or `{file:path}`, and an empty or
//! unreadable value leaves the client unauthenticated rather than breaking every request.

use serde_json::Value;

/// A request body ready to send: the bytes, and the `content-encoding` header when they are compressed.
pub struct Encoded {
    pub body: Vec<u8>,
    pub encoding: Option<&'static str>,
}

/// Compresses `body` as `settings.encoding` asks. `none`, an unknown value, or a compression failure leaves it plain.
pub fn encode(settings: &Value, body: Vec<u8>) -> Encoded {
    match settings.get("encoding").and_then(Value::as_str) {
        Some("gzip") => match gzip(&body) {
            Some(compressed) => Encoded { body: compressed, encoding: Some("gzip") },
            None => Encoded { body, encoding: None },
        },
        Some("zstd") => match zstd(&body) {
            Some(compressed) => Encoded { body: compressed, encoding: Some("zstd") },
            None => Encoded { body, encoding: None },
        },
        _ => Encoded { body, encoding: None },
    }
}

/// gzip at the default level, or level 1 above 2 MiB where the client trades ratio for speed.
fn gzip(body: &[u8]) -> Option<Vec<u8>> {
    use std::io::Write;
    let level = if body.len() > 2 * 1024 * 1024 { flate2::Compression::fast() } else { flate2::Compression::default() };
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), level);
    encoder.write_all(body).ok()?;
    encoder.finish().ok()
}

fn zstd(body: &[u8]) -> Option<Vec<u8>> {
    zstd::stream::encode_all(body, 0).ok()
}

/// The certificate and key PEM text, after `{file:path}` substitution. `None` when either is absent or empty.
pub fn identity_pem(settings: &Value) -> Option<(String, String)> {
    let tls = settings.get("tls")?;
    let cert = pem_value(tls.get("cert"))?;
    let key = pem_value(tls.get("key"))?;
    if cert.is_empty() || key.is_empty() {
        return None;
    }
    Some((cert, key))
}

/// One PEM setting: literal text, or `{file:path}` read from disk (`~` is the home directory). A missing file is
/// empty, which leaves the identity unset rather than failing the request.
fn pem_value(value: Option<&Value>) -> Option<String> {
    let value = value.and_then(Value::as_str)?;
    let Some(rest) = value.strip_prefix("{file:") else { return Some(value.to_string()) };
    let Some(path) = rest.strip_suffix('}') else { return Some(value.to_string()) };
    let expanded = match path.strip_prefix("~/") {
        Some(rest) => match std::env::var("HOME") {
            Ok(home) => std::path::PathBuf::from(home).join(rest),
            Err(_) => return Some(String::new()),
        },
        None => std::path::PathBuf::from(path),
    };
    std::fs::read_to_string(expanded).map(|text| text.trim().to_string()).ok().or(Some(String::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn gzip_and_zstd_round_trip_the_body_and_name_the_encoding() {
        let body = br#"{"model":"m","messages":[{"role":"user","content":"hello"}]}"#.to_vec();
        let plain = encode(&json!({}), body.clone());
        assert_eq!(plain.encoding, None);
        assert_eq!(plain.body, body);
        assert_eq!(encode(&json!({ "encoding": "none" }), body.clone()).encoding, None);
        assert_eq!(encode(&json!({ "encoding": "brotli" }), body.clone()).encoding, None);

        let gzipped = encode(&json!({ "encoding": "gzip" }), body.clone());
        assert_eq!(gzipped.encoding, Some("gzip"));
        assert_ne!(gzipped.body, body);
        let mut decoder = flate2::read::GzDecoder::new(&gzipped.body[..]);
        let mut decoded = Vec::new();
        std::io::Read::read_to_end(&mut decoder, &mut decoded).unwrap();
        assert_eq!(decoded, body);

        let compressed = encode(&json!({ "encoding": "zstd" }), body.clone());
        assert_eq!(compressed.encoding, Some("zstd"));
        assert_eq!(zstd::stream::decode_all(&compressed.body[..]).unwrap(), body);
    }

    #[test]
    fn the_encoding_header_rides_with_the_compressed_body() {
        let encoded = encode(&json!({ "encoding": "gzip" }), b"hello".to_vec());
        assert_eq!(encoded.encoding, Some("gzip"));
        assert_eq!(&encoded.body[..2], &[0x1f, 0x8b], "gzip's magic number");
        let encoded = encode(&json!({ "encoding": "zstd" }), b"hello".to_vec());
        assert_eq!(encoded.encoding, Some("zstd"));
        assert_eq!(&encoded.body[..4], &[0x28, 0xb5, 0x2f, 0xfd], "zstd's magic number");
    }

    /// The certificate really is presented: a TLS server that requires a client certificate completes the handshake
    /// only because `identity_pem` supplied one, and sees the certificate's subject it was issued for.
    #[tokio::test]
    async fn a_configured_identity_completes_a_mutual_tls_handshake() {
        use std::sync::Arc;
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params.distinguished_name.push(rcgen::DnType::CommonName, "test ca");
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);

        let server_key = rcgen::KeyPair::generate().unwrap();
        let mut server_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        server_params.distinguished_name.push(rcgen::DnType::CommonName, "localhost");
        let server = server_params.signed_by(&server_key, &issuer).unwrap();

        let client_key = rcgen::KeyPair::generate().unwrap();
        let mut client_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        client_params.distinguished_name.push(rcgen::DnType::CommonName, "gateway client");
        let client = client_params.signed_by(&client_key, &issuer).unwrap();

        // The server trusts the CA and demands a client certificate.
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots)).build().unwrap();
        let server_config =
            rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_client_cert_verifier(verifier)
                .with_single_cert(vec![server.der().clone()], server_key.serialize_der().try_into().unwrap())
                .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let subject = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let seen = subject.clone();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(stream).await.unwrap();
            let certificates = tls.get_ref().1.peer_certificates().map(<[_]>::to_vec).unwrap_or_default();
            *seen.lock().unwrap() =
                certificates.first().and_then(|der| x509_subject(der)).unwrap_or_else(|| "none".to_string());
            use tokio::io::AsyncWriteExt;
            let _ = tls.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok").await;
        });

        let directory = std::env::temp_dir().join(format!("mtls-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let cert_file = directory.join("client.pem");
        std::fs::write(&cert_file, client.pem()).unwrap();
        let key_file = directory.join("client.key");
        std::fs::write(&key_file, client_key.serialize_pem()).unwrap();
        let settings = json!({
            "tls": { "cert": format!("{{file:{}}}", cert_file.display()), "key": format!("{{file:{}}}", key_file.display()) }
        });
        let (cert, key) = identity_pem(&settings).unwrap();
        let client = opencode_api::transport::client_builder_with_identity_and_roots(&cert, &key, &[ca.der().to_vec()])
            .build()
            .unwrap();
        let response = opencode_api::transport::fetch(client.get(format!("https://localhost:{}/", address.port())))
            .await
            .unwrap_or_else(|error| panic!("handshake failed: {error}"));
        assert_eq!(response.status(), 200);
        assert!(subject.lock().unwrap().contains("gateway client"), "{}", subject.lock().unwrap());
        task.abort();
        let _ = std::fs::remove_dir_all(&directory);
    }

    /// The DER subject is a SEQUENCE of RDN SETs; the test only needs the CN string inside it, which DER stores as
    /// the same ASCII bytes.
    fn x509_subject(der: &[u8]) -> Option<String> {
        let needle = b"gateway client";
        der.windows(needle.len()).any(|window| window == needle).then(|| String::from_utf8_lossy(der).into_owned())
    }

    #[test]
    fn tls_settings_read_literal_and_file_pem_and_ignore_empty_values() {
        let directory = std::env::temp_dir().join(format!("identity-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let cert = directory.join("client.pem");
        std::fs::write(&cert, "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n").unwrap();
        let settings = json!({
            "tls": {
                "cert": format!("{{file:{}}}", cert.display()),
                "key": "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----"
            }
        });
        let (read_cert, key) = identity_pem(&settings).unwrap();
        assert_eq!(read_cert, "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----");
        assert!(key.starts_with("-----BEGIN PRIVATE KEY-----"));
        assert!(identity_pem(&json!({ "tls": { "cert": "", "key": "k" } })).is_none());
        assert!(identity_pem(&json!({ "tls": { "cert": "{file:/nonexistent/cert.pem}", "key": "k" } })).is_none());
        assert!(identity_pem(&json!({})).is_none());
        let _ = std::fs::remove_dir_all(&directory);
    }
}
