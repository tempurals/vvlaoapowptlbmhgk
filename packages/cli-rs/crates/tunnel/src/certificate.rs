use std::sync::Arc;

use base64::Engine;
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair};
use rustls::pki_types::pem::PemObject;

use crate::Error;
use crate::storage::Identity;

pub(crate) fn request(hostname: &str) -> Result<(String, String), Error> {
    request_with_key(hostname, None)
}

pub(crate) fn request_with_key(hostname: &str, private_key: Option<&str>) -> Result<(String, String), Error> {
    crate::protocol::validate_hostname(hostname)?;
    let rng = SystemRandom::new();
    let invalid_key = || Error::Invalid("Failed to load or generate certificate key".into());
    let pkcs8 = match private_key {
        Some(pem) => rustls::pki_types::PrivatePkcs8KeyDer::from_pem_slice(pem.as_bytes())
            .map_err(|_| invalid_key())?
            .secret_pkcs8_der()
            .to_vec(),
        None => EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
            .map_err(|_| invalid_key())?
            .as_ref()
            .to_vec(),
    };
    let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &pkcs8, &rng).map_err(|_| invalid_key())?;

    // PKCS#10 generation only: ring owns key parsing, randomness, and ECDSA/SHA-256.
    // Name ::= SEQUENCE { SET { SEQUENCE { commonName, UTF8String } } }.
    let common_name = der(0x30, &[der(0x06, &[0x55, 0x04, 0x03]), der(0x0c, hostname.as_bytes())].concat());
    let subject = der(0x30, &der(0x31, &common_name));
    // SubjectPublicKeyInfo: id-ecPublicKey, prime256v1, uncompressed SEC1 point.
    let algorithm = der(
        0x30,
        &[
            der(0x06, &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]),
            der(0x06, &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07]),
        ]
        .concat(),
    );
    let point = der(0x03, &[&[0][..], key.public_key().as_ref()].concat());
    let public_key = der(0x30, &[algorithm, point].concat());
    // extensionRequest SET { Extensions { subjectAltName OCTET STRING { GeneralNames } } }.
    let names = der(0x30, &[der(0x82, hostname.as_bytes()), der(0x82, format!("*.{hostname}").as_bytes())].concat());
    let extension = der(0x30, &[der(0x06, &[0x55, 0x1d, 0x11]), der(0x04, &names)].concat());
    let attribute = der(
        0x30,
        &[der(0x06, &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x09, 0x0e]), der(0x31, &der(0x30, &extension))]
            .concat(),
    );
    let attributes = der(0xa0, &attribute);
    let info = der(0x30, &[der(0x02, &[0]), subject, public_key, attributes].concat());
    let signature =
        key.sign(&rng, &info).map_err(|_| Error::Invalid("Failed to generate certificate request".into()))?;
    // ecdsa-with-SHA256 has absent parameters; signature BIT STRING has zero unused bits.
    let algorithm = der(0x30, &der(0x06, &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02]));
    let csr = der(0x30, &[info, algorithm, der(0x03, &[&[0][..], signature.as_ref()].concat())].concat());
    let private_key = private_key.map(str::to_owned).unwrap_or_else(|| pem("PRIVATE KEY", &pkcs8));
    Ok((private_key, pem("CERTIFICATE REQUEST", &csr)))
}

/// Encode a DER value. Lengths are minimal, including the long form for DNS names over 127 bytes.
fn der(tag: u8, value: &[u8]) -> Vec<u8> {
    let mut encoded = vec![tag];
    if value.len() < 128 {
        encoded.push(value.len() as u8);
    } else {
        let length = value.len().to_be_bytes();
        let first = length.iter().position(|byte| *byte != 0).unwrap_or(length.len() - 1);
        let length = &length[first..];
        encoded.push(0x80 | length.len() as u8);
        encoded.extend_from_slice(length);
    }
    encoded.extend_from_slice(value);
    encoded
}

fn pem(label: &str, value: &[u8]) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(value);
    let mut pem = format!("-----BEGIN {label}-----\n");
    for start in (0..encoded.len()).step_by(64) {
        pem.push_str(&encoded[start..(start + 64).min(encoded.len())]);
        pem.push('\n');
    }
    pem.push_str(&format!("-----END {label}-----\n"));
    pem
}

pub(crate) fn config(identity: &Identity) -> Result<Arc<rustls::ServerConfig>, Error> {
    let pem = format!("{}\n{}", identity.certificate, identity.chain);
    let chain = rustls::pki_types::CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| Error::Fatal("Invalid tunnel certificate chain".into()))?;
    let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(identity.private_key.as_bytes())
        .map_err(|_| Error::Fatal("Invalid tunnel private key".into()))?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::Fatal("No supported tunnel TLS versions".into()))?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(|_| Error::Fatal("Tunnel certificate and private key do not match".into()))?;
    // The SDK doesn't negotiate ALPN on visitor TLS. In particular, don't advertise HTTP/2 to a HTTP/1 target.
    Ok(Arc::new(config))
}
