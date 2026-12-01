//! PEM parsing shared by ACM and IAM server certificates.
use crate::Error;
use serde_json::Value;
use tokio_rustls::rustls::{
    self,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
pub(crate) fn certificates(pem: &str) -> Result<Vec<CertificateDer<'static>>, Error> {
    let certs = CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("Invalid PEM certificate"))?;
    if certs.is_empty() {
        return Err(invalid("Missing PEM certificate"));
    }
    Ok(certs)
}
/// Parse and match the private key to its leaf certificate. The chain is in TLS order.
pub fn certified_key(material: &Value) -> Result<rustls::sign::CertifiedKey, Error> {
    let mut certs = certificates(required(material, "Certificate")?)?;
    if let Some(chain) = material["CertificateChain"].as_str() {
        certs.extend(certificates(chain)?)
    }
    let key = PrivateKeyDer::from_pem_slice(required(material, "PrivateKey")?.as_bytes())
        .map_err(|_| invalid("Invalid or encrypted private key"))?;
    let provider = rustls::crypto::ring::default_provider();
    let key = provider
        .key_provider
        .load_private_key(key)
        .map_err(|_| invalid("Invalid private key"))?;
    let key = rustls::sign::CertifiedKey::new(certs, key);
    key.keys_match()
        .map_err(|_| invalid("Certificate and private key do not match"))?;
    Ok(key)
}
