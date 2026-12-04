//! Webhook credentials and signatures; failures never quote supplied secrets.
use super::config;
use base64::{
    Engine,
    engine::{
        DecodePaddingMode,
        general_purpose::{GeneralPurpose, GeneralPurposeConfig},
    },
};
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;
use std::collections::BTreeMap;
use subtle::ConstantTimeEq;
pub(super) fn equal(left: &[u8], right: &[u8]) -> bool {
    bool::from(left.ct_eq(right))
}
pub(super) fn base64(value: &str) -> Option<Vec<u8>> {
    GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    )
    .decode(value)
    .ok()
}
fn field<'a>(headers: &'a BTreeMap<String, String>, config: &Value, name: &str) -> Option<&'a str> {
    headers
        .get(&config[name].as_str()?.to_ascii_lowercase())
        .map(String::as_str)
}
pub(super) fn allows(
    config: &Value,
    secret: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    let auth = &config["AuthConfiguration"];
    if let Some(config) = auth.get(config::STATIC) {
        return field(headers, config, "TokenHttpHeader")
            .is_some_and(|value| equal(value.as_bytes(), secret.as_bytes()));
    }
    if auth.get(config::BASIC).is_some() {
        let Some(value) = headers.get("authorization") else {
            return false;
        };
        if !value
            .get(..6)
            .is_some_and(|s| s.eq_ignore_ascii_case("Basic "))
        {
            return false;
        }
        let Some(bytes) = base64(&value[6..]) else {
            return false;
        };
        let credentials = String::from_utf8_lossy(&bytes);
        let Some((username, password)) = credentials.split_once(':') else {
            return false;
        };
        let Ok(stored) = serde_json::from_str::<Value>(secret) else {
            return false;
        };
        let (Some(user), Some(pass)) = (stored["username"].as_str(), stored["password"].as_str())
        else {
            return false;
        };
        return equal(username.as_bytes(), user.as_bytes())
            & equal(password.as_bytes(), pass.as_bytes());
    }
    let Some(config) = auth.get(config::HMAC) else {
        return false;
    };
    let Some(signature) = field(headers, config, "SignatureHttpHeader") else {
        return false;
    };
    let timestamp_header = config["TimestampHttpHeader"].as_str();
    let signature_prefix = config["SignaturePrefix"].as_str();
    let timestamp_prefix = config["TimestampPrefix"].as_str();
    let parts: Vec<_> = match config["Delimiter"].as_str().filter(|v| !v.is_empty()) {
        Some(delimiter) => signature.split(delimiter).collect(),
        None => vec![signature],
    };
    let shared = timestamp_header.is_some_and(|h| {
        config["SignatureHttpHeader"]
            .as_str()
            .is_some_and(|s| h.eq_ignore_ascii_case(s))
    });
    let mut timestamp = None;
    let mut signatures = Vec::new();
    for part in parts {
        if shared && timestamp.is_none() && timestamp_prefix.is_some_and(|p| part.starts_with(p)) {
            timestamp = part.strip_prefix(timestamp_prefix.unwrap());
        } else if let Some(prefix) = signature_prefix {
            if let Some(value) = part.strip_prefix(prefix) {
                signatures.push(value);
            }
        } else if !shared {
            signatures.push(part);
        }
    }
    if timestamp_header.is_some() && !shared {
        timestamp = field(headers, config, "TimestampHttpHeader");
        if let Some(prefix) = timestamp_prefix {
            timestamp = timestamp.and_then(|v| v.strip_prefix(prefix));
        }
    }
    if signatures.is_empty() {
        return false;
    }
    if timestamp_header.is_some() {
        let Some(time) = timestamp.and_then(instant) else {
            return false;
        };
        let tolerance = config["TimestampToleranceInSeconds"]
            .as_i64()
            .unwrap_or(300);
        if now.signed_duration_since(time).abs() > chrono::Duration::seconds(tolerance) {
            return false;
        }
    }
    let mut message = Vec::new();
    match config["SignedMessageComposition"]
        .as_str()
        .unwrap_or("BODY")
    {
        "MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY" => {
            let (Some(id), Some(time)) = (field(headers, config, "MessageIdHttpHeader"), timestamp)
            else {
                return false;
            };
            if id.contains('.') {
                return false;
            }
            message.extend_from_slice(id.as_bytes());
            message.push(b'.');
            message.extend_from_slice(time.as_bytes());
            message.push(b'.');
        }
        "TIMESTAMP_DOT_BODY" => {
            let Some(time) = timestamp else { return false };
            message.extend_from_slice(time.as_bytes());
            message.push(b'.');
        }
        _ => {}
    }
    message.extend_from_slice(body);
    let key = if config["SecretEncoding"] == "BASE64" {
        let Some(key) = base64(secret) else {
            return false;
        };
        key
    } else {
        secret.as_bytes().to_vec()
    };
    if key.is_empty() {
        return false;
    }
    let expected = if config["Algorithm"] == "SHA1" {
        let mut mac =
            Hmac::<sha1::Sha1>::new_from_slice(&key).expect("HMAC accepts any nonempty key");
        mac.update(&message);
        mac.finalize().into_bytes().to_vec()
    } else {
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).expect("HMAC accepts any nonempty key");
        mac.update(&message);
        mac.finalize().into_bytes().to_vec()
    };
    let mut matched = false;
    for signature in signatures {
        let decoded = if config["Encoding"] == "BASE64" {
            base64(signature)
        } else {
            hex(signature)
        };
        matched |= decoded.is_some_and(|v| equal(&expected, &v));
    }
    matched
}
fn instant(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        chrono::DateTime::from_timestamp(value.parse().ok()?, 0)
    } else {
        chrono::DateTime::parse_from_rfc3339(value)
            .ok()
            .map(|v| v.with_timezone(&chrono::Utc))
    }
}
fn hex(value: &str) -> Option<Vec<u8>> {
    if value.len() % 2 != 0 {
        return None;
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|part| {
            let a = (part[0] as char).to_digit(16)?;
            let b = (part[1] as char).to_digit(16)?;
            Some((a * 16 + b) as u8)
        })
        .collect()
}
