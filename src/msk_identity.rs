//! Verify native-service SigV4 tokens at their IAM/STS owner without exporting secrets.
use crate::{Context, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use rusqlite::OptionalExtension;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io};

const FIELDS: &[&str] = &[
    "Action",
    "X-Amz-Algorithm",
    "X-Amz-Credential",
    "X-Amz-Date",
    "X-Amz-Expires",
    "X-Amz-SignedHeaders",
    "X-Amz-Signature",
    "X-Amz-Security-Token",
];

pub async fn verify(
    store: &Store,
    target: &Context,
    expected_host: &str,
    mechanism: &str,
    payload: &[u8],
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> io::Result<Value> {
    let cache = mechanism == "ELASTICACHE_IAM";
    let (host, fields) = if cache {
        let raw = std::str::from_utf8(payload).map_err(|_| denied())?;
        let url = url::Url::parse(&format!("http://{raw}")).map_err(|_| denied())?;
        if url.host_str() != Some(expected_host)
            || url.path() != "/"
            || url.fragment().is_some()
            || url.port().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(denied());
        }
        let mut fields = BTreeMap::new();
        for (key, value) in url.query_pairs() {
            if !(FIELDS.contains(&key.as_ref()) || matches!(key.as_ref(), "User" | "ResourceType"))
                || fields
                    .insert(key.into_owned(), value.into_owned())
                    .is_some()
            {
                return Err(denied());
            }
        }
        if fields.get("User").is_none_or(|s| s.is_empty())
            || fields
                .get("ResourceType")
                .is_some_and(|s| s != "ServerlessCache")
        {
            return Err(denied());
        }
        (expected_host.to_owned(), fields)
    } else if mechanism == "OAUTHBEARER" {
        // RFC 7628: accept no channel binding or alternate authorization identity.
        let text = std::str::from_utf8(payload).map_err(|_| denied())?;
        let rest = text.strip_prefix("n,,\x01").ok_or_else(denied)?;
        let mut bearer = None;
        if !rest.ends_with("\x01\x01") {
            return Err(denied());
        }
        for field in rest[..rest.len() - 2].split('\x01') {
            let (key, value) = field.split_once('=').ok_or_else(denied)?;
            if key == "auth" {
                if bearer
                    .replace(value.strip_prefix("Bearer ").ok_or_else(denied)?)
                    .is_some()
                {
                    return Err(denied());
                }
            } else if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphabetic()) {
                return Err(denied());
            }
        }
        let decoded = URL_SAFE_NO_PAD
            .decode(bearer.ok_or_else(denied)?)
            .map_err(|_| denied())?;
        let url = url::Url::parse(std::str::from_utf8(&decoded).map_err(|_| denied())?)
            .map_err(|_| denied())?;
        let host = url.host_str().ok_or_else(denied)?.to_owned();
        let expected = format!("kafka.{}.amazonaws.com", target.region);
        if url.scheme() != "https"
            || url.path() != "/"
            || url.fragment().is_some()
            || url.port().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || !(host == expected
                || (target.partition() == "aws-cn" && host == format!("{expected}.cn")))
        {
            return Err(denied());
        }
        let mut fields = BTreeMap::new();
        for (key, value) in url.query_pairs() {
            // Official AWS signers append User-Agent after signing.
            if key == "User-Agent" {
                continue;
            }
            if !FIELDS.contains(&key.as_ref())
                || fields
                    .insert(key.into_owned(), value.into_owned())
                    .is_some()
            {
                return Err(denied());
            }
        }
        (host, fields)
    } else if mechanism == "AWS_MSK_IAM" {
        let values: BTreeMap<String, String> =
            serde_json::from_slice(payload).map_err(|_| denied())?;
        let host = values.get("host").ok_or_else(denied)?.clone();
        // Kafka's Java client may reverse-resolve a loopback bootstrap IP
        // before passing its server name to the official AWS IAM signer.
        let loopback_alias = expected_host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
            && matches!(
                host.as_str(),
                "localhost" | "localhost.localdomain" | "ip6-localhost" | "ip6-loopback"
            );
        if values.get("version").map(String::as_str) != Some("2020_10_22")
            || (host != expected_host && !loopback_alias)
        {
            return Err(denied());
        }
        let mut fields = BTreeMap::new();
        for (key, value) in values {
            if matches!(key.as_str(), "host" | "version" | "user-agent") {
                continue;
            }
            let name = FIELDS
                .iter()
                .find(|name| name.to_ascii_lowercase() == key)
                .ok_or_else(denied)?;
            fields.insert((*name).to_owned(), value);
        }
        (host, fields)
    } else {
        return Err(denied());
    };

    let field = |name| fields.get(name).map(String::as_str).ok_or_else(denied);
    if field("Action")?
        != if cache {
            "connect"
        } else {
            "kafka-cluster:Connect"
        }
        || field("X-Amz-Algorithm")? != "AWS4-HMAC-SHA256"
        || field("X-Amz-SignedHeaders")? != "host"
    {
        return Err(denied());
    }
    let credential = field("X-Amz-Credential")?;
    let scope: Vec<_> = credential.split('/').collect();
    let date = field("X-Amz-Date")?;
    if scope.len() != 5
        || scope[2] != target.region
        || scope[3]
            != if cache {
                "elasticache"
            } else {
                "kafka-cluster"
            }
        || scope[4] != "aws4_request"
        || date.len() != 16
        || !date.is_ascii()
        || scope[1] != &date[..8]
    {
        return Err(denied());
    }
    let signed = chrono::NaiveDateTime::parse_from_str(date, "%Y%m%dT%H%M%SZ")
        .map_err(|_| denied())?
        .and_utc()
        .timestamp();
    let expires: i64 = field("X-Amz-Expires")?.parse().map_err(|_| denied())?;
    let now = chrono::Utc::now().timestamp();
    if !(1..=900).contains(&expires) || signed > now + 300 || signed + expires <= now {
        return Err(denied());
    }
    let key = scope[0];
    let stored = {
        let db = store.lock().map_err(|_| denied())?;
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_credentials')", [], |r| r.get(0)).map_err(|_| denied())?;
        if exists {
            db.query_row(
                "SELECT document FROM local_credentials WHERE id=?1",
                [key],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(|_| denied())?
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()
            .map_err(|_| denied())?
        } else {
            None
        }
    };
    #[cfg(feature = "discovery")]
    if stored.is_none()
        && let Some(services) = services
    {
        let authority = if key.starts_with("AKIA") {
            Some("iam")
        } else if key.starts_with("ASIA") {
            Some("sts")
        } else {
            None
        };
        if let Some(authority) = authority {
            let identity = services.json(target, authority, if cache {"AwsEmulatedCredentials.VerifyCacheToken"} else {"AwsEmulatedCredentials.VerifyMskToken"},
                    &serde_json::json!({"Host":host,"Mechanism":mechanism,"Payload":std::str::from_utf8(payload).map_err(|_|denied())?}))
                    .await.map_err(|_|denied())?;
            let expiration = identity["Expiration"].as_f64().ok_or_else(denied)?;
            if identity["AccessKeyId"] != key
                || identity["Account"] != target.account
                || identity["Principal"].as_str().is_none_or(|v| v.is_empty())
                || !expiration.is_finite()
                || expiration > (signed + expires) as f64
                || expiration <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0
            {
                return Err(denied());
            }
            store
                .lock()
                .map_err(|_| denied())?
                .execute(
                    "INSERT OR IGNORE INTO discovered_credentials(id) VALUES(?1)",
                    [key],
                )
                .map_err(|_| denied())?;
            return Ok(identity);
        }
    }
    let mut expiration = (signed + expires) as f64;
    let (secret, account, principal) = if let Some(stored) = &stored {
        if stored["Status"] != "Active"
            || stored["Partition"].as_str() != Some(target.partition())
            || stored["SessionToken"].as_str()
                != fields.get("X-Amz-Security-Token").map(String::as_str)
        {
            return Err(denied());
        }
        if let Some(time) = stored["Expiration"].as_f64() {
            expiration = expiration.min(time);
        }
        (
            stored["SecretAccessKey"].as_str().ok_or_else(denied)?,
            stored["Account"].as_str().ok_or_else(denied)?,
            stored["Arn"].as_str().ok_or_else(denied)?.to_owned(),
        )
    } else if key == "test" || (key.len() == 12 && key.bytes().all(|b| b.is_ascii_digit())) {
        if fields.contains_key("X-Amz-Security-Token") {
            return Err(denied());
        }
        let account = if key == "test" { "000000000000" } else { key };
        (
            "test",
            account,
            format!("arn:{}:iam::{account}:root", target.partition()),
        )
    } else {
        return Err(denied());
    };
    let remaining = expiration - chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
    if account != target.account || remaining <= 0.0 {
        return Err(denied());
    }

    let query = fields
        .iter()
        .filter(|(key, _)| key.as_str() != "X-Amz-Signature")
        .map(|(k, v)| format!("{}={}", encode(k), encode(v)))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!(
        "GET\n/\n{query}\nhost:{host}\n\nhost\n{:x}",
        Sha256::digest(b"")
    );
    let scope = scope[1..].join("/");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
        Sha256::digest(canonical.as_bytes())
    );
    let mut signing_key = format!("AWS4{secret}").into_bytes();
    for part in scope.split('/') {
        let mut mac = Hmac::<Sha256>::new_from_slice(&signing_key).expect("HMAC key");
        mac.update(part.as_bytes());
        signing_key = mac.finalize().into_bytes().to_vec();
    }
    let signature = field("X-Amz-Signature")?;
    if signature.len() != 64 || !signature.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(denied());
    }
    let signature = (0..64)
        .step_by(2)
        .map(|i| u8::from_str_radix(&signature[i..i + 2], 16).expect("hex signature"))
        .collect::<Vec<_>>();
    let mut mac = Hmac::<Sha256>::new_from_slice(&signing_key).expect("HMAC key");
    mac.update(to_sign.as_bytes());
    mac.verify_slice(&signature).map_err(|_| denied())?;
    // Record usage only after the signature and scope have been verified.
    let uri = format!("/?{query}").parse().map_err(|_| denied())?;
    let headers = axum::http::HeaderMap::new();
    let mut caller = Context::from_request(&headers, &uri, "");
    caller
        .resolve_credentials(store, &headers, &uri)
        .map_err(|_| denied())?;
    if expiration <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0 {
        return Err(denied());
    }
    Ok(
        serde_json::json!({"Principal":principal,"Expiration":expiration,"Account":account,"AccessKeyId":key,"Identity":caller.identity}),
    )
}

fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
                (byte as char).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

pub fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "MSK IAM authentication failed",
    )
}
