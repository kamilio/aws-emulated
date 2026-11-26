use aws_mock::{Context, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use rusqlite::OptionalExtension;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io, sync::Arc, time::Duration};
use tokio::time::Instant;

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

#[derive(Clone)]
pub struct Iam {
    store: Arc<Store>,
    target: Context,
    host: String,
}

pub struct Session {
    pub principal: String,
    pub deadline: Instant,
}

impl Iam {
    pub fn new(store: Arc<Store>, arn: &str, host: &str) -> Self {
        let parts: Vec<_> = arn.split(':').collect();
        Self {
            store,
            target: Context {
                account: parts[4].into(),
                region: parts[3].into(),
                endpoint: String::new(),
                access_key: String::new(),
                identity: None,
            },
            host: host.trim_matches(['[', ']']).to_owned(),
        }
    }

    pub fn authenticate(&self, mechanism: &str, payload: &[u8]) -> io::Result<Session> {
        let (host, fields) = if mechanism == "OAUTHBEARER" {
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
            let expected = format!("kafka.{}.amazonaws.com", self.target.region);
            if url.scheme() != "https"
                || url.path() != "/"
                || url.fragment().is_some()
                || url.port().is_some()
                || !url.username().is_empty()
                || url.password().is_some()
                || !(host == expected
                    || (self.target.partition() == "aws-cn" && host == format!("{expected}.cn")))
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
            let loopback_alias = self
                .host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
                && matches!(
                    host.as_str(),
                    "localhost" | "localhost.localdomain" | "ip6-localhost" | "ip6-loopback"
                );
            if values.get("version").map(String::as_str) != Some("2020_10_22")
                || (host != self.host && !loopback_alias)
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
        self.verify(&host, fields)
    }

    fn verify(&self, host: &str, fields: BTreeMap<String, String>) -> io::Result<Session> {
        let field = |name| fields.get(name).map(String::as_str).ok_or_else(denied);
        if field("Action")? != "kafka-cluster:Connect"
            || field("X-Amz-Algorithm")? != "AWS4-HMAC-SHA256"
            || field("X-Amz-SignedHeaders")? != "host"
        {
            return Err(denied());
        }
        let credential = field("X-Amz-Credential")?;
        let scope: Vec<_> = credential.split('/').collect();
        let date = field("X-Amz-Date")?;
        if scope.len() != 5
            || scope[2] != self.target.region
            || scope[3] != "kafka-cluster"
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
            let db = self.store.lock().map_err(|_| denied())?;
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
        let mut expiration = (signed + expires) as f64;
        let (secret, account, principal) = if let Some(stored) = &stored {
            if stored["Status"] != "Active"
                || stored["Partition"].as_str() != Some(self.target.partition())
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
                format!("arn:{}:iam::{account}:root", self.target.partition()),
            )
        } else {
            return Err(denied());
        };
        let remaining = expiration - chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        if account != self.target.account || remaining <= 0.0 {
            return Err(denied());
        }
        let deadline = Instant::now() + Duration::from_secs_f64(remaining);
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
            .resolve_credentials(&self.store, &headers, &uri)
            .map_err(|_| denied())?;
        if Instant::now() >= deadline {
            return Err(denied());
        }
        Ok(Session {
            principal,
            deadline,
        })
    }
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
