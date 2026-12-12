use crate::{Context, Error, Store};
use axum::http::{HeaderMap, Method, Uri};
use hmac::{Hmac, Mac};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
#[cfg(feature = "discovery")]
use std::collections::BTreeSet;

type HmacSha256 = Hmac<Sha256>;

/// Verify a presented SigV4 credential before a URL evaluates its grants.
pub(crate) async fn verify(
    store: &Store,
    target: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    hash: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Option<(Context, Value)>, Error> {
    let denied = super::denied;
    let query: Vec<_> = uri
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| part.split_once('=').unwrap_or((part, "")))
        .collect();
    let mut fields = BTreeMap::new();
    for (key, value) in &query {
        let key = percent_encoding::percent_decode_str(key).decode_utf8_lossy();
        if matches!(
            key.as_ref(),
            "X-Amz-Algorithm"
                | "X-Amz-Credential"
                | "X-Amz-Date"
                | "X-Amz-Expires"
                | "X-Amz-SignedHeaders"
                | "X-Amz-Signature"
                | "X-Amz-Security-Token"
        ) {
            let value = percent_encoding::percent_decode_str(value)
                .decode_utf8()
                .map_err(|_| denied())?;
            if fields
                .insert(key.into_owned(), value.into_owned())
                .is_some()
            {
                return Err(denied());
            }
        }
    }
    let authorization = one_header(headers, "authorization")?;
    let query_signed = fields.contains_key("X-Amz-Algorithm")
        || fields.contains_key("X-Amz-Credential")
        || fields.contains_key("X-Amz-Signature");
    let header_signed = authorization.is_some_and(|value| value.starts_with("AWS4-"));
    if !query_signed && !header_signed {
        return Ok(None);
    }
    if query_signed && header_signed {
        return Err(denied());
    }
    let (credential, signed_headers, signature, timestamp, expires) = if query_signed {
        if fields.get("X-Amz-Algorithm").map(String::as_str) != Some("AWS4-HMAC-SHA256") {
            return Err(denied());
        }
        let field = |key| fields.get(key).map(String::as_str).ok_or_else(denied);
        let expires = field("X-Amz-Expires")?
            .parse::<i64>()
            .ok()
            .filter(|seconds| (1..=604800).contains(seconds))
            .ok_or_else(denied)?;
        (
            field("X-Amz-Credential")?.to_owned(),
            field("X-Amz-SignedHeaders")?.to_owned(),
            field("X-Amz-Signature")?.to_owned(),
            field("X-Amz-Date")?.to_owned(),
            expires,
        )
    } else {
        let value = authorization
            .and_then(|value| value.strip_prefix("AWS4-HMAC-SHA256 "))
            .ok_or_else(denied)?;
        let mut auth = BTreeMap::new();
        for entry in value.split(',') {
            let (key, value) = entry.trim().split_once('=').ok_or_else(denied)?;
            if auth.insert(key, value).is_some() {
                return Err(denied());
            }
        }
        if auth.len() != 3 {
            return Err(denied());
        }
        let field = |key| auth.get(key).copied().ok_or_else(denied);
        let timestamp = match one_header(headers, "x-amz-date")? {
            Some(value) => value.to_owned(),
            None => chrono::DateTime::parse_from_rfc2822(
                one_header(headers, "date")?.ok_or_else(denied)?,
            )
            .map_err(|_| denied())?
            .with_timezone(&chrono::Utc)
            .format("%Y%m%dT%H%M%SZ")
            .to_string(),
        };
        (
            field("Credential")?.to_owned(),
            field("SignedHeaders")?.to_owned(),
            field("Signature")?.to_owned(),
            timestamp,
            300,
        )
    };
    let scope: Vec<_> = credential.split('/').collect();
    if scope.len() != 5
        || scope[2] != target.region
        || scope[3] != "lambda"
        || scope[4] != "aws4_request"
        || timestamp.len() != 16
        || !timestamp.is_ascii()
        || scope[1] != &timestamp[..8]
    {
        return Err(denied());
    }
    let signed_at = chrono::NaiveDateTime::parse_from_str(&timestamp, "%Y%m%dT%H%M%SZ")
        .map_err(|_| denied())?
        .and_utc();
    let age = chrono::Utc::now().timestamp() - signed_at.timestamp();
    if age < -300 || age > expires {
        return Err(denied());
    }
    let names: Vec<_> = signed_headers.split(';').collect();
    if !names.contains(&"host")
        || names.windows(2).any(|pair| pair[0] >= pair[1])
        || (!query_signed
            && !names.contains(&if headers.contains_key("x-amz-date") {
                "x-amz-date"
            } else {
                "date"
            }))
    {
        return Err(denied());
    }
    let mut canonical_headers = String::new();
    for name in &names {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            || !headers.contains_key(*name)
        {
            return Err(denied());
        }
        let values = headers
            .get_all(*name)
            .iter()
            .map(|value| {
                value
                    .to_str()
                    .map(|value| value.split_ascii_whitespace().collect::<Vec<_>>().join(" "))
                    .map_err(|_| denied())
            })
            .collect::<Result<Vec<_>, _>>()?;
        canonical_headers.push_str(&format!("{name}:{}\n", values.join(",")));
    }
    // The URL is plain HTTP: authenticate its body even when the caller supplies a hash.
    if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(denied());
    }
    if let Some(supplied) = one_header(headers, "x-amz-content-sha256")?
        && supplied != hash
    {
        return Err(denied());
    }
    let key = scope[0];
    let stored = {
        let db = store.lock()?;
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_credentials')", [], |r|r.get(0))?;
        if exists {
            db.query_row(
                "SELECT document FROM local_credentials WHERE id=?1",
                [key],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|document| serde_json::from_str::<Value>(&document))
            .transpose()?
        } else {
            None
        }
    };
    #[cfg(feature = "discovery")]
    if stored.is_none()
        && let Some(services) = services
    {
        let owner = if key.starts_with("AKIA") {
            Some("iam")
        } else if key.starts_with("ASIA") {
            Some("sts")
        } else {
            None
        };
        if let Some(owner) = owner {
            let mut selected = names.iter().copied().collect::<BTreeSet<_>>();
            selected.extend(["x-amz-security-token", "x-amz-content-sha256"]);
            if header_signed {
                selected.insert("authorization");
            }
            let mut values = Vec::new();
            for name in selected {
                for value in headers.get_all(name) {
                    values.push((name, value.to_str().map_err(|_| denied())?));
                }
            }
            let evidence=services.json(target,owner,"AwsEmulatedCredentials.VerifyFunctionUrlRequest",
                &json!({"Method":method.as_str(),"Uri":uri.to_string(),"Headers":values,"PayloadHash":hash})).await.map_err(|_|denied())?;
            let identity = &evidence["Identity"];
            let account = identity["Account"]
                .as_str()
                .filter(|v| v.len() == 12 && v.bytes().all(|b| b.is_ascii_digit()))
                .ok_or_else(denied)?;
            let expiration = evidence["Expiration"].as_f64().ok_or_else(denied)?;
            if evidence["AccessKeyId"] != key
                || !evidence["Credential"].is_object()
                || identity["UserId"].as_str().is_none()
                || identity["Arn"]
                    .as_str()
                    .is_none_or(|v| !v.starts_with(&format!("arn:{}:", target.partition())))
                || !expiration.is_finite()
                || expiration > (signed_at.timestamp() + expires) as f64
                || expiration <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0
            {
                return Err(denied());
            }
            store.lock()?.execute(
                "INSERT OR IGNORE INTO discovered_credentials(id) VALUES(?1)",
                [key],
            )?;
            return Ok(Some((
                Context {
                    account: account.into(),
                    region: target.region.clone(),
                    endpoint: target.endpoint.clone(),
                    identity: Some(identity.clone()),
                    access_key: key.into(),
                },
                evidence,
            )));
        }
    }
    let secret = if let Some(stored) = &stored {
        if stored["Status"] != "Active"
            || stored["Partition"].as_str() != Some(target.partition())
            || stored["Expiration"]
                .as_f64()
                .is_some_and(|time| time <= chrono::Utc::now().timestamp() as f64)
        {
            return Err(denied());
        }
        let token = if query_signed {
            fields.get("X-Amz-Security-Token").map(String::as_str)
        } else {
            if headers.contains_key("x-amz-security-token")
                && !names.contains(&"x-amz-security-token")
            {
                return Err(denied());
            }
            one_header(headers, "x-amz-security-token")?
        };
        if stored["SessionToken"].as_str() != token {
            return Err(denied());
        }
        stored["SecretAccessKey"].as_str().ok_or_else(denied)?
    } else if key == "test" || (key.len() == 12 && key.bytes().all(|byte| byte.is_ascii_digit())) {
        if headers.contains_key("x-amz-security-token")
            || fields.contains_key("X-Amz-Security-Token")
        {
            return Err(denied());
        }
        "test"
    } else {
        return Err(denied());
    };
    let mut canonical_query = query
        .into_iter()
        .filter(|(key, _)| !query_signed || *key != "X-Amz-Signature")
        .collect::<Vec<_>>();
    canonical_query.sort_unstable();
    let canonical_query = canonical_query
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!(
        "{}\n{}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{hash}",
        method.as_str(),
        canonical_path(uri.path())
    );
    let scope = scope[1..].join("/");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{:x}",
        Sha256::digest(canonical.as_bytes())
    );
    let mut signing_key = format!("AWS4{secret}").into_bytes();
    for part in scope.split('/') {
        let mut mac = HmacSha256::new_from_slice(&signing_key).expect("HMAC key");
        mac.update(part.as_bytes());
        signing_key = mac.finalize().into_bytes().to_vec();
    }
    if signature.len() != 64 || !signature.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(denied());
    }
    let signature = (0..64)
        .step_by(2)
        .map(|i| u8::from_str_radix(&signature[i..i + 2], 16).expect("hex signature"))
        .collect::<Vec<_>>();
    let mut mac = HmacSha256::new_from_slice(&signing_key).expect("HMAC key");
    mac.update(to_sign.as_bytes());
    mac.verify_slice(&signature).map_err(|_| denied())?;
    // Only verified requests update access-key usage metadata.
    let mut credential_headers = headers.clone();
    if query_signed {
        // Application Authorization headers must not override the verified query credential.
        credential_headers.remove("authorization");
    }
    let mut caller = Context::from_request(&credential_headers, uri, &target.endpoint);
    caller.resolve_credentials(store, &credential_headers, uri)?;
    if caller.identity.is_none() {
        caller.identity = Some(
            json!({"Account":caller.account,"Arn":format!("arn:{}:iam::{}:root",caller.partition(),caller.account),"UserId":caller.account}),
        );
    }
    let mut credential =
        json!({"Temporary":stored.as_ref().is_some_and(|v|v.get("SessionToken").is_some())});
    if let Some(stored) = &stored {
        for field in [
            "SessionType",
            "SessionPolicy",
            "SessionPolicyArns",
            "IssuerArn",
            "IssuerId",
            "RoleArn",
            "SourceIdentity",
            "PrincipalTags",
            "SessionTags",
        ] {
            if let Some(value) = stored.get(field) {
                credential[field] = value.clone();
            }
        }
    }
    let expiration = stored
        .as_ref()
        .and_then(|v| v["Expiration"].as_f64())
        .unwrap_or(f64::INFINITY)
        .min((signed_at.timestamp() + expires) as f64);
    if expiration <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0 {
        return Err(denied());
    }
    let evidence = json!({"Identity":caller.identity,"Credential":credential,"Expiration":expiration,"AccessKeyId":key});
    Ok(Some((caller, evidence)))
}

fn one_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, Error> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .map(|value| value.to_str().map_err(|_| super::denied()))
        .transpose()?;
    if values.next().is_some() {
        return Err(super::denied());
    }
    Ok(value)
}

fn canonical_path(path: &str) -> String {
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            _ => parts.push(part),
        }
    }
    let mut normalized = format!("/{}", parts.join("/"));
    if path.ends_with('/') && !normalized.ends_with('/') {
        normalized.push('/');
    }
    let mut result = String::new();
    for byte in normalized.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~/".contains(&byte) {
            result.push(byte as char);
        } else {
            result.push_str(&format!("%{byte:02X}"));
        }
    }
    result
}
