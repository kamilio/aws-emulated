use crate::{Context, Error, Store};
use axum::http::{HeaderMap, Uri};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) fn denied() -> Error {
    let mut error = Error::new("AccessDeniedException", "Invalid EKS authentication token");
    error.status = axum::http::StatusCode::UNAUTHORIZED;
    error
}
fn credential(db: &Connection, key: &str) -> Result<Option<Value>, Error> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_credentials')",[],|r|r.get(0))?;
    if !exists {
        return Ok(None);
    }
    let value: Option<String> = db
        .query_row(
            "SELECT document FROM local_credentials WHERE id=?1",
            [key],
            |r| r.get(0),
        )
        .optional()?;
    value
        .map(|s| serde_json::from_str(&s).map_err(Into::into))
        .transpose()
}
/// Resolve stable user/role identity, including role paths and role recreation.
pub(crate) fn principal(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    let root = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
    let value = credential(db, &ctx.access_key)?;
    let identity = ctx.identity.as_ref();
    let user_arn = identity.and_then(|v| v["Arn"].as_str()).unwrap_or(&root);
    let user_id = identity
        .and_then(|v| v["UserId"].as_str())
        .unwrap_or(&ctx.account);
    let role = identity
        .and_then(|v| v["RoleArn"].as_str())
        .or_else(|| value.as_ref().and_then(|v| v["RoleArn"].as_str()));
    let id = if role.is_some() {
        user_id.split(':').next().unwrap_or(user_id)
    } else {
        user_id
    };
    Ok(
        json!({"arn":role.unwrap_or(user_arn),"id":id,"userArn":user_arn,"sessionName":if role.is_some() {user_arn.rsplit('/').next().unwrap_or_default()} else {""},"account":ctx.account,"accessKeyId":ctx.access_key}),
    )
}
fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}
/// Verify locally or through the key's IAM/STS owner. Never fetch a token URL.
pub(crate) async fn verify(
    store: &Store,
    ctx: &Context,
    cluster: &str,
    token: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if token.len() > 4096 {
        return Err(denied());
    }
    let raw = URL_SAFE_NO_PAD
        .decode(token.strip_prefix("k8s-aws-v1.").ok_or_else(denied)?)
        .map_err(|_| denied())?;
    let raw = std::str::from_utf8(&raw).map_err(|_| denied())?;
    let url = url::Url::parse(raw).map_err(|_| denied())?;
    if url.path() != "/"
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(denied());
    }
    let mut fields = BTreeMap::new();
    let mut query = BTreeMap::new();
    for (k, v) in url.query_pairs() {
        let key = k.to_ascii_lowercase();
        if ![
            "action",
            "version",
            "x-amz-algorithm",
            "x-amz-credential",
            "x-amz-date",
            "x-amz-expires",
            "x-amz-signedheaders",
            "x-amz-security-token",
            "x-amz-signature",
        ]
        .contains(&key.as_str())
            || fields.insert(key, v.to_string()).is_some()
        {
            return Err(denied());
        }
        query.insert(encode(&k), encode(&v));
    }
    let field = |key| fields.get(key).map(String::as_str).ok_or_else(denied);
    if field("action")? != "GetCallerIdentity"
        || field("version")? != "2011-06-15"
        || field("x-amz-algorithm")? != "AWS4-HMAC-SHA256"
        || field("x-amz-signedheaders")? != "host;x-k8s-aws-id"
    {
        return Err(denied());
    }
    let scope: Vec<_> = field("x-amz-credential")?.split('/').collect();
    let date = field("x-amz-date")?;
    if scope.len() != 5
        || scope[3] != "sts"
        || scope[4] != "aws4_request"
        || date.len() != 16
        || !date.is_ascii()
        || scope[1] != &date[..8]
    {
        return Err(denied());
    }
    let region = scope[2];
    let mut signed_ctx = ctx.clone();
    signed_ctx.region = region.into();
    if signed_ctx.partition() != ctx.partition() {
        return Err(denied());
    }
    let host = url.host_str().ok_or_else(denied)?;
    let suffix = if ctx.partition() == "aws-cn" {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let dual = if ctx.partition() == "aws-cn" {
        "api.amazonwebservices.com.cn"
    } else {
        "api.aws"
    };
    let aws_host = [
        format!("sts.{region}.{suffix}"),
        format!("sts-fips.{region}.{suffix}"),
        format!("sts.{region}.{dual}"),
        format!("sts-fips.{region}.{dual}"),
    ]
    .contains(&host.to_owned())
        || (ctx.partition() == "aws" && region == "us-east-1" && host == "sts.amazonaws.com");
    let local = url::Url::parse(&ctx.endpoint).map_err(|_| denied())?;
    if !(url.origin() == local.origin()
        || (url.scheme() == "https" && url.port().is_none() && aws_host))
    {
        #[cfg(feature = "discovery")]
        let discovered_sts = services
            .and_then(|s| s.endpoint("sts").ok())
            .is_some_and(|endpoint| endpoint.origin() == url.origin());
        #[cfg(not(feature = "discovery"))]
        let discovered_sts = false;
        if !discovered_sts {
            return Err(denied());
        }
    }
    let expires = field("x-amz-expires")?
        .parse::<i64>()
        .map_err(|_| denied())?;
    let signed = chrono::NaiveDateTime::parse_from_str(date, "%Y%m%dT%H%M%SZ")
        .map_err(|_| denied())?
        .and_utc()
        .timestamp();
    let age = chrono::Utc::now().timestamp() - signed;
    // Like aws-iam-authenticator, STS tokens last 15 minutes even when the
    // signer requested a shorter X-Amz-Expires (AWS CLI/Terraform use 60).
    if !(0..=900).contains(&expires) || !(-300..900).contains(&age) {
        return Err(denied());
    }
    let key = scope[0];
    let stored = credential(&*store.lock()?, key)?;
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
            let identity = services
                .json(
                    &signed_ctx,
                    authority,
                    "AwsEmulatedCredentials.VerifyEksToken",
                    &json!({"Token":token,"ClusterName":cluster,"Endpoint":url.origin().ascii_serialization()}),
                )
                .await?;
            if identity["accessKeyId"] != key
                || ["arn", "id", "userArn", "account", "sessionName"]
                    .iter()
                    .any(|field| !identity[field].is_string())
            {
                return Err(denied());
            }
            store.lock()?.execute(
                "INSERT OR IGNORE INTO discovered_credentials(id) VALUES(?1)",
                [key],
            )?;
            return Ok(identity);
        }
    }
    let secret = if let Some(value) = &stored {
        if value["Status"] != "Active"
            || value["Partition"].as_str() != Some(ctx.partition())
            || value["SessionToken"].as_str()
                != fields.get("x-amz-security-token").map(String::as_str)
            || value["Expiration"]
                .as_f64()
                .is_some_and(|time| time <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0)
        {
            return Err(denied());
        }
        value["SecretAccessKey"].as_str().ok_or_else(denied)?
    } else if (key == "test" || (key.len() == 12 && key.bytes().all(|b| b.is_ascii_digit())))
        && !fields.contains_key("x-amz-security-token")
    {
        "test"
    } else {
        return Err(denied());
    };
    let host = &url[url::Position::BeforeHost..url::Position::AfterPort];
    let canonical_query = query
        .iter()
        .filter(|(key, _)| !key.eq_ignore_ascii_case("x-amz-signature"))
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!(
        "GET\n/\n{canonical_query}\nhost:{host}\nx-k8s-aws-id:{cluster}\n\nhost;x-k8s-aws-id\n{:x}",
        Sha256::digest(b"")
    );
    let scope = scope[1..].join("/");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
        Sha256::digest(canonical.as_bytes())
    );
    let mut signing = format!("AWS4{secret}").into_bytes();
    for part in scope.split('/') {
        let mut mac = Hmac::<Sha256>::new_from_slice(&signing).expect("HMAC key");
        mac.update(part.as_bytes());
        signing = mac.finalize().into_bytes().to_vec();
    }
    let signature = field("x-amz-signature")?;
    if signature.len() != 64 || !signature.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(denied());
    }
    let signature = (0..64)
        .step_by(2)
        .map(|i| u8::from_str_radix(&signature[i..i + 2], 16).expect("hex"))
        .collect::<Vec<_>>();
    let mut mac = Hmac::<Sha256>::new_from_slice(&signing).expect("HMAC key");
    mac.update(to_sign.as_bytes());
    mac.verify_slice(&signature).map_err(|_| denied())?;
    // Resolve the verified credential, preserving canonical query spelling for
    // Context's local session validation and usage tracking.
    let mut request = format!("/?X-Amz-Credential={}", encode(field("x-amz-credential")?));
    if let Some(token) = fields.get("x-amz-security-token") {
        request += &format!("&X-Amz-Security-Token={}", encode(token));
    }
    let uri: Uri = request.parse().map_err(|_| denied())?;
    let headers = HeaderMap::new();
    let mut caller = Context::from_request(&headers, &uri, &ctx.endpoint);
    caller
        .resolve_credentials(store, &headers, &uri)
        .map_err(|_| denied())?;
    principal(&*store.lock()?, &caller)
}
