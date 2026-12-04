//! Bounded webhook HTTP requests and transactional event admission.
use super::super::*;
use super::{auth, config::WEBHOOK, json};
use axum::{
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderMap, Method, Version},
    response::Response,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
const MAX_BODY: usize = 1024 * 1024;
/// Recognize webhook hosts before AWS request authentication and other services.
pub fn host_id(uri: &axum::http::Uri, headers: &HeaderMap) -> Option<String> {
    static HOST: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)^(a[a-z2-7]{37})\.c01\.events-webhook\.[a-z0-9-]+\..+$").unwrap()
    });
    let host = uri
        .authority()
        .map(|v| v.as_str())
        .or_else(|| headers.get("host").and_then(|v| v.to_str().ok()))?;
    HOST.captures(host).map(|v| v[1].to_ascii_lowercase())
}
fn answer(status: StatusCode, method: &Method, version: Version) -> Response {
    let text = match status.as_u16() {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        _ => "Internal Server Error",
    };
    let mut response = Response::builder()
        .status(status)
        .header("content-type", "text/plain")
        .header("content-length", text.len())
        .header("x-amzn-RequestId", uuid::Uuid::new_v4().to_string());
    if status == StatusCode::BAD_REQUEST && version != Version::HTTP_2 && version != Version::HTTP_3
    {
        response = response.header("connection", "close");
    }
    response
        .body(if method == Method::HEAD {
            Body::empty()
        } else {
            Body::from(text)
        })
        .unwrap()
}
fn token<'a>(host: &str, path: &'a str) -> Option<&'a str> {
    let token = path.strip_prefix('/')?.strip_suffix('/')?;
    if token.len() != 66
        || !token.starts_with("k1")
        || !token[2..]
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD.decode(&token[2..]).ok()?;
    if bytes.len() != 48 {
        return None;
    }
    let mut hash = Sha256::new();
    hash.update(host.as_bytes());
    hash.update(&bytes[..32]);
    auth::equal(&hash.finalize()[..16], &bytes[32..]).then_some(token)
}
fn headers(input: &HeaderMap) -> BTreeMap<String, String> {
    input
        .keys()
        .filter_map(|name| {
            let values = input
                .get_all(name)
                .iter()
                .map(|v| std::str::from_utf8(v.as_bytes()))
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            let joined = values.join(", ");
            Some((
                name.to_string(),
                joined.trim_matches([' ', '\t']).to_owned(),
            ))
        })
        .collect()
}
fn metadata(config: &Value, headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    config["MetadataHttpHeaders"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|name| {
            let name = name.as_str()?.to_ascii_lowercase();
            let value = headers.get(&name)?.trim_matches([' ', '\t']);
            (!value.is_empty() && value.len() <= 1024).then(|| (name, value.to_owned()))
        })
        .collect()
}
fn content_hash(body: &[u8], metadata: &BTreeMap<String, String>) -> String {
    let mut hash = Sha256::new();
    hash.update((body.len() as u32).to_be_bytes());
    hash.update(body);
    hash.update((metadata.len() as u32).to_be_bytes());
    for (key, value) in metadata {
        for value in [key, value] {
            hash.update((value.len() as u32).to_be_bytes());
            hash.update(value.as_bytes());
        }
    }
    format!("{:x}", hash.finalize())
}
async fn secret(
    store: &Store,
    ctx: &Context,
    owner: &str,
    arn: &str,
    stage: &str,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let input = json!({"SecretId":arn,"VersionStage":stage});
    if owner == "local" {
        #[cfg(feature = "secretsmanager")]
        {
            return crate::secretsmanager::handle_discovered(
                store,
                ctx,
                "GetSecretValue",
                &input,
                services,
            )
            .await;
        }
        #[cfg(not(feature = "secretsmanager"))]
        {
            return Err(Error::new(
                "ServiceDisabled",
                "The local secret owner is disabled",
            ));
        }
    }
    let _ = store;
    services
        .ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "Secrets Manager discovery is unavailable",
            )
        })?
        .json(
            ctx,
            "secretsmanager",
            "secretsmanager.GetSecretValue",
            &input,
        )
        .await
}
async fn authenticated(
    store: &Store,
    ctx: &Context,
    doc: &Value,
    owner: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
    services: Option<&Discovery>,
) -> bool {
    let Some(arn) = doc["EventSourceDetails"]["WebhookDetails"]["SecretArn"].as_str() else {
        return false;
    };
    let Ok(current) = secret(store, ctx, owner, arn, "AWSCURRENT", services).await else {
        return false;
    };
    let now = chrono::Utc::now();
    let matches = |value: &Value| {
        value["SecretString"].as_str().is_some_and(|value| {
            auth::allows(&doc["Configuration"][WEBHOOK], value, headers, body, now)
        })
    };
    if matches(&current) {
        return true;
    }
    if !current["CreatedDate"].as_f64().is_some_and(|created| {
        created.is_finite() && now.timestamp_millis() as f64 / 1000.0 < created + 900.0
    }) {
        return false;
    }
    secret(store, ctx, owner, arn, "AWSPREVIOUS", services)
        .await
        .is_ok_and(|previous| matches(&previous))
}
/// Handle an already recognized webhook host. No AWS credentials are required;
/// the source's original account and credential owner authorize admission.
pub async fn http(
    store: &Store,
    endpoint: &str,
    services: Option<&Discovery>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let method = &parts.method;
    let version = parts.version;
    if method != Method::POST {
        return answer(StatusCode::BAD_REQUEST, method, version);
    }
    let Some(host) = host_id(&parts.uri, &parts.headers) else {
        return answer(StatusCode::NOT_FOUND, method, version);
    };
    let Some(token) = token(&host, parts.uri.path()) else {
        return answer(StatusCode::NOT_FOUND, method, version);
    };
    let bytes = match to_bytes(body, MAX_BODY).await {
        Ok(bytes) => bytes,
        Err(_) => return answer(StatusCode::BAD_REQUEST, method, version),
    };
    let headers = headers(&parts.headers);
    let status = receive(store, endpoint, services, &host, token, &headers, &bytes)
        .await
        .unwrap_or_else(|e| {
            tracing::error!(code=%e.code,"Webhook admission failed");
            StatusCode::INTERNAL_SERVER_ERROR
        });
    answer(status, method, version)
}
async fn receive(
    store: &Store,
    endpoint: &str,
    services: Option<&Discovery>,
    host: &str,
    token: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
) -> Result<StatusCode, Error> {
    for _ in 0..3 {
        let row:Option<(String,String,String,String,i64,String)>=store.lock()?.query_row("SELECT s.account,s.region,s.document,s.owner,s.revision,w.path FROM eventbridgev2_sources s JOIN eventbridgev2_webhooks w USING(arn) WHERE w.host=?1",[host],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
        let Some((account, region, document, owner, revision, path)) = row else {
            return Ok(StatusCode::FORBIDDEN);
        };
        if !auth::equal(token.as_bytes(), path.as_bytes()) {
            return Ok(StatusCode::NOT_FOUND);
        }
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        };
        let doc: Value = serde_json::from_str(&document)?;
        if doc["Revoked"] == true
            || doc["State"] != "ACTIVE"
            || !authenticated(store, &ctx, &doc, &owner, headers, body, services).await
        {
            return Ok(StatusCode::FORBIDDEN);
        }
        let data = match json::parse(body) {
            Ok(value) => value,
            Err(_) => return Ok(StatusCode::BAD_REQUEST),
        };
        let raw = std::str::from_utf8(body).expect("validated UTF-8");
        let config = &doc["Configuration"][WEBHOOK];
        let metadata = metadata(config, headers);
        let deduplicate =
            config["DeduplicationConfiguration"]["DeduplicationType"] == "CONTENT_BASED";
        let group = if deduplicate {
            content_hash(body, &metadata)
        } else {
            uuid::Uuid::new_v4().to_string()
        };
        let event_id = uuid::Uuid::new_v4().to_string();
        let ingested = chrono::Utc::now();
        let now = ingested.timestamp_millis() as f64 / 1000.0;
        let (queues, through) = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let arn = required(&doc, "EventSourceArn")?;
            let current: Option<(String, i64)> = tx
                .query_row(
                    "SELECT document,revision FROM eventbridgev2_sources WHERE arn=?1",
                    [arn],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((current, current_revision)) = current else {
                return Ok(StatusCode::FORBIDDEN);
            };
            let current: Value = serde_json::from_str(&current)?;
            if current["Revoked"] == true {
                return Ok(StatusCode::FORBIDDEN);
            }
            if current_revision != revision
                || current["Configuration"] != doc["Configuration"]
                || current["EventSourceDetails"] != doc["EventSourceDetails"]
            {
                continue;
            }
            let bus = required(&doc, "EventBusArn")?;
            super::super::read(&tx, &ctx, bus)?;
            tx.execute(
                "DELETE FROM eventbridgev2_seen_webhooks WHERE expires<=?1",
                [now],
            )?;
            if deduplicate && tx.execute("INSERT OR IGNORE INTO eventbridgev2_seen_webhooks(arn,hash,expires) VALUES(?1,?2,?3)",params![arn,group,now+300.0])?==0 {tx.commit()?;return Ok(StatusCode::OK);}
            let sequence:i64=tx.query_row("INSERT INTO eventbridgev2_sequences(bus,sequence) VALUES(?1,1) ON CONFLICT(bus) DO UPDATE SET sequence=sequence+1 WHERE sequence<9223372036854775807 RETURNING sequence",[bus],|r|r.get(0))?;
            let event = json!({"Data":data,"Metadata":metadata,"SystemMetadata":{"EventGroupId":group,"DeduplicationId":group,"ContentType":"application/json","aws:IngestionTime":ingested.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"aws:EventId":event_id,"aws:SequenceNumber":sequence.to_string(),"aws:DeliveryType":"LIVE"}});
            let queues = delivery::enqueue_events(&tx, &ctx, bus, &event_id, &[event], Some(raw))?;
            let through = tx.query_row(
                "SELECT coalesce(max(id),0) FROM eventbridgev2_deliveries",
                [],
                |r| r.get(0),
            )?;
            tx.commit()?;
            (queues, through)
        };
        delivery::deliver_queues(store, &ctx, services, queues, through, &event_id).await;
        return Ok(StatusCode::OK);
    }
    Ok(StatusCode::FORBIDDEN)
}
