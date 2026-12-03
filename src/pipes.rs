//! EventBridge Pipes with durable SQS consumption and independent target services.
mod control;
mod delivery;
mod logging;
mod streams;
mod transform;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
pub use delivery::{tick, worker};
pub use logging::deliver as deliver_logs;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn missing() -> Error {
    let mut e = Error::new("NotFoundException", "Pipe does not exist");
    e.status = StatusCode::NOT_FOUND;
    e
}
fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
fn get(db: &Connection, ctx: &Context, name: &str) -> Result<(String, Value, Value), Error> {
    let v: Option<(String, String, String)> = db
        .query_row(
            "SELECT id,document,bindings FROM pipes WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (id, v, b) = v.ok_or_else(missing)?;
    Ok((id, serde_json::from_str(&v)?, serde_json::from_str(&b)?))
}
fn local(service: &str) -> bool {
    match service {
        "sqs" => cfg!(feature = "sqs"),
        "lambda" => cfg!(feature = "lambda"),
        "sns" => cfg!(feature = "sns"),
        "events" => cfg!(feature = "eventbridge"),
        "kinesis" => cfg!(feature = "kinesis"),
        "dynamodb" => cfg!(feature = "dynamodb"),
        "kafka" => cfg!(feature = "msk"),
        "secretsmanager" => cfg!(feature = "secretsmanager"),
        "states" => cfg!(feature = "stepfunctions"),
        _ => false,
    }
}
fn service<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let p: Vec<_> = arn.splitn(6, ':').collect();
    if p.len() != 6
        || p[0] != "arn"
        || p[1] != ctx.partition()
        || p[3] != ctx.region
        || p[4] != ctx.account
        || p[5].is_empty()
    {
        return Err(invalid(
            "Pipe resources must belong to the pipe account, partition and region",
        ));
    }
    let valid = match p[2] {
        "sqs" | "sns" => !p[5].contains(':') && !p[5].contains('/'),
        "lambda" => p[5].starts_with("function:"),
        "secretsmanager" => p[5].strip_prefix("secret:").is_some_and(|s| !s.is_empty()),
        "states" => p[5].starts_with("stateMachine:"),
        "events" => p[5].starts_with("event-bus/"),
        "kinesis" => p[5].starts_with("stream/") && !p[5][7..].contains('/'),
        "kafka" => {
            p[5].starts_with("cluster/")
                && p[5].split('/').count() == 3
                && p[5].split('/').all(|s| !s.is_empty())
        }
        "dynamodb" => {
            p[5].starts_with("table/")
                && p[5].split('/').count() == 4
                && p[5].split('/').nth(2) == Some("stream")
        }
        _ => false,
    };
    if !valid {
        return Err(invalid("Unsupported pipe resource ARN"));
    }
    Ok(p[2])
}
pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split("Credential=").nth(1))
        .and_then(|s| s.split('/').nth(3))
        == Some("pipes")
        || url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .any(|(k, v)| k == "X-Amz-Credential" && v.split('/').nth(3) == Some("pipes"))
}
pub fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let result = (|| {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let input = if body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&body).map_err(|_| invalid("Invalid JSON"))?
        };
        if !input.is_object() {
            return Err(invalid("Request must be an object"));
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let result = control::dispatch(&tx, &ctx, method, uri, &input)?;
        tx.commit()?;
        Ok(result)
    })();
    let mut response = match result {
        Ok(v) => axum::Json(v).into_response(),
        Err(e) => (
            e.status,
            [("x-amzn-errortype", e.code)],
            axum::Json(json!({"message":e.message})),
        )
            .into_response(),
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        uuid::Uuid::new_v4().to_string().parse().unwrap(),
    );
    response
}
struct HttpState {
    store: std::sync::Arc<Store>,
    worker: tokio::task::JoinHandle<()>,
}
impl Drop for HttpState {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

/// Embed the service and its delivery worker. Dependencies resolve through discovery.
/// Dropping all router clones cancels polling, preserving pending source receipts.
pub fn router(
    data: impl AsRef<std::path::Path>,
    services: crate::discovery::Discovery,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::{DefaultBodyLimit, State};
    use std::sync::Arc;
    tokio::runtime::Handle::try_current()?;
    let store = Arc::new(Store::open(data.as_ref())?);
    let worker = worker(&store, "", Some(services));
    let state = Arc::new(HttpState { store, worker });
    Ok(axum::Router::new()
        .fallback(
            |State(state): State<Arc<HttpState>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                http(&state.store, &ctx, &method, &uri, &headers, body)
            },
        )
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .with_state(state))
}

fn source_parameters(v: &Value) -> &Value {
    let key = match v["Source"].as_str().unwrap_or_default().split(':').nth(2) {
        Some("kinesis") => "KinesisStreamParameters",
        Some("dynamodb") => "DynamoDBStreamParameters",
        Some("kafka") => "ManagedStreamingKafkaParameters",
        _ => "SqsQueueParameters",
    };
    &v["SourceParameters"][key]
}
fn dead_letter(v: &Value) -> Option<&str> {
    source_parameters(v)["DeadLetterConfig"]["Arn"].as_str()
}

fn scram_secret(v: &Value) -> Option<&str> {
    v["SourceParameters"]["ManagedStreamingKafkaParameters"]["Credentials"]["SaslScram512Auth"]
        .as_str()
}
