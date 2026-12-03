//! CloudFront management and local origin delivery.
mod control;
mod policies;
mod serving;
pub use serving::request as serve;
mod xml;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidArgument", message)
}
fn error(code: &str, message: &str, status: StatusCode) -> Error {
    let mut e = Error::new(code, message);
    e.status = status;
    e
}
fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_default()
}
fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn boolean(v: &Value) -> Result<bool, Error> {
    match v {
        Value::Bool(b) => Ok(*b),
        Value::String(s) if s == "true" => Ok(true),
        Value::String(s) if s == "false" => Ok(false),
        _ => Err(invalid("Expected a boolean")),
    }
}
fn number(v: &Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}
fn items(v: &Value) -> &[Value] {
    v["Items"].as_array().map(Vec::as_slice).unwrap_or_default()
}
fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}
fn etag() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn identifier(prefix: &str) -> String {
    format!(
        "{prefix}{}",
        uuid::Uuid::new_v4().simple().to_string()[..13].to_uppercase()
    )
}

pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let query: Vec<_> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()).collect();
    if query.iter().any(|(k, _)| k == "AWSAccessKeyId")
        || headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.starts_with("AWS "))
    {
        return false;
    }
    let service = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|a| a.split("Credential=").nth(1))
        .and_then(|c| c.split('/').nth(3))
        .map(str::to_owned)
        .or_else(|| {
            query
                .iter()
                .find(|(k, _)| k == "X-Amz-Credential")
                .and_then(|(_, v)| v.split('/').nth(3).map(str::to_owned))
        });
    service.is_none_or(|s| s == "cloudfront") && uri.path().starts_with("/2020-05-31/")
}

pub struct Output {
    status: StatusCode,
    root: &'static str,
    value: Value,
    etag: Option<String>,
    location: Option<String>,
}
impl Output {
    fn new(root: &'static str, value: Value) -> Self {
        Self {
            status: StatusCode::OK,
            root,
            value,
            etag: None,
            location: None,
        }
    }
    fn version(mut self, etag: String) -> Self {
        self.etag = Some(etag);
        self
    }
    fn created(mut self, location: String) -> Self {
        self.status = StatusCode::CREATED;
        self.location = Some(location);
        self
    }
    fn empty(status: StatusCode) -> Self {
        Self {
            status,
            ..Self::new("", Value::Null)
        }
    }
}
pub fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let mut ctx = ctx.clone();
    respond((|| {
        ctx.resolve_credentials(store, headers, uri)?;
        let (root, input) = xml::decode(&body)?;
        let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .map(|(k, v)| (k.into_owned(), json!(v)))
            .collect();
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let out = control::dispatch(
            &tx,
            &ctx,
            method,
            uri.path(),
            &Value::Object(query),
            headers,
            &root,
            input,
        )?;
        tx.commit()?;
        Ok(out)
    })())
}
pub fn respond(result: Result<Output, Error>) -> Response {
    let out = result.unwrap_or_else(|e| Output {
        status: e.status,
        ..Output::new(
            "ErrorResponse",
            json!({"Error":{"Type":"Sender","Code":e.code,"Message":e.message},"RequestId":etag()}),
        )
    });
    let body = if out.root.is_empty() {
        String::new()
    } else {
        xml::encode(out.root, &out.value)
    };
    let mut response = (
        out.status,
        [("content-type", "text/xml"), ("x-amzn-requestid", &etag())],
        body,
    )
        .into_response();
    if let Some(v) = out.etag {
        response
            .headers_mut()
            .insert("etag", v.parse().expect("generated etag"));
    }
    if let Some(v) = out.location {
        response
            .headers_mut()
            .insert("location", v.parse().expect("generated location"));
    }
    response
}
/// Embed the CloudFront API with its own persistent store.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::State;
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                if let Some(response) =
                    serve(&store, &method, &uri, &headers, body.clone(), None).await
                {
                    return response;
                }
                let ctx = Context::from_request(&headers, &uri, "");
                handle(&store, &ctx, &method, &uri, &headers, body)
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(128 * 1024 * 1024))
        .with_state(store))
}
