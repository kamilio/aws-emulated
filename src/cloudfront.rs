//! CloudFront management and local origin delivery.
mod access;
mod anycast;
pub(crate) mod certificates;
mod connection_groups;
mod control;
pub(crate) mod cache;
mod ttl;
mod deployment;
pub(crate) mod functions;
mod keys;
mod logging;
mod monitoring;
pub(crate) mod standard_logs;
#[cfg(feature = "logs")]
mod v2_logs;
pub(crate) mod realtime_logs;
pub use functions::reconcile as reconcile_functions;
pub use standard_logs::deliver as deliver_standard_logs;
pub(crate) mod keyvaluestore;
pub use certificates::reconcile as reconcile_certificates;
pub(crate) mod origins;
mod policies;
mod ranges;
mod serving;
mod signed;
mod tenants;
mod tls;
mod transport;
mod vpc_origins;
mod websocket;
pub use serving::{middleware, middleware_discovered, request as serve};
pub use tls::{Viewer, bind as bind_viewer};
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
    service.is_none_or(|s| s == "cloudfront")
        && (uri.path().starts_with("/2020-05-31/")
            || matches!(
                uri.path(),
                "/_aws/cloudfront/viewer" | "/_aws/cloudfront/ca.pem"
            ))
}

pub struct Output {
    status: StatusCode,
    root: &'static str,
    value: Value,
    etag: Option<(&'static str, String)>,
    location: Option<String>,
    body: Option<Bytes>,
}
impl Output {
    fn new(root: &'static str, value: Value) -> Self {
        Self {
            status: StatusCode::OK,
            root,
            value,
            etag: None,
            location: None,
            body: None,
        }
    }
    fn version(mut self, etag: String) -> Self {
        self.etag = Some(("etag", etag));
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
    if let Some(response) = tls::metadata(store, method, uri) {
        return response;
    }
    let result = (|| {
        let (ctx, root, input, query) = request_input(store, ctx, uri, headers, &body)?;
        if let Some(request) = functions::request(method, uri, headers, &root, &input, &query)? {
            return functions::local(store, &ctx, request);
        }

        if let Some((action, input)) =
            keyvaluestore::request(method, uri, headers, &root, &input, &query)?
        {
            return keyvaluestore::local(store, &ctx, action, &input);
        }
        let write = control::Write::prepare(
            &*store.lock()?,
            &ctx,
            method,
            uri.path(),
            &query,
            headers,
            &root,
            &input,
        )?;
        let logging = write
            .as_ref()
            .map(|write| standard_logs::prepare_local(store, &ctx, write))
            .transpose()?
            .flatten();
        let admission = write
            .as_ref()
            .map(|write| certificates::prepare(store, &ctx, write))
            .transpose()?
            .flatten();
        if let Some(admission) = &admission {
            admission.acquire_local()?;
        }
        commit(
            store,
            &ctx,
            method,
            uri,
            headers,
            &root,
            input,
            query,
            write,
            logging.as_ref(),
            admission.as_ref().map(|a| a.token()),
        )
    })();
    if *method != Method::GET
        && let Err(error) = certificates::reconcile_local(store)
    {
        tracing::warn!(%error, "CloudFront certificate cleanup will retry");
    }
    respond(result)
}
#[allow(clippy::too_many_arguments)]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    discovery: Option<&crate::discovery::Discovery>,
) -> Response {
    if let Some(response) = tls::metadata(store, method, uri) {
        return response;
    }
    let result = async {
        let (ctx, root, input, query) = request_input(store, ctx, uri, headers, &body)?;
        if let Some(request) = functions::request(method, uri, headers, &root, &input, &query)? {
            return functions::dispatch(store, &ctx, discovery, request).await;
        }

        if let Some((action, input)) =
            keyvaluestore::request(method, uri, headers, &root, &input, &query)?
        {
            return keyvaluestore::dispatch(store, &ctx, discovery, action, &input).await;
        }
        let write = control::Write::prepare(
            &*store.lock()?,
            &ctx,
            method,
            uri.path(),
            &query,
            headers,
            &root,
            &input,
        )?;
        let logging = if let Some(write) = &write {
            standard_logs::prepare(store, discovery, &ctx, write).await?
        } else {
            None
        };
        let admission = write
            .as_ref()
            .map(|write| certificates::prepare(store, &ctx, write))
            .transpose()?
            .flatten();
        if let Some(admission) = &admission {
            admission.acquire(discovery).await?;
        }
        commit(
            store,
            &ctx,
            method,
            uri,
            headers,
            &root,
            input,
            query,
            write,
            logging.as_ref(),
            admission.as_ref().map(|a| a.token()),
        )
    }
    .await;
    if *method != Method::GET
        && let Err(error) = reconcile_certificates(store, discovery).await
    {
        tracing::warn!(%error, "CloudFront certificate cleanup will retry");
    }
    respond(result)
}
fn request_input(
    store: &Store,
    ctx: &Context,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(Context, String, Value, Value), Error> {
    let mut ctx = ctx.clone();
    ctx.resolve_credentials(store, headers, uri)?;
    let (root, input) = xml::decode(body)?;
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .map(|(k, v)| (k.into_owned(), json!(v)))
        .collect();
    Ok((ctx, root, input, Value::Object(query)))
}
#[allow(clippy::too_many_arguments)]
fn commit(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    root: &str,
    input: Value,
    query: Value,
    write: Option<control::Write>,
    logging: Option<&Value>,
    token: Option<&str>,
) -> Result<Output, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let before = tx.total_changes();
    let out = if let Some(write) = write {
        write.save(&tx, ctx, token, logging)?
    } else {
        control::dispatch(&tx, ctx, method, uri.path(), &query, headers, root, input)?
    };
    let changed = tx.total_changes() != before;
    tx.commit()?;
    if changed {
        let parts = uri.path().split('/').collect::<Vec<_>>();
        match parts.as_slice() {
            [_, _, "distribution" | "distribution-tenant", id, "invalidation"] if method==Method::POST =>
                store.edge_cache.lock().unwrap().invalidate(id,items(&out.value["InvalidationBatch"]["Paths"])),
            [_, _, "distribution" | "distribution-tenant", id] if matches!(*method,Method::PUT|Method::DELETE) =>
                store.edge_cache.lock().unwrap().invalidate(id,&[]),
            _ if out.root == "Distribution" => store.edge_cache.lock().unwrap().invalidate(text(&out.value,"Id"),&[]),
            _ => {}
        }
    }
    Ok(out)
}
pub fn respond(result: Result<Output, Error>) -> Response {
    let out = result.unwrap_or_else(|e| Output {
        status: e.status,
        ..Output::new(
            "ErrorResponse",
            json!({"Error":{"Type":"Sender","Code":e.code,"Message":e.message},"RequestId":etag()}),
        )
    });
    let content_type = if out.body.is_some() {
        "application/octet-stream"
    } else {
        "text/xml"
    };
    let body = out.body.unwrap_or_else(|| {
        if out.root.is_empty() {
            Bytes::new()
        } else {
            Bytes::from(xml::encode(out.root, &out.value))
        }
    });
    let mut response = (
        out.status,
        [
            ("content-type", content_type),
            ("x-amzn-requestid", &etag()),
        ],
        body,
    )
        .into_response();
    if let Some((name, v)) = out.etag {
        response
            .headers_mut()
            .insert(name, v.parse().expect("generated etag"));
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
                let ctx = Context::from_request(&headers, &uri, "");
                handle_discovered(&store, &ctx, &method, &uri, &headers, body, None).await
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(128 * 1024 * 1024))
        .layer(axum::middleware::from_fn_with_state(
            store.clone(),
            middleware,
        ))
        .with_state(store))
}
