//! Optional HTTP API Gateway control plane and local HTTP proxy integrations.
mod authorizers;
mod control;
pub(crate) mod connections;
mod domains;
mod portals;
mod rules;
mod conditions;
#[path = "gateway/hosts.rs"]
mod hosts;
pub use hosts::{is_custom_domain, routing_rule};
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub use discovered::handle as handle_discovered;
#[cfg(feature = "discovery")]
pub use vpc_links::network::cleanup as cleanup_networks;
#[cfg(feature = "discovery")]
pub use runtime::invoke_discovered;
mod openapi;
mod models;
mod responses;
mod runtime;
mod validation;
pub(crate) mod vpc_links;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
pub use runtime::invoke;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

// Each HTTP API retains its function owner across deployments and feature changes.
fn local_lambda(db: &Connection, api: &str) -> Result<bool, Error> {
    if let Some(remote) = db.query_row(
        "SELECT remote FROM apigateway_lambda_backends WHERE api=?1", [api], |r| r.get::<_,bool>(0),
    ).optional()? {
        return Ok(!remote);
    }
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='lambda_functions')",
        [], |r| r.get(0),
    )?;
    db.execute("INSERT INTO apigateway_lambda_backends(api,remote) VALUES(?1,?2)",params![api,!local])?;
    Ok(local)
}

pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let credential = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split("Credential=").nth(1))
        .map(str::to_owned)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "X-Amz-Credential")
                .map(|(_, v)| v.into_owned())
        });
    if credential
        .as_deref()
        .and_then(|v| v.split('/').nth(3))
        .is_some_and(|v| v != "apigateway")
        || uri.query().is_some_and(|q| {
            url::form_urlencoded::parse(q.as_bytes()).any(|(k, _)| k == "AWSAccessKeyId")
        })
    {
        return false;
    }
    if credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("apigateway") {
        return !cfg!(feature = "apigateway") || uri.path() == "/v2" || uri.path().starts_with("/v2/");
    }
    matches!(uri.path().strip_prefix("/v2/").and_then(|p| p.split('/').next()), Some("portals" | "portalproducts"))
        || uri.path() == "/v2/domainnames"
        || uri.path().starts_with("/v2/domainnames/")
        || uri.path() == "/v2/vpclinks"
        || uri.path().starts_with("/v2/vpclinks/")
        || uri.path() == "/v2/apis"
        || uri.path().starts_with("/v2/apis/")
        || uri.path().starts_with("/v2/tags/")
}

pub fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    handle_checked(store, ctx, method, uri, headers, body, &[])
}

#[allow(clippy::too_many_arguments)]
fn handle_checked(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    zones: &[Value],
) -> Response {
    let mut ctx = ctx.clone();
    let result = (|| {
        ctx.resolve_credentials(store, headers, uri)?;
        let input = input(&body)?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let output = if *method == Method::GET
            && uri.path().starts_with("/v2/apis/")
            && uri.path().split('/').nth(4) == Some("exports")
        {
            openapi::export(&tx, &ctx, uri)?
        } else {
            let (status, value) = control::dispatch(&tx, &ctx, method, uri, &input, zones)?;
            if status == StatusCode::NO_CONTENT {
                status.into_response()
            } else {
                (status, axum::Json(value)).into_response()
            }
        };
        tx.commit()?;
        Ok(output)
    })();
    let mut response = result.unwrap_or_else(error_response);
    response.headers_mut().insert(
        "x-amzn-requestid",
        uuid::Uuid::new_v4().to_string().parse().expect("UUID"),
    );
    response
}
fn error_response(error: Error) -> Response {
    (
        error.status,
        [("x-amzn-errortype", error.code)],
        axum::Json(json!({"message":error.message})),
    )
        .into_response()
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn missing() -> Error {
    let mut e = Error::new("NotFoundException", "Resource not found");
    e.status = StatusCode::NOT_FOUND;
    e
}
fn conflict(message: &str) -> Error {
    let mut e = Error::new("ConflictException", message);
    e.status = StatusCode::CONFLICT;
    e
}
fn id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..10].into()
}
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn api(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let document: String = db
        .query_row(
            "SELECT document FROM apigateway_apis WHERE id=?1 AND account=?2 AND region=?3",
            params![id, ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&document)?)
}
fn resource(db: &Connection, api: &str, kind: &str, id: &str) -> Result<Value, Error> {
    let document: String = db
        .query_row(
            "SELECT document FROM apigateway_resources WHERE api=?1 AND kind=?2 AND id=?3",
            params![api, kind, id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&document)?)
}
fn resources(db: &Connection, api: &str, kind: &str) -> Result<Vec<(String, Value)>, Error> {
    let mut stmt = db.prepare(
        "SELECT id,document FROM apigateway_resources WHERE api=?1 AND kind=?2 ORDER BY id",
    )?;
    let rows = stmt
        .query_map(params![api, kind], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(id, doc)| Ok((id, serde_json::from_str(&doc)?)))
        .collect()
}
fn save(db: &Connection, api: &str, kind: &str, id: &str, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO apigateway_resources(api,kind,id,document) VALUES(?1,?2,?3,?4) ON CONFLICT(api,kind,id) DO UPDATE SET document=excluded.document", params![api,kind,id,value.to_string()])?;
    Ok(())
}

fn input(body: &[u8]) -> Result<Value, Error> {
    let input: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| invalid("Invalid JSON"))?
    };
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    Ok(input)
}
