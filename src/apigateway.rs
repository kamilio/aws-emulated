//! REST API Gateway control plane and deployed HTTP, Lambda and AWS service integrations.
mod authorizers;
pub(crate) mod control;
mod domains;
mod mappings;
mod documentation;
#[cfg(not(feature = "apigatewayv2"))]
#[path = "gateway/hosts.rs"]
mod hosts;
#[cfg(not(feature = "apigatewayv2"))]
#[path = "apigatewayv2/conditions.rs"]
mod conditions;
#[cfg(not(feature = "apigatewayv2"))]
pub use hosts::{is_custom_domain, routing_rule};
mod versions;
mod models;
mod sdk;
mod sdk_types;
mod responses;
mod openapi;
mod runtime;
mod usage;
mod validation;
mod vpc_links;
mod private;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
pub use runtime::{invoke, invoke_discovered, is_invocation};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

// Backend ownership belongs to the API, including its deployed snapshots.
// Existing service catalogs stay authoritative when modules are removed.
fn local_backend(db: &Connection, api: &str, service: &str) -> Result<bool, Error> {
    if let Some(remote) = db
        .query_row(
            "SELECT remote FROM rest_gateway_backends WHERE api=?1 AND service=?2",
            params![api, service],
            |r| r.get::<_, bool>(0),
        )
        .optional()?
    {
        return Ok(!remote);
    }
    let catalog = match service {
        "sqs" => "queues",
        "dynamodb" => "dynamodb_tables",
        "states" => "stepfunctions_machines",
        "lambda" => "lambda_functions",
        "cognito-idp" => "cognito_resources",
        _ => return Err(invalid("Unsupported AWS backend")),
    };
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [catalog],
        |r| r.get(0),
    )?;
    db.execute(
        "INSERT INTO rest_gateway_backends(api,service,remote) VALUES(?1,?2,?3)",
        params![api, service, !local],
    )?;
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
    // Management paths are also legal S3 bucket/object paths. SDK signing
    // scope selects the service; unsigned application invocations route separately.
    if credential.as_deref().and_then(|v| v.split('/').nth(3)) != Some("apigateway") {
        return false;
    }
    // When both APIs are compiled, /v2 belongs to the HTTP/WebSocket control plane.
    // A REST-only build still reports unsupported v2 calls instead of handing them to S3.
    !cfg!(feature = "apigatewayv2")
        || !(uri.path() == "/v2" || uri.path().starts_with("/v2/"))
}
pub fn handle(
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
        if usage::is_import(method, uri) {
            return Ok((
                StatusCode::CREATED,
                axum::Json(usage::import(store, &ctx, uri, &body)?),
            )
                .into_response());
        }
        let input = parse(method, uri, &body)?;
        apply(store, &ctx, method, uri, headers, &input, &[])
    })();
    response(result)
}

#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&crate::discovery::Discovery>,
) -> Response {
    let Some(services) = services else {
        return handle(store, ctx, method, uri, headers, body);
    };
    if !((*method == Method::POST && uri.path().trim_end_matches('/') == "/vpclinks")
        || (matches!(*method, Method::PUT | Method::PATCH) && uri.path().trim_end_matches('/').ends_with("/integration"))
        || openapi::is_import(method, uri))
    {
        return handle(store, ctx, method, uri, headers, body);
    }
    response(async {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let input = parse(method, uri, &body)?;
        let checked = private::prepare(store, &ctx, services, &input, openapi::is_import(method, uri)).await?;
        apply(store, &ctx, method, uri, headers, &input, &checked)
    }.await)
}

fn parse(method: &Method, uri: &Uri, body: &[u8]) -> Result<Value, Error> {
    let input = if openapi::is_import(method, uri)
        || (*method == Method::PUT && uri.path().ends_with("/documentation/parts"))
    {
        if body.len() > 6 * 1024 * 1024 {
            return Err(invalid("API definitions must not exceed 6 MiB"));
        }
        serde_yaml_ng::from_slice(body)
            .map_err(|_| invalid("Invalid JSON or YAML API definition"))?
    } else if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| invalid("Invalid JSON"))?
    };
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    Ok(input)
}

fn apply(store: &Store, ctx: &Context, method: &Method, uri: &Uri, headers: &HeaderMap, input: &Value, checked: &[Value]) -> Result<Response, Error> {
    if *method == Method::GET && uri.path().contains("/sdks/") {
        let parts = uri.path().trim_matches('/').split('/').collect::<Vec<_>>();
        if let ["restapis", aid, "stages", stage, "sdks", kind] = parts.as_slice() {
            return sdk::generate(store, ctx, uri, aid, stage, kind);
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for lb in checked {
        let owner = params![required(lb,"LoadBalancerArn")?, required(lb,"Type")?, required(lb,"VpcId")?];
        tx.execute("INSERT OR IGNORE INTO rest_gateway_remote_balancers(arn,kind,vpc) VALUES(?1,?2,?3)", owner)?;
        if !tx.query_row("SELECT EXISTS(SELECT 1 FROM rest_gateway_remote_balancers WHERE arn=?1 AND kind=?2 AND vpc=?3)", owner, |row| row.get::<_,bool>(0))? {
            return Err(conflict("Load balancer ownership changed"));
        }
    }
    if *method == Method::GET && uri.path().contains("/exports/") {
        return openapi::export(&tx, ctx, uri, headers);
    }
    let (status, output) = if openapi::is_import(method, uri) {
        openapi::import(&tx, ctx, method, uri, input)?
    } else {
        control::dispatch(&tx, ctx, method, uri, input)?
    };
    tx.commit()?;
    Ok(if status == StatusCode::NO_CONTENT {
        status.into_response()
    } else {
        (status, axum::Json(output)).into_response()
    })
}

fn response(result: Result<Response, Error>) -> Response {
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
    let mut e = Error::new(
        "NotFoundException",
        "Invalid API or resource identifier specified",
    );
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
fn now() -> Value {
    json!(chrono::Utc::now().timestamp_millis() as f64 / 1000.0)
}
fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn api(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT document FROM rest_gateway_apis WHERE id=?1 AND account=?2 AND region=?3",
            params![id, ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}
fn save_api(db: &Connection, id: &str, value: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE rest_gateway_apis SET document=?2 WHERE id=?1",
        params![id, value.to_string()],
    )?;
    Ok(())
}
fn resource(db: &Connection, api: &str, kind: &str, id: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT document FROM rest_gateway_resources WHERE api=?1 AND kind=?2 AND id=?3",
            params![api, kind, id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}
fn resources(db: &Connection, api: &str, kind: &str) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare(
        "SELECT document FROM rest_gateway_resources WHERE api=?1 AND kind=?2 ORDER BY id",
    )?;
    let rows = stmt
        .query_map(params![api, kind], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|s| serde_json::from_str(&s).map_err(Into::into))
        .collect()
}
fn save(db: &Connection, api: &str, kind: &str, id: &str, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO rest_gateway_resources(api,kind,id,document) VALUES(?1,?2,?3,?4) ON CONFLICT(api,kind,id) DO UPDATE SET document=excluded.document",params![api,kind,id,value.to_string()])?;
    Ok(())
}
fn delete(db: &Connection, api: &str, kind: &str, id: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM rest_gateway_resources WHERE api=?1 AND kind=?2 AND id=?3",
        params![api, kind, id],
    )?;
    Ok(())
}
fn decode(value: &str) -> Result<String, Error> {
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|v| v.into_owned())
        .map_err(|_| invalid("Invalid path encoding"))
}
fn page(ctx: &Context, uri: &Uri, values: Vec<Value>) -> Result<Value, Error> {
    page_by(ctx, uri, values, "id")
}
fn page_by(ctx: &Context, uri: &Uri, values: Vec<Value>, key: &str) -> Result<Value, Error> {
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<std::collections::BTreeMap<_, _>>();
    let limit = query
        .get("limit")
        .map(|v| v.parse::<usize>().map_err(|_| invalid("Invalid limit")))
        .transpose()?
        .unwrap_or(25);
    if !(1..=500).contains(&limit) {
        return Err(invalid("Limit must be between 1 and 500"));
    }
    let scope = json!(
        query
            .iter()
            .filter(|(key, _)| !matches!(key.as_ref(), "position" | "limit"))
            .collect::<std::collections::BTreeMap<_, _>>()
    );
    let after = if let Some(token) = query.get("position") {
        let raw = URL_SAFE_NO_PAD
            .decode(token.as_bytes())
            .map_err(|_| invalid("Invalid position"))?;
        let token: Value = serde_json::from_slice(&raw).map_err(|_| invalid("Invalid position"))?;
        if token["account"] != ctx.account
            || token["region"] != ctx.region
            || token["path"] != uri.path()
            || token
                .get("query")
                .map_or(!scope.as_object().expect("query").is_empty(), |v| {
                    v != &scope
                })
        {
            return Err(invalid("Invalid position scope"));
        }
        required(&token, "after")?.to_owned()
    } else {
        String::new()
    };
    let mut values = values
        .into_iter()
        .filter(|v| v[key].as_str().unwrap_or_default() > after.as_str())
        .collect::<Vec<_>>();
    values.sort_by(|a, b| a[key].as_str().cmp(&b[key].as_str()));
    let more = values.len() > limit;
    values.truncate(limit);
    let mut result = json!({"item":values});
    if more {
        result["position"]=json!(URL_SAFE_NO_PAD.encode(json!({"account":ctx.account,"region":ctx.region,"path":uri.path(),"query":scope,"after":result["item"][limit-1][key]}).to_string()));
    }
    Ok(result)
}
