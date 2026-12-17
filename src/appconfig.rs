//! Persistent AppConfig applications, hosted configurations and deployments.
mod deployments;
mod extensions;
mod experiments;
mod exposure;
mod feature_flags;
mod runs;
mod resources;
mod settings;
mod retrieval;
mod versions;
mod validators;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

type Query = Vec<(String, String)>;
fn query<'a>(q: &'a Query, key: &str) -> Option<&'a str> {
    q.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn missing() -> Error {
    let mut e = Error::new("ResourceNotFoundException", "AppConfig resource not found");
    e.status = StatusCode::NOT_FOUND;
    e
}
fn conflict(message: &str) -> Error {
    let mut e = Error::new("ConflictException", message);
    e.status = StatusCode::CONFLICT;
    e
}
fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn input(body: &[u8]) -> Result<Value, Error> {
    let v = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| invalid("Invalid JSON request"))?
    };
    if !v.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    Ok(v)
}
fn id(v: &Value) -> &str {
    v["Id"].as_str().expect("stored resource ID")
}
fn path(kind: &str, parent: &str, id: &str) -> String {
    if parent.is_empty() {
        format!("{kind}/{id}")
    } else {
        format!("{parent}/{kind}/{id}")
    }
}
fn get(db: &Connection, ctx: &Context, key: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",
            params![ctx.account, ctx.region, key],
            |r| r.get(0),
        )
        .optional()?;
    raw.map(|v| serde_json::from_str(&v).map_err(Error::from))
        .transpose()?
        .ok_or_else(missing)
}
fn rows(db: &Connection, ctx: &Context, kind: &str, parent: &str) -> Result<Vec<Value>, Error> {
    let mut q=db.prepare("SELECT document FROM appconfig_resources WHERE account=?1 AND region=?2 AND kind=?3 AND coalesce(parent,'')=?4 ORDER BY path")?;
    let values = q.query_map(params![ctx.account, ctx.region, kind, parent], |r| {
        r.get::<_, String>(0)
    })?;
    values.map(|v| Ok(serde_json::from_str(&v?)?)).collect()
}
fn resolve(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
    name: &str,
) -> Result<Value, Error> {
    if kind == "deploymentstrategy" {
        if let Some(v) = resources::builtin(name) {
            return Ok(v);
        }
    }
    match get(db, ctx, &path(kind, parent, name)) {
        Ok(v) => return Ok(v),
        Err(e) if e.code == "ResourceNotFoundException" => {}
        Err(e) => return Err(e),
    }
    let mut matches = rows(db, ctx, kind, parent)?
        .into_iter()
        .filter(|v| v["Name"].as_str() == Some(name));
    let v = matches.next().ok_or_else(missing)?;
    if matches.next().is_some() {
        return Err(invalid("Resource name is ambiguous; use its ID"));
    }
    Ok(v)
}
fn save(db: &Connection, ctx: &Context, key: &str, v: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE appconfig_resources SET document=?4 WHERE account=?1 AND region=?2 AND path=?3",
        params![ctx.account, ctx.region, key, v.to_string()],
    )?;
    Ok(())
}
fn page(
    mut rows: Vec<Value>,
    ctx: &Context,
    scope: &str,
    key: &str,
    q: &Query,
) -> Result<Value, Error> {
    let max = query(q, "max_results")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| invalid("Invalid max_results"))?
        .unwrap_or(50);
    if !(1..=50).contains(&max) {
        return Err(invalid("max_results must be between 1 and 50"));
    }
    let scope = json!([ctx.account, ctx.region, scope]);
    let cursor = |v: &Value| {
        if let Some(n) = v[key].as_u64() {
            format!("{n:020}")
        } else {
            v[key].as_str().unwrap_or_default().to_owned()
        }
    };
    let descending = matches!(key, "DeploymentNumber" | "Run");
    rows.sort_by_key(&cursor);
    if descending {
        rows.reverse();
    }
    if let Some(token) = query(q, "next_token") {
        if token.len() > 8192 {
            return Err(invalid("Invalid next_token"));
        }
        let value: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid next_token"))?,
        )
        .map_err(|_| invalid("Invalid next_token"))?;
        if value["scope"] != scope || !value["after"].is_string() {
            return Err(invalid("Invalid next_token scope"));
        }
        rows.retain(|v| {
            if descending {
                cursor(v).as_str() < value["after"].as_str().unwrap()
            } else {
                cursor(v).as_str() > value["after"].as_str().unwrap()
            }
        });
    }
    let more = rows.len() > max;
    rows.truncate(max);
    let next = more.then(|| {
        URL_SAFE_NO_PAD
            .encode(json!({"scope":scope,"after":cursor(rows.last().unwrap())}).to_string())
    });
    let mut response = json!({"Items":rows});
    if let Some(next) = next {
        response["NextToken"] = json!(next);
    }
    Ok(response)
}
fn json_response(status: u16, v: Value) -> Response {
    (StatusCode::from_u16(status).unwrap(), axum::Json(v)).into_response()
}
fn empty() -> Response {
    StatusCode::NO_CONTENT.into_response()
}
fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Distinguish AppConfig from other REST services with overlapping resource paths.
pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let credential = header(headers, "authorization")
        .and_then(|v| v.split("Credential=").nth(1))
        .map(str::to_owned)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "X-Amz-Credential")
                .map(|(_, v)| v.into_owned())
        });
    credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("appconfig")
        && !matches!(uri.path(), "/configuration" | "/configurationsessions")
}
fn request_path(uri: &Uri) -> Result<Vec<String>, Error> {
    uri.path().trim_start_matches('/').split('/').map(|v| {
        percent_encoding::percent_decode_str(v).decode_utf8().map(|v| v.into_owned())
            .map_err(|_| invalid("Invalid path encoding"))
    }).collect()
}
fn request_query(uri: &Uri) -> Query {
    url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .map(|(k,v)| (k.into_owned(),v.into_owned())).collect()
}
fn respond(result: Result<Response, Error>) -> Response {
    let mut response = result.unwrap_or_else(|e| e.json_response());
    response.headers_mut().insert("x-amzn-requestid", uuid::Uuid::new_v4().to_string().parse().unwrap());
    response
}
fn execute(
    store: &Store, ctx: &Context, method: &Method, uri: &Uri, headers: &HeaderMap,
    body: Bytes, validated: Option<&validators::Snapshot>,
) -> Result<Response, Error> {
    let mut ctx = ctx.clone();
    ctx.resolve_credentials(store, headers, uri)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let q = request_query(uri);
    let pieces = request_path(uri)?;
    let p: Vec<&str> = pieces.iter().map(String::as_str).collect();
    let current = validators::prepare(&tx, &ctx, method, &p, &q, &body)?;
    if let Some(validated) = validated {
        if current.as_ref() != Some(validated) {
            return Err(conflict("Configuration or deployment resources changed during validation; retry the request"));
        }
    } else if let Some(current) = &current {
        current.synchronous()?;
    }
    let result = match header(headers, "x-amz-target") {
        Some("AwsEmulatedAppConfig.ResolveConfiguration" | "AwsEmulatedAppConfig.ReadConfiguration") if *method == Method::POST =>
            json_response(200,retrieval::data(&tx,&ctx,header(headers,"x-amz-target").unwrap(),&input(&body)?)?),
        _ => dispatch(&tx, &ctx, method, &p, &q, headers, &body)?,
    };
    tx.commit()?;
    Ok(result)
}
/// Handle AppConfig atomically, including JSON Schema validators.
/// Lambda validators require the asynchronous `http_discovered` entry point.
pub fn http(
    store: &Store, ctx: &Context, method: &Method, uri: &Uri, headers: &HeaderMap, body: Bytes,
) -> Response {
    respond(execute(store,ctx,method,uri,headers,body,None))
}
/// Execute validators outside the store lock and recheck their inputs before deployment.
/// Previously bound local/independent Lambda ownership survives module changes.
pub async fn http_discovered(
    store: &Store, ctx: &Context, method: &Method, uri: &Uri, headers: &HeaderMap, body: Bytes,
    services: Option<&crate::discovery::Discovery>,
    #[cfg(feature="lambda")] runtimes: Option<&std::sync::Arc<crate::lambda::Runtimes>>,
) -> Response {
    let result = async {
        let mut context = ctx.clone();
        context.resolve_credentials(store,headers,uri)?;
        let snapshot = {
            let db = store.lock()?;
            let pieces = request_path(uri)?;
            let p: Vec<_> = pieces.iter().map(String::as_str).collect();
            validators::prepare(&db,&context,method,&p,&request_query(uri),&body)?
        };
        if let Some(snapshot) = &snapshot {
            snapshot.run(store,&context,services,#[cfg(feature="lambda")] runtimes).await?;
        }
        execute(store,ctx,method,uri,headers,body,snapshot.as_ref())
    }.await;
    respond(result)
}

fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Query,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response, Error> {
    if matches!(p.first(), Some(&"extensions" | &"extensionassociations")) { return extensions::http(db,ctx,method,p,q,headers,body); }
    if p == ["settings"] { return settings::http(db,ctx,method,&input(body)?); }
    match p {
        ["experimentdefinitions"] | ["applications", _, "experimentdefinitions"]
        | ["applications", _, "experimentdefinitions", _] =>
            return experiments::http(db, ctx, method, p, q, body),
        ["applications", _, "experimentdefinitions", _, "experimentruns", ..] =>
            return runs::http(db, ctx, method, p, q, body),
        _ => {}
    }
    if p.first() == Some(&"tags") {
        return resources::tags(db, ctx, method, p, q, &input(body)?);
    }
    if p.first() == Some(&"deploymentstrategies") || p.first() == Some(&"deployementstrategies") {
        return resources::http(
            db,
            ctx,
            method,
            "deploymentstrategy",
            "",
            p.get(1).copied(),
            q,
            &input(body)?,
        );
    }
    if p.first() != Some(&"applications") {
        return Err(Error::unsupported("AppConfig route"));
    }
    if p.len() <= 2 {
        return resources::http(
            db,
            ctx,
            method,
            "application",
            "",
            p.get(1).copied(),
            q,
            &input(body)?,
        );
    }
    if p.len() == 6 && p[2] == "environments" && p[4] == "configurations" && *method == Method::GET
    {
        return retrieval::legacy(db, ctx, p[1], p[3], p[5], q, header(headers, "accept"));
    }
    let app = resolve(db, ctx, "application", "", p[1])?;
    let app_path = path("application", "", id(&app));
    if *method == Method::DELETE && p.len()==4 && matches!(p[2],"configurationprofiles"|"environments") {
        settings::check(db,ctx,if p[2]=="environments" {"environment"} else {"configurationprofile"},&app_path,p[3],headers)?;
    }
    match p[2] {
        "configurationprofiles" if p.len() <= 4 => resources::http(
            db,
            ctx,
            method,
            "configurationprofile",
            &app_path,
            p.get(3).copied(),
            q,
            &input(body)?,
        ),
        "environments" if p.len() <= 4 => resources::http(
            db,
            ctx,
            method,
            "environment",
            &app_path,
            p.get(3).copied(),
            q,
            &input(body)?,
        ),
        "configurationprofiles" if p.len() == 5 && p[4] == "validators" && *method == Method::POST => Ok(empty()),
        "configurationprofiles"
            if matches!(p.len(), 5 | 6) && p[4] == "hostedconfigurationversions" =>
        {
            let profile = resolve(db, ctx, "configurationprofile", &app_path, p[3])?;
            versions::http(
                db,
                ctx,
                method,
                &app_path,
                &profile,
                p.get(5).copied(),
                q,
                headers,
                body,
            )
        }
        "environments" if matches!(p.len(), 5 | 6) && p[4] == "deployments" => {
            let env = resolve(db, ctx, "environment", &app_path, p[3])?;
            deployments::http(
                db,
                ctx,
                method,
                &app_path,
                &env,
                p.get(5).copied(),
                q,
                headers,
                &input(body)?,
            )
        }
        _ => Err(Error::unsupported("AppConfig route")),
    }
}
/// Embed AppConfig without other service modules or the CLI.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::{DefaultBodyLimit, State};
    use std::sync::Arc;
    let store = Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                http(&store, &ctx, &method, &uri, &headers, body)
            },
        )
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .with_state(store))
}

#[cfg(feature = "appconfigdata")]
pub(crate) fn configuration(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = retrieval::data(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}

/// Advance elapsed deployment bake periods and deliver completion notifications.
pub fn tick(store: &Store) -> Result<(), Error> {
    let mut db=store.lock()?;
    let tx=db.transaction()?;
    deployments::tick(&tx)?;
    tx.commit()?;
    Ok(())
}
