//! AppConfig Data sessions with durable single-use tokens and independent catalogs.
use crate::{Context, Error, Store, discovery::Discovery};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn token_error(problem: &str, message: &str) -> Error {
    let mut error = invalid(message);
    error
        .details
        .insert("Reason".into(), json!("InvalidParameters"));
    error.details.insert(
        "Details".into(),
        json!({"InvalidParameters":{"ConfigurationToken":{"Problem":problem}}}),
    );
    error
}
fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn disabled() -> Error {
    Error::new(
        "ServiceDisabled",
        "The session's AppConfig catalog is unavailable",
    )
}
fn new_token() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}
fn local_catalog(store: &Store) -> Result<bool, Error> {
    Ok(store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='appconfig_resources')",[],|r|r.get(0))?)
}
async fn catalog(
    store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
    source: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match source {
        "local" => {
            #[cfg(feature = "appconfig")]
            {
                crate::appconfig::configuration(store, ctx, action, input)
            }
            #[cfg(not(feature = "appconfig"))]
            {
                let _ = (store, ctx, action, input);
                Err(disabled())
            }
        }
        "remote" => {
            services
                .ok_or_else(disabled)?
                .json(ctx, "appconfig", action, input)
                .await
        }
        _ => Err(Error::internal("Invalid AppConfig session owner")),
    }
}
/// Start a session, binding names once to IDs in the management catalog.
pub async fn start(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    for key in [
        "ApplicationIdentifier",
        "EnvironmentIdentifier",
        "ConfigurationProfileIdentifier",
    ] {
        if required(input, key)?.chars().count() > 128 {
            return Err(invalid(format!("{key} exceeds 128 characters")));
        }
    }
    let interval = match input.get("RequiredMinimumPollIntervalInSeconds") {
        Some(v) => v
            .as_u64()
            .filter(|n| (15..=86400).contains(n))
            .ok_or_else(|| {
                invalid(
                    "RequiredMinimumPollIntervalInSeconds must be an integer between 15 and 86400",
                )
            })?,
        None => 15,
    };
    let source = if local_catalog(store)? {
        "local"
    } else {
        "remote"
    };
    let binding = catalog(
        store,
        ctx,
        services,
        source,
        "AwsEmulatedAppConfig.ResolveConfiguration",
        input,
    )
    .await?;
    for key in [
        "Owner",
        "ApplicationId",
        "EnvironmentId",
        "ConfigurationProfileId",
    ] {
        required(&binding, key)?;
    }
    let document = json!({"Binding":binding,"Source":source,"Interval":interval,"EnforceInterval":input.get("RequiredMinimumPollIntervalInSeconds").is_some(),"LastVersion":null,"LastPolledAt":null});
    let token = new_token();
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("DELETE FROM appconfig_sessions WHERE expires<?1", [now()])?;
    tx.execute("INSERT INTO appconfig_sessions(token,account,region,document,expires) VALUES(?1,?2,?3,?4,?5)",params![token,ctx.account,ctx.region,document.to_string(),now()+86400.0])?;
    tx.commit()?;
    Ok(json!({"InitialConfigurationToken":token}))
}
fn session(store: &Store, ctx: &Context, token: &str) -> Result<(Value, String), Error> {
    let row:Option<(String,f64)>=store.lock()?.query_row("SELECT document,expires FROM appconfig_sessions WHERE token=?1 AND account=?2 AND region=?3",params![token,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (raw, expires) = row.ok_or_else(|| token_error("Corrupted", "Token not valid"))?;
    if now() > expires {
        return Err(token_error("Expired", "Token expired"));
    }
    let v: Value = serde_json::from_str(&raw)?;
    if v["EnforceInterval"] == true {
        if let Some(at) = v["LastPolledAt"].as_f64() {
            if now() < at + v["Interval"].as_f64().unwrap_or(15.0) {
                return Err(token_error("PollIntervalNotSatisfied", "Request too early"));
            }
        }
    }
    Ok((v, raw))
}
/// Read through the bound catalog, then atomically consume the old token and mint its successor.
/// Network failures never consume the token, and no database lock spans network requests.
pub async fn poll(
    store: &Store,
    ctx: &Context,
    token: &str,
    services: Option<&Discovery>,
) -> Result<Response, Error> {
    poll_with_accept(store, ctx, token, None, services).await
}
async fn poll_with_accept(
    store: &Store,
    ctx: &Context,
    token: &str,
    accept: Option<&str>,
    services: Option<&Discovery>,
) -> Result<Response, Error> {
    if token.is_empty() || token.len() > 8192 || token.chars().any(char::is_whitespace) {
        return Err(token_error("Corrupted", "Token not valid"));
    }
    let (mut saved, original) = session(store, ctx, token)?;
    let mut request = saved["Binding"].clone();
    request["LastVersion"] = saved["LastVersion"].clone();
    if let Some(accept) = accept {
        request["Accept"] = json!(accept);
    }
    let resolved = catalog(
        store,
        ctx,
        services,
        required(&saved, "Source")?,
        "AwsEmulatedAppConfig.ReadConfiguration",
        &request,
    )
    .await?;
    if resolved["Owner"] != saved["Binding"]["Owner"] {
        return Err(Error::internal("AppConfig catalog identity changed"));
    }
    let content = STANDARD
        .decode(
            resolved["Content"]
                .as_str()
                .ok_or_else(|| Error::internal("Missing configuration bytes"))?,
        )
        .map_err(|_| Error::internal("Invalid configuration bytes"))?;
    let next = new_token();
    let mut response = content.into_response();
    for (key, value) in [
        (
            "content-type",
            required(&resolved, "ContentType")?.to_owned(),
        ),
        (
            "version-label",
            resolved["VersionLabel"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
        ),
        ("next-poll-configuration-token", next.clone()),
        (
            "next-poll-interval-in-seconds",
            saved["Interval"].to_string(),
        ),
    ] {
        response.headers_mut().insert(
            key,
            value
                .parse()
                .map_err(|_| Error::internal("Invalid configuration response header"))?,
        );
    }
    if resolved["Version"].is_string() {
        saved["LastVersion"] = resolved["Version"].clone();
    }
    saved["LastPolledAt"] = json!(now());
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // The exact snapshot also guards against concurrent use, expiry during the read,
    // and state edits while the management owner was unavailable.
    let changed=tx.execute("DELETE FROM appconfig_sessions WHERE token=?1 AND account=?2 AND region=?3 AND document=?4 AND expires>=?5",params![token,ctx.account,ctx.region,original,now()])?;
    if changed != 1 {
        return Err(token_error("Corrupted", "Token not valid"));
    }
    tx.execute("DELETE FROM appconfig_sessions WHERE expires<?1", [now()])?;
    tx.execute("INSERT INTO appconfig_sessions(token,account,region,document,expires) VALUES(?1,?2,?3,?4,?5)",params![next,ctx.account,ctx.region,saved.to_string(),now()+86400.0])?;
    tx.commit()?;
    Ok(response)
}
/// Both AppConfig APIs sign with `appconfig`; paths identify the data service.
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
    credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("appconfig")
        && matches!(uri.path(), "/configuration" | "/configurationsessions")
}
pub async fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&Discovery>,
) -> Response {
    let result = async {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials_discovered(store, services, headers, uri)
            .await?;
        match (method.as_str(), uri.path()) {
            ("POST", "/configurationsessions") => {
                let input: Value =
                    serde_json::from_slice(&body).map_err(|_| invalid("Invalid JSON request"))?;
                Ok((
                    StatusCode::CREATED,
                    axum::Json(start(store, &ctx, &input, services).await?),
                )
                    .into_response())
            }
            ("GET", "/configuration") => {
                let token = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .find(|(k, _)| k == "configuration_token")
                    .map(|(_, v)| v.into_owned())
                    .ok_or_else(|| invalid("configuration_token is required"))?;
                poll_with_accept(
                    store,
                    &ctx,
                    &token,
                    headers.get("accept").and_then(|v| v.to_str().ok()),
                    services,
                )
                .await
            }
            _ => Err(Error::unsupported("AppConfigData route")),
        }
    }
    .await;
    let mut response = result.unwrap_or_else(|e| e.json_response());
    response.headers_mut().insert(
        "x-amzn-requestid",
        uuid::Uuid::new_v4().to_string().parse().unwrap(),
    );
    response
}
/// Embed the data service, optionally discovering an independent management catalog.
pub fn router(
    data: impl AsRef<std::path::Path>,
    services: Option<Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::{DefaultBodyLimit, State};
    use std::sync::Arc;
    let state = (Arc::new(Store::open(data.as_ref())?), services);
    Ok(axum::Router::new()
        .fallback(
            |State((store, services)): State<(Arc<Store>, Option<Discovery>)>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                http(
                    &store,
                    &ctx,
                    &method,
                    &uri,
                    &headers,
                    body,
                    services.as_ref(),
                )
                .await
            },
        )
        .layer(DefaultBodyLimit::max(16 * 1024))
        .with_state(state))
}
