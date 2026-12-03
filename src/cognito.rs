//! Persistent Cognito user pools and application clients.
use crate::{Context, Error, Store};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

/// Private local IPC returns only this issuer's published verification keys.
pub fn signing_keys(store: &Store, input: &Value) -> Result<Value, Error> {
    let issuer = required(input, "Issuer")?;
    if input.get("UserPoolArn").is_some() {
        // A scoped consumer such as REST Gateway needs the owner as well as
        // the public issuer. Read ownership and keys in one SQLite snapshot.
        let arn = required(input, "UserPoolArn")?;
        let keys: Option<String> = store.lock()?.query_row(
            "SELECT k.jwks FROM cognito_issuers k JOIN cognito_resources p ON p.id=k.pool_id AND p.kind='pool' WHERE k.issuer=?1 AND json_extract(p.document,'$.Arn')=?2",
            params![issuer, arn], |r| r.get(0),
        ).optional()?;
        return keys
            .map(|value| {
                let mut keys: Value = serde_json::from_str(&value)?;
                keys["UserPoolArn"] = json!(arn);
                Ok(keys)
            })
            .transpose()
            .map(|value| value.unwrap_or(Value::Null));
    }
    Ok(crate::cognito_catalog::keys(store, issuer)?.unwrap_or(Value::Null))
}
mod auth;
mod clients;
mod crypto;
mod domains;
mod groups;
mod hosted;
mod http;
pub use http::{request as http_request, request_discovered as http_request_discovered};
mod email;
mod oauth;
mod pools;
mod resource_servers;
mod users;
mod verification;
#[cfg(feature = "discovery")]
pub use email::deliver as deliver_emails;

/// Open an independently selectable Cognito JSON endpoint.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let endpoint = format!(
                    "{}://{}",
                    uri.scheme_str().unwrap_or("http"),
                    headers
                        .get("host")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or("localhost")
                );
                if let Some(response) =
                    http_request(store.clone(), &method, &uri, &headers, &body, &endpoint).await
                {
                    return response;
                }
                let result = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("Cognito HTTP method"));
                    }
                    let action = headers
                        .get("x-amz-target")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|target| {
                            target.strip_prefix("AWSCognitoIdentityProviderService.")
                        })
                        .ok_or_else(|| invalid("Missing Cognito action"))?;
                    let input: Value = serde_json::from_slice(&body)?;
                    let mut ctx = Context::from_request(&headers, &uri, &endpoint);
                    ctx.resolve_credentials(&store, &headers, &uri)?;
                    Ok((ctx, action.to_owned(), input))
                })();
                let result = match result {
                    Ok((ctx, action, input)) => dispatch(store, ctx, action, input).await,
                    Err(error) => Err(error),
                };
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().expect("content type"),
                );
                response
            },
        )
        .with_state(store))
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let (value, queued) = handle_checked(store, ctx, action, input, false)?;
    if !queued.is_empty() {
        return Err(Error::new(
            "CodeDeliveryFailureException",
            "Email delivery requires the discovery worker",
        ));
    }
    Ok(value)
}
fn handle_checked(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovered: bool,
) -> Result<(Value, Vec<i64>), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let previous: i64 = tx.query_row(
        "SELECT COALESCE(MAX(id),0) FROM cognito_email_outbox",
        [],
        |r| r.get(0),
    )?;
    let result = if verification::handles(action) {
        let result = verification::control(&tx, ctx, action, input, discovered);
        if result.as_ref().is_err_and(|e| {
            matches!(
                e.code.as_str(),
                "CodeMismatchException" | "ExpiredCodeException"
            )
        }) {
            // Wrong attempts and expired-code removal must persist despite the API error.
            tx.commit()?;
            return result.map(|value| (value, Vec::new()));
        }
        result
    } else if auth::handles(action) {
        auth::control(&tx, ctx, action, input)
    } else if users::handles(action) {
        users::control(&tx, ctx, action, input, discovered)
    } else if domains::handles(action) {
        domains::control(&tx, ctx, action, input)
    } else if resource_servers::handles(action) {
        resource_servers::control(&tx, ctx, action, input)
    } else if groups::handles(action) {
        groups::control(&tx, ctx, action, input)
    } else if clients::handles(action) {
        clients::control(&tx, ctx, action, input)
    } else {
        pools::control(&tx, ctx, action, input)
    }?;
    let queued = tx
        .prepare("SELECT id FROM cognito_email_outbox WHERE id>?1 ORDER BY id")?
        .query_map([previous], |r| r.get(0))?
        .collect::<Result<Vec<_>, _>>()?;
    tx.commit()?;
    Ok((result, queued))
}
fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    input[name]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{name} is required")))
}
fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    pool: &str,
    document: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO cognito_resources(account,region,kind,id,pool_id,document) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,kind,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,kind,id,pool,document.to_string()])?;
    Ok(())
}
fn load(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let document: String = db.query_row("SELECT document FROM cognito_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r|r.get(0)).optional()?.ok_or_else(|| Error::new("ResourceNotFoundException",format!("Cognito {kind} does not exist")))?;
    Ok(serde_json::from_str(&document)?)
}
fn list(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    pool: Option<&str>,
) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT document FROM cognito_resources WHERE account=?1 AND region=?2 AND kind=?3 AND (?4 IS NULL OR pool_id=?4) ORDER BY id")?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region, kind, pool], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|v| serde_json::from_str(&v).map_err(Error::from))
        .collect()
}
fn page(rows: Vec<Value>, input: &Value, key: &str) -> Result<Value, Error> {
    let offset = input["NextToken"]
        .as_str()
        .unwrap_or("0")
        .parse::<usize>()
        .map_err(|_| invalid("Invalid NextToken"))?;
    let limit = input["MaxResults"].as_u64().unwrap_or(60) as usize;
    if !(1..=60).contains(&limit) || offset > rows.len() {
        return Err(invalid("Invalid pagination"));
    }
    let end = (offset + limit).min(rows.len());
    let mut result = json!({key:rows[offset..end]});
    if end < rows.len() {
        result["NextToken"] = json!(end.to_string());
    }
    Ok(result)
}
fn copy(input: &Value, output: &mut Value, fields: &[&str]) {
    for key in fields {
        if let Some(value) = input.get(*key) {
            output[*key] = value.clone();
        }
    }
}
fn tags(value: &Value) -> Result<(), Error> {
    let tags = value
        .as_object()
        .ok_or_else(|| invalid("Tags must be an object"))?;
    if tags.len() > 50 {
        return Err(invalid("At most 50 tags are allowed"));
    }
    for (key, value) in tags {
        if key.is_empty()
            || key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || value.as_str().is_none_or(|v| v.chars().count() > 256)
        {
            return Err(invalid("Invalid tag"));
        }
    }
    Ok(())
}

fn denied(message: impl Into<String>) -> Error {
    Error::new("NotAuthorizedException", message)
}
fn private(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let document: String = db.query_row("SELECT internal FROM cognito_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r|r.get(0))?;
    Ok(serde_json::from_str(&document)?)
}
fn save_private(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    internal: &Value,
) -> Result<(), Error> {
    db.execute("UPDATE cognito_resources SET internal=?1 WHERE account=?2 AND region=?3 AND kind=?4 AND id=?5",params![internal.to_string(),ctx.account,ctx.region,kind,id])?;
    Ok(())
}
fn public_resource(
    db: &Connection,
    caller: &Context,
    kind: &str,
    id: &str,
) -> Result<(Context, Value), Error> {
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT account,region,document FROM cognito_resources WHERE kind=?1 AND id=?2",
            params![kind, id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (account, region, document) = row.ok_or_else(|| {
        Error::new(
            "ResourceNotFoundException",
            "Cognito resource does not exist",
        )
    })?;
    let ctx = Context {
        account,
        region,
        endpoint: caller.endpoint.clone(),
        identity: None,
        access_key: String::new(),
    };
    Ok((ctx, serde_json::from_str(&document)?))
}

/// Run CPU-bound password hashing and token signing outside the async runtime workers.
pub async fn dispatch(
    store: std::sync::Arc<Store>,
    ctx: Context,
    action: String,
    input: Value,
) -> Result<Value, Error> {
    dispatch_discovered(
        store,
        ctx,
        action,
        input,
        #[cfg(feature = "discovery")]
        None,
    )
    .await
}

pub async fn dispatch_discovered(
    store: std::sync::Arc<Store>,
    ctx: Context,
    action: String,
    input: Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    #[cfg(feature = "discovery")]
    let discovered = services.is_some();
    #[cfg(not(feature = "discovery"))]
    let discovered = false;
    let source = store.clone();
    let (output, queued) = tokio::task::spawn_blocking(move || {
        handle_checked(&source, &ctx, &action, &input, discovered)
    })
    .await
    .map_err(|_| Error::internal("Cognito request worker failed"))??;
    for id in queued {
        #[cfg(feature = "discovery")]
        email::deliver_one(&store, services, id)
            .await
            .map_err(|_| {
                Error::new(
                    "CodeDeliveryFailureException",
                    "Email delivery is pending; the valid message will be retried",
                )
            })?;
        #[cfg(not(feature = "discovery"))]
        {
            let _ = id;
            return Err(Error::new(
                "CodeDeliveryFailureException",
                "Email delivery requires service discovery",
            ));
        }
    }
    Ok(output)
}
