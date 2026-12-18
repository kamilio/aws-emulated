//! CloudTrail trails, persistent event history and durable S3 and CloudWatch Logs delivery.
mod control;
mod delivery;
mod events;
mod logging;
mod lake;
pub(crate) mod imports;
mod selectors;
use crate::{Context, Error, Store, discovery::Discovery};
pub use delivery::deliver;
pub(crate) use events::record as record_event;
pub use logging::deliver as deliver_logs;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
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
fn context(account: &str, region: &str) -> Context {
    Context {
        account: account.into(),
        region: region.into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
fn get(db: &Connection, ctx: &Context, name: &str) -> Result<(String, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT id,document FROM cloudtrail_trails WHERE account=?1 AND ((region=?2 AND name=?3) OR arn=?3)",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (id, document) =
        row.ok_or_else(|| Error::new("TrailNotFoundException", "The trail does not exist"))?;
    let trail: Value = serde_json::from_str(&document)?;
    if context(
        &ctx.account,
        trail["HomeRegion"].as_str().expect("home region"),
    )
    .partition()
        != ctx.partition()
    {
        return Err(Error::new(
            "TrailNotFoundException",
            "The trail does not exist in this partition",
        ));
    }
    Ok((id, trail))
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = if matches!(action,
        "CreateEventDataStore" | "UpdateEventDataStore" | "DeleteEventDataStore"
        | "RestoreEventDataStore" | "ListEventDataStores" | "GetEventDataStore"
        | "StartEventDataStoreIngestion" | "StopEventDataStoreIngestion"
    ) {
        tx.execute("DELETE FROM cloudtrail_stores WHERE deleted<=?1", [now()-7.*86400.])?;
        lake::handle(&tx, ctx, action, input)?
    } else if action == "LookupEvents" {
        events::lookup(&tx, ctx, input)?
    } else {
        control::handle(&tx, ctx, action, input)?
    };
    tx.commit()?;
    Ok(result)
}

pub fn read_import(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    imports::read(&*store.lock()?, ctx, input)
}

/// Accept persisted event records from another local service, with idempotent replay.
pub fn ingest(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let records = input["Events"]
        .as_array()
        .filter(|r| !r.is_empty() && r.len() <= 100)
        .ok_or_else(|| invalid("Events must contain 1 to 100 records"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for record in records {
        events::record(&tx, ctx, record)?;
    }
    tx.commit()?;
    Ok(json!({"Accepted":records.len()}))
}

/// Embed CloudTrail alone; run `deliver` and `deliver_logs` for configured destinations.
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
                let result = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("CloudTrail HTTP method"));
                    }
                    let mut ctx = Context::from_request(&headers, &uri, "http://localhost");
                    ctx.resolve_credentials(&store, &headers, &uri)?;
                    if headers.get("x-amz-target").is_some_and(|h| h=="AwsEmulatedCloudTrail.ReadImport") {
                        return read_import(&store,&ctx,&serde_json::from_slice(&body)?);
                    }
                    let target = headers
                        .get("x-amz-target")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|s| {
                            s.strip_prefix(
                                "com.amazonaws.cloudtrail.v20131101.CloudTrail_20131101.",
                            )
                            .or_else(|| s.strip_prefix("CloudTrail_20131101."))
                        })
                        .ok_or_else(|| invalid("Invalid CloudTrail target"))?;
                    handle(&store, &ctx, target, &serde_json::from_slice(&body)?)
                })();
                match result {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => e.json_response(),
                }
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
        .with_state(store))
}
