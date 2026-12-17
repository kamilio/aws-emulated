//! Persistent X-Ray traces, service graphs and sampling rules.
mod filter;
mod graph;
mod groups;
mod indexing;
mod insights;
mod notifications;
#[cfg(feature = "discovery")]
pub use notifications::deliver_discovered;
mod sampling;
mod statistics;
mod traces;
mod search;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidRequestException", message)
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn number(input: &Value, key: &str) -> Result<f64, Error> {
    input[key]
        .as_f64()
        .filter(|v| v.is_finite())
        .ok_or_else(|| invalid(format!("{key} must be a finite number")))
}
fn list<'a>(input: &'a Value, key: &str, max: usize) -> Result<&'a Vec<Value>, Error> {
    input[key]
        .as_array()
        .filter(|v| v.len() <= max)
        .ok_or_else(|| invalid(format!("{key} must be an array of at most {max} items")))
}
fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:xray:{}:{}:sampling-rule/{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn cursor(input: &Value, scope: &Value) -> Result<Option<Value>, Error> {
    let Some(token) = input.get("NextToken") else {
        return Ok(None);
    };
    let decoded: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(
                token
                    .as_str()
                    .filter(|s| s.len() <= 8192)
                    .ok_or_else(|| invalid("Invalid NextToken"))?,
            )
            .map_err(|_| invalid("Invalid NextToken"))?,
    )
    .map_err(|_| invalid("Invalid NextToken"))?;
    if decoded["scope"] != *scope || decoded.get("after").is_none() {
        return Err(invalid("NextToken does not belong to this request"));
    }
    Ok(Some(decoded["after"].clone()))
}
fn token(scope: &Value, after: &Value) -> Value {
    json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":after}).to_string()))
}

/// Execute an X-Ray operation against the selected local account and region.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "GetIndexingRules" | "UpdateIndexingRule" => indexing::handle(&tx, ctx, action, input),
        "CreateGroup" | "DeleteGroup" | "GetGroup" | "GetGroups" | "UpdateGroup" => {
            groups::handle(&tx, ctx, action, input)
        }
        "GetTraceSegmentDestination" | "UpdateTraceSegmentDestination" | "StartTraceRetrieval" | "ListRetrievedTraces" | "GetRetrievedTracesGraph" | "CancelTraceRetrieval" => search::handle(&tx,ctx,action,input),
        "GetInsight" | "GetInsightEvents" | "GetInsightImpactGraph" | "GetInsightSummaries" => insights::handle(&tx,ctx,action,input),
        "PutTraceSegments" => traces::put(&tx, ctx, input),
        "BatchGetTraces" => traces::batch(&tx, ctx, input),
        "GetTimeSeriesServiceStatistics" => statistics::handle(&tx, ctx, input),
        "GetTraceSummaries" => traces::summaries(&tx, ctx, input),
        "GetServiceGraph" | "GetTraceGraph" => traces::graph(&tx, ctx, action, input),
        "CreateSamplingRule"
        | "UpdateSamplingRule"
        | "DeleteSamplingRule"
        | "GetSamplingRules"
        | "GetSamplingTargets"
        | "GetSamplingStatisticSummaries"
        | "TagResource"
        | "UntagResource"
        | "ListTagsForResource" => sampling::handle(&tx, ctx, action, input),
        "PutTelemetryRecords" => {
            let records = list(input, "TelemetryRecords", 100)?;
            if records.iter().any(|v| !v.is_object()) {
                return Err(invalid("TelemetryRecords entries must be objects"));
            }
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(&format!("X-Ray {action}"))),
    }?;
    tx.commit()?;
    Ok(result)
}

/// X-Ray's literal REST paths overlap S3 bucket paths; use the signing service.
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
    credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("xray")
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
        if body.len() > 16 * 1024 * 1024 {
            return Err(invalid("Request exceeds 16 MiB"));
        }
        if *method != Method::POST {
            return Err(Error::unsupported("X-Ray HTTP method"));
        }
        let action = match uri.path() {
            "/GetIndexingRules" => "GetIndexingRules",
            "/UpdateIndexingRule" => "UpdateIndexingRule",
            "/CreateGroup" => "CreateGroup",
            "/DeleteGroup" => "DeleteGroup",
            "/GetGroup" => "GetGroup",
            "/Groups" => "GetGroups",
            "/UpdateGroup" => "UpdateGroup",
            "/GetTraceSegmentDestination" => "GetTraceSegmentDestination",
            "/UpdateTraceSegmentDestination" => "UpdateTraceSegmentDestination",
            "/StartTraceRetrieval" => "StartTraceRetrieval",
            "/ListRetrievedTraces" => "ListRetrievedTraces",
            "/GetRetrievedTracesGraph" => "GetRetrievedTracesGraph",
            "/CancelTraceRetrieval" => "CancelTraceRetrieval",
            "/Insight" => "GetInsight",
            "/InsightEvents" => "GetInsightEvents",
            "/InsightImpactGraph" => "GetInsightImpactGraph",
            "/InsightSummaries" => "GetInsightSummaries",
            "/TraceSegments" => "PutTraceSegments",
            "/Traces" => "BatchGetTraces",
            "/TraceSummaries" => "GetTraceSummaries",
            "/ServiceGraph" => "GetServiceGraph",
            "/TraceGraph" => "GetTraceGraph",
            "/TimeSeriesServiceStatistics" => "GetTimeSeriesServiceStatistics",
            "/SamplingStatisticSummaries" => "GetSamplingStatisticSummaries",
            "/SamplingTargets" => "GetSamplingTargets",
            "/TelemetryRecords" => "PutTelemetryRecords",
            "/CreateSamplingRule" => "CreateSamplingRule",
            "/UpdateSamplingRule" => "UpdateSamplingRule",
            "/DeleteSamplingRule" => "DeleteSamplingRule",
            "/GetSamplingRules" => "GetSamplingRules",
            "/TagResource" => "TagResource",
            "/UntagResource" => "UntagResource",
            "/ListTagsForResource" => "ListTagsForResource",
            _ => return Err(Error::unsupported("X-Ray operation")),
        };
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let input = if body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&body).map_err(|_| invalid("Invalid JSON request"))?
        };
        handle(store, &ctx, action, &input)
    })();
    let mut response = match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => error.json_response(),
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        uuid::Uuid::new_v4()
            .to_string()
            .parse()
            .expect("request ID"),
    );
    response
}
/// Embed X-Ray without the CLI or any other service feature.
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
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
        .with_state(store))
}
