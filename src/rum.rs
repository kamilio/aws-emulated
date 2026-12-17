//! Persistent CloudWatch RUM app-monitor management.
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

mod events;
mod metrics;

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS rum_monitors(account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,name));")?;
    events::migrate(db)?;
    metrics::migrate(db)?;
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn resource_error(name: &str, conflict: bool) -> Error {
    let mut error = Error::new(
        if conflict {
            "ConflictException"
        } else {
            "ResourceNotFoundException"
        },
        if conflict {
            "App monitor already exists"
        } else {
            "App monitor does not exist"
        },
    );
    error.status = if conflict {
        StatusCode::CONFLICT
    } else {
        StatusCode::NOT_FOUND
    };
    error.details.insert("resourceName".into(), json!(name));
    error
        .details
        .insert("resourceType".into(), json!("AppMonitor"));
    error
}
fn text<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("{key} must be a string")))
}
fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 255
        || value.starts_with('.')
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-#".contains(&b))
    {
        return Err(invalid("Invalid app monitor Name"));
    }
    Ok(())
}
fn domain(value: &str) -> bool {
    if value == "localhost" {
        return true;
    }
    let parts: Vec<_> = value.split('.').collect();
    if parts.len() == 4
        && parts.iter().all(|p| {
            !p.is_empty()
                && p.len() <= 3
                && p.bytes().all(|b| b.is_ascii_digit())
                && p.parse::<u16>().is_ok_and(|n| n <= 255)
        })
    {
        return true;
    }
    if value.len() < 4 || value.len() > 253 {
        return false;
    }
    let host = value.strip_prefix("*.").unwrap_or(value);
    let labels: Vec<_> = host.split('.').collect();
    if labels.len() < 2 {
        return false;
    }
    let last = labels[labels.len() - 1];
    if last != "*"
        && (last.len() < 2 || last.contains("--") || !last.bytes().any(|b| b.is_ascii_alphabetic()))
    {
        return false;
    }
    labels.iter().enumerate().all(|(i, p)| {
        (i == labels.len() - 1 && *p == "*")
            || (!p.is_empty()
                && p.len() <= 63
                && !p.starts_with('-')
                && !p.ends_with('-')
                && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
    })
}
fn validate(input: &Value, create: bool) -> Result<(), Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    if create || input.get("Domain").is_some() || input.get("DomainList").is_some() {
        match (input.get("Domain"), input.get("DomainList")) {
            (Some(value), None) if value.as_str().is_some_and(domain) => {}
            (None, Some(value))
                if value.as_array().is_some_and(|v| {
                    !v.is_empty()
                        && v.len() <= 5
                        && v.iter().all(|v| v.as_str().is_some_and(domain))
                }) => {}
            _ => {
                return Err(invalid(
                    "Specify exactly one valid Domain or DomainList of 1 to 5 domains",
                ));
            }
        }
    }
    if input.get("CwLogEnabled").is_some_and(|v| !v.is_boolean()) {
        return Err(invalid("CwLogEnabled must be a boolean"));
    }
    if create
        && input
            .get("Platform")
            .is_some_and(|v| !matches!(v.as_str(), Some("Web" | "Android" | "iOS")))
    {
        return Err(invalid("Platform must be Web, Android or iOS"));
    }
    for field in [
        "AppMonitorConfiguration",
        "CustomEvents",
        "DeobfuscationConfiguration",
    ] {
        if input.get(field).is_some_and(|v| !v.is_object()) {
            return Err(invalid(format!("{field} must be an object")));
        }
    }
    if let Some(config) = input.get("AppMonitorConfiguration") {
        for key in ["AllowCookies", "EnableXRay"] {
            if config.get(key).is_some_and(|v| !v.is_boolean()) {
                return Err(invalid(format!("{key} must be a boolean")));
            }
        }
        for key in ["GuestRoleArn", "IdentityPoolId"] {
            if config.get(key).is_some_and(|v| !v.is_string()) {
                return Err(invalid(format!("{key} must be a string")));
            }
        }
        if config
            .get("SessionSampleRate")
            .is_some_and(|v| !v.as_f64().is_some_and(|n| (0.0..=1.0).contains(&n)))
        {
            return Err(invalid("SessionSampleRate must be between 0 and 1"));
        }
        if config.get("ExcludedPages").is_some() && config.get("IncludedPages").is_some() {
            return Err(invalid(
                "ExcludedPages and IncludedPages cannot both be supplied",
            ));
        }
        for key in [
            "ExcludedPages",
            "IncludedPages",
            "FavoritePages",
            "Telemetries",
        ] {
            if let Some(value) = config.get(key) {
                let items = value
                    .as_array()
                    .filter(|v| key == "Telemetries" || v.len() <= 50)
                    .ok_or_else(|| invalid(format!("Invalid {key} array")))?;
                if items.iter().any(|v| {
                    !v.is_string()
                        || (key == "Telemetries"
                            && !matches!(v.as_str(), Some("errors" | "performance" | "http")))
                }) {
                    return Err(invalid(format!("Invalid {key} entry")));
                }
            }
        }
    }
    if let Some(status) = input.get("CustomEvents").and_then(|v| v.get("Status")) {
        if !matches!(status.as_str(), Some("ENABLED" | "DISABLED")) {
            return Err(invalid("CustomEvents.Status must be ENABLED or DISABLED"));
        }
    }
    if let Some(maps) = input
        .get("DeobfuscationConfiguration")
        .and_then(|v| v.get("JavaScriptSourceMaps"))
    {
        if !maps.is_object() || !matches!(maps["Status"].as_str(), Some("ENABLED" | "DISABLED")) {
            return Err(invalid(
                "JavaScriptSourceMaps requires a Status of ENABLED or DISABLED",
            ));
        }
        if let Some(value) = maps.get("S3Uri") {
            let value = value
                .as_str()
                .ok_or_else(|| invalid("S3Uri must be a string"))?;
            let pattern=regex::Regex::new(r"\As3://[a-z0-9][-.a-z0-9]{1,62}(?:/[-!_*'().a-z0-9A-Z]+(?:/[-!_*'().a-z0-9A-Z]+)*)?/?\z").expect("S3 URI pattern");
            if value.len() > 1024 || !pattern.is_match(value) {
                return Err(invalid("Invalid JavaScriptSourceMaps.S3Uri"));
            }
        } else if maps["Status"] == "ENABLED" {
            return Err(invalid("Enabled source maps require S3Uri"));
        }
    }
    Ok(())
}
fn tags(value: &Value) -> Result<(), Error> {
    let values = value
        .as_object()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Tags must contain at most 50 entries"))?;
    for (key, value) in values {
        if key.is_empty()
            || key.len() > 128
            || key.starts_with("aws:")
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"+-=._:/".contains(&b))
            || !value.as_str().is_some_and(|v| v.chars().count() <= 256)
        {
            return Err(invalid("Invalid tag key or value"));
        }
    }
    Ok(())
}
fn get(db: &Connection, ctx: &Context, monitor: &str) -> Result<Value, Error> {
    name(monitor)?;
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM rum_monitors WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, monitor],
            |row| row.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(
        &raw.ok_or_else(|| resource_error(monitor, false))?,
    )?)
}
fn merge(current: &mut Value, update: &Value) {
    if let (Some(current), Some(update)) = (current.as_object_mut(), update.as_object()) {
        for (key, value) in update {
            merge(current.entry(key).or_insert(Value::Null), value);
        }
    } else {
        *current = update.clone();
    }
}
fn stamp() -> String {
    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S").to_string()
}
fn update(doc: &mut Value, input: &Value) -> bool {
    let mut changed = false;
    for key in [
        "Domain",
        "DomainList",
        "AppMonitorConfiguration",
        "CustomEvents",
        "DeobfuscationConfiguration",
    ] {
        if let Some(value) = input.get(key) {
            if key == "Domain" || key == "DomainList" {
                doc.as_object_mut()
                    .expect("monitor")
                    .remove(if key == "Domain" {
                        "DomainList"
                    } else {
                        "Domain"
                    });
                doc[key] = value.clone();
            } else {
                merge(&mut doc[key], value);
            }
            changed = true;
        }
    }
    if let Some(value) = input.get("CwLogEnabled") {
        doc["DataStorage"] = json!({"CwLog":{"CwLogEnabled":value}});
        changed = true;
    }
    changed
}
/// Execute RUM management and tagging operations with atomic state changes.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = match action {
        "PutRumMetricsDestination"
        | "DeleteRumMetricsDestination"
        | "ListRumMetricsDestinations"
        | "BatchCreateRumMetricDefinitions"
        | "BatchDeleteRumMetricDefinitions"
        | "BatchGetRumMetricDefinitions"
        | "UpdateRumMetricDefinition" => metrics::handle(&tx, ctx, action, input)?,
        "PutRumEvents" => events::put(&tx, ctx, input)?,
        "GetAppMonitorData" => events::query(&tx, ctx, input)?,
        "CreateAppMonitor" => {
            let monitor = text(input, "Name")?;
            name(monitor)?;
            validate(input, true)?;
            let supplied_tags = input.get("Tags").cloned().unwrap_or_else(|| json!({}));
            tags(&supplied_tags)?;
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM rum_monitors WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,monitor],|r|r.get::<_,bool>(0))? {return Err(resource_error(monitor,true));}
            let id = uuid::Uuid::new_v4().to_string();
            let now = stamp();
            let mut doc = json!({"Id":id,"Name":monitor,"Created":now,"LastModified":now,"State":"CREATED","Platform":input.get("Platform").cloned().unwrap_or_else(||json!("Web")),"Tags":supplied_tags,"DataStorage":{"CwLog":{"CwLogEnabled":false}}});
            if input.get("Tags").is_none() {
                doc.as_object_mut().expect("monitor").remove("Tags");
            }
            update(&mut doc, input);
            tx.execute(
                "INSERT INTO rum_monitors(account,region,name,document) VALUES(?1,?2,?3,?4)",
                params![ctx.account, ctx.region, monitor, doc.to_string()],
            )?;
            json!({"Id":id})
        }
        "GetAppMonitor" => json!({"AppMonitor":get(&tx,ctx,text(input,"Name")?)?}),
        "UpdateAppMonitor" => {
            let monitor = text(input, "Name")?;
            let mut doc = get(&tx, ctx, monitor)?;
            validate(input, false)?;
            if update(&mut doc, input) {
                doc["LastModified"] = json!(stamp());
                tx.execute("UPDATE rum_monitors SET document=?1 WHERE account=?2 AND region=?3 AND name=?4",params![doc.to_string(),ctx.account,ctx.region,monitor])?;
            }
            json!({})
        }
        "DeleteAppMonitor" => {
            let monitor = text(input, "Name")?;
            let document = get(&tx, ctx, monitor)?;
            metrics::delete(&tx, ctx, text(&document, "Id")?)?;
            tx.execute(
                "DELETE FROM rum_events WHERE account=?1 AND region=?2 AND monitor=?3",
                params![ctx.account, ctx.region, text(&document, "Id")?],
            )?;
            tx.execute(
                "DELETE FROM rum_monitors WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, monitor],
            )?;
            json!({})
        }
        "ListAppMonitors" => {
            let limit = input
                .get("MaxResults")
                .map(|v| {
                    v.as_u64()
                        .filter(|n| *n > 0 && *n <= 100)
                        .ok_or_else(|| invalid("MaxResults must be between 1 and 100"))
                })
                .transpose()?
                .unwrap_or(50);
            let scope = json!([ctx.account, ctx.region]);
            let after = match input.get("NextToken") {
                None => String::new(),
                Some(value) => {
                    let token = value
                        .as_str()
                        .filter(|s| s.len() <= 2048)
                        .ok_or_else(|| invalid("Invalid NextToken"))?;
                    let decoded: Value = serde_json::from_slice(
                        &URL_SAFE_NO_PAD
                            .decode(token)
                            .map_err(|_| invalid("Invalid NextToken"))?,
                    )
                    .map_err(|_| invalid("Invalid NextToken"))?;
                    if decoded["Scope"] != scope {
                        return Err(invalid("NextToken belongs to another account or region"));
                    }
                    let after = text(&decoded, "After")?;
                    name(after)?;
                    after.to_owned()
                }
            };
            let rows=tx.prepare("SELECT document FROM rum_monitors WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?4")?.query_map(params![ctx.account,ctx.region,after,(limit+1) as i64],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
            let more = rows.len() > limit as usize;
            let mut items = Vec::new();
            let mut last = String::new();
            for raw in rows.into_iter().take(limit as usize) {
                let doc: Value = serde_json::from_str(&raw)?;
                last = text(&doc, "Name")?.to_owned();
                let mut summary = json!({});
                for key in ["Created", "Id", "LastModified", "Name", "Platform", "State"] {
                    summary[key] = doc[key].clone();
                }
                items.push(summary);
            }
            let mut output = json!({"AppMonitorSummaries":items});
            if more {
                output["NextToken"] =
                    json!(URL_SAFE_NO_PAD.encode(json!({"Scope":scope,"After":last}).to_string()));
            }
            output
        }
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            let arn = text(input, "ResourceArn")?;
            let prefix = format!(
                "arn:{}:rum:{}:{}:appmonitor/",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let monitor = arn
                .strip_prefix(&prefix)
                .ok_or_else(|| resource_error(arn, false))?;
            let mut doc = get(&tx, ctx, monitor)?;
            if doc.get("Tags").is_none() {
                doc["Tags"] = json!({});
            }
            if action == "ListTagsForResource" {
                json!({"Tags":doc["Tags"]})
            } else {
                if action == "TagResource" {
                    let added = input
                        .get("Tags")
                        .ok_or_else(|| invalid("Tags is required"))?;
                    tags(added)?;
                    doc["Tags"]
                        .as_object_mut()
                        .expect("tags")
                        .extend(added.as_object().expect("validated tags").clone());
                    tags(&doc["Tags"])?;
                } else {
                    let keys = input
                        .get("TagKeys")
                        .and_then(Value::as_array)
                        .filter(|v| !v.is_empty() && v.len() <= 50)
                        .ok_or_else(|| invalid("TagKeys must contain 1 to 50 keys"))?;
                    for key in keys {
                        let key = key
                            .as_str()
                            .filter(|s| !s.is_empty() && s.len() <= 128)
                            .ok_or_else(|| invalid("Invalid tag key"))?;
                        doc["Tags"].as_object_mut().expect("tags").remove(key);
                    }
                }
                tx.execute("UPDATE rum_monitors SET document=?1 WHERE account=?2 AND region=?3 AND name=?4",params![doc.to_string(),ctx.account,ctx.region,monitor])?;
                json!({})
            }
        }
        _ => return Err(Error::unsupported(&format!("RUM {action}"))),
    };
    tx.commit()?;
    Ok(output)
}
/// Resolve colliding REST paths by AWS signing service rather than bucket names.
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
    credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("rum")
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
        if body.len() > 1024 * 1024 {
            return Err(invalid("Request exceeds 1 MiB"));
        }
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let mut input: Value = if body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&body).map_err(|_| invalid("Invalid JSON request"))?
        };
        if !input.is_object() {
            return Err(invalid("Request must be a JSON object"));
        }
        let action = if method == Method::POST && uri.path() == "/appmonitor" {
            "CreateAppMonitor"
        } else if method == Method::POST && uri.path() == "/appmonitors" {
            for (key, value) in
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            {
                match key.as_ref() {
                    "maxResults" => {
                        input["MaxResults"] = json!(
                            value
                                .parse::<u64>()
                                .map_err(|_| invalid("Invalid maxResults"))?
                        )
                    }
                    "nextToken" => input["NextToken"] = json!(value),
                    _ => {}
                }
            }
            "ListAppMonitors"
        } else if method == Method::POST
            && uri.path().starts_with("/appmonitors/")
            && uri.path().ends_with('/')
        {
            input["Id"] = json!(
                uri.path()
                    .trim_start_matches("/appmonitors/")
                    .trim_end_matches('/')
            );
            "PutRumEvents"
        } else if method == Method::POST
            && uri.path().starts_with("/appmonitor/")
            && uri.path().ends_with("/data")
        {
            input["Name"] = json!(
                percent_encoding::percent_decode_str(
                    uri.path()
                        .trim_start_matches("/appmonitor/")
                        .trim_end_matches("/data")
                )
                .decode_utf8()
                .map_err(|_| invalid("Invalid Name encoding"))?
            );
            "GetAppMonitorData"
        } else if let Some(resource) = uri.path().strip_prefix("/rummetrics/") {
            let (monitor, operation) = resource
                .rsplit_once('/')
                .ok_or_else(|| invalid("Invalid metric path"))?;
            input["AppMonitorName"] = json!(
                percent_encoding::percent_decode_str(monitor)
                    .decode_utf8()
                    .map_err(|_| invalid("Invalid monitor encoding"))?
            );
            for (key, value) in
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            {
                match key.as_ref() {
                    "metricDefinitionIds" => {
                        if input.get("MetricDefinitionIds").is_none() {
                            input["MetricDefinitionIds"] = json!([]);
                        }
                        input["MetricDefinitionIds"]
                            .as_array_mut()
                            .ok_or_else(|| invalid("Invalid metricDefinitionIds"))?
                            .push(json!(value));
                    }
                    "destination" => input["Destination"] = json!(value),
                    "destinationArn" => input["DestinationArn"] = json!(value),
                    "nextToken" => input["NextToken"] = json!(value),
                    "maxResults" => {
                        input["MaxResults"] = json!(
                            value
                                .parse::<u64>()
                                .map_err(|_| invalid("Invalid maxResults"))?
                        )
                    }
                    _ => {}
                }
            }
            match (method, operation) {
                (&Method::POST, "metricsdestination") => "PutRumMetricsDestination",
                (&Method::GET, "metricsdestination") => "ListRumMetricsDestinations",
                (&Method::DELETE, "metricsdestination") => "DeleteRumMetricsDestination",
                (&Method::POST, "metrics") => "BatchCreateRumMetricDefinitions",
                (&Method::GET, "metrics") => "BatchGetRumMetricDefinitions",
                (&Method::DELETE, "metrics") => "BatchDeleteRumMetricDefinitions",
                (&Method::PATCH, "metrics") => "UpdateRumMetricDefinition",
                _ => return Err(Error::unsupported("RUM metrics HTTP operation")),
            }
        } else if let Some(resource) = uri.path().strip_prefix("/tags/") {
            input["ResourceArn"] = json!(
                percent_encoding::percent_decode_str(resource)
                    .decode_utf8()
                    .map_err(|_| invalid("Invalid resource ARN encoding"))?
            );
            match *method {
                Method::GET => "ListTagsForResource",
                Method::POST => "TagResource",
                Method::DELETE => {
                    input["TagKeys"] = json!(
                        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                            .filter(|(k, _)| k == "tagKeys")
                            .map(|(_, v)| v.into_owned())
                            .collect::<Vec<_>>()
                    );
                    "UntagResource"
                }
                _ => return Err(Error::unsupported("RUM HTTP method")),
            }
        } else if let Some(resource) = uri
            .path()
            .strip_prefix("/appmonitor/")
            .filter(|v| !v.contains('/'))
        {
            input["Name"] = json!(
                percent_encoding::percent_decode_str(resource)
                    .decode_utf8()
                    .map_err(|_| invalid("Invalid Name encoding"))?
            );
            match *method {
                Method::GET => "GetAppMonitor",
                Method::PATCH => "UpdateAppMonitor",
                Method::DELETE => "DeleteAppMonitor",
                _ => return Err(Error::unsupported("RUM HTTP method")),
            }
        } else {
            return Err(Error::unsupported("RUM HTTP operation"));
        };
        handle(store, &ctx, action, &input)
    })();
    let mut response = match result {
        Ok(value) if value.as_object().is_some_and(|v| v.is_empty()) => {
            StatusCode::OK.into_response()
        }
        Ok(value) => axum::Json(value).into_response(),
        Err(mut error) => {
            if error.code == "InternalError" {
                error.code = "InternalServerException".into();
            }
            let mut body = error.details;
            body.insert("message".into(), json!(error.message));
            body.insert("__type".into(), json!(error.code));
            (
                error.status,
                [("x-amzn-errortype", error.code)],
                axum::Json(body),
            )
                .into_response()
        }
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        crate::request_metadata::id().parse().expect("request ID"),
    );
    response
}
/// Embed the RUM control plane without the CLI or other service modules.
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
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(store))
}
