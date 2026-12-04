//! Persistent CloudWatch Observability Access Manager sinks, links and sink policies.
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS oam_sinks(account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT PRIMARY KEY,document TEXT NOT NULL,UNIQUE(account,region));
        CREATE TABLE IF NOT EXISTS oam_links(account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT PRIMARY KEY,sink TEXT NOT NULL REFERENCES oam_sinks(arn),document TEXT NOT NULL,UNIQUE(account,region,sink));
        CREATE INDEX IF NOT EXISTS oam_attached_links ON oam_links(sink,arn);")?;
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn failure(code: &str, message: &str, status: StatusCode) -> Error {
    let mut error = Error::new(code, message);
    error.status = status;
    error
}
fn missing(key: &str) -> Error {
    Error::new(
        "MissingRequiredParameterException",
        format!("Missing required parameter: {key}"),
    )
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    match input.get(key) {
        None | Some(Value::Null) => Err(missing(key)),
        Some(Value::String(value)) if value.trim().is_empty() => Err(missing(key)),
        Some(Value::String(value)) => Ok(value),
        _ => Err(invalid(format!("{key} must be a string"))),
    }
}
fn absent() -> Error {
    failure(
        "ResourceNotFoundException",
        "The requested resource does not exist",
        StatusCode::NOT_FOUND,
    )
}
fn conflict(message: &str) -> Error {
    failure("ConflictException", message, StatusCode::CONFLICT)
}
fn get(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    identifier: &str,
    cross_account: bool,
) -> Result<Value, Error> {
    let parts: Vec<_> = identifier.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[2] != "oam"
        || !parts[5].starts_with(&format!("{kind}/"))
        || uuid::Uuid::parse_str(&parts[5][kind.len() + 1..]).is_err()
    {
        return Err(invalid(format!("Identifier must be an OAM {kind} ARN")));
    }
    if parts[1] != ctx.partition()
        || parts[3] != ctx.region
        || (!cross_account && parts[4] != ctx.account)
    {
        return Err(absent());
    }
    let raw: Option<String> = db
        .query_row(
            &format!("SELECT document FROM oam_{kind}s WHERE account=?1 AND region=?2 AND arn=?3"),
            params![parts[4], ctx.region, identifier],
            |row| row.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(absent)?)?)
}
fn save(db: &Connection, kind: &str, document: &Value) -> Result<(), Error> {
    db.execute(
        &format!("UPDATE oam_{kind}s SET document=?1 WHERE arn=?2"),
        params![document.to_string(), required(document, "Arn")?],
    )?;
    Ok(())
}
fn tags(value: Option<&Value>) -> Result<Value, Error> {
    let Some(value) = value else {
        return Ok(json!({}));
    };
    let values = value
        .as_object()
        .ok_or_else(|| invalid("Tags must be an object"))?;
    if values.len() > 50 {
        return Err(Error::new(
            "TooManyTagsException",
            "A resource can have at most 50 tags",
        ));
    }
    for (key, value) in values {
        if key.is_empty()
            || key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || !value.as_str().is_some_and(|v| v.chars().count() <= 256)
        {
            return Err(invalid("Invalid tag key or value"));
        }
    }
    Ok(value.clone())
}
fn types(input: &Value) -> Result<Value, Error> {
    let values = input
        .get("ResourceTypes")
        .ok_or_else(|| missing("ResourceTypes"))?
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 50)
        .ok_or_else(|| invalid("ResourceTypes must contain between 1 and 50 entries"))?;
    for value in values {
        if !matches!(
            value.as_str(),
            Some(
                "AWS::CloudWatch::Metric"
                    | "AWS::Logs::LogGroup"
                    | "AWS::XRay::Trace"
                    | "AWS::ApplicationInsights::Application"
                    | "AWS::InternetMonitor::Monitor"
                    | "AWS::ApplicationSignals::Service"
                    | "AWS::ApplicationSignals::ServiceLevelObjective"
            )
        ) {
            return Err(invalid("ResourceTypes contains an unsupported value"));
        }
    }
    Ok(json!(values))
}
fn configuration(input: &Value) -> Result<Value, Error> {
    let Some(config) = input.get("LinkConfiguration") else {
        return Ok(json!({}));
    };
    let config = config
        .as_object()
        .ok_or_else(|| invalid("LinkConfiguration must be an object"))?;
    let mut result = json!({});
    for key in ["MetricConfiguration", "LogGroupConfiguration"] {
        if let Some(value) = config.get(key) {
            if !value.is_object() {
                return Err(invalid("Link configuration entries must be objects"));
            }
            let filter = required(value, "Filter")?;
            if filter.chars().count() > 2000 {
                return Err(invalid("Link filter exceeds 2000 characters"));
            }
            if filter != "*" {
                result[key] = json!({"Filter":filter});
            }
        }
    }
    Ok(result)
}
fn projected(mut doc: Value, input: &Value) -> Result<Value, Error> {
    let include = input
        .get("IncludeTags")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("IncludeTags must be a boolean"))
        })
        .transpose()?
        .unwrap_or(true);
    let fields = doc.as_object_mut().expect("stored resource");
    fields.remove("Policy");
    if !include {
        fields.remove("Tags");
    }
    if fields
        .get("LinkConfiguration")
        .and_then(Value::as_object)
        .is_some_and(|v| v.is_empty())
    {
        fields.remove("LinkConfiguration");
    }
    Ok(doc)
}
fn any_string(value: &Value, test: impl Fn(&str) -> bool) -> bool {
    value.as_str().is_some_and(&test)
        || value
            .as_array()
            .is_some_and(|v| v.iter().any(|item| item.as_str().is_some_and(&test)))
}
fn pattern(pattern: &str, value: &str) -> bool {
    let (p, v) = (pattern.as_bytes(), value.as_bytes());
    let (mut i, mut j, mut star, mut retry) = (0, 0, None, 0);
    while j < v.len() {
        if i < p.len() && (p[i] == v[j] || p[i] == b'?') {
            i += 1;
            j += 1;
        } else if i < p.len() && p[i] == b'*' {
            star = Some(i);
            i += 1;
            retry = j;
        } else if let Some(at) = star {
            retry += 1;
            j = retry;
            i = at + 1;
        } else {
            return false;
        }
    }
    while i < p.len() && p[i] == b'*' {
        i += 1;
    }
    i == p.len()
}
fn conditions(condition: Option<&Value>, requested: &Value) -> bool {
    let Some(condition) = condition else {
        return true;
    };
    let Some(operators) = condition.as_object() else {
        return false;
    };
    operators.iter().all(|(operator, entries)| {
        if !matches!(
            operator.as_str(),
            "StringEquals"
                | "ForAllValues:StringEquals"
                | "ForAnyValue:StringEquals"
                | "StringLike"
                | "ForAllValues:StringLike"
                | "ForAnyValue:StringLike"
        ) {
            return false;
        }
        let Some(entries) = entries.as_object() else {
            return false;
        };
        entries.iter().all(|(key, allowed)| {
            if !key.eq_ignore_ascii_case("oam:ResourceTypes") {
                return false;
            }
            let permits = |v: &Value| {
                any_string(allowed, |s| {
                    if operator.ends_with("Like") {
                        pattern(s, v.as_str().expect("validated type"))
                    } else {
                        Some(s) == v.as_str()
                    }
                })
            };
            let values = requested.as_array().expect("validated types");
            if operator.starts_with("ForAnyValue:") {
                values.iter().any(permits)
            } else {
                values.iter().all(permits)
            }
        })
    })
}
fn authorize(ctx: &Context, sink: &Value, action: &str, requested: &Value) -> Result<(), Error> {
    let policy: Value = sink["Policy"]
        .as_str()
        .and_then(|v| serde_json::from_str(v).ok())
        .ok_or_else(|| invalid("The sink policy does not allow this source account"))?;
    let statements = match &policy["Statement"] {
        Value::Array(values) => values.as_slice(),
        value @ Value::Object(_) => std::slice::from_ref(value),
        _ => return Err(invalid("The sink policy could not be evaluated")),
    };
    let root = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
    let mut allowed = false;
    for statement in statements {
        let principal = statement["Principal"]
            .get("AWS")
            .unwrap_or(&statement["Principal"]);
        if !any_string(principal, |v| v == "*" || v == ctx.account || v == root)
            || !any_string(&statement["Action"], |v| {
                pattern(&v.to_ascii_lowercase(), &action.to_ascii_lowercase())
            })
            || statement.get("Resource").is_some_and(|v| {
                !any_string(v, |s| pattern(s, sink["Arn"].as_str().expect("sink ARN")))
            })
            || !conditions(statement.get("Condition"), requested)
        {
            continue;
        }
        match statement["Effect"].as_str() {
            Some(value) if value.eq_ignore_ascii_case("Deny") => {
                return Err(invalid(
                    "The sink policy explicitly denies this source account",
                ));
            }
            Some(value) if value.eq_ignore_ascii_case("Allow") => allowed = true,
            _ => {}
        }
    }
    if allowed {
        Ok(())
    } else {
        Err(invalid(
            "The sink policy does not allow this source account",
        ))
    }
}
fn listing(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let sink = if action == "ListAttachedLinks" {
        get(db, ctx, "sink", required(input, "SinkIdentifier")?, false)?["Arn"]
            .as_str()
            .expect("sink ARN")
            .to_owned()
    } else {
        String::new()
    };
    let (default, max) = match action {
        "ListLinks" => (5, 5),
        "ListSinks" => (100, 100),
        _ => (100, 1000),
    };
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v > 0 && *v <= max)
                .ok_or_else(|| invalid("Invalid MaxResults"))
        })
        .transpose()?
        .unwrap_or(default) as usize;
    let scope = json!([ctx.account, ctx.region, action, sink]);
    let after = match input.get("NextToken") {
        None => String::new(),
        Some(value) => {
            let token = value
                .as_str()
                .filter(|v| v.len() <= 8192)
                .ok_or_else(|| invalid("Invalid NextToken"))?;
            let token: Value = serde_json::from_slice(
                &URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(|_| invalid("Invalid NextToken"))?,
            )
            .map_err(|_| invalid("Invalid NextToken"))?;
            if token["Scope"] != scope {
                return Err(invalid("NextToken does not belong to this request"));
            }
            required(&token, "After")?.to_owned()
        }
    };
    let (sql, first, second) = if action == "ListAttachedLinks" {
        (
            "SELECT document FROM oam_links WHERE sink=?1 AND region=?2 AND arn>?3 ORDER BY arn LIMIT ?4",
            sink.as_str(),
            ctx.region.as_str(),
        )
    } else if action == "ListSinks" {
        (
            "SELECT document FROM oam_sinks WHERE account=?1 AND region=?2 AND arn>?3 ORDER BY arn LIMIT ?4",
            ctx.account.as_str(),
            ctx.region.as_str(),
        )
    } else {
        (
            "SELECT document FROM oam_links WHERE account=?1 AND region=?2 AND arn>?3 ORDER BY arn LIMIT ?4",
            ctx.account.as_str(),
            ctx.region.as_str(),
        )
    };
    let rows = db
        .prepare(sql)?
        .query_map(params![first, second, after, (limit + 1) as i64], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > limit;
    let mut items = Vec::new();
    let mut last = String::new();
    for raw in rows.into_iter().take(limit) {
        let doc: Value = serde_json::from_str(&raw)?;
        last = required(&doc, "Arn")?.to_owned();
        items.push(match action {
            "ListSinks"=>json!({"Arn":doc["Arn"],"Id":doc["Id"],"Name":doc["Name"]}),
            "ListAttachedLinks"=>json!({"LinkArn":doc["Arn"],"Label":doc["Label"],"ResourceTypes":doc["ResourceTypes"]}),
            _=>json!({"Arn":doc["Arn"],"Id":doc["Id"],"Label":doc["Label"],"ResourceTypes":doc["ResourceTypes"],"SinkArn":doc["SinkArn"]}),
        });
    }
    let mut result = json!({"Items":items});
    if more {
        result["NextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"Scope":scope,"After":last}).to_string()));
    }
    Ok(result)
}
/// Execute an OAM operation. Link authorization, quotas and resource changes commit together.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = match action {
        "CreateSink" => {
            let name = required(input, "Name")?;
            if name.len() > 255
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
            {
                return Err(invalid("Invalid sink Name"));
            }
            let tags = tags(input.get("Tags"))?;
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM oam_sinks WHERE account=?1 AND region=?2)",
                params![ctx.account, ctx.region],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(conflict("A sink already exists in this account and Region"));
            }
            let id = uuid::Uuid::new_v4().to_string();
            let arn = format!(
                "arn:{}:oam:{}:{}:sink/{id}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let doc = json!({"Arn":arn,"Id":id,"Name":name,"Tags":tags});
            tx.execute(
                "INSERT INTO oam_sinks(account,region,arn,document) VALUES(?1,?2,?3,?4)",
                params![ctx.account, ctx.region, arn, doc.to_string()],
            )?;
            doc
        }
        "GetSink" | "GetLink" => projected(
            get(
                &tx,
                ctx,
                if action == "GetSink" { "sink" } else { "link" },
                required(input, "Identifier")?,
                false,
            )?,
            input,
        )?,
        "ListSinks" | "ListLinks" | "ListAttachedLinks" => listing(&tx, ctx, action, input)?,
        "PutSinkPolicy" | "GetSinkPolicy" => {
            let mut sink = get(&tx, ctx, "sink", required(input, "SinkIdentifier")?, false)?;
            if action == "PutSinkPolicy" {
                let raw = required(input, "Policy")?;
                let policy: Value = serde_json::from_str(raw)
                    .map_err(|_| invalid("Policy must be valid IAM policy JSON"))?;
                if !policy.is_object()
                    || !(policy["Statement"].is_object()
                        || policy["Statement"]
                            .as_array()
                            .is_some_and(|v| v.iter().all(Value::is_object)))
                {
                    return Err(invalid("Policy must contain IAM policy statements"));
                }
                sink["Policy"] = json!(raw);
                save(&tx, "sink", &sink)?;
            }
            let mut output = json!({"SinkArn":sink["Arn"],"SinkId":sink["Id"]});
            if let Some(policy) = sink.get("Policy") {
                output["Policy"] = policy.clone();
            }
            output
        }
        "CreateLink" => {
            let label = required(input, "LabelTemplate")?;
            if label.chars().count() > 64 {
                return Err(invalid("LabelTemplate exceeds 64 characters"));
            }
            let types = types(input)?;
            let config = configuration(input)?;
            let tags = tags(input.get("Tags"))?;
            let sink = get(&tx, ctx, "sink", required(input, "SinkIdentifier")?, true)?;
            authorize(ctx, &sink, "oam:CreateLink", &types)?;
            let arn = required(&sink, "Arn")?;
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM oam_links WHERE account=?1 AND region=?2 AND sink=?3)",
                params![ctx.account, ctx.region, arn],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(conflict("A link to this sink already exists"));
            }
            if tx.query_row(
                "SELECT count(*) FROM oam_links WHERE account=?1 AND region=?2",
                params![ctx.account, ctx.region],
                |r| r.get::<_, i64>(0),
            )? >= 5
            {
                return Err(failure(
                    "ServiceQuotaExceededException",
                    "A source account can have at most five links",
                    StatusCode::TOO_MANY_REQUESTS,
                ));
            }
            let id = uuid::Uuid::new_v4().to_string();
            let link_arn = format!(
                "arn:{}:oam:{}:{}:link/{id}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let resolved = label
                .replace("$AccountEmailNoDomain", &ctx.account)
                .replace("$AccountEmail", &ctx.account)
                .replace("$AccountName", &ctx.account);
            let doc = json!({"Arn":link_arn,"Id":id,"Label":resolved,"LabelTemplate":label,"ResourceTypes":types,"SinkArn":arn,"LinkConfiguration":config,"Tags":tags});
            tx.execute(
                "INSERT INTO oam_links(account,region,arn,sink,document) VALUES(?1,?2,?3,?4,?5)",
                params![ctx.account, ctx.region, link_arn, arn, doc.to_string()],
            )?;
            projected(doc, &json!({}))?
        }
        "UpdateLink" => {
            let types = types(input)?;
            let config = configuration(input)?;
            let mut link = get(&tx, ctx, "link", required(input, "Identifier")?, false)?;
            let sink = get(&tx, ctx, "sink", required(&link, "SinkArn")?, true)?;
            authorize(ctx, &sink, "oam:UpdateLink", &types)?;
            link["ResourceTypes"] = types;
            link["LinkConfiguration"] = config;
            let output = projected(link.clone(), input)?;
            save(&tx, "link", &link)?;
            output
        }
        "DeleteSink" | "DeleteLink" => {
            let kind = if action == "DeleteSink" {
                "sink"
            } else {
                "link"
            };
            let doc = get(&tx, ctx, kind, required(input, "Identifier")?, false)?;
            let arn = required(&doc, "Arn")?;
            if kind == "sink"
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM oam_links WHERE sink=?1)",
                    [arn],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Err(conflict("The sink still has attached links"));
            }
            tx.execute(&format!("DELETE FROM oam_{kind}s WHERE arn=?1"), [arn])?;
            json!({})
        }
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            let arn = required(input, "ResourceArn")?;
            let kind = if arn.contains(":sink/") {
                "sink"
            } else {
                "link"
            };
            let mut doc = get(&tx, ctx, kind, arn, false)?;
            if action == "ListTagsForResource" {
                json!({"Tags":doc["Tags"]})
            } else {
                if action == "TagResource" {
                    let added = tags(Some(input.get("Tags").ok_or_else(|| missing("Tags"))?))?;
                    doc["Tags"]
                        .as_object_mut()
                        .expect("stored tags")
                        .extend(added.as_object().expect("validated tags").clone());
                    tags(Some(&doc["Tags"]))?;
                } else {
                    let keys = input
                        .get("TagKeys")
                        .ok_or_else(|| missing("TagKeys"))?
                        .as_array()
                        .filter(|v| !v.is_empty() && v.len() <= 50)
                        .ok_or_else(|| invalid("TagKeys must contain between 1 and 50 keys"))?;
                    for key in keys {
                        let key = key
                            .as_str()
                            .filter(|v| !v.is_empty() && v.chars().count() <= 128)
                            .ok_or_else(|| invalid("Invalid tag key"))?;
                        doc["Tags"]
                            .as_object_mut()
                            .expect("stored tags")
                            .remove(key);
                    }
                }
                save(&tx, kind, &doc)?;
                json!({})
            }
        }
        _ => return Err(Error::unsupported(&format!("OAM {action}"))),
    };
    tx.commit()?;
    Ok(output)
}
/// Match the signing service so REST operation names cannot steal S3 bucket requests.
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
    credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("oam")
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
        let action = if let Some(arn) = uri.path().strip_prefix("/tags/") {
            let arn = percent_encoding::percent_decode_str(arn)
                .decode_utf8()
                .map_err(|_| invalid("Invalid resource ARN encoding"))?;
            input["ResourceArn"] = json!(arn);
            match *method {
                Method::GET => "ListTagsForResource",
                Method::PUT => "TagResource",
                Method::DELETE => {
                    input["TagKeys"] = json!(
                        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                            .filter(|(k, _)| k == "tagKeys")
                            .map(|(_, v)| v.into_owned())
                            .collect::<Vec<_>>()
                    );
                    "UntagResource"
                }
                _ => return Err(Error::unsupported("OAM HTTP method")),
            }
        } else {
            if *method != Method::POST {
                return Err(Error::unsupported("OAM HTTP method"));
            }
            let action = uri.path().strip_prefix('/').unwrap_or_default();
            if matches!(
                action,
                "ListTagsForResource" | "TagResource" | "UntagResource"
            ) {
                return Err(Error::unsupported("OAM HTTP operation"));
            }
            action
        };
        handle(store, &ctx, action, &input)
    })();
    let mut response = match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(mut error) => {
            if error.code == "InternalError" {
                error.code = "InternalServiceFault".into();
            }
            let key = if matches!(
                error.code.as_str(),
                "InvalidParameterException" | "MissingRequiredParameterException"
            ) {
                "message"
            } else {
                "Message"
            };
            let mut body = json!({"__type":error.code});
            body[key] = json!(error.message);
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
/// Embed OAM without the CLI or any other service module.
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
