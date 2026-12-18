//! Optional EventBridge Scheduler API with persistent schedules and local delivery.
mod authorization;
mod control;
#[cfg(feature = "stepfunctions")]
pub(crate) use control::dispatch;
mod delivery;
mod ecs;
mod timing;

use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
pub use delivery::tick;
#[cfg(feature = "discovery")]
pub use delivery::tick_discovered;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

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
    // Scheduler resource paths overlap ordinary S3 bucket/object paths. Select
    // its REST API by the SDK's signing service instead of claiming those paths.
    credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("scheduler")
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
        let mut input: Value = if body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&body).map_err(|_| invalid("Invalid JSON"))?
        };
        if !input.is_object() {
            return Err(invalid("Expected a JSON object"));
        }
        let path = uri.path().trim_start_matches('/');
        let (resource, name) = path.split_once('/').unwrap_or((path, ""));
        let name = percent_encoding::percent_decode_str(name)
            .decode_utf8()
            .map_err(|_| invalid("Invalid resource path"))?;
        if !name.is_empty() {
            input[if resource == "tags" {
                "ResourceArn"
            } else {
                "Name"
            }] = json!(name);
        }
        for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        {
            if key.starts_with("X-Amz-") {
                continue;
            }
            if key == "TagKeys" {
                if input.get("TagKeys").is_none() {
                    input["TagKeys"] = json!([]);
                }
                input["TagKeys"]
                    .as_array_mut()
                    .ok_or_else(|| invalid("Invalid TagKeys"))?
                    .push(json!(value));
            } else if key == "MaxResults" {
                input[key.as_ref()] = json!(
                    value
                        .parse::<u64>()
                        .map_err(|_| invalid("Invalid MaxResults"))?
                );
            } else {
                let field = match key.as_ref() {
                    "groupName" | "ScheduleGroup" => "GroupName",
                    "clientToken" => "ClientToken",
                    field => field,
                };
                input[field] = json!(value);
            }
        }
        let action = match (resource, name.is_empty(), method.as_str()) {
            ("schedules", true, "GET") => "ListSchedules",
            ("schedules", false, "POST") => "CreateSchedule",
            ("schedules", false, "PUT") => "UpdateSchedule",
            ("schedules", false, "GET") => "GetSchedule",
            ("schedules", false, "DELETE") => "DeleteSchedule",
            ("schedule-groups", true, "GET") => "ListScheduleGroups",
            ("schedule-groups", false, "POST") => "CreateScheduleGroup",
            ("schedule-groups", false, "GET") => "GetScheduleGroup",
            ("schedule-groups", false, "DELETE") => "DeleteScheduleGroup",
            ("tags", false, "GET") => "ListTagsForResource",
            ("tags", false, "POST") => "TagResource",
            ("tags", false, "DELETE") => "UntagResource",
            _ => return Err(missing()),
        };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let output = control::dispatch(&tx, &ctx, action, &input)?;
        tx.commit()?;
        Ok(output)
    })();
    let mut response = match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => (
            error.status,
            [("x-amzn-errortype", error.code)],
            axum::Json(json!({"Message":error.message})),
        )
            .into_response(),
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        uuid::Uuid::new_v4().to_string().parse().expect("UUID"),
    );
    response
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn missing() -> Error {
    Error {
        code: "ResourceNotFoundException".into(),
        message: "The schedule or schedule group does not exist".into(),
        status: StatusCode::NOT_FOUND,
        details: serde_json::Map::new(),
    }
}
fn conflict(message: &str) -> Error {
    Error {
        code: "ConflictException".into(),
        message: message.into(),
        status: StatusCode::CONFLICT,
        details: serde_json::Map::new(),
    }
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b"-_.".contains(&v))
    {
        return Err(invalid(
            "Names must contain 1–64 letters, digits, hyphens, underscores or periods",
        ));
    }
    Ok(())
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
fn context(account: String, region: String) -> Context {
    Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
fn arn(ctx: &Context, kind: &str, name: &str) -> String {
    format!(
        "arn:{}:scheduler:{}:{}:{kind}/{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn group(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT document FROM scheduler_groups WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}
fn schedule(db: &Connection, ctx: &Context, group: &str, name: &str) -> Result<Value, Error> {
    let raw: String = db.query_row("SELECT document FROM scheduler_schedules WHERE account=?1 AND region=?2 AND group_name=?3 AND name=?4", params![ctx.account,ctx.region,group,name], |r| r.get(0)).optional()?.ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}
fn tags(value: &Value) -> Result<BTreeMap<String, String>, Error> {
    let list = value
        .as_array()
        .filter(|v| v.len() <= 200)
        .ok_or_else(|| invalid("Tags must be an array of at most 200 entries"))?;
    let mut result = BTreeMap::new();
    for tag in list {
        let key = required(tag, "Key")?;
        let value = tag["Value"]
            .as_str()
            .ok_or_else(|| invalid("Tag Value is required"))?;
        if key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || value.chars().count() > 256
            || result.insert(key.into(), value.into()).is_some()
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(result)
}
fn page(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    prefix: &str,
) -> Result<Value, Error> {
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=100).contains(v))
                .ok_or_else(|| invalid("MaxResults must be between 1 and 100"))
        })
        .transpose()?
        .unwrap_or(100) as usize;
    let mut filters = input.clone();
    for key in ["NextToken", "MaxResults"] {
        filters.as_object_mut().expect("object").remove(key);
    }
    let scope = format!(
        "{:x}",
        Sha256::digest(json!([ctx.account, ctx.region, action, filters]).to_string())
    );
    let (after_group, after_name): (String, String) = if let Some(token) = input.get("NextToken") {
        let raw = URL_SAFE_NO_PAD
            .decode(
                token
                    .as_str()
                    .filter(|v| v.len() <= 2048)
                    .ok_or_else(|| invalid("Invalid NextToken"))?,
            )
            .map_err(|_| invalid("Invalid NextToken"))?;
        let token: Value =
            serde_json::from_slice(&raw).map_err(|_| invalid("Invalid NextToken"))?;
        if token["scope"] != scope {
            return Err(invalid("NextToken belongs to another request"));
        }
        serde_json::from_value(token["after"].clone()).map_err(|_| invalid("Invalid NextToken"))?
    } else {
        Default::default()
    };
    let groups = action == "ListScheduleGroups";
    let pattern = format!("{prefix}*");
    let mut statement;
    let mut rows = if groups {
        statement = db.prepare(
            "SELECT document FROM scheduler_groups WHERE account=?1 AND region=?2
             AND name>?3 AND name GLOB ?4 ORDER BY name LIMIT ?5",
        )?;
        statement.query(params![
            ctx.account,
            ctx.region,
            after_name,
            pattern,
            limit as i64 + 1
        ])?
    } else {
        let group = input
            .get("GroupName")
            .map(|_| required(input, "GroupName"))
            .transpose()?;
        // Seek on the (account, region, group_name, name) index in either case.
        let cursor = if let Some(group) = group {
            name(group)?;
            "group_name=?3 AND name>?4"
        } else {
            "(group_name,name)>(?3,?4)"
        };
        statement = db.prepare(&format!(
            "SELECT document FROM scheduler_schedules WHERE account=?1 AND region=?2
             AND {cursor} AND name GLOB ?5
             AND (?6 IS NULL OR json_extract(document,'$.State')=?6)
             ORDER BY group_name,name LIMIT ?7"
        ))?;
        statement.query(params![
            ctx.account,
            ctx.region,
            group.unwrap_or(&after_group),
            after_name,
            pattern,
            input["State"].as_str(),
            limit as i64 + 1
        ])?
    };
    let field = if groups {
        "ScheduleGroups"
    } else {
        "Schedules"
    };
    let mut output = json!({});
    let mut values: Vec<Value> = Vec::new();
    while let Some(row) = rows.next()? {
        if values.len() == limit {
            let last = &values[limit - 1];
            let after = (
                last["GroupName"].as_str().unwrap_or_default(),
                &last["Name"],
            );
            output["NextToken"] =
                json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":after}).to_string()));
            break;
        }
        let mut value: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
        if !groups {
            value.as_object_mut().expect("schedule").retain(|key, _| {
                matches!(
                    key.as_str(),
                    "Arn"
                        | "Name"
                        | "GroupName"
                        | "State"
                        | "CreationDate"
                        | "LastModificationDate"
                        | "Target"
                )
            });
            value["Target"] = json!({"Arn":value["Target"]["Arn"]});
        }
        values.push(value);
    }
    output[field] = Value::Array(values);
    Ok(output)
}
