mod control;
#[cfg(feature = "autoscaling")]
pub(crate) use control::targets as update_targets;
mod runtime;
mod tls;
pub(crate) use runtime::{Listeners, monitor, restore};

use crate::{App, ec2};
use aws_mock::{Context, Error};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationError", message)
}
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn integer(value: &Value, key: &str, default: i64, min: i64, max: i64) -> Result<i64, Error> {
    let n = value[key]
        .as_str()
        .map(str::parse::<i64>)
        .transpose()
        .map_err(|_| invalid(format!("Invalid {key}")))?
        .unwrap_or(default);
    if !(min..=max).contains(&n) {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(n)
}
fn boolean(value: &Value, key: &str, default: bool) -> Result<bool, Error> {
    match value[key].as_str() {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => Err(invalid(format!("Invalid {key}"))),
    }
}
fn list(value: &Value, key: &str) -> Vec<Value> {
    value[key].as_array().cloned().unwrap_or_default()
}
fn strings(value: &Value, key: &str) -> Vec<String> {
    list(value, key)
        .into_iter()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect()
}
fn decode(input: &Value) -> Result<Value, Error> {
    fn insert(out: &mut Value, path: &[&str], value: &Value) -> Result<(), Error> {
        if path.is_empty() {
            *out = value.clone();
            return Ok(());
        }
        if path[0] == "member" {
            let index = path
                .get(1)
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|v| (1..=1000).contains(v))
                .ok_or_else(|| invalid("Invalid list member"))?;
            if out.is_null() {
                *out = json!([]);
            }
            let rows = out.as_array_mut().ok_or_else(|| invalid("Invalid list"))?;
            rows.resize(rows.len().max(index), Value::Null);
            insert(&mut rows[index - 1], &path[2..], value)
        } else {
            if out.is_null() {
                *out = json!({});
            }
            let object = out
                .as_object_mut()
                .ok_or_else(|| invalid("Invalid structure"))?;
            insert(
                object.entry(path[0]).or_insert(Value::Null),
                &path[1..],
                value,
            )
        }
    }
    let mut out = json!({});
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Invalid request"))?
    {
        insert(&mut out, &key.split('.').collect::<Vec<_>>(), value)?;
    }
    Ok(out)
}
fn key(kind: &str) -> &'static str {
    match kind {
        "loadbalancer" => "LoadBalancerArn",
        "targetgroup" => "TargetGroupArn",
        "listener" => "ListenerArn",
        _ => "RuleArn",
    }
}
fn missing(kind: &str) -> Error {
    Error::new(
        match kind {
            "loadbalancer" => "LoadBalancerNotFound",
            "targetgroup" => "TargetGroupNotFound",
            "listener" => "ListenerNotFound",
            _ => "RuleNotFound",
        },
        format!("{kind} does not exist"),
    )
}
pub(crate) fn load(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    arn: &str,
) -> Result<(Value, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND arn=?4",params![ctx.account,ctx.region,kind,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) = row.ok_or_else(|| missing(kind))?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&internal)?,
    ))
}
fn resources(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<(Value, Value)>, Error> {
    let mut stmt=db.prepare("SELECT document,internal FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY arn")?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region, kind], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(a, b)| Ok((serde_json::from_str(&a)?, serde_json::from_str(&b)?)))
        .collect()
}
fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    doc: &Value,
    internal: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO elbv2_resources(account,region,kind,arn,document,internal) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,kind,arn) DO UPDATE SET document=excluded.document,internal=excluded.internal",params![ctx.account,ctx.region,kind,required(doc,key(kind))?,doc.to_string(),internal.to_string()])?;
    Ok(())
}
fn delete(db: &Connection, ctx: &Context, kind: &str, arn: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND arn=?4",
        params![ctx.account, ctx.region, kind, arn],
    )?;
    Ok(())
}
fn arn(ctx: &Context, resource: &str) -> String {
    format!(
        "arn:{}:elasticloadbalancing:{}:{}:{resource}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn tags(input: &Value) -> Result<Value, Error> {
    let rows = list(input, "Tags");
    let mut keys = BTreeSet::new();
    for t in &rows {
        let k = required(t, "Key")?;
        if k.len() > 128
            || text(t, "Value").len() > 256
            || k.to_ascii_lowercase().starts_with("aws:")
            || !keys.insert(k)
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    if rows.len() > 50 {
        return Err(Error::new("TooManyTags", "At most 50 tags are allowed"));
    }
    Ok(json!(rows))
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &str,
    rows: Vec<Value>,
) -> Result<Value, Error> {
    let limit = integer(input, "PageSize", 400, 1, 400)? as usize;
    let mut selection = input.clone();
    let map = selection.as_object_mut().expect("request");
    map.remove("Marker");
    map.remove("PageSize");
    let scope = json!([ctx.account, ctx.region, action, selection]);
    let offset = if let Some(token) = input["Marker"].as_str() {
        let decoded = URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| invalid("Invalid Marker"))?;
        let cursor: Value =
            serde_json::from_slice(&decoded).map_err(|_| invalid("Invalid Marker"))?;
        if cursor["scope"] != scope {
            return Err(invalid("Invalid Marker"));
        }
        cursor["offset"]
            .as_u64()
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(|| invalid("Invalid Marker"))?
    } else {
        0
    };
    if offset > rows.len() {
        return Err(invalid("Invalid Marker"));
    }
    let end = offset.saturating_add(limit).min(rows.len());
    let mut result = json!({key:rows[offset..end]});
    if end < rows.len() {
        result["NextMarker"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":end}).to_string()));
    }
    Ok(result)
}

pub(crate) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let input = decode(input)?;
    control::handle(app, ctx, action, &input)
}
