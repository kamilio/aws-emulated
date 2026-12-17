pub(crate) mod autoscaling;
pub(crate) mod ecs;
mod capacity;
mod control;
pub(crate) mod role;
mod forwarding;
#[cfg(feature = "autoscaling")]
pub(crate) use aws_mock::elbv2_catalog::targets as update_targets;
mod lambda;
mod network;
pub(crate) mod network_catalog;
mod runtime;
mod selection;
mod stickiness;
mod tls;
mod certificate_catalog;
mod websocket;
pub(crate) use runtime::{Listeners, monitor, monitor_metrics, restore};

use crate::App;
#[cfg(feature = "ec2")]
use crate::ec2;
pub(crate) use aws_mock::elbv2_catalog::load;
use aws_mock::elbv2_catalog::{key, missing, resources, save};
use aws_mock::{Context, Error};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, params};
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
    let _network = if action.starts_with("Describe") {
        None
    } else {
        Some(app.load_balancers.network_operations.lock().await)
    };
    let mut checked = network_catalog::prepare(app, ctx, action, &input).await?;
    let certificates = certificate_catalog::prepare(app, ctx, action, &input).await?;
    if certificates.is_object() {
        if checked.is_null() { checked = json!({}); }
        checked["certificates"] = certificates;
    }
    let result = if action == "CreateLoadBalancer" {
        role::create(app, ctx, &input, &checked).await
    } else {
        control::handle(app, ctx, action, &input, &checked)
    };
    if result.is_ok() {
        if action == "DeleteLoadBalancer"
            && let Err(error) = role::release(app, required(&input, "LoadBalancerArn")?).await
        {
            tracing::warn!(%error, "Load balancer IAM release will retry");
        }
        let scope = match action {
            "DeleteLoadBalancer" => input["LoadBalancerArn"].as_str(),
            "DeleteListener" => input["ListenerArn"].as_str(),
            _ => checked["certificates"]["owner"].as_str(),
        };
        // Terraform may delete an IAM certificate immediately after its attachment.
        // Release committed orphan references before replying; outages remain queued.
        if let Some(scope) = scope {
            if let Err(error) = certificate_catalog::release(app, Some(scope)).await {
                tracing::warn!(%error, "Listener certificate release will retry");
            }
        }
    }
    result
}
