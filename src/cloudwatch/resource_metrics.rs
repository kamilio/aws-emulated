//! ResourceMetricsConfiguration control plane for colocated resources.
//! AWS uses this configuration for high-resolution OpenTelemetry collection.
//! No OTel collector is implemented here; classic metrics and service monitoring
//! settings are deliberately unaffected. Local existence is not evidence that
//! AWS supports a particular resource type for OTel detailed monitoring.
use super::*;

fn validation(message: &str) -> Error {
    Error::new("ValidationException", message)
}
fn missing() -> Error {
    let mut error = Error::new(
        "ResourceNotFoundException",
        "Resource or resource metrics configuration does not exist",
    );
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
fn parse<'a>(ctx: &Context, input: &'a Value) -> Result<(&'a str, Vec<&'a str>), Error> {
    let arn = input["ResourceArn"]
        .as_str()
        .ok_or_else(|| validation("ResourceArn is required"))?;
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    let segment = |s: &str| s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    if !(20..=2048).contains(&arn.chars().count())
        || parts.len() != 6
        || parts[0] != "arn"
        || parts[1].is_empty()
        || !segment(parts[1])
        || parts[2].is_empty()
        || !segment(parts[2])
        || !segment(parts[3])
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || parts[5].is_empty()
        || arn.chars().any(char::is_control)
    {
        return Err(validation("ResourceArn is not a valid resource ARN"));
    }
    if parts[1] != ctx.partition() || parts[3] != ctx.region || parts[4] != ctx.account {
        return Err(missing());
    }
    Ok((arn, parts))
}
fn selections(input: &Value) -> Result<Option<Value>, Error> {
    let Some(value) = input.get("MetricSelections") else {
        return Ok(None);
    };
    let list = value
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| validation("MetricSelections must contain exactly one selection"))?;
    let names = list[0]["IncludeMetrics"]
        .as_array()
        .filter(|v| (1..=500).contains(&v.len()))
        .ok_or_else(|| validation("IncludeMetrics must contain 1 to 500 metric names"))?;
    if names.iter().any(|v| {
        !v.as_str().is_some_and(|s| {
            (1..=255).contains(&s.chars().count()) && !s.chars().any(char::is_control)
        })
    }) {
        return Err(validation(
            "Metric names must contain 1 to 255 characters without control characters",
        ));
    }
    Ok(Some(value.clone()))
}
fn source(db: &Connection, ctx: &Context, arn: &str, parts: &[&str]) -> Result<String, Error> {
    let resource = parts[5];
    let (table, enabled, query, key) = match parts[2] {
        "sqs" if !resource.contains(['/', ':']) => (
            "queues",
            cfg!(feature = "sqs"),
            "SELECT identity FROM queues WHERE account=?1 AND region=?2 AND name=?3",
            resource,
        ),
        "kinesis" if resource.starts_with("stream/") => (
            "kinesis_streams",
            cfg!(feature = "kinesis"),
            "SELECT CAST(id AS TEXT) FROM kinesis_streams WHERE account=?1 AND region=?2 AND name=substr(?3,instr(?3,':stream/')+8) AND json_extract(document,'$.StreamARN')=?3 AND json_extract(document,'$.StreamStatus')!='DELETING'",
            arn,
        ),
        "ec2" if resource.starts_with("instance/") => (
            "ec2_resources",
            cfg!(feature = "ec2"),
            "SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3 AND json_extract(document,'$.instanceState.name')!='terminated'",
            &resource[9..],
        ),
        "rds" if resource.starts_with("db:") => (
            "rds_resources",
            cfg!(feature = "rds"),
            "SELECT json_extract(document,'$.DbiResourceId') FROM rds_resources WHERE account=?1 AND region=?2 AND kind='db' AND name=substr(?3,instr(?3,':db:')+4) AND json_extract(document,'$.DBInstanceArn')=?3 AND json_extract(document,'$.DBInstanceStatus')!='deleting'",
            arn,
        ),
        "rds" if resource.starts_with("cluster:") => (
            "rds_resources",
            cfg!(feature = "rds"),
            "SELECT json_extract(document,'$.DbClusterResourceId') FROM rds_resources WHERE account=?1 AND region=?2 AND kind='cluster' AND name=substr(?3,instr(?3,':cluster:')+9) AND json_extract(document,'$.DBClusterArn')=?3 AND json_extract(document,'$.Status')!='deleting'",
            arn,
        ),
        "elasticache"
            if resource.starts_with("cluster:")
                || resource.starts_with("replicationgroup:")
                || resource.starts_with("serverlesscache:") =>
        {
            (
                "elasticache_resources",
                cfg!(feature = "elasticache"),
                "SELECT COALESCE(json_extract(document,'$.Local.Group'),json_extract(document,'$.Local.Id'),json_extract(document,'$.ReplicationGroupCreateTime')) FROM elasticache_resources WHERE account=?1 AND region=?2 AND kind IN ('cluster','replicationgroup','serverlesscache') AND json_extract(document,'$.ARN')=?3 AND COALESCE(json_extract(document,'$.Status'),json_extract(document,'$.CacheClusterStatus'))!='deleting'",
                arn,
            )
        }
        _ => {
            return Err(validation(
                "This resource type is not supported by the local resource metrics configuration catalog",
            ));
        }
    };
    if !enabled
        || !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Err(Error::unsupported(
            "The resource owner must be enabled in the same local emulator; remote resources are not inspected",
        ));
    }
    db.query_row(query, params![ctx.account, ctx.region, key], |r| {
        r.get::<_, Option<String>>(0)
    })
    .optional()?
    .flatten()
    .ok_or_else(missing)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let (arn, parts) = parse(ctx, input)?;
    let saved:Option<(String,String)>=db.query_row("SELECT document,identity FROM cloudwatch_resource_metrics WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if action == "DeleteResourceMetricsConfiguration" {
        if saved.is_none() {
            return Err(missing());
        }
        db.execute(
            "DELETE FROM cloudwatch_resource_metrics WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
        )?;
        return Ok(json!({}));
    }
    if action != "CreateResourceMetricsConfiguration" && saved.is_none() {
        return Err(missing());
    }
    let selection = if action == "GetResourceMetricsConfiguration" {
        None
    } else {
        selections(input)?
    };
    let identity = source(db, ctx, arn, &parts)?;
    let previous = saved.filter(|(_, owner)| owner == &identity);
    if action == "CreateResourceMetricsConfiguration" && previous.is_some() {
        let mut error = Error::new(
            "ConflictException",
            "A configuration already exists for this resource",
        );
        error.status = axum::http::StatusCode::CONFLICT;
        return Err(error);
    }
    if action != "CreateResourceMetricsConfiguration" && previous.is_none() {
        return Err(missing());
    }
    if action == "GetResourceMetricsConfiguration" {
        return Ok(
            json!({"ResourceMetricsConfiguration":serde_json::from_str::<Value>(&previous.unwrap().0)?}),
        );
    }
    let timestamp = now();
    let mut doc = if let Some((raw, _)) = previous {
        serde_json::from_str::<Value>(&raw)?
    } else {
        json!({"ResourceArn":arn,"CreatedAt":timestamp})
    };
    doc["UpdatedAt"] = json!(timestamp);
    doc.as_object_mut()
        .expect("configuration")
        .remove("MetricSelections");
    if let Some(selection) = selection {
        doc["MetricSelections"] = selection;
    }
    db.execute("INSERT INTO cloudwatch_resource_metrics(account,region,arn,document,identity) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,arn) DO UPDATE SET document=excluded.document,identity=excluded.identity",params![ctx.account,ctx.region,arn,doc.to_string(),identity])?;
    Ok(json!({"ResourceMetricsConfiguration":doc}))
}
