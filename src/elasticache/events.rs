//! Durable local lifecycle events with AWS's fourteen-day history window.
use super::*;
use chrono::{DateTime, Utc};

const RETENTION: i64 = 14 * 24 * 60 * 60 * 1000;
const SOURCES: &[(&str, &str)] = &[
    ("cluster", "cache-cluster"),
    ("parametergroup", "cache-parameter-group"),
    ("securitygroup", "cache-security-group"),
    ("subnetgroup", "cache-subnet-group"),
    ("replicationgroup", "replication-group"),
    ("serverlesscache", "serverless-cache"),
    ("user", "user"),
    ("usergroup", "user-group"),
];

pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    previous: Option<&Value>,
    current: Option<&Value>,
) -> Result<(), Error> {
    let doc = current.or(previous).expect("event resource");
    #[cfg(feature = "sns")]
    notify(db, ctx, kind, name, previous, current)?;
    // The private replication group's status drives the serverless lifecycle.
    let serverless = text(&doc["Local"], "Serverless");
    if serverless.is_some()
        && (kind != "replicationgroup"
            || previous.is_none()
            || current.is_none()
            || previous.unwrap()["Status"] == current.unwrap()["Status"])
    {
        return Ok(());
    }
    let previous = previous
        .filter(|value| kind != "snapshot" || value.get("ServerlessCacheSnapshotName").is_some());
    let (source, name) = if let Some(name) = serverless {
        ("serverless-cache", name)
    } else if kind == "snapshot" {
        let Some(name) = text(doc, "ServerlessCacheSnapshotName") else {
            return Ok(());
        };
        ("serverless-cache-snapshot", name)
    } else {
        let Some((_, source)) = SOURCES.iter().find(|(key, _)| *key == kind) else {
            return Ok(());
        };
        (*source, name)
    };
    let status = |value: &Value| {
        ["CacheClusterStatus", "Status", "SnapshotStatus"]
            .into_iter()
            .find_map(|key| text(value, key))
            .map(str::to_owned)
    };
    let change = match (previous, current) {
        (None, Some(_)) => "created".to_owned(),
        (Some(_), None) => "deleted".to_owned(),
        (Some(before), Some(after)) => {
            let phase_changed = before["Local"]["TestFailover"] != after["Local"]["TestFailover"];
            let mut before = before.clone();
            let mut after = after.clone();
            for value in [&mut before, &mut after] {
                for key in ["Local", "Tags"] {
                    value.as_object_mut().expect("resource").remove(key);
                }
            }
            if before == after && !phase_changed {
                return Ok(());
            }
            if status(&before) != status(&after) {
                status(&after).unwrap_or_else(|| "modified".into())
            } else {
                "modified".into()
            }
        }
        _ => unreachable!(),
    };
    let now = Utc::now().timestamp_millis();
    db.execute(
        "DELETE FROM elasticache_events WHERE time<?1",
        [now - RETENTION],
    )?;
    let emit = |source: &str, name: &str, message: &str| -> Result<(), Error> {
        db.execute("INSERT INTO elasticache_events(account,region,source,name,time,message) VALUES(?1,?2,?3,?4,?5,?6)",
            params![ctx.account,ctx.region,source,name,now,message])?;
        Ok(())
    };
    // TestFailover admission and recovery are committed with the group's state.
    // The event history outlives group deletion and the rolling quota window.
    if source == "replication-group"
        && let (Some(before), Some(after)) = (previous, current)
    {
        if let Some(test) = before["Local"].get("TestFailover") {
            let old = required(test, "Primary")?;
            if let Some(current) = after["Local"].get("TestFailover") {
                if test.get("Promoted").is_none()
                    && let Some(new) = text(current, "Promoted")
                {
                    let message =
                        format!("Failover from primary node {old} to replica node {new} completed");
                    emit("cache-cluster", old, &message)?;
                    emit(source, name, &message)?;
                    emit("cache-cluster", old, "Recovering cache nodes 0001")?;
                }
                return Ok(());
            }
            if after["Status"] == "available" {
                return emit(
                    "cache-cluster",
                    old,
                    "Finished recovery for cache nodes 0001",
                );
            }
        }
        if let Some(test) = after["Local"].get("TestFailover") {
            let count: i64 = db.query_row(
                "SELECT count(*) FROM elasticache_events WHERE account=?1 AND region=?2
                 AND time>?3 AND source='replication-group'
                 AND message GLOB 'Test Failover API called for node group *'",
                params![ctx.account, ctx.region, now - 86_400_000],
                |row| row.get(0),
            )?;
            if count >= 15 {
                return Err(Error::new(
                    "TestFailoverNotAvailableFault",
                    "Only 15 shard failover tests are allowed in a rolling 24-hour period",
                ));
            }
            let shard = required(test, "Shard")?;
            return emit(
                source,
                name,
                &format!("Test Failover API called for node group {shard}"),
            );
        }
    }
    if source == "cache-cluster" && matches!(change.as_str(), "rebooting" | "available")
        && let Some(group) = text(doc, "ReplicationGroupId")
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM elasticache_resources WHERE account=?1 AND region=?2
             AND kind='replicationgroup' AND name=?3 AND json_extract(document,'$.Local.TestFailover.Primary')=?4)",
            params![ctx.account, ctx.region, group, name],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Ok(());
    }
    emit(source, name, &format!("{source} {name} {change}"))
}

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let source = text(input, "SourceType");
    if source.is_some_and(|s| {
        s != "serverless-cache-snapshot" && !SOURCES.iter().any(|(_, value)| *value == s)
    }) {
        return Err(invalid("Invalid SourceType"));
    }
    let duration = text(input, "Duration")
        .unwrap_or("60")
        .parse::<i64>()
        .ok()
        .filter(|v| (1..=20160).contains(v))
        .ok_or_else(|| invalid("Duration must be 1 to 20160 minutes"))?;
    let limit = text(input, "MaxRecords")
        .unwrap_or("100")
        .parse::<usize>()
        .ok()
        .filter(|v| (20..=100).contains(v))
        .ok_or_else(|| invalid("MaxRecords must be 20 to 100"))?;
    let timestamp = |key| -> Result<Option<i64>, Error> {
        text(input, key)
            .map(|value| {
                DateTime::parse_from_rfc3339(value)
                    .map(|t| t.timestamp_millis())
                    .map_err(|_| invalid(format!("Invalid {key}")))
            })
            .transpose()
    };
    let now = Utc::now().timestamp_millis();
    let mut end = timestamp("EndTime")?.unwrap_or(now);
    let mut start = timestamp("StartTime")?.unwrap_or(end - duration * 60_000);
    if start > end {
        return Err(invalid("StartTime must not exceed EndTime"));
    }
    let mut query = input.clone();
    for key in ["Marker", "MaxRecords"] {
        query.as_object_mut().expect("query").remove(key);
    }
    let binding = json!({"account":ctx.account,"region":ctx.region,"query":query});
    let mut after = 0i64;
    let mut high: i64 = db.query_row(
        "SELECT COALESCE(MAX(id),0) FROM elasticache_events WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region],
        |r| r.get(0),
    )?;
    if let Some(marker) = text(input, "Marker") {
        let token: Value = URL_SAFE_NO_PAD
            .decode(marker)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .ok_or_else(|| invalid("Invalid Marker"))?;
        if token["binding"] != binding {
            return Err(invalid("Marker belongs to another request"));
        }
        let integer = |key| token[key].as_i64().ok_or_else(|| invalid("Invalid Marker"));
        after = integer("after")?;
        high = integer("high")?;
        start = integer("start")?;
        end = integer("end")?;
        if after < 0 || after > high || start > end {
            return Err(invalid("Invalid Marker"));
        }
    }
    let mut statement = db.prepare("SELECT id,source,name,time,message FROM elasticache_events WHERE account=?1 AND region=?2 AND id>?3 AND id<=?4 AND time>=?5 AND time<=?6 AND (?7 IS NULL OR source=?7) AND (?8 IS NULL OR name=?8) ORDER BY id LIMIT ?9")?;
    let rows = statement
        .query_map(
            params![
                ctx.account,
                ctx.region,
                after,
                high,
                start.max(now - RETENTION),
                end,
                source,
                text(input, "SourceIdentifier"),
                (limit + 1) as i64
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let events: Vec<_> = rows.iter().take(limit).map(|(_,source,name,time,message)| json!({
        "SourceType":source,"SourceIdentifier":name,"Message":message,
        "Date":DateTime::<Utc>::from_timestamp_millis(*time).expect("stored timestamp").to_rfc3339(),
    })).collect();
    let mut result = json!({"Events":events});
    if rows.len() > limit {
        result["Marker"] = json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({
            "binding":binding,"after":rows[limit-1].0,"high":high,"start":start,"end":end,
        }))?));
    }
    Ok(result)
}

pub(super) fn configure(
    _db: &Connection,
    _ctx: &Context,
    input: &Value,
    _cluster: &mut Value,
) -> Result<(), Error> {
    if input.get("NotificationTopicArn").is_none() && input.get("NotificationTopicStatus").is_none()
    {
        return Ok(());
    }
    #[cfg(not(feature = "sns"))]
    return Err(Error::unsupported("Cache notifications require local SNS"));
    #[cfg(feature = "sns")]
    {
        let status = text(input, "NotificationTopicStatus").unwrap_or("active");
        if !matches!(status, "active" | "inactive") {
            return Err(invalid(
                "NotificationTopicStatus must be active or inactive",
            ));
        }
        let topic = text(input, "NotificationTopicArn")
            .or_else(|| text(&_cluster["NotificationConfiguration"], "TopicArn"))
            .ok_or_else(|| invalid("NotificationTopicStatus requires a topic"))?;
        if status == "active" || input.get("NotificationTopicArn").is_some() {
            let doc = crate::sns::load_topic(_db, _ctx, topic).map_err(|error| {
                if error.code == "NotFound" {
                    invalid("Unknown local SNS topic")
                } else {
                    error
                }
            })?;
            if doc["Owner"] != _ctx.account || topic.ends_with(".fifo") {
                return Err(invalid(
                    "Expected a standard SNS topic owned by the cache account",
                ));
            }
        }
        _cluster["NotificationConfiguration"] = json!({"TopicArn":topic,"TopicStatus":status});
        Ok(())
    }
}

#[cfg(feature = "sns")]
fn notify(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    previous: Option<&Value>,
    current: Option<&Value>,
) -> Result<(), Error> {
    let Some(before) = previous else {
        return Ok(());
    };
    let after = current.unwrap_or(&Value::Null);
    let member;
    let (cluster, event) = match kind {
        "cluster" => {
            let event = match (
                text(before, "CacheClusterStatus"),
                text(after, "CacheClusterStatus"),
            ) {
                (_, None) if current.is_none() => "DeleteCacheClusterComplete",
                (Some("creating"), Some("available")) => "CacheClusterProvisioningComplete",
                (Some("creating"), Some("failed")) => "CacheClusterProvisioningFailed",
                (Some("rebooting"), Some("available")) => "CacheNodesRebooted",
                (Some("modifying"), Some("available"))
                    if before["Local"]["MemoryUpdating"] == true =>
                {
                    "CacheClusterScalingComplete"
                }
                _ if before["CacheParameterGroup"] != after["CacheParameterGroup"]
                    && after["CacheParameterGroup"]["ParameterApplyStatus"] == "in-sync" =>
                {
                    "CacheClusterParametersChanged"
                }
                _ => return Ok(()),
            };
            (current.unwrap_or(before), event)
        }
        "replicationgroup" if after["Status"] == "available" => {
            let event = if before["Local"]["FailoverPending"] == true
                && after["Local"].get("FailoverPending").is_none()
            {
                "FailoverComplete"
            } else if before["Status"] == "creating" {
                "CreateReplicationGroupComplete"
            } else {
                return Ok(());
            };
            let Some(primary) = text(&after["Local"], "Primary") else {
                return Ok(());
            };
            member = match load(db, ctx, "cluster", primary) {
                Ok(doc) => doc,
                Err(e) if e.status == StatusCode::NOT_FOUND => return Ok(()),
                Err(e) => return Err(e),
            };
            (&member, event)
        }
        "snapshot"
            if before["SnapshotStatus"] == "creating" && after["SnapshotStatus"] == "available" =>
        {
            let Some(source) = text(&after["Local"], "SourceCluster") else {
                return Ok(());
            };
            member = match load(db, ctx, "cluster", source) {
                Ok(doc) if doc["Local"]["Id"] == after["Local"]["SourceId"] => doc,
                Ok(_) => return Ok(()),
                Err(e) if e.status == StatusCode::NOT_FOUND => return Ok(()),
                Err(e) => return Err(e),
            };
            (&member, "SnapshotComplete")
        }
        _ => return Ok(()),
    };
    let config = &cluster["NotificationConfiguration"];
    if config["TopicStatus"] != "active" {
        return Ok(());
    }
    let id = if kind == "snapshot" {
        required(cluster, "CacheClusterId")?
    } else {
        name
    };
    let input = json!({"Service":"elasticache","SourceArn":cluster["ARN"],"TopicArn":config["TopicArn"],
        "Message":format!("ElastiCache:{event} : {id}")});
    // A removed topic must not prevent a cache from starting or shutting down.
    db.execute_batch("SAVEPOINT cache_notification")?;
    if let Err(error) = crate::sns::publish_service(db, ctx, &input, 0) {
        db.execute_batch("ROLLBACK TO cache_notification")?;
        tracing::warn!(%error, cache=%id, "Cache notification failed");
    }
    db.execute_batch("RELEASE cache_notification")?;
    Ok(())
}
