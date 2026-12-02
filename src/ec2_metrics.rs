//! CloudWatch CPU and network measurements from native Linux guest counters.
use crate::{Context, Error, Store};
use axum::{
    http::{Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn invalid(message: &str) -> Error {
    Error::new("InvalidMetricSample", message)
}
fn denied() -> Error {
    let mut error = invalid("Not found");
    error.status = StatusCode::NOT_FOUND;
    error
}
fn clock() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}

fn counters(input: &Value) -> Result<Value, Error> {
    let boot = input["boot"]
        .as_str()
        .and_then(|v| uuid::Uuid::parse_str(v).ok())
        .ok_or_else(|| invalid("Invalid boot identity"))?
        .to_string();
    let uptime = input["uptime"]
        .as_str()
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| invalid("Invalid guest uptime"))?;
    let mut cpu = input["cpu"]
        .as_str()
        .ok_or_else(|| invalid("Missing CPU counters"))?
        .split_whitespace();
    if cpu.next() != Some("cpu") {
        return Err(invalid("Expected aggregate CPU counters"));
    }
    // guest and guest_nice are already included in user and nice: never count twice.
    let ticks: Vec<u64> = cpu
        .take(8)
        .map(|v| v.parse().map_err(|_| invalid("Invalid CPU counter")))
        .collect::<Result<_, _>>()?;
    if ticks.len() != 8 {
        return Err(invalid("Incomplete CPU counters"));
    }
    let total = ticks
        .iter()
        .try_fold(0u64, |sum, v| sum.checked_add(*v))
        .ok_or_else(|| invalid("CPU counter overflow"))?;
    let busy = total - ticks[3] - ticks[4];
    let interfaces = input["interfaces"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 64)
        .ok_or_else(|| invalid("Missing hardware network interfaces"))?;
    let mut network = BTreeMap::new();
    let raw = input["network"]
        .as_str()
        .ok_or_else(|| invalid("Missing network counters"))?;
    for interface in interfaces {
        let name = interface
            .as_str()
            .filter(|v| !v.is_empty() && v.len() <= 64 && *v != "lo")
            .ok_or_else(|| invalid("Invalid interface"))?;
        let fields = raw
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.trim() == name)
            .ok_or_else(|| invalid("Missing interface counters"))?
            .1;
        let fields: Vec<u64> = fields
            .split_whitespace()
            .map(|v| v.parse().map_err(|_| invalid("Invalid network counter")))
            .collect::<Result<_, _>>()?;
        if fields.len() != 16 || network.insert(name, [fields[0], fields[8]]).is_some() {
            return Err(invalid("Invalid interface counters"));
        }
    }
    Ok(json!({"boot":boot,"uptime":uptime,"cpu":[busy,total],"network":network}))
}
fn dimensions(instance: &Value) -> Value {
    let mut sets = vec![];
    for (name, key) in [
        ("InstanceId", "instanceId"),
        ("ImageId", "imageId"),
        ("InstanceType", "instanceType"),
    ] {
        if name == "InstanceId" || instance["monitoring"]["state"] == "enabled" {
            sets.push(json!([{"Name":name,"Value":instance[key]}]));
        }
    }
    if let Some(group) = instance["tagSet"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|tag| tag["key"] == "aws:autoscaling:groupName")
        .and_then(|tag| tag["value"].as_str())
    {
        sets.push(json!([{"Name":"AutoScalingGroupName","Value":group}]));
    }
    json!(sets)
}

// Read persisted group state even when Auto Scaling is omitted from the build.
// Its existing instances and their CloudWatch collection can continue running.
fn group_warmup(db: &Connection, ctx: &Context, id: &str, sets: &Value) -> Result<f64, Error> {
    let Some(name) = sets
        .as_array()
        .into_iter()
        .flatten()
        .find(|d| d[0]["Name"] == "AutoScalingGroupName")
        .and_then(|d| d[0]["Value"].as_str())
    else {
        return Ok(0.0);
    };
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='autoscaling_groups')", [], |r| r.get(0))?;
    if !exists {
        return Ok(0.0);
    }
    let row: Option<(String, String)> = db.query_row("SELECT document,internal FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account,ctx.region,name], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
    let Some((group, internal)) = row else {
        return Ok(0.0);
    };
    let group: Value = serde_json::from_str(&group)?;
    let internal: Value = serde_json::from_str(&internal)?;
    if internal["deleting"] == true
        || !group["Instances"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|m| m["InstanceId"] == id && m["LifecycleState"] == "InService")
    {
        return Ok(f64::INFINITY);
    }
    // A policy launch retains its own warmup deadline. With no configured warmup,
    // ordinary launches contribute immediately; do not invent a default delay.
    Ok(internal["memberWarmups"][id]
        .as_i64()
        .or_else(|| {
            Some(
                internal["memberTimes"][id]
                    .as_i64()?
                    .saturating_add(group["DefaultInstanceWarmup"].as_i64()?),
            )
        })
        .unwrap_or(0) as f64)
}

/// Choose once, retaining an existing local CloudWatch catalog across module changes.
#[doc(hidden)]
pub fn default_owner(db: &Connection, discovery: bool) -> Result<Option<&'static str>, Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_metrics')",
        [],
        |r| r.get(0),
    )?;
    Ok(if local {
        Some("local")
    } else if discovery {
        Some("remote")
    } else {
        None
    })
}
#[doc(hidden)]
pub fn owner<'a>(
    db: &Connection,
    attrs: &'a Value,
    discovery: bool,
) -> Result<Option<&'a str>, Error> {
    Ok(attrs["metricsOwner"]
        .as_str()
        .or(default_owner(db, discovery)?))
}
#[doc(hidden)]
pub fn enabled(owner: Option<&str>) -> bool {
    owner == Some("remote") || (cfg!(feature = "cloudwatch") && owner == Some("local"))
}

struct Report {
    ctx: Context,
    instance: Value,
    attrs: Value,
    input: Value,
    previous: Option<String>,
    at: f64,
}
fn instance(db: &Connection, id: &str, token: &str) -> Result<(Context, Value, Value), Error> {
    let row: Option<(String,String,String,String)> = db.query_row("SELECT account,region,document,attributes FROM ec2_resources WHERE kind='instance' AND id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (account, region, document, attributes) = row.ok_or_else(denied)?;
    let instance: Value = serde_json::from_str(&document)?;
    let attrs: Value = serde_json::from_str(&attributes)?;
    if attrs["seedToken"] != token || instance["instanceState"]["name"] != "running" {
        return Err(denied());
    }
    Ok((
        Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        },
        instance,
        attrs,
    ))
}
fn previous(db: &Connection, ctx: &Context, id: &str) -> Result<Option<String>, Error> {
    Ok(db.query_row("SELECT document FROM ec2_metric_samples WHERE account=?1 AND region=?2 AND instance=?3", params![ctx.account,ctx.region,id], |r| r.get(0)).optional()?)
}
fn prepare(
    store: &Store,
    method: &Method,
    uri: &Uri,
    body: &[u8],
    discovery: bool,
) -> Option<Result<Report, Response>> {
    let path = uri.path().strip_prefix("/__aws_mock/ec2/")?;
    let parts: Vec<_> = path.split('/').collect();
    if parts.len() != 3 || parts[2] != "metrics" {
        return None;
    }
    let result = (|| -> Result<Result<Report, Response>, Error> {
        let db = store.lock()?;
        let (ctx, instance, mut attrs) = instance(&db, parts[0], parts[1])?;
        let selected = owner(&db, &attrs, discovery)?;
        if !enabled(selected) {
            return Err(denied());
        }
        if *method != Method::POST {
            return Ok(Err(
                (StatusCode::METHOD_NOT_ALLOWED, [("allow", "POST")]).into_response()
            ));
        }
        if body.len() > 65536 {
            return Ok(Err(StatusCode::PAYLOAD_TOO_LARGE.into_response()));
        }
        let input: Value =
            serde_json::from_slice(body).map_err(|_| invalid("Invalid metric sample JSON"))?;
        counters(&input)?;
        if attrs["metricsOwner"].is_null() {
            db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.metricsOwner',?4) WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3", params![ctx.account,ctx.region,parts[0],selected])?;
            attrs["metricsOwner"] = json!(selected);
        }
        let previous = previous(&db, &ctx, parts[0])?;
        Ok(Ok(Report {
            ctx,
            instance,
            attrs,
            input,
            previous,
            at: clock(),
        }))
    })();
    Some(result.unwrap_or_else(|e| Err((e.status, e.message).into_response())))
}
fn accept(store: &Store, report: Report, checked: Option<&Value>) -> Result<Response, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let id = report.instance["instanceId"].as_str().expect("instance id");
    let (ctx, current, attrs) = instance(
        &tx,
        id,
        report.attrs["seedToken"].as_str().expect("seed token"),
    )?;
    // Remote lookups never hold the database lock. Discard observations made
    // obsolete by another report, lifecycle change, or monitoring/ownership edit.
    if current != report.instance
        || ctx.account != report.ctx.account
        || ctx.region != report.ctx.region
        || attrs["metricsOwner"] != report.attrs["metricsOwner"]
        || attrs["autoScalingOwner"] != report.attrs["autoScalingOwner"]
        || previous(&tx, &ctx, id)? != report.previous
    {
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let remote = attrs["autoScalingOwner"].as_str().map(|owner| {
        let warmup = checked
            .filter(|v| {
                v["Eligible"] == true
                    && v["AutoScalingGroupARN"] == owner
                    && v["InstanceId"] == id
                    && current["tagSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|tag| {
                            tag["key"] == "aws:autoscaling:groupName"
                                && tag["value"] == v["AutoScalingGroupName"]
                        })
            })
            .and_then(|v| v["WarmupUntil"].as_i64())
            .map(|v| v as f64)
            .unwrap_or(f64::INFINITY);
        (owner, warmup)
    });
    ingest(&tx, &ctx, &current, &report.input, report.at, remote)?;
    tx.commit()?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// The private guest transport uses the same per-instance capability as cloud-init.
/// It is independent of IMDS being enabled and cannot be reached through IMDS paths.
pub fn request(store: &Store, method: &Method, uri: &Uri, body: &[u8]) -> Option<Response> {
    Some(match prepare(store, method, uri, body, false)? {
        Err(response) => response,
        Ok(report) => {
            accept(store, report, None).unwrap_or_else(|e| (e.status, e.message).into_response())
        }
    })
}

/// Resolve the remote group's current membership before admitting its measurements.
#[cfg(feature = "discovery")]
pub async fn request_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    method: &Method,
    uri: &Uri,
    body: &[u8],
) -> Option<Response> {
    let report = match prepare(store, method, uri, body, services.is_some())? {
        Err(response) => return Some(response),
        Ok(report) => report,
    };
    let mut checked = None;
    if let (Some(owner), Some(services)) = (report.attrs["autoScalingOwner"].as_str(), services) {
        match services
            .json(
                &report.ctx,
                "autoscaling",
                "AwsEmulatedAutoScaling.GetInstanceMetricState",
                &json!({"AutoScalingGroupARN":owner,"InstanceId":report.instance["instanceId"]}),
            )
            .await
        {
            Ok(value) => checked = Some(value),
            Err(error) => {
                tracing::warn!(%error,"EC2 group metrics await Auto Scaling; instance metrics continue")
            }
        }
    }
    Some(
        accept(store, report, checked.as_ref())
            .unwrap_or_else(|e| (e.status, e.message).into_response()),
    )
}

fn ingest(
    db: &Connection,
    ctx: &Context,
    instance: &Value,
    input: &Value,
    now: f64,
    remote: Option<(&str, f64)>,
) -> Result<(), Error> {
    let id = instance["instanceId"]
        .as_str()
        .ok_or_else(|| invalid("Missing instance identity"))?;
    let mut sample = counters(input)?;
    let period = if instance["monitoring"]["state"] == "enabled" {
        60i64
    } else {
        300
    };
    let sets = dimensions(instance);
    let dimensions = sets.to_string();
    let previous: Option<(String,String)>=db.query_row("SELECT document,published FROM ec2_metric_samples WHERE account=?1 AND region=?2 AND instance=?3",params![ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (previous, published): (Value, Value) = previous
        .map(|(a, b)| Ok::<_, Error>((serde_json::from_str(&a)?, serde_json::from_str(&b)?)))
        .transpose()?
        .unwrap_or((Value::Null, json!({})));
    if previous["boot"] == sample["boot"]
        && previous["uptime"]
            .as_f64()
            .is_some_and(|v| v >= sample["uptime"].as_f64().expect("uptime"))
    {
        return Ok(());
    }
    if let Some((owner, warmup)) = remote {
        sample["groupOwner"] = json!(owner);
        sample["groupReady"] = json!(warmup.is_finite());
    }
    sample["at"] = json!(now);
    sample["period"] = json!(period);
    sample["dimensions"] = json!(dimensions);
    db.execute("INSERT INTO ec2_metric_samples(account,region,instance,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,instance) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,sample.to_string()])?;
    let Some(start) = previous["at"].as_f64() else {
        return Ok(());
    };
    // A reboot, cadence/membership change, counter reset or prolonged collection
    // outage establishes a baseline; never invent utilization during a blind gap.
    if previous["boot"] != sample["boot"]
        || previous["period"] != period
        || previous["dimensions"] != dimensions
        || !(0.0..=120.0).contains(&(now - start))
        || now <= start
    {
        return Ok(());
    }
    let delta = (|| {
        let busy = sample["cpu"][0]
            .as_u64()?
            .checked_sub(previous["cpu"][0].as_u64()?)?;
        let total = sample["cpu"][1]
            .as_u64()?
            .checked_sub(previous["cpu"][1].as_u64()?)?;
        if total == 0 || busy > total {
            return None;
        }
        let network = sample["network"].as_object()?;
        if previous["network"].as_object()?.len() != network.len() {
            return None;
        }
        let mut bytes = [0u64; 2];
        for (name, counts) in network {
            for index in 0..2 {
                bytes[index] = bytes[index].checked_add(
                    counts[index]
                        .as_u64()?
                        .checked_sub(previous["network"][name][index].as_u64()?)?,
                )?;
            }
        }
        Some((busy as f64 / total as f64 * 100.0, bytes))
    })();
    let Some((cpu, bytes)) = delta else {
        return Ok(());
    };
    let until = published[period.to_string()].as_f64().unwrap_or(0.0);
    let warmup = if let Some((owner, warmup)) = remote {
        // Do not backfill group observations across missing authority or a new owner.
        if previous["groupOwner"] == owner && previous["groupReady"] == true {
            warmup
        } else {
            f64::INFINITY
        }
    } else {
        group_warmup(db, ctx, id, &sets)?
    };
    let mut cursor = start;
    while cursor < now {
        let slot = (cursor / period as f64).floor() as i64 * period;
        let mut end = now.min((slot + period) as f64);
        let mut selected = sets.clone();
        if cursor < warmup {
            // Split at the exact saved deadline. Instance/image/type series keep
            // the whole observation while the group receives only its eligible part.
            end = end.min(warmup);
            selected
                .as_array_mut()
                .expect("dimension sets")
                .retain(|d| d[0]["Name"] != "AutoScalingGroupName");
        }
        let dimensions = selected.to_string();
        let weight = end - cursor;
        if slot as f64 >= until {
            db.execute("INSERT INTO ec2_metric_buckets(account,region,instance,period,slot,dimensions,weight,cpu_sum,cpu_min,cpu_max,bytes_in,bytes_out) VALUES(?1,?2,?3,?4,?5,?6,?7,?7*?8,?8,?8,?9,?10) ON CONFLICT(account,region,instance,period,slot,dimensions) DO UPDATE SET weight=weight+excluded.weight,cpu_sum=cpu_sum+excluded.cpu_sum,cpu_min=MIN(cpu_min,excluded.cpu_min),cpu_max=MAX(cpu_max,excluded.cpu_max),bytes_in=bytes_in+excluded.bytes_in,bytes_out=bytes_out+excluded.bytes_out",params![ctx.account,ctx.region,id,period,slot,dimensions,weight,cpu,bytes[0] as f64*weight/(now-start),bytes[1] as f64*weight/(now-start)])?;
        }
        cursor = end;
    }
    Ok(())
}

/// Publish completed observed windows with their durable acknowledgement. Basic
/// monitoring reports five-minute windows; detailed monitoring reports each minute.
pub fn publish(store: &Store) -> Result<(), Error> {
    collect(store, false)
}
fn collect(store: &Store, discovery: bool) -> Result<(), Error> {
    let now = clock();
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some(owner) = default_owner(&tx, discovery)? {
        tx.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.metricsOwner',?1) WHERE kind='instance' AND json_extract(attributes,'$.metricsOwner') IS NULL", [owner])?;
    }
    tx.execute(
        "DELETE FROM ec2_metric_pending WHERE slot<=?1",
        [now - 14.0 * 86400.0],
    )?;
    tx.execute(
        "DELETE FROM ec2_metric_buckets WHERE slot<=?1",
        [now - 14.0 * 86400.0],
    )?;
    let rows = {
        let mut stmt=tx.prepare("WITH due AS (SELECT b.account,b.region,b.instance,b.period,b.slot FROM ec2_metric_buckets b JOIN ec2_metric_samples s ON s.account=b.account AND s.region=b.region AND s.instance=b.instance JOIN ec2_resources i ON i.account=b.account AND i.region=b.region AND i.kind='instance' AND i.id=b.instance WHERE (json_extract(i.attributes,'$.metricsOwner')='remote' OR (?2 AND json_extract(i.attributes,'$.metricsOwner')='local')) AND b.slot+b.period<=?1 AND (json_extract(s.document,'$.at')>=b.slot+b.period OR json_extract(i.document,'$.instanceState.name')!='running' OR json_extract(s.document,'$.at')<?1-120) GROUP BY b.account,b.region,b.instance,b.period,b.slot ORDER BY b.slot LIMIT 128) SELECT b.account,b.region,b.instance,b.period,b.slot,b.dimensions,b.weight,b.cpu_sum,b.cpu_min,b.cpu_max,b.bytes_in,b.bytes_out FROM ec2_metric_buckets b JOIN due USING(account,region,instance,period,slot)")?;
        stmt.query_map(params![now, cfg!(feature = "cloudwatch")], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
                [
                    r.get::<_, f64>(6)?,
                    r.get::<_, f64>(7)?,
                    r.get::<_, f64>(8)?,
                    r.get::<_, f64>(9)?,
                    r.get::<_, f64>(10)?,
                    r.get::<_, f64>(11)?,
                ],
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    // A warmup boundary may split one instance window into several dimension
    // sets. Merge each series before publication to preserve byte totals and one
    // statistic set per instance and period, including old buckets.
    let mut windows = BTreeMap::<_, BTreeMap<String, [f64; 6]>>::new();
    for (account, region, id, period, slot, raw, values) in rows {
        let series = windows
            .entry((account, region, id, period, slot))
            .or_default();
        for dimensions in serde_json::from_str::<Vec<Value>>(&raw)? {
            series
                .entry(dimensions.to_string())
                .and_modify(|v| {
                    v[0] += values[0];
                    v[1] += values[1];
                    v[2] = v[2].min(values[2]);
                    v[3] = v[3].max(values[3]);
                    v[4] += values[4];
                    v[5] += values[5];
                })
                .or_insert(values);
        }
    }
    for ((account, region, id, period, slot), series) in windows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut data = Vec::new();
        for (raw, [weight, sum, min, max, bytes_in, bytes_out]) in series {
            let dimensions: Value = serde_json::from_str(&raw)?;
            // Weight CPU observations by measured duration, independently of vCPU
            // count. This preserves averages across partial windows and instances.
            data.push(json!({"MetricName":"CPUUtilization","Dimensions":dimensions,"Timestamp":slot,"Unit":"Percent","StorageResolution":60,"StatisticValues":{"SampleCount":weight/20.0,"Sum":sum/20.0,"Minimum":min,"Maximum":max}}));
            for (name, value) in [("NetworkIn", bytes_in), ("NetworkOut", bytes_out)] {
                let mut point = json!({"MetricName":name,"Dimensions":dimensions,"Timestamp":slot,"Unit":"Bytes","StorageResolution":60});
                if dimensions[0]["Name"] == "AutoScalingGroupName" {
                    // ASG network targets are per-minute throughput. Preserve the
                    // measured byte sum while averaging basic windows over five minutes.
                    let count = period as f64 / 60.0;
                    point["StatisticValues"] = json!({"SampleCount":count,"Sum":value,"Minimum":value/count,"Maximum":value/count});
                } else {
                    point["Value"] = json!(value);
                }
                data.push(point);
            }
        }
        let input = json!({"Namespace":"AWS/EC2","MetricData":data});
        let owner: String = tx.query_row("SELECT json_extract(attributes,'$.metricsOwner') FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0))?;
        if owner == "remote" {
            tx.execute("INSERT INTO ec2_metric_pending(id,account,region,instance,slot,document) VALUES(?1,?2,?3,?4,?5,?6)", params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,id,slot,input.to_string()])?;
        } else {
            #[cfg(feature = "cloudwatch")]
            crate::cloudwatch::put(&tx, &ctx, &input)?;
        }
        let path = format!("$.\"{period}\"");
        tx.execute("UPDATE ec2_metric_samples SET published=json_set(published,?4,MAX(COALESCE(json_extract(published,?4),0),?5)) WHERE account=?1 AND region=?2 AND instance=?3",params![ctx.account,ctx.region,id,path,slot+period])?;
        tx.execute("DELETE FROM ec2_metric_buckets WHERE account=?1 AND region=?2 AND instance=?3 AND period=?4 AND slot=?5",params![ctx.account,ctx.region,id,period,slot])?;
    }
    tx.commit()?;
    Ok(())
}

/// Stage observed windows before performing retryable network delivery.
#[cfg(feature = "discovery")]
pub async fn publish_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    collect(store, services.is_some())?;
    let Some(services) = services else {
        return Ok(0);
    };
    let now = chrono::Utc::now().timestamp();
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT id,account,region,document,attempts FROM ec2_metric_pending WHERE available<=?1 ORDER BY slot,id LIMIT 128")?;
        stmt.query_map([now], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, u32>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    for (id, account, region, raw, attempts) in rows {
        if !store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM ec2_metric_pending WHERE id=?1)",
            [&id],
            |r| r.get::<_, bool>(0),
        )? {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let metrics: Value = serde_json::from_str(&raw)?;
        match services
            .json(
                &ctx,
                "cloudwatch",
                "AwsEmulatedCloudWatch.PublishMetricBatch",
                &json!({"Id":id,"Metrics":metrics}),
            )
            .await
        {
            Ok(_) => {
                store
                    .lock()?
                    .execute("DELETE FROM ec2_metric_pending WHERE id=?1", [id])?;
                count += 1;
            }
            Err(error) => {
                store.lock()?.execute(
                    "UPDATE ec2_metric_pending SET attempts=?2,available=?3 WHERE id=?1",
                    params![
                        id,
                        attempts.saturating_add(1),
                        chrono::Utc::now().timestamp() + (1_i64 << attempts.min(6)).min(60)
                    ],
                )?;
                return Err(error);
            }
        }
    }
    Ok(count)
}

#[cfg(all(test, feature = "cloudwatch"))]
mod tests {
    use super::*;

    fn setup(detailed: bool) -> (Store, Context, Value, std::path::PathBuf) {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work/ec2-metrics-units")
            .join(uuid::Uuid::new_v4().to_string());
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let ctx = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let instance = json!({"instanceId":"i-test","imageId":"ami-test","instanceType":"t3.micro","instanceState":{"name":"running"},"monitoring":{"state":if detailed {"enabled"}else{"disabled"}},"tagSet":[{"key":"aws:autoscaling:groupName","value":"workers"}]});
        store.lock().unwrap().execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) VALUES(?1,?2,'instance','i-test',?3,?4)",params![ctx.account,ctx.region,instance.to_string(),json!({"seedToken":"private"}).to_string()]).unwrap();
        (store, ctx, instance, root)
    }
    fn sample(uptime: u64, busy: u64, idle: u64, input: u64, output: u64) -> Value {
        json!({"boot":"00000000-0000-0000-0000-000000000001","uptime":format!("{uptime}.00 999.00"),"cpu":format!("cpu {busy} 0 0 {idle} 0 0 0 0 {busy} 0"),"interfaces":["eth0"],"network":format!("Inter-| Receive | Transmit\n face |bytes packets errs drop fifo frame compressed multicast|bytes packets errs drop fifo colls carrier compressed\n eth0: {input} 10 0 0 0 0 0 0 {output} 10 0 0 0 0 0 0\n lo: 99999999 100 0 0 0 0 0 0 99999999 100 0 0 0 0 0 0\n")})
    }
    fn add(store: &Store, ctx: &Context, instance: &Value, input: &Value, at: f64) {
        let mut db = store.lock().unwrap();
        let tx = db.transaction().unwrap();
        ingest(&tx, ctx, instance, input, at, None).unwrap();
        tx.commit().unwrap();
    }
    fn points(store: &Store, ctx: &Context, anchor: i64, name: &str, dimensions: Value) -> Value {
        crate::cloudwatch::handle(store,ctx,"GetMetricStatistics",&json!({"Namespace":"AWS/EC2","MetricName":name,"Dimensions":dimensions,"StartTime":anchor,"EndTime":anchor+600,"Period":300,"Statistics":["Average","Sum","Minimum","Maximum","SampleCount"]})).unwrap()["Datapoints"].clone()
    }
    fn pending(store: &Store) -> i64 {
        store
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM ec2_metric_buckets", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn native_counters_cadences_dimensions_and_atomic_publication() {
        for detailed in [false, true] {
            let (store, ctx, instance, root) = setup(detailed);
            let anchor = (clock() as i64 / 300) * 300 - 900;
            add(
                &store,
                &ctx,
                &instance,
                &sample(10, 100, 900, 1000, 2000),
                (anchor + 10) as f64,
            );
            add(
                &store,
                &ctx,
                &instance,
                &sample(110, 600, 1400, 4000, 7000),
                (anchor + 110) as f64,
            );
            assert_eq!(pending(&store), if detailed { 2 } else { 1 });
            store.lock().unwrap().execute_batch("CREATE TRIGGER reject_ack BEFORE DELETE ON ec2_metric_buckets BEGIN SELECT RAISE(FAIL,'metric acknowledgement failed'); END;").unwrap();
            assert!(publish(&store).is_err());
            assert_eq!(
                store
                    .lock()
                    .unwrap()
                    .query_row("SELECT COUNT(*) FROM cloudwatch_samples", [], |r| r
                        .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            assert_eq!(
                store
                    .lock()
                    .unwrap()
                    .query_row("SELECT published FROM ec2_metric_samples", [], |r| r
                        .get::<_, String>(0))
                    .unwrap(),
                "{}"
            );
            store
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER reject_ack")
                .unwrap();
            publish(&store).unwrap();
            publish(&store).unwrap();
            assert_eq!(pending(&store), 0);
            for dims in dimensions(&instance).as_array().unwrap() {
                let cpu = points(&store, &ctx, anchor, "CPUUtilization", dims.clone());
                assert_eq!(cpu[0]["Average"], 50.0);
                assert_eq!(cpu[0]["Minimum"], 50.0);
                assert_eq!(cpu[0]["Maximum"], 50.0);
                assert_eq!(cpu[0]["SampleCount"], 5.0);
                assert_eq!(
                    points(&store, &ctx, anchor, "NetworkIn", dims.clone())[0]["Sum"],
                    3000.0
                );
                assert_eq!(
                    points(&store, &ctx, anchor, "NetworkOut", dims.clone())[0]["Sum"],
                    5000.0
                );
            }
            for name in ["ImageId", "InstanceType"] {
                let key = if name == "ImageId" {
                    "imageId"
                } else {
                    "instanceType"
                };
                let result = points(
                    &store,
                    &ctx,
                    anchor,
                    "CPUUtilization",
                    json!([{"Name":name,"Value":instance[key]}]),
                );
                assert_eq!(result.as_array().unwrap().is_empty(), !detailed);
            }
            let mut other = ctx.clone();
            other.region = "eu-west-1".into();
            assert_eq!(
                points(
                    &store,
                    &other,
                    anchor,
                    "NetworkIn",
                    json!([{"Name":"InstanceId","Value":"i-test"}])
                ),
                json!([])
            );
            // Retried and late reports cannot reopen acknowledged windows.
            add(
                &store,
                &ctx,
                &instance,
                &sample(110, 600, 1400, 4000, 7000),
                (anchor + 115) as f64,
            );
            add(
                &store,
                &ctx,
                &instance,
                &sample(120, 650, 1450, 5000, 8000),
                (anchor + 120) as f64,
            );
            assert_eq!(pending(&store), 0);
            drop(store);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[cfg(feature = "autoscaling")]
    #[test]
    fn group_warmup_splits_observations_without_losing_instance_metrics() {
        for detailed in [false, true] {
            let (store, ctx, instance, root) = setup(detailed);
            let anchor = (clock() as i64 / 300) * 300 - 900;
            let group = json!({"DefaultInstanceWarmup":1000,"Instances":[{"InstanceId":"i-test","LifecycleState":"InService"}]});
            let internal =
                json!({"memberTimes":{"i-test":anchor},"memberWarmups":{"i-test":anchor+30}});
            store.lock().unwrap().execute("INSERT INTO autoscaling_groups(account,region,name,document,internal) VALUES(?1,?2,'workers',?3,?4)", params![ctx.account,ctx.region,group.to_string(),internal.to_string()]).unwrap();
            add(
                &store,
                &ctx,
                &instance,
                &sample(10, 100, 900, 1000, 2000),
                (anchor + 10) as f64,
            );
            // Persisted policy warmup overrides the group's longer default and survives reopening.
            drop(store);
            let store = Store::open(&root.join("state.sqlite")).unwrap();
            add(
                &store,
                &ctx,
                &instance,
                &sample(50, 300, 1100, 3000, 6000),
                (anchor + 50) as f64,
            );
            assert_eq!(pending(&store), 2);
            let period = if detailed { 60 } else { 300 };
            for index in 1..128 {
                store.lock().unwrap().execute("INSERT INTO ec2_metric_buckets SELECT account,region,instance,period,?1,dimensions,weight,cpu_sum,cpu_min,cpu_max,bytes_in,bytes_out FROM ec2_metric_buckets WHERE slot=?2 LIMIT 1", params![anchor-index*period,anchor]).unwrap();
            }
            assert_eq!(pending(&store), 129);
            publish(&store).unwrap();
            assert_eq!(pending(&store), 0); // All parts of each of the 128 windows publish together.
            publish(&store).unwrap();
            let own = json!([{"Name":"InstanceId","Value":"i-test"}]);
            let shared = json!([{"Name":"AutoScalingGroupName","Value":"workers"}]);
            assert_eq!(
                points(&store, &ctx, anchor, "NetworkIn", own.clone())[0]["Sum"],
                2000.0
            );
            assert_eq!(
                points(&store, &ctx, anchor, "NetworkIn", shared.clone())[0]["Sum"],
                1000.0
            );
            assert_eq!(
                points(&store, &ctx, anchor, "NetworkOut", shared.clone())[0]["Sum"],
                2000.0
            );
            assert_eq!(
                points(&store, &ctx, anchor, "NetworkIn", own.clone())[0]["SampleCount"],
                1.0
            );
            assert_eq!(
                points(&store, &ctx, anchor, "NetworkIn", own.clone())[0]["Average"],
                2000.0
            );
            let cpu = points(&store, &ctx, anchor, "CPUUtilization", own);
            let network = points(&store, &ctx, anchor, "NetworkIn", shared.clone());
            assert_eq!(network[0]["SampleCount"], if detailed { 1.0 } else { 5.0 });
            assert_eq!(network[0]["Average"], if detailed { 1000.0 } else { 200.0 });
            let group_cpu = points(&store, &ctx, anchor, "CPUUtilization", shared);
            assert_eq!(cpu[0]["SampleCount"], 2.0);
            assert_eq!(group_cpu[0]["SampleCount"], 1.0);
            assert_eq!(cpu[0]["Average"], group_cpu[0]["Average"]);
            assert_eq!(group_cpu[0]["Average"], 50.0);
            let db = store.lock().unwrap();
            assert_eq!(
                group_warmup(&db, &ctx, "i-test", &dimensions(&instance)).unwrap(),
                (anchor + 30) as f64
            );
            let mut other = ctx.clone();
            other.region = "eu-west-1".into();
            assert_eq!(
                group_warmup(&db, &other, "i-test", &dimensions(&instance)).unwrap(),
                0.0
            );
            other = ctx.clone();
            other.account = "111122223333".into();
            assert_eq!(
                group_warmup(&db, &other, "i-test", &dimensions(&instance)).unwrap(),
                0.0
            );
            db.execute(
                "UPDATE autoscaling_groups SET internal=json_remove(internal,'$.memberWarmups')",
                [],
            )
            .unwrap();
            assert_eq!(
                group_warmup(&db, &ctx, "i-test", &dimensions(&instance)).unwrap(),
                (anchor + 1000) as f64
            );
            db.execute("UPDATE autoscaling_groups SET document=json_remove(document,'$.DefaultInstanceWarmup')", []).unwrap();
            assert_eq!(
                group_warmup(&db, &ctx, "i-test", &dimensions(&instance)).unwrap(),
                0.0
            );
            db.execute("UPDATE autoscaling_groups SET document=json_set(document,'$.Instances[0].LifecycleState','Terminating')", []).unwrap();
            assert_eq!(
                group_warmup(&db, &ctx, "i-test", &dimensions(&instance)).unwrap(),
                f64::INFINITY
            );
            drop(db);
            drop(store);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn remote_warmup_outage_and_owner_changes_preserve_instance_totals() {
        let (store, ctx, instance, root) = setup(true);
        let anchor = (clock() as i64 / 300) * 300 - 900;
        for (at, bytes, owner, warmup) in [
            (10, 1000, "first", (anchor + 30) as f64),
            (50, 3000, "first", (anchor + 30) as f64),
            (70, 5000, "first", f64::INFINITY),
            (90, 7000, "first", 0.0),
            (110, 9000, "second", 0.0),
            (130, 11000, "second", 0.0),
        ] {
            let mut db = store.lock().unwrap();
            let tx = db.transaction().unwrap();
            ingest(
                &tx,
                &ctx,
                &instance,
                &sample(at, at * 5, at * 5, bytes, bytes * 2),
                (anchor + at as i64) as f64,
                Some((owner, warmup)),
            )
            .unwrap();
            tx.commit().unwrap();
        }
        publish(&store).unwrap();
        let own = json!([{"Name":"InstanceId","Value":"i-test"}]);
        let group = json!([{"Name":"AutoScalingGroupName","Value":"workers"}]);
        assert_eq!(
            points(&store, &ctx, anchor, "NetworkIn", own.clone())[0]["Sum"],
            10000.0
        );
        assert_eq!(
            points(&store, &ctx, anchor, "NetworkIn", group.clone())[0]["Sum"],
            3000.0
        );
        assert_eq!(
            points(&store, &ctx, anchor, "CPUUtilization", own)[0]["SampleCount"],
            6.0
        );
        assert_eq!(
            points(&store, &ctx, anchor, "CPUUtilization", group)[0]["SampleCount"],
            2.0
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reboot_counter_reset_outage_and_monitoring_changes_establish_baselines() {
        let (store, ctx, mut instance, root) = setup(true);
        let anchor = (clock() as i64 / 300) * 300 - 900;
        add(
            &store,
            &ctx,
            &instance,
            &sample(10, 100, 900, 1000, 2000),
            (anchor + 10) as f64,
        );
        // Out-of-order samples neither replace a baseline nor create measurements.
        add(
            &store,
            &ctx,
            &instance,
            &sample(9, 90, 800, 900, 1800),
            (anchor + 15) as f64,
        );
        let previous = store
            .lock()
            .unwrap()
            .query_row("SELECT document FROM ec2_metric_samples", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&previous).unwrap()["uptime"],
            10.0
        );
        add(
            &store,
            &ctx,
            &instance,
            &sample(20, 1, 2, 10, 20),
            (anchor + 20) as f64,
        ); // reset
        assert_eq!(pending(&store), 0);
        let mut boot = sample(1, 2, 3, 20, 30);
        boot["boot"] = json!("00000000-0000-0000-0000-000000000002");
        add(&store, &ctx, &instance, &boot, (anchor + 30) as f64);
        assert_eq!(pending(&store), 0);
        boot = sample(21, 102, 103, 1020, 2030);
        boot["boot"] = json!("00000000-0000-0000-0000-000000000002");
        add(&store, &ctx, &instance, &boot, (anchor + 50) as f64);
        assert_eq!(pending(&store), 1);
        let mut gap = sample(400, 10000, 10000, 10000000, 10000000);
        gap["boot"] = boot["boot"].clone();
        add(&store, &ctx, &instance, &gap, (anchor + 400) as f64);
        assert_eq!(pending(&store), 1); // no invented measurements during the outage
        instance["monitoring"]["state"] = json!("disabled");
        gap["uptime"] = json!("420 0");
        gap["cpu"] = json!("cpu 10100 0 0 10100 0 0 0 0");
        add(&store, &ctx, &instance, &gap, (anchor + 420) as f64);
        assert_eq!(pending(&store), 1);
        publish(&store).unwrap();
        let dims = json!([{"Name":"InstanceId","Value":"i-test"}]);
        assert_eq!(
            points(&store, &ctx, anchor, "NetworkIn", dims.clone())[0]["Sum"],
            1000.0
        );
        assert_eq!(
            points(&store, &ctx, anchor, "NetworkOut", dims)[0]["Sum"],
            2000.0
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ingestion_failure_rolls_back_and_stop_flushes_only_observed_windows() {
        let (store, ctx, instance, root) = setup(true);
        let anchor = (clock() as i64 / 60) * 60 - 60;
        add(
            &store,
            &ctx,
            &instance,
            &sample(10, 100, 900, 1000, 2000),
            (anchor + 10) as f64,
        );
        {
            let mut db = store.lock().unwrap();
            db.execute_batch("CREATE TRIGGER reject_bucket BEFORE INSERT ON ec2_metric_buckets BEGIN SELECT RAISE(FAIL,'ingestion failed'); END;").unwrap();
            let tx = db.transaction().unwrap();
            assert!(
                ingest(
                    &tx,
                    &ctx,
                    &instance,
                    &sample(30, 200, 1000, 3000, 5000),
                    (anchor + 30) as f64,
                    None,
                )
                .is_err()
            );
            tx.rollback().unwrap();
            let raw: String = db
                .query_row("SELECT document FROM ec2_metric_samples", [], |r| r.get(0))
                .unwrap();
            assert_eq!(serde_json::from_str::<Value>(&raw).unwrap()["uptime"], 10.0);
            db.execute_batch("DROP TRIGGER reject_bucket").unwrap();
        }
        assert_eq!(pending(&store), 0);
        add(
            &store,
            &ctx,
            &instance,
            &sample(30, 200, 1000, 3000, 5000),
            (anchor + 30) as f64,
        );
        publish(&store).unwrap();
        assert_eq!(pending(&store), 1); // A running guest may still report the end of this window.
        store.lock().unwrap().execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','stopped')", []).unwrap();
        publish(&store).unwrap();
        publish(&store).unwrap();
        assert_eq!(pending(&store), 0);
        let dims = json!([{"Name":"InstanceId","Value":"i-test"}]);
        assert_eq!(
            points(&store, &ctx, anchor, "NetworkIn", dims)[0]["Sum"],
            2000.0
        );
        // A persisted bucket beyond CloudWatch's ingestion horizon must not block later work.
        store
            .lock()
            .unwrap()
            .execute("UPDATE ec2_metric_samples SET published='{}'", [])
            .unwrap();
        let expired = anchor - 15 * 86400;
        let mut old = sample(1, 1, 1, 0, 0);
        old["boot"] = json!("00000000-0000-0000-0000-000000000003");
        add(&store, &ctx, &instance, &old, expired as f64);
        old["uptime"] = json!("21 0");
        old["cpu"] = json!("cpu 101 0 0 101 0 0 0 0");
        add(&store, &ctx, &instance, &old, (expired + 20) as f64);
        assert_eq!(pending(&store), 1);
        publish(&store).unwrap();
        assert_eq!(pending(&store), 0);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn private_transport_validates_before_mutation_and_excludes_imds_paths() {
        let (store, _, _, root) = setup(true);
        let uri: Uri = "/__aws_mock/ec2/i-test/private/metrics".parse().unwrap();
        let valid = sample(10, 100, 900, 1000, 2000);
        assert_eq!(
            request(
                &store,
                &Method::POST,
                &uri,
                &serde_json::to_vec(&valid).unwrap()
            )
            .unwrap()
            .status(),
            StatusCode::NO_CONTENT
        );
        let previous = store
            .lock()
            .unwrap()
            .query_row("SELECT document FROM ec2_metric_samples", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap();
        let mut bad = vec![Value::Null];
        for (key, value) in [
            ("boot", json!("bad")),
            ("uptime", json!("NaN")),
            ("cpu", json!("cpu 1 2")),
            ("cpu", json!(format!("cpu {} 1 0 0 0 0 0 0", u64::MAX))),
            ("interfaces", json!([])),
            ("interfaces", json!(["lo"])),
            ("interfaces", json!(["eth0", "eth0"])),
            ("network", json!("eth0: 1 2")),
        ] {
            let mut sample = valid.clone();
            sample[key] = value;
            bad.push(sample);
        }
        for input in bad {
            assert_eq!(
                request(
                    &store,
                    &Method::POST,
                    &uri,
                    &serde_json::to_vec(&input).unwrap()
                )
                .unwrap()
                .status(),
                StatusCode::BAD_REQUEST
            );
            assert_eq!(
                store
                    .lock()
                    .unwrap()
                    .query_row("SELECT document FROM ec2_metric_samples", [], |r| r
                        .get::<_, String>(0))
                    .unwrap(),
                previous
            );
        }
        assert_eq!(
            request(
                &store,
                &Method::POST,
                &"/__aws_mock/ec2/i-test/wrong/metrics".parse().unwrap(),
                b"{}"
            )
            .unwrap()
            .status(),
            StatusCode::NOT_FOUND
        );
        assert!(
            request(
                &store,
                &Method::POST,
                &"/__aws_mock/ec2/i-test/private/imds/../metrics"
                    .parse()
                    .unwrap(),
                b"{}"
            )
            .is_none()
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
