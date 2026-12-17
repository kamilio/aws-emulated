//! Persistent CloudWatch metric ingestion and time-series queries.
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
pub mod alarms;
pub mod cbor;
pub(crate) mod contributors;
mod dashboards;
mod widget;
mod query_definitions;
mod insights;
mod logs;
mod math;
mod anomaly;
mod service_metrics;
mod resource_metrics;
mod enrichment;
#[doc(hidden)]
pub use logs::publish as publish_log_sample;
#[doc(hidden)]
pub use service_metrics::publish as publish_metric_batch;
mod protocol;
mod streams;
pub use protocol::{is_query_get, query, query_get, query_timestamps};
pub use streams::deliver as deliver_streams;
#[cfg(feature = "discovery")]
pub use streams::deliver_discovered as deliver_streams_discovered;
pub(crate) use streams::enqueue as enqueue_streams;

const STATISTICS: [&str; 5] = ["Average", "Sum", "Minimum", "Maximum", "SampleCount"];
const UNITS: [&str; 27] = [
    "Seconds",
    "Microseconds",
    "Milliseconds",
    "Bytes",
    "Kilobytes",
    "Megabytes",
    "Gigabytes",
    "Terabytes",
    "Bits",
    "Kilobits",
    "Megabits",
    "Gigabits",
    "Terabits",
    "Percent",
    "Count",
    "Bytes/Second",
    "Kilobytes/Second",
    "Megabytes/Second",
    "Gigabytes/Second",
    "Terabytes/Second",
    "Bits/Second",
    "Kilobits/Second",
    "Megabits/Second",
    "Gigabits/Second",
    "Terabits/Second",
    "Count/Second",
    "None",
];

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterValue", message)
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn text(value: &Value, key: &str, maximum: usize) -> Result<String, Error> {
    let value = required(value, key)?;
    if value.chars().count() > maximum || value.chars().any(char::is_control) {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(value.to_owned())
}
fn number(value: &Value, field: &str) -> Result<f64, Error> {
    value
        .as_f64()
        .filter(|v| v.is_finite() && v.abs() <= 2_f64.powi(360))
        .ok_or_else(|| {
            invalid(format!(
                "{field} must be a finite number between -2^360 and 2^360"
            ))
        })
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn dimensions(input: &Value) -> Result<Value, Error> {
    let Some(value) = input.get("Dimensions") else {
        return Ok(json!([]));
    };
    let values = value
        .as_array()
        .filter(|v| v.len() <= 30)
        .ok_or_else(|| invalid("Dimensions must contain at most 30 entries"))?;
    let mut dimensions = BTreeMap::new();
    for value in values {
        let name = text(value, "Name", 255)?;
        let content = text(value, "Value", 1024)?;
        if !name.is_ascii()
            || !content.is_ascii()
            || name.trim().is_empty()
            || content.trim().is_empty()
        {
            return Err(invalid(
                "Dimension names and values must be ASCII and contain a non-whitespace character",
            ));
        }
        if name.starts_with(':') || dimensions.insert(name, content).is_some() {
            return Err(invalid(
                "Dimension names must be unique and cannot start with ':'",
            ));
        }
    }
    Ok(json!(
        dimensions
            .into_iter()
            .map(|(name, value)| json!({"Name":name,"Value":value}))
            .collect::<Vec<_>>()
    ))
}
fn unit(input: &Value) -> Result<Option<&str>, Error> {
    input
        .get("Unit")
        .map(|v| {
            v.as_str()
                .filter(|v| UNITS.contains(v))
                .ok_or_else(|| invalid("Invalid Unit"))
        })
        .transpose()
}

/// Bind new alarm and metric stream destinations through discovery when not compiled in.
#[cfg(feature = "discovery")]
pub fn handle_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if !matches!(
        action,
        "PutMetricAlarm" | "PutCompositeAlarm" | "PutLogAlarm" | "PutMetricStream"
    ) {
        return handle(store, ctx, action, input);
    }
    if !input.is_object() {
        return Err(invalid("Input must be an object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action != "PutMetricStream" {
        alarms::mute::reconcile(&tx, ctx)?;
    }
    let value = match action {
        "PutLogAlarm" => alarms::log::put(&tx, ctx, input, services.is_some()),
        "PutMetricAlarm" => alarms::put_bound(&tx, ctx, input, services.is_some()),
        "PutCompositeAlarm" => alarms::composite::put(&tx, ctx, input, services.is_some()),
        _ => streams::put_bound(&tx, ctx, input, services.is_some()),
    }?;
    tx.commit()?;
    Ok(value)
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if action == "GetMetricWidgetImage" { return widget::handle(store,ctx,input); }
    if !input.is_object() {
        return Err(invalid("Input must be an object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = dispatch(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}

pub(crate) fn dispatch(tx: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    match action {
        "PutInsightRule"
        | "DescribeInsightRules"
        | "EnableInsightRules"
        | "DisableInsightRules"
        | "DeleteInsightRules"
        | "ListManagedInsightRules"
        | "PutManagedInsightRules"
        | "GetInsightRuleReport" => contributors::handle(tx, ctx, action, input),
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["ResourceARN"]
                .as_str()
                .is_some_and(|v| v.contains(":insight-rule/")) =>
        {
            contributors::handle(tx, ctx, action, input)
        }
        "PutAlarmMuteRule" | "GetAlarmMuteRule" | "ListAlarmMuteRules" | "DeleteAlarmMuteRule" => {
            alarms::mute::handle(tx, ctx, action, input)
        }
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["ResourceARN"]
                .as_str()
                .is_some_and(|v| v.contains(":alarm-mute-rule:")) =>
        {
            alarms::mute::handle(tx, ctx, action, input)
        }
        "PutMetricDataQueryDefinition" | "GetMetricDataQueryDefinition" | "ListMetricDataQueryDefinitions" | "DeleteMetricDataQueryDefinition" => query_definitions::handle(tx,ctx,action,input),
        "TagResource" | "UntagResource" | "ListTagsForResource" if input["ResourceARN"].as_str().is_some_and(|v|v.contains(":metric-query-definition/")) => query_definitions::handle(tx,ctx,action,input),
        "CreateResourceMetricsConfiguration" | "GetResourceMetricsConfiguration" | "UpdateResourceMetricsConfiguration" | "DeleteResourceMetricsConfiguration" => resource_metrics::handle(tx,ctx,action,input),
        "GetOTelEnrichment" | "StartOTelEnrichment" | "UpdateOTelEnrichment" | "StopOTelEnrichment" => {
            enrichment::handle(tx, ctx, action, input)
        }
        "PutMetricData" => put(tx, ctx, input),
        "ListMetrics" => list(tx, ctx, input),
        "GetMetricStatistics" => statistics(tx, ctx, input),
        "GetMetricData" => data(tx, ctx, input),
        "PutAnomalyDetector" | "DescribeAnomalyDetectors" | "DeleteAnomalyDetector" => anomaly::handle(tx,ctx,action,input),
        "PutMetricAlarm"
        | "PutLogAlarm"
        | "DescribeAlarmContributors"
        | "PutCompositeAlarm"
        | "DescribeAlarms"
        | "DescribeAlarmsForMetric"
        | "DeleteAlarms"
        | "EnableAlarmActions"
        | "DisableAlarmActions"
        | "SetAlarmState"
        | "DescribeAlarmHistory" => alarms::handle(tx, ctx, action, input),
        "PutMetricStream" | "GetMetricStream" | "ListMetricStreams" | "DeleteMetricStream"
        | "StartMetricStreams" | "StopMetricStreams" => streams::handle(tx, ctx, action, input),
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["ResourceARN"]
                .as_str()
                .and_then(|arn| arn.splitn(6, ':').nth(5))
                .is_some_and(|resource| resource.starts_with("metric-stream/")) =>
        {
            streams::handle(tx, ctx, action, input)
        }
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["ResourceARN"]
                .as_str()
                .is_some_and(|v| v.contains(":alarm:")) =>
        {
            alarms::handle(tx, ctx, action, input)
        }
        "PutDashboard"
        | "GetDashboard"
        | "DeleteDashboards"
        | "ListDashboards"
        | "TagResource"
        | "UntagResource"
        | "ListTagsForResource" => dashboards::handle(tx, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}

pub(crate) fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let namespace = text(input, "Namespace", 255)?;
    if !namespace.is_ascii() {
        return Err(invalid("Namespace must contain only ASCII characters"));
    }
    if input.get("EntityMetricData").is_some() {
        return Err(Error::unsupported("CloudWatch entity metrics"));
    }
    let datums = input["MetricData"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 1000)
        .ok_or_else(|| invalid("MetricData must contain 1 to 1000 entries"))?;
    let clock = now();
    let mut touched = std::collections::BTreeSet::new();
    for datum in datums {
        let name = text(datum, "MetricName", 255)?;
        let dimensions = dimensions(datum)?.to_string();
        let timestamp = datum
            .get("Timestamp")
            .map(|v| number(v, "Timestamp"))
            .transpose()?
            .unwrap_or(clock);
        if timestamp < clock - 14.0 * 86400.0 || timestamp > clock + 7200.0 {
            return Err(invalid(
                "Timestamp must be within the last two weeks or next two hours",
            ));
        }
        let resolution = match datum.get("StorageResolution") {
            None => 60,
            Some(v) => v
                .as_i64()
                .filter(|v| matches!(v, 1 | 60))
                .ok_or_else(|| invalid("StorageResolution must be 1 or 60"))?,
        };
        let unit = unit(datum)?.unwrap_or("None");
        if ["Value", "Values", "StatisticValues"]
            .iter()
            .filter(|key| datum.get(**key).is_some())
            .count()
            != 1
        {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Specify exactly one of Value, Values or StatisticValues",
            ));
        }
        let mut samples = Vec::new();
        if let Some(values) = datum.get("Values") {
            let values = values
                .as_array()
                .filter(|v| !v.is_empty() && v.len() <= 150)
                .ok_or_else(|| invalid("Values must contain 1 to 150 numbers"))?;
            let counts = datum
                .get("Counts")
                .map(|v| {
                    v.as_array()
                        .filter(|v| v.len() == values.len())
                        .ok_or_else(|| invalid("Counts and Values must have the same length"))
                })
                .transpose()?;
            for (index, value) in values.iter().enumerate() {
                let value = number(value, "Values")?;
                let count = counts
                    .map(|v| number(&v[index], "Counts"))
                    .transpose()?
                    .unwrap_or(1.0);
                if count < 0.0 || !(value * count).is_finite() {
                    return Err(invalid(
                        "Counts must be nonnegative with a finite weighted sum",
                    ));
                }
                if count > 0.0 {
                    samples.push((count, value * count, value, value));
                }
            }
        } else {
            if datum.get("Counts").is_some() {
                return Err(Error::new(
                    "InvalidParameterCombination",
                    "Counts requires Values",
                ));
            }
            if let Some(stats) = datum.get("StatisticValues") {
                let count = number(&stats["SampleCount"], "SampleCount")?;
                let sum = number(&stats["Sum"], "Sum")?;
                let min = number(&stats["Minimum"], "Minimum")?;
                let max = number(&stats["Maximum"], "Maximum")?;
                if count <= 0.0 || min > max {
                    return Err(invalid(
                        "StatisticValues requires a positive SampleCount and Minimum <= Maximum",
                    ));
                }
                samples.push((count, sum, min, max));
            } else {
                let value = number(&datum["Value"], "Value")?;
                samples.push((1.0, value, value, value));
            }
        }
        let metric:i64=db.query_row("INSERT INTO cloudwatch_metrics(account,region,namespace,name,dimensions,updated) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,namespace,name,dimensions) DO UPDATE SET updated=excluded.updated RETURNING id",params![ctx.account,ctx.region,namespace,name,dimensions,clock],|r|r.get(0))?;
        if !samples.is_empty() {
            touched.insert((
                (timestamp / 60.0).floor() as i64 * 60,
                metric,
                unit.to_owned(),
            ));
        }
        contributors::managed::observe(db,ctx,&namespace,datum,timestamp,&samples)?;
        for (count, sum, min, max) in samples {
            db.execute("INSERT INTO cloudwatch_samples(metric,timestamp,unit,resolution,sample_count,sum,minimum,maximum) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",params![metric,timestamp,unit,resolution,count,sum,min,max])?;
        }
    }
    enqueue_streams(db, ctx, &touched)?;
    Ok(json!({}))
}

fn scope(ctx: &Context, action: &str, input: &Value) -> String {
    let mut input = input.clone();
    input.as_object_mut().expect("input").remove("NextToken");
    format!(
        "{:x}",
        Sha256::digest(
            json!([ctx.account, ctx.region, action, input])
                .to_string()
                .as_bytes()
        )
    )
}
fn decoded_cursor(input: &Value, scope: &str) -> Result<Option<Value>, Error> {
    let Some(token) = input.get("NextToken") else {
        return Ok(None);
    };
    let invalid = || {
        Error::new(
            "InvalidNextToken",
            "Invalid pagination token for this request",
        )
    };
    let bytes = URL_SAFE_NO_PAD
        .decode(
            token
                .as_str()
                .filter(|v| v.len() <= 4096)
                .ok_or_else(invalid)?,
        )
        .map_err(|_| invalid())?;
    let token: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    if token["scope"] != scope {
        return Err(invalid());
    }
    let offset = token["offset"]
        .as_u64()
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(invalid)?;
    let watermark = token["watermark"]
        .as_i64()
        .filter(|v| *v >= 0)
        .ok_or_else(invalid)?;
    let _ = (offset, watermark);
    Ok(Some(token))
}
fn cursor(input: &Value, scope: &str) -> Result<Option<(usize, i64)>, Error> {
    Ok(decoded_cursor(input, scope)?.map(|v| {
        (
            v["offset"].as_u64().unwrap() as usize,
            v["watermark"].as_i64().unwrap(),
        )
    }))
}
fn token(scope: &str, offset: usize, watermark: i64) -> Value {
    json!(
        URL_SAFE_NO_PAD
            .encode(json!({"scope":scope,"offset":offset,"watermark":watermark}).to_string())
    )
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input["IncludeLinkedAccounts"] == true || input.get("OwningAccount").is_some() {
        return Err(Error::unsupported("CloudWatch linked accounts"));
    }
    let recent = match input.get("RecentlyActive") {
        None => 14.0 * 86400.0,
        Some(v) if v == "PT3H" => 10800.0,
        _ => return Err(invalid("RecentlyActive must be PT3H")),
    };
    let namespace = input
        .get("Namespace")
        .map(|_| text(input, "Namespace", 255))
        .transpose()?;
    let name = input
        .get("MetricName")
        .map(|_| text(input, "MetricName", 255))
        .transpose()?;
    let mut filters = Vec::new();
    if let Some(values) = input.get("Dimensions") {
        for value in values
            .as_array()
            .filter(|v| v.len() <= 10)
            .ok_or_else(|| invalid("At most 10 dimension filters are allowed"))?
        {
            filters.push((
                text(value, "Name", 255)?,
                value
                    .get("Value")
                    .map(|_| text(value, "Value", 1024))
                    .transpose()?,
            ));
        }
    }
    let scope = scope(ctx, "ListMetrics", input);
    let (offset, watermark) = cursor(input, &scope)?.unwrap_or((
        0,
        db.query_row(
            "SELECT COALESCE(MAX(id),0) FROM cloudwatch_metrics",
            [],
            |r| r.get(0),
        )?,
    ));
    let mut statement=db.prepare("SELECT namespace,name,dimensions FROM cloudwatch_metrics WHERE account=?1 AND region=?2 AND id<=?3 AND updated>=?4 AND (?5 IS NULL OR namespace=?5) AND (?6 IS NULL OR name=?6) ORDER BY id")?;
    let rows = statement.query_map(
        params![
            ctx.account,
            ctx.region,
            watermark,
            now() - recent,
            namespace,
            name
        ],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        },
    )?;
    let mut metrics = Vec::new();
    for row in rows {
        let (namespace, name, dims) = row?;
        let dims: Value = serde_json::from_str(&dims)?;
        if filters.iter().all(|(name, value)| {
            dims.as_array().expect("dimensions").iter().any(|d| {
                d["Name"] == *name && value.as_ref().is_none_or(|value| d["Value"] == *value)
            })
        }) {
            metrics.push(json!({"Namespace":namespace,"MetricName":name,"Dimensions":dims}));
        }
    }
    let more = metrics.len().saturating_sub(offset) > 500;
    let mut result =
        json!({"Metrics":metrics.into_iter().skip(offset).take(500).collect::<Vec<_>>()});
    if more {
        result["NextToken"] = token(&scope, offset + 500, watermark);
    }
    Ok(result)
}

fn window(input: &Value) -> Result<(f64, f64), Error> {
    let start = number(&input["StartTime"], "StartTime")?;
    let end = number(&input["EndTime"], "EndTime")?;
    if start >= end || start < 0.0 {
        return Err(invalid("StartTime must be nonnegative and before EndTime"));
    }
    Ok((start, end))
}
fn period(input: &Value) -> Result<i64, Error> {
    input["Period"]
        .as_i64()
        .filter(|p| *p > 0 && (*p % 60 == 0 || matches!(*p, 1 | 5 | 10 | 20 | 30)))
        .ok_or_else(|| invalid("Period must be 1, 5, 10, 20, 30, or a positive multiple of 60"))
}
fn aggregate(
    db: &Connection,
    ctx: &Context,
    metric: &Value,
    start: f64,
    end: f64,
    period: i64,
    watermark: i64,
    origin: Option<i64>,
) -> Result<Vec<Value>, Error> {
    let namespace = text(metric, "Namespace", 255)?;
    let name = text(metric, "MetricName", 255)?;
    let dims = dimensions(metric)?.to_string();
    let unit = unit(metric)?;
    let id:Option<i64>=db.query_row("SELECT id FROM cloudwatch_metrics WHERE account=?1 AND region=?2 AND namespace=?3 AND name=?4 AND dimensions=?5",params![ctx.account,ctx.region,namespace,name,dims],|r|r.get(0)).optional()?;
    let Some(id) = id else {
        return Ok(vec![]);
    };
    let age = now() - start;
    let minimum_period = if age > 63.0 * 86400.0 {
        3600
    } else if age > 15.0 * 86400.0 {
        300
    } else if age > 10800.0 {
        60
    } else {
        1
    };
    if period % minimum_period != 0 {
        return Ok(vec![]);
    }
    let rounding = minimum_period.max(period.min(60)) as f64;
    let start = if origin.is_some() {
        start
    } else {
        (start / rounding).floor() * rounding
    };
    let mut statement=db.prepare("SELECT CAST((timestamp-?7)/?1 AS INTEGER)*?1+?7,unit,SUM(sample_count),SUM(sum),MIN(minimum),MAX(maximum) FROM cloudwatch_samples WHERE metric=?2 AND timestamp>=?3 AND timestamp<?4 AND id<=?5 AND (?6 IS NULL OR unit=?6) AND (resolution=1 OR ?1>=60) GROUP BY 1,2 ORDER BY 1,2")?;
    let rows=statement.query_map(params![period,id,start,end,watermark,unit,origin.unwrap_or(0)],|r|{
        let count:f64=r.get(2)?;let sum:f64=r.get(3)?;
        Ok(json!({"Timestamp":r.get::<_,i64>(0)?,"Unit":r.get::<_,String>(1)?,"SampleCount":count,"Sum":sum,"Minimum":r.get::<_,f64>(4)?,"Maximum":r.get::<_,f64>(5)?,"Average":sum/count}))
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}
fn statistics(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("ExtendedStatistics").is_some() {
        return Err(Error::unsupported("CloudWatch extended statistics"));
    }
    let stats = input["Statistics"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 5)
        .ok_or_else(|| invalid("Statistics must contain 1 to 5 standard statistics"))?;
    for stat in stats {
        if !stat.as_str().is_some_and(|v| STATISTICS.contains(&v)) {
            return Err(invalid("Invalid statistic"));
        }
    }
    let (start, end) = window(input)?;
    let period = period(input)?;
    if ((end - start) / (period as f64)).ceil() > 1440.0 {
        return Err(invalid(
            "The request exceeds 1440 datapoints; increase Period",
        ));
    }
    let mut points = aggregate(db, ctx, input, start, end, period, i64::MAX, None)?;
    for point in &mut points {
        point.as_object_mut().expect("point").retain(|k, _| {
            matches!(k.as_str(), "Timestamp" | "Unit") || stats.iter().any(|v| v == k)
        });
    }
    Ok(json!({"Label":required(input,"MetricName")?,"Datapoints":points}))
}
pub(crate) fn data(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (start, end) = window(input)?;
    let limit = match input.get("MaxDatapoints") {
        None => 100800,
        Some(v) => v
            .as_u64()
            .filter(|v| *v > 0 && *v <= 100800)
            .ok_or_else(|| invalid("MaxDatapoints must be between 1 and 100800"))?
            as usize,
    };
    let ascending = match input.get("ScanBy") {
        None => false,
        Some(v) if v == "TimestampDescending" => false,
        Some(v) if v == "TimestampAscending" => true,
        _ => return Err(invalid("Invalid ScanBy")),
    };
    if input.get("LabelOptions").is_some() {
        return Err(Error::unsupported("CloudWatch label options"));
    }
    let scope = scope(ctx, "GetMetricData", input);
    contributors::expire(db)?;
    let (offset, watermark, insight_watermark) = if let Some(saved) = decoded_cursor(input, &scope)?
    {
        let insight = match saved.get("insightWatermark") {
            None => 0,
            Some(value) => value.as_i64().filter(|v| *v >= 0).ok_or_else(|| {
                Error::new("InvalidNextToken", "Invalid Contributor Insights watermark")
            })?,
        };
        (
            saved["offset"].as_u64().unwrap() as usize,
            saved["watermark"].as_i64().unwrap(),
            insight,
        )
    } else {
        (
            0,
            db.query_row(
                "SELECT COALESCE(MAX(id),0) FROM cloudwatch_samples",
                [],
                |r| r.get(0),
            )?,
            db.query_row(
                "SELECT COALESCE(MAX(id),0) FROM cloudwatch_contributor_events",
                [],
                |r| r.get(0),
            )?,
        )
    };
    let plan = math::Plan::new(&input["MetricDataQueries"], ctx, false)?;
    let evaluated = plan.evaluate(db, ctx, start, end, watermark, None, insight_watermark)?;
    let mut seen = 0;
    let mut results = Vec::new();
    for (id, label, evaluated) in plan.results(evaluated) {
        if evaluated.ambiguous_units && evaluated.points.is_empty() {
            return Err(invalid(
                "Metric math inputs contain multiple units; specify Unit",
            ));
        }
        let mut points = evaluated.points;
        if !ascending {
            points.reverse();
        }
        let from = offset.saturating_sub(seen).min(points.len());
        let until = offset
            .saturating_add(limit)
            .saturating_sub(seen)
            .min(points.len());
        seen += points.len();
        let selected = &points[from..until];
        results.push(json!({"Id":id,"Label":label,"Timestamps":selected.iter().map(|p|p["Timestamp"].clone()).collect::<Vec<_>>(),"Values":selected.iter().map(|p|p["Value"].clone()).collect::<Vec<_>>(),"StatusCode":if until<points.len(){"PartialData"}else{"Complete"}}));
    }
    let mut result = json!({"MetricDataResults":results,"Messages":[]});
    if seen.saturating_sub(offset) > limit {
        result["NextToken"] = json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":offset+limit,"watermark":watermark,"insightWatermark":insight_watermark}).to_string()));
    }
    Ok(result)
}
