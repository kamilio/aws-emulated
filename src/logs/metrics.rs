#[cfg(feature = "discovery")]
mod discovered;
mod selection;
use super::*;
#[cfg(feature = "discovery")]
pub use discovered::publish as publish_discovered;

fn numeric(value: &str) -> Option<f64> {
    value
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && v.abs() <= 2_f64.powi(360))
}
fn transformation(input: &Value, pattern: &filter::Pattern) -> Result<Value, Error> {
    let values = input["metricTransformations"]
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("Supply exactly one metric transformation"))?;
    let value = &values[0];
    for field in ["metricName", "metricNamespace"] {
        let text = required(value, field)?;
        if text.len() > 255 || text.contains([':', '*', '$']) || text.chars().any(char::is_control)
        {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    let metric = required(value, "metricValue")?;
    if metric.len() > 100 || (numeric(metric).is_none() && !pattern.declares(metric)) {
        return Err(invalid(
            "metricValue must be a finite number or a field declared by the pattern",
        ));
    }
    if value.get("defaultValue").is_some_and(|v| {
        !v.as_f64()
            .is_some_and(|v| v.is_finite() && v.abs() <= 2_f64.powi(360))
    }) {
        return Err(invalid("Invalid defaultValue"));
    }
    if let Some(dims) = value.get("dimensions") {
        let dims = dims
            .as_object()
            .filter(|v| v.len() <= 3)
            .ok_or_else(|| invalid("At most three dimensions are allowed"))?;
        if !dims.is_empty() && value.get("defaultValue").is_some() {
            return Err(invalid("Dimensions cannot be combined with defaultValue"));
        }
        for (name, reference) in dims {
            if name.is_empty()
                || name.len() > 255
                || name.starts_with(':')
                || name.chars().any(char::is_control)
                || !reference
                    .as_str()
                    .is_some_and(|v| v.len() <= 255 && pattern.declares(v))
            {
                return Err(invalid(
                    "Dimensions must name fields declared by a structured pattern",
                ));
            }
        }
    }
    if let Some(unit) = value.get("unit")
        && !unit.as_str().is_some_and(|v| {
            matches!(
                v,
                "Seconds"
                    | "Microseconds"
                    | "Milliseconds"
                    | "Bytes"
                    | "Kilobytes"
                    | "Megabytes"
                    | "Gigabytes"
                    | "Terabytes"
                    | "Bits"
                    | "Kilobits"
                    | "Megabits"
                    | "Gigabits"
                    | "Terabits"
                    | "Percent"
                    | "Count"
                    | "Bytes/Second"
                    | "Kilobytes/Second"
                    | "Megabytes/Second"
                    | "Gigabytes/Second"
                    | "Terabytes/Second"
                    | "Bits/Second"
                    | "Kilobits/Second"
                    | "Megabits/Second"
                    | "Gigabits/Second"
                    | "Terabits/Second"
                    | "Count/Second"
                    | "None"
            )
        })
    {
        return Err(invalid("Invalid metric unit"));
    }
    let mut result = json!({});
    for field in [
        "metricName",
        "metricNamespace",
        "metricValue",
        "defaultValue",
        "dimensions",
        "unit",
    ] {
        if let Some(value) = value.get(field) {
            result[field] = value.clone();
        }
    }
    Ok(result)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    handle_bound(db, ctx, action, input, false)
}

pub(super) fn handle_bound(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    authorization::check(db, ctx, action, input)?;
    if action == "DescribeMetricFilters" {
        let selected = optional(input, "logGroupName")?
            .map(|name| group(db, ctx, name))
            .transpose()?;
        let prefix = optional(input, "filterNamePrefix")?;
        let metric = optional(input, "metricName")?;
        let namespace = optional(input, "metricNamespace")?;
        if metric.is_some() != namespace.is_some() {
            return Err(invalid("Specify both metricName and metricNamespace"));
        }
        let mut stmt = db.prepare("SELECT f.name,g.name,f.document FROM logs_metric_filters f JOIN logs_groups g ON g.id=f.group_id WHERE g.account=?1 AND g.region=?2 AND (?3 IS NULL OR g.id=?3)")?;
        let rows = stmt.query_map(
            params![ctx.account, ctx.region, selected.as_ref().map(|v| &v.0)],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )?;
        let mut values = Vec::new();
        for row in rows {
            let (name, group, document) = row?;
            let value: Value = serde_json::from_str(&document)?;
            let t = &value["metricTransformations"][0];
            if selected.is_some() && prefix.is_some_and(|v| !name.starts_with(v)) {
                continue;
            }
            if metric.is_some_and(|v| t["metricName"] != v)
                || namespace.is_some_and(|v| t["metricNamespace"] != v)
            {
                continue;
            }
            values.push((format!("{name}\0{group}"), value));
        }
        return page(
            ctx,
            action,
            input,
            selected.as_ref().map_or("", |v| &v.0),
            values,
            "metricFilters",
            false,
        );
    }
    let (id, _) = group(db, ctx, required(input, "logGroupName")?)?;
    let name = required(input, "filterName")?;
    if name.chars().count() > 512 || name.contains([':', '*']) {
        return Err(invalid("Invalid filterName"));
    }
    if action == "DeleteMetricFilter" {
        if db.execute(
            "DELETE FROM logs_metric_filters WHERE group_id=?1 AND name=?2",
            params![id, name],
        )? == 0
        {
            return Err(not_found());
        }
        return Ok(json!({}));
    }
    if boolean(input, "applyOnTransformedLogs", false)? {
        transformers::require(db,&id)?;
    }
    if let Some(criteria) = optional(input, "fieldSelectionCriteria")? {
        selection::selects(criteria, ctx)?;
    }
    let source =
        optional(input, "filterPattern")?.ok_or_else(|| invalid("filterPattern is required"))?;
    let pattern = filter::Pattern::parse(source)?;
    if source.contains('%') {
        let count: i64 = db.query_row("SELECT (SELECT count(*) FROM logs_metric_filters WHERE group_id=?1 AND name<>?2 AND instr(json_extract(document,'$.filterPattern'),'%')>0)+(SELECT count(*) FROM logs_subscription_filters WHERE group_id=?1 AND name NOT LIKE ':account:%' AND instr(json_extract(document,'$.filterPattern'),'%')>0)",params![id,name],|r|r.get(0))?;
        if count >= 5 {
            return Err(Error::new(
                "LimitExceededException",
                "At most five regex filters per log group",
            ));
        }
    }

    let transformation = transformation(input, &pattern)?;
    if let Some(fields) = input.get("emitSystemFieldDimensions") {
        let fields = fields
            .as_array()
            .ok_or_else(|| invalid("Invalid emitSystemFieldDimensions"))?;
        let mut names = transformation["dimensions"]
            .as_object()
            .into_iter()
            .flat_map(|v| v.keys().map(String::as_str))
            .collect::<std::collections::BTreeSet<_>>();
        for field in fields {
            let name = field
                .as_str()
                .filter(|v| matches!(*v, "@aws.account" | "@aws.region"))
                .ok_or_else(|| invalid("System dimensions must be @aws.account or @aws.region"))?;
            if !names.insert(name) {
                return Err(invalid("Metric dimensions must have distinct names"));
            }
        }
        if names.len() > 3 {
            return Err(invalid(
                "At most three ordinary and system dimensions are allowed",
            ));
        }
    }
    let existing: Option<String> = db
        .query_row(
            "SELECT document FROM logs_metric_filters WHERE group_id=?1 AND name=?2",
            params![id, name],
            |r| r.get(0),
        )
        .optional()?;
    let creation = if let Some(existing) = existing {
        serde_json::from_str::<Value>(&existing)?["creationTime"].clone()
    } else {
        let count: i64 = db.query_row(
            "SELECT count(*) FROM logs_metric_filters WHERE group_id=?1",
            [&id],
            |r| r.get(0),
        )?;
        if count >= 100 {
            return Err(Error::new(
                "LimitExceededException",
                "At most 100 metric filters per group",
            ));
        }
        json!(now())
    };
    let mut document = json!({"filterName":name,"logGroupName":required(input,"logGroupName")?,"filterPattern":source,"metricTransformations":[transformation],"creationTime":creation});
    if input.get("applyOnTransformedLogs").is_some() {
        document["applyOnTransformedLogs"] = input["applyOnTransformedLogs"].clone();
    }
    for field in ["emitSystemFieldDimensions", "fieldSelectionCriteria"] {
        if let Some(value) = input.get(field) {
            document[field] = value.clone();
        }
    }
    db.execute("DELETE FROM logs_metric_windows WHERE group_id=?1 AND name=?2 AND EXISTS(SELECT 1 FROM logs_metric_filters WHERE group_id=?1 AND name=?2 AND document<>?3)",params![id,name,document.to_string()])?;
    db.execute("INSERT INTO logs_metric_filters(group_id,name,document,remote) VALUES(?1,?2,?3,?4) ON CONFLICT(group_id,name) DO UPDATE SET document=excluded.document",params![id,name,document.to_string(),discovery && !cfg!(feature = "cloudwatch")])?;
    Ok(json!({}))
}

pub(super) fn ingest(
    db: &Connection,
    ctx: &Context,
    group: &str,
    events: &[(i64, &str)],
    transformed: &[(i64, &str)],
) -> Result<(), Error> {
    let mut stmt = db.prepare(
        "SELECT document,remote FROM logs_metric_filters WHERE group_id=?1 ORDER BY name",
    )?;
    let filters = stmt
        .query_map([group], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (document, remote) in filters {
        let config: Value = serde_json::from_str(&document)?;
        if let Some(criteria) = optional(&config, "fieldSelectionCriteria")? {
            match selection::selects(criteria, ctx) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    tracing::warn!(%error, "Skipping metric filter with invalid stored field selection");
                    continue;
                }
            }
        }
        let pattern = filter::Pattern::parse(optional(&config, "filterPattern")?.unwrap_or(""))?;
        let t = &config["metricTransformations"][0];
        let expression = required(t, "metricValue")?;
        let literal = numeric(expression);
        let default = t["defaultValue"].as_f64();
        let selected=if config["applyOnTransformedLogs"]==true&&!transformed.is_empty(){transformed}else{events};
        for (timestamp, message) in selected {
            let matched = pattern.matches(message);
            let extracted = if matched && literal.is_none() {
                pattern.value(message, expression)
            } else {
                None
            };
            let measurement = if matched {
                literal.or_else(|| extracted.as_deref().and_then(numeric))
            } else {
                None
            };
            let value = measurement.or_else(|| {
                if !matched || extracted.is_none() {
                    default
                } else {
                    None
                }
            });
            let Some(value) = value else { continue };
            let mut dimensions = Vec::new();
            if matched {
                if let Some(dims) = t["dimensions"].as_object() {
                    for (name, reference) in dims {
                        let value = pattern
                            .value(message, reference.as_str().expect("dimension reference"));
                        if let Some(value) = value.filter(|v| {
                            !v.is_empty() && v.len() <= 1024 && !v.chars().any(char::is_control)
                        }) {
                            dimensions.push(json!({"Name":name,"Value":value}));
                        } else {
                            // A missing field drops the complete ordinary dimension
                            // set; the event still contributes its measurement.
                            dimensions.clear();
                            break;
                        }
                    }
                }
                if let Some(fields) = config["emitSystemFieldDimensions"].as_array() {
                    for field in fields {
                        let name = field.as_str().expect("validated system dimension");
                        dimensions.push(json!({"Name":name,"Value":match name {
                            "@aws.account" => &ctx.account,
                            "@aws.region" => &ctx.region,
                            _ => return Err(Error::internal("Invalid stored system dimension")),
                        }}));
                    }
                }
            }
            dimensions.sort_by(|a, b| a["Name"].as_str().cmp(&b["Name"].as_str()));
            let datum = json!({"Namespace":t["metricNamespace"],"MetricName":t["metricName"],"Value":value,"Unit":t["unit"].as_str().unwrap_or("None"),"Dimensions":dimensions,"Timestamp":*timestamp as f64 / 1000.0});
            let remote_sample = remote.then(|| uuid::Uuid::new_v4().to_string());
            db.execute(
                "INSERT INTO logs_metric_pending(account,region,document,remote_sample) VALUES(?1,?2,?3,?4)",
                params![ctx.account, ctx.region, datum.to_string(),remote_sample],
            )?;
        }
    }
    #[cfg(feature = "cloudwatch")]
    publish(db)?;
    Ok(())
}

// Internal samples were validated when accepted. Reopening a module after two weeks
// must still publish its saved timestamps, bypassing PutMetricData's client-time limit.
#[cfg(feature = "cloudwatch")]
pub(super) fn publish(db: &Connection) -> Result<(), Error> {
    let mut stmt =
        db.prepare("SELECT id,account,region,document FROM logs_metric_pending WHERE remote_sample IS NULL ORDER BY id")?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut touched = std::collections::BTreeMap::<
        (String, String),
        std::collections::BTreeSet<(i64, i64, String)>,
    >::new();
    for (id, account, region, document) in rows {
        let v: Value = serde_json::from_str(&document)?;
        // Honor replacement requests already queued by older releases.
        if let Some(sample) = v["RemoveSample"].as_i64() {
            let removed: Option<(i64,i64,String)> = db.query_row("SELECT CAST(s.timestamp/60 AS INTEGER)*60,s.metric,s.unit FROM cloudwatch_samples s JOIN cloudwatch_metrics m ON m.id=s.metric WHERE s.id=?1 AND m.account=?2 AND m.region=?3",params![sample,account,region],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            if let Some(key) = removed {
                touched
                    .entry((account.clone(), region.clone()))
                    .or_default()
                    .insert(key);
            }

            db.execute("DELETE FROM cloudwatch_samples WHERE id=?1 AND metric IN(SELECT id FROM cloudwatch_metrics WHERE account=?2 AND region=?3)",params![sample,account,region])?;
            db.execute("DELETE FROM logs_metric_pending WHERE id=?1", [id])?;
            continue;
        }
        let metric: i64 = db.query_row("INSERT INTO cloudwatch_metrics(account,region,namespace,name,dimensions,updated) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,namespace,name,dimensions) DO UPDATE SET updated=excluded.updated RETURNING id",params![account,region,v["Namespace"].as_str(),v["MetricName"].as_str(),v["Dimensions"].to_string(),now() as f64/1000.0],|r|r.get(0))?;
        db.execute("INSERT INTO cloudwatch_samples(metric,timestamp,unit,resolution,sample_count,sum,minimum,maximum) VALUES(?1,?2,?3,60,1,?4,?4,?4)",params![metric,v["Timestamp"].as_f64(),v["Unit"].as_str(),v["Value"].as_f64()])?;
        let sample = db.last_insert_rowid();
        touched
            .entry((account.clone(), region.clone()))
            .or_default()
            .insert((
                (v["Timestamp"].as_f64().expect("stored timestamp") / 60.0).floor() as i64 * 60,
                metric,
                v["Unit"].as_str().expect("stored unit").to_owned(),
            ));

        db.execute(
            "UPDATE logs_metric_windows SET pending_id=NULL,sample_id=?2 WHERE pending_id=?1",
            params![id, sample],
        )?;
        db.execute("DELETE FROM logs_metric_pending WHERE id=?1", [id])?;
    }
    for ((account, region), touched) in touched {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        crate::cloudwatch::enqueue_streams(db, &ctx, &touched)?;
    }
    Ok(())
}
