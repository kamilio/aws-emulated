//! Local CloudWatch custom and extended metric definitions and emission.
use super::*;

pub(super) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS rum_metric_destinations(account TEXT NOT NULL,region TEXT NOT NULL,monitor TEXT NOT NULL,PRIMARY KEY(account,region,monitor)); CREATE TABLE IF NOT EXISTS rum_metric_definitions(account TEXT NOT NULL,region TEXT NOT NULL,monitor TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,monitor,id));")?;
    Ok(())
}
pub(super) fn delete(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    for table in ["rum_metric_destinations", "rum_metric_definitions"] {
        db.execute(
            &format!("DELETE FROM {table} WHERE account=?1 AND region=?2 AND monitor=?3"),
            params![ctx.account, ctx.region, id],
        )?;
    }
    Ok(())
}
fn destination(db: &Connection, ctx: &Context, id: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM rum_metric_destinations WHERE account=?1 AND region=?2 AND monitor=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?)
}
fn available() -> Result<(), Error> {
    if !cfg!(feature = "cloudwatch") {
        return Err(Error::unsupported(
            "RUM metrics require the local CloudWatch service",
        ));
    }
    Ok(())
}
fn field<'a>(event: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.').try_fold(event, |value, key| value.get(key))
}
fn path(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 280
        || !value.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-:".contains(&b))
        })
    {
        return Err(Error::unsupported(
            "RUM metric field paths support dotted object keys only",
        ));
    }
    Ok(())
}
fn extended(name: &str) -> Result<(&'static str, &'static str, &'static str), Error> {
    Ok(match name {
        "PerformanceNavigationDuration" => (
            "com.amazon.rum.performance_navigation_event",
            "event_details.duration",
            "Milliseconds",
        ),
        "PerformanceResourceDuration" => (
            "com.amazon.rum.performance_resource_event",
            "event_details.duration",
            "Milliseconds",
        ),
        "NavigationSatisfiedTransaction"
        | "NavigationToleratedTransaction"
        | "NavigationFrustratedTransaction" => {
            ("com.amazon.rum.performance_navigation_event", "", "Count")
        }
        "WebVitalsCumulativeLayoutShift" => (
            "com.amazon.rum.cumulative_layout_shift_event",
            "event_details.value",
            "None",
        ),
        "WebVitalsFirstInputDelay" => (
            "com.amazon.rum.first_input_delay_event",
            "event_details.value",
            "Milliseconds",
        ),
        "WebVitalsLargestContentfulPaint" => (
            "com.amazon.rum.largest_contentful_paint_event",
            "event_details.value",
            "Milliseconds",
        ),
        "JsErrorCount" => ("com.amazon.rum.js_error_event", "", "Count"),
        "HttpErrorCount" => ("com.amazon.rum.http_event", "", "Count"),
        "SessionCount" => ("com.amazon.rum.session_start_event", "", "Count"),
        _ => return Err(Error::unsupported("RUM extended metric name")),
    })
}
fn definition(input: &Value) -> Result<Value, Error> {
    let name = text(input, "Name")?;
    if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) {
        return Err(invalid("Invalid metric Name"));
    }
    let custom = input.get("Namespace").is_some();
    if custom {
        let namespace = text(input, "Namespace")?;
        if namespace.is_empty()
            || namespace.len() > 237
            || namespace.starts_with("AWS/")
            || namespace.chars().any(char::is_control)
        {
            return Err(invalid("Invalid custom metric Namespace"));
        }
    } else {
        extended(name)?;
    }
    if let Some(v) = input.get("ValueKey") {
        path(v.as_str().ok_or_else(|| invalid("ValueKey must be text"))?)?;
    }
    if let Some(unit) = input.get("UnitLabel") {
        if ![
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
        ]
        .contains(&unit.as_str().ok_or_else(|| invalid("Invalid UnitLabel"))?)
        {
            return Err(invalid("Invalid UnitLabel"));
        }
    }
    let pattern = match input.get("EventPattern") {
        Some(v) => {
            let raw = v
                .as_str()
                .filter(|s| s.len() <= 4000)
                .ok_or_else(|| invalid("Invalid EventPattern"))?;
            crate::event_pattern::parse(raw).map_err(|e| invalid(e.message))?
        }
        None if custom => json!({}),
        None => return Err(invalid("Extended metrics require EventPattern")),
    };
    if let Some(dimensions) = input.get("DimensionKeys") {
        let dimensions = dimensions
            .as_object()
            .filter(|v| v.len() <= 29)
            .ok_or_else(|| invalid("DimensionKeys must contain at most 29 entries"))?;
        let mut names = std::collections::BTreeSet::new();
        for (key, value) in dimensions {
            path(key)?;
            let dimension = value
                .as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.len() <= 255
                        && *s != "application_name"
                        && !s.starts_with(':')
                        && !s.chars().any(char::is_control)
                })
                .ok_or_else(|| invalid("Invalid dimension name"))?;
            if !names.insert(dimension) {
                return Err(invalid("Dimension names must be unique"));
            }
            if field(&pattern, key).is_none() {
                return Err(invalid("Every dimension path must occur in EventPattern"));
            }
            if !custom
                && !matches!(
                    (key.as_str(), dimension),
                    ("metadata.pageId", "PageId")
                        | ("metadata.browserName", "BrowserName")
                        | ("metadata.deviceType", "DeviceType")
                        | ("metadata.osName", "OSName")
                        | ("metadata.countryCode", "CountryCode")
                        | ("event_details.fileType", "FileType")
                )
            {
                return Err(invalid("Unsupported extended metric dimension"));
            }
        }
    }
    Ok(input.clone())
}
fn missing(id: &str) -> Error {
    let mut error = resource_error(id, false);
    error
        .details
        .insert("resourceType".into(), json!("MetricDefinition"));
    error
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let monitor = get(db, ctx, text(input, "AppMonitorName")?)?;
    let id = text(&monitor, "Id")?;
    if action != "ListRumMetricsDestinations" {
        if text(input, "Destination")? != "CloudWatch" {
            return Err(Error::unsupported(
                "RUM supports the local CloudWatch metrics destination only",
            ));
        }
        if input.get("DestinationArn").is_some() || input.get("IamRoleArn").is_some() {
            return Err(Error::unsupported(
                "RUM CloudWatch destinations do not use destination or role ARNs",
            ));
        }
    }
    match action {
        "PutRumMetricsDestination" => {
            available()?;
            db.execute("INSERT OR IGNORE INTO rum_metric_destinations(account,region,monitor) VALUES(?1,?2,?3)",params![ctx.account,ctx.region,id])?;
            Ok(json!({}))
        }
        "DeleteRumMetricsDestination" => {
            delete(db, ctx, id)?;
            Ok(json!({}))
        }
        "ListRumMetricsDestinations" => {
            paging(input, &json!([ctx.account, ctx.region, id, action]))?;
            Ok(
                json!({"Destinations":if destination(db,ctx,id)? {vec![json!({"Destination":"CloudWatch"})]}else{vec![]} }),
            )
        }
        _ => {
            if !destination(db, ctx, id)? {
                return Err(missing("CloudWatch destination"));
            }
            match action {
                "BatchCreateRumMetricDefinitions" => {
                    let definitions = input["MetricDefinitions"]
                        .as_array()
                        .ok_or_else(|| invalid("MetricDefinitions must be an array"))?;
                    let mut created = Vec::new();
                    let mut errors = Vec::new();
                    let mut count=db.query_row("SELECT COUNT(*) FROM rum_metric_definitions WHERE account=?1 AND region=?2 AND monitor=?3",params![ctx.account,ctx.region,id],|r|r.get::<_,i64>(0))?;
                    for supplied in definitions {
                        let result = definition(supplied).and_then(|v| {
                            if count >= 2000 {
                                Err(Error::new(
                                    "ServiceQuotaExceededException",
                                    "Maximum 2000 metric definitions",
                                ))
                            } else {
                                Ok(v)
                            }
                        });
                        match result {
                            Ok(mut definition)=>{
                                let metric=uuid::Uuid::new_v4().to_string();definition["MetricDefinitionId"]=json!(metric);
                                db.execute("INSERT INTO rum_metric_definitions(account,region,monitor,id,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,metric,definition.to_string()])?;
                                created.push(definition);count+=1;
                            },
                            Err(e)=>errors.push(json!({"MetricDefinition":supplied,"ErrorCode":e.code,"ErrorMessage":e.message})),
                        }
                    }
                    Ok(json!({"Errors":errors,"MetricDefinitions":created}))
                }
                "BatchDeleteRumMetricDefinitions" => {
                    let ids = input["MetricDefinitionIds"]
                        .as_array()
                        .ok_or_else(|| invalid("MetricDefinitionIds must be an array"))?;
                    let mut deleted = Vec::new();
                    let mut errors = Vec::new();
                    for metric in ids {
                        let metric = metric
                            .as_str()
                            .ok_or_else(|| invalid("MetricDefinitionIds must contain strings"))?;
                        if db.execute("DELETE FROM rum_metric_definitions WHERE account=?1 AND region=?2 AND monitor=?3 AND id=?4",params![ctx.account,ctx.region,id,metric])?==0 {errors.push(json!({"MetricDefinitionId":metric,"ErrorCode":"ResourceNotFoundException","ErrorMessage":"Metric definition does not exist"}));}else{deleted.push(metric);}
                    }
                    Ok(json!({"Errors":errors,"MetricDefinitionIds":deleted}))
                }
                "UpdateRumMetricDefinition" => {
                    let metric = text(input, "MetricDefinitionId")?;
                    let mut definition = definition(&input["MetricDefinition"])?;
                    definition["MetricDefinitionId"] = json!(metric);
                    if db.execute("UPDATE rum_metric_definitions SET document=?5 WHERE account=?1 AND region=?2 AND monitor=?3 AND id=?4",params![ctx.account,ctx.region,id,metric,definition.to_string()])?==0 {return Err(missing(metric));}
                    Ok(json!({}))
                }
                "BatchGetRumMetricDefinitions" => {
                    let scope = json!([ctx.account, ctx.region, id, action]);
                    let (limit, after) = paging(input, &scope)?;
                    let mut stmt=db.prepare("SELECT id,document FROM rum_metric_definitions WHERE account=?1 AND region=?2 AND monitor=?3 AND id>?4 ORDER BY id LIMIT ?5")?;
                    let rows = stmt
                        .query_map(
                            params![ctx.account, ctx.region, id, after, (limit + 1) as i64],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                        )?
                        .collect::<Result<Vec<_>, _>>()?;
                    let mut definitions = Vec::new();
                    for (_, raw) in rows.iter().take(limit as usize) {
                        definitions.push(serde_json::from_str::<Value>(raw)?);
                    }
                    let mut result = json!({"MetricDefinitions":definitions});
                    if rows.len() > limit as usize {
                        result["NextToken"] = json!(URL_SAFE_NO_PAD.encode(
                            json!({"scope":scope,"after":rows[limit as usize-1].0}).to_string()
                        ));
                    }
                    Ok(result)
                }
                _ => Err(Error::unsupported(action)),
            }
        }
    }
}
fn paging(input: &Value, scope: &Value) -> Result<(u64, String), Error> {
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|n| *n >= 1 && *n <= 100)
                .ok_or_else(|| invalid("MaxResults must be 1..100"))
        })
        .transpose()?
        .unwrap_or(100);
    let after = if let Some(token) = input.get("NextToken") {
        let token = token
            .as_str()
            .filter(|s| s.len() < 4096)
            .ok_or_else(|| invalid("Invalid NextToken"))?;
        let decoded: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if &decoded["scope"] != scope {
            return Err(invalid("NextToken belongs to another query"));
        }
        text(&decoded, "after")?.to_owned()
    } else {
        String::new()
    };
    Ok((limit, after))
}

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<(Value, Value)>, Error> {
    if !destination(db, ctx, id)? {
        return Ok(Vec::new());
    }
    available()?;
    let mut stmt = db.prepare(
        "SELECT document FROM rum_metric_definitions WHERE account=?1 AND region=?2 AND monitor=?3",
    )?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region, id], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|raw| {
            let definition: Value = serde_json::from_str(&raw)?;
            let pattern = definition["EventPattern"]
                .as_str()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or_else(|| json!({}));
            Ok((definition, pattern))
        })
        .collect()
}

pub(super) fn emit(
    db: &Connection,
    ctx: &Context,
    definitions: &[(Value, Value)],
    event: &Value,
    timestamp: f64,
) -> Result<(), Error> {
    if definitions.is_empty() {
        return Ok(());
    }
    // Event retention and metric retention differ. Preserve valid telemetry even
    // when its timestamp or extracted values cannot be published to CloudWatch.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    if timestamp < now - 14. * 86400. || timestamp > now + 7200. {
        return Ok(());
    }
    for (definition, pattern) in definitions {
        if !crate::event_pattern::matches(pattern, event) {
            continue;
        }
        let name = text(definition, "Name")?;
        let custom = definition["Namespace"].as_str();
        let mut unit = definition["UnitLabel"].as_str().unwrap_or("None");
        let mut key = definition["ValueKey"].as_str().unwrap_or("");
        if custom.is_none() {
            let (kind, value_key, default_unit) = extended(name)?;
            if event["event_type"] != kind {
                continue;
            }
            if key.is_empty() {
                key = value_key;
            }
            if definition.get("UnitLabel").is_none() {
                unit = default_unit;
            }
            if name.starts_with("Navigation") {
                let Some(duration) = event["event_details"]["duration"].as_f64() else {
                    continue;
                };
                if !(match name {
                    "NavigationSatisfiedTransaction" => duration < 2000.,
                    "NavigationToleratedTransaction" => (2000.0..8000.0).contains(&duration),
                    _ => duration >= 8000.,
                }) {
                    continue;
                }
            }
            if name == "HttpErrorCount"
                && !event["event_details"]["response"]["status"]
                    .as_i64()
                    .is_some_and(|s| s >= 400)
            {
                continue;
            }
        }
        let value = if key.is_empty() {
            1.
        } else {
            let Some(v) = field(event, key).and_then(Value::as_f64) else {
                continue;
            };
            v
        };
        if !value.is_finite() || value.abs() > 2_f64.powi(360) {
            continue;
        }
        let mut dimensions =
            vec![json!({"Name":"application_name","Value":event["application_name"]})];
        let mut complete = true;
        if let Some(keys) = definition["DimensionKeys"].as_object() {
            for (path, name) in keys {
                match field(event, path) {
                    Some(v) if v.is_string() || v.is_number() || v.is_boolean() => {
                        let value = v
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| v.to_string());
                        if value.is_empty()
                            || value.len() > 1024
                            || value.chars().any(char::is_control)
                        {
                            complete = false;
                            break;
                        }
                        dimensions.push(json!({"Name":name,"Value":value}));
                    }
                    _ => {
                        complete = false;
                        break;
                    }
                }
            }
        }
        if !complete {
            continue;
        }
        let namespace = custom
            .map(|s| format!("RUM/CustomMetrics/{s}"))
            .unwrap_or_else(|| "AWS/RUM".into());
        let metric = json!({"Namespace":namespace,"MetricData":[{"MetricName":name,"Timestamp":timestamp,"Value":value,"Unit":unit,"Dimensions":dimensions}]});
        #[cfg(feature = "cloudwatch")]
        crate::cloudwatch::put(db, ctx, &metric)?;
        #[cfg(not(feature = "cloudwatch"))]
        let _ = metric;
    }
    Ok(())
}
