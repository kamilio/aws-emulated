//! Deterministic local approximation: causal rolling mean and standard deviation, not AWS ML.
use super::*;

pub(super) fn identity(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let legacy = ["Namespace", "MetricName", "Dimensions", "Stat"]
        .iter()
        .any(|key| input.get(key).is_some());
    let single = input.get("SingleMetricAnomalyDetector");
    let math = input.get("MetricMathAnomalyDetector");
    if legacy as u8 + single.is_some() as u8 + math.is_some() as u8 != 1 {
        return Err(invalid(
            "Specify exactly one single-metric or metric-math anomaly detector",
        ));
    }
    if let Some(math) = math {
        let queries = math["MetricDataQueries"]
            .as_array()
            .ok_or_else(|| invalid("MetricDataQueries is required"))?;
        if queries.iter().any(|q| {
            q["Expression"]
                .as_str()
                .is_some_and(|v| v.contains("ANOMALY_DETECTION_BAND"))
        }) {
            return Err(invalid(
                "Anomaly detectors cannot use anomaly bands as their input",
            ));
        }
        math::Plan::new(&json!(queries), ctx, true)?;
        if !queries
            .iter()
            .any(|q| q["ReturnData"] != false && q.get("Expression").is_some())
        {
            return Err(invalid("Metric-math detector must return an expression"));
        }
        let mut queries = queries.clone();
        for query in &mut queries {
            query["ReturnData"] = json!(query["ReturnData"] != false);
            query.as_object_mut().unwrap().remove("Label");
            if query["AccountId"] == ctx.account {
                query.as_object_mut().unwrap().remove("AccountId");
            }
            if query.get("MetricStat").is_some() {
                query["MetricStat"]["Metric"]["Dimensions"] =
                    dimensions(&query["MetricStat"]["Metric"])?;
            }
        }
        queries.sort_by(|a, b| a["Id"].as_str().cmp(&b["Id"].as_str()));
        return Ok(json!({"MetricMathAnomalyDetector":{"MetricDataQueries":queries}}));
    }
    let single = single.unwrap_or(input);
    if single.get("AccountId").is_some_and(|v| v != &ctx.account) {
        return Err(Error::unsupported("Cross-account anomaly detectors"));
    }
    let stat = required(single, "Stat")?;
    if !STATISTICS.contains(&stat) {
        return Err(Error::unsupported(
            "Anomaly detectors with extended statistics",
        ));
    }
    Ok(
        json!({"SingleMetricAnomalyDetector":{"Namespace":text(single,"Namespace",255)?,"MetricName":text(single,"MetricName",255)?,"Dimensions":dimensions(single)?,"Stat":stat}}),
    )
}
pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    identity: &Value,
) -> Result<Value, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM cloudwatch_anomaly_detectors WHERE account=?1 AND region=?2 AND identity=?3",params![ctx.account,ctx.region,identity.to_string()],|r|r.get(0)).optional()?;
    Ok(raw
        .map(|s| serde_json::from_str::<Value>(&s))
        .transpose()?
        .map(|v| v["Configuration"].clone())
        .unwrap_or(json!({})))
}
fn validate_config(input: &Value) -> Result<(), Error> {
    if let Some(config) = input.get("Configuration") {
        let fields = config
            .as_object()
            .ok_or_else(|| invalid("Configuration must be an object"))?;
        for key in fields.keys() {
            if !matches!(
                key.as_str(),
                "ExcludedTimeRanges"
                    | "MetricTimezone"
                    | "AdaptationSpeed"
                    | "OutlierFilteringStrength"
            ) {
                return Err(invalid("Unknown anomaly detector configuration"));
            }
        }
        if let Some(ranges) = config.get("ExcludedTimeRanges") {
            for range in ranges
                .as_array()
                .filter(|v| v.len() <= 10)
                .ok_or_else(|| invalid("At most ten excluded time ranges are supported"))?
            {
                let start = number(&range["StartTime"], "StartTime")?;
                let end = number(&range["EndTime"], "EndTime")?;
                if start >= end {
                    return Err(invalid("Excluded time ranges must end after they start"));
                }
            }
        }
        if let Some(zone) = config.get("MetricTimezone") {
            zone.as_str()
                .and_then(|v| v.parse::<chrono_tz::Tz>().ok())
                .ok_or_else(|| invalid("Invalid MetricTimezone"))?;
        }
        for (key, choices) in [
            ("AdaptationSpeed", ["FAST", "NORMAL", "SLOW"]),
            (
                "OutlierFilteringStrength",
                ["MINIMAL", "MODERATE", "STRICT"],
            ),
        ] {
            if config
                .get(key)
                .is_some_and(|v| !v.as_str().is_some_and(|v| choices.contains(&v)))
            {
                return Err(invalid(format!("Invalid {key}")));
            }
        }
    }
    if let Some(characteristics) = input.get("MetricCharacteristics") {
        let fields = characteristics
            .as_object()
            .ok_or_else(|| invalid("MetricCharacteristics must be an object"))?;
        if fields.keys().any(|k| k != "PeriodicSpikes")
            || characteristics
                .get("PeriodicSpikes")
                .is_some_and(|v| !v.is_boolean())
        {
            return Err(invalid("Invalid MetricCharacteristics"));
        }
        if characteristics["PeriodicSpikes"] == true {
            return Err(Error::unsupported(
                "Seasonal anomaly models with periodic spikes",
            ));
        }
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "PutAnomalyDetector" {
        let key = identity(ctx, input)?;
        validate_config(input)?;
        let previous:Option<String>=db.query_row("SELECT id FROM cloudwatch_anomaly_detectors WHERE account=?1 AND region=?2 AND identity=?3",params![ctx.account,ctx.region,key.to_string()],|r|r.get(0)).optional()?;
        let id = previous.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let mut doc = key.clone();
        doc["AnomalyDetectorId"] = json!(id);
        for field in ["Configuration", "MetricCharacteristics"] {
            if let Some(value) = input.get(field) {
                doc[field] = value.clone();
            }
        }
        db.execute("INSERT INTO cloudwatch_anomaly_detectors(account,region,identity,id,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,identity) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,key.to_string(),id,doc.to_string()])?;
        return Ok(json!({"AnomalyDetectorId":id}));
    }
    if action == "DeleteAnomalyDetector" {
        let changed = if let Some(id) = input.get("AnomalyDetectorId") {
            if input.as_object().unwrap().len() != 1 {
                return Err(invalid(
                    "AnomalyDetectorId cannot be combined with metric fields",
                ));
            }
            let id = id
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("Invalid AnomalyDetectorId"))?;
            db.execute(
                "DELETE FROM cloudwatch_anomaly_detectors WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )?
        } else {
            db.execute("DELETE FROM cloudwatch_anomaly_detectors WHERE account=?1 AND region=?2 AND identity=?3",params![ctx.account,ctx.region,identity(ctx,input)?.to_string()])?
        };
        if changed == 0 {
            let mut error = Error::new(
                "ResourceNotFoundException",
                "Anomaly detector does not exist",
            );
            error.status = axum::http::StatusCode::NOT_FOUND;
            return Err(error);
        }
        return Ok(json!({}));
    }
    let ids = input
        .get("AnomalyDetectorIds")
        .map(|v| {
            v.as_array()
                .filter(|v| !v.is_empty() && v.len() <= 50)
                .ok_or_else(|| invalid("Specify 1 to 50 detector IDs"))
        })
        .transpose()?;
    if ids.is_some()
        && [
            "Namespace",
            "MetricName",
            "Dimensions",
            "AnomalyDetectorTypes",
        ]
        .iter()
        .any(|k| input.get(k).is_some())
    {
        return Err(invalid(
            "Detector IDs cannot be combined with metric filters",
        ));
    }
    if ids.is_some_and(|ids| ids.iter().any(|v| v.as_str().is_none_or(str::is_empty))) {
        return Err(invalid("Invalid anomaly detector IDs"));
    }
    for field in ["Namespace", "MetricName"] {
        if input.get(field).is_some() {
            text(input, field, 255)?;
        }
    }
    let types = input
        .get("AnomalyDetectorTypes")
        .cloned()
        .unwrap_or(json!(["SINGLE_METRIC"]));
    let types = types
        .as_array()
        .ok_or_else(|| invalid("AnomalyDetectorTypes must be an array"))?;
    if types
        .iter()
        .any(|v| v != "SINGLE_METRIC" && v != "METRIC_MATH")
    {
        return Err(invalid("Invalid anomaly detector type"));
    }
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=100).contains(v))
                .ok_or_else(|| invalid("MaxResults must be 1 to 100"))
        })
        .transpose()?
        .unwrap_or(100) as usize;
    let scope = scope(ctx, action, input);
    let offset = cursor(input, &scope)?.map(|v| v.0).unwrap_or(0);
    let dims = input
        .get("Dimensions")
        .map(|_| dimensions(input))
        .transpose()?;
    let mut stmt=db.prepare("SELECT document FROM cloudwatch_anomaly_detectors WHERE account=?1 AND region=?2 ORDER BY id")?;
    let mut docs = Vec::new();
    for raw in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let mut doc: Value = serde_json::from_str(&raw?)?;
        let kind = if doc.get("SingleMetricAnomalyDetector").is_some() {
            "SINGLE_METRIC"
        } else {
            "METRIC_MATH"
        };
        let single = doc["SingleMetricAnomalyDetector"].clone();
        if let Some(ids) = ids {
            if !ids.contains(&doc["AnomalyDetectorId"]) {
                continue;
            }
        } else if !(types.contains(&json!(kind)) || types.is_empty() && kind == "SINGLE_METRIC")
            || ["Namespace", "MetricName"]
                .iter()
                .any(|k| input.get(k).is_some_and(|v| v != &single[k]))
            || dims.as_ref().is_some_and(|v| v != &single["Dimensions"])
        {
            continue;
        }
        let queries = if kind == "SINGLE_METRIC" {
            json!([{"Id":"m","MetricStat":{"Metric":{"Namespace":single["Namespace"],"MetricName":single["MetricName"],"Dimensions":single["Dimensions"]},"Period":60,"Stat":single["Stat"]},"ReturnData":true}])
        } else {
            doc["MetricMathAnomalyDetector"]["MetricDataQueries"].clone()
        };
        let plan = math::Plan::new(&queries, ctx, true)?;
        let evaluated =
            plan.evaluate(db, ctx, now() - 1209600.0, now(), i64::MAX, None, i64::MAX)?;
        let count = evaluated[plan.alarm_index()]
            .points
            .iter()
            .filter(|p| {
                !excluded(
                    &doc["Configuration"],
                    p["Timestamp"].as_i64().expect("bucket"),
                )
            })
            .count();
        doc["StateValue"] = json!(if count == 0 {
            "PENDING_TRAINING"
        } else if count < 2 {
            "TRAINED_INSUFFICIENT_DATA"
        } else {
            "TRAINED"
        });
        if let Some(fields) = single.as_object() {
            doc.as_object_mut().unwrap().extend(fields.clone());
        }
        docs.push(doc);
    }
    let more = docs.len() > offset.saturating_add(limit);
    let mut result =
        json!({"AnomalyDetectors":docs.into_iter().skip(offset).take(limit).collect::<Vec<_>>()});
    if more {
        result["NextToken"] = token(&scope, offset + limit, 0);
    }
    Ok(result)
}

fn excluded(config: &Value, at: i64) -> bool {
    config["ExcludedTimeRanges"]
        .as_array()
        .is_some_and(|ranges| {
            ranges.iter().any(|range| {
                range["StartTime"]
                    .as_f64()
                    .is_some_and(|start| at as f64 >= start)
                    && range["EndTime"]
                        .as_f64()
                        .is_some_and(|end| (at as f64) < end)
            })
        })
}

pub(super) fn band(
    points: &BTreeMap<i64, f64>,
    width: f64,
    config: &Value,
) -> Vec<BTreeMap<i64, f64>> {
    let window = match config["AdaptationSpeed"].as_str() {
        Some("FAST") => 32,
        Some("SLOW") => 512,
        _ => 128,
    };
    let clipping = match config["OutlierFilteringStrength"].as_str() {
        Some("MINIMAL") => 10.0,
        Some("STRICT") => 3.0,
        _ => 5.0,
    };
    let mut history = std::collections::VecDeque::new();
    let (mut sum, mut squares) = (0.0_f64, 0.0_f64);
    let (mut lower, mut upper) = (BTreeMap::new(), BTreeMap::new());
    for (&at, &value) in points {
        let mut training = value;
        if history.len() >= 2 {
            let mean = sum / history.len() as f64;
            let variance = (squares / history.len() as f64 - mean * mean).max(0.0);
            // A constant baseline has a deterministic nonzero tolerance.
            let deviation = variance.sqrt().max(mean.abs() * 0.01).max(0.001);
            let low = mean - width * deviation;
            let high = mean + width * deviation;
            if low.is_finite() && high.is_finite() {
                lower.insert(at, low);
                upper.insert(at, high);
            }
            training = value.clamp(mean - clipping * deviation, mean + clipping * deviation);
        }
        if !excluded(config, at) {
            history.push_back(training);
            sum += training;
            squares += training * training;
            if history.len() > window {
                let old = history.pop_front().unwrap();
                sum -= old;
                squares -= old * old;
            }
        }
    }
    vec![lower, upper]
}
