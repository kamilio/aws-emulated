//! Embedded Metric Format shares log ingestion's transaction and metric delivery.
use super::*;
use std::collections::BTreeMap;

fn text(value: &Value, maximum: usize) -> Option<&str> {
    value
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= maximum && !v.chars().any(char::is_control))
}

fn extract(event: &Value) -> Option<Vec<Value>> {
    let timestamp = event["_aws"]["Timestamp"].as_u64()? as f64 / 1000.0;
    if !(now() as f64 / 1000.0 - 14.0 * 86400.0..=now() as f64 / 1000.0 + 7200.0)
        .contains(&timestamp)
    {
        return None;
    }
    let directives = event["_aws"]["CloudWatchMetrics"].as_array()?;
    if directives.is_empty() || directives.len() > 100 {
        return None;
    }
    let mut batches = Vec::new();
    for directive in directives {
        let namespace = text(&directive["Namespace"], 255)?;
        if namespace.starts_with(":") || namespace.starts_with("AWS/") {
            return None;
        }
        let metrics = directive["Metrics"].as_array()?;
        let sets = directive["Dimensions"].as_array()?;
        if metrics.is_empty() || metrics.len() > 100 || sets.is_empty() || sets.len() > 100 {
            return None;
        }
        let mut data = Vec::new();
        for set in sets {
            let set = set.as_array()?;
            if set.len() > 30 {
                return None;
            }
            let mut dimensions = BTreeMap::new();
            for key in set {
                let key = text(key, 255)?;
                if key.starts_with(':')
                    || dimensions.insert(key, text(&event[key], 1024)?).is_some()
                {
                    return None;
                }
            }
            let dimensions: Vec<_> = dimensions
                .into_iter()
                .map(|(name, value)| json!({"Name":name,"Value":value}))
                .collect();
            for metric in metrics {
                let name = text(&metric["Name"], 255)?;
                let unit = metric
                    .get("Unit")
                    .map(Value::as_str)
                    .unwrap_or(Some("None"))?;
                if !matches!(
                    unit,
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
                ) {
                    return None;
                }
                let resolution = metric
                    .get("StorageResolution")
                    .map(Value::as_u64)
                    .unwrap_or(Some(60))?;
                if !matches!(resolution, 1 | 60) {
                    return None;
                }
                let values = match &event[name] {
                    Value::Array(values) => values.clone(),
                    value => vec![value.clone()],
                };
                if values.is_empty()
                    || values.len() > 100
                    || values.iter().any(|v| {
                        v.as_f64()
                            .is_none_or(|v| !v.is_finite() || v.abs() > 2_f64.powi(360))
                    })
                {
                    return None;
                }
                data.push(json!({"MetricName":name,"Dimensions":dimensions,"Timestamp":timestamp,"Unit":unit,"StorageResolution":resolution,"Values":values}));
            }
        }
        for chunk in data.chunks(1000) {
            batches.push(json!({"Namespace":namespace,"MetricData":chunk}));
        }
    }
    Some(batches)
}

pub(super) fn ingest(db: &Connection, ctx: &Context, events: &[(i64, &str)]) -> Result<(), Error> {
    for (_, message) in events {
        let Ok(event) = serde_json::from_str::<Value>(message) else {
            continue;
        };
        // Invalid EMF remains a readable log event; it must not reject the log batch.
        if let Some(batches) = extract(&event) {
            for batch in batches {
                crate::service_metrics::enqueue(db, ctx, &batch)?;
            }
        }
    }
    Ok(())
}
