use super::{Error, Value, invalid, json};
use std::collections::BTreeMap;

/// Decode CloudWatch's legacy Query protocol into its JSON API shapes.
pub fn query(form: &BTreeMap<String, String>) -> Result<Value, Error> {
    let mut result = json!({});
    for (key, value) in form {
        if matches!(key.as_str(), "Action" | "Operation" | "Version") {
            continue;
        }
        let parts = key.split('.').collect::<Vec<_>>();
        let leaf = *parts.last().expect("field");
        let numeric =
            matches!(
                leaf,
                "Timestamp"
                    | "StartTime"
                    | "EndTime"
                    | "Period"
                    | "StorageResolution"
                    | "SampleCount"
                    | "Sum"
                    | "Minimum"
                    | "Maximum"
                    | "MaxDatapoints"
                    | "MaxRecords"
                    | "EvaluationPeriods"
                    | "DatapointsToAlarm"
                    | "Threshold"
                    | "StartDate"
                    | "EndDate"
            ) || (leaf == "Value" && parts.first() == Some(&"MetricData") && parts.len() == 4)
                || parts.contains(&"Values")
                || parts.contains(&"Counts");
        let value = if matches!(
            leaf,
            "Timestamp" | "StartTime" | "EndTime" | "StartDate" | "EndDate"
        ) {
            let time = chrono::DateTime::parse_from_rfc3339(value)
                .map_err(|_| invalid(format!("Invalid {leaf}")))?;
            json!(time.timestamp_millis() as f64 / 1000.0)
        } else if numeric {
            serde_json::from_str::<Value>(value)
                .ok()
                .filter(Value::is_number)
                .ok_or_else(|| invalid(format!("Invalid {leaf}")))?
        } else if matches!(
            leaf,
            "ReturnData" | "IncludeLinkedAccounts" | "ActionsEnabled"
        ) {
            match value.as_str() {
                "true" => json!(true),
                "false" => json!(false),
                _ => return Err(invalid(format!("Invalid {leaf}"))),
            }
        } else {
            json!(value)
        };
        insert(&mut result, &parts, value)?;
    }
    Ok(result)
}
fn insert(target: &mut Value, path: &[&str], value: Value) -> Result<(), Error> {
    if path.is_empty() {
        *target = value;
        return Ok(());
    }
    if path[0] == "member" {
        let index = path
            .get(1)
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|v| *v > 0 && *v <= 1000)
            .ok_or_else(|| invalid("Invalid list member index"))?
            - 1;
        if target.is_null() {
            *target = json!([]);
        }
        let array = target
            .as_array_mut()
            .ok_or_else(|| invalid("Conflicting query fields"))?;
        if array.len() <= index {
            array.resize(index + 1, Value::Null);
        }
        insert(&mut array[index], &path[2..], value)
    } else {
        if target.is_null() {
            *target = json!({});
        }
        let map = target
            .as_object_mut()
            .ok_or_else(|| invalid("Conflicting query fields"))?;
        insert(map.entry(path[0]).or_insert(Value::Null), &path[1..], value)
    }
}
/// Query responses use XML dateTime values; JSON responses use epoch seconds.
pub fn query_timestamps(mut value: Value) -> Value {
    fn timestamp(value: &mut Value) {
        if let Some(seconds) = value.as_f64()
            && let Some(time) = chrono::DateTime::from_timestamp_millis((seconds * 1000.0) as i64)
        {
            *value = json!(time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        }
    }
    fn visit(value: &mut Value) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    if key.ends_with("Timestamp") || key == "LastModified" {
                        timestamp(value);
                    } else if key == "Timestamps" {
                        if let Some(array) = value.as_array_mut() {
                            for value in array {
                                timestamp(value);
                            }
                        }
                    } else {
                        visit(value);
                    }
                }
            }
            Value::Array(array) => {
                for value in array {
                    visit(value);
                }
            }
            _ => {}
        }
    }
    visit(&mut value);
    value
}
