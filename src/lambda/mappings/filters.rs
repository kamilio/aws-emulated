//! Event-source filtering using the same pattern language as EventBridge.
use super::*;
use crate::event_pattern;

pub(super) fn configure(input: &Value, document: &mut Value) -> Result<(), Error> {
    let Some(criteria) = input.get("FilterCriteria") else {
        return Ok(());
    };
    let criteria = criteria
        .as_object()
        .ok_or_else(|| invalid("FilterCriteria must be an object"))?;
    let filters = match criteria.get("Filters") {
        Some(filters) => filters
            .as_array()
            .ok_or_else(|| invalid("Filters must be an array"))?,
        None => {
            document
                .as_object_mut()
                .expect("mapping")
                .remove("FilterCriteria");
            return Ok(());
        }
    };
    if filters.len() > 5 {
        return Err(invalid("A mapping supports at most five filters"));
    }
    for filter in filters {
        event_pattern::parse(required(filter, "Pattern")?).map_err(|e| invalid(&e.message))?;
    }
    if filters.is_empty() {
        document
            .as_object_mut()
            .expect("mapping")
            .remove("FilterCriteria");
    } else {
        document["FilterCriteria"] = json!({"Filters":filters});
    }
    Ok(())
}
pub(super) fn parse(document: &Value) -> Result<Vec<Value>, Error> {
    document["FilterCriteria"]["Filters"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|filter| {
            event_pattern::parse(required(filter, "Pattern")?).map_err(|e| invalid(&e.message))
        })
        .collect()
}
#[cfg(any(feature = "sqs", feature = "discovery"))]
pub(super) fn sqs(patterns: &[Value], mut event: Value) -> bool {
    if patterns.is_empty() {
        return true;
    }
    let parsed = event["body"]
        .as_str()
        .and_then(|body| serde_json::from_str::<Value>(body).ok())
        .filter(|body| body.is_object() || body.is_array());
    let valid_json = parsed.is_some();
    if let Some(body) = parsed {
        event["body"] = body;
    }
    patterns.iter().any(|pattern| {
        if valid_json {
            event_pattern::matches(pattern, &event)
        } else {
            non_json_matches(pattern, &event, "body", true)
        }
    })
}
// An invalid JSON body cannot satisfy a nested data predicate, including exists:false.
// Metadata-only OR branches can still match that same message.
fn non_json_matches(pattern: &Value, event: &Value, field: &str, plain_text: bool) -> bool {
    if pattern
        .as_object()
        .expect("pattern")
        .iter()
        .any(|(key, value)| {
            key.strip_prefix(field)
                .is_some_and(|suffix| suffix.starts_with('.'))
                || (key == field && (!plain_text || value.is_object()))
        })
    {
        return false;
    }
    if let Some(branches) = pattern["$or"].as_array() {
        let mut rest = pattern.clone();
        rest.as_object_mut().expect("pattern").remove("$or");
        return event_pattern::matches(&rest, event)
            && branches
                .iter()
                .any(|branch| non_json_matches(branch, event, field, plain_text));
    }
    event_pattern::matches(pattern, event)
}

#[cfg(any(feature = "kinesis", feature = "dynamodb"))]
pub(super) fn stream(patterns: &[Value], event: &Value) -> bool {
    if patterns.is_empty() {
        return true;
    }
    if event["eventSource"] == "aws:dynamodb" {
        return patterns
            .iter()
            .any(|pattern| event_pattern::matches(pattern, event));
    }
    let mut event = event["kinesis"].clone();
    let parsed = event["data"]
        .as_str()
        .and_then(|data| base64::engine::general_purpose::STANDARD.decode(data).ok())
        .and_then(|data| serde_json::from_slice::<Value>(&data).ok())
        .filter(|data| data.is_object() || data.is_array());
    let valid_json = parsed.is_some();
    if let Some(data) = parsed {
        event["data"] = data;
    }
    patterns.iter().any(|pattern| {
        if valid_json {
            event_pattern::matches(pattern, &event)
        } else {
            non_json_matches(pattern, &event, "data", false)
        }
    })
}

pub(super) fn kafka(patterns: &[Value], event: &Value) -> bool {
    if patterns.is_empty() {
        return true;
    }
    let mut event = event.clone();
    let parsed = event["value"]
        .as_str()
        .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
        .and_then(|v| serde_json::from_slice::<Value>(&v).ok())
        .filter(|v| v.is_object() || v.is_array());
    let valid = parsed.is_some();
    if let Some(value) = parsed {
        event["value"] = value;
    }
    patterns.iter().any(|pattern| {
        if valid {
            event_pattern::matches(pattern, &event)
        } else {
            non_json_matches(pattern, &event, "value", false)
        }
    })
}
