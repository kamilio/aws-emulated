//! SQS event filtering using the same pattern language as EventBridge.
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
            plain_body_matches(pattern, &event)
        }
    })
}
// An invalid JSON body cannot satisfy a nested data predicate, including exists:false.
// Metadata-only OR branches can still match that same message.
fn plain_body_matches(pattern: &Value, event: &Value) -> bool {
    if pattern
        .as_object()
        .expect("pattern")
        .iter()
        .any(|(key, value)| key.starts_with("body.") || (key == "body" && value.is_object()))
    {
        return false;
    }
    if let Some(branches) = pattern["$or"].as_array() {
        let mut rest = pattern.clone();
        rest.as_object_mut().expect("pattern").remove("$or");
        return event_pattern::matches(&rest, event)
            && branches
                .iter()
                .any(|branch| plain_body_matches(branch, event));
    }
    event_pattern::matches(pattern, event)
}
