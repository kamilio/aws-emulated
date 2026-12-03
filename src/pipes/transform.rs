use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::sync::LazyLock;
static PATH: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"^\$(?:\.[\w/-]+|\[(?:\d+|\*)\])*$").unwrap());
static SEGMENT: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"\.([\w/-]+)|\[(\d+|\*)\]").unwrap());
static PLACEHOLDER: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"<(\$[^>]*|aws\.pipes\.event\.ingestion-time)>").unwrap());
pub(super) fn validate_dynamic(value: &str) -> Result<(), Error> {
    if value.starts_with('$') && !PATH.is_match(value) {
        return Err(invalid("Invalid dynamic JSON path"));
    }
    Ok(())
}
fn decoded(value: Value, key: &str, container: &Value) -> Value {
    let Some(text) = value.as_str() else {
        return value;
    };
    if !matches!(key, "body" | "data" | "key" | "value") {
        return value;
    }
    let text = if (key == "data" && container["eventSource"] == "aws:kinesis")
        || (matches!(key, "key" | "value") && container["eventSource"] == "aws:kafka")
    {
        STANDARD
            .decode(text)
            .ok()
            .and_then(|v| String::from_utf8(v).ok())
            .unwrap_or_else(|| text.to_owned())
    } else {
        text.to_owned()
    };
    if let Ok(v) = serde_json::from_str::<Value>(&text) {
        if v.is_object() || v.is_array() {
            return v;
        }
    }
    json!(text)
}
fn path(event: &Value, path: &str) -> Option<Value> {
    if !PATH.is_match(path) {
        return None;
    }
    let mut values = vec![event.clone()];
    let mut wildcard = false;
    let mut source_decoded = false;
    for c in SEGMENT.captures_iter(path) {
        let mut next = Vec::new();
        for value in values {
            if let Some(key) = c.get(1) {
                if let Some(v) = value.get(key.as_str()) {
                    next.push(if source_decoded {
                        v.clone()
                    } else {
                        decoded(v.clone(), key.as_str(), &value)
                    });
                }
            } else if &c[2] == "*" {
                wildcard = true;
                if let Some(v) = value.as_array() {
                    next.extend(v.iter().cloned());
                }
            } else if let Some(v) = c[2].parse::<usize>().ok().and_then(|i| value.get(i)) {
                next.push(v.clone());
            }
        }
        if c.get(1)
            .is_some_and(|k| matches!(k.as_str(), "body" | "data" | "key" | "value"))
        {
            source_decoded = true;
        }
        values = next;
    }
    if wildcard {
        Some(json!(values))
    } else {
        values.pop().filter(|v| !v.is_null())
    }
}
pub(super) fn dynamic(value: &Value, event: &Value) -> Result<Value, Error> {
    let text = value
        .as_str()
        .ok_or_else(|| invalid("Target parameter must be text"))?;
    if !text.starts_with('$') {
        return Ok(value.clone());
    }
    let v = path(event, text)
        .ok_or_else(|| invalid(format!("Dynamic parameter did not resolve: {text}")))?;
    Ok(json!(
        v.as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| v.to_string())
    ))
}
pub(super) fn input(params: &Value, event: &Value, ingestion: f64) -> String {
    let Some(template) = params["InputTemplate"].as_str() else {
        return event.to_string();
    };
    let whole = PLACEHOLDER
        .find(template)
        .is_some_and(|m| m.start() == 0 && m.end() == template.len());
    let mut output = String::new();
    let mut after = 0;
    let mut quoted = false;
    let mut escaped = false;
    for c in PLACEHOLDER.captures_iter(template) {
        let m = c.get(0).unwrap();
        let prefix = &template[after..m.start()];
        output.push_str(prefix);
        for ch in prefix.chars() {
            if ch == '\\' && !escaped {
                escaped = true;
                continue;
            }
            if ch == '"' && !escaped {
                quoted = !quoted;
            }
            escaped = false;
        }
        let value = if &c[1] == "aws.pipes.event.ingestion-time" {
            Some(json!(
                chrono::DateTime::from_timestamp_millis((ingestion * 1000.0) as i64)
                    .unwrap()
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            ))
        } else {
            path(event, &c[1])
        };
        let value = value.unwrap_or(json!(""));
        if whole {
            output.push_str(value.as_str().unwrap_or(&value.to_string()));
        } else if quoted {
            let text = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            let encoded = json!(text).to_string();
            output.push_str(&encoded[1..encoded.len() - 1]);
        } else {
            output.push_str(&value.to_string());
        }
        after = m.end();
    }
    output.push_str(&template[after..]);
    output
}
pub(super) fn matches(config: &Value, event: &Value) -> Result<bool, Error> {
    let filters = config["SourceParameters"]["FilterCriteria"]["Filters"].as_array();
    let Some(filters) = filters.filter(|v| !v.is_empty()) else {
        return Ok(true);
    };
    let mut event = event.clone();
    let fields: &[&str] = match event["eventSource"].as_str() {
        Some("aws:kafka") => &["key", "value"],
        Some("aws:kinesis") => &["data"],
        _ => &["body"],
    };
    let mut parsed = Vec::new();
    for &field in fields {
        let value = decoded(event[field].clone(), field, &event);
        parsed.push((
            field,
            event["eventSource"] == "aws:dynamodb" || value.is_object() || value.is_array(),
        ));
        if event.get(field).is_some() {
            event[field] = value;
        }
    }
    for filter in filters {
        let pattern = crate::event_pattern::parse(required(filter, "Pattern")?)?;
        if match_pattern(&pattern, &event, &parsed) {
            return Ok(true);
        }
    }
    Ok(false)
}
fn match_pattern(pattern: &Value, event: &Value, parsed: &[(&str, bool)]) -> bool {
    if pattern.as_object().unwrap().iter().any(|(key, value)| {
        parsed.iter().any(|(field, valid)| {
            !valid
                && (key.strip_prefix(field).is_some_and(|s| s.starts_with('.'))
                    || (key == field && value.is_object()))
        })
    }) {
        return false;
    }
    if let Some(branches) = pattern["$or"].as_array() {
        let mut rest = pattern.clone();
        rest.as_object_mut().unwrap().remove("$or");
        return crate::event_pattern::matches(&rest, event)
            && branches
                .iter()
                .any(|branch| match_pattern(branch, event, parsed));
    }
    crate::event_pattern::matches(pattern, event)
}
