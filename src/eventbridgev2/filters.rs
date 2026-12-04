use super::*;
use bigdecimal::BigDecimal;
use std::{collections::HashSet, str::FromStr};

pub(super) fn timestamp(value: &Value) -> Result<chrono::DateTime<chrono::Utc>, Error> {
    let number = value
        .as_f64()
        .filter(|v| v.is_finite())
        .ok_or_else(|| invalid("Timestamp must be finite epoch seconds."))?;
    let millis = number * 1000.0;
    if !millis.is_finite() || millis < i64::MIN as f64 || millis >= -(i64::MIN as f64) {
        return Err(invalid("Timestamp is out of range."));
    }
    // Java Math.round, used by Floci, rounds half milliseconds toward +infinity.
    chrono::DateTime::from_timestamp_millis((millis + 0.5).floor() as i64)
        .ok_or_else(|| invalid("Timestamp is out of range."))
}
pub(super) fn expression(value: &str) -> Result<Option<Vec<String>>, Error> {
    let source = value.trim();
    if !source.starts_with("{%") || !source.ends_with("%}") {
        return Ok(None);
    }
    static PATH: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    static SEGMENT: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let pattern = PATH.get_or_init(|| {
        regex::Regex::new(
            r#"\A\{%\s*\$events((?:\.(?:[A-Za-z_][A-Za-z0-9_]*|"[^"]+"|`[^`]+`))+)\s*%\}\z"#,
        )
        .unwrap()
    });
    let segments = SEGMENT.get_or_init(|| {
        regex::Regex::new(r#"\.([A-Za-z_][A-Za-z0-9_]*|"([^"]+)"|`([^`]+)`)"#).unwrap()
    });
    let found = pattern
        .captures(source)
        .ok_or_else(|| invalid("Target expressions must be simple paths into $events."))?;
    Ok(Some(
        segments
            .captures_iter(&found[1])
            .map(|s| {
                s.get(2)
                    .or_else(|| s.get(3))
                    .unwrap_or_else(|| s.get(1).unwrap())
                    .as_str()
                    .to_owned()
            })
            .collect(),
    ))
}
pub(super) fn resolve(value: &str, event: &Value) -> Result<String, Error> {
    let Some(path) = expression(value)? else {
        return Ok(value.to_owned());
    };
    let mut node = event;
    for segment in path {
        node = node
            .get(segment)
            .ok_or_else(|| invalid("Target expression produced no value"))?;
    }
    if node.is_null() {
        return Err(invalid("Target expression produced no value"));
    }
    Ok(node
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| node.to_string()))
}
pub(super) fn validate(config: &Value) -> Result<(), Error> {
    if !config.is_object() {
        return Err(invalid("FilterConfiguration must be a structure."));
    }
    if text(config, "Language")?.is_some_and(|v| v != "EVENT_BRIDGE_PATTERN") {
        return Err(invalid(
            "FilterConfiguration.Language must be EVENT_BRIDGE_PATTERN.",
        ));
    }
    let filters = config["Filters"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 50)
        .ok_or_else(|| invalid("FilterConfiguration.Filters must hold 1 to 50 filters."))?;
    let mut scopes = HashSet::new();
    let mut bytes = 0;
    for filter in filters {
        let scope = required(filter, "Scope")?;
        if !matches!(scope, "DATA" | "METADATA" | "SYSTEM_METADATA") {
            return Err(invalid(
                "Filter Scope must be DATA, METADATA or SYSTEM_METADATA.",
            ));
        }
        if !scopes.insert(scope) {
            return Err(invalid(format!(
                "FilterConfiguration may hold at most one filter for the scope {scope}."
            )));
        }
        let source = required(filter, "Pattern")?;
        bytes += source.len();
        let pattern: Value = serde_json::from_str(source)
            .map_err(|_| invalid("Filter pattern is not valid JSON."))?;
        pattern_check(&pattern, 0)?;
        if scope == "METADATA"
            && pattern.as_object().unwrap().values().any(|v| {
                !v.as_array()
                    .is_some_and(|v| !v.is_empty() && v.iter().all(Value::is_string))
            })
        {
            return Err(invalid(
                "A METADATA filter pattern must give each key a list of exact values.",
            ));
        }
    }
    if bytes > 4096 {
        return Err(invalid(
            "FilterConfiguration patterns may total at most 4096 bytes.",
        ));
    }
    Ok(())
}
fn scalar(value: &Value) -> bool {
    !value.is_object() && !value.is_array()
}
fn matcher(value: &Value) -> Result<(), Error> {
    if value.get("wildcard").is_some()
        || value
            .get("anything-but")
            .and_then(|v| v.get("wildcard"))
            .is_some()
    {
        return Err(invalid(
            "Filter pattern must not contain wildcard matchers (wildcard, anything-but wildcard)",
        ));
    }
    let object = value.as_object().unwrap();
    if object.len() != 1 {
        return Err(invalid("Filter matchers require one operator."));
    }
    let (op, arg) = object.iter().next().unwrap();
    let valid = match op.as_str() {
        "exists" => arg.is_boolean(),
        "equals-ignore-case" => arg.is_string(),
        "prefix" | "suffix" => {
            arg.is_string()
                || arg.as_object().is_some_and(|v| {
                    v.len() == 1 && v.get("equals-ignore-case").is_some_and(Value::is_string)
                })
        }
        "numeric" => arg.as_array().is_some_and(|v| {
            !v.is_empty()
                && v.len() % 2 == 0
                && v.chunks(2).all(|v| {
                    matches!(v[0].as_str(), Some("=" | ">" | ">=" | "<" | "<=")) && v[1].is_number()
                })
        }),
        "anything-but" => {
            scalar(arg)
                || arg
                    .as_array()
                    .is_some_and(|v| !v.is_empty() && v.iter().all(scalar))
                || arg.as_object().is_some_and(|v| {
                    v.len() == 1
                        && (arg["prefix"].is_string()
                            || arg["suffix"].is_string()
                            || arg["equals-ignore-case"].is_string()
                            || arg["equals-ignore-case"]
                                .as_array()
                                .is_some_and(|v| !v.is_empty() && v.iter().all(scalar)))
                })
        }
        _ => false,
    };
    if !valid {
        return Err(invalid(format!("Unsupported filter matcher {value}")));
    }
    Ok(())
}
fn pattern_check(pattern: &Value, depth: usize) -> Result<usize, Error> {
    if depth > 32 {
        return Err(invalid("Filter nesting exceeds 32 levels."));
    }
    let object = pattern
        .as_object()
        .ok_or_else(|| invalid("Filter pattern must be a JSON object."))?;
    let mut combinations = 1usize;
    for (key, value) in object {
        if key == "$or" {
            let branches = value.as_array().filter(|v| v.len() >= 2).ok_or_else(|| {
                invalid("Filter pattern $or must be a list of at least two patterns.")
            })?;
            let mut count = 0usize;
            for branch in branches {
                count = count.saturating_add(pattern_check(branch, depth + 1)?);
            }
            combinations = combinations.saturating_mul(count);
        } else if value.is_object() {
            combinations = combinations.saturating_mul(pattern_check(value, depth + 1)?);
        } else {
            let terms = value.as_array().filter(|v| !v.is_empty()).ok_or_else(|| {
                invalid("Filter fields must be nonempty arrays or nested patterns.")
            })?;
            for term in terms {
                if term.is_array() {
                    return Err(invalid("Filter alternatives cannot be arrays."));
                }
                if term.is_object() {
                    matcher(term)?;
                }
            }
        }
        if combinations > 1000 {
            return Err(invalid(
                "Filter pattern produces more than 1000 combinations.",
            ));
        }
    }
    Ok(combinations)
}
pub(super) fn matches(config: &Value, event: &Value) -> Result<bool, Error> {
    let Some(filters) = config["Filters"].as_array() else {
        return Ok(true);
    };
    for filter in filters {
        let field = match filter["Scope"].as_str() {
            Some("DATA") => "Data",
            Some("METADATA") => "Metadata",
            _ => "SystemMetadata",
        };
        let pattern: Value = serde_json::from_str(required(filter, "Pattern")?)?;
        if !pattern_matches(&pattern, Some(&event[field])) {
            return Ok(false);
        }
    }
    Ok(true)
}

// Floci V2 treats dotted keys literally and requires nested array predicates to
// match the same element. The original EventBridge matcher flattens those paths.
fn pattern_matches(pattern: &Value, actual: Option<&Value>) -> bool {
    pattern
        .as_object()
        .expect("validated pattern")
        .iter()
        .all(|(key, expected)| {
            if key == "$or" {
                return expected
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|branch| pattern_matches(branch, actual));
            }
            let value = actual.and_then(|value| value.get(key));
            if expected.is_object() {
                if let Some(Value::Array(values)) = value {
                    return values
                        .iter()
                        .any(|value| pattern_matches(expected, Some(value)));
                }
                return pattern_matches(expected, value);
            }
            expected.as_array().unwrap().iter().any(|term| {
                if let Some(exists) = term.get("exists").and_then(Value::as_bool) {
                    return exists == value.is_some();
                }
                match value {
                    Some(Value::Array(values)) => {
                        values.iter().any(|value| term_matches(term, value))
                    }
                    Some(value) => term_matches(term, value),
                    None => false,
                }
            })
        })
}
fn exact(expected: &Value, actual: &Value) -> bool {
    if expected.is_number() && actual.is_number() {
        return BigDecimal::from_str(&expected.to_string())
            .ok()
            .zip(BigDecimal::from_str(&actual.to_string()).ok())
            .is_some_and(|(a, b)| a == b);
    }
    scalar(expected) && expected == actual
}
fn affix(op: &str, expected: &Value, actual: &Value) -> bool {
    let Some(text) = actual.as_str() else {
        return false;
    };
    let (wanted, text) = if let Some(value) = expected["equals-ignore-case"].as_str() {
        (value.to_lowercase(), text.to_lowercase())
    } else {
        (expected.as_str().unwrap().to_owned(), text.to_owned())
    };
    if op == "prefix" {
        text.starts_with(&wanted)
    } else {
        text.ends_with(&wanted)
    }
}
fn term_matches(term: &Value, actual: &Value) -> bool {
    let Some(object) = term.as_object() else {
        return exact(term, actual);
    };
    let (op, expected) = object.iter().next().unwrap();
    match op.as_str() {
        "prefix" | "suffix" => affix(op, expected, actual),
        "equals-ignore-case" => actual
            .as_str()
            .is_some_and(|v| v.to_lowercase() == expected.as_str().unwrap().to_lowercase()),
        "numeric" => {
            if !actual.is_number() {
                return false;
            }
            let Ok(actual) = BigDecimal::from_str(&actual.to_string()) else {
                return false;
            };
            expected.as_array().unwrap().chunks(2).all(|pair| {
                let Ok(expected) = BigDecimal::from_str(&pair[1].to_string()) else {
                    return false;
                };
                match pair[0].as_str().unwrap() {
                    "=" => actual == expected,
                    ">" => actual > expected,
                    ">=" => actual >= expected,
                    "<" => actual < expected,
                    _ => actual <= expected,
                }
            })
        }
        "anything-but" => !match expected {
            Value::Array(values) => values.iter().any(|value| exact(value, actual)),
            Value::Object(map) => {
                let (op, value) = map.iter().next().unwrap();
                if op == "equals-ignore-case" {
                    let values = value
                        .as_array()
                        .map(Vec::as_slice)
                        .unwrap_or(std::slice::from_ref(value));
                    actual.as_str().is_some_and(|actual| {
                        values.iter().any(|v| {
                            let text = v
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| v.to_string());
                            actual.to_lowercase() == text.to_lowercase()
                        })
                    })
                } else {
                    affix(op, value, actual)
                }
            }
            value => exact(value, actual),
        },
        _ => false,
    }
}
