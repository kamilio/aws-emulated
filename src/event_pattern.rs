use crate::Error;
use bigdecimal::BigDecimal;
use serde_json::Value;
use std::str::FromStr;

fn invalid_pattern(message: &str) -> Error {
    Error::new(
        "InvalidEventPatternException",
        format!("Event pattern is not valid: {message}"),
    )
}
pub(crate) fn parse(source: &str) -> Result<Value, Error> {
    if source.len() > 4096 {
        return Err(invalid_pattern("Pattern exceeds 4096 bytes"));
    }
    let value: Value = serde_json::from_str(source).map_err(|_| invalid_pattern("Invalid JSON"))?;
    validate(&value, 0)?;
    Ok(value)
}
fn validate(value: &Value, depth: usize) -> Result<usize, Error> {
    if depth > 32 {
        return Err(invalid_pattern("Pattern nesting exceeds 32 levels"));
    }
    let object = value
        .as_object()
        .ok_or_else(|| invalid_pattern("Pattern must be an object"))?;
    if depth > 0 && object.is_empty() {
        return Err(invalid_pattern("Nested objects cannot be empty"));
    }
    let mut combinations = 1usize;
    for (key, value) in object {
        if key == "$or" {
            let branches = value
                .as_array()
                .filter(|v| v.len() >= 2)
                .ok_or_else(|| invalid_pattern("$or needs at least two objects"))?;
            let mut sum = 0usize;
            for branch in branches {
                sum = sum.saturating_add(validate(branch, depth + 1)?);
            }
            combinations = combinations.saturating_mul(sum);
        } else if value.is_object() {
            combinations = combinations.saturating_mul(validate(value, depth + 1)?);
        } else {
            let terms = value
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid_pattern("Field values must be nonempty arrays"))?;
            for term in terms {
                validate_term(term)?;
            }
        }
    }
    if combinations > 1000 {
        return Err(invalid_pattern("Too many $or combinations"));
    }
    Ok(combinations)
}
fn strings(value: &Value, list: bool) -> bool {
    value.is_string()
        || (list
            && value
                .as_array()
                .is_some_and(|v| !v.is_empty() && v.iter().all(Value::is_string)))
}
fn validate_term(term: &Value) -> Result<(), Error> {
    if !term.is_object() {
        return if term.is_array() {
            Err(invalid_pattern("Invalid literal"))
        } else {
            Ok(())
        };
    }
    let object = term.as_object().expect("term");
    if object.len() != 1 {
        return Err(invalid_pattern("Match expressions require one operator"));
    }
    let (op, arg) = object.iter().next().expect("operator");
    let valid = match op.as_str() {
        "exists" => arg.is_boolean(),
        "prefix" | "suffix" => {
            arg.is_string()
                || arg.as_object().is_some_and(|v| {
                    v.len() == 1 && v.get("equals-ignore-case").is_some_and(Value::is_string)
                })
        }
        "equals-ignore-case" => arg.is_string(),
        "wildcard" => {
            wildcard(
                arg.as_str()
                    .ok_or_else(|| invalid_pattern("Wildcard must be text"))?,
            )?;
            true
        }
        "cidr" => arg
            .as_str()
            .is_some_and(|v| v.parse::<ipnet::IpNet>().is_ok()),
        "numeric" => arg.as_array().is_some_and(|v| {
            !v.is_empty()
                && v.len() % 2 == 0
                && v.chunks(2).all(|p| {
                    matches!(p[0].as_str(), Some("=" | ">" | ">=" | "<" | "<="))
                        && p[1].is_number()
                        && BigDecimal::from_str(&p[1].to_string()).is_ok()
                })
        }),
        "anything-but" => {
            if let Some(map) = arg.as_object() {
                if map.len() != 1 {
                    false
                } else {
                    let (op, arg) = map.iter().next().expect("negated operator");
                    if !matches!(
                        op.as_str(),
                        "prefix" | "suffix" | "equals-ignore-case" | "wildcard"
                    ) || !strings(arg, true)
                    {
                        false
                    } else {
                        if op == "wildcard" {
                            for item in arg.as_array().cloned().unwrap_or_else(|| vec![arg.clone()])
                            {
                                wildcard(item.as_str().expect("text"))?;
                            }
                        }
                        true
                    }
                }
            } else if let Some(list) = arg.as_array() {
                !list.is_empty()
                    && (list.iter().all(Value::is_string) || list.iter().all(Value::is_number))
            } else {
                arg.is_string() || arg.is_number()
            }
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(invalid_pattern("Invalid match operator or operand"))
    }
}
fn wildcard(source: &str) -> Result<regex::Regex, Error> {
    let mut result = String::from("\\A");
    let mut chars = source.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '*' => {
                if chars.peek() == Some(&'*') {
                    return Err(invalid_pattern("Consecutive wildcards are not allowed"));
                }
                result.push_str("(?s:.*)");
            }
            '\\' => {
                let c = chars
                    .next()
                    .filter(|v| matches!(v, '*' | '\\'))
                    .ok_or_else(|| invalid_pattern("Invalid wildcard escape"))?;
                result.push_str(&regex::escape(&c.to_string()));
            }
            c => result.push_str(&regex::escape(&c.to_string())),
        }
    }
    result.push_str("\\z");
    regex::Regex::new(&result).map_err(|_| invalid_pattern("Invalid wildcard"))
}
fn leaves<'a>(value: &'a Value, out: &mut Vec<&'a Value>) {
    match value {
        Value::Array(array) => {
            for value in array {
                leaves(value, out);
            }
        }
        Value::Object(_) => {}
        _ => out.push(value),
    }
}
// Dots join field names in EventBridge, so literal dotted keys and nested paths
// resolve identically. Arrays of objects are searched at each intermediate path.
fn resolve<'a>(value: &'a Value, path: &str, out: &mut Vec<&'a Value>) {
    if let Some(array) = value.as_array() {
        for value in array {
            resolve(value, path, out);
        }
        return;
    }
    if let Some(found) = value.get(path) {
        out.push(found);
    }
    for (at, _) in path.match_indices('.') {
        if let Some(found) = value.get(&path[..at]) {
            resolve(found, &path[at + 1..], out);
        }
    }
}
pub(crate) fn matches(pattern: &Value, event: &Value) -> bool {
    fn object(pattern: &Value, event: &Value, prefix: &str) -> bool {
        pattern
            .as_object()
            .expect("validated pattern")
            .iter()
            .all(|(key, pattern)| {
                if key == "$or" {
                    return pattern
                        .as_array()
                        .expect("or")
                        .iter()
                        .any(|v| object(v, event, prefix));
                }
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                if pattern.is_object() {
                    return object(pattern, event, &path);
                }
                let mut fields = Vec::new();
                resolve(event, &path, &mut fields);
                let mut values = Vec::new();
                for field in fields {
                    leaves(field, &mut values);
                }
                pattern.as_array().expect("terms").iter().any(|term| {
                    if let Some(exists) = term.get("exists").and_then(Value::as_bool) {
                        return exists != values.is_empty();
                    }
                    values.iter().any(|value| term_matches(term, value))
                })
            })
    }
    object(pattern, event, "")
}
fn text_matches(op: &str, arg: &Value, value: &str) -> bool {
    if let Some(list) = arg.as_array() {
        return list.iter().any(|arg| text_matches(op, arg, value));
    }
    let (expected, value) =
        if let Some(expected) = arg.get("equals-ignore-case").and_then(Value::as_str) {
            (expected.to_lowercase(), value.to_lowercase())
        } else {
            (arg.as_str().unwrap_or("").to_owned(), value.to_owned())
        };
    match op {
        "prefix" => value.starts_with(&expected),
        "suffix" => value.ends_with(&expected),
        "equals-ignore-case" => value.to_lowercase() == expected.to_lowercase(),
        "wildcard" => wildcard(&expected).is_ok_and(|v| v.is_match(&value)),
        _ => false,
    }
}
fn term_matches(term: &Value, value: &Value) -> bool {
    let Some(map) = term.as_object() else {
        return term == value;
    };
    let (op, arg) = map.iter().next().expect("operator");
    match op.as_str() {
        "prefix" | "suffix" | "equals-ignore-case" | "wildcard" => {
            value.as_str().is_some_and(|v| text_matches(op, arg, v))
        }
        "anything-but" => {
            !if let Some(map) = arg.as_object() {
                let (op, arg) = map.iter().next().expect("operator");
                value.as_str().is_some_and(|v| text_matches(op, arg, v))
            } else if let Some(list) = arg.as_array() {
                list.iter().any(|v| v == value)
            } else {
                arg == value
            }
        }
        "cidr" => value
            .as_str()
            .and_then(|v| v.parse::<std::net::IpAddr>().ok())
            .is_some_and(|v| {
                arg.as_str()
                    .expect("network")
                    .parse::<ipnet::IpNet>()
                    .expect("validated network")
                    .contains(&v)
            }),
        "numeric" => {
            if !value.is_number() {
                return false;
            }
            let Ok(value) = BigDecimal::from_str(&value.to_string()) else {
                return false;
            };
            arg.as_array().expect("numeric").chunks(2).all(|p| {
                let expected = BigDecimal::from_str(&p[1].to_string()).expect("validated number");
                match p[0].as_str().expect("operator") {
                    "=" => value == expected,
                    ">" => value > expected,
                    ">=" => value >= expected,
                    "<" => value < expected,
                    _ => value <= expected,
                }
            })
        }
        _ => false,
    }
}
