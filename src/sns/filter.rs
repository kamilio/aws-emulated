use crate::Error;
use serde_json::Value;

pub(super) fn validate(policy: &Value, body: bool) -> Result<(), Error> {
    fn walk(value: &Value, body: bool, depth: usize, leaves: &mut usize) -> Result<usize, Error> {
        if depth > 10 {
            return Err(invalid("Filter policy is too deeply nested"));
        }
        let object = value
            .as_object()
            .ok_or_else(|| invalid("Filter policy must be an object"))?;
        let mut combinations = 1usize;
        for (key, value) in object {
            let count = if key == "$or" {
                let options = value
                    .as_array()
                    .filter(|v| v.len() >= 2)
                    .ok_or_else(|| invalid("$or requires at least two policies"))?;
                let mut sum = 0usize;
                for option in options {
                    sum = sum.saturating_add(walk(option, body, depth + 1, leaves)?);
                }
                sum
            } else if value.is_object() && body {
                walk(value, body, depth + 1, leaves)?
            } else {
                *leaves += 1;
                let options = value
                    .as_array()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Filter values must be nonempty arrays"))?;
                for option in options {
                    validate_rule(option)?;
                }
                options.len()
            };
            combinations = combinations.saturating_mul(count);
        }
        if combinations > 150 {
            return Err(invalid("Filter policy exceeds 150 combinations"));
        }
        Ok(combinations)
    }
    let mut leaves = 0;
    walk(policy, body, 0, &mut leaves)?;
    if leaves > 5 {
        return Err(invalid("Filter policy exceeds five leaf keys"));
    }
    Ok(())
}
fn validate_rule(rule: &Value) -> Result<(), Error> {
    if !rule.is_object() {
        return if rule.is_array() || (rule.is_number() && rule.as_f64().is_none()) {
            Err(invalid("Invalid filter rule"))
        } else {
            Ok(())
        };
    }
    let object = rule.as_object().expect("rule");
    if object.len() != 1 {
        return Err(invalid("Filter operators require a single key"));
    }
    let (operator, value) = object.iter().next().expect("operator");
    let valid = match operator.as_str() {
        "prefix" | "suffix" | "equals-ignore-case" => value.is_string(),
        "exists" => value.is_boolean(),
        "cidr" => value
            .as_str()
            .is_some_and(|value| value.parse::<ipnet::IpNet>().is_ok()),
        "numeric" => value.as_array().is_some_and(|values| {
            !values.is_empty()
                && values.len() % 2 == 0
                && values.chunks(2).all(|pair| {
                    matches!(pair[0].as_str(), Some("=" | ">" | ">=" | "<" | "<="))
                        && pair[1].as_f64().is_some_and(f64::is_finite)
                })
        }),
        "anything-but" => {
            if let Some(values) = value.as_array() {
                !values.is_empty() && values.iter().all(|v| v.is_string() || v.as_f64().is_some())
            } else if let Some(object) = value.as_object() {
                object.len() == 1
                    && object.iter().all(|(k, v)| {
                        matches!(k.as_str(), "prefix" | "suffix" | "equals-ignore-case")
                            && v.is_string()
                    })
            } else {
                value.is_string() || value.as_f64().is_some()
            }
        }
        _ => {
            return Err(Error::unsupported(&format!(
                "SNS filter operator {operator}"
            )));
        }
    };
    if !valid {
        return Err(invalid("Invalid filter operator value"));
    }
    Ok(())
}
pub(super) fn matches(policy: &Value, values: &Value) -> bool {
    policy
        .as_object()
        .expect("validated policy")
        .iter()
        .all(|(key, rules)| {
            if key == "$or" {
                return rules
                    .as_array()
                    .expect("or")
                    .iter()
                    .any(|policy| matches(policy, values));
            }
            let value = values.get(key);
            if rules.is_object() {
                return value.is_some_and(|value| matches(rules, value));
            }
            rules.as_array().expect("rules").iter().any(|rule| {
                if let Some(exists) = rule.get("exists").and_then(Value::as_bool) {
                    return exists == value.is_some();
                }
                value.is_some_and(|value| {
                    if let Some(values) = value.as_array() {
                        values.iter().any(|value| match_rule(rule, value))
                    } else {
                        match_rule(rule, value)
                    }
                })
            })
        })
}
fn match_rule(rule: &Value, value: &Value) -> bool {
    let Some(object) = rule.as_object() else {
        return if rule.is_number() && value.is_number() {
            rule.as_f64()
                .is_some_and(|number| value.as_f64() == Some(number))
        } else {
            rule == value
        };
    };
    let (operator, expected) = object.iter().next().expect("operator");
    match operator.as_str() {
        "prefix" => value
            .as_str()
            .is_some_and(|v| v.starts_with(expected.as_str().expect("prefix"))),
        "suffix" => value
            .as_str()
            .is_some_and(|v| v.ends_with(expected.as_str().expect("suffix"))),
        "equals-ignore-case" => value
            .as_str()
            .is_some_and(|v| v.to_lowercase() == expected.as_str().expect("string").to_lowercase()),
        "cidr" => value
            .as_str()
            .and_then(|v| v.parse::<std::net::IpAddr>().ok())
            .is_some_and(|address| {
                expected
                    .as_str()
                    .expect("cidr")
                    .parse::<ipnet::IpNet>()
                    .expect("network")
                    .contains(&address)
            }),
        "numeric" => value.as_f64().is_some_and(|value| {
            expected.as_array().expect("numeric").chunks(2).all(|pair| {
                let target = pair[1].as_f64().expect("number");
                match pair[0].as_str().expect("operator") {
                    "=" => value == target,
                    ">" => value > target,
                    ">=" => value >= target,
                    "<" => value < target,
                    "<=" => value <= target,
                    _ => false,
                }
            })
        }),
        "anything-but" => {
            if !value.is_string() && !value.is_number() {
                return false;
            }
            if let Some(values) = expected.as_array() {
                !values.iter().any(|rule| match_rule(rule, value))
            } else {
                !match_rule(expected, value)
            }
        }
        _ => false,
    }
}
fn invalid(message: &str) -> Error {
    Error::new("InvalidParameter", message)
}
