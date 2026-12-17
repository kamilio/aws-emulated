use super::*;

pub(super) fn execute(
    run: &mut Value,
    action: &str,
    inputs: &Value,
    now: f64,
) -> Result<Option<String>, Error> {
    match action {
        "aws:sleep" => {
            let wake = if let Some(wake) = run["_Wake"].as_f64() {
                wake
            } else {
                let wake = match (inputs.get("Duration"), inputs.get("Timestamp")) {
                    (Some(duration), None) => {
                        now + duration_seconds(
                            duration
                                .as_str()
                                .ok_or_else(|| invalid("Duration must be a string"))?,
                        )?
                    }
                    (None, Some(timestamp)) => {
                        chrono::DateTime::parse_from_rfc3339(
                            timestamp
                                .as_str()
                                .ok_or_else(|| invalid("Timestamp must be a string"))?,
                        )
                        .map_err(|_| invalid("Timestamp must be an ISO 8601 timestamp"))?
                        .timestamp_millis() as f64
                            / 1000.
                    }
                    _ => return Err(invalid("Specify exactly one of Duration or Timestamp")),
                };
                if wake - now > 604799. {
                    return Err(invalid(
                        "Sleep exceeds the maximum duration of 604799 seconds",
                    ));
                }
                run["_Wake"] = json!(wake);
                wake
            };
            Ok((now < wake).then(String::new))
        }
        "aws:branch" => {
            let choices = inputs["Choices"]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("Choices must be a nonempty array"))?;
            for choice in choices {
                if matches_choice(choice)? {
                    return Ok(Some(required(choice, "NextStep")?.to_owned()));
                }
            }
            inputs
                .get("Default")
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| invalid("Default must be a step name"))
                })
                .transpose()
        }
        "aws:updateVariable" => {
            let name = required(inputs, "Name")?
                .strip_prefix("variable:")
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("Name must use variable:variableName"))?;
            let kind = run["_Book"]["variables"][name]["type"]
                .as_str()
                .ok_or_else(|| invalid(format!("Variable {name} is not defined")))?;
            let value = inputs
                .get("Value")
                .ok_or_else(|| invalid("Value is required"))?;
            let string_map = |v: &Value| {
                v.as_object().is_some_and(|m| {
                    m.iter()
                        .all(|(k, v)| !k.is_empty() && k.chars().count() <= 50 && v.is_string())
                })
            };
            let valid = match kind {
                "String" => value.is_string(),
                "Integer" => value.is_i64(),
                "Boolean" => value.is_boolean(),
                "StringList" => value.as_array().is_some_and(|a| {
                    a.len() <= 50
                        && a.iter().all(|v| {
                            v.as_str()
                                .is_some_and(|s| !s.is_empty() && s.chars().count() <= 512)
                        })
                }),
                "StringMap" => string_map(value),
                "MapList" => value
                    .as_array()
                    .is_some_and(|a| a.len() <= 200 && a.iter().all(string_map)),
                _ => false,
            };
            if !valid {
                return Err(invalid(format!(
                    "Value does not match variable {name} type {kind}"
                )));
            }
            let values = if kind == "StringList" {
                value.clone()
            } else {
                json!([value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string())])
            };
            run["Variables"][name] = values;
            Ok(None)
        }
        _ => Err(invalid(format!("Unsupported automation action {action}"))),
    }
}

fn duration_seconds(value: &str) -> Result<f64, Error> {
    let expression =
        regex::Regex::new(r"^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$")
            .expect("duration regex");
    let groups = expression
        .captures(value)
        .ok_or_else(|| invalid("Duration must be a nonnegative ISO 8601 duration"))?;
    if (1..=4).all(|i| groups.get(i).is_none()) || value.ends_with('T') {
        return Err(invalid("Duration must include a time period"));
    }
    let seconds = [86400., 3600., 60., 1.]
        .iter()
        .enumerate()
        .map(|(i, scale)| {
            groups
                .get(i + 1)
                .map_or(0., |v| v.as_str().parse::<f64>().unwrap_or(f64::INFINITY))
                * scale
        })
        .sum::<f64>();
    if seconds > 604799. {
        return Err(invalid(
            "Sleep exceeds the maximum duration of 604799 seconds",
        ));
    }
    Ok(seconds)
}

fn matches_choice(choice: &Value) -> Result<bool, Error> {
    for key in ["And", "Or"] {
        if let Some(values) = choice.get(key) {
            let values = values
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid(format!("{key} requires conditions")))?;
            let results = values
                .iter()
                .map(matches_choice)
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(if key == "And" {
                results.iter().all(|v| *v)
            } else {
                results.iter().any(|v| *v)
            });
        }
    }
    if let Some(value) = choice.get("Not") {
        return Ok(!matches_choice(value)?);
    }
    let actual = choice
        .get("Variable")
        .ok_or_else(|| invalid("Choice requires Variable"))?;
    for op in [
        "StringEquals",
        "EqualsIgnoreCase",
        "StartsWith",
        "EndsWith",
        "Contains",
        "NumericEquals",
        "NumericGreater",
        "NumericLesser",
        "NumericGreaterOrEquals",
        "NumericLesserOrEquals",
        "BooleanEquals",
    ] {
        let Some(expected) = choice.get(op) else {
            continue;
        };
        if op.starts_with("Numeric") {
            let number = |v: &Value| {
                v.as_f64()
                    .or_else(|| v.as_str()?.parse::<f64>().ok())
                    .filter(|n| n.is_finite())
                    .ok_or_else(|| invalid("Numeric choice requires numeric values"))
            };
            let (a, b) = (number(actual)?, number(expected)?);
            return Ok(match op {
                "NumericEquals" => a == b,
                "NumericGreater" => a > b,
                "NumericLesser" => a < b,
                "NumericGreaterOrEquals" => a >= b,
                _ => a <= b,
            });
        }
        if op == "BooleanEquals" {
            let boolean = |v: &Value| {
                v.as_bool()
                    .or_else(|| v.as_str()?.parse::<bool>().ok())
                    .ok_or_else(|| invalid("BooleanEquals requires Boolean values"))
            };
            return Ok(boolean(actual)? == boolean(expected)?);
        }
        let (a, b) = (
            actual
                .as_str()
                .ok_or_else(|| invalid("String choice requires string values"))?,
            expected
                .as_str()
                .ok_or_else(|| invalid("String choice requires string values"))?,
        );
        return Ok(match op {
            "StringEquals" => a == b,
            "EqualsIgnoreCase" => a.to_lowercase() == b.to_lowercase(),
            "StartsWith" => a.starts_with(b),
            "EndsWith" => a.ends_with(b),
            _ => a.contains(b),
        });
    }
    Err(invalid("Choice requires a supported comparison operation"))
}
