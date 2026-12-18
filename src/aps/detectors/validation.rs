use super::*;

fn integer(value: &Value, min: u64, max: u64, name: &str) -> Result<(), Error> {
    if !value.as_u64().is_some_and(|n| (min..=max).contains(&n)) {
        return Err(invalid(format!(
            "{name} must be an integer between {min} and {max}"
        )));
    }
    Ok(())
}

fn label(name: &str) -> bool {
    let mut chars = name.bytes();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

// Identify the outer aggregation without interpreting its PromQL expression.
fn parentheses(input: &str) -> Option<(&str, &str)> {
    if !input.starts_with('(') {
        return None;
    }
    let mut depth = 0;
    let mut quote = None;
    let mut escaped = false;
    for (index, c) in input.char_indices() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' && delimiter != '`' {
                escaped = true;
            } else if c == delimiter {
                quote = None;
            }
            continue;
        }
        match c {
            '"' | '\'' | '`' => quote = Some(c),
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some((&input[1..index], input[index + 1..].trim()));
                }
            }
            _ => {}
        }
    }
    None
}

fn grouping(input: &str) -> Option<&str> {
    let rest = input
        .strip_prefix("by")
        .or_else(|| input.strip_prefix("without"))?
        .trim_start();
    let (names, rest) = parentheses(rest)?;
    let names = names.trim().trim_end_matches(',').trim();
    if !names.is_empty() && !names.split(',').all(|name| label(name.trim())) {
        return None;
    }
    Some(rest)
}

fn query(input: &str) -> bool {
    let mut input = input.trim();
    while let Some((inner, "")) = parentheses(input) {
        input = inner.trim();
    }
    let end = input
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(input.len());
    if !matches!(
        &input[..end],
        "avg" | "count" | "group" | "max" | "min" | "quantile" | "stddev" | "stdvar" | "sum"
    ) {
        return false;
    }
    let mut rest = input[end..].trim_start();
    let before = !rest.starts_with('(');
    if before {
        let Some(tail) = grouping(rest) else {
            return false;
        };
        rest = tail;
    }
    let Some((expression, tail)) = parentheses(rest) else {
        return false;
    };
    !expression.trim().is_empty() && (tail.is_empty() || (!before && grouping(tail) == Some("")))
}

pub(super) fn validate(doc: &Value) -> Result<(), Error> {
    let alias = required(doc, "alias")?;
    if alias.len() > 64
        || !alias
            .bytes()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric())
        || !alias
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-._".contains(&c))
    {
        return Err(invalid("Invalid anomaly detector alias"));
    }
    if let Some(value) = doc.get("evaluationIntervalInSeconds") {
        integer(value, 30, 86400, "evaluationIntervalInSeconds")?;
    }
    if let Some(value) = doc.get("missingDataAction") {
        let fields = value
            .as_object()
            .ok_or_else(|| invalid("missingDataAction must be an object"))?;
        if fields.len() != 1
            || !fields
                .iter()
                .all(|(k, v)| matches!(k.as_str(), "markAsAnomaly" | "skip") && v.is_boolean())
        {
            return Err(invalid(
                "missingDataAction requires exactly one boolean: markAsAnomaly or skip",
            ));
        }
    }
    let configuration = doc["configuration"]
        .as_object()
        .ok_or_else(|| invalid("configuration is required"))?;
    if configuration.len() != 1 || !configuration.contains_key("randomCutForest") {
        return Err(invalid("configuration requires randomCutForest"));
    }
    let forest = &configuration["randomCutForest"];
    if !forest.is_object() {
        return Err(invalid("randomCutForest must be an object"));
    }
    let expression = required(forest, "query")?;
    if expression.chars().count() > 8192 || !query(expression) {
        return Err(invalid(
            "query must be at most 8192 characters and wrapped in a supported PromQL aggregation",
        ));
    }
    for (name, min, max) in [("shingleSize", 2, 1024), ("sampleSize", 256, 1024)] {
        if let Some(value) = forest.get(name) {
            integer(value, min, max, name)?;
        }
    }
    for name in ["ignoreNearExpectedFromAbove", "ignoreNearExpectedFromBelow"] {
        if let Some(value) = forest.get(name) {
            let fields = value
                .as_object()
                .ok_or_else(|| invalid(format!("{name} must be an object")))?;
            if fields.len() != 1
                || !fields.iter().all(|(k, v)| {
                    matches!(k.as_str(), "amount" | "ratio")
                        && v.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0)
                })
            {
                return Err(invalid(format!(
                    "{name} requires exactly one nonnegative amount or ratio"
                )));
            }
        }
    }
    if let Some(value) = doc.get("labels") {
        let labels = value
            .as_object()
            .ok_or_else(|| invalid("labels must be an object"))?;
        if labels.len() > 140 {
            return Err(invalid("labels must contain at most 140 entries"));
        }
        for (name, value) in labels {
            if name.len() > 7168
                || name.starts_with("__")
                || !label(name)
                || !value
                    .as_str()
                    .is_some_and(|v| !v.is_empty() && v.chars().count() <= 7168)
            {
                return Err(invalid("Invalid anomaly detector label name or value"));
            }
        }
    }
    Ok(())
}
