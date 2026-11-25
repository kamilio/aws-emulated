use super::*;

#[derive(Debug)]
enum Part {
    Field(String),
    Index(usize),
    Wildcard,
}
fn path(source: &str) -> Result<Vec<Part>, Error> {
    if source.len() > 256 || !source.starts_with('$') {
        return Err(invalid("Invalid target JSONPath"));
    }
    let mut rest = &source[1..];
    let mut parts = Vec::new();
    while !rest.is_empty() {
        if let Some(next) = rest.strip_prefix('.') {
            let end = next.find(['.', '[']).unwrap_or(next.len());
            let field = &next[..end];
            if field == "*" {
                parts.push(Part::Wildcard);
            } else if !field.is_empty()
                && field
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-/".contains(&b))
            {
                parts.push(Part::Field(field.into()));
            } else {
                return Err(invalid("Invalid target JSONPath field"));
            }
            rest = &next[end..];
        } else if let Some(next) = rest.strip_prefix('[') {
            let (index, next) = next
                .split_once(']')
                .ok_or_else(|| invalid("Unclosed target JSONPath index"))?;
            parts.push(if index == "*" {
                Part::Wildcard
            } else {
                Part::Index(
                    index
                        .parse()
                        .map_err(|_| invalid("Invalid target JSONPath index"))?,
                )
            });
            rest = next;
        } else {
            return Err(invalid("Invalid target JSONPath"));
        }
    }
    Ok(parts)
}
pub(super) fn select(source: &str, event: &Value) -> Result<Option<Value>, Error> {
    let mut values = vec![event];
    for part in path(source)? {
        let mut next = Vec::new();
        for value in values {
            match &part {
                Part::Field(field) => {
                    if let Some(value) = value.as_object().and_then(|v| v.get(field)) {
                        next.push(value);
                    }
                }
                Part::Index(index) => {
                    if let Some(value) = value.as_array().and_then(|v| v.get(*index)) {
                        next.push(value);
                    }
                }
                Part::Wildcard => match value {
                    Value::Array(v) => next.extend(v),
                    Value::Object(v) => next.extend(v.values()),
                    _ => {}
                },
            }
        }
        values = next;
    }
    Ok(match values.len() {
        0 => None,
        1 => Some(values[0].clone()),
        _ => Some(json!(values)),
    })
}
const RESERVED: [&str; 5] = [
    "aws.events.rule-arn",
    "aws.events.rule-name",
    "aws.events.event.ingestion-time",
    "aws.events.event",
    "aws.events.event.json",
];
pub(super) fn validate(target: &Value) -> Result<(), Error> {
    if ["Input", "InputPath", "InputTransformer"]
        .iter()
        .filter(|k| target.get(**k).is_some())
        .count()
        > 1
    {
        return Err(invalid(
            "Input, InputPath and InputTransformer are mutually exclusive",
        ));
    }
    if let Some(value) = target.get("Input") {
        let source = value
            .as_str()
            .filter(|v| v.len() <= 8192)
            .ok_or_else(|| invalid("Input must be JSON text of at most 8192 bytes"))?;
        serde_json::from_str::<Value>(source).map_err(|_| invalid("Invalid target Input JSON"))?;
    }
    if let Some(value) = target.get("InputPath") {
        path(
            value
                .as_str()
                .ok_or_else(|| invalid("InputPath must be text"))?,
        )?;
    }
    if let Some(transform) = target.get("InputTransformer") {
        let template = required(transform, "InputTemplate")?;
        if template.len() > 8192 {
            return Err(invalid("InputTemplate exceeds 8192 bytes"));
        }
        let mut values = BTreeMap::new();
        if let Some(map) = transform.get("InputPathsMap") {
            let map = map
                .as_object()
                .filter(|v| v.len() <= 100)
                .ok_or_else(|| invalid("InputPathsMap must have at most 100 entries"))?;
            for (key, value) in map {
                if key.starts_with("AWS.")
                    || key.is_empty()
                    || key.len() > 256
                    || !key
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
                {
                    return Err(invalid("Invalid input variable name"));
                }
                path(
                    value
                        .as_str()
                        .ok_or_else(|| invalid("InputPathsMap values must be JSONPaths"))?,
                )?;
                values.insert(key.clone(), json!("value"));
            }
        }
        for key in RESERVED {
            values.insert(key.into(), json!("value"));
        }
        render(template, &values)?;
    }
    Ok(())
}
fn render(template: &str, values: &BTreeMap<String, Value>) -> Result<String, Error> {
    let mut result = String::new();
    let mut rest = template;
    let mut quoted = false;
    while !rest.is_empty() {
        let c = rest.chars().next().expect("character");
        rest = &rest[c.len_utf8()..];
        if c == '\\' && quoted {
            result.push(c);
            let next = rest
                .chars()
                .next()
                .ok_or_else(|| invalid("Invalid template escape"))?;
            result.push(next);
            rest = &rest[next.len_utf8()..];
            continue;
        }
        if c == '"' {
            quoted = !quoted;
            result.push(c);
            continue;
        }
        if c == '<'
            && let Some(end) = rest.find('>')
        {
            let key = &rest[..end];
            let value = values
                .get(key)
                .ok_or_else(|| invalid(format!("Unknown input variable {key}")))?;
            if quoted {
                let raw = if value.is_null() {
                    String::new()
                } else {
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                };
                let escaped = serde_json::to_string(&raw)?;
                result.push_str(&escaped[1..escaped.len() - 1]);
            } else {
                result.push_str(&value.to_string());
            }
            rest = &rest[end + 1..];
            continue;
        }
        result.push(c);
    }
    serde_json::from_str::<Value>(&result)
        .map_err(|_| invalid("InputTemplate must produce valid JSON"))?;
    Ok(result)
}
pub(super) fn apply(
    target: &Value,
    event: &Value,
    rule: &Value,
    ingested: f64,
) -> Result<String, Error> {
    if let Some(value) = target["Input"].as_str() {
        return Ok(value.into());
    }
    if let Some(path) = target["InputPath"].as_str() {
        return Ok(select(path, event)?.unwrap_or(Value::Null).to_string());
    }
    if let Some(transform) = target.get("InputTransformer") {
        let mut values = BTreeMap::new();
        if let Some(map) = transform["InputPathsMap"].as_object() {
            for (key, value) in map {
                values.insert(
                    key.clone(),
                    select(value.as_str().expect("path"), event)?.unwrap_or(Value::Null),
                );
            }
        }
        let mut without_detail = event.clone();
        without_detail
            .as_object_mut()
            .expect("event")
            .remove("detail");
        values.insert("aws.events.rule-arn".into(), rule["Arn"].clone());
        values.insert("aws.events.rule-name".into(), rule["Name"].clone());
        values.insert("aws.events.event".into(), without_detail);
        values.insert("aws.events.event.json".into(), event.clone());
        values.insert(
            "aws.events.event.ingestion-time".into(),
            json!(
                chrono::DateTime::from_timestamp_millis((ingested * 1000.0) as i64)
                    .expect("clock")
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            ),
        );
        return render(required(transform, "InputTemplate")?, &values);
    }
    Ok(event.to_string())
}
