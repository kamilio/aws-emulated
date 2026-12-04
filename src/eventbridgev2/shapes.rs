//! Floci's EventBridge V2 source request model, preserving modeled member order.
//! See THIRD_PARTY_NOTICES.txt for the model and upstream fixture provenance.
mod map_order;
use super::{Error, invalid};
use ciborium::Value as Cbor;
use serde::Deserialize;
use std::{collections::HashMap, sync::LazyLock};

#[derive(Deserialize)]
struct Model {
    operations: HashMap<String, String>,
    shapes: HashMap<String, Shape>,
}
#[derive(Deserialize)]
struct Shape {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    members: Vec<(String, String)>,
    #[serde(default)]
    required: Vec<String>,
    min: Option<i64>,
    max: Option<i64>,
    pattern: Option<String>,
    #[serde(rename = "enum", default)]
    choices: Vec<String>,
    #[serde(default)]
    sensitive: bool,
    member: Option<String>,
    key: Option<String>,
    value: Option<String>,
    #[serde(skip)]
    matcher: Option<regex::Regex>,
}
static MODEL: LazyLock<Model> = LazyLock::new(|| {
    let mut model: Model = serde_json::from_str(include_str!("request-shapes.json")).unwrap();
    for shape in model.shapes.values_mut() {
        if let Some(pattern) = &shape.pattern {
            // Java's predefined character classes are ASCII, including inside
            // negated classes. Keep the original pattern for error messages.
            let pattern = pattern
                .trim_start_matches(r"(?!aws\.)")
                .trim_end_matches(r"(?![\s\S]).*")
                .replace(r"\w", "A-Za-z0-9_")
                .replace(r"\d", "[0-9]")
                .replace(r"\s", r"\x20\t\n\x0b\x0c\r")
                .replace(r"\S", r"[^\x20\t\n\x0b\x0c\r]");
            shape.matcher = Some(regex::Regex::new(&format!(r"\A(?:{pattern})\z")).unwrap());
        }
    }
    model
});
fn serialization() -> Error {
    Error::new("SerializationException", "")
}
fn field<'a>(value: &'a Cbor, key: &str) -> Option<&'a Cbor> {
    value
        .as_map()?
        .iter()
        .find_map(|(k, v)| (k.as_text() == Some(key) && !v.is_null()).then_some(v))
}

pub(super) fn check(operation: &str, request: &Cbor) -> Result<(), Error> {
    let Some(shape) = MODEL.operations.get(operation) else {
        return Ok(());
    };
    let mut violations = Vec::new();
    let empty = Cbor::Map(Vec::new());
    collect(
        shape,
        if request.is_null() { &empty } else { request },
        "",
        &mut violations,
    )?;
    violations.truncate(10);
    if violations.is_empty() {
        Ok(())
    } else {
        Err(invalid(format!(
            "{} validation error{} detected: {}",
            violations.len(),
            if violations.len() == 1 { "" } else { "s" },
            violations.join("; ")
        )))
    }
}
fn collect(name: &str, value: &Cbor, path: &str, found: &mut Vec<String>) -> Result<(), Error> {
    let shape = &MODEL.shapes[name];
    let mut report = |value: &str, rule: String| {
        found.push(format!(
            "Value{} at '{path}' failed to satisfy constraint: {rule}",
            if shape.sensitive {
                String::new()
            } else {
                format!(" '{value}'")
            }
        ));
    };
    match shape.kind.as_str() {
        "structure" => {
            if !value.is_map() {
                return Err(serialization());
            }
            for (member, child_shape) in &shape.members {
                let member_path = format!(
                    "{}{}{}",
                    if path.is_empty() {
                        String::new()
                    } else {
                        format!("{path}.")
                    },
                    member[..1].to_ascii_lowercase(),
                    &member[1..]
                );
                match field(value, member) {
                    Some(child) => {
                        // AWS strips the signing-tool prefix before checking the
                        // create/update secret length, but not rotation shapes.
                        let stripped;
                        let child = if name == "WebhookHmacAuthConfiguration" && member == "SecretValue" && field(value, "SecretEncoding").and_then(Cbor::as_text) == Some("BASE64") {
                            if let Some(secret) = child.as_text().and_then(|v| v.strip_prefix("whsec_")) {
                                stripped = Cbor::Text(secret.to_owned());
                                &stripped
                            } else { child }
                        } else { child };
                        collect(child_shape, child, &member_path, found)?;
                    }
                    None if shape.required.contains(member) => found.push(format!("Value null at '{member_path}' failed to satisfy constraint: Member must not be null")),
                    None => {}
                }
            }
        }
        "string" => {
            let text = value.as_text().ok_or_else(serialization)?;
            for rule in shape.string_rules(text) {
                report(text, rule);
            }
        }
        "integer" => {
            let number = value
                .as_integer()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(serialization)?;
            if let Some(rule) = shape.bounds(i64::from(number), "value") {
                report(&number.to_string(), rule);
            }
        }
        "list" => {
            let list = value.as_array().ok_or_else(serialization)?;
            let text = format!(
                "[{}]",
                list.iter().map(element_text).collect::<Vec<_>>().join(", ")
            );
            if let Some(rule) = shape.bounds(list.len() as i64, "length") {
                report(&text, rule);
            }
            let member = &MODEL.shapes[shape.member.as_ref().unwrap()];
            let mut broken = false;
            // Always examine every member: a late type error takes precedence
            // over all collected constraint errors, including the ten-error cap.
            for item in list {
                broken |= item.is_null() || member.broken(item)?;
            }
            if broken {
                report(
                    &text,
                    format!("Member must satisfy constraint: {}", member.rules(true)),
                );
            }
        }
        "map" => {
            let map = value.as_map().ok_or_else(serialization)?;
            let text = map_text(map)?;
            if let Some(rule) = shape.bounds(map.len() as i64, "length") {
                report(&text, rule);
            }
            let key = &MODEL.shapes[shape.key.as_ref().unwrap()];
            let member = &MODEL.shapes[shape.value.as_ref().unwrap()];
            let (mut bad_keys, mut bad_values) = (false, false);
            for (k, v) in map {
                bad_keys |= key.broken(k)?;
                bad_values |= v.is_null() || member.broken(v)?;
            }
            if bad_keys {
                report(
                    &text,
                    format!("Map keys must satisfy constraint: {}", key.rules(false)),
                );
            }
            if bad_values {
                report(
                    &text,
                    format!("Map value must satisfy constraint: {}", member.rules(true)),
                );
            }
        }
        _ => unreachable!("unhandled vendored V2 shape"),
    }
    Ok(())
}
impl Shape {
    fn bounds(&self, size: i64, measure: &str) -> Option<String> {
        if let Some(min) = self.min.filter(|min| size < *min) {
            Some(format!(
                "Member must have {measure} greater than or equal to {min}"
            ))
        } else {
            self.max
                .filter(|max| size > *max)
                .map(|max| format!("Member must have {measure} less than or equal to {max}"))
        }
    }
    fn string_rules(&self, value: &str) -> Vec<String> {
        let mut rules = Vec::new();
        if let Some(rule) = self.bounds(value.chars().count() as i64, "length") {
            rules.push(rule);
        }
        if let Some(pattern) = &self.pattern {
            if !self.matcher.as_ref().unwrap().is_match(value)
                || pattern.starts_with(r"(?!aws\.)") && value.starts_with("aws.")
            {
                rules.push(format!(
                    "Member must satisfy regular expression pattern: {pattern}"
                ));
            }
        }
        if !self.choices.is_empty() && !self.choices.iter().any(|s| s == value) {
            rules.push(format!(
                "Member must satisfy enum value set: [{}]",
                self.choices.join(", ")
            ));
        }
        rules
    }
    fn broken(&self, value: &Cbor) -> Result<bool, Error> {
        Ok(!self
            .string_rules(value.as_text().ok_or_else(serialization)?)
            .is_empty())
    }
    fn rules(&self, nullable: bool) -> String {
        let mut rules = Vec::new();
        if let Some(max) = self.max {
            rules.push(format!(
                "Member must have length less than or equal to {max}"
            ));
        }
        if let Some(min) = self.min {
            rules.push(format!(
                "Member must have length greater than or equal to {min}"
            ));
        }
        if let Some(pattern) = &self.pattern {
            rules.push(format!(
                "Member must satisfy regular expression pattern: {pattern}"
            ));
        }
        if !self.choices.is_empty() {
            rules.push(format!(
                "Member must satisfy enum value set: [{}]",
                self.choices.join(", ")
            ));
        }
        if nullable {
            rules.push("Member must not be null".into());
        }
        format!("[{}]", rules.join(", "))
    }
}
fn element_text(value: &Cbor) -> String {
    match value {
        Cbor::Text(v) => v.clone(),
        Cbor::Null => "null".into(),
        _ => String::new(), // Non-string members are rejected before responding.
    }
}
fn map_text(map: &[(Cbor, Cbor)]) -> Result<String, Error> {
    let keys = map
        .iter()
        .map(|(key, _)| key.as_text().ok_or_else(serialization))
        .collect::<Result<Vec<_>, _>>()?;
    let entries = map_order::indices(&keys)
        .into_iter()
        .map(|i| format!("{}={}", keys[i], element_text(&map[i].1)))
        .collect::<Vec<_>>();
    Ok(format!("{{{}}}", entries.join(", ")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde_json::Value;

    #[test]
    fn upstream_request_shapes() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../tests/fixtures/eventbridgev2-shapes.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 75);
        for case in cases {
            let bytes = STANDARD.decode(case["cbor"].as_str().unwrap()).unwrap();
            let raw = crate::rpc_cbor::parse(&bytes).unwrap();
            if let Ok(value) = crate::rpc_cbor::convert(raw.clone(), 0) {
                assert_eq!(
                    value,
                    serde_json::from_str::<Value>(case["request"].as_str().unwrap()).unwrap()
                );
            } else {
                assert_eq!(case["error"]["code"], "SerializationException");
            }
            let result = check(case["operation"].as_str().unwrap(), &raw);
            if case["error"].is_null() {
                assert!(result.is_ok(), "{}: {result:?}", case["test"]);
            } else {
                let error = result.expect_err(case["test"].as_str().unwrap());
                assert_eq!(error.code, case["error"]["code"], "{}", case["test"]);
                assert_eq!(
                    error.status.as_u16(),
                    case["error"]["status"].as_u64().unwrap() as u16
                );
                assert_eq!(
                    error.message,
                    case["error"]["message"].as_str().unwrap_or(""),
                    "{}",
                    case["test"]
                );
            }
        }
    }
}
