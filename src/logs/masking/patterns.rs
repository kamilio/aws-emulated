use regex::Regex;
use serde_json::Value;
use std::collections::HashMap;

use super::super::invalid;
use crate::Error;

pub(crate) fn compile(raw: &str) -> Result<Vec<Regex>, Error> {
    let policy: Value =
        serde_json::from_str(raw).map_err(|_| invalid("policyDocument must be valid JSON"))?;
    if !policy.is_object() || policy["Version"] != "2021-06-01" {
        return Err(invalid("Data protection policy Version must be 2021-06-01"));
    }
    for field in ["Name", "Description"] {
        if policy.get(field).is_some_and(|v| !v.is_string()) {
            return Err(invalid(format!("{field} must be a string")));
        }
    }
    let mut custom = HashMap::new();
    if let Some(configuration) = policy.get("Configuration") {
        let identifiers = configuration["CustomDataIdentifier"]
            .as_array()
            .ok_or_else(|| invalid("Configuration.CustomDataIdentifier must be an array"))?;
        if identifiers.len() > 10 {
            return Err(invalid("At most 10 custom data identifiers are supported"));
        }
        for identifier in identifiers {
            let name = identifier["Name"]
                .as_str()
                .ok_or_else(|| invalid("Custom data identifier Name must be a string"))?;
            if name.is_empty()
                || name.len() > 128
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                || name == "EmailAddress"
            {
                return Err(invalid("Invalid custom data identifier Name"));
            }
            let pattern = identifier["Regex"]
                .as_str()
                .ok_or_else(|| invalid("Custom data identifier Regex must be a string"))?;
            if pattern.is_empty() || pattern.chars().count() > 200 {
                return Err(invalid(
                    "Custom Regex must contain 1 through 200 characters",
                ));
            }
            let regex = Regex::new(pattern)
                .map_err(|err| invalid(format!("Invalid or unsupported custom Regex: {err}")))?;
            if custom.insert(name, regex).is_some() {
                return Err(invalid("Custom data identifier names must be unique"));
            }
        }
    }
    let statements = policy["Statement"]
        .as_array()
        .filter(|v| v.len() == 2)
        .ok_or_else(|| {
            invalid("Data protection policy requires Audit and Deidentify statements")
        })?;
    let mut audit = None;
    let mut deidentify = None;
    for statement in statements {
        let identifiers = statement["DataIdentifier"]
            .as_array()
            .filter(|v| !v.is_empty() && v.iter().all(Value::is_string))
            .ok_or_else(|| invalid("DataIdentifier must be a nonempty array of strings"))?;
        if statement.get("Sid").is_some_and(|v| !v.is_string()) {
            return Err(invalid("Sid must be a string"));
        }
        let operation = statement["Operation"]
            .as_object()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Operation must contain exactly one action"))?;
        if let Some(action) = operation.get("Audit") {
            let destination = action["FindingsDestination"]
                .as_object()
                .ok_or_else(|| invalid("Audit requires a FindingsDestination object"))?;
            if !destination.is_empty() {
                return Err(invalid(
                    "External audit findings destinations are not supported",
                ));
            }
            if audit.replace(identifiers).is_some() {
                return Err(invalid("Only one Audit statement is allowed"));
            }
        } else if let Some(action) = operation.get("Deidentify") {
            if !action["MaskConfig"]
                .as_object()
                .is_some_and(|v| v.is_empty())
            {
                return Err(invalid("Deidentify requires an empty MaskConfig object"));
            }
            if deidentify.replace(identifiers).is_some() {
                return Err(invalid("Only one Deidentify statement is allowed"));
            }
        } else {
            return Err(invalid("Unsupported data protection operation"));
        }
    }
    let identifiers = deidentify.ok_or_else(|| invalid("A Deidentify statement is required"))?;
    if audit != Some(identifiers) {
        return Err(invalid(
            "Audit and Deidentify DataIdentifier arrays must match exactly",
        ));
    }
    identifiers
        .iter()
        .map(|identifier| {
            let identifier = identifier.as_str().unwrap();
            if let Some(regex) = custom.get(identifier) {
                return Ok(regex.clone());
            }
            if identifier == "arn:aws:dataprotection::aws:data-identifier/EmailAddress" {
                return Regex::new(r"[a-zA-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)+")
                    .map_err(|err| invalid(format!("Invalid EmailAddress pattern: {err}")));
            }
            Err(invalid(format!("Unsupported data identifier: {identifier}")))
        })
        .collect()
}

pub(crate) fn mask(patterns: &[Regex], message: &str) -> Option<String> {
    // Match against the original message so overlapping identifiers cannot expose data.
    let mut covered = None;
    for pattern in patterns {
        for found in pattern.find_iter(message) {
            if !found.is_empty() {
                covered.get_or_insert_with(|| vec![false; message.len()])
                    [found.start()..found.end()]
                    .fill(true);
            }
        }
    }
    covered.map(|covered| {
        message
            .char_indices()
            .map(|(offset, character)| if covered[offset] { '*' } else { character })
            .collect()
    })
}
