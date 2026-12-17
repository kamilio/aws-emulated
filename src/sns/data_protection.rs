//! Storage and structural validation only; these policies do not inspect messages.
use super::*;

pub(super) fn standard(topic: &Value) -> Result<(), Error> {
    if topic["Attributes"]["FifoTopic"] == "true" {
        return Err(invalid("Data protection policies require a standard topic"));
    }
    Ok(())
}

pub(super) fn set(topic: &mut Value, value: &Value) -> Result<(), Error> {
    standard(topic)?;
    let raw = value.as_str().ok_or_else(|| invalid("DataProtectionPolicy must be a string"))?;
    if raw.is_empty() {
        topic.as_object_mut().expect("topic").remove("DataProtectionPolicy");
        return Ok(());
    }
    let invalid = || super::invalid("Invalid data protection policy");
    if raw.len() > 30_720 { return Err(invalid()); }
    let policy: Value = serde_json::from_str(raw).map_err(|_| invalid())?;
    if policy["Name"].as_str().is_none_or(str::is_empty)
        || policy["Version"] != "2021-06-01"
        || policy.get("Description").is_some_and(|v| !v.is_string()) {
        return Err(invalid());
    }
    let statements = policy["Statement"].as_array().filter(|v| !v.is_empty()).ok_or_else(invalid)?;
    let mut audits = 0;
    for statement in statements {
        if !matches!(statement["DataDirection"].as_str(), Some("Inbound" | "Outbound"))
            || statement.get("Sid").is_some_and(|v| !v.is_string()) {
            return Err(invalid());
        }
        for key in ["Principal", "DataIdentifier"] {
            if !statement[key].as_array().is_some_and(|values| !values.is_empty()
                && values.iter().all(|v| v.as_str().is_some_and(|v| !v.is_empty()))) {
                return Err(invalid());
            }
        }
        let operation = statement["Operation"].as_object().filter(|v| v.len() == 1).ok_or_else(invalid)?;
        for (name, settings) in operation {
            if !matches!(name.as_str(), "Audit" | "Deidentify" | "Deny") || !settings.is_object() {
                return Err(invalid());
            }
            if name == "Audit" { audits += 1; }
        }
    }
    if audits > 1 { return Err(invalid()); }
    topic["DataProtectionPolicy"] = json!(raw);
    Ok(())
}
