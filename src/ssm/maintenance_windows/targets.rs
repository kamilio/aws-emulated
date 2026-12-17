use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::HashSet;

pub(super) fn expand(window: &Value, task: &Value) -> Result<Vec<Value>, Error> {
    let mut targets = Vec::new();
    let mut seen = HashSet::new();
    for selector in task["Targets"].as_array().into_iter().flatten() {
        let key = required(selector, "Key")?;
        let values = selector["Values"]
            .as_array()
            .ok_or_else(|| invalid("Invalid target Values"))?;
        match key {
            "InstanceIds" => {
                for value in values {
                    let id = value
                        .as_str()
                        .ok_or_else(|| invalid("Invalid instance ID"))?;
                    if id == "*" {
                        return Err(Error::unsupported("Wildcard maintenance window targets"));
                    }
                    if seen.insert(id.to_owned()) {
                        targets.push((id, None));
                    }
                }
            }
            "WindowTargetIds" => {
                for value in values {
                    let registered = window["_Targets"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|target| target["WindowTargetId"] == *value)
                        .ok_or_else(missing)?;
                    if registered["ResourceType"] != "INSTANCE" {
                        return Err(Error::unsupported(
                            "Maintenance window resource group targets",
                        ));
                    }
                    for selector in registered["Targets"].as_array().into_iter().flatten() {
                        if selector["Key"] != "InstanceIds" {
                            return Err(Error::unsupported(
                                "Maintenance window target selectors other than InstanceIds",
                            ));
                        }
                        let ids = selector["Values"]
                            .as_array()
                            .ok_or_else(|| invalid("Invalid target Values"))?;
                        for value in ids {
                            let id = value
                                .as_str()
                                .ok_or_else(|| invalid("Invalid instance ID"))?;
                            if id == "*" {
                                return Err(Error::unsupported(
                                    "Wildcard maintenance window targets",
                                ));
                            }
                            if seen.insert(id.to_owned()) {
                                targets.push((id, Some(registered)));
                            }
                        }
                    }
                }
            }
            _ => {
                return Err(Error::unsupported(
                    "Maintenance window target selectors other than InstanceIds and WindowTargetIds",
                ));
            }
        }
    }
    if task["Targets"].as_array().is_none_or(Vec::is_empty) {
        targets.push(("", None));
    }
    let pattern = regex::Regex::new(r"\{\{\s*([A-Z_]+)\s*\}\}").expect("pseudo parameter pattern");
    let mut invocations = Vec::new();
    for (id, registered) in targets {
        let invocation_id = uuid::Uuid::new_v4().to_string();
        let window_target_id = registered
            .and_then(|target| target["WindowTargetId"].as_str())
            .unwrap_or("");
        let substitutions = [
            ("WINDOW_ID", window["WindowId"].as_str().unwrap_or("")),
            (
                "WINDOW_TASK_ID",
                task["WindowTaskId"].as_str().unwrap_or(""),
            ),
            ("WINDOW_TARGET_ID", window_target_id),
            ("WINDOW_EXECUTION_ID", required(task, "WindowExecutionId")?),
            ("TASK_EXECUTION_ID", required(task, "TaskExecutionId")?),
            ("INVOCATION_ID", invocation_id.as_str()),
            ("TARGET_TYPE", if id.is_empty() { "" } else { "INSTANCE" }),
            ("TARGET_ID", id),
            ("RESOURCE_ID", id),
        ];
        let substitute = |text: &str| {
            pattern
                .replace_all(text, |captures: &regex::Captures<'_>| {
                    substitutions
                        .iter()
                        .find(|(name, _)| *name == &captures[1])
                        .map(|(_, value)| (*value).to_owned())
                        .unwrap_or_else(|| captures[0].to_owned())
                })
                .into_owned()
        };
        let mut parameters = task["TaskInvocationParameters"].clone();
        for key in ["Input", "Name"] {
            if let Some(text) = parameters["StepFunctions"][key].as_str() {
                parameters["StepFunctions"][key] = json!(substitute(text));
            }
        }
        if let Some(payload) = parameters["Lambda"]["Payload"].as_str() {
            let bytes = STANDARD
                .decode(payload)
                .map_err(|_| invalid("Invalid Lambda Payload base64"))?;
            if let Ok(text) = std::str::from_utf8(&bytes) {
                parameters["Lambda"]["Payload"] = json!(STANDARD.encode(substitute(text)));
            }
        }
        let mut invocation = json!({
            "WindowExecutionId": task["WindowExecutionId"],
            "TaskExecutionId": task["TaskExecutionId"],
            "InvocationId": invocation_id,
            "TaskType": task["Type"],
            "Status": "PENDING",
            "Parameters": parameters.to_string()
        });
        if let Some(target) = registered {
            invocation["WindowTargetId"] = target["WindowTargetId"].clone();
            if let Some(owner) = target.get("OwnerInformation") {
                invocation["OwnerInformation"] = owner.clone();
            }
        }
        invocations.push(invocation);
    }
    Ok(invocations)
}
