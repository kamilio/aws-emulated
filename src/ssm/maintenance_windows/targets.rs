use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::HashSet;

pub(super) fn uses_inventory(window: &Value) -> bool {
    ["_Tasks", "_Targets"]
        .iter()
        .flat_map(|key| window[*key].as_array().into_iter().flatten())
        .flat_map(|item| item["Targets"].as_array().into_iter().flatten())
        .any(|selector| {
            selector["Key"]
                .as_str()
                .is_some_and(|s| s.starts_with("tag:"))
                || selector["Values"]
                    .as_array()
                    .is_some_and(|values| values.iter().any(|v| v == "*"))
        })
}

pub(super) fn expand(
    window: &Value,
    task: &Value,
    nodes: &BTreeMap<String, Value>,
    db: &Connection,
    ctx: &Context,
) -> Result<Vec<Value>, Error> {
    #[cfg(not(feature = "resourcegroups"))]
    let _ = (db, ctx);
    let mut targets = Vec::new();
    let mut seen = HashSet::new();
    let mut groups = Vec::new();
    let mut direct = Vec::new();
    for selector in task["Targets"].as_array().into_iter().flatten() {
        if selector["Key"] != "WindowTargetIds" {
            direct.push(selector);
            continue;
        }
        for value in selector["Values"].as_array().into_iter().flatten() {
            let registered = window["_Targets"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|target| target["WindowTargetId"] == *value)
                .ok_or_else(missing)?;
            if registered["ResourceType"] == "RESOURCE_GROUP" {
                #[cfg(not(feature = "resourcegroups"))]
                return Err(Error::unsupported("Resource Groups module is disabled"));
                #[cfg(feature = "resourcegroups")]
                {
                    let selectors = registered["Targets"]
                        .as_array()
                        .ok_or_else(|| invalid("Missing resource group selectors"))?;
                    let mut names = Vec::new();
                    let mut types = Vec::new();
                    for selector in selectors {
                        let values = selector["Values"]
                            .as_array()
                            .filter(|v| !v.is_empty())
                            .ok_or_else(|| invalid("Missing resource group target values"))?;
                        for value in values {
                            let value = value
                                .as_str()
                                .filter(|v| !v.is_empty())
                                .ok_or_else(|| invalid("Invalid resource group target value"))?;
                            match selector["Key"].as_str() {
                                Some("resource-groups:Name") => names.push(value),
                                Some("resource-groups:ResourceTypeFilters") => types.push(value),
                                _ => {
                                    return Err(Error::unsupported(
                                        "Maintenance window resource group selector",
                                    ));
                                }
                            }
                        }
                    }
                    if names.len() != 1 {
                        return Err(invalid("One resource group name is required"));
                    }
                    for resource in
                        crate::resourcegroups::maintenance_targets(db, ctx, names[0], &types)?
                    {
                        let arn = required(&resource, "ResourceArn")?.to_owned();
                        if seen.insert(arn.clone()) {
                            targets.push((arn, Some(registered)));
                        }
                    }
                    continue;
                }
            }
            groups.push((
                Some(registered),
                registered["Targets"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>(),
            ));
        }
    }
    if !direct.is_empty() {
        groups.push((None, direct));
    }
    for (registered, selectors) in groups {
        let mut explicit = Vec::new();
        let mut tags = Vec::new();
        for selector in selectors {
            let key = required(selector, "Key")?;
            let values = selector["Values"]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("Missing target values"))?;
            if key == "InstanceIds" {
                for value in values {
                    let id = value
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| invalid("Invalid instance ID"))?;
                    if id == "*" {
                        explicit.extend(nodes.keys().map(String::as_str));
                    } else {
                        explicit.push(id);
                    }
                }
            } else if let Some(tag) = key.strip_prefix("tag:") {
                tags.push((tag, values));
            } else {
                return Err(Error::unsupported("Maintenance window target selector"));
            }
        }
        if explicit.is_empty() && !tags.is_empty() {
            explicit.extend(nodes.keys().map(String::as_str));
        }
        for id in explicit {
            if tags.iter().all(|(key, values)| {
                nodes
                    .get(id)
                    .is_some_and(|node| values.contains(&node["_Tags"][*key]))
            }) && seen.insert(id.to_owned())
            {
                targets.push((id.to_owned(), registered));
            }
        }
    }
    if task["Targets"].as_array().is_none_or(Vec::is_empty) {
        targets.push((String::new(), None));
    } else if targets.is_empty() {
        return Err(invalid("No matching maintenance window targets"));
    }
    static PATTERN: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"\{\{\s*([A-Z_]+)\s*\}\}").expect("pseudo parameter pattern")
    });
    let mut invocations = Vec::new();
    for (id, registered) in targets {
        let invocation_id = uuid::Uuid::new_v4().to_string();
        let window_target_id = registered
            .and_then(|target| target["WindowTargetId"].as_str())
            .unwrap_or("");
        let target_type = registered
            .and_then(|target| target["ResourceType"].as_str())
            .unwrap_or("INSTANCE");
        let resource_id = if target_type == "RESOURCE_GROUP" {
            let resource = id.splitn(6, ':').nth(5).unwrap_or(&id);
            resource
                .split_once(['/', ':'])
                .map(|(_, id)| id)
                .unwrap_or(resource)
        } else {
            id.as_str()
        };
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
            ("TARGET_TYPE", if id.is_empty() { "" } else { target_type }),
            ("TARGET_ID", id.as_str()),
            ("RESOURCE_ID", resource_id),
        ];
        let substitute = |text: &str| {
            PATTERN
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
        if let Some(values) = parameters["Automation"]["Parameters"].as_object_mut() {
            for values in values.values_mut() {
                for value in values.as_array_mut().into_iter().flatten() {
                    if let Some(text) = value.as_str() {
                        *value = json!(substitute(text));
                    }
                }
            }
        }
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
