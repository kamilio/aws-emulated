//! Lambda scaling request constraints shared with Scheduler-only builds.
use serde_json::{Value, json};

pub(crate) fn qualifier(version: &str) -> bool {
    version == "$LATEST.PUBLISHED"
        || !version.is_empty() && version.bytes().all(|b| b.is_ascii_digit())
}

pub(crate) fn settings(input: &Value) -> Result<Value, &'static str> {
    let mut config = input
        .get("FunctionScalingConfig")
        .cloned()
        .unwrap_or(json!({}));
    let obj = config
        .as_object_mut()
        .ok_or_else(|| "Expected a scaling configuration")?;
    obj.entry("MinExecutionEnvironments").or_insert(json!(3));
    for (key, value) in obj.iter() {
        if !matches!(
            key.as_str(),
            "MinExecutionEnvironments" | "MaxExecutionEnvironments"
        ) || value.as_u64().is_none_or(|n| n > 15000)
        {
            return Err("Invalid execution environment limit");
        }
    }
    if let Some(max) = config["MaxExecutionEnvironments"].as_u64()
        && config["MinExecutionEnvironments"].as_u64().unwrap() > max
    {
        return Err("Minimum execution environments exceeds maximum");
    }
    Ok(config)
}
