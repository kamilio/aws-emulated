//! Serverless v1 capacity is persisted control-plane state; native SQL owns execution.
use super::*;

fn capacities(engine: &str) -> &'static [u64] {
    if engine == "aurora-mysql" {
        &[1, 2, 4, 8, 16, 32, 64, 128, 256]
    } else {
        &[2, 4, 8, 16, 32, 64, 192, 384]
    }
}
fn integer(input: &Value, key: &str, default: u64, min: u64, max: u64) -> Result<u64, Error> {
    text(input, key)
        .map(|value| {
            value
                .parse::<u64>()
                .ok()
                .filter(|n| (min..=max).contains(n))
                .ok_or_else(|| invalid(format!("{key} must be between {min} and {max}")))
        })
        .transpose()
        .map(|value| value.unwrap_or(default))
}
fn timeout(input: &Value, key: &str, default: &str) -> Result<String, Error> {
    let value = text(input, key).unwrap_or(default);
    if !matches!(value, "ForceApplyCapacityChange" | "RollbackCapacityChange") {
        return Err(invalid("Invalid TimeoutAction"));
    }
    Ok(value.to_owned())
}
pub(super) fn configure(input: &Value, doc: &mut Value) -> Result<(), Error> {
    let fields = input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?;
    let supplied = fields
        .keys()
        .any(|k| k == "ScalingConfiguration" || k.starts_with("ScalingConfiguration."));
    let v2 = fields.keys().any(|k| {
        k == "ServerlessV2ScalingConfiguration"
            || k.starts_with("ServerlessV2ScalingConfiguration.")
    });
    if doc["EngineMode"] != "serverless" {
        if supplied {
            return Err(Error::new(
                "InvalidParameterCombination",
                "ScalingConfiguration requires EngineMode serverless",
            ));
        }
        return Ok(());
    }
    if input.get("GlobalClusterIdentifier").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Serverless v1 cannot join global clusters",
        ));
    }
    if v2 {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Serverless v1 cannot use ServerlessV2ScalingConfiguration",
        ));
    }
    let mut config=doc.get("ScalingConfigurationInfo").cloned().unwrap_or_else(||json!({
        "MinCapacity":2,"MaxCapacity":if doc["Engine"]=="aurora-mysql" {256} else {384},
        "AutoPause":true,"SecondsUntilAutoPause":300,"SecondsBeforeTimeout":300,"TimeoutAction":"RollbackCapacityChange"
    }));
    for key in fields
        .keys()
        .filter_map(|k| k.strip_prefix("ScalingConfiguration."))
    {
        if !matches!(
            key,
            "MinCapacity"
                | "MaxCapacity"
                | "AutoPause"
                | "SecondsUntilAutoPause"
                | "SecondsBeforeTimeout"
                | "TimeoutAction"
        ) {
            return Err(invalid("Unknown ScalingConfiguration member"));
        }
    }
    let valid = capacities(required(doc, "Engine")?);
    for key in ["MinCapacity", "MaxCapacity"] {
        let value = integer(
            input,
            &format!("ScalingConfiguration.{key}"),
            config[key].as_u64().unwrap(),
            1,
            384,
        )?;
        if !valid.contains(&value) {
            return Err(invalid(format!("Invalid {key} for this Aurora engine")));
        }
        config[key] = json!(value);
    }
    if config["MinCapacity"].as_u64() > config["MaxCapacity"].as_u64() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "MinCapacity cannot exceed MaxCapacity",
        ));
    }
    config["AutoPause"] = json!(clusters::boolean(
        input,
        "ScalingConfiguration.AutoPause",
        config["AutoPause"].as_bool().unwrap()
    )?);
    for (key, min, max) in [
        ("SecondsUntilAutoPause", 300, 86400),
        ("SecondsBeforeTimeout", 60, 600),
    ] {
        config[key] = json!(integer(
            input,
            &format!("ScalingConfiguration.{key}"),
            config[key].as_u64().unwrap(),
            min,
            max
        )?);
    }
    config["TimeoutAction"] = json!(timeout(
        input,
        "ScalingConfiguration.TimeoutAction",
        config["TimeoutAction"].as_str().unwrap()
    )?);
    let current = doc["Capacity"]
        .as_u64()
        .unwrap_or(config["MinCapacity"].as_u64().unwrap());
    doc["Capacity"] = json!(current.clamp(
        config["MinCapacity"].as_u64().unwrap(),
        config["MaxCapacity"].as_u64().unwrap()
    ));
    doc["ScalingConfigurationInfo"] = config;
    Ok(())
}
pub(super) fn modify(input: &Value, doc: &mut Value) -> Result<Value, Error> {
    if doc["EngineMode"] != "serverless" || doc["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBClusterStateFault",
            "Capacity changes require an available Aurora Serverless v1 cluster",
        ));
    }
    let capacity = integer(input, "Capacity", doc["Capacity"].as_u64().unwrap(), 1, 384)?;
    if !capacities(required(doc, "Engine")?).contains(&capacity) {
        return Err(invalid("Invalid Capacity for this Aurora engine"));
    }
    let config = &doc["ScalingConfigurationInfo"];
    if capacity < config["MinCapacity"].as_u64().unwrap()
        || capacity > config["MaxCapacity"].as_u64().unwrap()
    {
        return Err(invalid("Capacity is outside the configured scaling range"));
    }
    let seconds = integer(input, "SecondsBeforeTimeout", 300, 10, 600)?;
    let action = timeout(input, "TimeoutAction", "ForceApplyCapacityChange")?;
    doc["Capacity"] = json!(capacity);
    // The local runtime has no scaling delay, so there is no pending capacity.
    Ok(
        json!({"DBClusterIdentifier":doc["DBClusterIdentifier"],"CurrentCapacity":capacity,"SecondsBeforeTimeout":seconds,"TimeoutAction":action}),
    )
}
