use super::*;

pub(super) fn settings(input: &Value) -> Result<Value, Error> {
    let branch_name = required(input, "BranchName")?;
    if branch_name.len() > 63
        || !branch_name.as_bytes()[0].is_ascii_alphabetic()
        || !branch_name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err(invalid("Invalid BranchName"));
    }
    if input.get("SourceBranchName").is_some() && input.get("TtlSeconds").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "TtlSeconds cannot be specified with SourceBranchName",
        ));
    }
    let mut settings = json!({
        "BranchName": branch_name,
        "TtlSeconds": 86400,
        "ScalingConfiguration": {"MaxCapacity": 16.0, "SecondsUntilAutoPause": 300}
    });
    for (key, default, minimum, maximum) in [
        ("TtlSeconds", 86400_u64, 3600, 7776000),
        (
            "ScalingConfiguration.SecondsUntilAutoPause",
            300,
            300,
            86400,
        ),
    ] {
        let value = text(input, key)
            .map(|value| {
                value
                    .parse::<u64>()
                    .ok()
                    .filter(|value| (minimum..=maximum).contains(value))
                    .ok_or_else(|| {
                        invalid(format!("{key} must be between {minimum} and {maximum}"))
                    })
            })
            .transpose()?
            .unwrap_or(default);
        if key == "TtlSeconds" {
            settings[key] = json!(value);
        } else {
            settings["ScalingConfiguration"]["SecondsUntilAutoPause"] = json!(value);
        }
    }
    let max_capacity = text(input, "ScalingConfiguration.MaxCapacity")
        .map(|value| {
            value
                .parse::<f64>()
                .ok()
                .filter(|value| (1.0..=64.0).contains(value) && (value * 2.0).fract() == 0.0)
                .ok_or_else(|| invalid("MaxCapacity must be from 1 to 64 in steps of 0.5"))
        })
        .transpose()?
        .unwrap_or(16.0);
    settings["ScalingConfiguration"]["MaxCapacity"] = json!(max_capacity);
    Ok(settings)
}

pub(super) fn filter(input: &Value, docs: &mut Vec<Value>) -> Result<(), Error> {
    for filter in members(input, "Filters")?.into_values() {
        let name = required(&filter, "Name")?;
        if !matches!(
            name,
            "root-db-cluster-identifier" | "source-branch" | "status"
        ) {
            return Err(invalid(format!("Unsupported filter: {name}")));
        }
        let values = members(&filter, "Values")?;
        if values.is_empty() || values.len() > 100 {
            return Err(invalid("Each filter must contain from 1 to 100 values"));
        }
        let values = values
            .values()
            .map(|value| required(value, "Value"))
            .collect::<Result<Vec<_>, _>>()?;
        docs.retain(|doc| {
            values.iter().any(|value| match name {
                "root-db-cluster-identifier" => text(doc, "RootArn")
                    .is_some_and(|arn| arn == *value || arn.rsplit(':').next() == Some(*value)),
                "source-branch" => text(&doc["Local"], "SourceBranchName")
                    .is_some_and(|name| name == *value || text(doc, "SourceArn") == Some(*value)),
                "status" => text(doc, "Status") == Some(*value),
                _ => false,
            })
        });
    }
    Ok(())
}
