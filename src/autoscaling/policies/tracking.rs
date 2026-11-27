#![cfg(feature = "cloudwatch")]
use super::*;

pub(super) fn configuration(input: &Value) -> Result<Value, Error> {
    let input = Value::Object(
        input
            .as_object()
            .expect("request")
            .iter()
            .filter_map(|(k, v)| {
                k.strip_prefix("TargetTrackingConfiguration.")
                    .map(|k| (k.to_owned(), v.clone()))
            })
            .collect(),
    );
    // AWS Query keeps these nested structures flat on the wire.
    let target = number(&input, "TargetValue")?;
    if !(8.51592e-12..=1.174271e17).contains(&target) {
        return Err(invalid("TargetValue is outside the supported range"));
    }
    let mut configuration =
        json!({"TargetValue":target,"DisableScaleIn":boolean(&input,"DisableScaleIn",false)?});
    for prefix in [
        "PredefinedMetricSpecification",
        "CustomizedMetricSpecification",
    ] {
        let mut metric = json!({});
        for (key, value) in input.as_object().expect("configuration") {
            if let Some(key) = key.strip_prefix(&format!("{prefix}.")) {
                if key.starts_with("Metrics.") {
                    return Err(Error::unsupported("Target tracking metric math"));
                }
                if key.starts_with("Dimensions.") {
                    continue;
                }
                metric[key] = value.clone();
            }
        }
        if metric.as_object().is_some_and(|m| !m.is_empty()) {
            if prefix == "CustomizedMetricSpecification" {
                metric["Dimensions"] = json!(members(&input, &format!("{prefix}.Dimensions")));
                if let Some(value) = metric["Period"].as_str() {
                    metric["Period"] = json!(
                        value
                            .parse::<u32>()
                            .map_err(|_| invalid("Invalid metric Period"))?
                    );
                }
            }
            configuration[prefix] = metric;
        }
    }
    for key in input.as_object().expect("configuration").keys() {
        if !matches!(key.as_str(), "TargetValue" | "DisableScaleIn")
            && !key.starts_with("PredefinedMetricSpecification.")
            && !key.starts_with("CustomizedMetricSpecification.")
        {
            return Err(invalid("Invalid TargetTrackingConfiguration field"));
        }
    }
    if configuration.get("PredefinedMetricSpecification").is_some()
        == configuration.get("CustomizedMetricSpecification").is_some()
    {
        return Err(invalid(
            "Specify exactly one predefined or customized metric",
        ));
    }
    Ok(configuration)
}
