use super::*;

fn defaults() -> Value {
    json!({"healthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":3,
        "numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"},
        "requestPolicy":{"headerContentType":"text/plain; charset=UTF-8"}})
}

fn overlay(result: &mut Value, policy: &Value) -> Result<(), Error> {
    let fields = policy
        .as_object()
        .ok_or_else(|| invalid("DeliveryPolicy must be an object"))?;
    for (key, value) in fields {
        if key == "throttlePolicy" {
            if value.as_object().is_none_or(|fields| fields.len() != 1)
                || value["maxReceivesPerSecond"]
                    .as_u64()
                    .is_none_or(|rate| rate == 0 || rate > i32::MAX as u64)
            {
                return Err(invalid("maxReceivesPerSecond must be a positive integer"));
            }
            result[key] = value.clone();
            continue;
        }
        let destination = result
            .get_mut(key)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| invalid("Invalid DeliveryPolicy field"))?;
        for (field, value) in value
            .as_object()
            .ok_or_else(|| invalid("Invalid DeliveryPolicy setting"))?
        {
            if !destination.contains_key(field) {
                return Err(invalid("Invalid DeliveryPolicy setting"));
            }
            destination.insert(field.clone(), value.clone());
        }
    }
    let retry = &result["healthyRetryPolicy"];
    for key in [
        "minDelayTarget",
        "maxDelayTarget",
        "numRetries",
        "numMaxDelayRetries",
        "numNoDelayRetries",
        "numMinDelayRetries",
    ] {
        let maximum = if key.ends_with("Target") { 3600 } else { 100 };
        if retry[key]
            .as_u64()
            .is_none_or(|value| value > maximum || (key.ends_with("Target") && value == 0))
        {
            return Err(invalid("Invalid HTTP retry limit"));
        }
    }
    if retry["minDelayTarget"].as_u64() > retry["maxDelayTarget"].as_u64()
        || [
            "numMaxDelayRetries",
            "numNoDelayRetries",
            "numMinDelayRetries",
        ]
        .iter()
        .map(|key| retry[*key].as_u64().unwrap())
        .sum::<u64>()
            > retry["numRetries"].as_u64().unwrap()
        || !matches!(
            retry["backoffFunction"].as_str(),
            Some("linear" | "arithmetic" | "geometric" | "exponential")
        )
    {
        return Err(invalid("Invalid HTTP retry policy"));
    }
    if !matches!(
        result["requestPolicy"]["headerContentType"].as_str(),
        Some(
            "text/plain; charset=UTF-8"
                | "application/json"
                | "text/plain"
                | "application/xml"
                | "text/xml"
                | "application/octet-stream"
                | "text/css"
                | "text/csv"
                | "text/html"
                | "application/atom+xml"
                | "application/soap+xml"
                | "application/x-www-form-urlencoded"
                | "application/xhtml+xml"
        )
    ) {
        return Err(invalid("Unsupported HTTP headerContentType"));
    }
    let total = (0..retry["numRetries"].as_u64().unwrap())
        .map(|attempt| delay(retry, attempt))
        .sum::<f64>();
    if total > 3600.0 {
        return Err(invalid("HTTP retry duration cannot exceed 3600 seconds"));
    }
    Ok(())
}

pub(super) fn delay(retry: &Value, attempt: u64) -> f64 {
    let min = retry["minDelayTarget"].as_f64().unwrap();
    let max = retry["maxDelayTarget"].as_f64().unwrap();
    let immediate = retry["numNoDelayRetries"].as_u64().unwrap();
    let fixed = retry["numMinDelayRetries"].as_u64().unwrap();
    let total = retry["numRetries"].as_u64().unwrap();
    let last = retry["numMaxDelayRetries"].as_u64().unwrap();
    if attempt < immediate {
        return 0.0;
    }
    if attempt < immediate + fixed {
        return min;
    }
    if attempt >= total - last {
        return max;
    }
    let index = (attempt - immediate - fixed) as f64;
    let length = (total - immediate - fixed - last).saturating_sub(1).max(1) as f64;
    match retry["backoffFunction"].as_str().unwrap() {
        "exponential" => (min * 2_f64.powf(index)).min(max),
        "arithmetic" => min + (max - min) * index * (index + 1.0) / (length * (length + 1.0)),
        "geometric" if min > 0.0 => min * (max / min).powf(index / length),
        _ => min + (max - min) * index / length,
    }
}

pub(in crate::sns) fn topic_policy(value: &str) -> Result<(), Error> {
    effective(
        &json!({"Attributes":{"DeliveryPolicy":value}}),
        &json!({"Attributes":{}}),
    )
    .map(|_| ())
}
pub(in crate::sns) fn subscription_policy(value: &str) -> Result<(), Error> {
    let mut result = defaults();
    overlay(&mut result, &parse_json(value)?)
}
pub(in crate::sns) fn effective(topic: &Value, subscription: &Value) -> Result<Value, Error> {
    let mut result = defaults();
    let mut disabled = false;
    if let Some(value) = topic["Attributes"]["DeliveryPolicy"].as_str() {
        let policy = parse_json(value)?;
        if policy
            .as_object()
            .is_none_or(|fields| fields.keys().any(|key| key != "http"))
        {
            return Err(invalid("DeliveryPolicy supports only http"));
        }
        if let Some(http) = policy.get("http") {
            let fields = http
                .as_object()
                .ok_or_else(|| invalid("Invalid http DeliveryPolicy"))?;
            let mut mapped = json!({});
            for (key, value) in fields {
                match key.as_str() {
                    "defaultHealthyRetryPolicy" => mapped["healthyRetryPolicy"] = value.clone(),
                    "defaultRequestPolicy" => mapped["requestPolicy"] = value.clone(),
                    "disableSubscriptionOverrides" => {
                        disabled = value.as_bool().ok_or_else(|| {
                            invalid("disableSubscriptionOverrides must be boolean")
                        })?
                    }
                    "defaultThrottlePolicy" => mapped["throttlePolicy"] = value.clone(),
                    _ => return Err(invalid("Invalid topic DeliveryPolicy field")),
                }
            }
            overlay(&mut result, &mapped)?;
        }
    }
    if !disabled && let Some(value) = subscription["Attributes"]["DeliveryPolicy"].as_str() {
        overlay(&mut result, &parse_json(value)?)?;
    }
    if subscription["Attributes"]["RawMessageDelivery"] != "true"
        && !matches!(
            result["requestPolicy"]["headerContentType"].as_str(),
            Some("text/plain; charset=UTF-8" | "text/plain" | "application/json")
        )
    {
        return Err(invalid(
            "Non-raw HTTP delivery supports text/plain or application/json",
        ));
    }
    Ok(result)
}
