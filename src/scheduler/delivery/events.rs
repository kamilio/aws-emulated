use super::*;

pub(super) fn validate(ctx: &Context, target: &Value) -> Result<(), Error> {
    if target.get("EventBridgeParameters").is_some() {
        return Err(invalid(
            "PutEvents entries belong in universal target Input",
        ));
    }
    let input: Value = serde_json::from_str(required(target, "Input")?)
        .map_err(|_| invalid("Expected a PutEvents request"))?;
    if input.as_object().is_none_or(|m| {
        m.keys()
            .any(|k| !matches!(k.as_str(), "Entries" | "EndpointId"))
    }) {
        return Err(invalid("Invalid PutEvents request fields"));
    }
    if let Some(endpoint) = input.get("EndpointId") {
        let label =
            |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
        if !endpoint.as_str().is_some_and(|s| {
            s.len() <= 50 && s.split_once('.').is_some_and(|(a, b)| label(a) && label(b))
        }) {
            return Err(invalid("Invalid PutEvents EndpointId"));
        }
    }
    let entries = input["Entries"]
        .as_array()
        .filter(|a| (1..=10).contains(&a.len()))
        .ok_or_else(|| invalid("PutEvents requires 1 to 10 entries"))?;
    for entry in entries {
        if entry.as_object().is_none_or(|m| {
            m.keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "Source"
                        | "DetailType"
                        | "Detail"
                        | "EventBusName"
                        | "Resources"
                        | "TraceHeader"
                        | "Time"
                )
            })
        }) {
            return Err(invalid("Invalid PutEvents entry fields"));
        }
        let source = required(entry, "Source")?;
        if source.starts_with("aws.") {
            return Err(invalid("Custom events cannot use AWS service sources"));
        }
        required(entry, "DetailType")?;
        if !serde_json::from_str::<Value>(required(entry, "Detail")?).is_ok_and(|v| v.is_object()) {
            return Err(invalid("PutEvents Detail must encode a JSON object"));
        }
        if entry.get("EventBusName").is_some() {
            let bus = required(entry, "EventBusName")?;
            let prefix = format!(
                "arn:{}:events:{}:{}:event-bus/",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let name = bus.strip_prefix(&prefix).unwrap_or(bus);
            if name.is_empty()
                || name.len() > 256
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
            {
                return Err(invalid("Expected a local event bus name or ARN"));
            }
        }
        if entry
            .get("Resources")
            .is_some_and(|v| v.as_array().is_none_or(|a| !a.iter().all(Value::is_string)))
        {
            return Err(invalid("PutEvents Resources must be strings"));
        }
        if entry
            .get("TraceHeader")
            .is_some_and(|v| v.as_str().is_none_or(|s| !(1..=500).contains(&s.len())))
        {
            return Err(invalid("Invalid PutEvents TraceHeader"));
        }
        if let Some(time) = entry.get("Time")
            && !time.as_f64().is_some_and(f64::is_finite)
            && !time.as_str().is_some_and(|s| {
                s == "<aws.scheduler.scheduled-time>" || DateTime::parse_from_rfc3339(s).is_ok()
            })
        {
            return Err(invalid("Invalid PutEvents Time"));
        }
    }
    Ok(())
}

pub(super) fn expand(request: &mut Value, context: &[(&str, &str)]) -> Result<(), Error> {
    for entry in request["Entries"]
        .as_array_mut()
        .ok_or_else(|| invalid("Missing PutEvents Entries"))?
    {
        // Terraform may escape the context tokens inside the encoded Detail document.
        entry["Detail"] = json!(substitute(required(entry, "Detail")?, context));
        if let Some(time) = entry["Time"].as_str() {
            let time = DateTime::parse_from_rfc3339(time)
                .map_err(|_| invalid("Invalid PutEvents Time"))?;
            entry["Time"] = json!(time.timestamp_millis() as f64 / 1000.);
        }
    }
    Ok(())
}

#[cfg(any(feature = "discovery", feature = "eventbridge"))]
pub(super) fn check(response: &Value) -> Result<(), Error> {
    if response["FailedEntryCount"].as_u64().unwrap_or(0) > 0 {
        let failure = response["Entries"]
            .as_array()
            .and_then(|a| a.iter().find(|v| v.get("ErrorCode").is_some()))
            .ok_or_else(|| Error::internal("Missing PutEvents failure details"))?;
        return Err(Error::new(
            required(failure, "ErrorCode")?,
            required(failure, "ErrorMessage")?,
        ));
    }
    Ok(())
}
