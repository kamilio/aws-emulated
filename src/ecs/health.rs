use super::*;

pub(super) const FAILED: &str = "Task failed container health checks";

pub(super) fn validate(container: &Value) -> Result<(), Error> {
    let Some(check) = container.get("healthCheck") else {
        return Ok(());
    };
    let command = check["command"]
        .as_array()
        .filter(|v| v.len() >= 2 && v.len() <= 1000)
        .ok_or_else(|| invalid("Health check requires a command"))?;
    if !matches!(command[0].as_str(), Some("CMD" | "CMD-SHELL"))
        || command
            .iter()
            .any(|v| v.as_str().is_none_or(|v| v.contains('\0')))
        || command[1] == ""
    {
        return Err(invalid("Invalid health check command"));
    }
    for (field, min, max) in [
        ("interval", 5, 300),
        ("timeout", 2, 60),
        ("retries", 1, 10),
        ("startPeriod", 0, 300),
    ] {
        if check
            .get(field)
            .is_some_and(|v| !v.as_u64().is_some_and(|v| (min..=max).contains(&v)))
        {
            return Err(invalid(format!("Invalid health check {field}")));
        }
    }
    Ok(())
}

pub(super) fn docker(check: &Value) -> Value {
    json!({"Test":check["command"],
        "Interval":check["interval"].as_u64().unwrap_or(30)*1_000_000_000,
        "Timeout":check["timeout"].as_u64().unwrap_or(5)*1_000_000_000,
        "Retries":check["retries"].as_u64().unwrap_or(3),
        "StartPeriod":check["startPeriod"].as_u64().unwrap_or(0)*1_000_000_000})
}

pub(super) fn monitored(container: &Value) -> bool {
    container["essential"] == true && container.get("healthCheck").is_some()
}

pub(super) fn container_status(definition: &Value, native: &Value) -> &'static str {
    if definition.get("healthCheck").is_none() {
        return "UNKNOWN";
    }
    match native["State"]["Health"]["Status"].as_str() {
        Some("healthy") => "HEALTHY",
        Some("unhealthy") => "UNHEALTHY",
        _ => "UNKNOWN",
    }
}

pub(super) fn task_status(definitions: &[Value], containers: &[Value]) -> &'static str {
    let mut checked = false;
    let mut unknown = false;
    for (definition, container) in definitions.iter().zip(containers) {
        if monitored(definition) {
            checked = true;
            match container["healthStatus"].as_str() {
                Some("UNHEALTHY") => return "UNHEALTHY",
                Some("HEALTHY") => {}
                _ => unknown = true,
            }
        }
    }
    if checked && !unknown {
        "HEALTHY"
    } else {
        "UNKNOWN"
    }
}
