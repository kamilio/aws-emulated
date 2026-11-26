use super::*;

pub(super) fn validate(container: &Value) -> Result<(), Error> {
    let Some(policy) = container.get("restartPolicy") else {
        return Ok(());
    };
    if !policy["enabled"].is_boolean() {
        return Err(invalid("restartPolicy.enabled must be boolean"));
    }
    if policy.get("restartAttemptPeriod").is_some_and(|value| {
        !value
            .as_u64()
            .is_some_and(|seconds| (60..=1800).contains(&seconds))
    }) {
        return Err(invalid(
            "restartAttemptPeriod must be between 60 and 1800 seconds",
        ));
    }
    if policy.get("ignoredExitCodes").is_some_and(|value| {
        !value.as_array().is_some_and(|codes| {
            codes.len() <= 50
                && codes
                    .iter()
                    .all(|code| code.as_i64().is_some_and(|n| i32::try_from(n).is_ok()))
        })
    }) {
        return Err(invalid(
            "ignoredExitCodes must contain at most 50 integer exit codes",
        ));
    }
    Ok(())
}

pub(super) fn eligible(container: &Value, native: &Value) -> bool {
    let policy = &container["restartPolicy"];
    if policy["enabled"] != true || native["State"]["Status"] != "exited" {
        return false;
    }
    if policy["ignoredExitCodes"]
        .as_array()
        .is_some_and(|codes| codes.contains(&native["State"]["ExitCode"]))
    {
        return false;
    }
    let Some(started) = dependencies::started_at(native) else {
        return false;
    };
    let Some(finished) = native["State"]["FinishedAt"]
        .as_str()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
    else {
        return false;
    };
    let finished = finished.timestamp() as f64 + finished.timestamp_subsec_nanos() as f64 / 1e9;
    // Use native running time, not the delay before the emulator observed exit.
    finished - started >= policy["restartAttemptPeriod"].as_u64().unwrap_or(300) as f64
}
