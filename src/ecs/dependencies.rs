use super::*;

pub(super) fn validate_timeouts(container: &Value) -> Result<(), Error> {
    for field in ["startTimeout", "stopTimeout"] {
        if container
            .get(field)
            .is_some_and(|v| !v.as_u64().is_some_and(|v| v <= i32::MAX as u64))
        {
            return Err(invalid(format!("Invalid container {field}")));
        }
    }
    Ok(())
}

pub(super) fn order(containers: &[Value]) -> Result<Vec<usize>, Error> {
    let names = containers
        .iter()
        .map(|v| required(v, "name"))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let mut completed = BTreeSet::new();
    let mut order = Vec::new();
    loop {
        let before = completed.len();
        for (index, container) in containers.iter().enumerate() {
            let dependencies = container.get("dependsOn").map_or(Ok(&[][..]), |v| {
                v.as_array()
                    .map(Vec::as_slice)
                    .ok_or_else(|| invalid("Invalid container dependencies"))
            })?;
            for dep in dependencies {
                let name = required(dep, "containerName")?;
                if !names.contains(name)
                    || !matches!(
                        required(dep, "condition")?,
                        "START" | "COMPLETE" | "SUCCESS" | "HEALTHY"
                    )
                {
                    return Err(invalid("Invalid container dependency"));
                }
                let target = containers
                    .iter()
                    .find(|c| c["name"] == name)
                    .expect("validated dependency");
                if matches!(dep["condition"].as_str(), Some("COMPLETE" | "SUCCESS"))
                    && target["essential"] == true
                {
                    return Err(invalid(
                        "Completion dependencies must reference nonessential containers",
                    ));
                }
                if dep["condition"] == "HEALTHY" && target.get("healthCheck").is_none() {
                    return Err(invalid(
                        "HEALTHY dependencies require a container health check",
                    ));
                }
            }
            let sources = container["volumesFrom"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            for source in sources {
                if !names.contains(required(source, "sourceContainer")?) {
                    return Err(invalid("Invalid volumesFrom source container"));
                }
            }
            if !completed.contains(required(container, "name")?)
                && sources
                    .iter()
                    .all(|v| completed.contains(v["sourceContainer"].as_str().unwrap_or_default()))
                && dependencies
                    .iter()
                    .all(|v| completed.contains(v["containerName"].as_str().unwrap_or_default()))
            {
                completed.insert(required(container, "name")?.to_owned());
                order.push(index);
            }
        }
        if completed.len() == containers.len() {
            break;
        }
        if completed.len() == before {
            return Err(invalid("Container dependencies contain a cycle"));
        }
    }
    Ok(order)
}

pub(super) fn started_at(state: &Value) -> Option<f64> {
    let time = chrono::DateTime::parse_from_rfc3339(state["State"]["StartedAt"].as_str()?).ok()?;
    (time.timestamp() > 0)
        .then(|| time.timestamp() as f64 + time.timestamp_subsec_nanos() as f64 / 1e9)
}

pub(super) fn ready(
    index: usize,
    definitions: &[Value],
    states: &[Option<Value>],
) -> Result<bool, Error> {
    let mut ready = true;
    for source in definitions[index]["volumesFrom"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let source = definitions
            .iter()
            .position(|v| v["name"] == source["sourceContainer"])
            .expect("validated volume source");
        ready &= states[source].is_some();
    }
    for dependency in definitions[index]["dependsOn"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let name = required(dependency, "containerName")?;
        let source = definitions
            .iter()
            .position(|v| v["name"] == name)
            .expect("validated dependency");
        let Some(state) = &states[source] else {
            ready = false;
            continue;
        };
        let condition = required(dependency, "condition")?;
        let exited = state["State"]["Status"] == "exited";
        if condition == "SUCCESS" && exited && state["State"]["ExitCode"] != 0 {
            return Err(Error::new(
                "TaskDependencyFailed",
                format!(
                    "Container {} requires {name} to exit successfully",
                    required(&definitions[index], "name")?
                ),
            ));
        }
        // Match the ECS agent: the dependency's startTimeout starts when that
        // container starts, and no longer applies once the dependent is created.
        if states[index].is_none()
            && !exited
            && condition != "START"
            && let Some(timeout) = definitions[source]["startTimeout"]
                .as_u64()
                .filter(|v| *v > 0)
            && started_at(state).is_some_and(|time| now() >= time + timeout as f64)
        {
            return Err(Error::new(
                "TaskDependencyFailed",
                format!(
                    "Container {} timed out waiting for {name} ({condition})",
                    required(&definitions[index], "name")?
                ),
            ));
        }
        ready &= match condition {
            "START" => state["State"]["Running"] == true || exited,
            "COMPLETE" => exited,
            "SUCCESS" => exited && state["State"]["ExitCode"] == 0,
            "HEALTHY" => health::container_status(&definitions[source], state) == "HEALTHY",
            _ => unreachable!("validated dependency"),
        };
    }
    Ok(ready)
}

// A dependency remains alive until all containers using it have exited.
pub(super) fn can_stop(index: usize, definitions: &[Value], states: &[Option<Value>]) -> bool {
    definitions.iter().zip(states).all(|(container, state)| {
        let uses = container["dependsOn"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| v["containerName"] == definitions[index]["name"])
            || container["volumesFrom"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|v| v["sourceContainer"] == definitions[index]["name"]);
        !uses || state.as_ref().is_none_or(|v| v["State"]["Running"] != true)
    })
}
