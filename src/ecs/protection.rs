use super::*;

pub(super) fn enabled(internal: &Value, at: f64) -> bool {
    internal["protectionUntil"]
        .as_f64()
        .is_some_and(|expiry| expiry > at)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let update = action == "UpdateTaskProtection";
    let references = match input.get("tasks") {
        Some(value) => strings(value, if update { 10 } else { 100 })?,
        None if !update => vec![],
        None => return Err(invalid("tasks is required")),
    };
    let at = now();
    let requested = if update {
        let enabled = input["protectionEnabled"]
            .as_bool()
            .ok_or_else(|| invalid("protectionEnabled is required and must be a boolean"))?;
        let minutes = input.get("expiresInMinutes").map_or(Ok(120), |value| {
            value
                .as_u64()
                .filter(|minutes| (1..=2880).contains(minutes))
                .ok_or_else(|| invalid("expiresInMinutes must be between 1 and 2880"))
        })?;
        enabled.then_some(at + minutes as f64 * 60.0)
    } else {
        None
    };
    let cluster = cluster(db, ctx, required(input, "cluster")?)?;
    if cluster["status"] != "ACTIVE" {
        return Err(missing_cluster());
    }
    let cluster_arn = required(&cluster, "clusterArn")?;
    let cluster_name = required(&cluster, "clusterName")?;
    let task_prefix = format!("{}/", cluster_arn.replacen(":cluster/", ":task/", 1));
    let account_prefix = format!(
        "{}:task/",
        cluster_arn.split(":cluster/").next().expect("cluster ARN")
    );
    // Validate every supplied ARN before any update: a foreign scope refuses the whole request.
    let mut selected = Vec::new();
    let mut seen = BTreeSet::new();
    for reference in references {
        let id = if reference.starts_with("arn:") {
            let tail = resource_name(ctx, "task", &reference).ok_or_else(|| {
                invalid("Task ARN must belong to the caller's account and region")
            })?;
            if tail.contains('/') {
                tail.strip_prefix(&format!("{cluster_name}/"))
                    .ok_or_else(|| invalid("Task ARN must belong to the requested cluster"))?
            } else {
                tail
            }
        } else {
            &reference
        };
        if id.is_empty() || id.contains('/') {
            return Err(invalid("Invalid task identifier"));
        }
        let task = format!("{task_prefix}{id}");
        let current = arn(ctx, "task", &format!("{cluster_name}/{id}"));
        let task = db.query_row("SELECT arn FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND (arn=?4 OR arn=?5) ORDER BY arn=?4 DESC LIMIT 1",params![ctx.account,ctx.region,cluster_arn,task,current],|r|r.get::<_,String>(0)).optional()?.unwrap_or(task);
        if seen.insert(task.clone()) {
            selected.push((task, reference));
        }
    }
    if !update && selected.is_empty() {
        let mut statement = db.prepare("SELECT arn FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND json_type(internal,'$.serviceArn')='text' ORDER BY arn")?;
        selected = statement
            .query_map(params![ctx.account, ctx.region, cluster_arn], |row| {
                row.get::<_, String>(0)
            })?
            .map(|row| row.map(|arn| (arn.clone(), arn)))
            .collect::<Result<Vec<_>, _>>()?;
    }
    let mut protected = Vec::new();
    let mut failures = Vec::new();
    for (arn, reference) in selected {
        let row: Option<String> = db.query_row(
            "SELECT internal FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND arn=?4",
            params![ctx.account, ctx.region, cluster_arn, arn], |row| row.get(0),
        ).optional()?;
        let Some(saved) = row else {
            let missing = if update {
                format!(
                    "{account_prefix}{}",
                    arn.rsplit('/').next().unwrap_or_default()
                )
            } else if reference.starts_with("arn:") {
                reference
            } else {
                format!("{account_prefix}{reference}")
            };
            failures.push(json!({"arn":missing,"reason":"MISSING"}));
            continue;
        };
        let internal: Value = serde_json::from_str(&saved)?;
        if !internal["serviceArn"].is_string() {
            failures.push(json!({"arn":arn,"reason":"TASK_NOT_VALID"}));
            continue;
        }
        let expiry = if update {
            requested
        } else {
            internal["protectionUntil"]
                .as_f64()
                .filter(|expiry| *expiry > at)
        };
        if internal["protectionUntil"].as_f64() != expiry {
            db.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.protectionUntil',json(?2)),document=json_set(document,'$.version',coalesce(json_extract(document,'$.version'),0)+1) WHERE arn=?1", params![arn, json!(expiry).to_string()])?;
        }
        let mut value = json!({"taskArn":arn,"protectionEnabled":expiry.is_some()});
        if let Some(expiry) = expiry {
            value["expirationDate"] = json!(expiry);
        }
        protected.push(value);
    }
    Ok(json!({"protectedTasks":protected,"failures":failures}))
}
