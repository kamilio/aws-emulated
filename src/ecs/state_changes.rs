use super::*;

pub(super) fn submit(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut task = runtime::load_task(db, ctx, cluster, required(input, "task")?)?;
    let saved: String = db.query_row(
        "SELECT internal FROM ecs_tasks WHERE arn=?1",
        [required(&task, "taskArn")?],
        |r| r.get(0),
    )?;
    let mut internal: Value = serde_json::from_str(&saved)?;
    if internal["external"] != true {
        return Err(invalid(
            "State changes require an external container instance task",
        ));
    }
    let previous = task.clone();
    if action == "SubmitContainerStateChange" {
        container(&mut task, input)?;
    } else {
        if let Some(status) = input.get("status") {
            status_value(status)?;
        }
        optional_string(input, "reason", 1024)?;
        for field in ["pullStartedAt", "pullStoppedAt", "executionStoppedAt"] {
            if let Some(value) = input.get(field) {
                if !value.as_f64().is_some_and(|v| v.is_finite() && v >= 0.0) {
                    return Err(invalid(format!("Invalid {field}")));
                }
                task[field] = value.clone();
            }
        }
        if let Some(reports) = input.get("containers") {
            let mut names = BTreeSet::new();
            for report in reports
                .as_array()
                .ok_or_else(|| invalid("Invalid containers"))?
            {
                if !names.insert(required(report, "containerName")?) {
                    return Err(invalid("Duplicate container state change"));
                }
                container(&mut task, report)?;
            }
        }
        if let Some(reports) = input.get("attachments") {
            let mut ids = BTreeSet::new();
            for report in reports
                .as_array()
                .ok_or_else(|| invalid("Invalid attachments"))?
            {
                let id = required(report, "attachmentArn")?;
                let status = required(report, "status")?;
                if !ids.insert(id) || !matches!(status, "ATTACHED" | "DETACHED") {
                    return Err(invalid("Invalid attachment state change"));
                }
                let attachment = task["attachments"]
                    .as_array_mut()
                    .and_then(|items| {
                        items
                            .iter_mut()
                            .find(|item| item["id"] == id || item["attachmentArn"] == id)
                    })
                    .ok_or_else(|| invalid("Attachment not found"))?;
                attachment["status"] = json!(status);
            }
        }
        if let Some(status) = input["status"].as_str() {
            if task["lastStatus"] != "STOPPED"
                && (task["desiredStatus"] != "STOPPED" || status == "STOPPED")
            {
                task["lastStatus"] = json!(status);
                if status == "RUNNING" && task.get("startedAt").is_none() {
                    task["startedAt"] = json!(now());
                }
                if status == "STOPPED" {
                    task["desiredStatus"] = json!("STOPPED");
                    task["stoppedAt"] = json!(now());
                    if task.get("executionStoppedAt").is_none() {
                        task["executionStoppedAt"] = task["stoppedAt"].clone();
                    }
                    if task.get("stopCode").is_none() {
                        task["stopCode"] = json!("EssentialContainerExited");
                    }
                    if let Some(reason) = input.get("reason") {
                        task["stoppedReason"] = reason.clone();
                    }
                    for container in task["containers"].as_array_mut().expect("task containers") {
                        container["lastStatus"] = json!("STOPPED");
                    }
                }
            }
        }
    }
    // Validate the entire report before ignoring a late report for a terminal task.
    if previous["lastStatus"] == "STOPPED" {
        return Ok(json!({"acknowledgment":"ACK"}));
    }
    if task != previous {
        task["version"] = json!(previous["version"].as_u64().unwrap_or(0) + 1);
        runtime::save_task(db, &task)?;
        if task["lastStatus"] == "STOPPED" {
            internal["cleaned"] = json!(true);
            db.execute(
                "UPDATE ecs_tasks SET internal=?1 WHERE arn=?2",
                params![internal.to_string(), required(&task, "taskArn")?],
            )?;
        }
        for field in [
            "createdAt",
            "startedAt",
            "stoppingAt",
            "stoppedAt",
            "pullStartedAt",
            "pullStoppedAt",
            "executionStoppedAt",
        ] {
            if let Some(seconds) = task[field].as_f64()
                && let Some(time) =
                    chrono::DateTime::from_timestamp_millis((seconds * 1000.0).round() as i64)
            {
                task[field] = json!(time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
            }
        }
        task.as_object_mut().unwrap().remove("tags");
        let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"source":"aws.ecs",
            "detail-type":"ECS Task State Change","account":ctx.account,"region":ctx.region,
            "time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "resources":[task["taskArn"]],"detail":task});
        db.execute("INSERT INTO ecs_deployment_events(account,region,document,available) VALUES(?1,?2,?3,0)", params![ctx.account,ctx.region,event.to_string()])?;
    }
    Ok(json!({"acknowledgment":"ACK"}))
}

fn status_value(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| matches!(*s, "RUNNING" | "STOPPED"))
        .ok_or_else(|| invalid("Status must be RUNNING or STOPPED"))
}

fn optional_string(input: &Value, field: &str, max: usize) -> Result<(), Error> {
    if input
        .get(field)
        .is_some_and(|v| !v.as_str().is_some_and(|s| s.len() <= max))
    {
        return Err(invalid(format!("Invalid {field}")));
    }
    Ok(())
}

fn container(task: &mut Value, input: &Value) -> Result<(), Error> {
    let name = required(input, "containerName")?;
    let status = status_value(&input["status"])?;
    optional_string(input, "reason", 1024)?;
    optional_string(input, "runtimeId", 1024)?;
    optional_string(input, "imageDigest", 1024)?;
    if input
        .get("exitCode")
        .is_some_and(|v| !v.as_i64().is_some_and(|v| i32::try_from(v).is_ok()))
    {
        return Err(invalid("Invalid exitCode"));
    }
    if let Some(bindings) = input.get("networkBindings") {
        for binding in bindings
            .as_array()
            .ok_or_else(|| invalid("Invalid networkBindings"))?
        {
            for field in ["containerPort", "hostPort"] {
                if !binding[field].as_u64().is_some_and(|v| v <= 65535) {
                    return Err(invalid("Invalid network binding port"));
                }
            }
            optional_string(binding, "bindIP", 255)?;
            if binding
                .get("protocol")
                .is_some_and(|v| !matches!(v.as_str(), Some("tcp" | "udp")))
            {
                return Err(invalid("Invalid network binding protocol"));
            }
        }
    }
    let stopping = task["desiredStatus"] == "STOPPED";
    let container = task["containers"]
        .as_array_mut()
        .and_then(|items| items.iter_mut().find(|item| item["name"] == name))
        .ok_or_else(|| invalid("Container not found"))?;
    if container["lastStatus"] == "STOPPED" || (stopping && status != "STOPPED") {
        return Ok(());
    }
    container["lastStatus"] = json!(status);
    for field in [
        "reason",
        "runtimeId",
        "imageDigest",
        "exitCode",
        "networkBindings",
    ] {
        if let Some(value) = input.get(field) {
            container[field] = value.clone();
        }
    }
    Ok(())
}
