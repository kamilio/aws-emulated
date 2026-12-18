use super::*;

pub(super) fn submit(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "SubmitAttachmentStateChanges" {
        return submit_attachments(db, ctx, cluster, input);
    }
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
            for (id, status) in attachment_reports(ctx, cluster, reports, false)? {
                let index =
                    attachment_index(&task, &id).ok_or_else(|| invalid("Attachment not found"))?;
                update_attachment(&mut task, index, status);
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
        state_event(db, ctx, task, true)?;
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

fn attachment_reports<'a>(
    ctx: &Context,
    cluster: &str,
    reports: &'a Value,
    required_batch: bool,
) -> Result<Vec<(String, &'a str)>, Error> {
    let reports = reports
        .as_array()
        .ok_or_else(|| invalid("Invalid attachments"))?;
    if reports.len() > 10 || (required_batch && reports.is_empty()) {
        return Err(invalid("Expected between 1 and 10 attachments"));
    }
    let mut ids = BTreeSet::new();
    let mut result = Vec::new();
    for report in reports {
        optional_string(report, "reason", 1024)?;
        let reference = required(report, "attachmentArn")?;
        let name = if reference.starts_with("arn:") {
            resource_name(ctx, "attachment", reference)
                .ok_or_else(|| invalid("Invalid attachment ARN"))?
        } else {
            reference
        };
        let id = if let Some((owner, id)) = name.split_once('/') {
            if Some(owner) != cluster.rsplit('/').next() {
                return Err(invalid("Invalid attachment cluster"));
            }
            id
        } else {
            name
        };
        let status = required(report, "status")?;
        if id.is_empty()
            || id.contains('/')
            || !ids.insert(id.to_owned())
            || !matches!(status, "ATTACHED" | "DETACHED")
        {
            return Err(invalid("Invalid attachment state change"));
        }
        result.push((id.to_owned(), status));
    }
    Ok(result)
}

fn attachment_index(owner: &Value, id: &str) -> Option<usize> {
    owner["attachments"].as_array()?.iter().position(|item| {
        item["id"] == id
            || item["attachmentArn"]
                .as_str()
                .is_some_and(|arn| arn.rsplit('/').next() == Some(id))
    })
}

fn update_attachment(owner: &mut Value, index: usize, status: &str) {
    if owner["lastStatus"] == "STOPPED" || owner["status"] == "INACTIVE" {
        return;
    }
    let attachment = &mut owner["attachments"][index];
    if !matches!(attachment["status"].as_str(), Some("DETACHED" | "DELETED")) {
        attachment["status"] = json!(status);
    }
}

fn submit_attachments(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    input: &Value,
) -> Result<Value, Error> {
    let reports = attachment_reports(ctx, cluster, &input["attachments"], true)?;
    let ids = json!(reports.iter().map(|(id, _)| id).collect::<Vec<_>>());
    let mut stmt = db.prepare("WITH owners AS (
        SELECT document,1 AS task FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3
        UNION ALL
        SELECT document,0 AS task FROM ecs_container_instances WHERE account=?1 AND region=?2 AND cluster=?3
    ) SELECT document,task FROM owners WHERE EXISTS (
        SELECT 1 FROM json_each(document,'$.attachments') AS attachment, json_each(?4) AS report
        WHERE json_extract(attachment.value,'$.id')=report.value
           OR json_extract(attachment.value,'$.attachmentArn')=report.value
           OR substr(json_extract(attachment.value,'$.attachmentArn'),-length(report.value)-1)='/' || report.value
    )")?;
    let rows = stmt.query_map(
        params![ctx.account, ctx.region, cluster, ids.to_string()],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
    )?;
    let mut owners = Vec::new();
    let mut matches = vec![0; reports.len()];
    for row in rows {
        let (document, task) = row?;
        let mut document: Value = serde_json::from_str(&document)?;
        let previous = document.clone();
        for (report, (id, status)) in reports.iter().enumerate() {
            if let Some(index) = attachment_index(&document, id) {
                matches[report] += 1;
                update_attachment(&mut document, index, status);
            }
        }
        owners.push((previous, document, task));
    }
    if matches.iter().any(|count| *count != 1) {
        return Err(invalid("Attachment not found or ambiguous"));
    }
    for (previous, mut owner, task) in owners {
        if previous == owner {
            continue;
        }
        owner["version"] = json!(previous["version"].as_u64().unwrap_or(0) + 1);
        if task {
            runtime::save_task(db, &owner)?;
        } else {
            instances::save(db, ctx, &owner)?;
            owner["clusterArn"] = json!(cluster);
        }
        state_event(db, ctx, owner, task)?;
    }
    Ok(json!({"acknowledgment":"ACK"}))
}

pub(super) fn state_event(
    db: &Connection,
    ctx: &Context,
    mut owner: Value,
    task: bool,
) -> Result<(), Error> {
    for field in [
        "createdAt",
        "startedAt",
        "stoppingAt",
        "stoppedAt",
        "pullStartedAt",
        "pullStoppedAt",
        "executionStoppedAt",
        "registeredAt",
    ] {
        if let Some(seconds) = owner[field].as_f64()
            && let Some(time) =
                chrono::DateTime::from_timestamp_millis((seconds * 1000.0).round() as i64)
        {
            owner[field] = json!(time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        }
    }
    owner.as_object_mut().unwrap().remove("tags");
    let kind = if task {
        "ECS Task State Change"
    } else {
        "ECS Container Instance State Change"
    };
    let resource = owner[if task {
        "taskArn"
    } else {
        "containerInstanceArn"
    }]
    .clone();
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"source":"aws.ecs",
        "detail-type":kind,"account":ctx.account,"region":ctx.region,
        "time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "resources":[resource],"detail":owner});
    db.execute(
        "INSERT INTO ecs_deployment_events(account,region,document,available) VALUES(?1,?2,?3,0)",
        params![ctx.account, ctx.region, event.to_string()],
    )?;
    Ok(())
}
