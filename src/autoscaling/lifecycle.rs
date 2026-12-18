//! Durable lifecycle waits around the existing EC2 launch and terminate runtime.
use super::*;
const LAUNCH: &str = "autoscaling:EC2_INSTANCE_LAUNCHING";
const TERMINATE: &str = "autoscaling:EC2_INSTANCE_TERMINATING";
fn clock() -> i64 {
    chrono::Utc::now().timestamp()
}
fn hook(input: &Value, previous: Option<&Value>) -> Result<Value, Error> {
    let name = required(input, "LifecycleHookName")?;
    if name.len() > 255
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-/".contains(&b))
    {
        return Err(invalid("Invalid LifecycleHookName"));
    }
    let mut hook = previous.cloned().unwrap_or_else(
        || json!({"LifecycleHookName":name,"HeartbeatTimeout":3600,"DefaultResult":"ABANDON"}),
    );
    if input.get("LifecycleTransition").is_some() {
        hook["LifecycleTransition"] = json!(required(input, "LifecycleTransition")?);
    }
    if !matches!(text(&hook, "LifecycleTransition"), LAUNCH | TERMINATE) {
        return Err(Error::unsupported(
            "Lifecycle hooks support EC2 launch and termination transitions only",
        ));
    }
    if input.get("HeartbeatTimeout").is_some() {
        let timeout = integer(input, "HeartbeatTimeout", 3600, 30)?;
        if timeout > 7200 {
            return Err(invalid("HeartbeatTimeout must be 30..7200 seconds"));
        }
        hook["HeartbeatTimeout"] = json!(timeout);
    }
    hook["GlobalTimeout"] = json!((hook["HeartbeatTimeout"].as_i64().unwrap() * 100).min(172800));
    if input.get("DefaultResult").is_some() {
        hook["DefaultResult"] = json!(required(input, "DefaultResult")?);
    }
    if !matches!(text(&hook, "DefaultResult"), "ABANDON" | "CONTINUE") {
        return Err(invalid("DefaultResult must be ABANDON or CONTINUE"));
    }
    for key in ["NotificationTargetARN", "NotificationMetadata", "RoleARN"] {
        if let Some(value) = input.get(key) {
            hook[key] = value.clone();
        }
    }
    let metadata = text(&hook, "NotificationMetadata");
    if (hook.get("NotificationMetadata").is_some() && metadata.is_empty())
        || metadata.len() > 4000
        || !metadata
            .bytes()
            .all(|b| b.is_ascii_graphic() || b" \t\r\n".contains(&b))
    {
        return Err(invalid(
            "NotificationMetadata must be ASCII text up to 4000 characters",
        ));
    }
    Ok(hook)
}
fn event(ctx: &Context, group: &Value, detail: Value, launch: bool) -> Value {
    json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":if launch{"EC2 Instance-launch Lifecycle Action"}else{"EC2 Instance-terminate Lifecycle Action"},"source":"aws.autoscaling","account":ctx.account,"time":chrono::Utc::now().to_rfc3339(),"region":ctx.region,"resources":[group["AutoScalingGroupARN"]],"detail":detail})
}
fn notify(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    hook: &Value,
    detail: Value,
) -> Result<(), Error> {
    let test = detail["Event"] == "autoscaling:TEST_NOTIFICATION";
    let event = event(ctx, group, detail, hook["LifecycleTransition"] == LAUNCH);
    if let Some(target) = hook["NotificationTargetARN"]
        .as_str()
        .filter(|v| !v.is_empty())
    {
        aws_mock::autoscaling_lifecycle::notify(db, ctx, Some(target), &event)?;
    }
    if !test {
        aws_mock::autoscaling_lifecycle::notify(db, ctx, None, &event)?;
    }
    Ok(())
}

fn install(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &mut Value,
    input: &Value,
) -> Result<(), Error> {
    if !internal["lifecycleHooks"].is_object() {
        internal["lifecycleHooks"] = json!({});
    }
    let name = required(input, "LifecycleHookName")?;
    let existing = internal["lifecycleHooks"].get(name);
    if existing.is_none() && internal["lifecycleHooks"].as_object().unwrap().len() >= 50 {
        return Err(Error::new(
            "LimitExceeded",
            "Maximum 50 lifecycle hooks per group",
        ));
    }
    let mut hook = hook(input, existing)?;
    if !text(&hook, "NotificationTargetARN").is_empty() && text(&hook, "RoleARN").is_empty() {
        return Err(invalid("RoleARN is required with a notification target"));
    }
    if let Some(role) = hook["RoleARN"].as_str() {
        let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
        if !role.starts_with(&prefix) || role.len() <= prefix.len() || role.len() > 255 {
            return Err(invalid("RoleARN must identify a local account role"));
        }
    }
    hook["AutoScalingGroupName"] = group["AutoScalingGroupName"].clone();
    if hook["NotificationTargetARN"]
        .as_str()
        .is_some_and(|v| !v.is_empty())
    {
        let detail = json!({"Event":"autoscaling:TEST_NOTIFICATION","AutoScalingGroupName":group["AutoScalingGroupName"],"LifecycleHookName":name,"NotificationMetadata":hook.get("NotificationMetadata").cloned().unwrap_or_else(||json!(""))});
        notify(db, ctx, group, &hook, detail)?;
    }
    internal["lifecycleHooks"][name] = hook;
    Ok(())
}
pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &mut Value,
    input: &Value,
) -> Result<(), Error> {
    for hook in members(input, "LifecycleHookSpecificationList") {
        install(db, ctx, group, internal, &hook)?;
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeLifecycleHookTypes" {
        return Ok(json!({"LifecycleHookTypes":[LAUNCH,TERMINATE]}));
    }
    let name = required(input, "AutoScalingGroupName")?;
    let (mut group, mut internal) = load(db, ctx, name)?;
    expire(db, ctx, &mut group, &mut internal, clock())?;
    let result = match action {
        "PutLifecycleHook" => {
            install(db, ctx, &group, &mut internal, input)?;
            json!({})
        }
        "DescribeLifecycleHooks" => {
            let selected = strings(input, "LifecycleHookNames");
            let hooks = internal["lifecycleHooks"]
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(name, _)| selected.is_empty() || selected.contains(name))
                .map(|(_, hook)| hook.clone())
                .collect::<Vec<_>>();
            json!({"LifecycleHooks":hooks})
        }
        "DeleteLifecycleHook" => {
            let hook = required(input, "LifecycleHookName")?;
            if let Some(hooks) = internal["lifecycleHooks"].as_object_mut() {
                hooks.remove(hook);
            }
            let pending = internal["lifecycleActions"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            for action in pending.iter().filter(|a| a["hook"] == hook) {
                finish(
                    db,
                    ctx,
                    &mut group,
                    &mut internal,
                    text(action, "token"),
                    if action["transition"] == LAUNCH {
                        "ABANDON"
                    } else {
                        "CONTINUE"
                    },
                    clock(),
                )?;
            }
            json!({})
        }
        "CompleteLifecycleAction" | "RecordLifecycleActionHeartbeat" => {
            let hook = required(input, "LifecycleHookName")?;
            let token = text(input, "LifecycleActionToken");
            let instance = text(input, "InstanceId");
            if token.is_empty() && instance.is_empty() {
                return Err(invalid("Specify LifecycleActionToken or InstanceId"));
            }
            let pending = internal["lifecycleActions"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|a| {
                    a["hook"] == hook
                        && (token.is_empty() || a["token"] == token)
                        && (instance.is_empty() || a["instance"] == instance)
                })
                .cloned()
                .ok_or_else(|| invalid("No active lifecycle action matches the request"))?;
            let token = text(&pending, "token");
            if action == "CompleteLifecycleAction" {
                let result = required(input, "LifecycleActionResult")?;
                if !matches!(result, "CONTINUE" | "ABANDON") {
                    return Err(invalid("LifecycleActionResult must be CONTINUE or ABANDON"));
                }
                finish(db, ctx, &mut group, &mut internal, token, result, clock())?;
            } else {
                let deadline = (clock() + pending["heartbeat"].as_i64().unwrap())
                    .min(pending["globalDeadline"].as_i64().unwrap());
                for action in internal["lifecycleActions"].as_array_mut().unwrap() {
                    if action["token"] == token {
                        action["deadline"] = json!(deadline);
                    }
                }
            }
            json!({})
        }
        _ => return Err(Error::unsupported(action)),
    };
    save(db, ctx, &group, &internal)?;
    Ok(result)
}
pub(super) fn waiting(internal: &Value, id: &str) -> bool {
    internal["lifecycleActions"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|a| a["instance"] == id)
}
pub(super) fn begin(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    internal: &mut Value,
    id: &str,
    origin: &str,
    destination: &str,
    activity: &str,
    now: i64,
) -> Result<bool, Error> {
    if waiting(internal, id) {
        return Ok(true);
    }
    let launch = origin != "AutoScalingGroup" && destination != "EC2";
    let transition = if launch { LAUNCH } else { TERMINATE };
    let hooks = internal["lifecycleHooks"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, h)| h["LifecycleTransition"] == transition)
        .map(|(_, h)| h.clone())
        .collect::<Vec<_>>();
    if hooks.is_empty()
        || internal["deleting"] == true
        || ((origin == "WarmPool" || destination == "WarmPool")
            && group["WarmPoolConfiguration"]["Status"] == "PendingDelete")
    {
        return Ok(false);
    }
    if !internal["lifecycleActions"].is_array() {
        internal["lifecycleActions"] = json!([]);
    }
    for hook in hooks {
        let token = uuid::Uuid::new_v4().to_string();
        let heartbeat = hook["HeartbeatTimeout"].as_i64().unwrap();
        let detail = json!({"LifecycleHookName":hook["LifecycleHookName"],"AutoScalingGroupName":group["AutoScalingGroupName"],"LifecycleActionToken":token,"EC2InstanceId":id,"LifecycleTransition":transition,"NotificationMetadata":hook.get("NotificationMetadata").cloned().unwrap_or_else(||json!("")),"Origin":origin,"Destination":destination});
        notify(db, ctx, group, &hook, detail)?;
        internal["lifecycleActions"].as_array_mut().unwrap().push(json!({"token":token,"hook":hook["LifecycleHookName"],"instance":id,"transition":transition,"origin":origin,"destination":destination,"started":now,"heartbeat":heartbeat,"deadline":now+heartbeat,"globalDeadline":now+hook["GlobalTimeout"].as_i64().unwrap(),"default":hook["DefaultResult"],"activity":activity}));
    }
    if destination == "WarmPool" || (origin == "WarmPool" && destination == "EC2") {
        for member in internal["warm"].as_array_mut().into_iter().flatten() {
            if member["InstanceId"] == id {
                member["LifecycleState"] = json!(if destination == "WarmPool" {
                    "Warmed:Pending:Wait"
                } else {
                    "Warmed:Terminating:Wait"
                });
            }
        }
        return Ok(true);
    }
    for member in group["Instances"].as_array_mut().unwrap() {
        if member["InstanceId"] == id {
            member["LifecycleState"] = json!(if launch {
                "Pending:Wait"
            } else {
                "Terminating:Wait"
            });
        }
    }
    Ok(true)
}
fn finish(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    internal: &mut Value,
    token: &str,
    result: &str,
    now: i64,
) -> Result<(), Error> {
    let Some(action) = internal["lifecycleActions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|a| a["token"] == token)
        .cloned()
    else {
        return Ok(());
    };
    let id = text(&action, "instance");
    let launch = action["transition"] == LAUNCH;
    internal["lifecycleActions"]
        .as_array_mut()
        .unwrap()
        .retain(|a| a["token"] != token && !(result == "ABANDON" && a["instance"] == id));
    if waiting(internal, id) {
        return Ok(());
    }
    if action["destination"] == "WarmPool"
        || (action["origin"] == "WarmPool" && action["destination"] == "EC2")
    {
        for member in internal["warm"].as_array_mut().into_iter().flatten() {
            if member["InstanceId"] == id {
                member["LifecycleState"] = json!(if action["destination"] == "WarmPool" {
                    "Warmed:Pending:Proceed"
                } else {
                    "Warmed:Terminating:Proceed"
                });
            }
        }
        if action["destination"] == "WarmPool" && result == "ABANDON" {
            if !internal["lifecycleAbandoned"].is_object() {
                internal["lifecycleAbandoned"] = json!({});
            }
            internal["lifecycleAbandoned"][id] = json!(true);
        }
        if launch {
            finish_launch(db, ctx, group, &action, result)?;
        }
        return Ok(());
    }
    for member in group["Instances"].as_array_mut().unwrap() {
        if member["InstanceId"] != id {
            continue;
        }
        member["LifecycleState"] = json!(if launch && result == "CONTINUE" {
            "InService"
        } else if launch {
            "Pending:Proceed"
        } else {
            "Terminating:Proceed"
        });
        if launch && result == "ABANDON" {
            member["HealthStatus"] = json!("Unhealthy");
            if !internal["lifecycleAbandoned"].is_object() {
                internal["lifecycleAbandoned"] = json!({});
            }
            internal["lifecycleAbandoned"][id] = json!(true);
        }
    }
    if launch {
        if result == "CONTINUE" {
            internal["lastScale"] = json!(now);
        }
        if !internal["healthStarts"].is_object() {
            internal["healthStarts"] = json!({});
        }
        internal["healthStarts"][id] = json!(now);
        if let Some(until) = internal["memberWarmups"][id].as_i64() {
            internal["memberWarmups"][id] = json!(
                until + now
                    - action["started"]
                        .as_i64()
                        .or_else(|| internal["memberTimes"][id].as_i64())
                        .unwrap_or(now)
            );
        }
        finish_launch(db, ctx, group, &action, result)?;
    }
    Ok(())
}
fn finish_launch(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    action: &Value,
    result: &str,
) -> Result<(), Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM autoscaling_activities WHERE id=?1 AND account=?2 AND region=?3",
            params![text(&action, "activity"), ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(raw) = raw {
        let mut activity: Value = serde_json::from_str(&raw)?;
        activity["StatusCode"] = json!(if result == "CONTINUE" {
            "Successful"
        } else {
            "Cancelled"
        });
        activity["Progress"] = json!(100);
        activity["EndTime"] = json!(chrono::Utc::now().to_rfc3339());
        notifications::activity(db, ctx, required(group, "AutoScalingGroupName")?, &activity)?;
        db.execute(
            "UPDATE autoscaling_activities SET document=?2 WHERE id=?1",
            params![text(&action, "activity"), activity.to_string()],
        )?;
    }
    Ok(())
}

pub(super) fn removed(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    internal: &mut Value,
    id: &str,
    now: i64,
) -> Result<(), Error> {
    let token = internal["lifecycleActions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|a| a["instance"] == id)
        .map(|a| text(a, "token").to_owned());
    if let Some(token) = token {
        finish(db, ctx, group, internal, &token, "ABANDON", now)?;
    }
    if let Some(abandoned) = internal["lifecycleAbandoned"].as_object_mut() {
        abandoned.remove(id);
    }
    Ok(())
}

fn expire(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    internal: &mut Value,
    now: i64,
) -> Result<(), Error> {
    let pending = internal["lifecycleActions"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    for action in pending {
        if internal["deleting"] == true
            || action["deadline"].as_i64().unwrap_or(0) <= now
            || action["globalDeadline"].as_i64().unwrap_or(0) <= now
        {
            finish(
                db,
                ctx,
                group,
                internal,
                text(&action, "token"),
                if internal["deleting"] == true {
                    "CONTINUE"
                } else {
                    text(&action, "default")
                },
                now,
            )?;
        }
    }
    Ok(())
}
pub(super) fn tick(db: &Connection, endpoint: &str, now: i64) -> Result<(), Error> {
    let mut stmt=db.prepare("SELECT account,region,name FROM autoscaling_groups WHERE json_array_length(internal,'$.lifecycleActions')>0")?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, region, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        };
        let (mut group, mut internal) = load(db, &ctx, &name)?;
        let before = internal.clone();
        expire(db, &ctx, &mut group, &mut internal, now)?;
        if internal != before {
            save(db, &ctx, &group, &internal)?;
        }
    }
    Ok(())
}
