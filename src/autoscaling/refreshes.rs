use super::*;

fn save(db: &Connection, ctx: &Context, doc: &Value, state: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO autoscaling_refreshes(id,account,region,group_name,document,internal) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(id) DO UPDATE SET document=excluded.document,internal=excluded.internal",params![required(doc,"InstanceRefreshId")?,ctx.account,ctx.region,required(doc,"AutoScalingGroupName")?,doc.to_string(),state.to_string()])?;
    Ok(())
}
pub(super) fn active(
    db: &Connection,
    ctx: &Context,
    name: &str,
) -> Result<Option<(Value, Value)>, Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM autoscaling_refreshes WHERE account=?1 AND region=?2 AND group_name=?3 AND json_extract(document,'$.Status') IN ('Pending','InProgress','Cancelling','Baking','RollbackInProgress') ORDER BY rowid DESC LIMIT 1",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(a, b)| Ok((serde_json::from_str(&a)?, serde_json::from_str(&b)?)))
        .transpose()
}
pub(super) fn validate_update(
    db: &Connection,
    ctx: &Context,
    name: &str,
    input: &Value,
) -> Result<(), Error> {
    if input.as_object().expect("request").keys().any(|k| {
        k.starts_with("LaunchTemplate.")
            || k.starts_with("MixedInstancesPolicy.")
            || k == "LaunchConfigurationName"
    }) && let Some((doc, _)) = active(db, ctx, name)?
        && doc.get("DesiredConfiguration").is_some()
    {
        return Err(invalid(
            "Cannot change the launch configuration during an active instance refresh with a desired configuration",
        ));
    }
    Ok(())
}
fn terminal(doc: &mut Value, status: &str, reason: &str) {
    doc["Status"] = json!(status);
    doc["StatusReason"] = json!(reason);
    doc["EndTime"] = json!(chrono::Utc::now().to_rfc3339());
}
fn preferences(input: &Value, group: &Value, launch_first: bool) -> Result<Value, Error> {
    let mut p = json!({});
    for (key, value) in input.as_object().expect("request") {
        if let Some(key) = key.strip_prefix("Preferences.") {
            if !key.starts_with("AlarmSpecification.Alarms.") {
                p[key] = value.clone();
            }
        }
    }
    for (key, value) in p.as_object().expect("preferences") {
        if key.starts_with("Checkpoint") || key.starts_with("AlarmSpecification.") {
            return Err(Error::unsupported(key));
        }
        if !matches!(
            key.as_str(),
            "MinHealthyPercentage"
                | "MaxHealthyPercentage"
                | "InstanceWarmup"
                | "SkipMatching"
                | "AutoRollback"
                | "ScaleInProtectedInstances"
                | "StandbyInstances"
                | "BakeTime"
        ) && !value.is_null()
        {
            return Err(Error::unsupported(key));
        }
    }
    let account_defaults = launch_first
        && p.get("MinHealthyPercentage").is_none()
        && p.get("MaxHealthyPercentage").is_none();
    let minimum = integer(
        &p,
        "MinHealthyPercentage",
        if account_defaults { 100 } else { 90 },
        0,
    )?;
    let maximum = integer(
        &p,
        "MaxHealthyPercentage",
        if account_defaults { 110 } else { 100 },
        100,
    )?;
    if minimum > 100
        || maximum > 200
        || maximum - minimum > 100
        || (p.get("MaxHealthyPercentage").is_some() && p.get("MinHealthyPercentage").is_none())
    {
        return Err(invalid("Invalid minimum/maximum healthy percentages"));
    }
    let warmup = integer(
        &p,
        "InstanceWarmup",
        group["DefaultInstanceWarmup"]
            .as_i64()
            .or(group["HealthCheckGracePeriod"].as_i64())
            .unwrap_or(0),
        0,
    )?;
    let bake = integer(&p, "BakeTime", 0, 0)?;
    if warmup > 172800 || bake > 172800 {
        return Err(invalid("Warmup and bake time cannot exceed 172800 seconds"));
    }
    let protected = p["ScaleInProtectedInstances"].as_str().unwrap_or("Wait");
    let standby = p["StandbyInstances"].as_str().unwrap_or("Wait");
    if !matches!(protected, "Wait" | "Ignore" | "Refresh")
        || !matches!(standby, "Wait" | "Ignore" | "Terminate")
    {
        return Err(invalid("Invalid protected or standby instance preference"));
    }
    Ok(
        json!({"MinHealthyPercentage":minimum,"MaxHealthyPercentage":maximum,"InstanceWarmup":warmup,"SkipMatching":boolean(&p,"SkipMatching",false)?,"AutoRollback":boolean(&p,"AutoRollback",false)?,"ScaleInProtectedInstances":protected,"StandbyInstances":standby,"BakeTime":bake}),
    )
}
fn begin_rollback(doc: &mut Value, state: &mut Value, reason: &str) {
    doc["RollbackDetails"] = json!({
        "RollbackReason":reason,
        "RollbackStartTime":chrono::Utc::now().to_rfc3339(),
        "PercentageCompleteOnRollback":doc["PercentageComplete"],
        "InstancesToUpdateOnRollback":doc["InstancesToUpdate"]
    });
    doc["Status"] = json!("RollbackInProgress");
    doc["StatusReason"] = json!(reason);
    state["reversing"] = json!(true);
    if let Some(details) = doc.get("ProgressDetails") {
        state["forwardProgress"] = details.clone();
    }
}

fn alarm_failure(
    db: &Connection,
    ctx: &Context,
    prefs: &Value,
    starting: bool,
) -> Result<Option<String>, Error> {
    let Some(names) = prefs["AlarmSpecification"]["Alarms"].as_array() else {
        return Ok(None);
    };
    if !db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cloudwatch_alarms')",[],|row|row.get::<_,bool>(0))? {
        return Err(Error::unsupported("Instance refresh alarms require local CloudWatch"));
    }
    let mut query=db.prepare_cached("SELECT json_extract(document,'$.StateValue') FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name=?3")?;
    for name in names {
        let state: Option<String> = query
            .query_row(params![ctx.account, ctx.region, name.as_str()], |row| {
                row.get(0)
            })
            .optional()?;
        let state = state.as_deref().unwrap_or("missing");
        if state == "ALARM" || (starting && state != "OK") {
            return Ok(Some(format!("CloudWatch alarm {name} is {state}")));
        }
    }
    Ok(None)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    checked: &Value,
) -> Result<Value, Error> {
    let name = required(input, "AutoScalingGroupName")?;
    let (group, internal) = load(db, ctx, name)?;
    if action == "DescribeInstanceRefreshes" {
        let ids = strings(input, "InstanceRefreshIds");
        if ids.len() > 50 {
            return Err(invalid("At most 50 instance refresh IDs are allowed"));
        }
        let mut stmt = db.prepare("SELECT document FROM autoscaling_refreshes WHERE account=?1 AND region=?2 AND group_name=?3 ORDER BY rowid DESC")?;
        let raw = stmt
            .query_map(params![ctx.account, ctx.region, name], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut rows = Vec::new();
        for raw in raw {
            let doc: Value = serde_json::from_str(&raw)?;
            if ids.is_empty() || ids.iter().any(|id| doc["InstanceRefreshId"] == *id) {
                rows.push(doc);
            }
        }
        return paginate(ctx, action, input, "InstanceRefreshes", rows);
    }
    if internal["deleting"] == true {
        return Err(Error::new(
            "ResourceContention",
            "Group deletion is in progress",
        ));
    }
    if matches!(action, "CancelInstanceRefresh" | "RollbackInstanceRefresh") {
        let (mut doc, mut state) = active(db, ctx, name)?.ok_or_else(|| {
            Error::new(
                "ActiveInstanceRefreshNotFound",
                "No active instance refresh",
            )
        })?;
        if action == "RollbackInstanceRefresh" {
            if state.get("previousTemplate").is_none()
                || !matches!(text(&doc, "Status"), "Pending" | "InProgress" | "Baking")
            {
                return Err(Error::new(
                    "IrreversibleInstanceRefresh",
                    "This instance refresh cannot be rolled back",
                ));
            }
            begin_rollback(&mut doc, &mut state, "Rollback requested by user");
        } else {
            let wait = boolean(input, "WaitForTransitioningInstances", true)?;
            if wait && internal["task"]["refresh"] == doc["InstanceRefreshId"] {
                doc["Status"] = json!("Cancelling");
                doc["StatusReason"] =
                    json!("Waiting for the accepted instance operation to finish");
            } else {
                terminal(&mut doc, "Cancelled", "Cancelled by the user");
            }
        }
        save(db, ctx, &doc, &state)?;
        return Ok(json!({"InstanceRefreshId":doc["InstanceRefreshId"]}));
    }
    if active(db, ctx, name)?.is_some() {
        return Err(Error::new(
            "InstanceRefreshInProgress",
            "An instance refresh is already active",
        ));
    }
    if input["Strategy"].as_str().unwrap_or("Rolling") != "Rolling" {
        return Err(Error::unsupported("Instance refresh strategy"));
    }
    let mut prefs = preferences(input, &group, launch_before_terminate(db, ctx)?)?;
    let alarms = strings(input, "Preferences.AlarmSpecification.Alarms");
    if input
        .as_object()
        .expect("request")
        .keys()
        .any(|k| k.starts_with("Preferences.AlarmSpecification."))
    {
        if alarms.is_empty() || alarms.len() > 10 {
            return Err(invalid("Specify one to ten CloudWatch alarms"));
        }
        prefs["AlarmSpecification"] = json!({"Alarms":alarms});
        if let Some(reason) = alarm_failure(db, ctx, &prefs, true)? {
            return Err(invalid(reason));
        }
    }
    let mut selected = group.clone();
    let mut desired = json!({});
    for (key, value) in input.as_object().expect("request") {
        if let Some(key) = key.strip_prefix("DesiredConfiguration.") {
            if !matches!(
                key,
                "LaunchTemplate.LaunchTemplateId"
                    | "LaunchTemplate.LaunchTemplateName"
                    | "LaunchTemplate.Version"
            ) {
                return Err(Error::unsupported(key));
            }
            desired["LaunchTemplate"]
                [key.strip_prefix("LaunchTemplate.").expect("template field")] = value.clone();
        }
    }
    if desired.get("LaunchTemplate").is_some() {
        selected
            .as_object_mut()
            .expect("group")
            .remove("LaunchConfigurationName");
        selected["LaunchTemplate"] = desired["LaunchTemplate"].clone();
    }
    let (request, template) = catalog::template(db, ctx, &selected, checked)?;
    let template = json!({"LaunchTemplateId":template["launchTemplateId"],"LaunchTemplateName":template["launchTemplateName"],"Version":template["version"]});
    let (queue, warm) = members_to_replace(
        db,
        ctx,
        &group,
        &internal,
        &template,
        &request,
        prefs["SkipMatching"] == true,
        checked,
    )?;
    let id = uuid::Uuid::new_v4().to_string();
    let mut doc = json!({"InstanceRefreshId":id,"AutoScalingGroupName":name,"Status":"Pending","StatusReason":"Waiting to begin instance replacement","StartTime":chrono::Utc::now().to_rfc3339(),"PercentageComplete":0,"InstancesToUpdate":queue.len(),"Preferences":prefs,"Strategy":"Rolling"});
    if desired.get("LaunchTemplate").is_some() {
        doc["DesiredConfiguration"] = desired;
    }
    let mut state = json!({"total":queue.len(),"done":0,"pending":queue,"template":template,"explicitMaximum":input.get("Preferences.MaxHealthyPercentage").is_some()});
    if group["WarmPoolConfiguration"].is_object() {
        state["warm"] = json!({"pending":warm,"total":warm.len(),"done":0});
        progress(&mut doc, &state);
    }
    if doc.get("DesiredConfiguration").is_some()
        && (group["LaunchConfigurationName"].is_string()
            || group["LaunchTemplate"]["Version"]
                .as_str()
                .is_some_and(|v| v.parse::<u64>().is_ok()))
        && let Ok((old, lt)) = catalog::template(db, ctx, &group, checked)
        && !text(&old, "ImageId").starts_with("resolve:ssm:")
    {
        state["previousTemplate"] = if lt.is_null() {
            Value::Null
        } else {
            json!({"LaunchTemplateId":lt["launchTemplateId"],"LaunchTemplateName":lt["launchTemplateName"],"Version":lt["version"]})
        };
    }
    if doc["Preferences"]["AutoRollback"] == true && state.get("previousTemplate").is_none() {
        return Err(invalid(
            "AutoRollback requires a desired configuration and a fixed previous launch configuration",
        ));
    }
    save(db, ctx, &doc, &state)?;
    Ok(json!({"InstanceRefreshId":id}))
}
fn members_to_replace(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &Value,
    template: &Value,
    request: &Value,
    skip_matching: bool,
    checked: &Value,
) -> Result<(Vec<Value>, Vec<Value>), Error> {
    let mut live = Vec::new();
    let mut warm = Vec::new();
    for (members, queue) in [
        (&group["Instances"], &mut live),
        (&internal["warm"], &mut warm),
    ] {
        for member in members.as_array().into_iter().flatten() {
            let matching_type = if skip_matching {
                match catalog::resource(
                    db,
                    ctx,
                    "instance",
                    required(member, "InstanceId")?,
                    checked,
                ) {
                    Ok(instance) => {
                        instance["instanceType"]
                            == request["InstanceType"].as_str().unwrap_or("t3.micro")
                    }
                    Err(error) if error.code == "InvalidInstanceID.NotFound" => false,
                    Err(error) => return Err(error),
                }
            } else {
                false
            };
            if !matching_type
                || (template["LaunchTemplateId"].is_null()
                    && member["LaunchConfigurationName"] != group["LaunchConfigurationName"])
                || member["LaunchTemplate"]["LaunchTemplateId"] != template["LaunchTemplateId"]
                || member["LaunchTemplate"]["Version"] != template["Version"]
            {
                queue.push(member["InstanceId"].clone());
            }
        }
    }
    Ok((live, warm))
}
pub(super) fn ready(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &Value,
    member: &Value,
    warmup: i64,
    now: i64,
    checked: &Value,
) -> Result<bool, Error> {
    let id = required(member, "InstanceId")?;
    if member["LifecycleState"] != "InService"
        || member["HealthStatus"] != "Healthy"
        || now - internal["memberTimes"][id].as_i64().unwrap_or(now) < warmup
    {
        return Ok(false);
    }
    if catalog::resource(db, ctx, "instance", id, checked)?["instanceState"]["name"] != "running" {
        return Ok(false);
    }
    if group["HealthCheckType"] == "ELB" && !targets::ready(db, ctx, group, id, checked)? {
        return Ok(false);
    }
    Ok(true)
}
fn waiting(doc: &mut Value, state: &mut Value, now: i64, reason: &str) {
    doc["StatusReason"] = json!(reason);
    let since = state["blockedSince"].as_i64().unwrap_or(now);
    state["blockedSince"] = json!(since);
    if now - since >= 3600 {
        fail(doc, state, reason);
    }
}
fn progress(doc: &mut Value, state: &Value) {
    let counts = |pool: &Value| {
        let total = pool["total"].as_u64().unwrap_or(0);
        (total, pool["done"].as_u64().unwrap_or(0).min(total))
    };
    let (live, active_done) = counts(state);
    let (warm, warm_done) = counts(&state["warm"]);
    let total = live + warm;
    let done = active_done + warm_done;
    let rollback = doc["Status"] == "RollbackInProgress"
        || doc["Status"] == "RollbackSuccessful"
        || doc["Status"] == "RollbackFailed";
    let percent = |total: u64, done: u64, before: &Value| {
        if rollback {
            (before.as_u64().unwrap_or(0) * (total - done))
                .checked_div(total)
                .unwrap_or(0)
        } else {
            (done * 100).checked_div(total).unwrap_or(100)
        }
    };
    if state["warm"].is_object() {
        for (name, n, d) in [
            ("LivePoolProgress", live, active_done),
            ("WarmPoolProgress", warm, warm_done),
        ] {
            let before = &state["forwardProgress"][name];
            doc["ProgressDetails"][name] = json!({
                "InstancesToUpdate":before["InstancesToUpdate"].as_u64().unwrap_or(n-d),
                "PercentageComplete":percent(n,d,&before["PercentageComplete"])
            });
        }
    }
    if !rollback {
        doc["InstancesToUpdate"] = json!(total - done);
    }
    doc["PercentageComplete"] = json!(percent(
        total,
        done,
        &doc["RollbackDetails"]["PercentageCompleteOnRollback"]
    ));
}

// A stopped replacement is healthy in the warm pool. It must finish its launch
// hooks and reach the configured pool state before advancing to the next member.
fn plan_warm(
    group: &Value,
    internal: &Value,
    state: &mut Value,
    doc: &mut Value,
    now: i64,
) -> Option<Value> {
    let warm = state.get_mut("warm")?;
    let members = internal["warm"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let target = warm_pool::desired(group) as usize;
    let wait = json!({"kind":"wait"});
    if let Some(id) = warm["new"].as_str() {
        if let Some(member) = members.iter().find(|m| m["InstanceId"] == id) {
            if lifecycle::waiting(internal, id) || internal["lifecycleAbandoned"][id] == true {
                waiting(doc, state, now, "Waiting for warm pool launch hooks");
                return Some(wait);
            }
            if group["WarmPoolConfiguration"]["PoolState"] == "Stopped"
                && member["LifecycleState"] == "Warmed:Running"
            {
                return Some(json!({"kind":"stop","instance":id,"warm":true}));
            }
            if group["WarmPoolConfiguration"]["PoolState"] == "Running"
                && member["LifecycleState"] == "Warmed:Stopped"
            {
                return Some(json!({"kind":"start","instance":id,"warm":true}));
            }
            if !matches!(
                text(member, "LifecycleState"),
                "Warmed:Stopped" | "Warmed:Running"
            ) {
                return Some(wait);
            }
        } else {
            warm.as_object_mut()?.remove("new");
            return Some(wait);
        }
        warm.as_object_mut()?.remove("new");
        if let Some(queue) = warm["pending"].as_array_mut().filter(|q| !q.is_empty()) {
            queue.remove(0);
        }
        warm["done"] = json!(warm["done"].as_u64().unwrap_or(0) + 1);
        state.as_object_mut()?.remove("blockedSince");
        return Some(wait);
    }
    if let Some(old) = warm["pending"][0].as_str() {
        if members.iter().any(|m| m["InstanceId"] == old) {
            if lifecycle::waiting(internal, old) {
                waiting(doc, state, now, "Waiting for an existing warm pool hook");
                return Some(wait);
            }
            return Some(json!({"kind":"terminate","instance":old,"warm":true}));
        }
        // Retain the old ID until its replacement finishes. An abandoned
        // launch must retry this slot before another warm instance is removed.
        if members.len() >= target {
            warm["pending"].as_array_mut()?.remove(0);
            warm["done"] = json!(warm["done"].as_u64().unwrap_or(0) + 1);
            return Some(wait);
        }
    }
    if members.len() < target {
        return Some(json!({"kind":"launch","warm":true}));
    }
    warm["done"] = warm["total"].clone();
    None
}

/// Select one durable native operation. A wait reserves the group's reconciliation
/// until its replacement is healthy, preventing ordinary scale-in from deleting a surge.
pub(super) fn plan(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    internal: &Value,
    now: i64,
    checked: &Value,
) -> Result<Option<Value>, Error> {
    let name = required(group, "AutoScalingGroupName")?.to_owned();
    let Some((mut doc, mut state)) = active(db, ctx, &name)? else {
        return Ok(None);
    };
    if internal["deleting"] == true {
        terminal(&mut doc, "Cancelled", "Auto Scaling group is being deleted");
        save(db, ctx, &doc, &state)?;
        return Ok(None);
    }
    if doc["Status"] == "Cancelling" {
        terminal(
            &mut doc,
            "Cancelled",
            "The accepted instance operation finished",
        );
        save(db, ctx, &doc, &state)?;
        return Ok(None);
    }
    if state["reversing"] == true {
        let changed = &state["changedIds"];
        let pending: Vec<Value> = group["Instances"]
            .as_array()
            .expect("instances")
            .iter()
            .filter(|member| changed[text(member, "InstanceId")] == true)
            .map(|member| member["InstanceId"].clone())
            .collect();
        let deficit = group["DesiredCapacity"]
            .as_u64()
            .unwrap_or(0)
            .saturating_sub(group["Instances"].as_array().expect("instances").len() as u64);
        if state["warm"].is_object() {
            let members = internal["warm"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let ids: Vec<_> = members
                .iter()
                .filter(|m| changed[text(m, "InstanceId")] == true)
                .map(|m| m["InstanceId"].clone())
                .collect();
            let missing = (warm_pool::desired(group) as usize).saturating_sub(members.len());
            state["warm"] = json!({"pending":ids,"total":ids.len()+missing,"done":0});
        }
        state["pending"] = json!(pending);
        state["total"] = json!(pending.len() as u64 + deficit);
        state["done"] = json!(0);
        state["template"] = state["previousTemplate"].clone();
        for key in ["reversing", "current", "blockedSince", "bakeUntil"] {
            state.as_object_mut().expect("state").remove(key);
        }
    }
    let rolling_back = doc["Status"] == "RollbackInProgress";
    let prefs = doc["Preferences"].clone();
    let warmup = prefs["InstanceWarmup"].as_i64().expect("warmup");
    let members = group["Instances"].as_array().expect("instances");
    let desired = group["DesiredCapacity"].as_u64().expect("desired") as usize;
    let mut intent = json!({"kind":"wait"});
    if doc["Status"] != "RollbackInProgress"
        && let Some(reason) = alarm_failure(db, ctx, &prefs, false)?
    {
        fail(&mut doc, &mut state, &reason);
        save(db, ctx, &doc, &state)?;
        return Ok(Some(intent));
    }
    if runtime::suspended(group, "InstanceRefresh") {
        doc["StatusReason"] = json!("InstanceRefresh process is suspended");
        save(db, ctx, &doc, &state)?;
        return Ok(Some(intent));
    }
    if doc["Status"] == "Pending" {
        doc["Status"] = json!("InProgress");
    }
    let configuration = doc["DesiredConfiguration"]["LaunchTemplate"].clone();
    if !rolling_back
        && state.get("current").is_none()
        && !state["warm"]["new"].is_string()
        && configuration.is_object()
        && matches!(
            configuration["Version"].as_str().unwrap_or("$Default"),
            "$Latest" | "$Default"
        )
    {
        let mut selected = group.clone();
        selected
            .as_object_mut()
            .expect("group")
            .remove("LaunchConfigurationName");
        selected["LaunchTemplate"] = configuration;
        let (request, template) = match catalog::template(db, ctx, &selected, checked) {
            Ok(value) => value,
            Err(error) => {
                fail(&mut doc, &mut state, &error.message);
                save(db, ctx, &doc, &state)?;
                return Ok(Some(intent));
            }
        };
        let template = json!({"LaunchTemplateId":template["launchTemplateId"],"LaunchTemplateName":template["launchTemplateName"],"Version":template["version"]});
        if template != state["template"] {
            // A symbolic desired version is a moving target. Finish any accepted
            // replacement first, then revisit every member that is now outdated,
            // including replacements completed before the pointer changed.
            let (pending, warm) =
                members_to_replace(db, ctx, group, internal, &template, &request, true, checked)?;
            if state["warm"].is_object() {
                state["warm"] = json!({"pending":warm,"total":warm.len(),"done":0});
            }
            state["total"] = json!(pending.len());
            state["done"] = json!(0);
            state["pending"] = json!(pending);
            state["template"] = template;
            state.as_object_mut().expect("state").remove("bakeUntil");
            state.as_object_mut().expect("state").remove("blockedSince");
            doc["Status"] = json!("InProgress");
            doc["StatusReason"] =
                json!("The desired launch-template version changed; replacing outdated members");
        }
    }
    // Restore unhealthy capacity first rather than waiting behind a healthy
    // queued member whose replacement would violate the group's healthy floor.
    if state.get("current").is_none()
        && let Some(index) = state["pending"]
            .as_array()
            .expect("pending")
            .iter()
            .position(|id| {
                members
                    .iter()
                    .any(|m| m["InstanceId"] == *id && m["HealthStatus"] == "Unhealthy")
            })
    {
        let pending = state["pending"].as_array_mut().expect("pending");
        let id = pending.remove(index);
        pending.insert(0, id);
    }
    let mut complete_current = false;
    if let Some(current) = state.get("current").cloned() {
        let old = members.iter().find(|m| m["InstanceId"] == current["old"]);
        let new = members.iter().find(|m| m["InstanceId"] == current["new"]);
        let unhealthy_new = if let Some(new) = new {
            new["HealthStatus"] == "Unhealthy"
                || catalog::resource(db, ctx, "instance", required(new, "InstanceId")?, checked)?["instanceState"]
                    ["name"]
                    == "stopped"
        } else {
            false
        };
        let protected_wait = old.is_some_and(|m| {
            m["ProtectedFromScaleIn"] == true && prefs["ScaleInProtectedInstances"] == "Wait"
        });
        if unhealthy_new {
            intent = json!({"kind":"terminate","instance":current["new"]});
            waiting(
                &mut doc,
                &mut state,
                now,
                "Replacing an unhealthy replacement instance",
            );
        } else if protected_wait {
            waiting(
                &mut doc,
                &mut state,
                now,
                "Waiting for instance protection to be removed",
            );
        } else if current["new"].is_string() && new.is_none() {
            state["current"]
                .as_object_mut()
                .expect("current")
                .remove("new");
        } else if current["launchFirst"] == true && new.is_none() {
            intent = json!({"kind":"launch"});
        } else if current["launchFirst"] == true
            && !ready(
                db,
                ctx,
                group,
                internal,
                new.expect("new instance"),
                warmup,
                now,
                checked,
            )?
        {
            waiting(
                &mut doc,
                &mut state,
                now,
                "Waiting for the replacement to become healthy and finish warmup",
            );
        } else if let Some(old) = old {
            intent = json!({"kind":"terminate","instance":old["InstanceId"]});
        } else if new.is_none() && members.len() < desired {
            intent = json!({"kind":"launch"});
        } else if let Some(new) = new {
            if ready(db, ctx, group, internal, new, warmup, now, checked)? {
                complete_current = true;
            } else {
                waiting(
                    &mut doc,
                    &mut state,
                    now,
                    "Waiting for the replacement to become healthy and finish warmup",
                );
            }
        } else {
            complete_current = true;
        }
        if complete_current {
            if current["count"] == true {
                state["done"] = json!(state["done"].as_u64().unwrap_or(0) + 1);
            }
            state.as_object_mut().expect("state").remove("current");
            state.as_object_mut().expect("state").remove("blockedSince");
        }
    } else if let Some(id) = state["pending"].as_array().and_then(|q| q.first()).cloned() {
        if let Some(member) = members.iter().find(|m| m["InstanceId"] == id) {
            let protected = member["ProtectedFromScaleIn"] == true;
            let standby = member["LifecycleState"] == "Standby";
            let skip = (protected && prefs["ScaleInProtectedInstances"] == "Ignore")
                || (standby && prefs["StandbyInstances"] == "Ignore");
            let wait = (protected && prefs["ScaleInProtectedInstances"] == "Wait")
                || (standby && prefs["StandbyInstances"] == "Wait");
            if skip {
                state["pending"].as_array_mut().expect("pending").remove(0);
                state["done"] = json!(state["done"].as_u64().unwrap_or(0) + 1);
            } else if wait {
                waiting(
                    &mut doc,
                    &mut state,
                    now,
                    "Waiting for instance protection or standby state to be removed",
                );
            } else {
                let minimum = (desired as i64
                    * prefs["MinHealthyPercentage"].as_i64().expect("minimum")
                    + 99)
                    / 100;
                let maximum =
                    desired as i64 * prefs["MaxHealthyPercentage"].as_i64().expect("maximum") / 100;
                let mut healthy = 0;
                for m in members {
                    if ready(db, ctx, group, internal, m, 0, now, checked)? {
                        healthy += 1;
                    }
                }
                let can_terminate = healthy
                    - i64::from(ready(db, ctx, group, internal, member, 0, now, checked)?)
                    >= minimum;
                let can_launch = (members.len() as i64) < maximum;
                // AWS explicitly distinguishes an omitted maximum from an explicit
                // maximum when rounding leaves no room for either operation.
                let launch_first = !(rolling_back && members.len() > desired)
                    && (can_launch
                        || (!can_terminate
                            && (state["explicitMaximum"] == true
                                || prefs["MinHealthyPercentage"] == 100)));
                if !can_terminate
                    && !can_launch
                    && healthy < minimum
                    && ready(db, ctx, group, internal, member, 0, now, checked)?
                {
                    waiting(
                        &mut doc,
                        &mut state,
                        now,
                        "Waiting for enough healthy instances to replace the next member",
                    );
                } else {
                    state["current"] = json!({"old":id,"launchFirst":launch_first,"count":true});
                    state["pending"].as_array_mut().expect("pending").remove(0);
                    state.as_object_mut().expect("state").remove("blockedSince");
                }
            }
        } else {
            state["pending"].as_array_mut().expect("pending").remove(0);
            state["done"] = json!(state["done"].as_u64().unwrap_or(0) + 1);
        }
    } else if members.len() < desired {
        state["current"] = json!({"launchFirst":true,"count":rolling_back});
    } else if members.len() > desired {
        if let Some(m) = members.iter().find(|m| m["ProtectedFromScaleIn"] != true) {
            intent = json!({"kind":"terminate","instance":m["InstanceId"]});
        } else {
            waiting(
                &mut doc,
                &mut state,
                now,
                "Waiting for excess instance protection to be removed",
            );
        }
    } else if let Some(next) = plan_warm(group, internal, &mut state, &mut doc, now) {
        intent = next;
    } else if rolling_back {
        terminal(
            &mut doc,
            "RollbackSuccessful",
            "All changed instances were rolled back and finished warmup",
        );
    } else {
        let deadline = state["bakeUntil"]
            .as_i64()
            .unwrap_or(now + prefs["BakeTime"].as_i64().unwrap_or(0));
        state["bakeUntil"] = json!(deadline);
        if now < deadline {
            doc["Status"] = json!("Baking");
            doc["StatusReason"] = json!("Waiting for the configured bake time");
        } else {
            if let Some(configuration) = doc.get("DesiredConfiguration") {
                group
                    .as_object_mut()
                    .expect("group")
                    .remove("LaunchConfigurationName");
                group["LaunchTemplate"] = configuration["LaunchTemplate"].clone();
            }
            terminal(
                &mut doc,
                "Successful",
                "All selected instances were replaced and finished warmup",
            );
        }
    }
    progress(&mut doc, &state);
    if state["reversing"] == true
        || matches!(
            text(&doc, "Status"),
            "Failed" | "Successful" | "RollbackFailed" | "RollbackSuccessful"
        )
    {
        intent = json!({"kind":"wait"});
    }
    if intent["kind"] != "wait" {
        let process = if intent["kind"] != "terminate" {
            "Launch"
        } else {
            "Terminate"
        };
        if runtime::suspended(group, process) {
            intent = json!({"kind":"wait"});
            doc["StatusReason"] = json!(format!("{process} process is suspended"));
        } else {
            intent["refresh"] = doc["InstanceRefreshId"].clone();
            intent["template"] = state["template"].clone();
            intent["warmup"] = json!(warmup);
        }
    }
    save(db, ctx, &doc, &state)?;
    Ok(Some(intent))
}
pub(super) fn delivered(
    db: &Connection,
    ctx: &Context,
    task: &Value,
    instance: Option<&str>,
    failure: Option<&str>,
) -> Result<(), Error> {
    let Some(id) = task["refresh"].as_str() else {
        return Ok(());
    };
    let row:(String,String)=db.query_row("SELECT document,internal FROM autoscaling_refreshes WHERE id=?1 AND account=?2 AND region=?3",params![id,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let mut doc: Value = serde_json::from_str(&row.0)?;
    let mut state: Value = serde_json::from_str(&row.1)?;
    if let Some(error) = failure {
        if state["reversing"] != true
            && matches!(
                text(&doc, "Status"),
                "Pending" | "InProgress" | "RollbackInProgress"
            )
        {
            fail(&mut doc, &mut state, error);
        }
    } else if let Some(instance) = instance {
        // An already accepted forward launch may finish after rollback is requested.
        if state.get("previousTemplate").is_some()
            && (doc["Status"] != "RollbackInProgress" || state["reversing"] == true)
        {
            state["changedIds"][instance] = json!(true);
        }
        if task["warm"] == true {
            state["warm"]["new"] = json!(instance);
        } else if state.get("current").is_some() {
            state["current"]["new"] = json!(instance);
        }
    }
    save(db, ctx, &doc, &state)
}

fn fail(doc: &mut Value, state: &mut Value, reason: &str) {
    if doc["Status"] == "RollbackInProgress" {
        terminal(doc, "RollbackFailed", reason);
    } else if doc["Preferences"]["AutoRollback"] == true {
        begin_rollback(doc, state, reason);
    } else {
        terminal(doc, "Failed", reason);
    }
}

#[cfg(test)]
#[test]
fn rollback_reconciles_only_forward_launches() {
    let ctx = Context::from_request(&Default::default(), &"/".parse().unwrap(), "localhost");
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE autoscaling_refreshes(id TEXT PRIMARY KEY,account,region,group_name,document,internal)").unwrap();
    let member =
        |id: &str| json!({"InstanceId":id,"HealthStatus":"Healthy","LifecycleState":"InService"});
    let mut checked = json!({"remote":true});
    for id in ["untouched", "changed", "restored"] {
        checked["instances"][id] = json!({"instanceState":{"name":"running"}});
    }
    checked["targets"]["groups"]["backend"]["targets"] =
        json!([{"Target":{"Id":"restored"},"health":{"State":"healthy"}}]);
    let step = |group: &mut Value| {
        plan(&db, &ctx, group, &json!({}), 100, &checked)
            .unwrap()
            .unwrap()
    };
    for (id, capacity) in [("surge", 1), ("replace", 2), ("failure", 2)] {
        let mut group = json!({"AutoScalingGroupName":"workers","DesiredCapacity":capacity,"Instances":[member("untouched"),member("changed")]});
        let mut doc = json!({"InstanceRefreshId":id,"AutoScalingGroupName":"workers","Status":"InProgress","PercentageComplete":50,"InstancesToUpdate":1,"Preferences":{"InstanceWarmup":0,"MinHealthyPercentage":0,"MaxHealthyPercentage":100}});
        let mut state = json!({"previousTemplate":{"LaunchTemplateId":"lt-old","Version":"1"},"template":{"Version":"2"}});
        begin_rollback(&mut doc, &mut state, "manual");
        save(&db, &ctx, &doc, &state).unwrap();
        // The accepted forward launch completes after the rollback request.
        delivered(&db, &ctx, &json!({"refresh":id}), Some("changed"), None).unwrap();
        assert_eq!(step(&mut group)["kind"], "wait");
        let removal = step(&mut group);
        assert_eq!(removal["kind"], "terminate");
        assert_eq!(removal["instance"], "changed");
        group["Instances"].as_array_mut().unwrap().pop();
        if capacity == 2 {
            let launch = step(&mut group);
            assert_eq!(launch["kind"], "launch");
            assert_eq!(launch["template"], state["previousTemplate"]);
            if id == "failure" {
                delivered(&db, &ctx, &launch, None, Some("launch failed")).unwrap();
            } else {
                delivered(&db, &ctx, &launch, Some("restored"), None).unwrap();
                group["HealthCheckType"] = json!("ELB");
                group["TargetGroupARNs"] = json!(["backend"]);
                group["Instances"]
                    .as_array_mut()
                    .unwrap()
                    .push(member("restored"));
                let mut registering = checked.clone();
                registering["targets"]["groups"]["backend"]["targets"][0]["health"]["State"] =
                    json!("initial");
                for _ in 0..2 {
                    plan(&db, &ctx, &mut group, &json!({}), 99, &registering).unwrap();
                    assert_eq!(
                        active(&db, &ctx, "workers").unwrap().unwrap().0["PercentageComplete"],
                        50
                    );
                }
            }
        }
        if id != "failure" {
            assert_eq!(step(&mut group)["kind"], "wait");
            assert_eq!(step(&mut group)["kind"], "wait");
        }
        let raw: String = db
            .query_row(
                "SELECT document FROM autoscaling_refreshes WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        let result: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(result["RollbackDetails"], doc["RollbackDetails"]);
        assert_eq!(result["InstancesToUpdate"], 1);
        if id == "failure" {
            assert_eq!(result["Status"], "RollbackFailed");
        } else {
            assert_eq!(result["Status"], "RollbackSuccessful");
            assert_eq!(result["PercentageComplete"], 0);
        }
    }
}
