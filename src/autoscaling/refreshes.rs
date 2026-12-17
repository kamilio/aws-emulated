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
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM autoscaling_refreshes WHERE account=?1 AND region=?2 AND group_name=?3 AND json_extract(document,'$.Status') IN ('Pending','InProgress','Cancelling','Baking') ORDER BY rowid DESC LIMIT 1",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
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
            p[key] = value.clone();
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
    if boolean(&p, "AutoRollback", false)? {
        return Err(Error::unsupported("AutoRollback"));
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
        json!({"MinHealthyPercentage":minimum,"MaxHealthyPercentage":maximum,"InstanceWarmup":warmup,"SkipMatching":boolean(&p,"SkipMatching",false)?,"AutoRollback":false,"ScaleInProtectedInstances":protected,"StandbyInstances":standby,"BakeTime":bake}),
    )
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
    if action == "CancelInstanceRefresh" {
        let (mut doc, state) = active(db, ctx, name)?.ok_or_else(|| {
            Error::new(
                "ActiveInstanceRefreshNotFound",
                "No active instance refresh",
            )
        })?;
        let wait = boolean(input, "WaitForTransitioningInstances", true)?;
        if wait && internal["task"]["refresh"] == doc["InstanceRefreshId"] {
            doc["Status"] = json!("Cancelling");
            doc["StatusReason"] = json!("Waiting for the accepted instance operation to finish");
        } else {
            terminal(&mut doc, "Cancelled", "Cancelled by the user");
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
    let prefs = preferences(input, &group, launch_before_terminate(db, ctx)?)?;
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
        selected.as_object_mut().expect("group").remove("LaunchConfigurationName");
        selected["LaunchTemplate"] = desired["LaunchTemplate"].clone();
    }
    let (request, template) = catalog::template(db, ctx, &selected, checked)?;
    let template = json!({"LaunchTemplateId":template["launchTemplateId"],"LaunchTemplateName":template["launchTemplateName"],"Version":template["version"]});
    let queue = members_to_replace(
        db,
        ctx,
        &group,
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
    let state = json!({"total":queue.len(),"done":0,"pending":queue,"template":template,"explicitMaximum":input.get("Preferences.MaxHealthyPercentage").is_some()});
    save(db, ctx, &doc, &state)?;
    Ok(json!({"InstanceRefreshId":id}))
}
fn members_to_replace(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    template: &Value,
    request: &Value,
    skip_matching: bool,
    checked: &Value,
) -> Result<Vec<Value>, Error> {
    let mut queue = Vec::new();
    for member in group["Instances"].as_array().expect("instances") {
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
    Ok(queue)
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
        terminal(doc, "Failed", reason);
    }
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
    let prefs = doc["Preferences"].clone();
    let warmup = prefs["InstanceWarmup"].as_i64().expect("warmup");
    let members = group["Instances"].as_array().expect("instances");
    let desired = group["DesiredCapacity"].as_u64().expect("desired") as usize;
    let mut intent = json!({"kind":"wait"});
    if runtime::suspended(group, "InstanceRefresh") {
        doc["StatusReason"] = json!("InstanceRefresh process is suspended");
        save(db, ctx, &doc, &state)?;
        return Ok(Some(intent));
    }
    if doc["Status"] == "Pending" {
        doc["Status"] = json!("InProgress");
    }
    let configuration = doc["DesiredConfiguration"]["LaunchTemplate"].clone();
    if state.get("current").is_none()
        && configuration.is_object()
        && matches!(
            configuration["Version"].as_str().unwrap_or("$Default"),
            "$Latest" | "$Default"
        )
    {
        let mut selected = group.clone();
        selected.as_object_mut().expect("group").remove("LaunchConfigurationName");
        selected["LaunchTemplate"] = configuration;
        let (request, template) = match catalog::template(db, ctx, &selected, checked) {
            Ok(value) => value,
            Err(error) => {
                terminal(&mut doc, "Failed", &error.message);
                save(db, ctx, &doc, &state)?;
                return Ok(Some(intent));
            }
        };
        let template = json!({"LaunchTemplateId":template["launchTemplateId"],"LaunchTemplateName":template["launchTemplateName"],"Version":template["version"]});
        if template != state["template"] {
            // A symbolic desired version is a moving target. Finish any accepted
            // replacement first, then revisit every member that is now outdated,
            // including replacements completed before the pointer changed.
            let pending = members_to_replace(db, ctx, group, &template, &request, true, checked)?;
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
                let launch_first = can_launch
                    || (!can_terminate
                        && (state["explicitMaximum"] == true
                            || prefs["MinHealthyPercentage"] == 100));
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
        state["current"] = json!({"launchFirst":true,"count":false});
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
                group.as_object_mut().expect("group").remove("LaunchConfigurationName");
                group["LaunchTemplate"] = configuration["LaunchTemplate"].clone();
            }
            terminal(
                &mut doc,
                "Successful",
                "All selected instances were replaced and finished warmup",
            );
        }
    }
    let total = state["total"].as_u64().unwrap_or(0);
    let done = state["done"].as_u64().unwrap_or(0).min(total);
    doc["InstancesToUpdate"] = json!(total - done);
    doc["PercentageComplete"] = json!((done * 100).checked_div(total).unwrap_or(100));
    if matches!(text(&doc, "Status"), "Failed" | "Successful") {
        intent = json!({"kind":"wait"});
    }
    if intent["kind"] != "wait" {
        let process = if intent["kind"] == "launch" {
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
        if matches!(text(&doc, "Status"), "Pending" | "InProgress") {
            terminal(&mut doc, "Failed", error);
        }
    } else if let Some(instance) = instance
        && state.get("current").is_some()
    {
        state["current"]["new"] = json!(instance);
    }
    save(db, ctx, &doc, &state)
}
