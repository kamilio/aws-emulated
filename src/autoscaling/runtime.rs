use super::*;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};

struct Job {
    ctx: Context,
    name: String,
    task: Value,
    owner: String,
    remote: bool,
}
pub(super) fn suspended(group: &Value, process: &str) -> bool {
    group["SuspendedProcesses"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|v| v["ProcessName"] == process)
}
pub(super) fn activity(
    db: &Connection,
    ctx: &Context,
    name: &str,
    id: &str,
    document: &Value,
) -> Result<(), Error> {
    notifications::activity(db, ctx, name, document)?;
    db.execute("INSERT INTO autoscaling_activities(id,account,region,group_name,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(id) DO UPDATE SET document=excluded.document",params![id,ctx.account,ctx.region,name,document.to_string()])?;
    Ok(())
}
fn prepare_launch(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &Value,
    id: &str,
    now: i64,
    checked: &Value,
) -> Result<Value, Error> {
    let (mut request, template) = catalog::template(db, ctx, group, checked)?;
    let subnets = required(group, "VPCZoneIdentifier")?
        .split(',')
        .map(str::trim)
        .collect::<BTreeSet<_>>();
    let mut placements = Vec::new();
    for subnet in subnets {
        let zone = match catalog::resource(db, ctx, "subnet", subnet, checked) {
            Ok(zone) => zone,
            Err(error) if error.code == "InvalidSubnetID.NotFound" => continue,
            Err(error) => return Err(error),
        };
        let zone_count = group["Instances"]
            .as_array()
            .into_iter()
            .flatten()
            .chain(internal["warm"].as_array().into_iter().flatten())
            .filter(|member| member["AvailabilityZone"] == zone["availabilityZone"])
            .count();
        let subnet_count = internal["subnets"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, value)| value.as_str() == Some(subnet))
            .count();
        // Temporarily deprioritize a failed subnet, allowing another zone
        // to supply capacity. Reconsider it after a minute.
        let failed = internal["failedSubnets"][subnet].as_i64().unwrap_or(0);
        let failure = if now - failed < 60 { failed } else { 0 };
        placements.push(((failure, zone_count, subnet_count), subnet));
    }
    let subnet = placements
        .into_iter()
        .min_by_key(|(rank, _)| *rank)
        .map(|(_, subnet)| subnet)
        .ok_or_else(|| invalid("No subnet available"))?;
    request["MinCount"] = json!("1");
    request["MaxCount"] = json!("1");
    request["ClientToken"] = json!(format!("asg-{id}"));
    if template.is_object() {
        request["LaunchTemplate.LaunchTemplateId"] = template["launchTemplateId"].clone();
        request["LaunchTemplate.Version"] = template["version"].clone();
    }
    if request
        .as_object()
        .expect("request")
        .keys()
        .any(|k| k.starts_with("NetworkInterface."))
    {
        request["NetworkInterface.1.SubnetId"] = json!(subnet);
    } else {
        request["SubnetId"] = json!(subnet);
    }
    let tag_index = request
        .as_object()
        .expect("request")
        .keys()
        .filter_map(|k| {
            k.strip_prefix("TagSpecification.")
                .and_then(|s| s.split('.').next())
                .and_then(|s| s.parse::<usize>().ok())
        })
        .max()
        .unwrap_or(0)
        + 1;
    request[format!("TagSpecification.{tag_index}.ResourceType")] = json!("instance");
    for (index, tag) in group["Tags"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["PropagateAtLaunch"] == true)
        .enumerate()
    {
        request[format!("TagSpecification.{tag_index}.Tag.{}.Key", index + 1)] = tag["Key"].clone();
        request[format!("TagSpecification.{tag_index}.Tag.{}.Value", index + 1)] =
            tag["Value"].clone();
    }
    let slot = group["Instances"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["LifecycleState"] != "Standby")
        .count() as i64
        + 1;
    let warmup = internal["stepLaunches"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|l| {
            l["from"].as_i64().is_some_and(|n| slot > n)
                && l["to"].as_i64().is_some_and(|n| slot <= n)
        })
        .and_then(|l| l["warmup"].as_i64())
        .or(group["DefaultInstanceWarmup"].as_i64());
    Ok(
        json!({"kind":"launch","id":id,"warmup":warmup,"request":request,"configuration":group["LaunchConfigurationName"],"template":{"LaunchTemplateId":template["launchTemplateId"],"LaunchTemplateName":template["launchTemplateName"],"Version":template["version"]},"subnet":subnet,"protected":group["NewInstancesProtectedFromScaleIn"]}),
    )
}
// Keep the original member until its replacement is ready. The pair is saved
// with the normal durable task, so retries and restarts cannot lose the surge.
fn health_replacement(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &mut Value,
    unhealthy: Option<&Value>,
    now: i64,
    checked: &Value,
) -> Result<Option<Value>, Error> {
    if unhealthy.is_none() && !internal["healthReplacement"].is_object() {
        return Ok(None);
    }
    let members = group["Instances"].as_array().expect("instances");
    let desired = group["DesiredCapacity"].as_u64().unwrap_or(0);
    let pair = &internal["healthReplacement"];
    let recovered = pair.is_object()
        && !members.iter().any(|m| m["InstanceId"] == pair["new"])
        && members
            .iter()
            .any(|m| m["InstanceId"] == pair["old"] && m["HealthStatus"] == "Healthy");
    if internal["deleting"] == true
        || desired == 0
        || desired < pair["desired"].as_u64().unwrap_or(desired)
        || (!pair.is_object()
            && members
                .iter()
                .filter(|m| m["LifecycleState"] != "Standby")
                .count() as u64
                > desired)
        || recovered
        || !launch_before_terminate(db, ctx)?
    {
        internal
            .as_object_mut()
            .expect("internal")
            .remove("healthReplacement");
        return Ok(None);
    }
    if internal["healthReplacement"].is_object()
        && !members
            .iter()
            .any(|m| m["InstanceId"] == internal["healthReplacement"]["old"])
    {
        internal
            .as_object_mut()
            .expect("internal")
            .remove("healthReplacement");
    }
    if !internal["healthReplacement"].is_object() {
        if let Some(member) = unhealthy.filter(|_| !suspended(group, "ReplaceUnhealthy")) {
            internal["healthReplacement"] = json!({"old":member["InstanceId"],"desired":desired});
        } else {
            return Ok(None);
        }
    }
    let mut intent = json!({"kind":"wait"});
    if suspended(group, "ReplaceUnhealthy") || suspended(group, "Terminate") {
        return Ok(Some(intent));
    }
    let replacement = members
        .iter()
        .find(|m| m["InstanceId"] == internal["healthReplacement"]["new"]);
    if let Some(member) = replacement {
        let warmup = group["DefaultInstanceWarmup"]
            .as_i64()
            .or(group["HealthCheckGracePeriod"].as_i64())
            .unwrap_or(0);
        if refreshes::ready(db, ctx, group, internal, member, warmup, now, checked)? {
            intent = json!({"kind":"terminate","instance":internal["healthReplacement"]["old"]});
        } else if member["HealthStatus"] == "Unhealthy"
            && now - health_start(internal, text(member, "InstanceId"))
                >= group["HealthCheckGracePeriod"].as_i64().unwrap_or(0)
        {
            intent = json!({"kind":"terminate","instance":member["InstanceId"]});
        }
    } else if !suspended(group, "Launch") {
        intent = json!({"kind":"launch","healthReplacement":true});
    }
    Ok(Some(intent))
}

fn health_start(internal: &Value, id: &str) -> i64 {
    internal["healthStarts"][id]
        .as_i64()
        .or_else(|| internal["memberTimes"][id].as_i64())
        .unwrap_or(0)
}
pub(crate) fn recover(app: &App) -> Result<(), Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let rows = {
        let mut statement = tx.prepare("SELECT account,region,name FROM autoscaling_groups")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let now = chrono::Utc::now().timestamp();
    for (account, region, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let (group, mut internal) = load(&tx, &ctx, &name)?;
        if group["HealthCheckType"] != "ELB" {
            continue;
        }
        if catalog::remote(&tx, &internal)? {
            internal["recoverHealth"] = json!(true);
            save(&tx, &ctx, &group, &internal)?;
            continue;
        }
        if !internal["healthStarts"].is_object() {
            internal["healthStarts"] = json!({});
        }
        for member in group["Instances"].as_array().into_iter().flatten() {
            let id = required(member, "InstanceId")?;
            if catalog::resource(&tx, &ctx, "instance", id, &Value::Null)
                .is_ok_and(|i| i["instanceState"]["name"] == "running")
            {
                internal["healthStarts"][id] = json!(now);
            }
        }
        save(&tx, &ctx, &group, &internal)?;
    }
    tx.commit()?;
    Ok(())
}
async fn claim(app: &App) -> Result<Option<Job>, Error> {
    let rows = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        schedules::tick(&tx, &app.endpoint, chrono::Utc::now().timestamp())?;
        lifecycle::tick(&tx, &app.endpoint, chrono::Utc::now().timestamp())?;
        let rows = {
            let mut statement = tx.prepare(
            "SELECT account,region,name,document,internal FROM autoscaling_groups ORDER BY name",
        )?;
            statement
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        tx.commit()?;
        rows
    };
    let now = chrono::Utc::now().timestamp();
    for (account, region, name, raw, private) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let mut group: Value = serde_json::from_str(&raw)?;
        let mut internal: Value = serde_json::from_str(&private)?;
        // Managed Kubernetes capacity is reconciled by the EKS worker runtime.
        // Preserve this ownership even when EKS is omitted from the executable.
        if internal.get("eks").is_some() {
            continue;
        }
        if internal["nextAttempt"].as_i64().unwrap_or(0) > now {
            continue;
        }
        if let Some(task) = internal.get("targetTask") {
            if internal["targetRetryAt"].as_i64().unwrap_or(0) > now {
                continue;
            }
            return Ok(Some(Job {
                ctx,
                name,
                task: task.clone(),
                owner: required(&group, "AutoScalingGroupARN")?.to_owned(),
                remote: false,
            }));
        }
        let checked = if internal.get("task").is_some() {
            match target_catalog::fetch(app, &ctx, &group, &internal).await {
                Ok(targets) => json!({"targets":targets}),
                Err(error) => {
                    tracing::warn!(%name,%error,"Auto Scaling target lookup will retry");
                    continue;
                }
            }
        } else {
            match catalog::fetch(app, &ctx, &group, &internal, None).await {
                Ok(checked) => checked,
                Err(error) => {
                    tracing::warn!(%name,%error,"Auto Scaling EC2 lookup will retry");
                    continue;
                }
            }
        };
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        if load(&tx, &ctx, &name)? != (group.clone(), internal.clone())
            || !catalog::unchanged(&tx, &ctx, &checked)?
        {
            continue;
        }
        let remote = catalog::remote(&tx, &internal)?;
        let owner = required(&group, "AutoScalingGroupARN")?.to_owned();
        // Preserve local members and in-flight work until EC2 returns. Empty
        // groups can still report launch failures and finish deletion.
        if !remote
            && !cfg!(feature = "ec2")
            && (internal.get("task").is_some()
                || group["Instances"]
                    .as_array()
                    .is_some_and(|rows| !rows.is_empty())
                || internal["warm"]
                    .as_array()
                    .is_some_and(|rows| !rows.is_empty()))
        {
            continue;
        }
        let ec2_restarted = checked["remote"] == true
            && checked["generation"].is_string()
            && internal["ec2Generation"] != checked["generation"];
        if internal["recoverHealth"] == true || (ec2_restarted && group["HealthCheckType"] == "ELB")
        {
            // EC2 recovery reboots its guests even when this process stays alive.
            // Renew their health grace without resetting their age or warmup.
            if !internal["healthStarts"].is_object() {
                internal["healthStarts"] = json!({});
            }
            for member in group["Instances"].as_array().into_iter().flatten() {
                let id = required(member, "InstanceId")?;
                if catalog::resource(&tx, &ctx, "instance", id, &checked)
                    .is_ok_and(|i| i["instanceState"]["name"] == "running")
                {
                    internal["healthStarts"][id] = json!(now);
                }
            }
            internal
                .as_object_mut()
                .expect("internal")
                .remove("recoverHealth");
        }
        if ec2_restarted {
            internal["ec2Generation"] = checked["generation"].clone();
        }
        if internal.get("task").is_some() && internal["elbv2Owner"] == "remote" {
            targets::reconcile(&tx, &ctx, &group, &mut internal, &checked)?;
            if let Some(task) = internal.get("targetTask").cloned() {
                save(&tx, &ctx, &group, &internal)?;
                tx.commit()?;
                return Ok(Some(Job {
                    ctx,
                    name,
                    task,
                    owner,
                    remote: false,
                }));
            }
        }
        if let Some(task) = internal.get("task") {
            if lifecycle::waiting(&internal, text(task, "instance")) {
                continue;
            }
            if task["readyAt"].as_i64().unwrap_or(0) > chrono::Utc::now().timestamp_millis() {
                continue;
            }
            let mut task = task.clone();
            if task["reuse"] == true
                && internal["lifecycleAbandoned"][text(&task, "instance")] == true
            {
                task["kind"] = json!("terminate");
                task["reuse"] = json!(false);
                internal["task"] = task.clone();
                save(&tx, &ctx, &group, &internal)?;
            }
            let job = Job {
                ctx,
                name,
                task,
                owner,
                remote,
            };
            tx.commit()?;
            return Ok(Some(job));
        }
        let deleting = internal["deleting"] == true;
        let mut members = group["Instances"].as_array().cloned().unwrap_or_default();
        let mut removed = BTreeSet::new();
        for member in &mut members {
            let id = required(member, "InstanceId")?;
            match catalog::resource(&tx, &ctx, "instance", id, &checked) {
                Ok(instance)
                    if matches!(
                        text(&instance["instanceState"], "name"),
                        "terminated" | "shutting-down"
                    ) =>
                {
                    removed.insert(id.to_owned());
                }
                Ok(instance) => {
                    let target_unhealthy = member["LifecycleState"] != "Standby"
                        && group["HealthCheckType"] == "ELB"
                        && now - health_start(&internal, id)
                            >= group["HealthCheckGracePeriod"].as_i64().unwrap_or(0)
                        && targets::unhealthy(&tx, &ctx, &group, id, &checked)?;
                    if member["LifecycleState"] != "Standby"
                        && (instance["instanceState"]["name"] == "stopped" || target_unhealthy)
                    {
                        member["HealthStatus"] = json!("Unhealthy");
                    }
                    member["InstanceType"] = instance["instanceType"].clone();
                }
                Err(e) if e.code == "InvalidInstanceID.NotFound" => {
                    removed.insert(id.to_owned());
                }
                Err(e) => return Err(e),
            }
        }
        members.retain(|m| !removed.contains(text(m, "InstanceId")));
        for id in &removed {
            lifecycle::removed(&tx, &ctx, &mut group, &mut internal, id, now)?;
            internal["memberTimes"]
                .as_object_mut()
                .expect("member times")
                .remove(id);
            if let Some(bypass) = internal["bypassGrace"].as_object_mut() {
                bypass.remove(id);
            }
            if let Some(warmups) = internal["memberWarmups"].as_object_mut() {
                warmups.remove(id);
            }
            if let Some(starts) = internal["healthStarts"].as_object_mut() {
                starts.remove(id);
            }
            if let Some(subnets) = internal["subnets"].as_object_mut() {
                subnets.remove(id);
            }
        }
        group["Instances"] = json!(members);
        let active_count = members
            .iter()
            .filter(|m| m["LifecycleState"] != "Standby")
            .count();
        if let Some(launches) = internal["stepLaunches"].as_array_mut() {
            launches.retain(|l| l["to"].as_i64().is_some_and(|to| to > active_count as i64));
        }
        targets::reconcile(&tx, &ctx, &group, &mut internal, &checked)?;
        if let Some(task) = internal.get("targetTask").cloned() {
            save(&tx, &ctx, &group, &internal)?;
            tx.commit()?;
            return Ok(Some(Job {
                ctx,
                name,
                task,
                owner,
                remote: false,
            }));
        }
        let mut warm = internal["warm"].as_array().cloned().unwrap_or_default();
        let mut alive = Vec::new();
        for mut member in warm.drain(..) {
            let iid = required(&member, "InstanceId")?;
            match catalog::resource(
                &tx,
                &ctx,
                "instance",
                required(&member, "InstanceId")?,
                &checked,
            ) {
                Ok(instance)
                    if matches!(
                        text(&instance["instanceState"], "name"),
                        "terminated" | "shutting-down"
                    ) =>
                {
                    lifecycle::removed(&tx, &ctx, &mut group, &mut internal, iid, now)?
                }
                Err(error) if error.code == "InvalidInstanceID.NotFound" => {
                    lifecycle::removed(&tx, &ctx, &mut group, &mut internal, iid, now)?
                }
                Err(error) => return Err(error),
                Ok(_) if lifecycle::waiting(&internal, iid) => alive.push(member),
                Ok(instance) => {
                    member["LifecycleState"] =
                        json!(match text(&instance["instanceState"], "name") {
                            "running" => "Warmed:Running",
                            "stopped" => "Warmed:Stopped",
                            _ => "Warmed:Pending",
                        });
                    alive.push(member);
                }
            }
        }
        warm = alive;
        if group["WarmPoolConfiguration"].is_object() || internal["warm"].is_array() {
            internal["warm"] = json!(warm);
        }
        if group["WarmPoolConfiguration"].is_object() {
            group["WarmPoolSize"] = json!(warm.len());
            if group["WarmPoolConfiguration"]["Status"] == "PendingDelete" && warm.is_empty() {
                group
                    .as_object_mut()
                    .expect("group")
                    .remove("WarmPoolConfiguration");
                group.as_object_mut().expect("group").remove("WarmPoolSize");
            }
        }
        if deleting && members.is_empty() && warm.is_empty() {
            tx.execute(
                "DELETE FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            tx.commit()?;
            continue;
        }
        let desired = group["DesiredCapacity"].as_u64().unwrap_or(0) as usize;
        let grace = group["HealthCheckGracePeriod"].as_i64().unwrap_or(0);
        let unhealthy = members.iter().find(|m| {
            m["LifecycleState"] == "InService"
                && m["HealthStatus"] == "Unhealthy"
                && (internal["bypassGrace"][text(m, "InstanceId")] == true
                    || now - health_start(&internal, text(m, "InstanceId")) >= grace)
        });
        let abandoned = members
            .iter()
            .find(|m| internal["lifecycleAbandoned"][text(m, "InstanceId")] == true);
        let terminate = if abandoned.is_some() {
            abandoned
        } else if deleting {
            members.first()
        } else if !suspended(&group, "Terminate") {
            if unhealthy.is_some() && !suspended(&group, "ReplaceUnhealthy") {
                unhealthy
            } else if active_count > desired {
                let newest = group["TerminationPolicies"]
                    .as_array()
                    .and_then(|policies| policies.first())
                    .is_some_and(|policy| policy == "NewestInstance");
                members
                    .iter()
                    .filter(|m| {
                        m["ProtectedFromScaleIn"] != true && m["LifecycleState"] == "InService"
                    })
                    .min_by_key(|m| {
                        let time = internal["memberTimes"][text(m, "InstanceId")]
                            .as_i64()
                            .unwrap_or(0);
                        if newest { -time } else { time }
                    })
            } else {
                None
            }
        } else {
            None
        };
        let id = uuid::Uuid::new_v4().to_string();
        let replacing = internal["healthReplacement"].is_object();
        let mut refresh = if replacing {
            None
        } else {
            refreshes::plan(&tx, &ctx, &mut group, &internal, now, &checked)?
        };
        if refresh.is_none() {
            refresh =
                health_replacement(&tx, &ctx, &group, &mut internal, unhealthy, now, &checked)?;
        }
        let pool = &group["WarmPoolConfiguration"];
        let pool_enabled = pool.is_object() && pool["Status"] != "PendingDelete" && !deleting;
        let pool_target = warm_pool::desired(&group) as usize;
        let pool_running = pool["PoolState"] == "Running";
        let reuse = pool_enabled && pool["InstanceReusePolicy"]["ReuseOnScaleIn"] == true;
        let ready = warm
            .iter()
            .find(|m| !lifecycle::waiting(&internal, text(m, "InstanceId")));
        let rejected = warm
            .iter()
            .find(|m| internal["lifecycleAbandoned"][text(m, "InstanceId")] == true);
        let trim = (!pool_enabled || (active_count >= desired && warm.len() > pool_target))
            && (deleting || pool["Status"] == "PendingDelete" || !suspended(&group, "Terminate"));
        let task = if let Some(member) = rejected.or(ready.filter(|_| trim)) {
            let iid = required(member, "InstanceId")?;
            Some(
                json!({"kind":"terminate","id":id,"instance":iid,"warm":true,"request":{"InstanceId.1":iid}}),
            )
        } else if let Some(intent) = refresh {
            match text(&intent, "kind") {
                "launch" => {
                    let mut selected = group.clone();
                    if intent["template"]["LaunchTemplateId"].is_string() {
                        selected
                            .as_object_mut()
                            .expect("group")
                            .remove("LaunchConfigurationName");
                        selected["LaunchTemplate"] = intent["template"].clone();
                    }
                    match prepare_launch(&tx, &ctx, &selected, &internal, &id, now, &checked) {
                        Ok(mut task) => {
                            task["refresh"] = intent["refresh"].clone();
                            if intent["warm"] == true {
                                task["warm"] = json!(true);
                            }
                            if intent.get("warmup").is_some() {
                                task["warmup"] = intent["warmup"].clone();
                            }
                            task["healthReplacement"] = intent["healthReplacement"].clone();
                            Some(task)
                        }
                        Err(error) => {
                            refreshes::delivered(&tx, &ctx, &intent, None, Some(&error.message))?;
                            if intent["healthReplacement"] == true {
                                let doc = json!({"ActivityId":id,"AutoScalingGroupName":name,"Description":"Launching a replacement EC2 instance","Cause":"Replacing an unhealthy instance","StartTime":chrono::Utc::now().to_rfc3339(),"EndTime":chrono::Utc::now().to_rfc3339(),"StatusCode":"Failed","StatusMessage":error.message,"Progress":0,"Details":"{}"});
                                activity(&tx, &ctx, &name, &id, &doc)?;
                                internal["nextAttempt"] = json!(now + 10);
                            }
                            None
                        }
                    }
                }
                "terminate" | "stop" | "start" if intent["warm"] == true => {
                    let iid = required(&intent, "instance")?;
                    Some(
                        json!({"kind":intent["kind"],"id":id,"instance":iid,"warm":true,
                        "request":{"InstanceId.1":iid},"refresh":intent["refresh"]}),
                    )
                }
                "terminate" => {
                    let iid = required(&intent, "instance")?;
                    for member in group["Instances"].as_array_mut().expect("instances") {
                        if member["InstanceId"] == iid {
                            member["LifecycleState"] = json!("Terminating");
                        }
                    }
                    Some(
                        json!({"kind":"terminate","id":id,"instance":iid,"request":{"InstanceId.1":iid},"refresh":intent["refresh"]}),
                    )
                }
                _ => None,
            }
        } else if let Some(member) = terminate {
            let iid = required(member, "InstanceId")?;
            for member in group["Instances"].as_array_mut().expect("instances") {
                if member["InstanceId"] == iid {
                    member["LifecycleState"] = json!("Terminating");
                }
            }
            if reuse
                && !deleting
                && unhealthy.is_none()
                && abandoned.is_none()
                && warm.len() < pool_target
            {
                Some(
                    json!({"kind":if pool_running {"start"} else {"stop"},"id":id,"instance":iid,"reuse":true,"warm":true,"request":{"InstanceId.1":iid}}),
                )
            } else {
                Some(
                    json!({"kind":"terminate","id":id,"instance":iid,"request":{"InstanceId.1":iid}}),
                )
            }
        } else if active_count < desired
            && pool_enabled
            && !suspended(&group, "Launch")
            && let Some(member) = ready
        {
            let iid = required(member, "InstanceId")?;
            Some(
                json!({"kind":"start","id":id,"instance":iid,"promote":true,"request":{"InstanceId.1":iid}}),
            )
        } else if !suspended(&group, "Launch") {
            if active_count >= desired
                && pool_enabled
                && let Some(member) = warm.iter().find(|m| {
                    !lifecycle::waiting(&internal, text(m, "InstanceId"))
                        && m["LifecycleState"]
                            != if pool_running {
                                "Warmed:Running"
                            } else {
                                "Warmed:Stopped"
                            }
                })
            {
                let iid = required(member, "InstanceId")?;
                Some(
                    json!({"kind":if pool_running {"start"} else {"stop"},"id":id,"instance":iid,"warm":true,"request":{"InstanceId.1":iid}}),
                )
            } else if active_count < desired || (pool_enabled && warm.len() < pool_target) {
                match prepare_launch(&tx, &ctx, &group, &internal, &id, now, &checked) {
                    Ok(mut task) => {
                        if active_count >= desired {
                            task["warm"] = json!(true);
                        }
                        Some(task)
                    }
                    Err(error) => {
                        let doc = json!({"ActivityId":id,"AutoScalingGroupName":name,"Description":"Launching an EC2 instance","Cause":"Desired capacity exceeds current capacity","StartTime":chrono::Utc::now().to_rfc3339(),"EndTime":chrono::Utc::now().to_rfc3339(),"StatusCode":"Failed","StatusMessage":error.message,"Progress":0,"Details":"{}"});
                        activity(&tx, &ctx, &name, &id, &doc)?;
                        internal["nextAttempt"] = json!(now + 10);
                        save(&tx, &ctx, &group, &internal)?;
                        tx.commit()?;
                        continue;
                    }
                }
            } else {
                None
            }
        } else {
            None
        };
        if let Some(task) = task {
            let task = {
                let mut task = task;
                targets::reconcile(&tx, &ctx, &group, &mut internal, &checked)?;
                if task["kind"] == "terminate" || task["reuse"] == true {
                    task["readyAt"] = json!(targets::termination_deadline(
                        &tx,
                        &ctx,
                        &group,
                        &internal,
                        required(&task, "instance")?,
                        &checked
                    )?);
                }
                task
            };
            let held = if task["reuse"] == true {
                let iid = required(&task, "instance")?;
                let members = group["Instances"].as_array_mut().expect("instances");
                let index = members
                    .iter()
                    .position(|m| m["InstanceId"] == iid)
                    .expect("scale-in member");
                let mut member = members.remove(index);
                member["LifecycleState"] = json!("Warmed:Pending");
                internal["warm"]
                    .as_array_mut()
                    .expect("warm pool")
                    .push(member);
                group["WarmPoolSize"] = json!(warm.len() + 1);
                lifecycle::begin(
                    &tx,
                    &ctx,
                    &mut group,
                    &mut internal,
                    iid,
                    "AutoScalingGroup",
                    "WarmPool",
                    &id,
                    now,
                )?
            } else if task["kind"] == "terminate" && rejected.is_none() {
                lifecycle::begin(
                    &tx,
                    &ctx,
                    &mut group,
                    &mut internal,
                    required(&task, "instance")?,
                    if task["warm"] == true {
                        "WarmPool"
                    } else {
                        "AutoScalingGroup"
                    },
                    "EC2",
                    &id,
                    now,
                )?
            } else {
                false
            };
            let doc = json!({"ActivityId":id,"AutoScalingGroupName":name,"Description":match text(&task,"kind") {"launch"=>"Launching an EC2 instance","start"=>"Starting a warm pool instance","stop"=>"Stopping a warm pool instance",_=>"Terminating an EC2 instance"},"Cause":if deleting{"Deleting the Auto Scaling group"}else{"Reconciling instance health and desired capacity"},"StartTime":chrono::Utc::now().to_rfc3339(),"StatusCode":"InProgress","Progress":0,"Details":"{}"});
            activity(&tx, &ctx, &name, &id, &doc)?;
            internal["task"] = task.clone();
            save(&tx, &ctx, &group, &internal)?;
            let target_task = internal.get("targetTask").cloned();
            tx.commit()?;
            if let Some(task) = target_task {
                return Ok(Some(Job {
                    ctx,
                    name,
                    task,
                    owner,
                    remote: false,
                }));
            }
            if held {
                continue;
            }
            if task["readyAt"].as_i64().unwrap_or(0) > chrono::Utc::now().timestamp_millis() {
                return Ok(None);
            }
            return Ok(Some(Job {
                ctx,
                name,
                task,
                owner,
                remote,
            }));
        }
        save(&tx, &ctx, &group, &internal)?;
        tx.commit()?;
    }
    Ok(None)
}
async fn deliver(app: &Arc<App>, job: Job) -> Result<(), Error> {
    if job.task["kind"] == "targets" {
        return target_catalog::deliver(app, &job.ctx, &job.name, &job.task).await;
    }
    let result = if job.remote {
        match app.services.as_ref() {
            Some(services) => {
                services
                    .json(
                        &job.ctx,
                        "ec2",
                        "AwsEmulatedEc2.ExecuteAutoScalingInstance",
                        &json!({"owner":job.owner,"name":job.name,"task":job.task}),
                    )
                    .await
            }
            None => Err(Error::unsupported("Auto Scaling requires discovered EC2")),
        }
    } else {
        #[cfg(feature = "ec2")]
        {
            if job.task["kind"] == "launch" {
                if let Some(id) = job.task["instance"].as_str() {
                    let db = app.store.lock()?;
                    ec2::load(&db, &job.ctx, "instance", id)
                        .map(|instance| json!({"instancesSet":[instance]}))
                } else {
                    ec2::handle(app, &job.ctx, "RunInstances", &job.task["request"]).await
                }
            } else if job.task["kind"] == "start" || job.task["kind"] == "stop" {
                let state = {
                    let db = app.store.lock()?;
                    ec2::load(&db, &job.ctx, "instance", text(&job.task, "instance"))
                };
                let wanted = if job.task["kind"] == "start" {
                    "running"
                } else {
                    "stopped"
                };
                match state {
                    Err(error) => Err(error),
                    Ok(state)
                        if state["instanceState"]["name"] == wanted
                            || matches!(
                                text(&state["instanceState"], "name"),
                                "pending" | "stopping"
                            ) =>
                    {
                        Ok(json!({"instancesSet":[state]}))
                    }
                    Ok(_) => {
                        let action = if job.task["kind"] == "start" {
                            "StartInstances"
                        } else {
                            "StopInstances"
                        };
                        match ec2::handle(app, &job.ctx, action, &job.task["request"]).await {
                            Ok(_) => {
                                let db = app.store.lock()?;
                                ec2::load(&db, &job.ctx, "instance", text(&job.task, "instance"))
                                    .map(|instance| json!({"instancesSet":[instance]}))
                            }
                            Err(error) => Err(error),
                        }
                    }
                }
            } else {
                // Auto Scaling owns termination of its members; EC2 API termination
                // protection does not protect an instance from its owning group.
                let update = json!({"InstanceId":job.task["instance"],"DisableApiTermination.Value":"false"});
                let state = {
                    let db = app.store.lock()?;
                    ec2::load(&db, &job.ctx, "instance", text(&job.task, "instance"))
                };
                match state {
                    Ok(state) if state["instanceState"]["name"] == "terminated" => Ok(json!({})),
                    Err(e) if e.code == "InvalidInstanceID.NotFound" => Ok(json!({})),
                    Err(e) => Err(e),
                    _ => match ec2::handle(app, &job.ctx, "ModifyInstanceAttribute", &update).await
                    {
                        Ok(_) => {
                            ec2::handle(app, &job.ctx, "TerminateInstances", &job.task["request"])
                                .await
                        }
                        Err(e) => Err(e),
                    },
                }
            }
        }
        #[cfg(not(feature = "ec2"))]
        {
            Err(Error::unsupported(
                "Restore EC2 to run the saved local Auto Scaling operation",
            ))
        }
    };
    let result = match result {
        Err(error)
            if job.task["kind"] == "terminate" && error.code == "InvalidInstanceID.NotFound" =>
        {
            Ok(json!({}))
        }
        result => result,
    };
    let result = result.and_then(|result| {
        let instance = &result["instancesSet"][0];
        if job.task["kind"] == "launch"
            && !matches!(
                text(&instance["instanceState"], "name"),
                "running" | "pending"
            )
        {
            Err(Error::new(
                "LaunchFailure",
                instance["stateReason"]["message"]
                    .as_str()
                    .unwrap_or("The instance failed to start"),
            ))
        } else if (job.task["kind"] == "start" || job.task["kind"] == "stop")
            && !matches!(
                text(&instance["instanceState"], "name"),
                "running" | "pending" | "stopping" | "stopped"
            )
        {
            Err(Error::new(
                "InstanceStateFailure",
                "The warm pool instance is no longer available",
            ))
        } else {
            Ok(result)
        }
    });
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let (mut group, mut internal) = load(&tx, &job.ctx, &job.name)?;
    let raw: String = tx.query_row(
        "SELECT document FROM autoscaling_activities WHERE id=?1",
        [text(&job.task, "id")],
        |r| r.get(0),
    )?;
    let mut doc: Value = serde_json::from_str(&raw)?;
    let now = chrono::Utc::now().timestamp();
    match result {
        Ok(result) => {
            if job.task["kind"] == "launch" {
                let instance = &result["instancesSet"][0];
                let id = required(instance, "instanceId")?;
                if instance["instanceState"]["name"] == "pending" {
                    internal["task"]["instance"] = json!(id);
                    internal["task"]["readyAt"] =
                        json!(chrono::Utc::now().timestamp_millis() + 500);
                    save(&tx, &job.ctx, &group, &internal)?;
                    tx.commit()?;
                    return Ok(());
                }
                #[cfg(feature = "ec2")]
                if !job.remote {
                    let mut persisted = ec2::load(&tx, &job.ctx, "instance", id)?;
                    let tags = persisted["tagSet"].as_array_mut().expect("tags");
                    tags.retain(|v| v["key"] != "aws:autoscaling:groupName");
                    tags.push(json!({"key":"aws:autoscaling:groupName","value":job.name}));
                    ec2::save(&tx, &job.ctx, "instance", id, &persisted)?;
                }
                let mut member = json!({"InstanceId":id,"InstanceType":instance["instanceType"],"AvailabilityZone":instance["placement"]["availabilityZone"],"LifecycleState":"InService","HealthStatus":if instance["instanceState"]["name"]=="running"{"Healthy"}else{"Unhealthy"},"ProtectedFromScaleIn":job.task["protected"]});
                if job.task["configuration"].is_string() {
                    member["LaunchConfigurationName"] = job.task["configuration"].clone();
                } else {
                    member["LaunchTemplate"] = job.task["template"].clone();
                }
                if job.task["warm"] == true {
                    member["LifecycleState"] = json!("Warmed:Running");
                    internal["warm"]
                        .as_array_mut()
                        .expect("warm pool")
                        .push(member);
                } else {
                    group["Instances"]
                        .as_array_mut()
                        .expect("instances")
                        .push(member);
                }
                internal["memberTimes"][id] = json!(now);
                lifecycle::begin(
                    &tx,
                    &job.ctx,
                    &mut group,
                    &mut internal,
                    id,
                    "EC2",
                    if job.task["warm"] == true {
                        "WarmPool"
                    } else {
                        "AutoScalingGroup"
                    },
                    text(&job.task, "id"),
                    now,
                )?;
                if job.task["healthReplacement"] == true {
                    internal["healthReplacement"]["new"] = json!(id);
                }
                if let Some(warmup) = job.task["warmup"].as_i64() {
                    if !internal["memberWarmups"].is_object() {
                        internal["memberWarmups"] = json!({});
                    }
                    internal["memberWarmups"][id] = json!(now.saturating_add(warmup));
                }
                if !internal["subnets"].is_object() {
                    internal["subnets"] = json!({});
                }
                internal["subnets"][id] = job.task["subnet"].clone();
                if let Some(failures) = internal["failedSubnets"].as_object_mut() {
                    failures.remove(text(&job.task, "subnet"));
                }
                refreshes::delivered(&tx, &job.ctx, &job.task, Some(id), None)?;
                doc["Description"] = json!(format!("Launching a new EC2 instance: {id}"));
            } else if job.task["kind"] == "start" || job.task["kind"] == "stop" {
                let wanted = if job.task["kind"] == "start" {
                    "running"
                } else {
                    "stopped"
                };
                if result["instancesSet"][0]["instanceState"]["name"] != wanted {
                    internal["task"]["readyAt"] =
                        json!(chrono::Utc::now().timestamp_millis() + 500);
                    save(&tx, &job.ctx, &group, &internal)?;
                    tx.commit()?;
                    return Ok(());
                }
                let id = required(&job.task, "instance")?;
                // Older persisted reuse tasks still have the instance in the active group.
                if job.task["reuse"] == true
                    && group["Instances"]
                        .as_array()
                        .is_some_and(|rows| rows.iter().any(|m| m["InstanceId"] == id))
                {
                    let members = group["Instances"].as_array_mut().expect("instances");
                    let index = members
                        .iter()
                        .position(|m| m["InstanceId"] == id)
                        .ok_or_else(|| invalid("Missing reused instance"))?;
                    let member = members.remove(index);
                    internal["warm"]
                        .as_array_mut()
                        .expect("warm pool")
                        .push(member);
                }
                let warm = internal["warm"].as_array_mut().expect("warm pool");
                let index = warm
                    .iter()
                    .position(|m| m["InstanceId"] == id)
                    .ok_or_else(|| invalid("Missing warm instance"))?;
                if job.task["promote"] == true {
                    let mut member = warm.remove(index);
                    member["LifecycleState"] = json!("InService");
                    member["HealthStatus"] = json!("Healthy");
                    group["Instances"]
                        .as_array_mut()
                        .expect("instances")
                        .push(member);
                    if !internal["healthStarts"].is_object() {
                        internal["healthStarts"] = json!({});
                    }
                    internal["healthStarts"][id] = json!(now);
                    if let Some(warmup) = group["DefaultInstanceWarmup"].as_i64() {
                        if !internal["memberWarmups"].is_object() {
                            internal["memberWarmups"] = json!({});
                        }
                        internal["memberWarmups"][id] = json!(now.saturating_add(warmup));
                    }
                    lifecycle::begin(
                        &tx,
                        &job.ctx,
                        &mut group,
                        &mut internal,
                        id,
                        "WarmPool",
                        "AutoScalingGroup",
                        text(&job.task, "id"),
                        now,
                    )?;
                } else {
                    warm[index]["LifecycleState"] = json!(if wanted == "running" {
                        "Warmed:Running"
                    } else {
                        "Warmed:Stopped"
                    });
                }
                doc["Description"] = json!(format!("Changing warm pool instance state: {id}"));
            } else {
                let id = required(&job.task, "instance")?;
                if let Some(warm) = internal["warm"].as_array_mut() {
                    warm.retain(|m| m["InstanceId"] != id);
                }
                group["Instances"]
                    .as_array_mut()
                    .expect("instances")
                    .retain(|i| i["InstanceId"] != id);
                if let Some(abandoned) = internal["lifecycleAbandoned"].as_object_mut() {
                    abandoned.remove(id);
                }
                if let Some(actions) = internal["lifecycleActions"].as_array_mut() {
                    actions.retain(|a| a["instance"] != id);
                }
                internal["memberTimes"]
                    .as_object_mut()
                    .expect("member times")
                    .remove(id);
                if let Some(bypass) = internal["bypassGrace"].as_object_mut() {
                    bypass.remove(id);
                }
                if let Some(warmups) = internal["memberWarmups"].as_object_mut() {
                    warmups.remove(id);
                }
                if let Some(starts) = internal["healthStarts"].as_object_mut() {
                    starts.remove(id);
                }
                if let Some(subnets) = internal["subnets"].as_object_mut() {
                    subnets.remove(id);
                }
                doc["Description"] = json!(format!("Terminating EC2 instance: {id}"));
            }
            doc["StatusCode"] = json!(if (job.task["kind"] == "launch"
                || job.task["promote"] == true)
                && lifecycle::waiting(&internal, text(&result["instancesSet"][0], "instanceId"))
            {
                "MidLifecycleAction"
            } else {
                "Successful"
            });
            if doc["StatusCode"] == "Successful"
                && (job.task["warm"] != true || job.task["reuse"] == true)
            {
                internal["lastScale"] = json!(now);
            }
            doc.as_object_mut()
                .expect("activity")
                .remove("StatusMessage");
            doc["Progress"] = json!(100);
        }
        Err(error) => {
            if job.remote && (error.status.is_server_error() || error.code == "ServiceDisabled") {
                // An unavailable endpoint or lost reply cannot establish whether EC2
                // accepted a launch. Retain the same persisted client token and job.
                internal["task"]["readyAt"] = json!(chrono::Utc::now().timestamp_millis() + 1000);
                doc["StatusMessage"] =
                    json!(format!("EC2 operation will retry: {}", error.message));
                activity(&tx, &job.ctx, &job.name, text(&job.task, "id"), &doc)?;
                save(&tx, &job.ctx, &group, &internal)?;
                tx.commit()?;
                return Ok(());
            }
            refreshes::delivered(
                &tx,
                &job.ctx,
                &job.task,
                None,
                Some(&format!("{}: {}", error.code, error.message)),
            )?;
            if job.task["kind"] == "launch" {
                if !internal["failedSubnets"].is_object() {
                    internal["failedSubnets"] = json!({});
                }
                internal["failedSubnets"][text(&job.task, "subnet")] = json!(now);
            }
            doc["StatusCode"] = json!("Failed");
            doc["StatusMessage"] = json!(format!("{}: {}", error.code, error.message));
            internal["nextAttempt"] = json!(now + 10);
            for instance in group["Instances"].as_array_mut().expect("instances") {
                if instance["InstanceId"] == job.task["instance"] {
                    instance["LifecycleState"] = json!("InService");
                }
            }
        }
    }
    if doc["StatusCode"] != "MidLifecycleAction" {
        doc["EndTime"] = json!(chrono::Utc::now().to_rfc3339());
    } else {
        doc["Progress"] = json!(50);
    }
    activity(&tx, &job.ctx, &job.name, text(&job.task, "id"), &doc)?;
    internal.as_object_mut().expect("internal").remove("task");
    if !job.remote && internal["elbv2Owner"] != "remote" {
        targets::reconcile(&tx, &job.ctx, &group, &mut internal, &Value::Null)?;
    }
    if group["WarmPoolConfiguration"].is_object() {
        group["WarmPoolSize"] = json!(internal["warm"].as_array().map_or(0, Vec::len));
    }
    save(&tx, &job.ctx, &group, &internal)?;
    tx.commit()?;
    Ok(())
}
pub(crate) async fn monitor(app: Weak<App>) {
    let mut interval = tokio::time::interval(Duration::from_millis(200));
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) = notifications::deliver(&app) {
            tracing::warn!(%error,"Auto Scaling notification delivery will retry");
        }
        if let Err(error) = target_catalog::cleanup(&app).await {
            tracing::warn!(%error,"Auto Scaling target reference cleanup will retry");
        }
        if let Err(error) =
            metrics::sample(&app.store, &app.endpoint, chrono::Utc::now().timestamp())
        {
            tracing::warn!(%error,"Auto Scaling metric sampling will retry");
        }
        match claim(&app).await {
            Ok(Some(job)) => {
                if let Err(error) = deliver(&app, job).await {
                    tracing::error!(%error,"Auto Scaling activity failed");
                }
            }
            Ok(None) => {}
            Err(error) => tracing::error!(%error,"Could not reconcile Auto Scaling groups"),
        }
    }
}

#[cfg(test)]
mod account_tests {
    use super::*;
    #[test]
    fn account_health_replacement_preserves_original_through_retry_and_warmup() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE autoscaling_account_settings(account TEXT,region TEXT,name TEXT,value TEXT); INSERT INTO autoscaling_account_settings VALUES('test','us-east-1','launchBeforeTerminate','enabled');").unwrap();
        let ctx = Context {
            account: "test".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let old =
            json!({"InstanceId":"old","LifecycleState":"InService","HealthStatus":"Unhealthy"});
        let new = json!({"InstanceId":"new","LifecycleState":"InService","HealthStatus":"Healthy"});
        let mut group = json!({"Instances":[old],"SuspendedProcesses":[],"DefaultInstanceWarmup":10,"HealthCheckGracePeriod":0,"DesiredCapacity":1});
        let mut internal = json!({"memberTimes":{"old":0,"new":100}});
        let checked =
            json!({"remote":true,"instances":{"new":{"instanceState":{"name":"running"}}}});
        for _ in 0..2 {
            let intent =
                health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 100, &checked)
                    .unwrap()
                    .unwrap();
            assert_eq!(intent["kind"], "launch");
            assert_eq!(internal["healthReplacement"]["old"], "old");
        }
        group["SuspendedProcesses"] = json!([{"ProcessName":"Launch"}]);
        assert_eq!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 100, &checked)
                .unwrap()
                .unwrap()["kind"],
            "wait"
        );
        group["SuspendedProcesses"] = json!([]);
        group["Instances"] = json!([old, new]);
        internal["healthReplacement"]["new"] = json!("new");
        // Serialized state is sufficient to resume the pair after a restart.
        internal = serde_json::from_str(&internal.to_string()).unwrap();
        assert_eq!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 109, &checked)
                .unwrap()
                .unwrap()["kind"],
            "wait"
        );
        assert_eq!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 110, &checked)
                .unwrap()
                .unwrap(),
            json!({"kind":"terminate","instance":"old"})
        );
        group["Instances"][1]["HealthStatus"] = json!("Unhealthy");
        assert_eq!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 110, &checked)
                .unwrap()
                .unwrap(),
            json!({"kind":"terminate","instance":"new"})
        );
        group["Instances"] = json!([old]);
        assert_eq!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 110, &checked)
                .unwrap()
                .unwrap()["kind"],
            "launch"
        );
        group["DesiredCapacity"] = json!(0);
        assert!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 110, &checked)
                .unwrap()
                .is_none()
        );
        assert!(internal.get("healthReplacement").is_none());
        group["DesiredCapacity"] = json!(1);
        group["Instances"] = json!([old, new]);
        assert!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 110, &checked)
                .unwrap()
                .is_none()
        );
        group["Instances"] = json!([old]);
        health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 110, &checked).unwrap();
        group["Instances"][0]["HealthStatus"] = json!("Healthy");
        assert!(
            health_replacement(&db, &ctx, &group, &mut internal, None, 110, &checked)
                .unwrap()
                .is_none()
        );
        assert!(internal.get("healthReplacement").is_none());
        group["Instances"] = json!([old]);
        db.execute(
            "UPDATE autoscaling_account_settings SET value='disabled'",
            [],
        )
        .unwrap();
        assert!(
            health_replacement(&db, &ctx, &group, &mut internal, Some(&old), 110, &checked)
                .unwrap()
                .is_none()
        );
        assert!(internal.get("healthReplacement").is_none());
    }
}
