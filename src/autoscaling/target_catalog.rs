//! Target ownership, live health, and durable registration across ELB processes.
use super::*;

pub(super) fn remote(db: &Connection, internal: &Value) -> Result<bool, Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='elbv2_resources')",
        [],
        |r| r.get(0),
    )?;
    Ok(internal["elbv2Owner"] == "remote" || !local)
}
async fn call(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let services = app
        .services
        .as_ref()
        .ok_or_else(|| Error::unsupported("Auto Scaling target groups require discovered ELB"))?;
    services
        .json(
            ctx,
            "elasticloadbalancing",
            &format!("AwsEmulatedElbv2.{action}"),
            input,
        )
        .await
}
fn check(value: &Value, owner: &Value, token: &Value) -> Result<(), Error> {
    if value["owner"] != *owner || value["token"] != *token || !value["groups"].is_object() {
        return Err(Error::internal("Invalid discovered Auto Scaling targets"));
    }
    Ok(())
}
pub(super) async fn fetch(
    app: &App,
    ctx: &Context,
    group: &Value,
    internal: &Value,
) -> Result<Value, Error> {
    if !internal["targetBinding"].is_string() {
        return Ok(Value::Null);
    }
    let response = call(
        app,
        ctx,
        "GetAutoScalingTargets",
        &json!({"owner":group["AutoScalingGroupARN"],"token":internal["targetBinding"]}),
    )
    .await?;
    check(
        &response,
        &group["AutoScalingGroupARN"],
        &internal["targetBinding"],
    )?;
    Ok(response)
}
pub(super) async fn prepare(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
    checked: &mut Value,
) -> Result<(), Error> {
    if !matches!(
        action,
        "CreateAutoScalingGroup"
            | "UpdateAutoScalingGroup"
            | "AttachLoadBalancerTargetGroups"
            | "DetachLoadBalancerTargetGroups"
    ) {
        return Ok(());
    }
    let (group, internal) = (&checked["current"], &checked["internal"]);
    let request = {
        let db = app.store.lock()?;
        if !remote(&db, internal)? {
            return Ok(());
        }
        let mut groups = targets::ids(&group["TargetGroupARNs"]);
        let supplied = strings(input, "TargetGroupARNs");
        match action {
            "AttachLoadBalancerTargetGroups" => groups.extend(supplied),
            "DetachLoadBalancerTargetGroups" => {
                for arn in supplied {
                    groups.remove(&arn);
                }
            }
            _ if !supplied.is_empty() => groups = supplied.into_iter().collect(),
            _ => {}
        }
        if groups.is_empty() && !internal["targetBinding"].is_string() {
            return Ok(());
        }
        let mut selected = group.clone();
        if let Some(subnets) = input.get("VPCZoneIdentifier") {
            selected["VPCZoneIdentifier"] = subnets.clone();
        }
        if selected.get("VPCZoneIdentifier").is_none() {
            for field in ["LaunchTemplateId", "LaunchTemplateName", "Version"] {
                if let Some(value) = input.get(format!("LaunchTemplate.{field}")) {
                    selected["LaunchTemplate"][field] = value.clone();
                }
            }
            if selected["LaunchTemplate"].get("Version").is_none() {
                selected["LaunchTemplate"]["Version"] = json!("$Default");
            }
            selected["VPCZoneIdentifier"] =
                catalog::template(&db, ctx, &selected, checked)?.0["NetworkInterface.1.SubnetId"]
                    .clone();
        }
        let subnet = required(&selected, "VPCZoneIdentifier")?
            .split(',')
            .next()
            .unwrap_or_default()
            .trim();
        let vpc = catalog::resource(&db, ctx, "subnet", subnet, checked)?["vpcId"].clone();
        if internal["targetBinding"].is_string()
            && groups == targets::ids(&group["TargetGroupARNs"])
        {
            for arn in &groups {
                if checked["targets"]["groups"][arn]["group"]["VpcId"] != vpc {
                    return Err(invalid("Target groups must belong to the group's VPC"));
                }
            }
            return Ok(());
        }
        json!({"owner":group["AutoScalingGroupARN"],"token":uuid::Uuid::new_v4().simple().to_string(),"groups":groups,"vpc":vpc})
    };
    app.store.lock()?.execute(
        "INSERT INTO autoscaling_target_references(token,account,region,owner) VALUES(?1,?2,?3,?4)",
        params![
            required(&request, "token")?,
            ctx.account,
            ctx.region,
            required(&request, "owner")?
        ],
    )?;
    let response = call(app, ctx, "AcquireAutoScalingTargets", &request)
        .await
        .map_err(|e| {
            if e.code == "TargetGroupNotFound" {
                invalid(e.message)
            } else {
                e
            }
        })?;
    check(&response, &request["owner"], &request["token"])?;
    checked["targets"] = response;
    checked["targetBinding"] = request["token"].clone();
    Ok(())
}
pub(super) fn bind(internal: &mut Value, checked: &Value) {
    if checked["targetBinding"].is_string() {
        internal["elbv2Owner"] = json!("remote");
        internal["targetBinding"] = checked["targetBinding"].clone();
    }
}
pub(super) fn plan(group: &Value, internal: &mut Value) {
    if internal.get("targetTask").is_some() {
        return;
    }
    let members = group["Instances"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|v| v["LifecycleState"] == "InService")
        .map(|v| v["InstanceId"].clone())
        .collect::<Vec<_>>();
    let mut desired = json!({});
    for arn in targets::ids(&group["TargetGroupARNs"]) {
        desired[arn] = json!(members);
    }
    if internal["registeredTargets"] == desired && internal["targetResync"] != true {
        return;
    }
    internal
        .as_object_mut()
        .expect("internal")
        .remove("targetResync");
    let revision = internal["targetRevision"].as_i64().unwrap_or(0) + 1;
    internal["targetRevision"] = json!(revision);
    internal["targetTask"] = json!({"kind":"targets","owner":group["AutoScalingGroupARN"],"token":internal["targetBinding"],"revision":revision,"targets":desired});
}
pub(super) async fn deliver(
    app: &App,
    ctx: &Context,
    name: &str,
    task: &Value,
) -> Result<(), Error> {
    let response = match call(app, ctx, "SyncAutoScalingTargets", task).await {
        Ok(response) => response,
        Err(error) => {
            let mut db = app.store.lock()?;
            let tx = db.transaction()?;
            let (group, mut internal) = load(&tx, ctx, name)?;
            if internal["targetTask"] == *task {
                let retry = chrono::Utc::now().timestamp() + 1;
                if error.code == "InvalidTarget" {
                    // ELB rejected the entire update before committing it. Refresh
                    // EC2 membership, then send a newer revision even if the desired
                    // registrations return to their last acknowledged state.
                    internal
                        .as_object_mut()
                        .expect("internal")
                        .remove("targetTask");
                    internal["targetResync"] = json!(true);
                    internal["nextAttempt"] =
                        json!(internal["nextAttempt"].as_i64().unwrap_or(0).max(retry));
                } else {
                    internal["targetRetryAt"] = json!(retry);
                }
                save(&tx, ctx, &group, &internal)?;
                tx.commit()?;
            }
            return Err(error);
        }
    };
    check(&response, &task["owner"], &task["token"])?;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let (group, mut internal) = load(&tx, ctx, name)?;
    if internal["targetTask"] != *task {
        return Ok(());
    }
    if !internal["detachingTargets"].is_object() {
        internal["detachingTargets"] = json!({});
    }
    for (arn, ids) in internal["registeredTargets"]
        .as_object()
        .cloned()
        .unwrap_or_default()
    {
        if task["targets"].get(&arn).is_none() {
            internal["detachingTargets"][arn] = ids;
        }
    }
    internal["registeredTargets"] = task["targets"].clone();
    internal
        .as_object_mut()
        .expect("internal")
        .remove("targetTask");
    if internal["task"]["kind"] == "terminate" {
        internal["task"]["readyAt"] = json!(targets::termination_deadline(
            &tx,
            ctx,
            &group,
            &internal,
            required(&internal["task"], "instance")?,
            &json!({"targets":response})
        )?);
    }
    save(&tx, ctx, &group, &internal)?;
    tx.commit()?;
    Ok(())
}

pub(super) async fn cleanup(app: &App) -> Result<(), Error> {
    let Ok(_operation) = app.store.autoscaling_targets.try_lock() else {
        return Ok(());
    };
    let rows = {
        let db = app.store.lock()?;
        let mut statement=db.prepare("SELECT token,account,region,owner FROM autoscaling_target_references r WHERE NOT EXISTS(SELECT 1 FROM autoscaling_groups g WHERE g.account=r.account AND g.region=r.region AND (json_extract(g.internal,'$.targetBinding')=r.token OR json_extract(g.internal,'$.targetTask.token')=r.token))")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (token, account, region, owner) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        call(
            app,
            &ctx,
            "ReleaseAutoScalingTargets",
            &json!({"owner":owner,"token":token}),
        )
        .await?;
        app.store.lock()?.execute(
            "DELETE FROM autoscaling_target_references WHERE token=?1",
            [token],
        )?;
    }
    Ok(())
}
