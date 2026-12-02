use super::*;
#[cfg(feature = "elbv2")]
use crate::elbv2;

fn load(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    checked: &Value,
) -> Result<(Value, Value), Error> {
    if checked["targets"]["groups"].is_object() {
        let value = checked["targets"]["groups"].get(arn).ok_or_else(|| {
            Error::new(
                "TargetGroupNotFound",
                "Target group was not returned by ELB",
            )
        })?;
        return Ok((value["group"].clone(), json!({"targets":value["targets"]})));
    }
    #[cfg(feature = "elbv2")]
    {
        elbv2::load(db, ctx, "targetgroup", arn)
    }
    #[cfg(not(feature = "elbv2"))]
    {
        let _ = (db, ctx, arn);
        Err(Error::unsupported(
            "Restore the local ELB module or configure discovered target groups",
        ))
    }
}
pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    arns: &[String],
    checked: &Value,
) -> Result<(), Error> {
    let subnet = required(group, "VPCZoneIdentifier")?
        .split(',')
        .next()
        .ok_or_else(|| invalid("No subnet"))?;
    let vpc = catalog::resource(db, ctx, "subnet", subnet, checked)?["vpcId"].clone();
    for arn in arns {
        let (target, _) = load(db, ctx, arn, checked).map_err(|e| {
            if e.code == "TargetGroupNotFound" {
                invalid(e.message)
            } else {
                e
            }
        })?;
        if target["TargetType"] != "instance" || target["VpcId"] != vpc {
            return Err(invalid(
                "Target groups must use instance targets in the group's VPC",
            ));
        }
    }
    Ok(())
}
pub(super) fn ids(value: &Value) -> BTreeSet<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect()
}

pub(super) fn reconcile(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &mut Value,
    checked: &Value,
) -> Result<(), Error> {
    if internal["elbv2Owner"] == "remote" {
        target_catalog::plan(group, internal);
        let detaching = internal["detachingTargets"]
            .as_object()
            .cloned()
            .unwrap_or_default();
        for (arn, registered) in detaching {
            if ids(&group["TargetGroupARNs"]).contains(&arn)
                || drain_until(db, ctx, &arn, &ids(&registered), checked)?
                    <= chrono::Utc::now().timestamp_millis()
            {
                internal["detachingTargets"]
                    .as_object_mut()
                    .expect("detaching")
                    .remove(&arn);
            }
        }
        if ids(&group["TargetGroupARNs"]).is_empty()
            && internal.get("targetTask").is_none()
            && internal["registeredTargets"]
                .as_object()
                .is_some_and(|v| v.is_empty())
            && internal["detachingTargets"]
                .as_object()
                .is_none_or(|v| v.is_empty())
        {
            internal
                .as_object_mut()
                .expect("internal")
                .remove("targetBinding");
        }
        return Ok(());
    }
    #[cfg(not(feature = "elbv2"))]
    {
        let _ = (db, ctx, checked);
        Ok(())
    }
    #[cfg(feature = "elbv2")]
    {
        let desired = ids(&group["TargetGroupARNs"]);
        let members = group["Instances"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|i| i["LifecycleState"] == "InService")
            .map(|i| text(i, "InstanceId").to_owned())
            .collect::<BTreeSet<_>>();
        if !internal["registeredTargets"].is_object() {
            internal["registeredTargets"] = json!({});
        }
        if !internal["detachingTargets"].is_object() {
            internal["detachingTargets"] = json!({});
        }
        let previous = internal["registeredTargets"]
            .as_object()
            .expect("registrations")
            .clone();
        let groups = desired
            .iter()
            .cloned()
            .chain(previous.keys().cloned())
            .collect::<BTreeSet<_>>();
        for arn in groups {
            let before = ids(previous.get(&arn).unwrap_or(&Value::Null));
            let after = if desired.contains(&arn) {
                members.clone()
            } else {
                BTreeSet::new()
            };
            let register = after
                .difference(&before)
                .map(|id| json!({"Id":id}))
                .collect::<Vec<_>>();
            let remove = before
                .difference(&after)
                .map(|id| json!({"Id":id}))
                .collect::<Vec<_>>();
            if !register.is_empty() {
                let (_, private) = load(db, ctx, &arn, checked)?;
                let proof = if checked["remote"] == true && private["network"].is_string() {
                    json!({"owner":arn,"token":private["network"],"Instances":checked["instances"].as_object().into_iter().flatten().map(|(_,v)|v.clone()).collect::<Vec<_>>()})
                } else {
                    Value::Null
                };
                aws_mock::elbv2_catalog::targets_checked(
                    db,
                    ctx,
                    "RegisterTargets",
                    &json!({"TargetGroupArn":arn,"Targets":register}),
                    &proof,
                )?;
            }
            if !remove.is_empty() {
                match elbv2::update_targets(
                    db,
                    ctx,
                    "DeregisterTargets",
                    &json!({"TargetGroupArn":arn,"Targets":remove}),
                ) {
                    Err(e) if e.code == "TargetGroupNotFound" => {}
                    other => {
                        other?;
                    }
                }
            }
            if desired.contains(&arn) {
                internal["registeredTargets"][&arn] = json!(after);
                internal["detachingTargets"]
                    .as_object_mut()
                    .expect("detaching")
                    .remove(&arn);
            } else {
                internal["registeredTargets"]
                    .as_object_mut()
                    .expect("registrations")
                    .remove(&arn);
                if !before.is_empty() {
                    internal["detachingTargets"][&arn] = json!(before);
                }
            }
        }
        let detaching = internal["detachingTargets"]
            .as_object()
            .expect("detaching")
            .clone();
        for (arn, registered) in detaching {
            if drain_until(db, ctx, &arn, &ids(&registered), checked)?
                <= chrono::Utc::now().timestamp_millis()
            {
                internal["detachingTargets"]
                    .as_object_mut()
                    .expect("detaching")
                    .remove(&arn);
            }
        }
        Ok(())
    }
}

fn drain_until(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    ids: &BTreeSet<String>,
    checked: &Value,
) -> Result<i64, Error> {
    let private = match load(db, ctx, arn, checked) {
        Ok((_, p)) => p,
        Err(e) if e.code == "TargetGroupNotFound" => return Ok(0),
        Err(e) => return Err(e),
    };
    Ok(private["targets"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| ids.contains(text(&t["Target"], "Id")))
        .filter_map(|t| t["removeAt"].as_i64())
        .max()
        .unwrap_or(0))
}
pub(super) fn termination_deadline(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &Value,
    id: &str,
    checked: &Value,
) -> Result<i64, Error> {
    if !cfg!(feature = "elbv2") && !checked["targets"]["groups"].is_object() {
        return Ok(0);
    }
    let groups = ids(&group["TargetGroupARNs"])
        .into_iter()
        .chain(
            internal["detachingTargets"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(arn, _)| arn.clone()),
        )
        .collect::<BTreeSet<_>>();
    let ids = BTreeSet::from([id.to_owned()]);
    let mut deadline = 0;
    for arn in groups {
        deadline = deadline.max(drain_until(db, ctx, &arn, &ids, checked)?);
    }
    Ok(deadline)
}
pub(super) fn ready(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    id: &str,
    checked: &Value,
) -> Result<bool, Error> {
    if !cfg!(feature = "elbv2")
        && !checked["targets"]["groups"].is_object()
        && !ids(&group["TargetGroupARNs"]).is_empty()
    {
        return Ok(false);
    }
    for arn in ids(&group["TargetGroupARNs"]) {
        let (_, private) = load(db, ctx, &arn, checked)?;
        if !private["targets"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|t| {
                t["Target"]["Id"] == id
                    && t.get("removeAt").is_none()
                    && t["health"]["State"] == "healthy"
            })
        {
            return Ok(false);
        }
    }
    Ok(true)
}
pub(super) fn unhealthy(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    id: &str,
    checked: &Value,
) -> Result<bool, Error> {
    if !cfg!(feature = "elbv2") && !checked["targets"]["groups"].is_object() {
        return Ok(false);
    }
    for arn in ids(&group["TargetGroupARNs"]) {
        let (_, private) = load(db, ctx, &arn, checked)?;
        if private["targets"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|t| {
                t["Target"]["Id"] == id
                    && t.get("removeAt").is_none()
                    && t["health"]["State"] == "unhealthy"
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}
pub(super) fn describe(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    internal: &Value,
    checked: &Value,
) -> Result<Vec<Value>, Error> {
    let mut result = vec![];
    for arn in ids(&group["TargetGroupARNs"]) {
        let (_, private) = load(db, ctx, &arn, checked)?;
        let healthy = private["targets"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|t| {
                t["health"]["State"] == "healthy"
                    && ids(&internal["registeredTargets"][&arn]).contains(text(&t["Target"], "Id"))
            });
        let state = if healthy || ids(&internal["createdWithTargets"]).contains(&arn) {
            "InService"
        } else {
            "Added"
        };
        result.push(json!({"LoadBalancerTargetGroupARN":arn,"State":state}));
    }
    for (arn, registered) in internal["detachingTargets"]
        .as_object()
        .into_iter()
        .flatten()
    {
        if drain_until(db, ctx, arn, &ids(registered), checked)?
            > chrono::Utc::now().timestamp_millis()
        {
            result.push(json!({"LoadBalancerTargetGroupARN":arn,"State":"Removing"}));
        }
    }
    Ok(result)
}
