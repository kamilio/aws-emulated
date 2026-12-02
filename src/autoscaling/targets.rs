use super::*;
use crate::elbv2;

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
        let (target, _) =
            elbv2::load(db, ctx, "targetgroup", arn).map_err(|e| invalid(e.message))?;
        if target["TargetType"] != "instance" || target["VpcId"] != vpc {
            return Err(invalid(
                "Target groups must use instance targets in the group's VPC",
            ));
        }
    }
    Ok(())
}
fn ids(value: &Value) -> BTreeSet<String> {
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
            let (_, private) = elbv2::load(db, ctx, "targetgroup", &arn)?;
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
        if drain_until(db, ctx, &arn, &ids(&registered))? <= chrono::Utc::now().timestamp_millis() {
            internal["detachingTargets"]
                .as_object_mut()
                .expect("detaching")
                .remove(&arn);
        }
    }
    Ok(())
}
fn drain_until(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    ids: &BTreeSet<String>,
) -> Result<i64, Error> {
    let private = match elbv2::load(db, ctx, "targetgroup", arn) {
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
) -> Result<i64, Error> {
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
        deadline = deadline.max(drain_until(db, ctx, &arn, &ids)?);
    }
    Ok(deadline)
}
pub(super) fn ready(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    id: &str,
) -> Result<bool, Error> {
    for arn in ids(&group["TargetGroupARNs"]) {
        let (_, private) = elbv2::load(db, ctx, "targetgroup", &arn)?;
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
) -> Result<bool, Error> {
    for arn in ids(&group["TargetGroupARNs"]) {
        let (_, private) = elbv2::load(db, ctx, "targetgroup", &arn)?;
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
) -> Result<Vec<Value>, Error> {
    let mut result = vec![];
    for arn in ids(&group["TargetGroupARNs"]) {
        let (_, private) = elbv2::load(db, ctx, "targetgroup", &arn)?;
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
        if drain_until(db, ctx, arn, &ids(registered))? > chrono::Utc::now().timestamp_millis() {
            result.push(json!({"LoadBalancerTargetGroupARN":arn,"State":"Removing"}));
        }
    }
    Ok(result)
}
