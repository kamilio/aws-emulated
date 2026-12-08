//! Target references and task generations owned by independently running ECS.
use super::*;
use aws_mock::elbv2_catalog as catalog;
use rusqlite::OptionalExtension;

fn scoped<'a>(ctx: &Context, value: &'a str, kind: &str) -> Result<&'a str, Error> {
    let prefix = format!(
        "arn:{}:ecs:{}:{}:{kind}/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let suffix = value
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("ECS owner must match caller account, region and partition"))?;
    let (cluster, name) = suffix
        .split_once('/')
        .ok_or_else(|| invalid("Invalid ECS owner ARN"))?;
    if [cluster, name].iter().any(|v| {
        v.is_empty()
            || v.len() > 255
            || !v
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    }) || (kind == "task" && (name.len() != 32 || !name.bytes().all(|b| b.is_ascii_hexdigit())))
    {
        return Err(invalid("Invalid ECS owner ARN"));
    }
    Ok(cluster)
}
fn reference(db: &Connection, ctx: &Context, token: &str) -> Result<Option<(Value, bool)>, Error> {
    let row:Option<(String,bool)>=db.query_row("SELECT request,released FROM elbv2_ecs_references WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(v, r)| Ok((serde_json::from_str(&v)?, r)))
        .transpose()
}
fn groups(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let selected = input["groups"]
        .as_array()
        .filter(|v| {
            !v.is_empty()
                && v.len()
                    <= if input.get("bindings").is_some() {
                        10
                    } else {
                        5
                    }
        })
        .ok_or_else(|| invalid("Specify at most five pairs of deployment target groups"))?;
    let mut result = serde_json::Map::new();
    for arn in selected {
        let arn = arn
            .as_str()
            .ok_or_else(|| invalid("Invalid target group ARN"))?;
        let (mut group, _) = load(db, ctx, "targetgroup", arn)?;
        if group["TargetType"] != "ip" || group["VpcId"] != input["vpc"] {
            return Err(invalid("ECS requires IP targets in the task VPC"));
        }
        let attached = catalog::associations(db, ctx, arn)?;
        let alternate = input["bindings"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|binding| binding["advancedConfiguration"]["alternateTargetGroupArn"] == arn);
        if attached.is_empty() && !alternate {
            return Err(invalid("The target group has no associated load balancer"));
        }
        group["LoadBalancerArns"] = json!(attached);
        if result.insert(arn.into(), group).is_some() {
            return Err(invalid("Duplicate target group"));
        }
    }
    if let Some(bindings) = input.get("bindings") {
        catalog::deployments::validate(db, ctx, bindings, required(input, "vpc")?)?;
        let expected = bindings
            .as_array()
            .expect("validated bindings")
            .iter()
            .flat_map(|b| {
                [
                    b["targetGroupArn"].as_str().expect("validated group"),
                    b["advancedConfiguration"]["alternateTargetGroupArn"]
                        .as_str()
                        .expect("validated group"),
                ]
            })
            .collect::<BTreeSet<_>>();
        if result.keys().map(String::as_str).collect::<BTreeSet<_>>() != expected {
            return Err(invalid(
                "Deployment bindings must match the acquired target groups",
            ));
        }
        catalog::deployments::validate_owner(db, ctx, required(input, "owner")?, bindings)?;
    }
    Ok(json!({"owner":input["owner"],"token":input["token"],"groups":result}))
}
fn task_binding(
    db: &Connection,
    ctx: &Context,
    task: &str,
) -> Result<Option<(Value, Value, bool)>, Error> {
    let row:Option<(String,String,bool)>=db.query_row("SELECT request,targets,released FROM elbv2_ecs_tasks WHERE account=?1 AND region=?2 AND task=?3",params![ctx.account,ctx.region,task],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    row.map(|(q, t, r)| Ok((serde_json::from_str(&q)?, serde_json::from_str(&t)?, r)))
        .transpose()
}
fn owned(db: &Connection, ctx: &Context, registration: &Value) -> Result<Option<Value>, Error> {
    let (_, private) = match load(db, ctx, "targetgroup", required(registration, "group")?) {
        Ok(v) => v,
        Err(e) if e.code == "TargetGroupNotFound" => return Ok(None),
        Err(e) => return Err(e),
    };
    Ok(list(&private, "targets").into_iter().find(|r| {
        r["Target"] == registration["target"]
            && r["generation"] == registration["generation"]
            && r["removeAt"]
                .as_i64()
                .is_none_or(|t| t > chrono::Utc::now().timestamp_millis())
    }))
}
fn status(db: &Connection, ctx: &Context, registrations: &Value) -> Result<Value, Error> {
    let mut healthy = true;
    let mut unhealthy = false;
    let mut draining = false;
    for registration in registrations
        .as_array()
        .ok_or_else(|| Error::internal("Invalid ECS target receipt"))?
    {
        let Some(row) = owned(db, ctx, registration)? else {
            unhealthy = true;
            continue;
        };
        draining |= row.get("removeAt").is_some();
        let mut target = registration["target"].clone();
        target["Port"] = json!(target["Port"].as_u64().expect("target port").to_string());
        let result = catalog::targets(
            db,
            ctx,
            "DescribeTargetHealth",
            &json!({"TargetGroupArn":registration["group"],"Targets":[target]}),
        )?;
        let state = &result["TargetHealthDescriptions"][0]["TargetHealth"]["State"];
        unhealthy |= state == "unhealthy" || state == "unused";
        healthy &= state == "healthy";
    }
    Ok(
        json!({"health":if unhealthy{"UNHEALTHY"}else if healthy && !registrations.as_array().expect("targets").is_empty(){"HEALTHY"}else{"UNKNOWN"},"draining":draining}),
    )
}
pub(crate) fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if action == "ApplyEcsDeploymentTraffic" {
        let owner = required(input, "owner")?;
        scoped(ctx, owner, "service")?;
        let token = required(input, "token")?;
        let (binding, released) = reference(&tx, ctx, token)?
            .ok_or_else(|| invalid("ECS target reference does not exist"))?;
        if released || binding["owner"] != owner {
            return Err(invalid(
                "ECS deployment target reference is not active for this service",
            ));
        }
        let sequence = input["sequence"]
            .as_i64()
            .filter(|v| *v > 0)
            .ok_or_else(|| invalid("Invalid deployment traffic sequence"))?;
        let superseded: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM elbv2_ecs_traffic WHERE account=?1 AND region=?2 AND owner=?3 AND token=?4 AND active=0)",
            params![ctx.account,ctx.region,owner,token], |row| row.get(0))?;
        if superseded {
            return Err(Error::new(
                "ConflictException",
                "This deployment traffic owner was superseded",
            ));
        }
        let saved: Option<(String, i64, String)> = tx.query_row(
            "SELECT token,sequence,request FROM elbv2_ecs_traffic WHERE account=?1 AND region=?2 AND owner=?3 AND active=1",
            params![ctx.account,ctx.region,owner], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
        if let Some((previous_token, previous_sequence, previous)) = saved {
            if previous_token == token
                && sequence == previous_sequence
                && serde_json::from_str::<Value>(&previous)? == *input
            {
                return Ok(json!({}));
            }
            let previous_active =
                reference(&tx, ctx, &previous_token)?.is_some_and(|(_, released)| !released);
            if (previous_token == token || previous_active) && sequence <= previous_sequence {
                return Err(Error::new(
                    "ConflictException",
                    "A newer deployment traffic update was already accepted",
                ));
            }
        }
        catalog::deployments::validate_owner(&tx, ctx, owner, &binding["bindings"])?;
        catalog::deployments::apply(
            &tx,
            ctx,
            &binding["bindings"],
            required(&binding, "vpc")?,
            input,
        )?;
        tx.execute("UPDATE elbv2_ecs_traffic SET active=0 WHERE account=?1 AND region=?2 AND owner=?3 AND token!=?4",
            params![ctx.account,ctx.region,owner,token])?;
        tx.execute("INSERT INTO elbv2_ecs_traffic(account,region,owner,token,sequence,request,active) VALUES(?1,?2,?3,?4,?5,?6,1) ON CONFLICT(account,region,owner,token) DO UPDATE SET sequence=excluded.sequence,request=excluded.request",
            params![ctx.account,ctx.region,owner,token,sequence,input.to_string()])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if matches!(
        action,
        "AcquireEcsTargets" | "GetEcsTargets" | "ReleaseEcsTargets"
    ) {
        let owner = required(input, "owner")?;
        scoped(ctx, owner, "service")?;
        let token = required(input, "token")?;
        if token.len() != 32 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid("Invalid ECS reference token"));
        }
        let previous = reference(&tx, ctx, token)?;
        if previous.as_ref().is_some_and(|(v, _)| v["owner"] != owner) {
            return Err(invalid("Target reference belongs to another service"));
        }
        if action == "ReleaseEcsTargets" {
            let tasks = {
                let mut q=tx.prepare("SELECT targets,released FROM elbv2_ecs_tasks WHERE account=?1 AND region=?2 AND json_extract(request,'$.token')=?3")?;
                q.query_map(params![ctx.account, ctx.region, token], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?
            };
            for (targets, released) in tasks {
                if !released
                    || status(&tx, ctx, &serde_json::from_str::<Value>(&targets)?)?["draining"]
                        == true
                {
                    return Err(Error::new(
                        "ResourceInUse",
                        "ECS tasks still hold this target reference",
                    ));
                }
            }
            tx.execute("INSERT INTO elbv2_ecs_references(account,region,token,owner,request,released) VALUES(?1,?2,?3,?4,?5,1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",params![ctx.account,ctx.region,token,owner,json!({"owner":owner}).to_string()])?;
            tx.commit()?;
            return Ok(json!({}));
        }
        if let Some((saved, released)) = &previous {
            if *released {
                return Err(invalid("ECS target reference was released"));
            }
            if action == "AcquireEcsTargets" && saved != input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ECS reference parameters changed",
                ));
            }
        } else if action == "GetEcsTargets" {
            return Err(invalid("ECS target reference does not exist"));
        }
        let request = previous.as_ref().map_or(input, |(v, _)| v);
        let result = groups(&tx, ctx, request)?;
        if previous.is_none() {
            tx.execute("INSERT INTO elbv2_ecs_references(account,region,token,owner,request,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,token,owner,input.to_string()])?;
        }
        tx.commit()?;
        return Ok(result);
    }
    if !matches!(
        action,
        "RegisterEcsTaskTargets" | "GetEcsTaskTargets" | "ReleaseEcsTaskTargets"
    ) {
        return Err(Error::unsupported(action));
    }
    let task = required(input, "task")?;
    let cluster = scoped(ctx, task, "task")?;
    let saved = task_binding(&tx, ctx, task)?;
    if action == "ReleaseEcsTaskTargets" {
        let registrations = saved
            .as_ref()
            .map(|(_, v, _)| v.clone())
            .unwrap_or(json!([]));
        for registration in registrations.as_array().expect("targets") {
            if owned(&tx, ctx, registration)?.is_some() {
                let mut target = registration["target"].clone();
                target["Port"] = json!(target["Port"].as_u64().expect("target port").to_string());
                catalog::targets(
                    &tx,
                    ctx,
                    "DeregisterTargets",
                    &json!({"TargetGroupArn":registration["group"],"Targets":[target]}),
                )?;
            }
        }
        tx.execute("INSERT INTO elbv2_ecs_tasks(account,region,task,request,targets,released) VALUES(?1,?2,?3,'null','[]',1) ON CONFLICT(account,region,task) DO UPDATE SET released=1",params![ctx.account,ctx.region,task])?;
        let result = status(&tx, ctx, &registrations)?;
        tx.commit()?;
        return Ok(result);
    }
    if action == "GetEcsTaskTargets" {
        return status(&tx, ctx, &saved.map(|(_, t, _)| t).unwrap_or(json!([])));
    }
    if let Some((request, targets, released)) = saved {
        if released {
            return Err(invalid("ECS task targets were released"));
        }
        if request != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "ECS task target parameters changed",
            ));
        }
        return status(&tx, ctx, &targets);
    }
    let token = required(input, "token")?;
    let (reference, released) = reference(&tx, ctx, token)?
        .ok_or_else(|| invalid("ECS target reference does not exist"))?;
    if released || scoped(ctx, required(&reference, "owner")?, "service")? != cluster {
        return Err(invalid("ECS target reference is unavailable for this task"));
    }
    let targets = input["targets"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 5)
        .ok_or_else(|| invalid("Specify 1 to 5 task targets"))?;
    let mut registrations = vec![];
    let mut seen = BTreeSet::new();
    for target in targets {
        let group_arn = required(target, "group")?;
        if !seen.insert(group_arn) || !list(&reference, "groups").contains(&json!(group_arn)) {
            return Err(invalid("Target group is not in the service reference"));
        }
        let port = required(target, "port")?
            .parse::<u16>()
            .ok()
            .filter(|p| *p > 0)
            .ok_or_else(|| invalid("Invalid target port"))?;
        let id = required(target, "ip")?;
        id.parse::<std::net::Ipv4Addr>()
            .map_err(|_| invalid("Invalid target IP address"))?;
        let (group, private) = load(&tx, ctx, "targetgroup", group_arn)?;
        if group["TargetType"] != "ip" || group["VpcId"] != reference["vpc"] {
            return Err(invalid(
                "Target group no longer matches the service network",
            ));
        }
        if list(&private, "targets").iter().any(|r| {
            r["Target"]["Id"] == id
                && r["Target"]["Port"] == port
                && r["removeAt"]
                    .as_i64()
                    .is_none_or(|t| t > chrono::Utc::now().timestamp_millis())
        }) {
            return Err(Error::new(
                "ResourceInUse",
                "Target address already has a registration",
            ));
        }
        catalog::targets(
            &tx,
            ctx,
            "RegisterTargets",
            &json!({"TargetGroupArn":group_arn,"Targets":[{"Id":id,"Port":port.to_string()}]}),
        )?;
        let (group, mut private) = load(&tx, ctx, "targetgroup", group_arn)?;
        let row = private["targets"]
            .as_array_mut()
            .expect("targets")
            .iter_mut()
            .find(|r| r["Target"]["Id"] == id && r["Target"]["Port"] == port)
            .expect("registered target");
        row["ecsTask"] = json!(task);
        registrations
            .push(json!({"group":group_arn,"target":row["Target"],"generation":row["generation"]}));
        save(&tx, ctx, "targetgroup", &group, &private)?;
    }
    let registrations = json!(registrations);
    tx.execute("INSERT INTO elbv2_ecs_tasks(account,region,task,request,targets,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,task,input.to_string(),registrations.to_string()])?;
    let result = status(&tx, ctx, &registrations)?;
    tx.commit()?;
    Ok(result)
}

pub(super) async fn address(
    app: &Arc<App>,
    ctx: &Context,
    group: &Value,
    target: &Value,
    port: u16,
) -> Result<Option<String>, Error> {
    let arn = required(group, "TargetGroupArn")?;
    let selected = {
        let (_, private) = load(&*app.store.lock()?, ctx, "targetgroup", arn)?;
        list(&private, "targets").into_iter().find(|v| {
            v["Target"]["Id"] == target["Id"]
                && v["Target"]["Port"] == target["Port"]
                && v["ecsTask"].is_string()
        })
    };
    let Some(selected) = selected else {
        return Ok(None);
    };
    let services = app.services.as_ref().ok_or_else(|| {
        Error::new(
            "EcsTargetModuleUnavailable",
            "This target requires ECS service discovery",
        )
    })?;
    let result = services
        .json(
            ctx,
            "ecs",
            "AwsEmulatedEcs.ResolveLoadBalancerTarget",
            &json!({"task":selected["ecsTask"],"vpc":group["VpcId"],"ip":target["Id"],"port":port}),
        )
        .await
        .map_err(|error| {
            if error.code == "InvalidTarget" {
                error
            } else {
                Error::new(
                    "EcsTargetModuleUnavailable",
                    format!(
                        "Independent ECS forwarding is unavailable: {}",
                        error.message
                    ),
                )
            }
        })?;
    if result["task"] != selected["ecsTask"] {
        return Err(Error::internal("ECS returned a different target owner"));
    }
    let address = required(&result, "address")?
        .parse::<std::net::Ipv4Addr>()
        .map_err(|_| Error::internal("Invalid ECS forwarding address"))?;
    if !address.is_loopback() {
        return Err(Error::internal("ECS forwarding address must be local"));
    }
    let (_, current) = load(&*app.store.lock()?, ctx, "targetgroup", arn)?;
    if !list(&current, "targets").iter().any(|v| {
        v["Target"] == selected["Target"]
            && v["generation"] == selected["generation"]
            && v["ecsTask"] == selected["ecsTask"]
    }) {
        return Err(invalid("ECS target changed while resolving its address"));
    }
    Ok(Some(address.to_string()))
}
