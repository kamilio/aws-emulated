//! Registrations owned by tasks in a separately running ECS service.
use super::*;

fn task<'a>(ctx: &Context, input: &'a Value) -> Result<(&'a str, &'a str), Error> {
    let arn = required(input, "TaskArn")?;
    let prefix = format!(
        "arn:{}:ecs:{}:{}:task/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let (cluster, id) = arn
        .strip_prefix(&prefix)
        .and_then(|v| v.split_once('/'))
        .ok_or_else(|| {
            invalid("Task ARN must belong to the caller account, region and partition")
        })?;
    if cluster.is_empty()
        || cluster.len() > 255
        || !cluster
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        || id.len() != 32
        || !id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(invalid("Invalid ECS task ARN"));
    }
    let service = required(input, "ServiceArn")?;
    if !service.starts_with(&super::arn(ctx, "service", "")) {
        return Err(invalid(
            "Service ARN must belong to the caller account, region and partition",
        ));
    }
    resource_id(ctx, "service", service)?;
    Ok((arn, id))
}
fn pending(db: &Connection, namespace: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM discovery_dns_jobs WHERE namespace=?1)",
        [namespace],
        |r| r.get(0),
    )?)
}

/// Synchronize one task's immutable registration and ordered health updates, or release it.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let (task, id) = task(ctx, input)?;
    let selected = required(input, "ServiceArn")?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let saved:Option<(String,bool)>=tx.query_row("SELECT request,released FROM discovery_ecs_tasks WHERE account=?1 AND region=?2 AND task=?3",params![ctx.account,ctx.region,task],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let saved = saved
        .map(|(v, r)| Ok::<_, Error>((serde_json::from_str::<Value>(&v)?, r)))
        .transpose()?;
    if saved
        .as_ref()
        .is_some_and(|(v, _)| v["ServiceArn"] != selected)
    {
        return Err(invalid("Task registration belongs to another service"));
    }
    if action == "ReleaseEcsInstance" {
        tx.execute("INSERT INTO discovery_ecs_tasks(account,region,task,request,released) VALUES(?1,?2,?3,?4,1) ON CONFLICT(account,region,task) DO UPDATE SET released=1",params![ctx.account,ctx.region,task,input.to_string()])?;
        let registry = match service(&tx, ctx, selected) {
            Ok(v) => Some(v),
            Err(e) if e.code == "ServiceNotFound" => None,
            Err(e) => return Err(e),
        };
        let mut released = true;
        if let Some(registry) = registry {
            let sid = required(&registry, "Id")?;
            let namespace = required(&registry, "NamespaceId")?;
            if pending(&tx, namespace)? {
                released = false;
            } else {
                let owned:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM discovery_ecs_instances WHERE service=?1 AND id=?2 AND task=?3)",params![sid,id,task],|r|r.get(0))?;
                if owned {
                    dispatch(
                        &tx,
                        ctx,
                        "DeregisterInstance",
                        &json!({"ServiceId":sid,"InstanceId":id}),
                    )?;
                    released = !pending(&tx, namespace)?;
                }
            }
        }
        tx.commit()?;
        return Ok(json!({"released":released}));
    }
    if action != "SyncEcsInstance" {
        return Err(Error::unsupported(action));
    }
    if saved.as_ref().is_some_and(|(_, released)| *released) {
        return Err(invalid("ECS registration was released"));
    }
    let revision = input["Revision"]
        .as_u64()
        .filter(|v| *v > 0 && *v <= i64::MAX as u64)
        .ok_or_else(|| invalid("Invalid ECS registration revision"))?;
    let health = required(input, "Health")?;
    if !matches!(health, "HEALTHY" | "UNHEALTHY") {
        return Err(invalid("Invalid ECS task health"));
    }
    let attributes = services::attributes(&input["Attributes"], 30)?;
    let cluster = task.rsplit('/').nth(1).expect("cluster");
    if attributes["REGION"] != ctx.region
        || attributes["ECS_CLUSTER_NAME"] != cluster
        || attributes.get("AWS_INIT_HEALTH_STATUS").is_some()
    {
        return Err(invalid("Invalid ECS task attributes"));
    }
    if let Some((saved, _)) = &saved {
        if saved["Attributes"] != attributes {
            return Err(invalid("ECS task attributes are immutable"));
        }
        let previous = saved["Revision"].as_u64().expect("revision");
        if revision < previous {
            return Ok(json!({}));
        }
        if revision == previous && saved != input {
            return Err(invalid("ECS revision parameters changed"));
        }
    }
    let registry = service(&tx, ctx, selected)?;
    let sid = required(&registry, "Id")?;
    let existing:Option<(String,String,Option<String>)>=tx.query_row("SELECT i.document,i.health,o.task FROM discovery_instances i LEFT JOIN discovery_ecs_instances o ON o.service=i.service AND o.id=i.id WHERE i.service=?1 AND i.id=?2",params![sid,id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if existing
        .as_ref()
        .is_some_and(|(_, _, owner)| owner.as_deref() != Some(task))
    {
        return Err(Error::new(
            "ResourceInUse",
            "Cloud Map instance is owned by another registration",
        ));
    }
    let custom = registry.get("HealthCheckCustomConfig").is_some();
    let remote = remote::is_remote(&tx, required(&registry, "NamespaceId")?)?;
    if existing.is_none() {
        let mut attrs = attributes.clone();
        if remote && custom {
            attrs["AWS_INIT_HEALTH_STATUS"] = json!(health);
        }
        dispatch(
            &tx,
            ctx,
            "RegisterInstance",
            &json!({"ServiceId":sid,"InstanceId":id,"Attributes":attrs}),
        )?;
        tx.execute(
            "INSERT INTO discovery_ecs_instances(service,id,task) VALUES(?1,?2,?3)",
            params![sid, id, task],
        )?;
    }
    if custom
        && !(remote && existing.is_none())
        && existing.as_ref().is_none_or(|(_, old, _)| old != health)
    {
        dispatch(
            &tx,
            ctx,
            "UpdateInstanceCustomHealthStatus",
            &json!({"ServiceId":sid,"InstanceId":id,"Status":health}),
        )?;
    }
    tx.execute("INSERT INTO discovery_ecs_tasks(account,region,task,request,released) VALUES(?1,?2,?3,?4,0) ON CONFLICT(account,region,task) DO UPDATE SET request=excluded.request",params![ctx.account,ctx.region,task,input.to_string()])?;
    tx.commit()?;
    Ok(json!({}))
}
