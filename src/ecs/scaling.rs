use super::*;

fn resource(input: &Value) -> Result<(&str, &str), Error> {
    let resource = required(input, "ResourceId")?;
    let mut parts = resource.split('/');
    if parts.next() != Some("service") {
        return Err(invalid("Invalid scaling resource"));
    }
    let cluster = parts.next().ok_or_else(|| invalid("Missing cluster"))?;
    let service = parts.next().ok_or_else(|| invalid("Missing service"))?;
    if parts.next().is_some() {
        return Err(invalid("Invalid scaling resource"));
    }
    valid_name(cluster, 255)?;
    valid_name(service, 255)?;
    Ok((cluster, service))
}
fn owner(ctx: &Context, input: &Value) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:application-autoscaling:{}:{}:scalable-target/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let value = required(input, "OwnerARN")?
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Invalid scoped scaling owner"))?;
    uuid::Uuid::parse_str(value).map_err(|_| invalid("Invalid scaling owner"))?;
    Ok(())
}
fn read(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (cluster_name, name) = resource(input)?;
    let cluster = cluster(db, ctx, cluster_name)?;
    let (doc, mut internal) = services::load(db, ctx, required(&cluster,"clusterArn")?, name)?;
    if doc["status"] != "ACTIVE" {
        return Err(Error::new(
            "ServiceNotActiveException",
            "Service is not active",
        ));
    }
    let mut changed = false;
    for field in ["scalingLifetime", "scalingRevision"] {
        if !internal[field].is_string() {
            internal[field] = json!(uuid::Uuid::new_v4().to_string());
            changed = true;
        }
    }
    if changed {
        db.execute(
            "UPDATE ecs_services SET internal=?4 WHERE account=?1 AND region=?2 AND arn=?3",
            params![
                ctx.account,
                ctx.region,
                required(&doc, "serviceArn")?,
                internal.to_string()
            ],
        )?;
    }
    Ok(
        json!({"Service":doc,"Lifetime":internal["scalingLifetime"],"Revision":internal["scalingRevision"]}),
    )
}

/// Local coordination protocol: service updates and immutable retry receipts commit together.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    resource(input)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReadScalingService" {
        let result = read(&tx, ctx, input)?;
        tx.commit()?;
        return Ok(result);
    }
    owner(ctx, input)?;
    let owner = required(input, "OwnerARN")?;
    if action == "ReleaseScalingTarget" {
        tx.execute(
            "INSERT OR IGNORE INTO ecs_scaling_releases(account,region,owner) VALUES(?1,?2,?3)",
            params![ctx.account, ctx.region, owner],
        )?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if action != "ApplyScalingCapacity" {
        return Err(Error::unsupported(action));
    }
    let id = required(input, "RequestId")?;
    uuid::Uuid::parse_str(id).map_err(|_| invalid("Invalid capacity request ID"))?;
    for key in ["Lifetime", "Revision"] {
        uuid::Uuid::parse_str(required(input, key)?)
            .map_err(|_| invalid(format!("Invalid {key}")))?;
    }
    let desired = input["DesiredCount"]
        .as_u64()
        .filter(|n| *n <= 10000)
        .ok_or_else(|| invalid("Invalid desired count"))?;
    let raw = input.to_string();
    let saved:Option<(String,String)>=tx.query_row("SELECT document,result FROM ecs_scaling_receipts WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((previous, result)) = saved {
        if previous != raw {
            return Err(invalid(
                "Capacity request ID was already used with different data",
            ));
        }
        return Ok(serde_json::from_str(&result)?);
    }
    tx.execute_batch("SAVEPOINT capacity")?;
    let result = (|| {
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_scaling_releases WHERE account=?1 AND region=?2 AND owner=?3)",params![ctx.account,ctx.region,owner],|r|r.get::<_,bool>(0))? {
            return Err(Error::new("ResourceContention","The scaling target was released"));
        }
        let current = read(&tx, ctx, input)?;
        if current["Lifetime"] != input["Lifetime"] {
            return Err(Error::new(
                "ResourceContention",
                "The ECS service was replaced",
            ));
        }
        if current["Revision"] != input["Revision"] {
            return Err(Error::new(
                "ResourceContention",
                "The ECS service changed after the scaling observation",
            ));
        }
        let (cluster, name) = resource(input)?;
        services::handle(
            &tx,
            ctx,
            "ScaleService",
            &json!({"cluster":cluster,"service":name,"desiredCount":desired}),
            &[],
            true, // Task admission checks discovery before starting new containers.
            None,
            None,
        )?;
        read(&tx, ctx, input)
    })();
    let result = match result {
        Ok(value) => value,
        Err(error) if !error.status.is_server_error() => {
            tx.execute_batch("ROLLBACK TO capacity")?;
            json!({"Error":{"Code":error.code,"Message":error.message}})
        }
        Err(error) => return Err(error),
    };
    tx.execute_batch("RELEASE capacity")?;
    tx.execute("INSERT INTO ecs_scaling_receipts(account,region,id,document,result) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,raw,result.to_string()])?;
    tx.commit()?;
    Ok(result)
}
