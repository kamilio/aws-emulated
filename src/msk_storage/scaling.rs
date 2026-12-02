//! Durable capacity handoff from an independent Application Auto Scaling service.
use super::*;
use crate::Store;

fn scoped<'a>(ctx: &Context, input: &'a Value) -> Result<&'a str, Error> {
    let resource = required(input, "ResourceId")?;
    let prefix = format!(
        "arn:{}:kafka:{}:{}:cluster/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let suffix = resource
        .strip_prefix(&prefix)
        .ok_or_else(|| bad("Invalid scoped cluster ARN"))?;
    let (name, id) = suffix
        .split_once('/')
        .ok_or_else(|| bad("Invalid cluster ARN"))?;
    if name.is_empty() || id.is_empty() || id.contains('/') {
        return Err(bad("Invalid cluster ARN"));
    }
    Ok(resource)
}

fn read(db: &Connection, ctx: &Context, resource: &str) -> Result<Value, Error> {
    let info = cluster(db, ctx, resource)?;
    if info["clusterType"] == "SERVERLESS" || info["state"] != "ACTIVE" {
        return Err(bad("MSK scaling requires an active provisioned cluster"));
    }
    Ok(
        json!({"ClusterARN":resource,"Lifetime":resource,"Revision":required(&info,"currentVersion")?,
        "VolumeSize":volume(&info)?,"LastExpansion":last_expansion(db,ctx,resource)?}),
    )
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let resource = scoped(ctx, input)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReadScalingCluster" {
        let result = read(&tx, ctx, resource)?;
        tx.commit()?;
        return Ok(result);
    }
    let owner = required(input, "OwnerARN")?;
    let prefix = format!(
        "arn:{}:application-autoscaling:{}:{}:scalable-target/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    uuid::Uuid::parse_str(
        owner
            .strip_prefix(&prefix)
            .ok_or_else(|| bad("Invalid scoped scaling owner"))?,
    )
    .map_err(|_| bad("Invalid scaling owner"))?;
    if action == "ReleaseScalingTarget" {
        tx.execute(
            "INSERT OR IGNORE INTO msk_scaling_releases(account,region,owner) VALUES(?1,?2,?3)",
            params![ctx.account, ctx.region, owner],
        )?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if action != "ApplyScalingCapacity" {
        return Err(Error::unsupported(action));
    }
    let id = required(input, "RequestId")?;
    uuid::Uuid::parse_str(id).map_err(|_| bad("Invalid capacity request ID"))?;
    if required(input, "Lifetime")? != resource {
        return Err(bad("Invalid cluster lifetime"));
    }
    let revision = required(input, "Revision")?;
    let size = size(&input["VolumeSize"])?;
    let cooldown=input["Cooldown"].as_f64().filter(|v|*v==0.0 || *v>=21600.0)
        .ok_or_else(||bad("Cooldown must be zero for registration or at least six hours for automatic scaling"))?;
    let raw = input.to_string();
    let saved:Option<(String,String)>=tx.query_row("SELECT document,result FROM msk_scaling_receipts WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((previous, result)) = saved {
        if previous != raw {
            return Err(bad(
                "Capacity request ID was already used with different data",
            ));
        }
        return Ok(serde_json::from_str(&result)?);
    }
    tx.execute_batch("SAVEPOINT capacity")?;
    let result = (|| {
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM msk_scaling_releases WHERE account=?1 AND region=?2 AND owner=?3)",params![ctx.account,ctx.region,owner],|r|r.get::<_,bool>(0))? {
            return Err(Error::new("ResourceContention","The scaling target was released"));
        }
        let current = read(&tx, ctx, resource)?;
        if current["Revision"] != revision {
            return Err(Error::new(
                "ResourceContention",
                "The MSK cluster changed after the scaling observation",
            ));
        }
        if cooldown > 0.0
            && current["LastExpansion"].as_f64().is_some_and(|last| {
                last + cooldown > chrono::Utc::now().timestamp_millis() as f64 / 1000.0
            })
        {
            return Err(Error::new(
                "ResourceContention",
                "MSK storage expansion is in cooldown",
            ));
        }
        update(
            &tx,
            ctx,
            "UpdateBrokerStorage",
            &json!({"clusterArn":resource,"currentVersion":revision,
            "targetBrokerEBSVolumeInfo":[{"kafkaBrokerNodeId":"All","volumeSizeGB":size}]}),
        )?;
        read(&tx, ctx, resource)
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
    tx.execute("INSERT INTO msk_scaling_receipts(account,region,id,document,result) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,raw,result.to_string()])?;
    tx.commit()?;
    Ok(result)
}
