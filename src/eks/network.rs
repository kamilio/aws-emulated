//! EC2 owns network reservations; EKS persists cleanup intent before acquisition.
use super::*;
use crate::discovery::Discovery;

pub(super) async fn create(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    let _operation = store.eks_networks.lock().await;
    let local_or_existing = {
        let db = store.lock()?;
        security::local(&db)? || db.query_row("SELECT EXISTS(SELECT 1 FROM eks_clusters WHERE account=?1 AND region=?2 AND (name=?3 OR json_extract(internal,'$.token')=?4))",params![ctx.account,ctx.region,input["name"].as_str(),input["clientRequestToken"].as_str()],|r|r.get::<_,bool>(0))?
    };
    if local_or_existing {
        return super::handle(store, ctx, "CreateCluster", input);
    }
    name(required(input, "name")?)?;
    let owner = uuid::Uuid::new_v4().simple().to_string();
    store.lock()?.execute(
        "INSERT INTO eks_networks(id,account,region) VALUES(?1,?2,?3)",
        params![owner, ctx.account, ctx.region],
    )?;
    let result = match services.json(ctx, "ec2", "AwsEmulatedEc2.AcquireEksNetwork", &json!({"owner":owner,"request":{"name":input["name"],"resourcesVpcConfig":input["resourcesVpcConfig"]}})).await {
        Ok(prepared) => {
            if prepared["id"] != owner { Err(Error::internal("EC2 returned another EKS network owner")) }
            else { handle_inner(store, ctx, "CreateCluster", input, None, Some(&prepared)) }
        }
        Err(error) => Err(error),
    };
    if result.is_err() {
        match release(services, ctx, &owner).await {
            Ok(()) => {
                store
                    .lock()?
                    .execute("DELETE FROM eks_networks WHERE id=?1", [&owner])?;
            }
            Err(error) => tracing::warn!(%owner,%error,"EKS network cleanup will retry"),
        }
    }
    result
}

pub(super) async fn update(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    let internal = {
        let db = store.lock()?;
        let (_, internal) = cluster(&db, ctx, required(input, "name")?)?;
        // Idempotent replays do not need a live dependency.
        let replay: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM eks_updates WHERE account=?1 AND region=?2 AND cluster=?3 AND token=?4)",params![ctx.account,ctx.region,input["name"].as_str(),input["clientRequestToken"].as_str()],|r|r.get(0))?;
        if internal.get("networkOwner").is_none() || replay {
            drop(db);
            return super::handle(store, ctx, "UpdateClusterConfig", input);
        }
        internal
    };
    let prepared = services
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.EnsureEksNetwork",
            &json!({"owner":internal["networkOwner"]}),
        )
        .await?;
    if prepared["id"] != internal["id"] {
        return Err(Error::internal("EC2 returned another EKS network owner"));
    }
    handle_inner(
        store,
        ctx,
        "UpdateClusterConfig",
        input,
        None,
        Some(&prepared),
    )
}

pub(super) async fn release(services: &Discovery, ctx: &Context, owner: &str) -> Result<(), Error> {
    services
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.ReleaseEksNetwork",
            &json!({"owner":owner}),
        )
        .await?;
    Ok(())
}

pub(super) async fn cleanup(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let Some(services) = services else {
        return Ok(());
    };
    let _operation = store.eks_networks.lock().await;
    let rows = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT id,account,region FROM eks_networks n WHERE NOT EXISTS(SELECT 1 FROM eks_clusters c WHERE json_extract(c.internal,'$.networkOwner')=n.id)")?;
        query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        match release(services, &ctx, &id).await {
            Ok(()) => {
                store
                    .lock()?
                    .execute("DELETE FROM eks_networks WHERE id=?1", [&id])?;
            }
            Err(error) => tracing::warn!(%id,%error,"EKS network cleanup will retry"),
        }
    }
    Ok(())
}
