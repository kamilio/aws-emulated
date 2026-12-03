//! Source intent and acknowledgements for independently owned worker roles.
use super::*;
use crate::discovery::Discovery;

// The caller serializes admission and orphan cleanup with eks_scaling.
pub(super) async fn create(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    let mut prepared = json!({"scalingOwner":"remote"});
    let remote = {
        let db = store.lock()?;
        let existing: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3 AND (name=?4 OR json_extract(internal,'$.token')=?5))",params![ctx.account,ctx.region,input["clusterName"].as_str(),input["nodegroupName"].as_str(),input["clientRequestToken"].as_str()],|r|r.get(0))?;
        if existing {
            drop(db);
            return handle_inner(store, ctx, "CreateNodegroup", input, None, Some(&prepared));
        }
        cluster(&db, ctx, required(input, "clusterName")?)?;
        let arn = required(input, "nodeRole")?;
        nodegroups::validate_role(ctx, arn)?;
        let catalog: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')",[],|r|r.get(0))?;
        let bound: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM eks_remote_principals WHERE arn=?1)",
            [arn],
            |r| r.get(0),
        )?;
        !catalog || bound
    };
    if !remote {
        return compute_remote::create(store, ctx, input, services, prepared).await;
    }
    let owner = uuid::Uuid::new_v4().simple().to_string();
    store.lock()?.execute(
        "INSERT INTO eks_role_owners(id,account,region) VALUES(?1,?2,?3)",
        params![owner, ctx.account, ctx.region],
    )?;
    let result = async {
        let role = services
            .json(
                ctx,
                "iam",
                "AwsEmulatedIam.AcquireEksNodeRole",
                &json!({"owner":owner,"arn":input["nodeRole"]}),
            )
            .await
            .map_err(|error| {
                if error.code == "NoSuchEntity" {
                    invalid("The IAM node role does not exist")
                } else {
                    error
                }
            })?;
        prepared["id"] = json!(owner);
        prepared["roleOwner"] = json!("remote");
        prepared["roleId"] = json!(required(&role, "roleId")?);
        compute_remote::create(store, ctx, input, services, prepared).await
    }
    .await;
    if result.is_err() {
        if let Err(error) = release(store, ctx, &owner, services).await {
            tracing::warn!(%owner,%error,"EKS node role admission cleanup will retry");
        }
    }
    result
}
async fn release(
    store: &Store,
    ctx: &Context,
    owner: &str,
    services: &Discovery,
) -> Result<(), Error> {
    services
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.ReleaseEksNodeRole",
            &json!({"owner":owner}),
        )
        .await?;
    store
        .lock()?
        .execute("DELETE FROM eks_role_owners WHERE id=?1", [owner])?;
    Ok(())
}
pub(super) async fn cleanup(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let Some(services) = services else {
        return Ok(());
    };
    let _change = store.eks_scaling.lock().await;
    let rows = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT id,account,region FROM eks_role_owners o WHERE NOT EXISTS(SELECT 1 FROM eks_nodegroups g WHERE json_extract(g.internal,'$.id')=o.id)")?;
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
    for (owner, account, region) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = release(store, &ctx, &owner, services).await {
            tracing::warn!(%owner,%error,"EKS orphan node role cleanup will retry");
        }
    }
    Ok(())
}
pub(super) async fn refresh(
    store: &Store,
    ctx: &Context,
    cluster: &str,
    name: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let owner = {
        let db = store.lock()?;
        let (doc, group) = nodegroups::load(&db, ctx, cluster, name)?;
        if group["roleOwner"] != "remote"
            || group["roleReleased"] == true
            || doc["status"] != "DELETING"
        {
            return Ok(());
        }
        let empty:bool=db.query_row("SELECT NOT EXISTS(SELECT 1 FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4)",params![ctx.account,ctx.region,cluster,name],|r|r.get(0))?;
        if !empty
            || compute::scaling_group(&db, ctx, &group)?.is_some()
            || (group["computeOwner"] == "remote" && group["computeReleased"] != true)
        {
            return Ok(());
        }
        required(&group, "id")?.to_owned()
    };
    let services = services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Restore discovery to release the managed worker role",
        )
    })?;
    services
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.ReleaseEksNodeRole",
            &json!({"owner":owner}),
        )
        .await?;
    store.lock()?.execute("UPDATE eks_nodegroups SET internal=json_set(internal,'$.roleReleased',json('true')) WHERE account=?1 AND region=?2 AND json_extract(internal,'$.id')=?3",params![ctx.account,ctx.region,owner])?;
    Ok(())
}
