//! Source-side checkpointing for independently owned Auto Scaling groups.
use super::*;
use crate::discovery::Discovery;

fn unavailable() -> Error {
    Error::new(
        "ServiceDisabled",
        "Restore discovery to reconcile the managed Auto Scaling owner",
    )
}
async fn finish(
    store: &Store,
    ctx: &Context,
    owner: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let task: Option<(String, i64, Option<String>)> = store
        .lock()?
        .query_row(
            "SELECT token,sequence,result FROM eks_scaling_tasks WHERE owner=?1",
            [owner],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((token, sequence, result)) = task else {
        return Ok(());
    };
    let result = result
        .map(|v| serde_json::from_str::<Value>(&v))
        .transpose()?
        .unwrap_or(Value::Null);
    let snapshot = services
        .ok_or_else(unavailable)?
        .json(
            ctx,
            "autoscaling",
            "AwsEmulatedAutoScaling.FinishEksScaling",
            &json!({"owner":owner,"token":token,"sequence":sequence,"result":result}),
        )
        .await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("UPDATE eks_nodegroups SET internal=json_set(internal,'$.scalingSnapshot',json(?1)) WHERE account=?2 AND region=?3 AND json_extract(internal,'$.id')=?4 AND json_extract(internal,'$.scalingOwner')='remote'",params![snapshot.to_string(),ctx.account,ctx.region,owner])?;
    tx.execute("DELETE FROM eks_scaling_tasks WHERE token=?1", [token])?;
    tx.commit()?;
    Ok(())
}
/// Caller holds the source handoff mutex, so a pending row cannot be in flight.
pub(super) async fn recover(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q = db.prepare("SELECT account,region,owner FROM eks_scaling_tasks")?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, owner) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = finish(store, &ctx, &owner, services).await {
            tracing::warn!(%owner,%error,"EKS scaling recovery will retry");
        }
    }
    Ok(())
}

pub(super) async fn run<T>(
    store: &Store,
    ctx: &Context,
    cluster_name: &str,
    name: &str,
    services: Option<&Discovery>,
    operation: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    let _change = store.eks_scaling.lock().await;
    let owner = {
        let db = store.lock()?;
        let (_, internal) = nodegroups::load(&db, ctx, cluster_name, name)?;
        if internal["scalingOwner"] == "remote" {
            Some(required(&internal, "id")?.to_owned())
        } else {
            None
        }
    };
    let Some(owner) = owner else {
        let _admission = store.autoscaling_targets.lock().await;
        let group = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let (mut doc, mut internal) = nodegroups::load(&tx, ctx, cluster_name, name)?;
            compute::provision(&tx, ctx, &mut doc, &mut internal)?;
            let group = if doc["status"] == "DELETING" {
                None
            } else {
                internal["compute"]["group"].as_str().map(str::to_owned)
            };
            tx.commit()?;
            group
        };
        if let Some(group) = group {
            crate::autoscaling_role::adopt(store, services, ctx, &group).await?;
        }
        return operation();
    };
    finish(store, ctx, &owner, services).await?;
    let internal = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let (mut doc, mut internal) = nodegroups::load(&tx, ctx, cluster_name, name)?;
        compute::provision(&tx, ctx, &mut doc, &mut internal)?;
        tx.commit()?;
        internal
    };
    if internal["scalingOwner"] != "remote" || internal.get("compute").is_none() {
        return operation();
    }
    let owner = required(&internal, "id")?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    let sequence = internal["scalingSequence"]
        .as_i64()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::internal("EKS scaling sequence exhausted"))?;
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        tx.execute("UPDATE eks_nodegroups SET internal=json_set(internal,'$.scalingSequence',?1) WHERE account=?2 AND region=?3 AND json_extract(internal,'$.id')=?4",params![sequence,ctx.account,ctx.region,owner])?;
        tx.execute("INSERT INTO eks_scaling_tasks(token,account,region,owner,sequence) VALUES(?1,?2,?3,?4,?5)",params![token,ctx.account,ctx.region,owner,sequence])?;
        tx.commit()?;
    }
    let prepared=match services.ok_or_else(unavailable) {
        Ok(services)=>services.json(ctx,"autoscaling","AwsEmulatedAutoScaling.ReserveEksScaling",&json!({"owner":owner,"token":token,"sequence":sequence,"create":internal["scalingCreate"]})).await,
        Err(error)=>Err(error),
    };
    let result = match prepared {
        Ok(snapshot) => {
            let saved = (|| {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let (mut doc, mut current) = nodegroups::load(&tx, ctx, cluster_name, name)?;
                if current["id"] != owner {
                    return Err(in_use("Node group changed during scaling ownership lookup"));
                }
                current["scalingSnapshot"] = snapshot.clone();
                current
                    .as_object_mut()
                    .expect("internal")
                    .remove("scalingCreate");
                if snapshot.is_array()
                    && doc["status"] != "DELETING"
                    && snapshot[1]["deleting"] != true
                {
                    for (aws, eks) in [
                        ("MinSize", "minSize"),
                        ("MaxSize", "maxSize"),
                        ("DesiredCapacity", "desiredSize"),
                    ] {
                        doc["scalingConfig"][eks] = snapshot[0][aws].clone();
                    }
                }
                tx.execute("UPDATE eks_nodegroups SET document=?1,internal=?2 WHERE account=?3 AND region=?4 AND cluster=?5 AND name=?6",params![doc.to_string(),current.to_string(),ctx.account,ctx.region,cluster_name,name])?;
                tx.commit()?;
                Ok(())
            })();
            saved.and_then(|()| operation())
        }
        Err(error) => Err(error),
    };
    finish(store, ctx, owner, services).await?;
    result
}

pub(super) async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let prepared = json!({"scalingOwner":"remote"});
    if action == "UpdateNodegroupConfig" {
        let replay = store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM eks_nodegroup_updates WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 AND token=?5)",params![ctx.account,ctx.region,input["clusterName"].as_str(),input["nodegroupName"].as_str(),input["clientRequestToken"].as_str()],|r|r.get::<_,bool>(0))?;
        if replay {
            return handle_inner(store, ctx, action, input, None, Some(&prepared));
        }

        {
            let _change = store.eks_scaling.lock().await;
            let local = {
                let db = store.lock()?;
                nodegroups::load(&db, ctx, required(input, "clusterName")?, required(input, "nodegroupName")?)?.1["scalingOwner"] != "remote"
            };
            // Local configuration retains ordinary EKS validation. The runtime
            // admits the role before allocating workers for the requested capacity.
            if local {
                return handle_inner(store, ctx, action, input, None, Some(&prepared));
            }
        }
        return run(
            store,
            ctx,
            required(input, "clusterName")?,
            required(input, "nodegroupName")?,
            services,
            || handle_inner(store, ctx, action, input, None, Some(&prepared)),
        )
        .await;
    }
    let _change = store.eks_scaling.lock().await;
    if action == "CreateNodegroup"
        && let Some(services) = services
    {
        return super::roles::create(store, ctx, input, services).await;
    }
    handle_inner(store, ctx, action, input, None, services.map(|_| &prepared))
}
