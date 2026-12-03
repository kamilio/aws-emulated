//! EKS intent and acknowledgements for independently owned EC2 workers.
use super::*;
use crate::discovery::Discovery;

fn services(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Restore discovery to reconcile the managed EC2 owner",
        )
    })
}
// The caller holds eks_scaling, serializing admission with orphan cleanup.
pub(super) async fn create(
    store: &Store,
    ctx: &Context,
    input: &Value,
    discovery: &Discovery,
    mut prepared: Value,
) -> Result<Value, Error> {
    let cluster_internal = {
        let db = store.lock()?;
        let (_, internal) = cluster(&db, ctx, required(input, "clusterName")?)?;
        let existing:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3 AND (name=?4 OR json_extract(internal,'$.token')=?5))",params![ctx.account,ctx.region,input["clusterName"].as_str(),input["nodegroupName"].as_str(),input["clientRequestToken"].as_str()],|r|r.get(0))?;
        if existing || (internal.get("networkOwner").is_none() && security::local(&db)?) {
            drop(db);
            return handle_inner(store, ctx, "CreateNodegroup", input, None, Some(&prepared));
        }
        internal
    };
    let owner = prepared["id"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
    store.lock()?.execute(
        "INSERT INTO eks_compute_owners(id,account,region) VALUES(?1,?2,?3)",
        params![owner, ctx.account, ctx.region],
    )?;
    let request = json!({"clusterOwner":cluster_internal["networkOwner"],"clusterName":input["clusterName"],"nodegroupName":input["nodegroupName"],"subnets":input["subnets"],"instanceTypes":input.get("instanceTypes").cloned().unwrap_or(json!(["t3.medium"])),"diskSize":input.get("diskSize").cloned().unwrap_or(json!(20))});
    let result = match discovery
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.AcquireEksCompute",
            &json!({"owner":owner,"request":request}),
        )
        .await
    {
        Ok(compute) => {
            if compute["id"] != owner {
                Err(Error::internal("EC2 returned another compute owner"))
            } else {
                prepared.as_object_mut().expect("prepared").extend(
                    compute
                        .as_object()
                        .ok_or_else(|| Error::internal("Invalid compute response"))?
                        .clone(),
                );
                prepared["computeOwner"] = json!("remote");
                prepared["scalingOwner"] = json!("remote");
                handle_inner(store, ctx, "CreateNodegroup", input, None, Some(&prepared))
            }
        }
        Err(error) => Err(error),
    };
    if result.is_err() {
        if let Err(error) = release(store, ctx, &owner, discovery).await {
            tracing::warn!(%owner,%error,"EKS compute admission cleanup will retry");
        }
    }
    result
}
async fn release(
    store: &Store,
    ctx: &Context,
    owner: &str,
    discovery: &Discovery,
) -> Result<(), Error> {
    discovery
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.ReleaseEksCompute",
            &json!({"owner":owner}),
        )
        .await?;
    store
        .lock()?
        .execute("DELETE FROM eks_compute_owners WHERE id=?1", [owner])?;
    Ok(())
}
pub(super) async fn cleanup(store: &Store, discovery: Option<&Discovery>) -> Result<(), Error> {
    let Some(discovery) = discovery else {
        return Ok(());
    };
    let _change = store.eks_scaling.lock().await;
    let rows = {
        let db = store.lock()?;
        let mut q=db.prepare("SELECT id,account,region FROM eks_compute_owners o WHERE NOT EXISTS(SELECT 1 FROM eks_nodegroups g WHERE json_extract(g.internal,'$.id')=o.id)")?;
        q.query_map([], |r| {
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
        if let Err(error) = release(store, &ctx, &owner, discovery).await {
            tracing::warn!(%owner,%error,"EKS orphan compute cleanup will retry");
        }
    }
    Ok(())
}
pub(super) async fn refresh(
    store: &Store,
    ctx: &Context,
    cluster: &str,
    name: &str,
    discovery: Option<&Discovery>,
) -> Result<(), Error> {
    let (group, remove) = {
        let db = store.lock()?;
        let (doc, group) = nodegroups::load(&db, ctx, cluster, name)?;
        if group["computeOwner"] != "remote" || group["computeReleased"] == true {
            return Ok(());
        }
        let empty:bool=db.query_row("SELECT NOT EXISTS(SELECT 1 FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4)",params![ctx.account,ctx.region,cluster,name],|r|r.get(0))?;
        let remove = doc["status"] == "DELETING"
            && empty
            && compute::scaling_group(&db, ctx, &group)?.is_none();
        (group, remove)
    };
    let owner = required(&group, "id")?;
    let discovery = services(discovery)?;
    if remove {
        discovery
            .json(
                ctx,
                "ec2",
                "AwsEmulatedEc2.ReleaseEksCompute",
                &json!({"owner":owner}),
            )
            .await?;
        store.lock()?.execute("UPDATE eks_nodegroups SET internal=json_set(internal,'$.computeReleased',json('true')) WHERE account=?1 AND region=?2 AND json_extract(internal,'$.id')=?3",params![ctx.account,ctx.region,owner])?;
    } else {
        let nodes = {
            let db = store.lock()?;
            let mut q=db.prepare("SELECT id FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4")?;
            q.query_map(params![ctx.account, ctx.region, cluster, name], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        let snapshots = discovery
            .json(
                ctx,
                "ec2",
                "AwsEmulatedEc2.ReadEksCompute",
                &json!({"owner":owner,"nodes":nodes}),
            )
            .await?;
        store.lock()?.execute("UPDATE eks_nodegroups SET internal=json_set(internal,'$.computeSnapshot',json(?1)) WHERE account=?2 AND region=?3 AND json_extract(internal,'$.id')=?4",params![snapshots.to_string(),ctx.account,ctx.region,owner])?;
    }
    Ok(())
}
pub(super) async fn worker(
    ctx: &Context,
    node: &Value,
    action: &str,
    mut input: Value,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    input["owner"] = node["computeOwner"].clone();
    input["node"] = node["id"].clone();
    services(discovery)?
        .json(ctx, "ec2", &format!("AwsEmulatedEc2.{action}"), &input)
        .await
}
pub(super) async fn allocate(
    store: &Store,
    ctx: &Context,
    node: &Value,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    let state = worker(
        ctx,
        node,
        "AllocateEksWorker",
        json!({"request":node["computeRequest"]}),
        discovery,
    )
    .await?;
    if state["attributes"]["nodeId"] != node["id"]
        || state["attributes"]["groupId"] != node["computeOwner"]
    {
        return Err(Error::internal("EC2 returned another worker"));
    }
    let mut node = node.clone();
    node["instanceId"] = state["instance"]["instanceId"].clone();
    required(&node, "instanceId")?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // Only immutable allocation fields are acknowledged; API changes to the
    // node's deletion/generation state must survive the network call.
    let saved=tx.execute("UPDATE eks_nodegroup_nodes SET document=json_set(document,'$.instanceId',?1) WHERE account=?2 AND region=?3 AND id=?4 AND json_extract(document,'$.computeOwner')=?5",params![node["instanceId"].as_str(),ctx.account,ctx.region,node["id"].as_str(),node["computeOwner"].as_str()])?;
    if saved != 1 {
        return Err(Error::internal(
            "Worker intent disappeared before allocation acknowledgement",
        ));
    }
    let raw:String=tx.query_row("SELECT internal FROM eks_nodegroups WHERE account=?1 AND region=?2 AND json_extract(internal,'$.id')=?3",params![ctx.account,ctx.region,node["computeOwner"].as_str()],|r|r.get(0))?;
    let mut group: Value = serde_json::from_str(&raw)?;
    if !group["computeSnapshot"].is_object() {
        group["computeSnapshot"] = json!({});
    }
    group["computeSnapshot"][required(&node, "id")?] = state;
    tx.execute("UPDATE eks_nodegroups SET internal=?1 WHERE account=?2 AND region=?3 AND json_extract(internal,'$.id')=?4",params![group.to_string(),ctx.account,ctx.region,node["computeOwner"].as_str()])?;
    tx.commit()?;
    Ok(node)
}
