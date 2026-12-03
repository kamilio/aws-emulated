//! Durable ownership for EKS worker resources in an independent EC2 process.
use super::{self as ec2, eks_workers as workers};
use crate::{Context, Error, Store};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

fn invalid(message: &str) -> Error {
    Error::new("InvalidParameterException", message)
}
fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Missing ownership field"))
}
fn token<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    text(value, key).and_then(|v| {
        if v.len() == 32 && v.bytes().all(|c| c.is_ascii_hexdigit()) {
            Ok(v)
        } else {
            Err(invalid("Invalid ownership token"))
        }
    })
}
fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    if value
        .as_object()
        .is_none_or(|v| v.keys().any(|k| !names.contains(&k.as_str())))
    {
        return Err(invalid("Invalid ownership fields"));
    }
    Ok(())
}
fn conflict() -> Error {
    Error::new(
        "IdempotentParameterMismatch",
        "Ownership was requested with different parameters",
    )
}
fn busy() -> Error {
    Error::new("ResourceInUseException", "Managed workers still exist")
}
fn state(db: &Connection, ctx: &Context, owner: &str, node: &Value) -> Result<Value, Error> {
    let instance = workers::instance(db, ctx, node)?;
    let attrs = ec2::instance_attributes(db, ctx, text(node, "instanceId")?)?;
    if attrs["runtime"] != "eks" || attrs["eksOwner"] != "remote" || attrs["groupId"] != owner {
        return Err(Error::internal("Independent worker ownership mismatch"));
    }
    Ok(json!({"instance":instance,"attributes":attrs}))
}
/// Public lifecycle requests may change only explicitly remote-owned workers.
pub fn owns(db: &Connection, ctx: &Context, id: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_eks_workers w JOIN ec2_eks_compute g USING(account,region,owner) WHERE w.account=?1 AND w.region=?2 AND json_extract(w.response,'$.instanceId')=?3 AND g.released=0 AND w.released=0) OR EXISTS(SELECT 1 FROM ec2_resources r JOIN ec2_eks_compute g ON g.account=r.account AND g.region=r.region AND g.owner=json_extract(r.attributes,'$.groupId') WHERE r.account=?1 AND r.region=?2 AND r.kind='instance' AND r.id=?3 AND json_extract(r.attributes,'$.runtime')='eks' AND json_extract(r.attributes,'$.eksOwner')='remote' AND json_extract(r.document,'$.instanceState.name')='terminated')",params![ctx.account,ctx.region,id],|r|r.get(0))?)
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    fields(
        input,
        &[
            "owner",
            "request",
            "node",
            "operation",
            "restart",
            "started",
            "nodes",
        ],
    )?;
    let owner = token(input, "owner")?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row:Option<(String,String,bool)>=tx.query_row("SELECT request,response,released FROM ec2_eks_compute WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if action == "ReleaseEksCompute" {
        if let Some((_, response, false)) = &row {
            let live:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM ec2_eks_workers WHERE account=?1 AND region=?2 AND owner=?3 AND released=0)",params![ctx.account,ctx.region,owner],|r|r.get(0))?;
            if live {
                return Err(busy());
            }
            let response: Value = serde_json::from_str(response)?;
            workers::delete_group(&tx, ctx, &json!({"id":owner,"compute":response["compute"]}))?;
        }
        tx.execute("INSERT INTO ec2_eks_compute(account,region,owner,request,response,released) VALUES(?1,?2,?3,'null','{}',1) ON CONFLICT(account,region,owner) DO UPDATE SET released=1",params![ctx.account,ctx.region,owner])?;
        // The group tombstone fences every old worker allocation after release.
        tx.execute(
            "DELETE FROM ec2_eks_workers WHERE account=?1 AND region=?2 AND owner=?3",
            params![ctx.account, ctx.region, owner],
        )?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if row.as_ref().is_some_and(|v| v.2) {
        return Err(invalid("Compute ownership has been released"));
    }
    if action == "AcquireEksCompute" {
        if let Some((request, response, _)) = row {
            if serde_json::from_str::<Value>(&request)? != input["request"] {
                return Err(conflict());
            }
            return Ok(serde_json::from_str(&response)?);
        }
        let request = &input["request"];
        fields(
            request,
            &[
                "clusterOwner",
                "clusterName",
                "nodegroupName",
                "subnets",
                "instanceTypes",
                "diskSize",
            ],
        )?;
        let cluster_owner = token(request, "clusterOwner")?;
        let cluster_name = text(request, "clusterName")?;
        let name = text(request, "nodegroupName")?;
        if name.len() > 63
            || !name.as_bytes()[0].is_ascii_alphanumeric()
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        {
            return Err(invalid("Invalid node group name"));
        }
        let network:Option<(String,String)>=tx.query_row("SELECT request,response FROM ec2_eks_networks WHERE account=?1 AND region=?2 AND owner=?3 AND released=0",params![ctx.account,ctx.region,cluster_owner],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let (network_request, network) =
            network.ok_or_else(|| invalid("Cluster networking is unavailable"))?;
        if serde_json::from_str::<Value>(&network_request)?["name"] != cluster_name {
            return Err(invalid("Cluster network ownership mismatch"));
        }
        let network: Value = serde_json::from_str(&network)?;
        let subnets = request["subnets"]
            .as_array()
            .filter(|v| (1..=16).contains(&v.len()))
            .ok_or_else(|| invalid("Invalid subnets"))?;
        let mut zones = vec![];
        let mut seen = std::collections::BTreeSet::new();
        for subnet in subnets {
            let id = subnet
                .as_str()
                .filter(|v| seen.insert(*v))
                .ok_or_else(|| invalid("Invalid or duplicate subnet"))?;
            let subnet = ec2::load(&tx, ctx, "subnet", id)?;
            if subnet["vpcId"] != network["config"]["vpcId"] {
                return Err(invalid("Worker subnet must belong to the cluster VPC"));
            }
            zones.push(text(&subnet, "availabilityZone")?.to_owned());
        }
        let types = request["instanceTypes"]
            .as_array()
            .filter(|v| (1..=20).contains(&v.len()))
            .ok_or_else(|| invalid("Invalid instance types"))?;
        for kind in types {
            if kind.as_str().and_then(ec2::types::get).is_none() {
                return Err(invalid("Unknown instance type"));
            }
        }
        if request["diskSize"].as_u64().is_none_or(|v| v == 0) {
            return Err(invalid("Invalid worker disk size"));
        }
        let cluster_group = &network["config"]["clusterSecurityGroupId"];
        let mut compute = workers::provision(
            &tx,
            ctx,
            request,
            &json!({"id":owner}),
            cluster_group,
            workers::IMAGE,
        )?;
        compute["group"] = json!(format!("eks-{name}-{owner}"));
        tx.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.eksOwner','remote') WHERE account=?1 AND region=?2 AND json_extract(attributes,'$.runtime')='eks' AND json_extract(attributes,'$.groupId')=?3",params![ctx.account,ctx.region,owner])?;
        let response =
            json!({"id":owner,"compute":compute,"zones":zones,"clusterGroup":cluster_group});
        tx.execute("INSERT INTO ec2_eks_compute(account,region,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,owner,request.to_string(),response.to_string()])?;
        tx.commit()?;
        return Ok(response);
    }
    let (request, response, _) = row.ok_or_else(|| invalid("Compute ownership is missing"))?;
    let request: Value = serde_json::from_str(&request)?;
    let response: Value = serde_json::from_str(&response)?;
    if action == "ReadEksCompute" {
        let nodes = input["nodes"]
            .as_array()
            .filter(|v| v.len() <= 10000)
            .ok_or_else(|| invalid("Invalid worker snapshot selection"))?;
        let mut snapshots = serde_json::Map::new();
        for id in nodes {
            let id = token(&json!({"node":id}), "node")?.to_owned();
            let raw:Option<String>=tx.query_row("SELECT response FROM ec2_eks_workers WHERE account=?1 AND region=?2 AND owner=?3 AND node=?4 AND json_extract(response,'$.instanceId') IS NOT NULL",params![ctx.account,ctx.region,owner,id],|r|r.get(0)).optional()?;
            // Released workers remain readable until the source acknowledges
            // its own deletion. Only source-selected worker IDs are returned.
            if let Some(raw) = raw {
                snapshots.insert(id, state(&tx, ctx, owner, &serde_json::from_str(&raw)?)?);
            }
        }
        return Ok(Value::Object(snapshots));
    }
    if !matches!(
        action,
        "AllocateEksWorker" | "ReleaseEksWorker" | "ReadEksWorker" | "CheckpointEksWorker"
    ) {
        return Err(Error::unsupported(action));
    }
    let id = token(input, "node")?;
    let row:Option<(String,String,bool)>=tx.query_row("SELECT request,response,released FROM ec2_eks_workers WHERE account=?1 AND region=?2 AND owner=?3 AND node=?4",params![ctx.account,ctx.region,owner,id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if action == "ReleaseEksWorker" {
        if let Some((_, node, false)) = &row {
            let node: Value = serde_json::from_str(node)?;
            state(&tx, ctx, owner, &node)?;
            workers::terminate(&tx, ctx, &node)?;
        }
        tx.execute("INSERT INTO ec2_eks_workers(account,region,owner,node,request,response,released) VALUES(?1,?2,?3,?4,'null','{}',1) ON CONFLICT(account,region,owner,node) DO UPDATE SET released=1",params![ctx.account,ctx.region,owner,id])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if row.as_ref().is_some_and(|v| v.2) {
        return Err(invalid("Worker ownership has been released"));
    }
    let node = if action == "AllocateEksWorker" {
        if let Some((previous, node, _)) = row {
            if serde_json::from_str::<Value>(&previous)? != input["request"] {
                return Err(conflict());
            }
            serde_json::from_str::<Value>(&node)?
        } else {
            let input_request = &input["request"];
            fields(input_request, &["ordinal", "tags"])?;
            let ordinal = input_request["ordinal"]
                .as_u64()
                .filter(|v| *v <= i64::MAX as u64)
                .ok_or_else(|| invalid("Invalid worker ordinal"))?;
            let tags = input_request["tags"]
                .as_array()
                .filter(|v| v.len() <= 50)
                .ok_or_else(|| invalid("Invalid launch tags"))?;
            for tag in tags {
                fields(tag, &["Key", "Value", "PropagateAtLaunch"])?;
                if text(tag, "Key")?.len() > 128
                    || tag["Value"].as_str().is_none_or(|v| v.len() > 256)
                    || !tag["PropagateAtLaunch"].is_boolean()
                {
                    return Err(invalid("Invalid launch tag"));
                }
            }
            let mut node = json!({"id":id,"ordinal":ordinal});
            workers::allocate(
                &tx,
                ctx,
                &request,
                &json!({"id":owner,"compute":response["compute"]}),
                &mut node,
                &response["clusterGroup"],
                &input_request["tags"],
            )?;
            tx.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.eksOwner','remote') WHERE account=?1 AND region=?2 AND json_extract(attributes,'$.runtime')='eks' AND json_extract(attributes,'$.groupId')=?3 AND json_extract(attributes,'$.nodeId')=?4",params![ctx.account,ctx.region,owner,id])?;
            tx.execute("INSERT INTO ec2_eks_workers(account,region,owner,node,request,response,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.account,ctx.region,owner,id,input_request.to_string(),node.to_string()])?;
            node
        }
    } else {
        let (_, node, _) = row.ok_or_else(|| invalid("Worker ownership is missing"))?;
        serde_json::from_str(&node)?
    };
    state(&tx, ctx, owner, &node)?;
    let mut applied = true;
    if action == "CheckpointEksWorker" {
        match text(input, "operation")? {
            "ready" => workers::ready(&tx, ctx, &node)?,
            "stopped" => workers::stopped(&tx, ctx, &node)?,
            "begin_restart" => {
                applied = workers::begin_restart(
                    &tx,
                    ctx,
                    &node,
                    text(input, "restart")?,
                    text(input, "started")?,
                )?
            }
            "finish_restart" => workers::finish_restart(&tx, ctx, &node, text(input, "restart")?)?,
            _ => return Err(invalid("Invalid worker checkpoint")),
        }
    }
    let mut result = state(&tx, ctx, owner, &node)?;
    result["applied"] = json!(applied);
    tx.commit()?;
    Ok(result)
}
