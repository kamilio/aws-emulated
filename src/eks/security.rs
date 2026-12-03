//! The EC2 security group EKS creates for its control plane and managed workers.
use super::*;
use crate::ec2_catalog as ec2;

pub(super) use crate::ec2_catalog::eks::{ensure, remove};

pub(super) fn local(db: &Connection) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ec2_resources')", [], |r| r.get(0))?)
}

/// Upgrade older cluster and worker metadata without replacing native pods or nodes.
pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    if !local(db)? { return Ok(()); }
    let tx = db.unchecked_transaction()?;
    let rows = tx.prepare("SELECT account,region,document,internal FROM eks_clusters WHERE json_extract(document,'$.resourcesVpcConfig.clusterSecurityGroupId') IS NULL AND json_extract(document,'$.status')!='DELETING' AND json_extract(internal,'$.networkOwner') IS NULL")?.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))?.collect::<Result<Vec<_>,_>>()?;
    for (account, region, raw, internal) in rows {
        let ctx = Context {
            account: account.clone(),
            region,
            endpoint: String::new(),
            identity: None,
            access_key: account,
        };
        let mut doc: Value = serde_json::from_str(&raw)?;
        let internal: Value = serde_json::from_str(&internal)?;
        ensure(&tx, &ctx, &mut doc, &internal)?;
        save(&tx, &ctx, &doc)?;
        let id = required(&doc["resourcesVpcConfig"], "clusterSecurityGroupId")?;
        let group = ec2::load(&tx, &ctx, "security-group", id)?;
        let groups = json!([{"groupId":id,"groupName":group["groupName"]}]);
        let workers=tx.prepare("SELECT id,kind,document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND json_extract(attributes,'$.runtime')='eks' AND json_extract(attributes,'$.cluster')=?3 AND kind IN ('instance','network-interface','launch-template')")?.query_map(params![ctx.account,ctx.region,doc["name"].as_str()],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))?.collect::<Result<Vec<_>,_>>()?;
        for (worker_id, kind, raw, attrs) in workers {
            let mut worker: Value = serde_json::from_str(&raw)?;
            if kind == "launch-template" {
                let mut attrs: Value = serde_json::from_str(&attrs)?;
                if let Some(versions) = attrs["versions"].as_object_mut() {
                    for version in versions.values_mut() {
                        version["data"]["SecurityGroupId.1"] = json!(id);
                    }
                }
                tx.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind=?4 AND id=?5",params![attrs.to_string(),ctx.account,ctx.region,kind,worker_id])?;
            } else if worker["instanceState"]["name"] != "terminated" {
                worker["groupSet"] = groups.clone();
                if let Some(interfaces) = worker["networkInterfaceSet"].as_array_mut() {
                    for interface in interfaces {
                        interface["groupSet"] = groups.clone();
                    }
                }
                ec2::save(&tx, &ctx, &kind, &worker_id, &worker)?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}
