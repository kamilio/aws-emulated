//! The EC2 security group EKS creates for its control plane and managed workers.
use super::*;
use crate::ec2_catalog as ec2;

fn owned(db: &Connection, ctx: &Context, id: &str, internal: &Value) -> Result<Value, Error> {
    let group = ec2::load(db, ctx, "security-group", id)?;
    let matches: bool = db.query_row("SELECT COALESCE(json_extract(attributes,'$.eksCluster')=?4,0) FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group' AND id=?3",params![ctx.account,ctx.region,id,internal["id"].as_str()],|r|r.get(0))?;
    if !matches {
        return Err(Error::internal("Cluster security group ownership mismatch"));
    }
    Ok(group)
}

pub(super) fn ensure(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    internal: &Value,
) -> Result<(), Error> {
    let name = required(doc, "name")?.to_owned();
    let vpc = required(&doc["resourcesVpcConfig"], "vpcId")?.to_owned();
    let mut group = if let Some(id) = doc["resourcesVpcConfig"]["clusterSecurityGroupId"].as_str() {
        owned(db, ctx, id, internal)?
    } else {
        ec2::load(db, ctx, "vpc", &vpc)?;
        let suffix = uuid::Uuid::new_v4().as_u128() % 10_000_000_000;
        let group_name = format!("eks-cluster-sg-{name}-{suffix:010}");
        let id = ec2::create_group(
            db,
            ctx,
            &group_name,
            "EKS created security group applied to ENI that is attached to EKS Control Plane master nodes, as well as any managed workloads.",
            &vpc,
            json!([]),
        )?;
        db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.eksCluster',?4) WHERE account=?1 AND region=?2 AND kind='security-group' AND id=?3",params![ctx.account,ctx.region,id,internal["id"].as_str()])?;
        doc["resourcesVpcConfig"]["clusterSecurityGroupId"] = json!(id);
        ec2::load(db, ctx, "security-group", &id)?
    };
    let id = required(&group, "groupId")?.to_owned();
    let defaults = json!([{"key":"Name","value":group["groupName"]},{"key":"aws:eks:cluster-name","value":name},{"key":format!("kubernetes.io/cluster/{name}"),"value":"owned"}]);
    let tags = group["tagSet"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Invalid cluster security group tags"))?;
    for tag in defaults.as_array().expect("tags") {
        tags.retain(|old| old["key"] != tag["key"]);
        tags.push(tag.clone());
    }
    ec2::save(db, ctx, "security-group", &id, &group)?;
    let rules = ec2::list(db, ctx, "security-group-rule")?;
    for egress in [false, true] {
        if !rules.iter().any(|rule| {
            rule["groupId"] == id
                && rule["isEgress"] == egress
                && rule["ipProtocol"] == "-1"
                && rule["referencedGroupInfo"]["groupId"] == id
                && rule["referencedGroupInfo"]["userId"] == ctx.account
        }) {
            let rule_id = ec2::new_id("sgr");
            let rule = json!({"securityGroupRuleId":rule_id,"groupId":id,"groupOwnerId":ctx.account,"isEgress":egress,"ipProtocol":"-1","description":"Allows EFA traffic, which is not matched by CIDR rules.","referencedGroupInfo":{"groupId":id,"userId":ctx.account,"vpcId":vpc},"tagSet":[]});
            ec2::save(db, ctx, "security-group-rule", &rule_id, &rule)?;
        }
    }
    Ok(())
}

pub(super) fn remove(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    internal: &Value,
) -> Result<(), Error> {
    let Some(id) = doc["resourcesVpcConfig"]["clusterSecurityGroupId"].as_str() else {
        return Ok(());
    };
    match owned(db, ctx, id, internal) {
        Ok(_) => ec2::delete_group(db, ctx, id),
        Err(error) if error.code == "InvalidGroup.NotFound" => Ok(()),
        Err(error) => Err(error),
    }
}

/// Upgrade older cluster and worker metadata without replacing native pods or nodes.
pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    let tx = db.unchecked_transaction()?;
    let rows = tx.prepare("SELECT account,region,document,internal FROM eks_clusters WHERE json_extract(document,'$.resourcesVpcConfig.clusterSecurityGroupId') IS NULL AND json_extract(document,'$.status')!='DELETING'")?.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))?.collect::<Result<Vec<_>,_>>()?;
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
