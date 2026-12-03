//! EKS network validation and security-group ownership at the EC2 authority.
use crate::ec2_catalog as ec2;
use crate::{Context, Error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn fields(input: &Value, allowed: &[&str]) -> Result<(), Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected a JSON object"))?
        .keys()
    {
        if !allowed.contains(&key.as_str()) {
            return Err(Error::unsupported(&format!("EKS field {key}")));
        }
    }
    Ok(())
}
fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    input.get(key).map_or(Ok(default), |v| {
        v.as_bool()
            .ok_or_else(|| invalid(format!("{key} must be boolean")))
    })
}
fn strings(value: &Value, min: usize, max: usize) -> Result<Vec<&str>, Error> {
    let array = value
        .as_array()
        .filter(|v| (min..=max).contains(&v.len()))
        .ok_or_else(|| invalid("Invalid list length"))?;
    let result = array
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("Expected nonempty strings"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if result.iter().collect::<BTreeSet<_>>().len() != result.len() {
        return Err(invalid("Duplicate list values"));
    }
    Ok(result)
}

pub fn validate(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    fields(
        input,
        &[
            "subnetIds",
            "securityGroupIds",
            "endpointPublicAccess",
            "endpointPrivateAccess",
            "publicAccessCidrs",
        ],
    )?;
    let ids = strings(&input["subnetIds"], 2, 16)?;
    let groups = input.get("securityGroupIds").cloned().unwrap_or(json!([]));
    let mut vpc = String::new();
    let mut zones = BTreeSet::new();
    for id in &ids {
        let subnet = crate::ec2_catalog::load(db, ctx, "subnet", id)
            .map_err(|_| invalid(format!("Subnet {id} does not exist")))?;
        let current = required(&subnet, "vpcId")?;
        if !vpc.is_empty() && vpc != current {
            return Err(invalid("Subnets must belong to one VPC"));
        }
        vpc = current.to_owned();
        zones.insert(required(&subnet, "availabilityZone")?.to_owned());
    }
    if zones.len() < 2 {
        return Err(invalid("Subnets must span at least two availability zones"));
    }
    for id in strings(&groups, 0, 5)? {
        let group = crate::ec2_catalog::load(db, ctx, "security-group", id)
            .map_err(|_| invalid(format!("Security group {id} does not exist")))?;
        if group["vpcId"] != vpc {
            return Err(invalid("Security groups must belong to the cluster VPC"));
        }
    }
    let public = boolean(input, "endpointPublicAccess", true)?;
    let private = boolean(input, "endpointPrivateAccess", false)?;
    if !public || private {
        return Err(Error::unsupported("EKS private endpoint access"));
    }
    let cidrs = input
        .get("publicAccessCidrs")
        .cloned()
        .unwrap_or(json!(["0.0.0.0/0"]));
    if cidrs != json!(["0.0.0.0/0"]) {
        return Err(Error::unsupported("EKS endpoint CIDR filtering"));
    }
    Ok(
        json!({"subnetIds":ids,"securityGroupIds":groups,"vpcId":vpc,"endpointPublicAccess":public,"endpointPrivateAccess":private,"publicAccessCidrs":cidrs}),
    )
}

fn owned(db: &Connection, ctx: &Context, id: &str, internal: &Value) -> Result<Value, Error> {
    let group = ec2::load(db, ctx, "security-group", id)?;
    let matches: bool = db.query_row("SELECT COALESCE(json_extract(attributes,'$.eksCluster')=?4,0) FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group' AND id=?3",params![ctx.account,ctx.region,id,internal["id"].as_str()],|r|r.get(0))?;
    if !matches {
        return Err(Error::internal("Cluster security group ownership mismatch"));
    }
    Ok(group)
}

pub fn ensure(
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

pub fn remove(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    let Some(id) = doc["resourcesVpcConfig"]["clusterSecurityGroupId"].as_str() else {
        return Ok(());
    };
    match owned(db, ctx, id, internal) {
        Ok(_) => ec2::delete_group(db, ctx, id),
        Err(error) if error.code == "InvalidGroup.NotFound" => Ok(()),
        Err(error) => Err(error),
    }
}

/// Private local IPC; callers serialize this with EC2 mutations.
pub fn handle(
    store: &crate::Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let owner = required(input, "owner")?;
    if owner.len() != 32 || !owner.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid("Invalid EKS network ownership token"));
    }
    if !matches!(
        action,
        "AcquireEksNetwork" | "EnsureEksNetwork" | "ReleaseEksNetwork"
    ) {
        return Err(Error::unsupported(action));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let previous: Option<(String, String, bool)> = tx.query_row(
        "SELECT request,response,released FROM ec2_eks_networks WHERE account=?1 AND region=?2 AND owner=?3",
        params![ctx.account, ctx.region, owner], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).optional()?;
    if action == "ReleaseEksNetwork" {
        if let Some((_, response, false)) = &previous {
            let response: Value = serde_json::from_str(response)?;
            remove(
                &tx,
                ctx,
                &json!({"resourcesVpcConfig":response["config"]}),
                &json!({"id":owner}),
            )?;
        }
        // A release arriving before an old timed-out acquire must fence it too.
        tx.execute("INSERT INTO ec2_eks_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,'null','{}',1) ON CONFLICT(account,region,owner) DO UPDATE SET released=1", params![ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if let Some((request, response, released)) = previous {
        if released {
            return Err(invalid("EKS network ownership has already been released"));
        }
        let request: Value = serde_json::from_str(&request)?;
        if action == "AcquireEksNetwork" && request != input["request"] {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "EKS network ownership was requested with different parameters",
            ));
        }
        let response: Value = serde_json::from_str(&response)?;
        if action == "EnsureEksNetwork" {
            let mut doc = json!({"name":request["name"],"resourcesVpcConfig":response["config"]});
            ensure(&tx, ctx, &mut doc, &json!({"id":owner}))?;
            tx.commit()?;
        }
        return Ok(response);
    }
    if action == "EnsureEksNetwork" {
        return Err(invalid("EKS network ownership is missing"));
    }
    let request = &input["request"];
    let name = required(request, "name")?;
    if name.is_empty()
        || name.len() > 100
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
    {
        return Err(invalid("Invalid cluster name"));
    }
    let config = validate(&tx, ctx, &request["resourcesVpcConfig"])?;
    let vpc = ec2::load(&tx, ctx, "vpc", required(&config, "vpcId")?)?;
    let mut doc = json!({"name":name,"resourcesVpcConfig":config});
    ensure(&tx, ctx, &mut doc, &json!({"id":owner}))?;
    let response =
        json!({"id":owner,"config":doc["resourcesVpcConfig"],"vpcCidr":vpc["cidrBlock"]});
    tx.execute("INSERT INTO ec2_eks_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,owner,request.to_string(),response.to_string()])?;
    tx.commit()?;
    Ok(response)
}
