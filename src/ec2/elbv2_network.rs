//! Durable network references owned by independent load balancers and target groups.
use super::*;
use std::collections::BTreeSet;

fn bad(message: impl Into<String>) -> Error {
    Error::new("ValidationError", message)
}
fn ids(input: &Value, field: &str) -> Result<Vec<String>, Error> {
    let mut seen = BTreeSet::new();
    input[field]
        .as_array()
        .ok_or_else(|| bad(format!("{field} must be a list")))?
        .iter()
        .map(|v| {
            let id = v
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| bad(format!("Invalid {field}")))?;
            if !seen.insert(id) {
                return Err(bad(format!("Duplicate {field}")));
            }
            Ok(id.to_owned())
        })
        .collect()
}
fn active(db: &Connection, ctx: &Context, owner: &str, token: &str) -> Result<Value, Error> {
    let raw: Option<String> = db.query_row("SELECT response FROM ec2_elbv2_networks WHERE account=?1 AND region=?2 AND owner=?3 AND token=?4 AND released=0",params![ctx.account,ctx.region,owner,token],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(|| {
        bad("Load balancer network ownership is unavailable")
    })?)?)
}
fn instance(db: &Connection, ctx: &Context, vpc: &str, id: &str) -> Result<Value, Error> {
    let instance =
        load(db, ctx, "instance", id).map_err(|e| Error::new("InvalidTarget", e.message))?;
    if instance["vpcId"] != vpc
        || matches!(
            text(&instance["instanceState"], "name"),
            "terminated" | "shutting-down"
        )
    {
        return Err(Error::new(
            "InvalidTarget",
            "Instance is unavailable or belongs to another VPC",
        ));
    }
    Ok(instance)
}

pub(crate) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let owner = required(input, "owner")?;
    let token = required(input, "token")?;
    let prefix = format!(
        "arn:{}:elasticloadbalancing:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let suffix = owner
        .strip_prefix(&prefix)
        .ok_or_else(|| bad("Network owner must match the caller account and region"))?;
    let group = suffix.starts_with("targetgroup/");
    if !(group
        || suffix.starts_with("loadbalancer/app/")
        || suffix.starts_with("loadbalancer/net/"))
        || token.len() != 32
        || !token.bytes().all(|v| v.is_ascii_hexdigit())
    {
        return Err(bad("Invalid load balancer network owner or token"));
    }
    if matches!(
        action,
        "ValidateLoadBalancerTargets" | "ResolveLoadBalancerTarget"
    ) {
        if !group {
            return Err(bad("Target lookup requires target-group ownership"));
        }
        let (network, selected) = {
            let db = app.store.lock()?;
            let network = active(&db, ctx, owner, token)?;
            let vpc = required(&network, "VpcId")?;
            if action == "ValidateLoadBalancerTargets" {
                let instances = ids(input, "instanceIds")?
                    .iter()
                    .map(|id| instance(&db, ctx, vpc, id))
                    .collect::<Result<Vec<_>, _>>()?;
                return Ok(json!({"owner":owner,"token":token,"Instances":instances}));
            }
            let id = required(input, "id")?;
            let selected = if input["type"] == "instance" {
                Some(required(&instance(&db, ctx, vpc, id)?, "instanceId")?.to_owned())
            } else if input["type"] == "ip" {
                let address = id
                    .parse::<std::net::IpAddr>()
                    .map_err(|_| bad("Invalid target IP address"))?;
                if address.is_ipv6() && !address.is_loopback() {
                    return Err(bad("IPv6 target address must be local"));
                }
                let found: Option<String> = db.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.privateIpAddress')=?4 AND json_extract(document,'$.instanceState.name')!='terminated'",params![ctx.account,ctx.region,vpc,id],|r|r.get(0)).optional()?;
                if found.is_none() && db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.privateIpAddress')=?4 AND json_extract(attributes,'$.ecsTask') IS NOT NULL)",params![ctx.account,ctx.region,vpc,id],|r|r.get::<_,bool>(0))? {
                    return Err(Error::unsupported("Independent ECS target forwarding"));
                }
                found
            } else {
                return Err(bad("Invalid target type"));
            };
            (network, selected)
        };
        let port = input["port"]
            .as_u64()
            .filter(|v| *v > 0 && *v <= 65535)
            .ok_or_else(|| bad("Invalid target port"))? as u16;
        let address = if let Some(id) = selected {
            aws_mock::ec2_catalog::forward_port(&app.store, ctx, &id, port).await?
        } else {
            required(input, "id")?.to_owned()
        };
        if active(&*app.store.lock()?, ctx, owner, token)? != network {
            return Err(bad("Target group network changed"));
        }
        return Ok(json!({"owner":owner,"token":token,"address":address}));
    }
    let _operation = app.store.ec2_operations.lock().await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseLoadBalancerNetwork" {
        let previous: Option<String> = tx
            .query_row(
                "SELECT owner FROM ec2_elbv2_networks WHERE account=?1 AND region=?2 AND token=?3",
                params![ctx.account, ctx.region, token],
                |r| r.get(0),
            )
            .optional()?;
        if previous.as_deref().is_some_and(|v| v != owner) {
            return Err(bad("Network token belongs to a different resource"));
        }
        tx.execute("INSERT INTO ec2_elbv2_networks(account,region,token,owner,request,response,released) VALUES(?1,?2,?3,?4,'null','{}',1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",params![ctx.account,ctx.region,token,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if action != "AcquireLoadBalancerNetwork" {
        return Err(Error::unsupported(action));
    }
    let previous: Option<(String,String,String,bool)> = tx.query_row("SELECT owner,request,response,released FROM ec2_elbv2_networks WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    if let Some((saved_owner, saved, response, released)) = previous {
        if released {
            return Err(bad("Network ownership has already been released"));
        }
        if saved_owner != owner || serde_json::from_str::<Value>(&saved)? != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "Network ownership was requested with different parameters",
            ));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    let mut response = json!({"owner":owner,"token":token});
    if group {
        if input["type"] != "targetgroup" {
            return Err(bad("Network owner does not match resource type"));
        }
        let vpc = required(input, "vpcId")?;
        load(&tx, ctx, "vpc", vpc)?;
        response["VpcId"] = json!(vpc);
    } else {
        let kind = required(input, "type")?;
        if !matches!(kind, "application" | "network")
            || (kind == "network") != suffix.starts_with("loadbalancer/net/")
        {
            return Err(bad("Network owner does not match load balancer type"));
        }
        let subnets = ids(input, "subnetIds")?;
        if subnets.is_empty() {
            return Err(bad("Subnets are required"));
        }
        let mut zones = BTreeSet::new();
        let mut vpc = None;
        let mut placements = vec![];
        let mut ipv6_enabled = true;
        for id in subnets {
            let subnet = load(&tx, ctx, "subnet", &id).map_err(|e| bad(e.message))?;
            ipv6_enabled &= subnet["ipv6CidrBlockAssociationSet"]
                .as_array()
                .is_some_and(|blocks| {
                    blocks
                        .iter()
                        .any(|block| block["ipv6CidrBlockState"]["state"] == "associated")
                });
            if !zones.insert(required(&subnet, "availabilityZone")?.to_owned()) {
                return Err(bad("Only one subnet per Availability Zone is allowed"));
            }
            let selected = required(&subnet, "vpcId")?;
            if subnet["state"] != "available" || vpc.as_deref().is_some_and(|v| v != selected) {
                return Err(bad("Subnets must be available and belong to one VPC"));
            }
            vpc = Some(selected.to_owned());
            placements.push(json!({"ZoneName":subnet["availabilityZone"],"SubnetId":id,"LoadBalancerAddresses":[]}));
        }
        if kind == "application" && zones.len() < 2 {
            return Err(bad(
                "An application load balancer requires at least two Availability Zones",
            ));
        }
        let vpc = vpc.expect("subnets");
        let groups = if input["securityGroupIds"].is_null() {
            if kind == "network" {
                vec![]
            } else {
                let group: Option<String> = tx.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.groupName')='default'",params![ctx.account,ctx.region,vpc],|r|r.get(0)).optional()?;
                vec![group.ok_or_else(|| bad("Default security group is missing"))?]
            }
        } else {
            ids(input, "securityGroupIds")?
        };
        for id in &groups {
            if load(&tx, ctx, "security-group", id).map_err(|e| bad(e.message))?["vpcId"] != vpc {
                return Err(bad("Security group belongs to a different VPC"));
            }
        }
        response["VpcId"] = json!(vpc);
        response["AvailabilityZones"] = json!(placements);
        response["Ipv6Enabled"] = json!(ipv6_enabled);
        response["SecurityGroups"] = json!(groups);
    }
    tx.execute("INSERT INTO ec2_elbv2_networks(account,region,token,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.account,ctx.region,token,owner,input.to_string(),response.to_string()])?;
    tx.commit()?;
    Ok(response)
}
