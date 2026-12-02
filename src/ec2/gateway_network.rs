//! Network references and guest forwarding owned by an independent API Gateway.
use super::*;
use std::net::IpAddr;

fn bad(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}

fn ids(input: &Value, field: &str, required: bool) -> Result<Vec<String>, Error> {
    let values = input[field]
        .as_array()
        .ok_or_else(|| bad(format!("{field} must be a list")))?;
    if required && values.is_empty() {
        return Err(bad(format!("{field} must not be empty")));
    }
    let mut seen = std::collections::HashSet::new();
    values
        .iter()
        .map(|value| {
            let id = value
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

fn active(db: &Connection, ctx: &Context, owner: &str) -> Result<Value, Error> {
    let saved: Option<String> = db.query_row("SELECT response FROM ec2_gateway_networks WHERE account=?1 AND region=?2 AND owner=?3 AND released=0",params![ctx.account,ctx.region,owner],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&saved.ok_or_else(|| {
        bad("VPC link network ownership is unavailable")
    })?)?)
}

pub(crate) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let owner = required(input, "owner")?;
    let prefix = format!(
        "arn:{}:apigateway:{}:{}:/vpclinks/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !owner
        .strip_prefix(&prefix)
        .is_some_and(|id| id.len() == 10 && id.bytes().all(|v| v.is_ascii_hexdigit()))
    {
        return Err(bad(
            "VPC link network owner must match the caller account and region",
        ));
    }
    if action == "ResolveGatewayTarget" {
        let address: IpAddr = required(input, "address")?
            .parse()
            .map_err(|_| bad("Invalid target IP address"))?;
        let port = input["port"]
            .as_u64()
            .filter(|v| *v > 0 && *v <= 65535)
            .ok_or_else(|| bad("Invalid target port"))? as u16;
        let instance: Option<String> = {
            let db = app.store.lock()?;
            let network = active(&db, ctx, owner)?;
            let vpc = required(&network, "vpcId")?;
            let instance = db.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.privateIpAddress')=?4 AND json_extract(document,'$.instanceState.name')!='terminated'",params![ctx.account,ctx.region,vpc,address.to_string()],|r|r.get(0)).optional()?;
            if instance.is_none() && db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.privateIpAddress')=?4 AND json_extract(attributes,'$.ecsTask') IS NOT NULL)",params![ctx.account,ctx.region,vpc,address.to_string()],|r|r.get::<_,bool>(0))? {
                return Err(Error::unsupported("Independent ECS target forwarding"));
            }
            instance
        };
        let address = if let Some(id) = instance {
            aws_mock::ec2_catalog::forward_port(&app.store, ctx, &id, port).await?
        } else {
            address.to_string()
        };
        active(&*app.store.lock()?, ctx, owner)?;
        return Ok(json!({"owner":owner,"address":address}));
    }
    let _operation = app.store.ec2_operations.lock().await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseGatewayNetwork" {
        // Release-before-acquire also persists, so late requests cannot resurrect ownership.
        tx.execute("INSERT INTO ec2_gateway_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,'null','{}',1) ON CONFLICT(account,region,owner) DO UPDATE SET released=1",params![ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if action != "AcquireGatewayNetwork" {
        return Err(Error::unsupported(action));
    }
    let subnets = ids(input, "subnetIds", true)?;
    let mut groups = ids(input, "securityGroupIds", false)?;
    let request = json!({"subnetIds":subnets,"securityGroupIds":groups});
    let previous: Option<(String,String,bool)> = tx.query_row("SELECT request,response,released FROM ec2_gateway_networks WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((saved, response, released)) = previous {
        if released {
            return Err(bad("VPC link network ownership has already been released"));
        }
        if serde_json::from_str::<Value>(&saved)? != request {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "VPC link network ownership was requested with different parameters",
            ));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    let mut vpc = None;
    for id in &subnets {
        let subnet = load(&tx, ctx, "subnet", id).map_err(|e| bad(e.message))?;
        let selected = required(&subnet, "vpcId")?;
        if subnet["state"] != "available" || vpc.as_deref().is_some_and(|v| v != selected) {
            return Err(bad("VPC link subnets must be available and in one VPC"));
        }
        vpc = Some(selected.to_owned());
    }
    let vpc = vpc.expect("nonempty subnets");
    if groups.is_empty() {
        let group: Option<String> = tx.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.groupName')='default'",params![ctx.account,ctx.region,vpc],|r|r.get(0)).optional()?;
        groups.push(group.ok_or_else(|| bad("VPC has no default security group"))?);
    }
    for group in &groups {
        if load(&tx, ctx, "security-group", group).map_err(|e| bad(e.message))?["vpcId"] != vpc {
            return Err(bad("VPC link security groups must belong to its VPC"));
        }
    }
    let response = json!({"owner":owner,"vpcId":vpc,"subnetIds":subnets,"securityGroupIds":groups});
    tx.execute("INSERT INTO ec2_gateway_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,owner,request.to_string(),response.to_string()])?;
    tx.commit()?;
    Ok(response)
}
