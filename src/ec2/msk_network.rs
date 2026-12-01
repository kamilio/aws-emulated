//! Atomic network ownership for an independently running local MSK service.
use super::*;

fn bad(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}

pub(crate) fn validate_network(
    db: &Connection,
    ctx: &Context,
    subnets: &[Value],
    groups: &[Value],
) -> Result<String, Error> {
    let mut vpc = String::new();
    let mut zones = std::collections::HashSet::new();
    for id in subnets {
        let subnet = load(
            db,
            ctx,
            "subnet",
            id.as_str().ok_or_else(|| bad("Invalid subnet ID"))?,
        )
        .map_err(|error| bad(error.message))?;
        if !vpc.is_empty() && subnet["vpcId"] != vpc {
            return Err(bad("Client subnets must belong to the same VPC"));
        }
        vpc = required(&subnet, "vpcId")?.to_owned();
        if !zones.insert(required(&subnet, "availabilityZone")?.to_owned()) {
            return Err(bad(
                "Client subnets must be in different availability zones",
            ));
        }
    }
    let mut seen = std::collections::HashSet::new();
    for group in groups {
        let id = group
            .as_str()
            .ok_or_else(|| bad("Invalid security group ID"))?;
        if !seen.insert(id) {
            return Err(bad("Duplicate security group ID"));
        }
        let group = load(db, ctx, "security-group", id).map_err(|error| bad(error.message))?;
        if group["vpcId"] != vpc {
            return Err(bad("Security groups must belong to the cluster VPC"));
        }
    }
    Ok(vpc)
}

pub(crate) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let owner = required(input, "owner")?;
    let prefix = format!(
        "arn:{}:kafka:{}:{}:cluster/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let suffix = owner
        .strip_prefix(&prefix)
        .ok_or_else(|| bad("MSK network owner must match the caller account and region"))?;
    if suffix.len() > 128 || suffix.split('/').count() != 2 || suffix.split('/').any(str::is_empty)
    {
        return Err(bad("Invalid MSK network owner"));
    }
    if !matches!(action, "AcquireMskNetwork" | "ReleaseMskNetwork") {
        return Err(Error::unsupported(action));
    }
    let _operation = app.store.ec2_operations.lock().await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let previous: Option<(String, String, bool)> = tx.query_row(
        "SELECT request,response,released FROM ec2_msk_networks WHERE account=?1 AND region=?2 AND owner=?3",
        params![ctx.account, ctx.region, owner], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).optional()?;
    if action == "ReleaseMskNetwork" {
        let interfaces = {
            let mut query = tx.prepare("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(attributes,'$.mskOwner')=?3")?;
            query
                .query_map(params![ctx.account, ctx.region, owner], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        for interface in interfaces {
            let interface: Value = serde_json::from_str(&interface)?;
            remove(
                &tx,
                ctx,
                "network-interface",
                required(&interface, "networkInterfaceId")?,
            )?;
            update_subnet_capacity(&tx, ctx, required(&interface, "subnetId")?)?;
        }
        // Also remember release before acquire. An earlier timed-out request
        // arriving late must not recreate reservations after cancellation.
        tx.execute("INSERT INTO ec2_msk_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,'null','{}',1) ON CONFLICT(account,region,owner) DO UPDATE SET released=1",
            params![ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if let Some((request, response, released)) = previous {
        if released {
            return Err(bad("MSK network ownership has already been released"));
        }
        if serde_json::from_str::<Value>(&request)? != input["configs"] {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "MSK network ownership was requested with different parameters",
            ));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    let mut configs = input["configs"]
        .as_array()
        .filter(|configs| !configs.is_empty() && configs.len() <= 5)
        .ok_or_else(|| bad("Supply 1 to 5 VPC configurations"))?
        .clone();
    let mut vpcs = std::collections::HashSet::new();
    let mut interfaces = Vec::new();
    for config in &mut configs {
        let subnets = config["subnetIds"]
            .as_array()
            .filter(|ids| !ids.is_empty() && ids.len() <= 6)
            .ok_or_else(|| bad("Each VPC configuration requires 1 to 6 subnet IDs"))?
            .clone();
        let mut groups = config["securityGroupIds"]
            .as_array()
            .filter(|ids| ids.len() <= 5)
            .ok_or_else(|| bad("securityGroupIds must contain at most 5 IDs"))?
            .clone();
        let vpc = validate_network(&tx, ctx, &subnets, &groups)?;
        if !vpcs.insert(vpc.clone()) {
            return Err(bad("A VPC may appear only once in vpcConfigs"));
        }
        if groups.is_empty() {
            let id: Option<String> = tx.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.groupName')='default'",
                params![ctx.account,ctx.region,vpc], |row| row.get(0)).optional()?;
            groups.push(json!(
                id.ok_or_else(|| bad("The VPC has no default security group"))?
            ));
        }
        config["securityGroupIds"] = json!(groups);
        for subnet in subnets {
            let mut request = json!({"SubnetId":subnet,"Description":format!("MSK {owner}")});
            for (index, group) in groups.iter().enumerate() {
                request[format!("SecurityGroupId.{}", index + 1)] = group.clone();
            }
            let mut interface = create_interface(&tx, ctx, &request)?;
            interface["status"] = json!("in-use");
            interface["requesterManaged"] = json!(true);
            interface["requesterId"] = json!("amazon-msk");
            let id = required(&interface, "networkInterfaceId")?;
            save(&tx, ctx, "network-interface", id, &interface)?;
            tx.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='network-interface' AND id=?3",
                params![ctx.account,ctx.region,id,json!({"runtime":"msk","mskOwner":owner}).to_string()])?;
            interfaces.push(interface);
        }
    }
    let response = json!({"configs":configs,"interfaces":interfaces});
    tx.execute("INSERT INTO ec2_msk_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,0)",
        params![ctx.account,ctx.region,owner,input["configs"].to_string(),response.to_string()])?;
    tx.commit()?;
    Ok(response)
}
