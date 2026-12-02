//! Network reservations owned by independently running ECS tasks.
use super::*;
use std::collections::BTreeSet;

fn bad(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn ids(config: &Value, field: &str, minimum: usize, maximum: usize) -> Result<Vec<String>, Error> {
    let values = config[field]
        .as_array()
        .filter(|v| (minimum..=maximum).contains(&v.len()))
        .ok_or_else(|| bad(format!("Invalid {field}")))?;
    let mut seen = BTreeSet::new();
    values
        .iter()
        .map(|v| {
            let value = v
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| bad(format!("Invalid {field}")))?;
            if !seen.insert(value) {
                return Err(bad(format!("Duplicate {field}")));
            }
            Ok(value.to_owned())
        })
        .collect()
}
fn resources(db: &Connection, ctx: &Context, config: &Value) -> Result<Value, Error> {
    if !config.is_object() {
        return Err(bad("Configuration must be an awsvpc configuration"));
    }
    let subnets = ids(config, "subnets", 1, 16)?
        .iter()
        .map(|id| load(db, ctx, "subnet", id).map_err(|e| bad(e.message)))
        .collect::<Result<Vec<_>, _>>()?;
    let vpc = required(&subnets[0], "vpcId")?;
    if subnets
        .iter()
        .any(|s| s["vpcId"] != vpc || s["state"] != "available")
    {
        return Err(bad("Subnets must be available and in the same VPC"));
    }
    if config.get("securityGroups").is_some() {
        for id in ids(config, "securityGroups", 0, 5)? {
            if load(db, ctx, "security-group", &id).map_err(|e| bad(e.message))?["vpcId"] != vpc {
                return Err(bad("Security groups and subnets must share a VPC"));
            }
        }
    }
    if config
        .get("assignPublicIp")
        .is_some_and(|v| v != "ENABLED" && v != "DISABLED")
    {
        return Err(bad("Invalid assignPublicIp"));
    }
    let vpc = load(db, ctx, "vpc", vpc).map_err(|e| bad(e.message))?;
    Ok(json!({"Configuration":config,"Subnets":subnets,"Vpc":vpc}))
}
fn task_arns(ctx: &Context, input: &Value) -> Result<Vec<String>, Error> {
    let values = ids(input, "TaskArns", 1, 10)?;
    let prefix = format!(
        "arn:{}:ecs:{}:{}:task/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    for task in &values {
        let (cluster, id) = task
            .strip_prefix(&prefix)
            .and_then(|v| v.split_once('/'))
            .ok_or_else(|| bad("Task ARN must match the caller account, region and partition"))?;
        if cluster.is_empty()
            || cluster.len() > 255
            || !cluster
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
            || id.len() != 32
            || !id.bytes().all(|c| c.is_ascii_hexdigit())
        {
            return Err(bad("Invalid ECS task ARN"));
        }
    }
    Ok(values)
}

pub(crate) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _operation = app.store.ec2_operations.lock().await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if action == "ValidateEcsNetwork" {
        return resources(&tx, ctx, &input["Configuration"]);
    }
    if !matches!(action, "AcquireEcsNetwork" | "ReleaseEcsNetwork") {
        return Err(Error::unsupported(action));
    }
    let tasks = task_arns(ctx, input)?;
    if action == "ReleaseEcsNetwork" {
        for task in tasks {
            let interfaces = {
                let mut statement=tx.prepare("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(attributes,'$.ecsTask')=?3")?;
                statement
                    .query_map(params![ctx.account, ctx.region, task], |r| {
                        r.get::<_, String>(0)
                    })?
                    .collect::<Result<Vec<_>, _>>()?
            };
            for raw in interfaces {
                let interface: Value = serde_json::from_str(&raw)?;
                remove(
                    &tx,
                    ctx,
                    "network-interface",
                    required(&interface, "networkInterfaceId")?,
                )?;
                update_subnet_capacity(&tx, ctx, required(&interface, "subnetId")?)?;
            }
            // A release which arrives first is permanent too: delayed acquisitions
            // must never recreate interfaces for cancelled tasks.
            tx.execute("INSERT INTO ec2_ecs_networks(account,region,task,request,response,released) VALUES(?1,?2,?3,'null','{}',1) ON CONFLICT(account,region,task) DO UPDATE SET released=1",params![ctx.account,ctx.region,task])?;
        }
        tx.commit()?;
        return Ok(json!({}));
    }
    let mut bindings = Vec::new();
    let mut missing = Vec::new();
    for task in &tasks {
        let saved:Option<(String,String,bool)>=tx.query_row("SELECT request,response,released FROM ec2_ecs_networks WHERE account=?1 AND region=?2 AND task=?3",params![ctx.account,ctx.region,task],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        if let Some((request, response, released)) = saved {
            if released {
                return Err(bad("ECS task network ownership has already been released"));
            }
            if serde_json::from_str::<Value>(&request)? != input["Configuration"] {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ECS task network ownership was requested with different parameters",
                ));
            }
            bindings.push(serde_json::from_str::<Value>(&response)?);
        } else {
            missing.push(task);
        }
    }
    if !missing.is_empty() {
        let checked = resources(&tx, ctx, &input["Configuration"])?;
        for task in missing {
            let mut selected = None;
            for subnet in checked["Subnets"].as_array().expect("validated subnets") {
                let current = load(&tx, ctx, "subnet", required(subnet, "subnetId")?)?;
                if current["availableIpAddressCount"].as_u64().unwrap_or(0) == 0 {
                    continue;
                }
                let count:i64=tx.query_row("SELECT count(*) FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(document,'$.subnetId')=?3 AND json_extract(attributes,'$.ecsTask') IS NOT NULL",params![ctx.account,ctx.region,required(subnet,"subnetId")?],|r|r.get(0))?;
                if selected.as_ref().is_none_or(|(best, _)| count < *best) {
                    selected = Some((count, current));
                }
            }
            let (_, subnet) = selected.ok_or_else(|| bad("Subnets have no free addresses"))?;
            let mut request =
                json!({"SubnetId":subnet["subnetId"],"Description":format!("ECS task {task}")});
            for (i, group) in input["Configuration"]["securityGroups"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                request[format!("SecurityGroupId.{}", i + 1)] = group.clone();
            }
            let mut interface = create_interface(&tx, ctx, &request)?;
            interface["status"] = json!("in-use");
            interface["requesterManaged"] = json!(true);
            interface["requesterId"] = json!("amazon-ecs");
            interface["attachment"] = json!({"attachmentId":format!("eni-attach-{}",&uuid::Uuid::new_v4().simple().to_string()[..17]),"status":"attached","deviceIndex":0,"deleteOnTermination":true,"instanceOwnerId":ctx.account});
            if input["Configuration"]["assignPublicIp"] == "ENABLED" {
                let bytes = uuid::Uuid::new_v4().into_bytes();
                let public = format!(
                    "127.{}.{}.{}",
                    128 + bytes[0] % 64,
                    bytes[1],
                    1 + bytes[2] % 254
                );
                interface["association"] =
                    json!({"publicIp":public,"publicDnsName":public,"ipOwnerId":ctx.account});
            }
            let id = required(&interface, "networkInterfaceId")?;
            save(&tx, ctx, "network-interface", id, &interface)?;
            tx.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='network-interface' AND id=?3",params![ctx.account,ctx.region,id,json!({"ecsTask":task}).to_string()])?;
            let binding =
                json!({"TaskArn":task,"Interface":interface,"Subnet":subnet,"Vpc":checked["Vpc"]});
            tx.execute("INSERT INTO ec2_ecs_networks(account,region,task,request,response,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,task,input["Configuration"].to_string(),binding.to_string()])?;
            bindings.push(binding);
        }
    }
    tx.commit()?;
    Ok(json!({"Bindings":bindings}))
}
