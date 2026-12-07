use super::*;
use runtime::Tasks;
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub(super) use discovered::{acquire, check, recover, release_discovered};

pub(super) fn bind(db: &Connection, definition: &Value) -> Result<(), Error> {
    if definition["networkMode"] == "awsvpc" {
        let local: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
            [],
            |r| r.get(0),
        )?;
        db.execute(
            "UPDATE ecs_task_definitions SET network_source=?1 WHERE arn=?2",
            params![
                if local { "local" } else { "ec2" },
                required(definition, "taskDefinitionArn")?
            ],
        )?;
    }
    Ok(())
}
pub(super) fn source(db: &Connection, definition: &Value) -> Result<String, Error> {
    Ok(db.query_row(
        "SELECT network_source FROM ecs_task_definitions WHERE arn=?1",
        [required(definition, "taskDefinitionArn")?],
        |r| r.get(0),
    )?)
}
pub(super) fn checked<'a>(
    db: &Connection,
    definition: &Value,
    network: Option<&'a Value>,
) -> Result<Option<&'a Value>, Error> {
    if definition["networkMode"] != "awsvpc" || source(db, definition)? == "local" {
        return Ok(None);
    }
    network.filter(|v|v["Definition"]==definition["taskDefinitionArn"]).map(Some)
        .ok_or_else(||Error::new("ServiceDisabled","This task definition requires current EC2 network validation through service discovery"))
}

const PAUSE: &str =
    "registry.k8s.io/pause@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a";

pub(super) fn validate(input: &Value) -> Result<(), Error> {
    let config = &input["networkConfiguration"]["awsvpcConfiguration"];
    if !config.is_object() {
        return Err(invalid("awsvpcConfiguration is required"));
    }
    let subnets = strings(&config["subnets"], 16)?;
    if subnets.is_empty() || subnets.iter().collect::<BTreeSet<_>>().len() != subnets.len() {
        return Err(invalid("Specify 1 to 16 distinct subnets"));
    }
    if let Some(groups) = config.get("securityGroups") {
        let groups = strings(groups, 5)?;
        if groups.iter().collect::<BTreeSet<_>>().len() != groups.len() {
            return Err(invalid("Duplicate security groups"));
        }
    }
    if config
        .get("assignPublicIp")
        .is_some_and(|v| !matches!(v.as_str(), Some("ENABLED" | "DISABLED")))
    {
        return Err(invalid("Invalid assignPublicIp"));
    }
    Ok(())
}

pub(super) fn resources(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    checked: Option<&Value>,
) -> Result<Vec<Value>, Error> {
    validate(input)?;
    if let Some(checked) = checked {
        if checked["Configuration"] != input["networkConfiguration"]["awsvpcConfiguration"] {
            return Err(Error::new(
                "ConflictException",
                "The service network changed during validation; retry the request",
            ));
        }
        return checked["Subnets"]
            .as_array()
            .cloned()
            .ok_or_else(|| Error::internal("EC2 did not return network subnets"));
    }
    #[cfg(not(feature = "ec2"))]
    {
        let _ = (db, ctx);
        Err(Error::unsupported(
            "awsvpc allocation requires the EC2 module",
        ))
    }
    #[cfg(feature = "ec2")]
    {
        let config = &input["networkConfiguration"]["awsvpcConfiguration"];
        let subnets = strings(&config["subnets"], 16)?
            .iter()
            .map(|id| crate::ec2_catalog::load(db, ctx, "subnet", id))
            .collect::<Result<Vec<_>, _>>()?;
        let vpc = &subnets[0]["vpcId"];
        if subnets
            .iter()
            .any(|s| s["vpcId"] != *vpc || s["state"] != "available")
        {
            return Err(invalid("Subnets must be available and in the same VPC"));
        }
        for id in config["securityGroups"].as_array().into_iter().flatten() {
            let group = crate::ec2_catalog::load(
                db,
                ctx,
                "security-group",
                id.as_str()
                    .ok_or_else(|| invalid("Invalid security group"))?,
            )?;
            if group["vpcId"] != *vpc {
                return Err(invalid("Security groups and subnets must share a VPC"));
            }
        }
        Ok(subnets)
    }
}

pub(super) fn allocate(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    task: &mut Value,
    owner: &str,
    definition: &Value,
    prepared: Option<&credentials::PreparedRun>,
) -> Result<Value, Error> {
    if source(db, definition)? == "ec2" {
        let binding = prepared
            .and_then(|p| p.networks.as_ref())
            .and_then(|v| v["Bindings"].as_array())
            .and_then(|v| v.iter().find(|v| v["TaskArn"] == task["taskArn"]))
            .ok_or_else(|| {
                Error::new(
                    "ServiceDisabled",
                    "This task definition requires prepared EC2 network ownership",
                )
            })?;
        let mut result = attach(
            db,
            ctx,
            task,
            owner,
            &binding["Subnet"],
            &binding["Interface"],
            &binding["Vpc"],
        )?;
        result["source"] = json!("ec2");
        return Ok(result);
    }
    let subnets = resources(db, ctx, input, None)?;
    #[cfg(not(feature = "ec2"))]
    {
        let _ = (subnets, task, owner);
        Err(Error::unsupported(
            "awsvpc allocation requires the EC2 module",
        ))
    }
    #[cfg(feature = "ec2")]
    {
        let mut selected = None;
        for subnet in subnets {
            if subnet["availableIpAddressCount"].as_u64().unwrap_or(0) == 0 {
                continue;
            }
            let count: i64 = db.query_row("SELECT count(*) FROM ecs_tasks WHERE account=?1 AND region=?2 AND json_extract(internal,'$.network.subnet')=?3 AND json_extract(internal,'$.cleaned')=0", params![ctx.account, ctx.region, required(&subnet, "subnetId")?], |r| r.get(0))?;
            if selected.as_ref().is_none_or(|(best, _)| count < *best) {
                selected = Some((count, subnet));
            }
        }
        let (_, subnet) = selected.ok_or_else(|| invalid("Subnets have no free addresses"))?;
        let mut request = json!({"SubnetId":subnet["subnetId"],"Description":format!("ECS task {}",required(task,"taskArn")?)});
        let config = &input["networkConfiguration"]["awsvpcConfiguration"];
        for (index, group) in config["securityGroups"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            request[format!("SecurityGroupId.{}", index + 1)] = group.clone();
        }
        let mut interface = crate::ec2_catalog::create_interface(db, ctx, &request)?;
        interface["status"] = json!("in-use");
        interface["requesterManaged"] = json!(true);
        interface["requesterId"] = json!("amazon-ecs");
        interface["attachment"] = json!({"attachmentId":format!("eni-attach-{}",&uuid::Uuid::new_v4().simple().to_string()[..17]),"status":"attached","deviceIndex":0,"deleteOnTermination":true,"instanceOwnerId":ctx.account});
        let bytes = uuid::Uuid::new_v4().into_bytes();
        let public = if config["assignPublicIp"] == "ENABLED" {
            json!(format!(
                "127.{}.{}.{}",
                128 + bytes[0] % 64,
                bytes[1],
                1 + bytes[2] % 254
            ))
        } else {
            Value::Null
        };
        if public.is_string() {
            interface["association"] =
                json!({"publicIp":public,"publicDnsName":public,"ipOwnerId":ctx.account});
        }
        let id = required(&interface, "networkInterfaceId")?;
        crate::ec2_catalog::save(db, ctx, "network-interface", id, &interface)?;
        db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='network-interface' AND id=?4",params![json!({"ecsTask":task["taskArn"]}).to_string(),ctx.account,ctx.region,id])?;
        let vpc = crate::ec2_catalog::load(db, ctx, "vpc", required(&subnet, "vpcId")?)?;
        attach(db, ctx, task, owner, &subnet, &interface, &vpc)
    }
}

fn attach(
    db: &Connection,
    ctx: &Context,
    task: &mut Value,
    owner: &str,
    subnet: &Value,
    interface: &Value,
    vpc: &Value,
) -> Result<Value, Error> {
    let mut details = vec![];
    for (name, value) in [
        ("networkInterfaceId", &interface["networkInterfaceId"]),
        ("subnetId", &subnet["subnetId"]),
        ("privateIPv4Address", &interface["privateIpAddress"]),
        ("macAddress", &interface["macAddress"]),
    ] {
        details.push(json!({"name":name,"value":value}));
    }
    task["attachments"] = json!([{"id":uuid::Uuid::new_v4().to_string(),"type":"ElasticNetworkInterface","status":"PRECREATED","details":details}]);
    task["availabilityZone"] = subnet["availabilityZone"].clone();
    let attachment = task["attachments"][0]["id"].clone();
    for container in task["containers"].as_array_mut().expect("containers") {
        container["networkInterfaces"] =
            json!([{"attachmentId":attachment,"privateIpv4Address":interface["privateIpAddress"]}]);
    }
    let task_id = required(task, "taskArn")?
        .rsplit('/')
        .next()
        .expect("task ID");
    // Keep existing subnet bridges until their last task has been cleaned up.
    // Mixing a VPC bridge with those networks would overlap Docker's IP pools.
    let legacy: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE account=?1 AND region=?2 AND json_extract(internal,'$.network.vpc')=?3 AND json_extract(internal,'$.cleaned')=0 AND coalesce(json_extract(internal,'$.network.vpcBridge'),0)=0)",params![ctx.account,ctx.region,required(&subnet,"vpcId")?],|r|r.get(0))?;
    let bridge = if legacy { subnet.clone() } else { vpc.clone() };
    let bridge_id = required(&subnet, if legacy { "subnetId" } else { "vpcId" })?;
    Ok(
        json!({"account":ctx.account,"region":ctx.region,"vpc":subnet["vpcId"],"vpcBridge":!legacy,"interface":interface["networkInterfaceId"],"subnet":subnet["subnetId"],"cidr":bridge["cidrBlock"],"privateIp":interface["privateIpAddress"],"mac":interface["macAddress"],"publicIp":interface["association"].get("publicIp").cloned().unwrap_or(Value::Null),"name":format!("aws-emulated-ecs-{}-{bridge_id}",&owner[..12]),"anchor":format!("aws-emulated-ecs-{}-{task_id}-net",&owner[..12])}),
    )
}

async fn native_network(tasks: &Tasks, network: &Value) -> Result<Option<Value>, Error> {
    let name = required(network, "name")?;
    let saved = if tasks.docker.native() {
        let (status, bytes) = tokio::time::timeout(
            std::time::Duration::from_secs(120),
            crate::docker::request_engine(
                &tasks.docker,
                axum::http::Method::GET,
                &format!("/networks/{name}"),
                Vec::new(),
            ),
        )
        .await
        .map_err(|_| Error::new("DockerOperationTimedOut", "Network inspection timed out"))??;
        if status == axum::http::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(Error::internal(format!("Network inspection returned {status}")));
        }
        let saved: Value = serde_json::from_slice(&bytes)?;
        saved
    } else {
        let found = tasks
            .command(&[
                "network".into(),
                "ls".into(),
                "-q".into(),
                "--filter".into(),
                format!("name=^{name}$"),
            ])
            .await?;
        if found.is_empty() {
            return Ok(None);
        }
        let bytes = tasks
            .command(&["network".into(), "inspect".into(), name.into()])
            .await?;
        let values: Vec<Value> = serde_json::from_slice(&bytes)?;
        let saved = values
            .into_iter()
            .next()
            .ok_or_else(|| Error::internal("Missing Docker network inspection"))?;
        saved
    };
    let scope = if network["vpcBridge"] == true {
        "vpc"
    } else {
        "subnet"
    };
    if saved["Labels"]["aws-emulated.ecs.owner"] != tasks.owner
        || saved["Labels"][format!("aws-emulated.ecs.{scope}")] != network[scope]
        || !saved["IPAM"]["Config"]
            .as_array()
            .is_some_and(|v| v.iter().any(|v| v["Subnet"] == network["cidr"]))
    {
        return Err(Error::new(
            "ContainerOwnershipConflict",
            "Docker network does not match the task network owner",
        ));
    }
    Ok(Some(saved))
}

pub(super) async fn prepare(tasks: &Tasks, task: &Value, internal: &Value) -> Result<(), Error> {
    let network = &internal["network"];
    let arn = required(task, "taskArn")?;
    let anchor = required(network, "anchor")?;
    let pending = task["lastStatus"] == "PENDING";
    if native_network(tasks, network).await?.is_none() {
        if !pending {
            return Err(Error::new(
                "TaskNetworkLost",
                "Task bridge network was removed",
            ));
        }
        let scope = if network["vpcBridge"] == true {
            "vpc"
        } else {
            "subnet"
        };
        let args = vec![
            "network".into(),
            "create".into(),
            "--label".into(),
            format!("aws-emulated.ecs.owner={}", tasks.owner),
            "--label".into(),
            format!("aws-emulated.ecs.{scope}={}", required(network, scope)?),
            "--subnet".into(),
            required(network, "cidr")?.into(),
            required(network, "name")?.into(),
        ];
        if let Err(error) = tasks.command(&args).await
            && native_network(tasks, network).await?.is_none()
        {
            if error.code == "DockerOperationTimedOut" {
                return Err(error);
            }
            return Err(Error::new("TaskNetworkSetupFailed", error.message));
        }
    }
    if let Err(error) = credentials::prepare(tasks, task, internal).await {
        if pending
            && !matches!(
                error.code.as_str(),
                "DockerOperationTimedOut" | "TaskCredentialStateUnavailable"
            )
        {
            return Err(Error::new("TaskNetworkSetupFailed", error.message));
        }
        return Err(error);
    }
    dns::prepare(tasks, internal).await?;
    let mut state = tasks.inspect(anchor, arn).await?;
    if state.is_none() {
        if !pending {
            return Err(Error::new(
                "TaskNetworkLost",
                "Task network namespace container was removed",
            ));
        }
        let mut args = vec![
            "create".into(),
            "--name".into(),
            anchor.into(),
            "--label".into(),
            format!("aws-emulated.ecs.owner={}", tasks.owner),
            "--label".into(),
            format!("aws-emulated.ecs.task={arn}"),
            "--network".into(),
            required(network, "name")?.into(),
            "--ip".into(),
            required(network, "privateIp")?.into(),
            "--mac-address".into(),
            required(network, "mac")?.into(),
            "--memory".into(),
            "32m".into(),
        ];
        if network["dns"] == true {
            args.extend(["--dns".into(), dns::address(network)?]);
        }
        if let Some(address) = internal["credentials"]["linkLocal"].as_str()
            && tasks.native.is_none()
        {
            args.extend(["--link-local-ip".into(), address.into()]);
        }
        if let Some(public) = network["publicIp"].as_str() {
            let mut published = BTreeSet::new();
            let mut ports = vec![];
            for container in internal["definition"]["containerDefinitions"]
                .as_array()
                .expect("containers")
            {
                for port in container["portMappings"].as_array().expect("ports") {
                    let port_number = port["containerPort"]
                        .as_u64()
                        .ok_or_else(|| invalid("Invalid container port"))?;
                    let protocol = required(port, "protocol")?;
                    if published.insert((port_number, protocol)) {
                        args.extend([
                            "--publish".into(),
                            if tasks.native.is_some() {
                                format!("0.0.0.0::{port_number}/{protocol}")
                            } else {
                                format!("{public}:{port_number}:{port_number}/{protocol}")
                            },
                        ]);
                        ports.push(json!({"containerPort":port_number,"hostPort":port_number,"protocol":protocol}));
                    }
                }
            }
            if tasks.native.is_some() {
                args.extend([
                    "--label".into(),
                    format!("aws-emulated.ecs.public-ip={public}"),
                    "--label".into(),
                    format!("aws-emulated.ecs.ports={}", json!(ports)),
                ]);
            }
        }
        args.push(PAUSE.into());
        if let Err(error) = tasks.command(&args).await
            && tasks.inspect(anchor, arn).await?.is_none()
        {
            if error.code == "DockerOperationTimedOut" {
                return Err(error);
            }
            return Err(Error::new("TaskNetworkSetupFailed", error.message));
        }
        state = tasks.inspect(anchor, arn).await?;
    }
    let mut state = state
        .ok_or_else(|| Error::new("TaskNetworkSetupFailed", "Missing task network namespace"))?;
    if state["State"]["Status"] == "created" && pending {
        let stopping: bool = tasks.store.lock()?.query_row(
            "SELECT json_extract(document,'$.desiredStatus')='STOPPED' FROM ecs_tasks WHERE arn=?1",
            [arn],
            |r| r.get(0),
        )?;
        if stopping {
            return Ok(());
        }
        tasks
            .command(&["start".into(), anchor.into()])
            .await
            .map_err(|e| Error::new("TaskNetworkSetupFailed", e.message))?;
        state = tasks.inspect(anchor, arn).await?.ok_or_else(|| {
            Error::new("TaskNetworkSetupFailed", "Missing task network namespace")
        })?;
    } else if state["State"]["Running"] != true {
        return Err(Error::new(
            "TaskNetworkLost",
            "Task network namespace container stopped",
        ));
    }
    if let Some(native) = &tasks.native {
        native.resource_routes(&tasks.store, arn, internal, required(&state["NetworkSettings"], "SandboxKey")?).await?;
    }
    Ok(())
}

pub(super) async fn cleanup(tasks: &Tasks, task: &Value, network: &Value) -> Result<(), Error> {
    let arn = required(task, "taskArn")?;
    let anchor = required(network, "anchor")?;
    let anchor_exists = match tasks.inspect(anchor, arn).await {
        Ok(value) => value.is_some(),
        Err(error) if error.code == "ContainerOwnershipConflict" => false,
        Err(error) => return Err(error),
    };
    if anchor_exists {
        tasks
            .command(&["rm".into(), "-fv".into(), anchor.into()])
            .await?;
    }
    let others: bool = tasks.store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE arn!=?1 AND json_extract(internal,'$.network.name')=?2 AND json_extract(internal,'$.cleaned')=0)",params![arn,required(network,"name")?],|r|r.get(0))?;
    let network_exists = if others {
        false
    } else {
        match native_network(tasks, network).await {
            Ok(value) => value.is_some(),
            Err(error) if error.code == "ContainerOwnershipConflict" => false,
            Err(error) => return Err(error),
        }
    };
    if !others {
        dns::cleanup(tasks, network).await?;
    }
    if network_exists {
        credentials::cleanup(tasks, network).await?;
        tasks
            .command(&[
                "network".into(),
                "rm".into(),
                required(network, "name")?.into(),
            ])
            .await?;
    }
    Ok(())
}

pub(super) fn release(db: &Connection, task: &Value, network: &Value) -> Result<(), Error> {
    if network["source"] == "ec2" {
        let released: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ecs_network_requests WHERE task=?1 AND released=1)",
            [required(task, "taskArn")?],
            |r| r.get(0),
        )?;
        if !released {
            return Err(Error::new(
                "ServiceDisabled",
                "Task network release requires EC2 service discovery",
            ));
        }
        db.execute(
            "DELETE FROM ecs_network_requests WHERE task=?1",
            [required(task, "taskArn")?],
        )?;
        return Ok(());
    }
    let removed = db.execute("DELETE FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND id=?3 AND json_extract(attributes,'$.ecsTask')=?4",params![required(network,"account")?,required(network,"region")?,required(network,"interface")?,required(task,"taskArn")?])?;
    if removed > 0 {
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.availableIpAddressCount',json_extract(document,'$.availableIpAddressCount')+1) WHERE account=?1 AND region=?2 AND kind='subnet' AND id=?3",params![required(network,"account")?,required(network,"region")?,required(network,"subnet")?])?;
    }
    Ok(())
}
