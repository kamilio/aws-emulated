use super::*;
use std::net::{IpAddr, SocketAddr};

pub(in crate::apigatewayv2) fn request<'a>(
    ctx: &Context,
    integration: &'a Value,
) -> Result<(&'a str, Value), Error> {
    let uri = required(integration, "integrationUri")?;
    let (arn, query) = uri.split_once('?').unwrap_or((uri, ""));
    let prefix = format!(
        "arn:{}:servicediscovery:{}:{}:service/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !arn
        .strip_prefix(&prefix)
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return Err(invalid(
            "Cloud Map service must belong to this account and region",
        ));
    }
    let mut parameters = serde_json::Map::new();
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if parameters.insert(key.into_owned(), json!(value)).is_some() {
            return Err(invalid("Duplicate discovery query parameter"));
        }
    }
    Ok((arn, Value::Object(parameters)))
}

pub(in crate::apigatewayv2) fn remote(db: &Connection, arn: &str) -> Result<bool, Error> {
    let bound: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM apigateway_remote_cloudmap WHERE arn=?1)",
        [arn],
        |r| r.get(0),
    )?;
    let local: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='discovery_services')", [], |r| r.get(0))?;
    Ok(bound || !local)
}

fn link(db: &Connection, ctx: &Context, integration: &Value) -> Result<String, Error> {
    let (link, vpc) = load(db, ctx, required(integration, "connectionId")?)?;
    if link["vpcLinkStatus"] != "AVAILABLE" {
        return Err(invalid("VPC link is unavailable"));
    }
    Ok(vpc)
}

#[cfg(feature = "servicediscovery")]
fn catalog(
    db: &Connection,
    ctx: &Context,
    integration: &Value,
) -> Result<(String, Value, Value), Error> {
    let vpc = link(db, ctx, integration)?;
    let (arn, _) = request(ctx, integration)?;
    let service = crate::servicediscovery::service(db, ctx, arn).map_err(|e| invalid(e.message))?;
    let namespace =
        crate::servicediscovery::namespace(db, ctx, required(&service, "NamespaceId")?)?;
    Ok((vpc, service, namespace))
}

#[cfg(feature = "discovery")]
pub(in crate::apigatewayv2) fn zone_request(
    db: &Connection,
    ctx: &Context,
    integration: &Value,
) -> Result<Option<Value>, Error> {
    if integration["connectionType"] != "VPC_LINK" || !super::cloud_map(integration) {
        return Ok(None);
    }
    #[cfg(feature = "servicediscovery")]
    {
        let (_, _, namespace) = catalog(db, ctx, integration)?;
        if namespace["Type"] != "DNS_PRIVATE"
            || !crate::servicediscovery::remote::is_remote(db, required(&namespace, "Id")?)?
        {
            return Ok(None);
        }
        Ok(Some(
            json!({"NamespaceArn":required(&namespace,"Arn")?,"HostedZoneId":required(&namespace["Properties"]["DnsProperties"],"HostedZoneId")?}),
        ))
    }
    #[cfg(not(feature = "servicediscovery"))]
    {
        let _ = (db, ctx);
        Err(Error::unsupported(
            "Restore Cloud Map to use its saved local catalog",
        ))
    }
}

pub(super) fn discover(
    db: &Connection,
    ctx: &Context,
    integration: &Value,
    zones: &[Value],
) -> Result<(String, Value), Error> {
    let (arn, parameters) = request(ctx, integration)?;
    if remote(db, arn)? {
        let vpc = link(db, ctx, integration)?;
        let proof = zones
            .iter()
            .find(|v| v["IntegrationUri"] == integration["integrationUri"])
            .ok_or_else(|| {
                conflict("Cloud Map integration requires current discovery; retry the request")
            })?;
        let value = &proof["Discovery"];
        if !value["VPCs"].is_null()
            && !value["VPCs"].as_array().is_some_and(|values| {
                values
                    .iter()
                    .any(|v| v["VPCId"] == vpc && v["VPCRegion"] == ctx.region)
            })
        {
            return Err(invalid("Cloud Map namespace and VPC link must share a VPC"));
        }
        // This write participates in the caller's integration/import transaction.
        // Only ownership is retained; backend addresses are fetched for every request.
        db.execute(
            "INSERT OR IGNORE INTO apigateway_remote_cloudmap(arn) VALUES(?1)",
            [arn],
        )?;
        return Ok((vpc, value.clone()));
    }
    #[cfg(not(feature = "servicediscovery"))]
    {
        let _ = parameters;
        Err(Error::unsupported(
            "Restore Cloud Map to use its saved local catalog",
        ))
    }
    #[cfg(feature = "servicediscovery")]
    {
        let (vpc, service, namespace) = catalog(db, ctx, integration)?;
        if namespace["Type"] == "DNS_PRIVATE" {
            let zone = required(&namespace["Properties"]["DnsProperties"], "HostedZoneId")?;
            let data = if crate::servicediscovery::remote::is_remote(
                db,
                required(&namespace, "Id")?,
            )? {
                zones.iter().find(|value| value["NamespaceArn"] == namespace["Arn"] && value["HostedZoneId"] == zone)
                .cloned().ok_or_else(|| if zones.is_empty() { Error::unsupported("Private namespace requires current associations from discovered Route 53") } else { conflict("Private namespace changed during validation; retry the request") })?
            } else {
                let raw: String = db.query_row(
                    "SELECT internal FROM route53_zones WHERE id=?1",
                    [zone],
                    |r| r.get(0),
                )?;
                serde_json::from_str(&raw)?
            };
            if !data["VPCs"].as_array().is_some_and(|values| {
                values
                    .iter()
                    .any(|v| v["VPCId"] == vpc && v["VPCRegion"] == ctx.region)
            }) {
                return Err(invalid("Cloud Map namespace and VPC link must share a VPC"));
            }
        }
        let mut discovered = crate::servicediscovery::instances::handle(
            db,
            ctx,
            "DiscoverInstances",
            &json!({
                "NamespaceName":namespace["Properties"]["HttpProperties"]["HttpName"],
                "ServiceName":service["Name"],"QueryParameters":parameters,"HealthStatus":"HEALTHY"
            }),
        )
        .map_err(|e| invalid(e.message))?;
        // Remote ECS receipts remain authoritative when Cloud Map and Gateway
        // share a store. Local ECS registrations retain their native path.
        for instance in discovered["Instances"].as_array_mut().expect("instances") {
            let task: Option<String> = db.query_row(
                "SELECT o.task FROM discovery_ecs_instances o JOIN discovery_ecs_tasks t ON t.task=o.task WHERE o.service=?1 AND o.id=?2",
                params![required(&service, "Id")?, required(instance, "InstanceId")?],
                |r| r.get(0),
            ).optional()?;
            if let Some(task) = task {
                instance["EcsTaskArn"] = json!(task);
            }
        }
        Ok((vpc, discovered))
    }
}

pub(super) async fn target(
    store: &Store,
    #[cfg(feature = "ecs")] tasks: &std::sync::Arc<crate::ecs::Tasks>,
    ctx: &Context,
    integration: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<String, Error> {
    #[cfg(feature = "discovery")]
    let zones =
        super::super::discovered::zones(store, ctx, std::slice::from_ref(integration), services)
            .await?;
    #[cfg(not(feature = "discovery"))]
    let zones = vec![];
    let (vpc, discovered) = discover(&*store.lock()?, ctx, integration, &zones)?;
    let (ip, port, _task) = discovered["Instances"]
        .as_array()
        .into_iter()
        .flatten()
        .find_map(|instance| {
            let attrs = &instance["Attributes"];
            let ip = attrs["AWS_INSTANCE_IPV4"]
                .as_str()
                .or_else(|| attrs["AWS_INSTANCE_IPV6"].as_str())?
                .parse::<IpAddr>()
                .ok()?;
            let port = attrs["AWS_INSTANCE_PORT"]
                .as_str()?
                .parse::<u16>()
                .ok()
                .filter(|p| *p > 0)?;
            Some((ip, port, instance["EcsTaskArn"].as_str()))
        })
        .ok_or_else(|| invalid("No healthy Cloud Map instance has an IP address and port"))?;
    #[cfg(feature = "discovery")]
    let remote = if let Some(task) = _task {
        let endpoints =
            services.ok_or_else(|| Error::unsupported("ECS target requires service discovery"))?;
        let response = endpoints
            .json(
                ctx,
                "ecs",
                "AwsEmulatedEcs.ResolveLoadBalancerTarget",
                &json!({"task":task,"vpc":vpc,"ip":ip.to_string(),"port":port}),
            )
            .await?;
        if response["task"] != task {
            return Err(Error::internal("ECS returned another task"));
        }
        let address = required(&response, "address")?
            .parse::<std::net::Ipv4Addr>()
            .map_err(|_| Error::internal("Invalid ECS forwarding address"))?;
        if !address.is_loopback() {
            return Err(Error::internal("ECS forwarding must be local"));
        }
        Some(IpAddr::V4(address))
    } else {
        super::network::forward(store, ctx, integration, ip, port, services).await?
    };
    #[cfg(not(feature = "discovery"))]
    let remote: Option<IpAddr> = {
        if _task.is_some() {
            return Err(Error::unsupported("ECS target requires service discovery"));
        }
        None
    };
    let ip = if let Some(address) = remote {
        address
    } else {
        let address = ip.to_string();
        let instance: Option<String> = store.lock()?.query_row(
        "SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.privateIpAddress')=?4 AND json_extract(document,'$.instanceState.name')!='terminated'", params![ctx.account,ctx.region,vpc,address], |r| r.get(0)
    ).optional()?;
        if let Some(_id) = instance {
            #[cfg(feature = "ec2")]
            {
                crate::ec2_catalog::forward_port(store, ctx, &_id, port)
                    .await?
                    .parse::<IpAddr>()
                    .map_err(|_| Error::internal("Invalid VM forwarding address"))?
            }
            #[cfg(not(feature = "ec2"))]
            {
                return Err(Error::unsupported(
                    "EC2 module is required to reach this instance",
                ));
            }
        } else {
            #[cfg(feature = "ecs")]
            let forward = tasks.forward_port(ctx, &vpc, &address, port)?;
            #[cfg(not(feature = "ecs"))]
            let forward: Option<String> = None;
            if let Some(forward) = forward {
                forward
                    .parse::<IpAddr>()
                    .map_err(|_| Error::internal("Invalid task forwarding address"))?
            } else {
                let managed: bool = store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.privateIpAddress')=?4 AND json_extract(attributes,'$.ecsTask') IS NOT NULL)", params![ctx.account,ctx.region,vpc,address], |r| r.get(0))?;
                if managed {
                    return Err(invalid("ECS target runtime is unavailable"));
                }
                ip
            }
        }
    };
    let scheme = if integration["tlsConfig"]["serverNameToVerify"]
        .as_str()
        .is_some_and(|v| !v.is_empty())
    {
        "https"
    } else {
        "http"
    };
    Ok(format!("{scheme}://{}", SocketAddr::new(ip, port)))
}
