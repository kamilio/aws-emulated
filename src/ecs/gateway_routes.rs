use super::*;
use sha2::{Digest, Sha256};

fn id(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))[..16].to_owned()
}

fn alb(ctx: &Context, gateway: &Value) -> Value {
    let key = id(gateway["gatewayArn"].as_str().unwrap_or_default());
    let prefix = format!(
        "arn:{}:elasticloadbalancing:{}:{}",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    json!({
        "loadBalancerArn":format!("{prefix}:loadbalancer/app/ecs-gateway-{key}/{key}"),
        "listenerArn":format!("{prefix}:listener/app/ecs-gateway-{key}/{key}/{key}"),
        "securityGroup":gateway["configuration"]["hostSharedAlb"]["networkConfiguration"]["inboundSecurityGroup"]
    })
}

fn connections(db: &Connection, ctx: &Context, service: &Value) -> Result<Vec<Value>, Error> {
    let Some(connectors) = service["gatewayConnectors"].as_array() else {
        return Ok(vec![]);
    };
    if connectors.is_empty() {
        return Ok(vec![]);
    }
    let mut stmt = db.prepare("SELECT g.document FROM ecs_gateways g JOIN ecs_gateway_clusters a ON a.gateway=g.arn WHERE g.account=?1 AND g.region=?2 AND a.cluster=?3 AND a.status='ACTIVE' ORDER BY g.arn")?;
    let rows = stmt
        .query_map(
            params![ctx.account, ctx.region, required(service, "clusterArn")?],
            |r| r.get::<_, String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let mut result = vec![];
    for row in rows {
        let gateway: Value = serde_json::from_str(&row)?;
        if !matches!(
            gateway["status"].as_str(),
            Some("ACTIVE" | "UPDATE_COMPLETE")
        ) {
            continue;
        }
        for connector in connectors {
            if connector["filters"]["accessTypes"]
                .as_array()
                .is_some_and(|v| !v.is_empty() && !v.contains(&gateway["accessType"]))
            {
                continue;
            }
            let port = required(connector, "portName")?;
            let key = id(&format!(
                "{}:{}:{port}",
                required(&gateway, "gatewayArn")?,
                required(service, "serviceArn")?
            ));
            let resource = alb(ctx, &gateway);
            let prefix = format!(
                "arn:{}:elasticloadbalancing:{}:{}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let listener = required(&resource, "listenerArn")?;
            let rule = format!(
                "{}/{}",
                listener.replacen(":listener/", ":listener-rule/", 1),
                key
            );
            let group = resource["securityGroup"].as_str().map(|sg| {
                format!(
                    "arn:{}:ec2:{}:{}:security-group/{sg}",
                    ctx.partition(),
                    ctx.region,
                    ctx.account
                )
            });
            let groups: Vec<String> = group.into_iter().collect();
            result.push(json!({
                "gatewayArn":gateway["gatewayArn"],"gatewayRouteArn":arn(ctx,"gateway-route",&key),
                "portName":port,"serviceUrl":format!("https://{key}.{}.ecs.localhost",ctx.region),
                "accessType":gateway["accessType"],"status":"ACTIVE",
                "resources":{"hostSharedAlb":[{"loadBalancerArn":resource["loadBalancerArn"],"listenerArn":listener,"listenerRuleArn":rule,"loadBalancerSecurityGroupArns":groups,"targetGroupArn":format!("{prefix}:targetgroup/ecs-gateway-{key}/{key}")}]}
            }));
        }
    }
    Ok(result)
}

pub(super) fn refresh(db: &Connection, ctx: &Context, service: &mut Value) -> Result<(), Error> {
    service["gatewayConnections"] = json!(connections(db, ctx, service)?);
    Ok(())
}

pub(super) fn finish(db: &Connection, cluster: &str) -> Result<(), Error> {
    db.execute("UPDATE ecs_gateway_clusters SET status='INACTIVE' WHERE cluster=?1 AND status='DISASSOCIATING' AND NOT EXISTS (SELECT 1 FROM ecs_services s, json_each(s.document,'$.gatewayConnections') c WHERE s.cluster=ecs_gateway_clusters.cluster AND json_extract(s.document,'$.status')!='INACTIVE' AND json_extract(c.value,'$.gatewayArn')=ecs_gateway_clusters.gateway)",params![cluster])?;
    Ok(())
}

fn routes(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT document FROM ecs_services WHERE account=?1 AND region=?2 AND json_extract(document,'$.status')!='INACTIVE' AND json_array_length(document,'$.gatewayConnections')>0 ORDER BY arn")?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut routes = vec![];
    for row in rows {
        let service: Value = serde_json::from_str(&row)?;
        if let Some(connections) = service["gatewayConnections"].as_array() {
            for connection in connections {
                let mut route = connection.clone();
                route["clusterArn"] = service["clusterArn"].clone();
                route["serviceArn"] = service["serviceArn"].clone();
                route["serviceName"] = service["serviceName"].clone();
                route["serviceContainerPortName"] = connection["portName"].clone();
                routes.push(route);
            }
        }
    }
    routes.sort_by(|a, b| {
        a["gatewayRouteArn"]
            .as_str()
            .cmp(&b["gatewayRouteArn"].as_str())
    });
    Ok(routes)
}

fn status_filter(input: &Value, allowed: &[&str]) -> Result<Vec<String>, Error> {
    let Some(value) = input.get("status") else {
        return Ok(vec![]);
    };
    let statuses = strings(value, allowed.len())?;
    if statuses.iter().any(|s| !allowed.contains(&s.as_str())) {
        return Err(invalid("Invalid gateway status filter"));
    }
    Ok(statuses)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let gateway = input
        .get("gateway")
        .map(|_| gateways::load(db, ctx, required(input, "gateway")?))
        .transpose()?;
    let cluster = input
        .get("cluster")
        .map(|_| cluster(db, ctx, required(input, "cluster")?))
        .transpose()?;
    let mut filters = input.clone();
    if let Some(gateway) = &gateway {
        filters["gateway"] = gateway["gatewayArn"].clone();
    }
    if let Some(cluster) = &cluster {
        filters["cluster"] = cluster["clusterArn"].clone();
    }
    let routes = match action {
        "ListGatewayRoutes"
        | "DescribeGatewayRoute"
        | "DescribeGatewayResources"
        | "DisassociateGatewayFromCluster" => routes(db, ctx)?,
        _ => Vec::new(),
    };
    match action {
        "AssociateGatewayWithCluster" | "DisassociateGatewayFromCluster" => {
            let gateway = gateway
                .as_ref()
                .ok_or_else(|| invalid("gateway is required"))?;
            let cluster = cluster
                .as_ref()
                .ok_or_else(|| invalid("cluster is required"))?;
            let g = required(gateway, "gatewayArn")?;
            let c = required(cluster, "clusterArn")?;
            if action == "DisassociateGatewayFromCluster" && !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM ecs_gateway_clusters WHERE gateway=?1 AND cluster=?2)",
                params![g,c], |row| row.get::<_,bool>(0))? {
                return Err(Error::new("ResourceNotFoundException", "Gateway association not found"));
            }
            let status = if action == "AssociateGatewayWithCluster" {
                if !matches!(
                    gateway["status"].as_str(),
                    Some("ACTIVE" | "UPDATE_COMPLETE")
                ) || cluster["status"] != "ACTIVE"
                {
                    return Err(invalid("Gateway and cluster must be ACTIVE"));
                }
                let count: i64 = db.query_row("SELECT count(*) FROM ecs_gateway_clusters WHERE cluster=?1 AND gateway!=?2 AND status!='INACTIVE'",params![c,g],|r|r.get(0))?;
                if count >= 5 {
                    return Err(invalid(
                        "A cluster can be associated with at most 5 gateways",
                    ));
                }
                "ACTIVE"
            } else if routes
                .iter()
                .any(|r| r["gatewayArn"] == g && r["clusterArn"] == c)
            {
                "DISASSOCIATING"
            } else {
                "INACTIVE"
            };
            db.execute("INSERT INTO ecs_gateway_clusters(gateway,cluster,status) VALUES(?1,?2,?3) ON CONFLICT(gateway,cluster) DO UPDATE SET status=excluded.status",params![g,c,status])?;
            Ok(json!({"gatewayArn":g,"clusterArn":c,"status":status}))
        }
        "ListGatewayClusterAssociations" => {
            let statuses = status_filter(input, &["ACTIVE", "DISASSOCIATING", "INACTIVE"])?;
            let mut stmt = db.prepare("SELECT a.gateway,a.cluster,a.status FROM ecs_gateway_clusters a JOIN ecs_gateways g ON g.arn=a.gateway WHERE g.account=?1 AND g.region=?2 ORDER BY a.gateway,a.cluster")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let values = rows
                .into_iter()
                .filter(|(g, c, s)| {
                    gateway.as_ref().is_none_or(|v| v["gatewayArn"] == *g)
                        && cluster.as_ref().is_none_or(|v| v["clusterArn"] == *c)
                        && (statuses.is_empty() || statuses.contains(s))
                })
                .map(|(g, c, s)| json!({"gatewayArn":g,"clusterArn":c,"status":s}))
                .collect();
            page(ctx, action, &filters, "gatewayClusterAssociations", values)
        }
        "ListGatewayRoutes" => {
            let statuses = status_filter(
                input,
                &[
                    "ACTIVE",
                    "CREATE_IN_PROGRESS",
                    "CREATE_FAILED",
                    "UPDATE_IN_PROGRESS",
                    "UPDATE_FAILED",
                    "DELETE_IN_PROGRESS",
                    "DELETE_FAILED",
                ],
            )?;
            let service = input
                .get("service")
                .map(|_| required(input, "service"))
                .transpose()?;
            let port = input
                .get("serviceContainerPortName")
                .map(|_| required(input, "serviceContainerPortName"))
                .transpose()?;
            let values = routes.into_iter().filter(|r| {
                gateway.as_ref().is_none_or(|v| v["gatewayArn"] == r["gatewayArn"])
                    && cluster.as_ref().is_none_or(|v| v["clusterArn"] == r["clusterArn"])
                    && service.is_none_or(|s| r["serviceArn"] == s || r["serviceName"] == s)
                    && port.is_none_or(|p| r["serviceContainerPortName"] == p)
                    && (statuses.is_empty() || statuses.iter().any(|s| r["status"] == *s))
            }).map(|r| json!({
                "gatewayRouteArn":r["gatewayRouteArn"], "gatewayArn":r["gatewayArn"],
                "clusterArn":r["clusterArn"], "serviceArn":r["serviceArn"],
                "serviceContainerPortName":r["serviceContainerPortName"], "status":r["status"]
            })).collect();
            page(ctx, action, &filters, "gatewayRoutes", values)
        }
        "DescribeGatewayRoute" => {
            let selected = required(input, "gatewayRouteArn")?;
            let route = routes
                .iter()
                .find(|r| r["gatewayRouteArn"] == selected)
                .ok_or_else(|| {
                    Error::new("ResourceNotFoundException", "Gateway route not found")
                })?;
            let resources = route["resources"]["hostSharedAlb"].as_array().into_iter().flatten().map(|r| {
                let groups: Vec<Value> = r["loadBalancerSecurityGroupArns"].as_array().into_iter().flatten().map(|g|json!({"arn":g,"ruleArns":[]})).collect();
                json!({"loadBalancerArn":r["loadBalancerArn"],"listenerArn":r["listenerArn"],"listenerRuleArn":r["listenerRuleArn"],"testListenerRuleArns":[],"loadBalancerSecurityGroups":groups})
            }).collect::<Vec<_>>();
            Ok(
                json!({"gatewayRoute":{"gatewayRouteArn":route["gatewayRouteArn"],"serviceArn":route["serviceArn"],"serviceContainerPortName":route["serviceContainerPortName"],"status":route["status"],"serviceUrl":route["serviceUrl"],"resources":{"hostSharedAlb":resources}}}),
            )
        }
        "DescribeGatewayResources" => {
            let gateway = gateway
                .as_ref()
                .ok_or_else(|| invalid("gateway is required"))?;
            let mut resource = alb(ctx, gateway);
            resource["gatewayRouteArns"] = json!(
                routes
                    .iter()
                    .filter(|r| r["gatewayArn"] == gateway["gatewayArn"])
                    .map(|r| r["gatewayRouteArn"].clone())
                    .collect::<Vec<_>>()
            );
            let mut result = page(ctx, action, &filters, "resources", vec![resource])?;
            let resources = result
                .as_object_mut()
                .expect("object")
                .remove("resources")
                .expect("resources");
            result["gatewayResources"] =
                json!({"gatewayArn":gateway["gatewayArn"],"resources":{"hostSharedAlb":resources}});
            Ok(result)
        }
        _ => Err(Error::unsupported(action)),
    }
}
