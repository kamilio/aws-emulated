//! Local interface endpoints backed by native network load balancer listeners.
use super::*;
use std::collections::BTreeSet;
pub(crate) mod runtime;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateVpcEndpointServiceConfiguration"
            | "DescribeVpcEndpointServiceConfigurations"
            | "ModifyVpcEndpointServiceConfiguration"
            | "DeleteVpcEndpointServiceConfigurations"
            | "DescribeVpcEndpointServicePermissions"
            | "ModifyVpcEndpointServicePermissions"
            | "AcceptVpcEndpointConnections"
            | "RejectVpcEndpointConnections"
            | "DescribeVpcEndpointConnections"
    )
}
/// Supply the local implementation of a PrivateLink service owned outside the stack.
pub(crate) fn register_mock(app: &App, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "ServiceName")?;
    let prefix = format!("com.amazonaws.vpce.{}.vpce-svc-", ctx.region);
    let suffix = name
        .strip_prefix(&prefix)
        .filter(|v| v.len() == 17 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| invalid("Expected a PrivateLink service name in the caller region"))?;
    let target = required(input, "Target")?
        .parse::<std::net::SocketAddr>()
        .map_err(|_| invalid("Target must be a loopback IP address and port"))?;
    if !target.ip().is_loopback() || target.port() == 0 {
        return Err(invalid(
            "Target must be a loopback IP address and nonzero port",
        ));
    }
    let port = input["Port"]
        .as_u64()
        .and_then(|v| u16::try_from(v).ok())
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("Port must be between 1 and 65535"))?;
    let id = format!("vpce-svc-{suffix}");
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let exists: Option<(String,String)> = tx.query_row("SELECT account,attributes FROM ec2_resources WHERE region=?1 AND kind='vpc-endpoint-service' AND id=?2", params![ctx.region,id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let mut attrs = if let Some((owner, raw)) = exists {
        if owner != ctx.account {
            return Err(Error::new(
                "ResourceInUse",
                "Service name belongs to another account",
            ));
        }
        let attrs: Value = serde_json::from_str(&raw)?;
        if attrs.get("mockTarget").is_none() {
            return Err(Error::new(
                "ResourceInUse",
                "Cannot replace a load balancer service with a mock",
            ));
        }
        attrs
    } else {
        let doc = json!({"serviceId":id,"serviceName":name,"serviceState":"Available","serviceType":[{"serviceType":"Interface"}],"availabilityZoneSet":[format!("{}a",ctx.region),format!("{}b",ctx.region),format!("{}c",ctx.region)],"acceptanceRequired":true,"networkLoadBalancerArnSet":[],"baseEndpointDnsNameSet":[],"supportedIpAddressTypeSet":["ipv4"],"managesVpcEndpoints":false,"tagSet":[]});
        save(&tx, ctx, "vpc-endpoint-service", &id, &doc)?;
        json!({"principals":[]})
    };
    attrs["mockTarget"] = json!(target.to_string());
    attrs["mockPort"] = json!(port);
    save_private(&tx, ctx, &id, &attrs)?;
    tx.commit()?;
    Ok(json!({"ServiceId":id,"ServiceName":name}))
}

fn private(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: String = db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc-endpoint-service' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0))?;
    Ok(serde_json::from_str(&raw)?)
}
fn save_private(db: &Connection, ctx: &Context, id: &str, value: &Value) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='vpc-endpoint-service' AND id=?4",params![value.to_string(),ctx.account,ctx.region,id])?;
    Ok(())
}
// Preserve AWS permission identities across duplicate adds and owner restarts.
// Populate IDs lazily for services saved before permission IDs were returned.
fn permissions(attrs: &mut Value) -> (Vec<Value>, bool) {
    let mut ids = serde_json::Map::new();
    let mut rows = Vec::new();
    for principal in attrs["principals"].as_array().into_iter().flatten() {
        let principal = principal.as_str().expect("validated principal");
        let id = attrs["permissionIds"][principal]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| new_id("vpce-svc-perm"));
        ids.insert(principal.into(), json!(id));
        rows.push(json!({"principal":principal,"principalType":if principal=="*"{"All"}else{"Account"},"servicePermissionId":id}));
    }
    let changed = attrs["permissionIds"]
        .as_object()
        .is_none_or(|saved| saved != &ids);
    attrs["permissionIds"] = Value::Object(ids);
    (rows, changed)
}

fn validate(input: &Value) -> Result<(), Error> {
    for (key, _) in input.as_object().into_iter().flatten() {
        if [
            "GatewayLoadBalancerArn",
            "AddGatewayLoadBalancerArn",
            "RemoveGatewayLoadBalancerArn",
            "RemovePrivateDnsName",
            "AddSupportedIpAddressType",
            "RemoveSupportedIpAddressType",
            "PrivateDnsName",
            "SupportedRegion",
            "AddSupportedRegion",
            "RemoveSupportedRegion",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
        {
            return Err(Error::unsupported(key));
        }
    }
    if values(input, "SupportedIpAddressType")
        .iter()
        .any(|v| v != "ipv4")
    {
        return Err(Error::unsupported("IPv6 PrivateLink"));
    }
    if input["PayerResponsibility"]
        .as_str()
        .is_some_and(|v| v != "ServiceOwner")
    {
        return Err(Error::unsupported("PrivateLink billing"));
    }
    Ok(())
}
fn balancers(db: &Connection, ctx: &Context, arns: &[String]) -> Result<Vec<String>, Error> {
    if !cfg!(feature = "elbv2") {
        return Err(Error::unsupported(
            "PrivateLink requires the local elbv2 module",
        ));
    }
    if arns.is_empty() {
        return Err(invalid("At least one NetworkLoadBalancerArn is required"));
    }
    let mut zones = BTreeSet::new();
    for arn in arns {
        let raw: Option<String> = db.query_row("SELECT document FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='loadbalancer' AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?;
        let lb: Value = serde_json::from_str(&raw.ok_or_else(|| {
            invalid("Network load balancer does not exist in the local account and region")
        })?)?;
        if lb["Type"] != "network" {
            return Err(invalid("PrivateLink requires a network load balancer"));
        }
        zones.extend(
            lb["AvailabilityZones"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|z| z["ZoneName"].as_str().map(str::to_owned)),
        );
    }
    Ok(zones.into_iter().collect())
}
fn change_set(current: &Value, input: &Value, add: &str, remove: &str) -> Vec<String> {
    let mut set: BTreeSet<String> = current
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    for value in values(input, remove) {
        set.remove(&value);
    }
    set.extend(values(input, add));
    set.into_iter().collect()
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateVpcEndpointServiceConfiguration" => {
            validate(input)?;
            if let Some(result) = retry(db, ctx, "vpc-endpoint-service", input)? {
                return Ok(json!({"serviceConfiguration":result}));
            }
            let arns = values(input, "NetworkLoadBalancerArn");
            let zones = balancers(db, ctx, &arns)?;
            let id = new_id("vpce-svc");
            let name = format!("com.amazonaws.vpce.{}.{}", ctx.region, id);
            let doc = json!({"serviceId":id,"serviceName":name,"serviceState":"Available","serviceType":[{"serviceType":"Interface"}],"availabilityZoneSet":zones,"acceptanceRequired":input["AcceptanceRequired"].as_str().map(boolean).transpose()?.unwrap_or(true),"networkLoadBalancerArnSet":arns,"baseEndpointDnsNameSet":[],"supportedIpAddressTypeSet":["ipv4"],"managesVpcEndpoints":false,"tagSet":tags(input,"vpc-endpoint-service")?});
            save(db, ctx, "vpc-endpoint-service", &id, &doc)?;
            save_private(
                db,
                ctx,
                &id,
                &json!({"principals":[],"request":input,"clientToken":input["ClientToken"]}),
            )?;
            Ok(json!({"serviceConfiguration":doc}))
        }
        "DescribeVpcEndpointServiceConfigurations" => endpoints::page(
            selected(db, ctx, "vpc-endpoint-service", "ServiceId", input)?,
            input,
            "serviceConfigurationSet",
        ),
        "DeleteVpcEndpointServiceConfigurations" => {
            let ids = values(input, "ServiceId");
            if ids.is_empty() {
                return Err(invalid("ServiceId is required"));
            }
            let mut failed = vec![];
            for id in ids {
                let result = (|| {
                    let service = load(db, ctx, "vpc-endpoint-service", &id)?;
                    if connections(db, ctx, &service)?.iter().any(|(_, e)| {
                        e["state"] == "available" || e["state"] == "pendingAcceptance"
                    }) {
                        return Err(Error::new(
                            "DependencyViolation",
                            "Service has endpoint connections",
                        ));
                    }
                    remove(db, ctx, "vpc-endpoint-service", &id)
                })();
                if let Err(e) = result {
                    failed
                        .push(json!({"resourceId":id,"error":{"code":e.code,"message":e.message}}));
                }
            }
            Ok(json!({"unsuccessful":failed}))
        }
        "DescribeVpcEndpointConnections" => {
            let mut rows = vec![];
            for svc in list(db, ctx, "vpc-endpoint-service")? {
                for (owner, e) in connections(db, ctx, &svc)? {
                    rows.push(json!({"serviceId":svc["serviceId"],"vpcEndpointId":e["vpcEndpointId"],"vpcEndpointOwner":owner.account,"vpcEndpointState":e["state"],"creationTimestamp":e["creationTimestamp"],"dnsEntrySet":e["dnsEntrySet"],"networkLoadBalancerArnSet":svc["networkLoadBalancerArnSet"]}));
                }
            }
            endpoints::filter(
                &mut rows,
                input,
                &[
                    ("service-id", "serviceId"),
                    ("vpc-endpoint-id", "vpcEndpointId"),
                    ("vpc-endpoint-state", "vpcEndpointState"),
                    ("vpc-endpoint-owner", "vpcEndpointOwner"),
                ],
            )?;
            endpoints::page(rows, input, "vpcEndpointConnectionSet")
        }
        _ => {
            let id = required(input, "ServiceId")?;
            let mut svc = load(db, ctx, "vpc-endpoint-service", id)?;
            let mut attrs = private(db, ctx, id)?;
            match action {
                "ModifyVpcEndpointServiceConfiguration" => {
                    validate(input)?;
                    let arns = change_set(
                        &svc["networkLoadBalancerArnSet"],
                        input,
                        "AddNetworkLoadBalancerArn",
                        "RemoveNetworkLoadBalancerArn",
                    );
                    svc["availabilityZoneSet"] = json!(balancers(db, ctx, &arns)?);
                    svc["networkLoadBalancerArnSet"] = json!(arns);
                    if let Some(v) = input["AcceptanceRequired"].as_str() {
                        svc["acceptanceRequired"] = json!(boolean(v)?);
                    }
                    save(db, ctx, "vpc-endpoint-service", id, &svc)?;
                    Ok(json!({"return":true}))
                }
                "DescribeVpcEndpointServicePermissions" => {
                    let (mut rows, changed) = permissions(&mut attrs);
                    if changed {
                        save_private(db, ctx, id, &attrs)?;
                    }
                    endpoints::filter(
                        &mut rows,
                        input,
                        &[
                            ("principal", "principal"),
                            ("principal-type", "principalType"),
                        ],
                    )?;
                    endpoints::page(rows, input, "allowedPrincipals")
                }
                "ModifyVpcEndpointServicePermissions" => {
                    if input.get("PermissionType").is_some() {
                        return Err(Error::unsupported("PermissionType"));
                    }
                    let principals = change_set(
                        &attrs["principals"],
                        input,
                        "AddAllowedPrincipals",
                        "RemoveAllowedPrincipals",
                    );
                    for p in &principals {
                        if p != "*"
                            && !(p.starts_with(&format!("arn:{}:iam::", ctx.partition()))
                                && p.ends_with(":root")
                                && p.split(':').nth(4).is_some_and(|a| {
                                    a.len() == 12 && a.bytes().all(|b| b.is_ascii_digit())
                                }))
                        {
                            return Err(Error::unsupported(
                                "PrivateLink permissions support account root ARNs and *",
                            ));
                        }
                    }
                    attrs["principals"] = json!(principals);
                    let added = values(input, "AddAllowedPrincipals");
                    let rows = permissions(&mut attrs)
                        .0
                        .into_iter()
                        .filter(|row| added.iter().any(|principal| row["principal"] == *principal))
                        .collect::<Vec<_>>();
                    save_private(db, ctx, id, &attrs)?;
                    Ok(json!({"return":true,"addedPrincipalSet":rows}))
                }
                "AcceptVpcEndpointConnections" | "RejectVpcEndpointConnections" => {
                    let mut failed = vec![];
                    let connections = connections(db, ctx, &svc)?;
                    let ids = values(input, "VpcEndpointId");
                    if ids.is_empty() {
                        return Err(invalid("VpcEndpointId is required"));
                    }
                    for endpoint in ids {
                        if let Some((owner, old)) = connections
                            .iter()
                            .find(|(_, e)| e["vpcEndpointId"] == endpoint)
                        {
                            let accept = action == "AcceptVpcEndpointConnections";
                            if accept
                                && old["state"] != "pendingAcceptance"
                                && old["state"] != "available"
                            {
                                failed.push(json!({"resourceId":endpoint,"error":{"code":"IncorrectState","message":"Endpoint is not pending acceptance"}}));
                                continue;
                            }
                            let mut e = old.clone();
                            e["state"] = json!(if accept { "available" } else { "rejected" });
                            save(db, owner, "vpc-endpoint", &endpoint, &e)?;
                        } else {
                            failed.push(json!({"resourceId":endpoint,"error":{"code":"InvalidVpcEndpointId.NotFound","message":"Endpoint connection does not exist"}}));
                        }
                    }
                    Ok(json!({"unsuccessful":failed}))
                }
                _ => Err(Error::unsupported(action)),
            }
        }
    }
}
fn connections(
    db: &Connection,
    ctx: &Context,
    service: &Value,
) -> Result<Vec<(Context, Value)>, Error> {
    let mut query=db.prepare("SELECT account,document FROM ec2_resources WHERE region=?1 AND kind='vpc-endpoint' AND json_extract(document,'$.serviceName')=?2")?;
    let rows = query
        .query_map(params![ctx.region, text(service, "serviceName")], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(account, raw)| {
            Ok((
                Context {
                    account,
                    ..ctx.clone()
                },
                serde_json::from_str(&raw)?,
            ))
        })
        .collect()
}
pub(super) fn services(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    let mut stmt=db.prepare("SELECT account,id,document,attributes FROM ec2_resources WHERE region=?1 AND kind='vpc-endpoint-service'")?;
    let rows = stmt
        .query_map([&ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let root = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
    let mut result = vec![];
    for (account, _, doc, attrs) in rows {
        let attrs: Value = serde_json::from_str(&attrs)?;
        if account != ctx.account
            && !attrs["principals"]
                .as_array()
                .is_some_and(|p| p.iter().any(|v| v == "*" || v == &root))
        {
            continue;
        }
        let mut doc: Value = serde_json::from_str(&doc)?;
        doc["owner"] = json!(account);
        doc["serviceRegion"] = json!(ctx.region);
        doc["vpcEndpointPolicySupported"] = json!(false);
        result.push(doc);
    }
    Ok(result)
}
fn retry(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    input: &Value,
) -> Result<Option<Value>, Error> {
    let Some(token) = input["ClientToken"].as_str() else {
        return Ok(None);
    };
    if token.is_empty() || token.len() > 64 {
        return Err(invalid("Invalid ClientToken"));
    }
    let row: Option<(String,String)>=db.query_row("SELECT document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(attributes,'$.clientToken')=?4",params![ctx.account,ctx.region,kind,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((doc, attrs)) = row {
        if serde_json::from_str::<Value>(&attrs)?["request"] != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "ClientToken was used with different parameters",
            ));
        }
        return Ok(Some(serde_json::from_str(&doc)?));
    }
    Ok(None)
}
fn validate_endpoint(input: &Value) -> Result<(), Error> {
    for (key, _) in input.as_object().into_iter().flatten() {
        if [
            "RouteTableId",
            "AddRouteTableId",
            "RemoveRouteTableId",
            "SubnetConfiguration",
            "DnsOptions",
        ]
        .iter()
        .any(|p| key.starts_with(p))
            || matches!(
                key.as_str(),
                "PolicyDocument" | "ResetPolicy" | "ServiceNetworkArn" | "ResourceConfigurationArn"
            )
        {
            return Err(Error::unsupported(key));
        }
    }
    if input["PrivateDnsEnabled"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false)
    {
        return Err(Error::unsupported("PrivateLink private DNS"));
    }
    if input["IpAddressType"].as_str().is_some_and(|v| v != "ipv4") {
        return Err(Error::unsupported("IPv6 PrivateLink"));
    }
    Ok(())
}
fn interfaces(
    db: &Connection,
    ctx: &Context,
    endpoint: &mut Value,
    subnets: Vec<String>,
    groups: Vec<String>,
) -> Result<(), Error> {
    if subnets.is_empty() {
        return Err(invalid("At least one subnet is required"));
    }
    let vpc = text(endpoint, "vpcId").to_owned();
    let groups = interface_groups(db, ctx, &vpc, groups)?;
    let mut zones = BTreeSet::new();
    let mut ids = vec![];
    let previous = endpoint["networkInterfaceIdSet"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    for subnet in &subnets {
        let s = load(db, ctx, "subnet", subnet)?;
        if s["vpcId"] != vpc || !zones.insert(text(&s, "availabilityZone").to_owned()) {
            return Err(invalid(
                "Endpoint subnets must be in its VPC and distinct availability zones",
            ));
        }
        let mut old = None;
        for id in &previous {
            let eni = load(db, ctx, "network-interface", id.as_str().unwrap())?;
            if eni["subnetId"] == *subnet {
                old = Some(eni);
                break;
            }
        }
        let mut eni = if let Some(eni) = old {
            eni
        } else {
            let mut request = json!({"SubnetId":subnet,"Description":format!("VPC Endpoint Interface {}",text(endpoint,"vpcEndpointId"))});
            for (i, g) in groups.as_array().expect("groups").iter().enumerate() {
                request[format!("SecurityGroupId.{}", i + 1)] = g["groupId"].clone();
            }
            create_interface(db, ctx, &request)?
        };
        eni["requesterManaged"] = json!(true);
        eni["interfaceType"] = json!("vpc_endpoint");
        eni["status"] = json!("in-use");
        eni["groupSet"] = json!(groups);
        let id = text(&eni, "networkInterfaceId");
        save(db, ctx, "network-interface", id, &eni)?;
        db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='network-interface' AND id=?4",params![json!({"runtime":"privatelink","endpoint":endpoint["vpcEndpointId"]}).to_string(),ctx.account,ctx.region,id])?;
        ids.push(json!(id));
    }
    for id in previous {
        if !ids.contains(&id) {
            delete_interface(db, ctx, id.as_str().unwrap())?;
        }
    }
    endpoint["subnetIdSet"] = json!(subnets);
    endpoint["groupSet"] = json!(groups);
    endpoint["networkInterfaceIdSet"] = json!(ids);
    Ok(())
}
fn delete_interface(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    let eni = load(db, ctx, "network-interface", id)?;
    remove(db, ctx, "network-interface", id)?;
    update_subnet_capacity(db, ctx, text(&eni, "subnetId"))?;
    Ok(())
}
pub(super) fn delete(db: &Connection, ctx: &Context, endpoint: &Value) -> Result<(), Error> {
    for id in endpoint["networkInterfaceIdSet"]
        .as_array()
        .into_iter()
        .flatten()
    {
        delete_interface(db, ctx, id.as_str().unwrap())?;
    }
    remove(db, ctx, "vpc-endpoint", text(endpoint, "vpcEndpointId"))
}
pub(super) fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    validate_endpoint(input)?;
    if let Some(doc) = retry(db, ctx, "vpc-endpoint", input)? {
        return Ok(json!({"vpcEndpoint":doc,"clientToken":input["ClientToken"]}));
    }
    let vpc = required(input, "VpcId")?;
    load(db, ctx, "vpc", vpc)?;
    if input["ServiceRegion"]
        .as_str()
        .is_some_and(|r| r != ctx.region)
    {
        return Err(Error::unsupported("Cross-region PrivateLink"));
    }
    let name = required(input, "ServiceName")?;
    let service = services(db, ctx)?
        .into_iter()
        .find(|s| s["serviceName"] == name)
        .ok_or_else(|| {
            Error::new(
                "InvalidServiceName",
                "Endpoint service does not exist or is not permitted",
            )
        })?;
    let id = new_id("vpce");
    let bytes = uuid::Uuid::new_v4().into_bytes();
    let host = format!(
        "127.{}.{}.{}",
        192 + bytes[0] % 32,
        bytes[1],
        1 + bytes[2] % 254
    );
    let mut endpoint = json!({"vpcEndpointId":id,"vpcEndpointType":"Interface","vpcId":vpc,"serviceName":name,"serviceRegion":ctx.region,"state":if service["acceptanceRequired"]==true{"pendingAcceptance"}else{"available"},"routeTableIdSet":[],"subnetIdSet":[],"networkInterfaceIdSet":[],"groupSet":[],"privateDnsEnabled":false,"requesterManaged":false,"ipAddressType":"ipv4","dnsEntrySet":[{"dnsName":host,"hostedZoneId":"LOCAL"}],"creationTimestamp":chrono::Utc::now().to_rfc3339(),"tagSet":tags(input,"vpc-endpoint")?,"ownerId":ctx.account});
    interfaces(
        db,
        ctx,
        &mut endpoint,
        values(input, "SubnetId"),
        values(input, "SecurityGroupId"),
    )?;
    save(db, ctx, "vpc-endpoint", &id, &endpoint)?;
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='vpc-endpoint' AND id=?4",params![json!({"request":input,"clientToken":input["ClientToken"]}).to_string(),ctx.account,ctx.region,id])?;
    Ok(json!({"vpcEndpoint":endpoint,"clientToken":input["ClientToken"]}))
}
pub(super) fn modify(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    mut endpoint: Value,
) -> Result<Value, Error> {
    validate_endpoint(input)?;
    let subnets = change_set(
        &endpoint["subnetIdSet"],
        input,
        "AddSubnetId",
        "RemoveSubnetId",
    );
    let groups = json!(
        endpoint["groupSet"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["groupId"].clone())
            .collect::<Vec<_>>()
    );
    let groups = change_set(
        &groups,
        input,
        "AddSecurityGroupId",
        "RemoveSecurityGroupId",
    );
    if groups.is_empty() {
        return Err(invalid("Endpoint requires a security group"));
    }
    interfaces(db, ctx, &mut endpoint, subnets, groups)?;
    save(
        db,
        ctx,
        "vpc-endpoint",
        text(&endpoint, "vpcEndpointId"),
        &endpoint,
    )?;
    Ok(json!({"return":true}))
}
