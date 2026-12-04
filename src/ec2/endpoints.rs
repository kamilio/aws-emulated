use super::*;
use sha2::{Digest, Sha256};

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "DescribeVpcEndpointServices"
            | "DescribePrefixLists"
            | "CreateVpcEndpoint"
            | "DescribeVpcEndpoints"
            | "ModifyVpcEndpoint"
            | "DeleteVpcEndpoints"
    )
}

fn service(ctx: &Context, name: &str) -> String {
    format!("com.amazonaws.{}.{name}", ctx.region)
}
fn prefix(ctx: &Context, name: &str) -> String {
    format!(
        "pl-{}",
        &format!("{:x}", Sha256::digest(service(ctx, name)))[..17]
    )
}
fn service_name(ctx: &Context, value: &str) -> Result<&'static str, Error> {
    ["s3", "dynamodb"]
        .into_iter()
        .find(|name| service(ctx, name) == value)
        .ok_or_else(|| {
            Error::new(
                "InvalidServiceName",
                "Only local S3 and DynamoDB gateway endpoint services are supported",
            )
        })
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "DescribeVpcEndpointServices" => {
            let names = values(input, "ServiceName");
            let regions = values(input, "ServiceRegion");
            let mut rows = ["s3","dynamodb"].into_iter().filter(|name| (names.is_empty() || names.contains(&service(ctx,name))) && (regions.is_empty() || regions.contains(&ctx.region)))
                .map(|name| json!({"serviceName":service(ctx,name),"serviceId":format!("vpce-svc-{}",&prefix(ctx,name)[3..]),"serviceRegion":ctx.region,"serviceType":[{"serviceType":"Gateway"}],"owner":"amazon","acceptanceRequired":false,"vpcEndpointPolicySupported":true,"managesVpcEndpoints":false,"supportedIpAddressTypeSet":["ipv4"],"availabilityZoneSet":(b'a'..=b'f').map(|letter| format!("{}{}",ctx.region,letter as char)).collect::<Vec<_>>(),"baseEndpointDnsNameSet":[format!("{name}.{}.amazonaws.com",ctx.region)],"tagSet":[]})).collect::<Vec<_>>();
            rows.extend(super::privatelink::services(db, ctx)?.into_iter().filter(|s| (names.is_empty() || names.iter().any(|n|s["serviceName"]==*n)) && (regions.is_empty() || regions.contains(&ctx.region))));
            filter(
                &mut rows,
                input,
                &[
                    ("service-name", "serviceName"),
                    ("service-id", "serviceId"),
                    ("owner", "owner"),
                    ("service-type", "serviceType"),
                ],
            )?;
            let mut result = page(rows, input, "serviceDetailSet")?;
            result["serviceNameSet"] = json!(
                result["serviceDetailSet"]
                    .as_array()
                    .expect("services")
                    .iter()
                    .map(|s| s["serviceName"].clone())
                    .collect::<Vec<_>>()
            );
            Ok(result)
        }
        "DescribePrefixLists" => {
            let ids = values(input, "PrefixListId");
            let mut rows = ["s3","dynamodb"].into_iter().map(|name| json!({"prefixListId":prefix(ctx,name),"prefixListName":service(ctx,name),"cidrSet":[if name == "s3" {"198.51.100.0/25"} else {"198.51.100.128/25"}]})).collect::<Vec<_>>();
            for id in &ids {
                if !rows.iter().any(|r| r["prefixListId"] == *id) {
                    return Err(Error::new(
                        "InvalidPrefixListId.NotFound",
                        "Prefix list does not exist",
                    ));
                }
            }
            rows.retain(|r| ids.is_empty() || ids.iter().any(|id| r["prefixListId"] == *id));
            filter(
                &mut rows,
                input,
                &[
                    ("prefix-list-id", "prefixListId"),
                    ("prefix-list-name", "prefixListName"),
                ],
            )?;
            page(rows, input, "prefixListSet")
        }
        "CreateVpcEndpoint" => create(db, ctx, input),
        "DescribeVpcEndpoints" => page(
            selected(db, ctx, "vpc-endpoint", "VpcEndpointId", input)?,
            input,
            "vpcEndpointSet",
        ),
        "ModifyVpcEndpoint" => {
            let id = required(input, "VpcEndpointId")?;
            let mut endpoint = load(db, ctx, "vpc-endpoint", id)?;
            if endpoint["vpcEndpointType"] == "Interface" { return super::privatelink::modify(db,ctx,input,endpoint); }
            validate_fields(input)?;
            if input.get("PolicyDocument").is_some() && input["ResetPolicy"] == "true" {
                return Err(invalid("Specify PolicyDocument or ResetPolicy, not both"));
            }
            if input.get("PolicyDocument").is_some()
                || boolean(input["ResetPolicy"].as_str().unwrap_or("false"))?
            {
                endpoint["policyDocument"] = json!(policy(input)?);
            }
            let mut tables = endpoint["routeTableIdSet"]
                .as_array()
                .expect("route tables")
                .iter()
                .map(|v| v.as_str().expect("table ID").to_owned())
                .collect::<std::collections::BTreeSet<_>>();
            for id in values(input, "RemoveRouteTableId") {
                tables.remove(&id);
            }
            tables.extend(values(input, "AddRouteTableId"));
            let tables = tables.into_iter().collect::<Vec<_>>();
            validate_tables(db, ctx, text(&endpoint, "vpcId"), &tables)?;
            endpoint["routeTableIdSet"] = json!(tables);
            set_routes(db, ctx, &endpoint)?;
            save(db, ctx, "vpc-endpoint", id, &endpoint)?;
            Ok(json!({"return":true}))
        }
        _ => {
            let ids = values(input, "VpcEndpointId");
            if ids.is_empty() {
                return Err(invalid("VpcEndpointId is required"));
            }
            let mut unsuccessful = vec![];
            for id in ids {
                match load(db,ctx,"vpc-endpoint",&id) {
                    Ok(mut endpoint) => {
                        if endpoint["vpcEndpointType"]=="Interface" { super::privatelink::delete(db,ctx,&endpoint)?; continue; }
                        endpoint["routeTableIdSet"] = json!([]);
                        set_routes(db,ctx,&endpoint)?;
                        remove(db,ctx,"vpc-endpoint",&id)?;
                    }
                    Err(error) if error.code == "InvalidVpcEndpointId.NotFound" => unsuccessful.push(json!({"resourceId":id,"error":{"code":error.code,"message":error.message}})),
                    Err(error) => return Err(error),
                }
            }
            Ok(json!({"unsuccessful":unsuccessful}))
        }
    }
}

fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input["VpcEndpointType"]=="Interface" {return super::privatelink::create(db,ctx,input);}
    validate_fields(input)?;
    if input["VpcEndpointType"]
        .as_str()
        .is_some_and(|v| v != "Gateway")
    {
        return Err(Error::unsupported(
            "Only gateway VPC endpoints are implemented",
        ));
    }
    if input["ServiceRegion"]
        .as_str()
        .is_some_and(|v| v != ctx.region)
    {
        return Err(Error::unsupported("Cross-region VPC endpoints"));
    }
    let token = input
        .get("ClientToken")
        .map(|v| {
            v.as_str()
                .filter(|v| !v.is_empty() && v.len() <= 64 && v.is_ascii())
                .ok_or_else(|| invalid("Invalid ClientToken"))
        })
        .transpose()?;
    if let Some(token) = token {
        let old: Option<(String,String)> = db.query_row("SELECT id,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc-endpoint' AND json_extract(attributes,'$.clientToken')=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, attributes)) = old {
            let attrs: Value = serde_json::from_str(&attributes)?;
            if attrs["request"] != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken was used with different VPC endpoint parameters",
                ));
            }
            return Ok(json!({"vpcEndpoint":load(db,ctx,"vpc-endpoint",&id)?,"clientToken":token}));
        }
    }
    let vpc = required(input, "VpcId")?;
    load(db, ctx, "vpc", vpc)?;
    let name = required(input, "ServiceName")?;
    service_name(ctx, name)?;
    let mut tables = values(input, "RouteTableId");
    tables.sort();
    tables.dedup();
    validate_tables(db, ctx, vpc, &tables)?;
    let id = new_id("vpce");
    let endpoint = json!({"vpcEndpointId":id,"vpcEndpointType":"Gateway","vpcId":vpc,"serviceName":name,"serviceRegion":ctx.region,"state":"available","policyDocument":policy(input)?,"routeTableIdSet":tables,"subnetIdSet":[],"groupSet":[],"ipAddressType":"ipv4","privateDnsEnabled":false,"requesterManaged":false,"networkInterfaceIdSet":[],"dnsEntrySet":[],"creationTimestamp":chrono::Utc::now().to_rfc3339(),"tagSet":tags(input,"vpc-endpoint")?,"ownerId":ctx.account});
    set_routes(db, ctx, &endpoint)?;
    save(db, ctx, "vpc-endpoint", &id, &endpoint)?;
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='vpc-endpoint' AND id=?4",params![json!({"clientToken":token,"request":input}).to_string(),ctx.account,ctx.region,id])?;
    let mut result = json!({"vpcEndpoint":endpoint});
    if let Some(token) = token {
        result["clientToken"] = json!(token);
    }
    Ok(result)
}

fn validate_fields(input: &Value) -> Result<(), Error> {
    for key in input.as_object().into_iter().flatten().map(|(k, _)| k) {
        if [
            "SubnetId",
            "SecurityGroupId",
            "AddSubnetId",
            "RemoveSubnetId",
            "AddSecurityGroupId",
            "RemoveSecurityGroupId",
            "SubnetConfiguration",
            "DnsOptions",
            "ServiceNetworkArn",
            "ResourceConfigurationArn",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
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
        return Err(invalid("Gateway endpoints do not support private DNS"));
    }
    if input["IpAddressType"].as_str().is_some_and(|v| v != "ipv4") {
        return Err(Error::unsupported(
            "Only IPv4 gateway endpoints are implemented",
        ));
    }
    Ok(())
}
fn policy(input: &Value) -> Result<String, Error> {
    let value = if let Some(policy) = input["PolicyDocument"].as_str() {
        serde_json::from_str::<Value>(policy)
            .map_err(|_| invalid("PolicyDocument must be valid JSON"))?
    } else {
        json!({"Version":"2008-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*"}]})
    };
    if !value.is_object() || (!value["Statement"].is_array() && !value["Statement"].is_object()) {
        return Err(invalid("PolicyDocument must contain policy statements"));
    }
    Ok(value.to_string())
}
fn validate_tables(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
    tables: &[String],
) -> Result<(), Error> {
    for id in tables {
        if load(db, ctx, "route-table", id)?["vpcId"] != vpc {
            return Err(invalid(
                "Endpoint and route table must belong to the same VPC",
            ));
        }
    }
    Ok(())
}
fn set_routes(db: &Connection, ctx: &Context, endpoint: &Value) -> Result<(), Error> {
    let id = text(endpoint, "vpcEndpointId");
    let prefix = prefix(ctx, service_name(ctx, text(endpoint, "serviceName"))?);
    for mut table in list(db, ctx, "route-table")? {
        let wanted = endpoint["routeTableIdSet"]
            .as_array()
            .expect("route tables")
            .contains(&table["routeTableId"]);
        let routes = table["routeSet"].as_array_mut().expect("routes");
        if wanted
            && routes
                .iter()
                .any(|r| r["destinationPrefixListId"] == prefix && r["gatewayId"] != id)
        {
            return Err(Error::new(
                "RouteAlreadyExists",
                "A gateway endpoint route for this service already exists",
            ));
        }
        let before = routes.len();
        routes.retain(|r| r["gatewayId"] != id);
        let removed = routes.len() != before;
        if wanted {
            routes.push(json!({"destinationPrefixListId":prefix,"gatewayId":id,"state":"active","origin":"CreateRoute"}));
        }
        if removed || wanted {
            save(db, ctx, "route-table", text(&table, "routeTableId"), &table)?;
        }
    }
    Ok(())
}
pub(super) fn filter(rows: &mut Vec<Value>, input: &Value, keys: &[(&str, &str)]) -> Result<(), Error> {
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        let key = keys
            .iter()
            .find(|(name_, _)| *name_ == name)
            .map(|(_, key)| *key)
            .ok_or_else(|| invalid("Unsupported endpoint service filter"))?;
        let patterns = values(&filter, "Value")
            .into_iter()
            .map(|v| glob::Pattern::new(&v).map_err(|_| invalid("Invalid filter pattern")))
            .collect::<Result<Vec<_>, _>>()?;
        rows.retain(|r| {
            patterns
                .iter()
                .any(|p| if key=="serviceType" {r[key].as_array().into_iter().flatten().any(|t|p.matches(text(t,"serviceType")))} else {p.matches(text(r,key))})
        });
    }
    Ok(())
}
pub(super) fn page(rows: Vec<Value>, input: &Value, key: &str) -> Result<Value, Error> {
    let offset = input["NextToken"]
        .as_str()
        .unwrap_or("0")
        .parse::<usize>()
        .map_err(|_| invalid("Invalid NextToken"))?;
    let size = input["MaxResults"]
        .as_str()
        .unwrap_or("1000")
        .parse::<usize>()
        .map_err(|_| invalid("Invalid MaxResults"))?;
    if !(5..=1000).contains(&size) || offset > rows.len() {
        return Err(invalid("Invalid pagination"));
    }
    let end = (offset + size).min(rows.len());
    let mut result = json!({key:rows[offset..end]});
    if end < rows.len() {
        result["nextToken"] = json!(end.to_string());
    }
    Ok(result)
}
