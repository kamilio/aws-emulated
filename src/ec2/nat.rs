use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateNatGateway" | "DescribeNatGateways" | "DeleteNatGateway"
    )
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateNatGateway" => create(db, ctx, input),
        "DescribeNatGateways" => {
            let rows = selected(db, ctx, "natgateway", "NatGatewayId", input)?;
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
            let mut result = json!({"natGatewaySet":rows[offset..end]});
            if end < rows.len() {
                result["nextToken"] = json!(end.to_string());
            }
            Ok(result)
        }
        _ => {
            let id = required(input, "NatGatewayId")?;
            let mut gateway = load(db, ctx, "natgateway", id)?;
            if gateway["state"] != "deleted" {
                for address in gateway["natGatewayAddressSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                {
                    if let Some(allocation) = address["allocationId"].as_str() {
                        let mut eip = load(db, ctx, "elastic-ip", allocation)?;
                        if eip["associationId"] == address["associationId"] {
                            for key in [
                                "associationId",
                                "networkInterfaceId",
                                "networkInterfaceOwnerId",
                                "privateIpAddress",
                            ] {
                                eip.as_object_mut().expect("address").remove(key);
                            }
                            save(db, ctx, "elastic-ip", allocation, &eip)?;
                        }
                    }
                    remove(
                        db,
                        ctx,
                        "network-interface",
                        text(address, "networkInterfaceId"),
                    )?;
                }
                update_subnet_capacity(db, ctx, text(&gateway, "subnetId"))?;
                gateway["state"] = json!("deleted");
                gateway["deleteTime"] = json!(chrono::Utc::now().to_rfc3339());
                save(db, ctx, "natgateway", id, &gateway)?;
            }
            Ok(json!({"natGatewayId":id}))
        }
    }
}

fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input["AvailabilityMode"]
        .as_str()
        .is_some_and(|v| v != "zonal")
    {
        return Err(Error::unsupported("Regional NAT gateways"));
    }
    for key in input.as_object().into_iter().flatten().map(|(k, _)| k) {
        if key == "VpcId"
            || key.starts_with("AvailabilityZoneAddress")
            || key.starts_with("Secondary")
        {
            return Err(Error::unsupported(key));
        }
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
        let old: Option<(String,String)> = db.query_row("SELECT id,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='natgateway' AND json_extract(attributes,'$.clientToken')=?3",params![ctx.account,ctx.region,token],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, attrs)) = old {
            let attrs: Value = serde_json::from_str(&attrs)?;
            if attrs["request"] != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken was used with different NAT gateway parameters",
                ));
            }
            return Ok(json!({"clientToken":token,"natGateway":load(db,ctx,"natgateway",&id)?}));
        }
    }
    let subnet_id = required(input, "SubnetId")?;
    let subnet = load(db, ctx, "subnet", subnet_id)?;
    let connectivity = input["ConnectivityType"].as_str().unwrap_or("public");
    let mut eip = match connectivity {
        "public" => {
            let allocation = load(db, ctx, "elastic-ip", required(input, "AllocationId")?)?;
            if allocation.get("associationId").is_some() {
                return Err(Error::new(
                    "Resource.AlreadyAssociated",
                    "Elastic IP address is already associated",
                ));
            }
            if allocation["networkBorderGroup"] != ctx.region {
                return Err(invalid(
                    "Address network border group does not match the subnet",
                ));
            }
            if !list(db, ctx, "internet-gateway")?.iter().any(|g| {
                g["attachmentSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|a| a["vpcId"] == subnet["vpcId"])
            }) {
                return Err(Error::new(
                    "Gateway.NotAttached",
                    "The VPC has no attached internet gateway",
                ));
            }
            Some(allocation)
        }
        "private" => {
            if input.get("AllocationId").is_some() {
                return Err(invalid(
                    "Private NAT gateways cannot use an Elastic IP address",
                ));
            }
            None
        }
        _ => return Err(invalid("ConnectivityType must be public or private")),
    };
    let tag_set = tags(input, "natgateway")?;
    let id = new_id("nat");
    let mut request =
        json!({"SubnetId":subnet_id,"Description":format!("Interface for NAT Gateway {id}")});
    if let Some(ip) = input.get("PrivateIpAddress") {
        request["PrivateIpAddress"] = ip.clone();
    }
    let mut interface = create_interface(db, ctx, &request)?;
    let interface_id = text(&interface, "networkInterfaceId").to_owned();
    interface["requesterManaged"] = json!(true);
    interface["requesterId"] = json!("amazon-aws");
    interface["interfaceType"] = json!("nat_gateway");
    interface["status"] = json!("in-use");
    interface["sourceDestCheck"] = json!(false);
    interface["groupSet"] = json!([]);
    let mut address = json!({"networkInterfaceId":interface_id,"privateIp":interface["privateIpAddress"],"isPrimary":true,"status":"succeeded","availabilityZone":subnet["availabilityZone"],"availabilityZoneId":subnet["availabilityZoneId"]});
    if let Some(eip) = &mut eip {
        let association = new_id("eipassoc");
        eip["associationId"] = json!(association);
        eip["networkInterfaceId"] = json!(interface_id);
        eip["networkInterfaceOwnerId"] = json!(ctx.account);
        eip["privateIpAddress"] = interface["privateIpAddress"].clone();
        for key in ["allocationId", "associationId", "publicIp"] {
            address[key] = eip[key].clone();
        }
        let binding = json!({"allocationId":eip["allocationId"],"associationId":association,"publicIp":eip["publicIp"],"ipOwnerId":ctx.account});
        interface["association"] = binding.clone();
        interface["privateIpAddressesSet"][0]["association"] = binding;
        save(db, ctx, "elastic-ip", text(eip, "allocationId"), eip)?;
    }
    save(db, ctx, "network-interface", &interface_id, &interface)?;
    let gateway = json!({"natGatewayId":id,"subnetId":subnet_id,"vpcId":subnet["vpcId"],"state":"available","connectivityType":connectivity,"availabilityMode":"zonal","createTime":chrono::Utc::now().to_rfc3339(),"natGatewayAddressSet":[address],"tagSet":tag_set});
    save(db, ctx, "natgateway", &id, &gateway)?;
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='natgateway' AND id=?4",params![json!({"clientToken":token,"request":input}).to_string(),ctx.account,ctx.region,id])?;
    let mut result = json!({"natGateway":gateway});
    if let Some(token) = token {
        result["clientToken"] = json!(token);
    }
    Ok(result)
}
