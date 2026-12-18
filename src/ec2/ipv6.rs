//! Persistent VPC and subnet IPv6 CIDR ownership.
use super::*;
use ipnet::Ipv6Net;

const ASSOCIATIONS: &str = "ipv6CidrBlockAssociationSet";

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "AssociateVpcCidrBlock"
            | "DisassociateVpcCidrBlock"
            | "AssociateSubnetCidrBlock"
            | "DisassociateSubnetCidrBlock"
            | "AssignIpv6Addresses"
            | "UnassignIpv6Addresses"
    )
}

pub(super) fn requested(input: &Value) -> Result<bool, Error> {
    for key in [
        "Ipv6CidrBlock",
        "Ipv6Pool",
        "Ipv6IpamPoolId",
        "Ipv6NetmaskLength",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!(
                "VPC {key}; use AmazonProvidedIpv6CidrBlock"
            )));
        }
    }
    input["AmazonProvidedIpv6CidrBlock"]
        .as_str()
        .map(boolean)
        .transpose()
        .map(|v| v.unwrap_or(false))
}

pub(super) fn routes(vpc: &Value) -> impl Iterator<Item = Value> + '_ {
    vpc[ASSOCIATIONS].as_array().into_iter().flatten()
        .filter(|a| a["ipv6CidrBlockState"]["state"]=="associated")
        .map(|a|json!({"destinationIpv6CidrBlock":a["ipv6CidrBlock"],"gatewayId":"local","state":"active","origin":"CreateRouteTable"}))
}

fn association(prefix: &str, range: Ipv6Net) -> Value {
    json!({"associationId":new_id(prefix),"ipv6CidrBlock":range.to_string(),"ipv6CidrBlockState":{"state":"associated"}})
}

pub(super) fn associate_vpc(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
) -> Result<Value, Error> {
    if !requested(input)? {
        return Err(Error::unsupported(
            "VPC CIDR association without AmazonProvidedIpv6CidrBlock=true",
        ));
    }
    let border = input["Ipv6CidrBlockNetworkBorderGroup"]
        .as_str()
        .unwrap_or(&ctx.region);
    if border != ctx.region {
        return Err(invalid("IPv6 network border group must match this region"));
    }
    let mut vpc = load(db, ctx, "vpc", id)?;
    let first = vpc[ASSOCIATIONS].as_array().is_none_or(Vec::is_empty);
    if vpc[ASSOCIATIONS].as_array().is_some_and(|v| v.len() >= 5) {
        return Err(Error::new(
            "VpcCidrLimitExceeded",
            "A VPC can have at most five IPv6 CIDR blocks",
        ));
    }
    // Use documentation space locally. Allocation is unique across accounts and regions,
    // and shares the caller's write transaction with the VPC and all dependent resources.
    let mut assigned = None;
    for _ in 0..64 {
        let random = uuid::Uuid::new_v4();
        let bytes = random.as_bytes();
        let range: Ipv6Net = format!(
            "2001:db8:{:x}:{:x}00::/56",
            u16::from_be_bytes([bytes[0], bytes[1]]),
            bytes[2]
        )
        .parse()
        .expect("generated IPv6 block");
        let used:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources r,json_each(r.document,'$.ipv6CidrBlockAssociationSet') a WHERE r.kind='vpc' AND json_extract(a.value,'$.ipv6CidrBlock')=?1)",[range.to_string()],|r|r.get(0))?;
        if !used {
            assigned = Some(range);
            break;
        }
    }
    let range = assigned.ok_or_else(|| {
        Error::new(
            "InsufficientCidrBlocks",
            "No unused local IPv6 CIDR is available",
        )
    })?;
    let mut block = association("vpc-cidr-assoc", range);
    block["ipv6Pool"] = json!("Amazon");
    block["networkBorderGroup"] = json!(border);
    if !vpc[ASSOCIATIONS].is_array() {
        vpc[ASSOCIATIONS] = json!([]);
    }
    vpc[ASSOCIATIONS]
        .as_array_mut()
        .expect("VPC associations")
        .push(block.clone());
    save(db, ctx, "vpc", id, &vpc)?;
    for mut table in list(db, ctx, "route-table")?
        .into_iter()
        .filter(|r| r["vpcId"] == id)
    {
        table["routeSet"].as_array_mut().expect("routes").push(json!({"destinationIpv6CidrBlock":range.to_string(),"gatewayId":"local","state":"active","origin":"CreateRouteTable"}));
        save(db, ctx, "route-table", text(&table, "routeTableId"), &table)?;
    }
    if first {
        let rules = list(db, ctx, "security-group-rule")?;
        for group in list(db, ctx, "security-group")?
            .iter()
            .filter(|g| g["vpcId"] == id)
        {
            let egress: Vec<_> = rules
                .iter()
                .filter(|r| r["groupId"] == group["groupId"] && r["isEgress"] == true)
                .collect();
            if let [rule] = egress.as_slice()
                && rule["ipProtocol"] == "-1"
                && rule["cidrIpv4"] == "0.0.0.0/0"
            {
                let rule = json!({"securityGroupRuleId":new_id("sgr"),"groupId":group["groupId"],"groupOwnerId":ctx.account,"isEgress":true,"ipProtocol":"-1","cidrIpv6":"::/0","tagSet":[]});
                save(
                    db,
                    ctx,
                    "security-group-rule",
                    text(&rule, "securityGroupRuleId"),
                    &rule,
                )?;
            }
        }
        for mut acl in list(db, ctx, "network-acl")?
            .into_iter()
            .filter(|a| a["vpcId"] == id && a["isDefault"] == true)
        {
            if acl["entrySet"].as_array().is_some_and(|entries| {
                entries.len() == 2
                    && entries.iter().all(|e| {
                        e["ruleNumber"] == 100
                            && e["protocol"] == "-1"
                            && e["cidrBlock"] == "0.0.0.0/0"
                            && e["ruleAction"] == "allow"
                    })
            }) {
                for egress in [false, true] {
                    acl["entrySet"].as_array_mut().expect("ACL entries").push(json!({"ruleNumber":101,"protocol":"-1","ruleAction":"allow","egress":egress,"ipv6CidrBlock":"::/0"}));
                }
                save(db, ctx, "network-acl", text(&acl, "networkAclId"), &acl)?;
            }
        }
    }
    Ok(block)
}

pub(super) fn associate_subnet(
    db: &Connection,
    ctx: &Context,
    subnet: &mut Value,
    cidr: &str,
) -> Result<Value, Error> {
    let range = cidr
        .parse::<Ipv6Net>()
        .map_err(|_| invalid("Invalid subnet IPv6 CIDR"))?
        .trunc();
    if !(44..=64).contains(&range.prefix_len()) || !range.prefix_len().is_multiple_of(4) {
        return Err(invalid(
            "IPv6 subnet prefix length must be /44 through /64 in increments of four",
        ));
    }
    if subnet[ASSOCIATIONS]
        .as_array()
        .is_some_and(|v| !v.is_empty())
    {
        return Err(Error::new(
            "SubnetCidrLimitExceeded",
            "The subnet already has an IPv6 CIDR",
        ));
    }
    let vpc = load(db, ctx, "vpc", text(subnet, "vpcId"))?;
    if !vpc[ASSOCIATIONS].as_array().into_iter().flatten().any(|a| {
        a["ipv6CidrBlockState"]["state"] == "associated"
            && text(a, "ipv6CidrBlock")
                .parse::<Ipv6Net>()
                .is_ok_and(|v| v.contains(&range))
    }) {
        return Err(Error::new(
            "InvalidSubnet.Range",
            "Subnet IPv6 CIDR is outside the VPC",
        ));
    }
    if list(db, ctx, "subnet")?
        .iter()
        .filter(|s| s["vpcId"] == subnet["vpcId"])
        .any(|s| {
            s[ASSOCIATIONS].as_array().into_iter().flatten().any(|a| {
                text(a, "ipv6CidrBlock")
                    .parse::<Ipv6Net>()
                    .is_ok_and(|v| v.contains(&range.network()) || range.contains(&v.network()))
            })
        })
    {
        return Err(Error::new(
            "InvalidSubnet.Conflict",
            "Subnet IPv6 CIDR overlaps another subnet",
        ));
    }
    let block = association("subnet-cidr-assoc", range);
    subnet[ASSOCIATIONS] = json!([block]);
    Ok(block)
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "AssignIpv6Addresses" | "UnassignIpv6Addresses" => {
            interface_addresses(db, ctx, action, input)
        }
        "AssociateVpcCidrBlock" => {
            if input.get("CidrBlock").is_some() {
                return Err(if input["AmazonProvidedIpv6CidrBlock"] == "true" {
                    Error::new(
                        "InvalidParameterCombination",
                        "Specify one CIDR address family",
                    )
                } else {
                    Error::unsupported("Secondary VPC IPv4 CIDRs")
                });
            }
            let id = required(input, "VpcId")?;
            let block = associate_vpc(db, ctx, id, input)?;
            Ok(json!({"vpcId":id,"ipv6CidrBlockAssociation":block}))
        }
        "AssociateSubnetCidrBlock" => {
            let id = required(input, "SubnetId")?;
            let mut subnet = load(db, ctx, "subnet", id)?;
            let block = associate_subnet(db, ctx, &mut subnet, required(input, "Ipv6CidrBlock")?)?;
            save(db, ctx, "subnet", id, &subnet)?;
            Ok(json!({"subnetId":id,"ipv6CidrBlockAssociation":block}))
        }
        _ => {
            let id = required(input, "AssociationId")?;
            let (kind, key) = if action == "DisassociateVpcCidrBlock" {
                ("vpc", "vpcId")
            } else {
                ("subnet", "subnetId")
            };
            for mut resource in list(db, ctx, kind)? {
                let Some(mut block) = resource[ASSOCIATIONS]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|a| a["associationId"] == id)
                    .cloned()
                else {
                    continue;
                };
                let range = text(&block, "ipv6CidrBlock")
                    .parse::<Ipv6Net>()
                    .map_err(|_| Error::internal("Invalid saved IPv6 CIDR"))?;
                if kind == "vpc" {
                    if list(db, ctx, "subnet")?
                        .iter()
                        .filter(|s| s["vpcId"] == resource["vpcId"])
                        .any(|s| {
                            s[ASSOCIATIONS].as_array().into_iter().flatten().any(|a| {
                                text(a, "ipv6CidrBlock")
                                    .parse::<Ipv6Net>()
                                    .is_ok_and(|v| range.contains(&v))
                            })
                        })
                    {
                        return Err(Error::new(
                            "DependencyViolation",
                            "VPC IPv6 CIDR is still used by a subnet",
                        ));
                    }
                    for mut table in list(db, ctx, "route-table")?
                        .into_iter()
                        .filter(|t| t["vpcId"] == resource["vpcId"])
                    {
                        table["routeSet"]
                            .as_array_mut()
                            .expect("routes")
                            .retain(|r| {
                                r["destinationIpv6CidrBlock"] != block["ipv6CidrBlock"]
                                    || r["origin"] != "CreateRouteTable"
                            });
                        save(db, ctx, "route-table", text(&table, "routeTableId"), &table)?;
                    }
                } else if list(db, ctx, "network-interface")?.iter().any(|i| {
                    i["subnetId"] == resource["subnetId"]
                        && ["ipv6AddressesSet", "ipv6PrefixSet"].iter()
                            .any(|key| i[*key].as_array().is_some_and(|a| !a.is_empty()))
                }) {
                    return Err(Error::new(
                        "DependencyViolation",
                        "Subnet still has assigned IPv6 addresses",
                    ));
                }
                if kind == "subnet" && aws_mock::ec2_catalog::subnet_reservations(db, ctx, text(&resource, key))?
                    .iter().any(|(net, _)| matches!(net, IpNet::V6(_))) {
                    return Err(Error::new("DependencyViolation", "Subnet still has IPv6 CIDR reservations"));
                }
                resource[ASSOCIATIONS]
                    .as_array_mut()
                    .expect("associations")
                    .retain(|a| a["associationId"] != id);
                if kind == "subnet" {
                    resource["assignIpv6AddressOnCreation"] = json!(false);
                }
                save(db, ctx, kind, text(&resource, key), &resource)?;
                block["ipv6CidrBlockState"]["state"] = json!("disassociated");
                return Ok(json!({key:resource[key],"ipv6CidrBlockAssociation":block}));
            }
            Err(Error::new(
                if kind == "vpc" {
                    "InvalidVpcCidrBlockAssociationID.NotFound"
                } else {
                    "InvalidSubnetCidrBlockAssociationID.NotFound"
                },
                "IPv6 CIDR association does not exist",
            ))
        }
    }
}

fn interface_addresses(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    use aws_mock::ec2_catalog::ipv6;
    reject_unsupported_interface_fields(input)?;
    let id = required(input, "NetworkInterfaceId")?;
    let mut interface = load(db, ctx, "network-interface", id)?;
    if interface["requesterManaged"] == true {
        return Err(Error::new(
            "OperationNotPermitted",
            "The network interface is managed by its requesting service",
        ));
    }
    let mut requested = values(input, "Ipv6Addresses")
        .iter()
        .map(|v| ipv6::address(v))
        .collect::<Result<Vec<_>, _>>()?;
    requested.sort();
    requested.dedup();
    let count = input["Ipv6AddressCount"]
        .as_str()
        .map(|v| {
            v.parse::<usize>()
                .map_err(|_| invalid("Invalid IPv6 address count"))
        })
        .transpose()?;
    let kind = if let Some(id) = interface["attachment"]["instanceId"].as_str() {
        let instance = load(db, ctx, "instance", id)?;
        aws_mock::ec2_catalog::types::get(text(&instance, "instanceType"))
    } else {
        None
    };
    let limit = kind.map_or(50, |kind| kind.ipv4 as usize);
    let mut response = json!({"networkInterfaceId":id});
    let mut prefixes = values(input, "Ipv6Prefix").into_iter().map(|value| {
        value.parse::<Ipv6Net>().ok().filter(|net| net.prefix_len() == 80)
            .map(|net| net.trunc().to_string()).ok_or_else(|| invalid("Expected an IPv6 /80 prefix"))
    }).collect::<Result<Vec<_>, _>>()?;
    let prefix_count = ipv6::prefix_count(input, !prefixes.is_empty())?;
    if !prefixes.is_empty() || prefix_count > 0 {
        prefixes.sort();
        prefixes.dedup();
        let mut held = interface["ipv6PrefixSet"].as_array().cloned().unwrap_or_default();
        if action == "AssignIpv6Addresses" {
            if kind.is_some_and(|kind| !kind.supports_prefix_delegation()) {
                return Err(invalid("Prefix delegation requires a Nitro instance type"));
            }
            prefixes.retain(|p| !held.iter().any(|entry| entry["ipv6Prefix"] == *p));
            let used = interface["ipv6AddressesSet"].as_array().map_or(0, Vec::len) + held.len();
            if used.saturating_add(prefixes.len()).saturating_add(prefix_count) > limit {
                return Err(Error::new("Ipv6AddressLimitExceeded", "Too many IPv6 addresses and prefixes"));
            }
            let subnet = load(db, ctx, "subnet", text(&interface, "subnetId"))?;
            let added = ipv6::allocate_prefixes(db, ctx, &subnet, &prefixes, prefix_count)?;
            held.extend(added.iter().map(|p| json!({"ipv6Prefix":p})));
            response["assignedIpv6PrefixSet"] = json!(added);
        } else {
            prefixes.retain(|p| held.iter().any(|entry| entry["ipv6Prefix"] == *p));
            held.retain(|entry| !prefixes.iter().any(|p| entry["ipv6Prefix"] == *p));
            response["unassignedIpv6PrefixSet"] = json!(prefixes);
        }
        interface["ipv6PrefixSet"] = json!(held);
        // The address allocator must see new prefixes within this same transaction.
        save(db, ctx, "network-interface", id, &interface)?;
        if requested.is_empty() && count.is_none() {
            addresses::sync_interface(db, ctx, &interface)?;
            return Ok(response);
        }
    }
    let prefix_slots = interface["ipv6PrefixSet"].as_array().map_or(0, Vec::len);
    let held = interface["ipv6AddressesSet"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Missing IPv6 address list"))?;
    let (key, changed) = if action == "AssignIpv6Addresses" {
        if requested.is_empty() && count.is_none() {
            return Err(Error::new(
                "MissingParameter",
                "Ipv6Addresses or Ipv6AddressCount is required",
            ));
        }
        if !requested.is_empty() && count.is_some() {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Specify IPv6 addresses or a count",
            ));
        }
        requested.retain(|ip| !held.iter().any(|a| a["ipv6Address"] == *ip));
        let total = held
            .len()
            .saturating_add(requested.len())
            .saturating_add(count.unwrap_or(0));
        if total.saturating_add(prefix_slots) > limit {
            return Err(Error::new(
                "Ipv6AddressLimitExceeded",
                "Too many IPv6 addresses on this interface",
            ));
        }
        let subnet = load(db, ctx, "subnet", text(&interface, "subnetId"))?;
        let changed = ipv6::allocate(db, ctx, &subnet, &requested, count.unwrap_or(0))?;
        interface["ipv6AddressesSet"]
            .as_array_mut()
            .expect("addresses")
            .extend(changed.iter().map(|ip| json!({"ipv6Address":ip})));
        ("assignedIpv6Addresses", changed)
    } else {
        if requested.is_empty() {
            return Err(Error::new("MissingParameter", "Ipv6Addresses is required"));
        }
        if held.iter().any(|address| {
            address["isPrimaryIpv6"] == true
                && requested.iter().any(|ip| address["ipv6Address"] == *ip)
        }) {
            return Err(invalid("The primary IPv6 address cannot be unassigned"));
        }
        let changed: Vec<_> = requested
            .into_iter()
            .filter(|ip| held.iter().any(|a| a["ipv6Address"] == *ip))
            .collect();
        held.retain(|a| !changed.iter().any(|ip| a["ipv6Address"] == *ip));
        ("unassignedIpv6Addresses", changed)
    };
    save(db, ctx, "network-interface", id, &interface)?;
    addresses::sync_interface(db, ctx, &interface)?;
    response[key] = json!(changed);
    Ok(response)
}
