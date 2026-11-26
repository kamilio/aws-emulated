use super::*;
use ipnet::IpNet;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateNetworkAcl"
            | "DeleteNetworkAcl"
            | "DescribeNetworkAcls"
            | "CreateNetworkAclEntry"
            | "ReplaceNetworkAclEntry"
            | "DeleteNetworkAclEntry"
            | "ReplaceNetworkAclAssociation"
    )
}

// The catalog keeps the original isDefault field, which subnet allocation also reads.
fn response(mut acl: Value) -> Value {
    let default = acl
        .as_object_mut()
        .expect("ACL")
        .remove("isDefault")
        .unwrap_or(json!(false));
    acl["default"] = default;
    let entries = acl["entrySet"].as_array_mut().expect("ACL entries");
    for egress in [false, true] {
        for (field, range) in [("cidrBlock", "0.0.0.0/0"), ("ipv6CidrBlock", "::/0")] {
            entries.push(json!({"ruleNumber":32767,"protocol":"-1","ruleAction":"deny","egress":egress,field:range}));
        }
    }
    entries.sort_by_key(|entry| (entry["egress"].as_bool(), entry["ruleNumber"].as_i64()));
    acl
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateNetworkAcl" => {
            let vpc = required(input, "VpcId")?;
            load(db, ctx, "vpc", vpc)?;
            let id = new_id("acl");
            let acl = json!({"networkAclId":id,"vpcId":vpc,"ownerId":ctx.account,"isDefault":false,"entrySet":[],"associationSet":[],"tagSet":tags(input,"network-acl")?});
            save(db, ctx, "network-acl", &id, &acl)?;
            Ok(json!({"networkAcl":response(acl)}))
        }
        "DescribeNetworkAcls" => Ok(
            json!({"networkAclSet":selected(db,ctx,"network-acl","NetworkAclId",input)?.into_iter().map(response).collect::<Vec<_>>()}),
        ),
        "DeleteNetworkAcl" => {
            let id = required(input, "NetworkAclId")?;
            let acl = load(db, ctx, "network-acl", id)?;
            if acl["isDefault"] == true {
                return Err(Error::new(
                    "CannotDelete",
                    "The default network ACL cannot be deleted",
                ));
            }
            if acl["associationSet"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "Network ACL is associated with a subnet",
                ));
            }
            remove(db, ctx, "network-acl", id)?;
            Ok(json!({"return":true}))
        }
        "ReplaceNetworkAclAssociation" => {
            let id = required(input, "NetworkAclId")?;
            let old = required(input, "AssociationId")?;
            let mut target = load(db, ctx, "network-acl", id)?;
            let mut source = list(db, ctx, "network-acl")?
                .into_iter()
                .find(|acl| {
                    acl["associationSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|a| a["networkAclAssociationId"] == old)
                })
                .ok_or_else(|| {
                    Error::new(
                        "InvalidAssociationID.NotFound",
                        "Network ACL association does not exist",
                    )
                })?;
            if source["vpcId"] != target["vpcId"] {
                return Err(invalid(
                    "Network ACL and subnet must belong to the same VPC",
                ));
            }
            let new = new_id("aclassoc");
            let associations = source["associationSet"]
                .as_array_mut()
                .expect("ACL associations");
            let index = associations
                .iter()
                .position(|a| a["networkAclAssociationId"] == old)
                .expect("association");
            let mut association = associations.remove(index);
            association["networkAclId"] = json!(id);
            association["networkAclAssociationId"] = json!(new);
            if source["networkAclId"] == id {
                target = source;
            } else {
                save(
                    db,
                    ctx,
                    "network-acl",
                    text(&source, "networkAclId"),
                    &source,
                )?;
            }
            target["associationSet"]
                .as_array_mut()
                .expect("ACL associations")
                .push(association);
            save(db, ctx, "network-acl", id, &target)?;
            Ok(json!({"newAssociationId":new}))
        }
        _ => {
            let id = required(input, "NetworkAclId")?;
            let mut acl = load(db, ctx, "network-acl", id)?;
            let number = integer(input, "RuleNumber", 1, 32766)?;
            let egress = boolean(input["Egress"].as_str().unwrap_or("false"))?;
            let entries = acl["entrySet"].as_array_mut().expect("ACL entries");
            let position = entries
                .iter()
                .position(|e| e["ruleNumber"] == number && e["egress"] == egress);
            if action == "CreateNetworkAclEntry" && position.is_some() {
                return Err(Error::new(
                    "NetworkAclEntryAlreadyExists",
                    "The network ACL entry already exists",
                ));
            }
            if action != "CreateNetworkAclEntry" && position.is_none() {
                return Err(Error::new(
                    "InvalidNetworkAclEntry.NotFound",
                    "The network ACL entry does not exist",
                ));
            }
            let entry = if action == "DeleteNetworkAclEntry" {
                None
            } else {
                Some(entry(input, number, egress)?)
            };
            if let Some(position) = position {
                entries.remove(position);
            }
            if let Some(entry) = entry {
                entries.push(entry);
            }
            save(db, ctx, "network-acl", id, &acl)?;
            Ok(json!({"return":true}))
        }
    }
}

fn integer(input: &Value, name: &str, min: i64, max: i64) -> Result<i64, Error> {
    required(input, name)?
        .parse::<i64>()
        .ok()
        .filter(|v| (min..=max).contains(v))
        .ok_or_else(|| invalid(&format!("{name} must be between {min} and {max}")))
}

fn entry(input: &Value, number: i64, egress: bool) -> Result<Value, Error> {
    let action = required(input, "RuleAction")?;
    if !matches!(action, "allow" | "deny") {
        return Err(invalid("RuleAction must be allow or deny"));
    }
    let (field, cidr) = match (input["CidrBlock"].as_str(), input["Ipv6CidrBlock"].as_str()) {
        (Some(cidr), None) => ("cidrBlock", cidr),
        (None, Some(cidr)) => ("ipv6CidrBlock", cidr),
        _ => return Err(invalid("Specify exactly one IPv4 or IPv6 CIDR")),
    };
    let network: IpNet = cidr
        .parse()
        .map_err(|_| invalid("Invalid network ACL CIDR"))?;
    if matches!(network, IpNet::V4(_)) != (field == "cidrBlock") {
        return Err(invalid("CIDR address family does not match the field"));
    }
    let protocol = match required(input, "Protocol")? {
        "tcp" => 6,
        "udp" => 17,
        "icmp" => 1,
        "icmpv6" => 58,
        value => value
            .parse::<i64>()
            .ok()
            .filter(|v| (-1..=255).contains(v))
            .ok_or_else(|| invalid("Invalid IP protocol"))?,
    };
    let mut entry = json!({"ruleNumber":number,"egress":egress,"ruleAction":action,"protocol":protocol.to_string(),field:network.trunc().to_string()});
    if matches!(protocol, 6 | 17) {
        let from = integer(input, "PortRange.From", 0, 65535)?;
        let to = integer(input, "PortRange.To", 0, 65535)?;
        if from > to {
            return Err(invalid("Port range start exceeds its end"));
        }
        entry["portRange"] = json!({"from":from,"to":to});
    } else if matches!(protocol, 1 | 58) {
        let kind = integer(input, "Icmp.Type", -1, 255)?;
        let code = integer(input, "Icmp.Code", -1, 255)?;
        if kind == -1 && code != -1 {
            return Err(invalid("All ICMP types require all ICMP codes"));
        }
        entry["icmpTypeCode"] = json!({"type":kind,"code":code});
    }
    Ok(entry)
}
