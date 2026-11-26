use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "AllocateAddress"
            | "DescribeAddresses"
            | "DescribeAddressesAttribute"
            | "DisassociateAddress"
            | "ReleaseAddress"
    )
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "AllocateAddress" => {
            if input["Domain"].as_str().is_some_and(|v| v != "vpc") {
                return Err(invalid("Only VPC Elastic IP addresses are supported"));
            }
            for field in ["Address", "CustomerOwnedIpv4Pool", "IpamPoolId"] {
                if input.get(field).is_some() {
                    return Err(Error::unsupported(field));
                }
            }
            if input["PublicIpv4Pool"]
                .as_str()
                .is_some_and(|v| v != "amazon")
            {
                return Err(Error::unsupported("Custom public IPv4 pools"));
            }
            if input["NetworkBorderGroup"]
                .as_str()
                .is_some_and(|v| v != ctx.region)
            {
                return Err(Error::unsupported("Non-regional network border groups"));
            }
            // These are documentation addresses, never claims on real public IPs.
            let existing = list(db, ctx, "elastic-ip")?;
            let address = (1..=254)
                .map(|n| format!("203.0.113.{n}"))
                .find(|ip| !existing.iter().any(|a| a["publicIp"] == *ip))
                .ok_or_else(|| {
                    Error::new(
                        "AddressLimitExceeded",
                        "The local documentation address pool is exhausted",
                    )
                })?;
            let id = new_id("eipalloc");
            let mut allocation = json!({"allocationId":id,"publicIp":address,"domain":"vpc","publicIpv4Pool":"amazon","networkBorderGroup":ctx.region,"tagSet":tags(input,"elastic-ip")?});
            save(db, ctx, "elastic-ip", &id, &allocation)?;
            allocation
                .as_object_mut()
                .expect("address")
                .remove("tagSet");
            Ok(allocation)
        }
        "DisassociateAddress" => {
            let association = required(input, "AssociationId")?;
            let address = list(db, ctx, "elastic-ip")?
                .into_iter()
                .find(|a| a["associationId"] == association)
                .ok_or_else(|| {
                    Error::new(
                        "InvalidAssociationID.NotFound",
                        "Elastic IP association does not exist",
                    )
                })?;
            let interface = load(
                db,
                ctx,
                "network-interface",
                text(&address, "networkInterfaceId"),
            )?;
            if interface["requesterManaged"] == true {
                return Err(Error::new(
                    "OperationNotPermitted",
                    "The address is managed by its requesting service",
                ));
            }
            Err(Error::unsupported(
                "Disassociating unmanaged Elastic IP addresses",
            ))
        }
        "DescribeAddressesAttribute" => {
            if input["Attribute"]
                .as_str()
                .is_some_and(|v| v != "domain-name")
            {
                return Err(invalid("Unsupported address attribute"));
            }
            let addresses = selected(db, ctx, "elastic-ip", "AllocationId", input)?;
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
            if !(5..=1000).contains(&size) || offset > addresses.len() {
                return Err(invalid("Invalid pagination"));
            }
            let end = (offset + size).min(addresses.len());
            let mut result = json!({"addressSet":addresses[offset..end].iter().map(|a| json!({"allocationId":a["allocationId"],"publicIp":a["publicIp"]})).collect::<Vec<_>>()});
            if end < addresses.len() {
                result["nextToken"] = json!(end.to_string());
            }
            Ok(result)
        }
        "DescribeAddresses" => {
            let public = values(input, "PublicIp");
            let mut addresses = selected(db, ctx, "elastic-ip", "AllocationId", input)?;
            for ip in &public {
                if !list(db, ctx, "elastic-ip")?
                    .iter()
                    .any(|a| a["publicIp"] == *ip)
                {
                    return Err(Error::new(
                        "InvalidAddress.NotFound",
                        "The public IP address does not exist",
                    ));
                }
            }
            addresses.retain(|a| public.is_empty() || public.iter().any(|ip| a["publicIp"] == *ip));
            Ok(json!({"addressesSet":addresses}))
        }
        _ => {
            let id = required(input, "AllocationId")?;
            let address = load(db, ctx, "elastic-ip", id)?;
            if input["NetworkBorderGroup"]
                .as_str()
                .is_some_and(|v| address["networkBorderGroup"] != v)
            {
                return Err(invalid("Network border group does not match the address"));
            }
            if address.get("associationId").is_some() {
                return Err(Error::new(
                    "InvalidIPAddress.InUse",
                    "The address is associated with a network interface",
                ));
            }
            remove(db, ctx, "elastic-ip", id)?;
            Ok(json!({"return":true}))
        }
    }
}
