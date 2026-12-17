use super::*;
use ipnet::Ipv6Net;
use std::{collections::HashSet, net::Ipv6Addr};

pub fn address(value: &str) -> Result<String, Error> {
    value
        .parse::<Ipv6Addr>()
        .map(|v| v.to_string())
        .map_err(|_| invalid("Invalid IPv6 address"))
}

/// Allocate from an associated IPv6 CIDR without enumerating its address space.
/// The enclosing EC2 transaction serializes uniqueness checks and interface writes.
pub fn allocate(
    db: &Connection,
    ctx: &Context,
    subnet: &Value,
    requested: &[String],
    count: usize,
) -> Result<Vec<String>, Error> {
    if requested.len().saturating_add(count) > 50 {
        return Err(Error::new(
            "Ipv6AddressLimitExceeded",
            "At most 50 IPv6 addresses may be assigned per interface",
        ));
    }
    if requested.is_empty() && count == 0 {
        return Ok(vec![]);
    }
    let range = subnet["ipv6CidrBlockAssociationSet"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|a| a["ipv6CidrBlockState"]["state"] == "associated")
        .and_then(|a| text(a, "ipv6CidrBlock").parse::<Ipv6Net>().ok())
        .ok_or_else(|| invalid("Subnet has no associated IPv6 CIDR"))?;
    let first = u128::from(range.network()) + 4;
    let last = u128::from(range.broadcast()) - 1;
    let mut used = HashSet::new();
    for interface in list(db, ctx, "network-interface")?
        .iter()
        .filter(|i| i["subnetId"] == subnet["subnetId"])
    {
        for ip in interface["ipv6AddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
        {
            used.insert(
                text(ip, "ipv6Address")
                    .parse::<Ipv6Addr>()
                    .map_err(|_| Error::internal("Invalid stored IPv6 address"))?,
            );
        }
    }
    let reserved = subnet_reservations(db, ctx, text(subnet, "subnetId"))?;
    let mut result = Vec::new();
    for ip in requested {
        let ip = ip
            .parse::<Ipv6Addr>()
            .map_err(|_| invalid("Invalid IPv6 address"))?;
        if !(first..=last).contains(&u128::from(ip)) {
            return Err(invalid("IPv6 address is reserved or outside the subnet"));
        }
        if reserved
            .iter()
            .any(|(net, prefix)| *prefix && net.contains(&std::net::IpAddr::V6(ip)))
        {
            return Err(invalid("Address is reserved for prefix delegation"));
        }
        if result.contains(&ip.to_string()) {
            continue;
        }
        if !used.insert(ip) {
            return Err(Error::new(
                "InvalidIPAddress.InUse",
                "IPv6 address is already assigned",
            ));
        }
        result.push(ip.to_string());
    }
    let mut remaining = count;
    let mut number = first;
    while remaining > 0 && number <= last {
        let ip = Ipv6Addr::from(number);
        // Skip whole reserved prefixes, including very large IPv6 ranges.
        if let Some((net, _)) = reserved
            .iter()
            .find(|(net, _)| net.contains(&std::net::IpAddr::V6(ip)))
        {
            let std::net::IpAddr::V6(end) = net.broadcast() else {
                unreachable!()
            };
            number = u128::from(end).saturating_add(1);
            continue;
        }
        number += 1;
        if used.insert(ip) {
            result.push(ip.to_string());
            remaining -= 1;
        }
    }
    if remaining != 0 {
        return Err(Error::new(
            "InsufficientFreeAddressesInSubnet",
            "No unused IPv6 addresses remain",
        ));
    }
    Ok(result)
}
