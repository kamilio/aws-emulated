use super::*;
use ipnet::Ipv6Net;
use std::{collections::HashSet, net::Ipv6Addr};

pub fn address(value: &str) -> Result<String, Error> {
    value
        .parse::<Ipv6Addr>()
        .map(|v| v.to_string())
        .map_err(|_| invalid("Invalid IPv6 address"))
}

/// Select a permanent primary IPv6 address from the interface's GUA addresses.
pub fn apply_primary_ipv6(
    interface: &mut Value,
    enable: Option<bool>,
    explicit_primary: Option<&str>,
) -> Result<(), Error> {
    let addresses = interface["ipv6AddressesSet"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Missing IPv6 address list"))?;
    let current = addresses.iter().position(|a| a["isPrimaryIpv6"] == true);
    if enable == Some(false) {
        if current.is_some() || explicit_primary.is_some() {
            return Err(invalid("Primary IPv6 cannot be disabled"));
        }
        return Ok(());
    }
    if enable != Some(true) && explicit_primary.is_none() {
        return Ok(());
    }
    let selected = if let Some(primary) = explicit_primary {
        addresses.iter().position(|a| a["ipv6Address"] == primary)
    } else {
        current.or_else(|| {
            addresses
                .iter()
                .position(|a| is_gua(text(a, "ipv6Address")))
        })
    }
    .ok_or_else(|| invalid("A global unicast IPv6 address is required for primary IPv6"))?;
    if !is_gua(text(&addresses[selected], "ipv6Address")) {
        return Err(invalid("Primary IPv6 must be a global unicast address"));
    }
    if current.is_some_and(|current| current != selected) {
        return Err(invalid("The primary IPv6 address cannot be changed"));
    }
    for (index, address) in addresses.iter_mut().enumerate() {
        address["isPrimaryIpv6"] = json!(index == selected);
    }
    Ok(())
}

pub fn refresh_primary_ipv6(instance: &mut Value) {
    let primary = instance["networkInterfaceSet"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|interface| interface["attachment"]["deviceIndex"] == 0)
        .and_then(|interface| interface["ipv6AddressesSet"].as_array())
        .and_then(|addresses| {
            addresses
                .iter()
                .find(|address| address["isPrimaryIpv6"] == true)
        })
        .and_then(|address| address.get("ipv6Address"))
        .cloned();
    if let Some(primary) = primary {
        instance["ipv6Address"] = primary;
    } else if let Some(instance) = instance.as_object_mut() {
        instance.remove("ipv6Address");
    }
}

fn is_gua(address: &str) -> bool {
    address
        .parse::<Ipv6Addr>()
        .is_ok_and(|address| address.segments()[0] & 0xe000 == 0x2000)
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
    let mut delegated = Vec::new();
    for interface in list(db, ctx, "network-interface")?
        .iter()
        .filter(|i| i["subnetId"] == subnet["subnetId"])
    {
        for prefix in interface["ipv6PrefixSet"].as_array().into_iter().flatten() {
            delegated.push(
                text(prefix, "ipv6Prefix")
                    .parse::<Ipv6Net>()
                    .map_err(|_| Error::internal("Invalid stored IPv6 prefix"))?,
            );
        }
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
        if delegated.iter().any(|prefix| prefix.contains(&ip)) || !used.insert(ip) {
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
        if let Some(prefix) = delegated.iter().find(|prefix| prefix.contains(&ip)) {
            let Some(next) = u128::from(prefix.broadcast()).checked_add(1) else {
                break;
            };
            number = next;
            continue;
        }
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

pub fn prefix_count(input: &Value, explicit: bool) -> Result<usize, Error> {
    let Some(count) = input["Ipv6PrefixCount"].as_str() else {
        return Ok(0);
    };
    if explicit {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify IPv6 prefixes or a count",
        ));
    }
    count
        .parse()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid("Invalid IPv6 prefix count"))
}

/// Allocate /80 prefixes by jumping over occupied ranges, without walking IPv6 hosts.
pub fn allocate_prefixes(
    db: &Connection,
    ctx: &Context,
    subnet: &Value,
    requested: &[String],
    count: usize,
) -> Result<Vec<String>, Error> {
    if requested.len().saturating_add(count) > 50 {
        return Err(Error::new(
            "Ipv6AddressLimitExceeded",
            "Too many IPv6 prefixes",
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
    // Each integer represents one /80, so even a large reservation is one interval.
    let first = (u128::from(range.network()) >> 48) + 1;
    let last = (u128::from(range.broadcast()) >> 48).saturating_sub(1);
    let mut occupied = Vec::new();
    for interface in list(db, ctx, "network-interface")?
        .iter()
        .filter(|interface| interface["subnetId"] == subnet["subnetId"])
    {
        for address in interface["ipv6AddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let address = text(address, "ipv6Address")
                .parse::<Ipv6Addr>()
                .map_err(|_| Error::internal("Invalid stored IPv6 address"))?;
            let block = u128::from(address) >> 48;
            occupied.push((block, block));
        }
        for prefix in interface["ipv6PrefixSet"].as_array().into_iter().flatten() {
            let prefix = text(prefix, "ipv6Prefix")
                .parse::<Ipv6Net>()
                .map_err(|_| Error::internal("Invalid stored IPv6 prefix"))?;
            occupied.push((
                u128::from(prefix.network()) >> 48,
                u128::from(prefix.broadcast()) >> 48,
            ));
        }
    }
    let mut preferred = Vec::new();
    let mut has_reservation = false;
    let mut explicit = Vec::new();
    for (net, prefix) in subnet_reservations(db, ctx, text(subnet, "subnetId"))? {
        let ipnet::IpNet::V6(net) = net else { continue };
        let start = u128::from(net.network()) >> 48;
        let end = u128::from(net.broadcast()) >> 48;
        if prefix {
            has_reservation = true;
            if net.prefix_len() <= 80 {
                preferred.push((start.max(first), end.min(last)));
            } else {
                // A delegated prefix must fit completely within a prefix reservation.
                occupied.push((start, end));
            }
        } else {
            explicit.push((start, end));
            occupied.push((start, end));
        }
    }
    let mut result = Vec::new();
    for prefix in requested {
        let prefix = prefix
            .parse::<Ipv6Net>()
            .map_err(|_| invalid("Invalid IPv6 prefix"))?;
        let block = u128::from(prefix.network()) >> 48;
        if prefix.prefix_len() != 80 || !(first..=last).contains(&block) {
            return Err(invalid(
                "IPv6 prefix must be a usable /80 within the subnet",
            ));
        }
        let prefix = prefix.trunc().to_string();
        if result.contains(&prefix) {
            continue;
        }
        if explicit
            .iter()
            .any(|(start, end)| (*start..=*end).contains(&block))
        {
            return Err(invalid(
                "IPv6 prefix overlaps an explicit subnet reservation",
            ));
        }
        if occupied
            .iter()
            .any(|(start, end)| (*start..=*end).contains(&block))
        {
            return Err(Error::new(
                "InvalidIPAddress.InUse",
                "IPv6 prefix is already assigned or reserved",
            ));
        }
        occupied.push((block, block));
        result.push(prefix);
    }
    if !has_reservation {
        preferred.push((first, last));
    }
    preferred.sort_unstable();
    occupied.sort_unstable();
    let mut occupied = occupied.into_iter().peekable();
    let mut remaining = count;
    for (start, end) in preferred {
        let mut block = start;
        while remaining > 0 && block <= end {
            while occupied.peek().is_some_and(|(_, end)| *end < block) {
                occupied.next();
            }
            if let Some(&(start, end)) = occupied.peek()
                && start <= block
            {
                block = end + 1;
                continue;
            }
            let prefix = Ipv6Net::new(Ipv6Addr::from(block << 48), 80)
                .map_err(|_| Error::internal("Invalid IPv6 prefix length"))?;
            result.push(prefix.to_string());
            block += 1;
            remaining -= 1;
        }
        if remaining == 0 {
            break;
        }
    }
    if remaining != 0 {
        return Err(Error::new(
            "InsufficientFreeAddressesInSubnet",
            "No unused IPv6 prefixes remain",
        ));
    }
    Ok(result)
}
