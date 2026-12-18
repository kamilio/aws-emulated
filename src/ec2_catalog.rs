//! Shared persistent EC2 resource and network address operations.
#[cfg(feature = "ec2")]
pub mod resolver;
pub mod ipv6;
pub mod eks;
pub mod eks_workers;
#[cfg(feature = "ec2")]
pub mod eks_compute;
pub mod types;
use crate::{Context, Error};
use ipnet::Ipv4Net;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

pub fn create_interface(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    reject_unsupported_interface_fields(input)?;
    let tracking = connection_tracking(&Value::Null, input)?;
    let subnet_id = required(input, "SubnetId")?;
    let subnet = load(db, ctx, "subnet", subnet_id)?;
    let groups = interface_groups(
        db,
        ctx,
        text(&subnet, "vpcId"),
        values(input, "SecurityGroupId"),
    )?;
    let mut addresses = indexed(input, "PrivateIpAddresses");
    if let Some(primary) = input.get("PrivateIpAddress") {
        addresses.insert(0, json!({"PrivateIpAddress":primary,"Primary":"true"}));
    }
    let primary_count = addresses
        .iter()
        .filter(|a| text(a, "Primary") == "true")
        .count();
    if primary_count > 1 {
        return Err(invalid("Only one address can be primary"));
    }
    let requested = addresses
        .iter()
        .map(|a| required(a, "PrivateIpAddress").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let secondary = input["SecondaryPrivateIpAddressCount"]
        .as_str()
        .unwrap_or("0")
        .parse::<usize>()
        .map_err(|_| invalid("Invalid secondary address count"))?;
    if secondary > 0 && addresses.len() > primary_count {
        return Err(invalid(
            "Specify secondary addresses or a secondary address count",
        ));
    }
    let ipv4_prefixes = indexed(input, "Ipv4Prefix")
        .iter()
        .map(|entry| required(entry, "Ipv4Prefix").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let ipv4_count = ipv4_prefix_count(input, !ipv4_prefixes.is_empty())?;
    let ipv4_delegated = !ipv4_prefixes.is_empty() || ipv4_count > 0;
    if ipv4_delegated && (input.get("SecondaryPrivateIpAddressCount").is_some() || !addresses.is_empty()) {
        return Err(Error::new("InvalidParameterCombination",
            "Specify IPv4 addresses or prefixes when creating an interface"));
    }
    let ipv4_blocks = allocate_ipv4_prefixes(db, ctx, &subnet, &ipv4_prefixes, ipv4_count, &[])?;
    let mut ips = allocate_ips_excluding_prefixes(
        db,
        ctx,
        &subnet,
        &requested,
        secondary
            .checked_add(usize::from(primary_count == 0))
            .ok_or_else(|| invalid("Invalid secondary address count"))?,
        &ipv4_blocks,
    )?;
    let primary = addresses
        .iter()
        .find(|a| text(a, "Primary") == "true")
        .map(|a| text(a, "PrivateIpAddress").to_owned())
        .unwrap_or_else(|| ips[requested.len()].clone());
    ips.sort_by_key(|ip| ip != &primary);
    let mut primary_ipv6 = None;
    let requested_ipv6 = indexed(input, "Ipv6Addresses")
        .into_iter()
        .chain(indexed(input, "Ipv6Address"))
        .map(|v| {
            let address = ipv6::address(required(&v, "Ipv6Address")?)?;
            if v["IsPrimaryIpv6"]
                .as_str()
                .map(boolean)
                .transpose()?
                .unwrap_or(false)
            {
                if primary_ipv6.replace(address.clone()).is_some() {
                    return Err(invalid("Only one IPv6 address can be primary"));
                }
            }
            Ok(address)
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let enable_primary_ipv6 = input["EnablePrimaryIpv6"]
        .as_str()
        .map(boolean)
        .transpose()?;
    let count = input["Ipv6AddressCount"]
        .as_str()
        .map(|v| {
            v.parse::<usize>()
                .map_err(|_| invalid("Invalid IPv6 address count"))
        })
        .transpose()?;
    if count.is_some() && !requested_ipv6.is_empty() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify IPv6 addresses or an IPv6 address count",
        ));
    }
    let prefixes = indexed(input, "Ipv6Prefix")
        .iter()
        .map(|entry| required(entry, "Ipv6Prefix").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let prefix_count = ipv6::prefix_count(input, !prefixes.is_empty())?;
    let delegated = !prefixes.is_empty() || prefix_count > 0;
    if delegated && (count.is_some() || !requested_ipv6.is_empty()) {
        return Err(Error::new("InvalidParameterCombination",
            "Specify IPv6 addresses or prefixes when creating an interface"));
    }
    let count = count.unwrap_or(usize::from(
        !delegated && requested_ipv6.is_empty() && subnet["assignIpv6AddressOnCreation"] == true,
    ));
    let ipv6 = ipv6::allocate(db, ctx, &subnet, &requested_ipv6, count)?;
    let id = new_id("eni");
    let mut interface = json!({"networkInterfaceId":id,"connectionTrackingConfiguration":tracking,"subnetId":subnet_id,"vpcId":subnet["vpcId"],"availabilityZone":subnet["availabilityZone"],"ownerId":ctx.account,"requesterManaged":false,"status":"available","description":input["Description"].as_str().unwrap_or_default(),"interfaceType":"interface","macAddress":format!("02:00:{}:{}:{}:{}",&id[4..6],&id[6..8],&id[8..10],&id[10..12]),"privateIpAddress":primary,"privateDnsName":private_dns(&primary,&ctx.region),"sourceDestCheck":true,"groupSet":groups,"privateIpAddressesSet":ips.iter().map(|ip| json!({"privateIpAddress":ip,"privateDnsName":private_dns(ip,&ctx.region),"primary":ip==&primary})).collect::<Vec<_>>(),"ipv6AddressesSet":ipv6.iter().map(|ip|json!({"ipv6Address":ip})).collect::<Vec<_>>(),"tagSet":tags(input,"network-interface")?});
    if ipv4_delegated {
        interface["ipv4PrefixSet"] = json!(ipv4_blocks.iter().map(|p| json!({"ipv4Prefix":p})).collect::<Vec<_>>());
    }
    if delegated {
        let blocks = ipv6::allocate_prefixes(db, ctx, &subnet, &prefixes, prefix_count)?;
        interface["ipv6PrefixSet"] = json!(blocks.iter().map(|p| json!({"ipv6Prefix":p})).collect::<Vec<_>>());
    }
    ipv6::apply_primary_ipv6(&mut interface, enable_primary_ipv6, primary_ipv6.as_deref())?;
    if let Some(arn) = subnet.get("outpostArn") {
        interface["outpostArn"] = arn.clone();
    }
    save(db, ctx, "network-interface", &id, &interface)?;
    update_subnet_capacity(db, ctx, subnet_id)?;
    Ok(interface)
}

/// Merge a Query timeout specification with the interface's current settings.
pub fn connection_tracking(current: &Value, input: &Value) -> Result<Value, Error> {
    let mut result = json!({});
    let fields = [
        (
            "TcpEstablishedTimeout",
            "tcpEstablishedTimeout",
            60,
            432000,
            432000,
        ),
        ("UdpTimeout", "udpTimeout", 30, 60, 30),
        ("UdpStreamTimeout", "udpStreamTimeout", 60, 180, 180),
    ];
    for key in input.as_object().into_iter().flatten().map(|(key, _)| key) {
        if key.starts_with("ConnectionTracking")
            && !fields
                .iter()
                .any(|(request, ..)| key == &format!("ConnectionTrackingSpecification.{request}"))
        {
            return Err(invalid("Invalid connection tracking specification"));
        }
    }
    for (request, response, min, max, default) in fields {
        let key = format!("ConnectionTrackingSpecification.{request}");
        let value = if let Some(value) = input.get(&key) {
            value
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|value| (min..=max).contains(value))
                .ok_or_else(|| {
                    invalid(&format!(
                        "{request} must be between {min} and {max} seconds"
                    ))
                })?
        } else {
            current[response].as_u64().unwrap_or(default)
        };
        result[response] = json!(value);
    }
    Ok(result)
}

pub fn reject_unsupported_interface_fields(input: &Value) -> Result<(), Error> {
    for key in input.as_object().into_iter().flatten().map(|(key, _)| key) {
        if [
            "Attachment.",
            "AssociatePublicIpAddress",
            "AssociatedSubnetId",
            "EnaSrd",
            "Operator.",
            "PrimaryIpv6",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
        {
            return Err(Error::unsupported(key));
        }
    }
    if input["InterfaceType"]
        .as_str()
        .is_some_and(|kind| kind != "interface")
    {
        return Err(Error::unsupported("Network interface type"));
    }
    Ok(())
}

pub fn private_dns_suffix(region: &str) -> String {
    if region == "us-east-1" {
        "ec2.internal".into()
    } else {
        format!("{region}.compute.internal")
    }
}

pub fn private_dns(ip: &str, region: &str) -> String {
    format!("ip-{}.{}", ip.replace('.', "-"), private_dns_suffix(region))
}

pub fn public_dns(ip: &str, region: &str) -> String {
    if ip.parse::<std::net::Ipv4Addr>().is_err() {
        return String::new();
    }
    let suffix = if region == "us-east-1" {
        "compute-1.amazonaws.com".to_owned()
    } else {
        format!(
            "{region}.compute.amazonaws.com{}",
            if region.starts_with("cn-") { ".cn" } else { "" }
        )
    };
    format!("ec2-{}.{}", ip.replace('.', "-"), suffix)
}

pub(crate) fn dns_enabled(
    db: &Connection,
    account: &str,
    region: &str,
    vpc: &str,
) -> Result<bool, Error> {
    let attrs: Option<String> = db.query_row(
        "SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc' AND id=?3",
        params![account, region, vpc], |r| r.get(0),
    ).optional()?;
    let attrs: Value = attrs
        .map(|s| serde_json::from_str(&s))
        .transpose()?
        .unwrap_or(Value::Null);
    Ok(attrs["enableDnsSupport"] == true && attrs["enableDnsHostnames"] == true)
}

// Read current VPC flags so existing instances change without being recreated.
pub fn refresh_dns(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    value: &mut Value,
) -> Result<(), Error> {
    if !matches!(kind, "instance" | "network-interface") {
        return Ok(());
    }
    let enabled = dns_enabled(db, &ctx.account, &ctx.region, text(value, "vpcId"))?;
    if kind == "instance" {
        value["dnsName"] = json!(
            if enabled && value["instanceState"]["name"] != "terminated" {
                public_dns(text(value, "ipAddress"), &ctx.region)
            } else {
                String::new()
            }
        );
        for interface in value["networkInterfaceSet"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            refresh_dns(db, ctx, "network-interface", interface)?;
        }
    } else {
        if value["association"].is_object() {
            value["association"]["publicDnsName"] = json!(if enabled {
                public_dns(text(&value["association"], "publicIp"), &ctx.region)
            } else {
                String::new()
            });
        }
        for ip in value["privateIpAddressesSet"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            if ip["association"].is_object() {
                ip["association"]["publicDnsName"] = json!(if enabled {
                    public_dns(text(&ip["association"], "publicIp"), &ctx.region)
                } else {
                    String::new()
                });
            }
        }
    }
    Ok(())
}

pub fn interface_groups(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
    mut ids: Vec<String>,
) -> Result<Value, Error> {
    if ids.is_empty() {
        let default = list(db, ctx, "security-group")?
            .into_iter()
            .find(|g| g["vpcId"] == vpc && g["groupName"] == "default")
            .ok_or_else(|| Error::internal("VPC has no default security group"))?;
        ids.push(text(&default, "groupId").to_owned());
    }
    ids.sort();
    ids.dedup();
    let mut groups = vec![];
    for id in ids {
        let group = load(db, ctx, "security-group", &id)?;
        if group["vpcId"] != vpc {
            return Err(invalid(
                "Security group and interface must belong to the same VPC",
            ));
        }
        groups.push(json!({"groupId":id,"groupName":group["groupName"]}));
    }
    Ok(json!(groups))
}

pub fn subnet_reservations(
    db: &Connection,
    ctx: &Context,
    id: &str,
) -> Result<Vec<(ipnet::IpNet, bool)>, Error> {
    let mut query = db.prepare("SELECT json_extract(document,'$.cidr'),json_extract(document,'$.reservationType')='prefix'
        FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='subnet-cidr-reservation' AND json_extract(document,'$.subnetId')=?3")?;
    query
        .query_map(params![ctx.account, ctx.region, id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })?
        .map(|row| {
            let (cidr, prefix) = row?;
            Ok((
                cidr.parse()
                    .map_err(|_| Error::internal("Invalid stored subnet reservation"))?,
                prefix,
            ))
        })
        .collect()
}

pub fn allocate_ips(
    db: &Connection,
    ctx: &Context,
    subnet: &Value,
    requested: &[String],
    count: usize,
) -> Result<Vec<String>, Error> {
    allocate_ips_excluding_prefixes(db, ctx, subnet, requested, count, &[])
}

pub fn allocate_ips_excluding_prefixes(
    db: &Connection,
    ctx: &Context,
    subnet: &Value,
    requested: &[String],
    count: usize,
    excluded_prefixes: &[String],
) -> Result<Vec<String>, Error> {
    let range = cidr(text(subnet, "cidrBlock"))?;
    let reserved = subnet_reservations(db, ctx, text(subnet, "subnetId"))?;
    let first = u32::from(range.network()) + 4;
    let last = u32::from(range.broadcast()) - 1;
    let mut used = std::collections::HashSet::new();
    let mut delegated = excluded_prefixes.iter()
        .map(|prefix| prefix.parse::<Ipv4Net>()
            .map_err(|_| Error::internal("Invalid IPv4 prefix")))
        .collect::<Result<Vec<_>, _>>()?;
    for interface in list(db, ctx, "network-interface")? {
        if interface["subnetId"] == subnet["subnetId"] {
            for prefix in interface["ipv4PrefixSet"].as_array().into_iter().flatten() {
                delegated.push(text(prefix, "ipv4Prefix").parse::<Ipv4Net>()
                    .map_err(|_| Error::internal("Invalid stored IPv4 prefix"))?);
            }
            for address in interface["privateIpAddressesSet"]
                .as_array()
                .into_iter()
                .flatten()
            {
                used.insert(
                    text(address, "privateIpAddress")
                        .parse::<std::net::Ipv4Addr>()
                        .map_err(|_| Error::internal("Invalid stored IP address"))?,
                );
            }
        }
    }
    let mut assigned = vec![];
    for ip in requested {
        let address = ip
            .parse::<std::net::Ipv4Addr>()
            .map_err(|_| invalid("Invalid IPv4 address"))?;
        if !(first..=last).contains(&u32::from(address)) {
            return Err(invalid("Address is reserved or outside the subnet"));
        }
        if reserved
            .iter()
            .any(|(net, prefix)| *prefix && net.contains(&std::net::IpAddr::V4(address)))
        {
            return Err(invalid("Address is reserved for prefix delegation"));
        }
        if delegated.iter().any(|net| net.contains(&address)) || !used.insert(address) {
            return Err(Error::new(
                "InvalidIPAddress.InUse",
                "Private IP address is already in use",
            ));
        }
        assigned.push(address.to_string());
    }
    if count > (last - first + 1) as usize - used.len() {
        return Err(Error::new(
            "InsufficientFreeAddressesInSubnet",
            "Subnet has too few available addresses",
        ));
    }
    let mut remaining = count;
    let mut number = first;
    while remaining > 0 && number <= last {
        let address = std::net::Ipv4Addr::from(number);
        if let Some((ipnet::IpNet::V4(net), _)) = reserved
            .iter()
            .find(|(net, _)| net.contains(&std::net::IpAddr::V4(address)))
        {
            number = u32::from(net.broadcast()).saturating_add(1);
            continue;
        }
        if let Some(net) = delegated.iter().find(|net| net.contains(&address)) {
            number = u32::from(net.broadcast()).saturating_add(1);
            continue;
        }
        number += 1;
        if used.insert(address) {
            assigned.push(address.to_string());
            remaining -= 1;
        }
    }
    if remaining != 0 {
        return Err(Error::new(
            "InsufficientFreeAddressesInSubnet",
            "Subnet has too few unreserved addresses",
        ));
    }
    Ok(assigned)
}

pub fn ipv4_prefix_count(input: &Value, explicit: bool) -> Result<usize, Error> {
    let Some(count) = input["Ipv4PrefixCount"].as_str() else {
        return Ok(0);
    };
    if explicit {
        return Err(Error::new("InvalidParameterCombination", "Specify IPv4 prefixes or a count"));
    }
    count.parse().ok().filter(|n| *n > 0)
        .ok_or_else(|| invalid("Invalid IPv4 prefix count"))
}

pub fn allocate_ipv4_prefixes(
    db: &Connection,
    ctx: &Context,
    subnet: &Value,
    requested: &[String],
    count: usize,
    additional_ips: &[String],
) -> Result<Vec<String>, Error> {
    if requested.len().saturating_add(count) >= 50 {
        return Err(Error::new("PrivateIpAddressLimitExceeded", "Too many IPv4 prefixes"));
    }
    if requested.is_empty() && count == 0 {
        return Ok(vec![]);
    }
    let range = cidr(text(subnet, "cidrBlock"))?;
    // Skip the /28 blocks containing the subnet's reserved first and last addresses.
    let first = (u32::from(range.network()) >> 4) + 1;
    let last = (u32::from(range.broadcast()) >> 4).saturating_sub(1);
    let mut occupied = std::collections::HashSet::new();
    for ip in additional_ips {
        let ip = ip.parse::<std::net::Ipv4Addr>()
            .map_err(|_| Error::internal("Invalid IPv4 address"))?;
        occupied.insert(u32::from(ip) >> 4);
    }
    for interface in list(db, ctx, "network-interface")?
        .iter().filter(|eni| eni["subnetId"] == subnet["subnetId"])
    {
        for address in interface["privateIpAddressesSet"].as_array().into_iter().flatten() {
            let ip = text(address, "privateIpAddress").parse::<std::net::Ipv4Addr>()
                .map_err(|_| Error::internal("Invalid stored IP address"))?;
            occupied.insert(u32::from(ip) >> 4);
        }
        for prefix in interface["ipv4PrefixSet"].as_array().into_iter().flatten() {
            let net = text(prefix, "ipv4Prefix").parse::<Ipv4Net>()
                .map_err(|_| Error::internal("Invalid stored IPv4 prefix"))?;
            occupied.extend((u32::from(net.network()) >> 4)..=(u32::from(net.broadcast()) >> 4));
        }
    }
    let mut preferred = Vec::new();
    let mut explicit = Vec::new();
    let mut has_reservation = false;
    for (net, prefix) in subnet_reservations(db, ctx, text(subnet, "subnetId"))? {
        let ipnet::IpNet::V4(net) = net else { continue };
        let start = u32::from(net.network()) >> 4;
        let end = u32::from(net.broadcast()) >> 4;
        if prefix {
            has_reservation = true;
            if net.prefix_len() <= 28 {
                preferred.push((start.max(first), end.min(last)));
            } else {
                occupied.extend(start..=end);
            }
        } else {
            explicit.push((start, end));
            occupied.extend(start..=end);
        }
    }
    let mut result = Vec::new();
    for prefix in requested {
        let net = prefix.parse::<Ipv4Net>().map_err(|_| invalid("Invalid IPv4 prefix"))?;
        let block = u32::from(net.network()) >> 4;
        if net.prefix_len() != 28 || !(first..=last).contains(&block) {
            return Err(invalid("IPv4 prefix must be a usable /28 within the subnet"));
        }
        let prefix = net.trunc().to_string();
        if result.contains(&prefix) {
            continue;
        }
        if explicit.iter().any(|(start, end)| (*start..=*end).contains(&block)) {
            return Err(invalid("IPv4 prefix overlaps an explicit subnet reservation"));
        }
        if !occupied.insert(block) {
            return Err(Error::new("InvalidIPAddress.InUse", "IPv4 prefix is already assigned or reserved"));
        }
        result.push(prefix);
    }
    if !has_reservation {
        preferred.push((first, last));
    }
    preferred.sort_unstable();
    let mut remaining = count;
    for (start, end) in preferred {
        for block in start..=end {
            if remaining == 0 {
                break;
            }
            if occupied.insert(block) {
                let prefix = Ipv4Net::new(std::net::Ipv4Addr::from(block << 4), 28)
                    .map_err(|_| Error::internal("Invalid IPv4 prefix length"))?;
                result.push(prefix.to_string());
                remaining -= 1;
            }
        }
        if remaining == 0 {
            break;
        }
    }
    if remaining != 0 {
        return Err(Error::new("InsufficientFreeAddressesInSubnet", "No unused IPv4 prefixes remain"));
    }
    Ok(result)
}

pub fn update_subnet_capacity(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    let mut subnet = load(db, ctx, "subnet", id)?;
    let range = cidr(text(&subnet, "cidrBlock"))?;
    let first = u32::from(range.network()) + 4;
    let last = u32::from(range.broadcast()) - 1;
    let mut occupied = Vec::new();
    for (net, prefix) in subnet_reservations(db, ctx, id)? {
        if let (ipnet::IpNet::V4(net), true) = (net, prefix) {
            occupied.push((first.max(u32::from(net.network())), last.min(u32::from(net.broadcast()))));
        }
    }
    for eni in list(db, ctx, "network-interface")?
        .iter()
        .filter(|eni| eni["subnetId"] == id)
    {
        for prefix in eni["ipv4PrefixSet"].as_array().into_iter().flatten() {
            let net = text(prefix, "ipv4Prefix").parse::<Ipv4Net>()
                .map_err(|_| Error::internal("Invalid stored IPv4 prefix"))?;
            occupied.push((first.max(u32::from(net.network())), last.min(u32::from(net.broadcast()))));
        }
        for item in eni["privateIpAddressesSet"].as_array().into_iter().flatten() {
            let ip = text(item, "privateIpAddress").parse::<std::net::Ipv4Addr>()
                .map_err(|_| Error::internal("Invalid stored IP address"))?;
            if (first..=last).contains(&u32::from(ip)) {
                occupied.push((u32::from(ip), u32::from(ip)));
            }
        }
    }
    occupied.sort_unstable();
    let mut available = last - first + 1;
    let mut next = first;
    for (start, end) in occupied {
        let start = start.max(next);
        if start <= end {
            available -= end - start + 1;
            next = end + 1;
        }
    }
    subnet["availableIpAddressCount"] = json!(available);
    save(db, ctx, "subnet", id, &subnet)
}

pub fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}
pub fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    let value = text(input, name);
    if value.is_empty() {
        Err(Error::new(
            "MissingParameter",
            format!("{name} is required"),
        ))
    } else {
        Ok(value)
    }
}
pub fn invalid(message: &str) -> Error {
    Error::new("InvalidParameterValue", message)
}
pub fn boolean(value: &str) -> Result<bool, Error> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid("Expected true or false")),
    }
}
pub fn new_id(prefix: &str) -> String {
    format!(
        "{}-{}",
        prefix,
        &uuid::Uuid::new_v4().simple().to_string()[..17]
    )
}
pub fn cidr(value: &str) -> Result<Ipv4Net, Error> {
    let range = value
        .parse::<Ipv4Net>()
        .map_err(|_| invalid("Invalid IPv4 CIDR block"))?
        .trunc();
    if !(16..=28).contains(&range.prefix_len()) {
        return Err(invalid("CIDR prefix length must be between 16 and 28"));
    }
    Ok(range)
}
pub fn values(input: &Value, prefix: &str) -> Vec<String> {
    input
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(k, _)| k.starts_with(&format!("{prefix}.")))
        .filter_map(|(_, v)| v.as_str().map(str::to_owned))
        .collect()
}
pub fn indexed(input: &Value, prefix: &str) -> Vec<Value> {
    let mut records: BTreeMap<usize, serde_json::Map<String, Value>> = BTreeMap::new();
    for (key, value) in input.as_object().into_iter().flatten() {
        if let Some((index, field)) = key
            .strip_prefix(&format!("{prefix}."))
            .and_then(|k| k.split_once('.'))
            && let Ok(index) = index.parse()
        {
            records
                .entry(index)
                .or_default()
                .insert(field.into(), value.clone());
        }
    }
    records.into_values().map(Value::Object).collect()
}
pub fn tags(input: &Value, kind: &str) -> Result<Value, Error> {
    let mut tags = vec![];
    for spec in indexed(input, "TagSpecification") {
        if text(&spec, "ResourceType") == kind {
            for tag in indexed(&spec, "Tag") {
                let key = required(&tag, "Key")?;
                let value = tag["Value"].as_str().unwrap_or_default();
                validate_user_tag(key, value)?;
                tags.push(json!({"key":key,"value":value}));
            }
        }
    }
    validate_tag_limit(&tags)?;
    Ok(json!(tags))
}

pub fn validate_user_tag(key: &str, value: &str) -> Result<(), Error> {
    if key.to_ascii_lowercase().starts_with("aws:") {
        return Err(invalid("The aws: tag prefix is reserved"));
    }
    if key.chars().count() > 128 || value.chars().count() > 256 {
        return Err(invalid("Tag keys must not exceed 128 Unicode characters and values must not exceed 256"));
    }
    Ok(())
}

pub fn validate_tag_limit(tags: &[Value]) -> Result<(), Error> {
    let keys = tags.iter().map(|tag| text(tag, "key"))
        .filter(|key| !key.to_ascii_lowercase().starts_with("aws:"))
        .collect::<std::collections::BTreeSet<_>>();
    if keys.len() > 50 {
        return Err(Error::new("TagLimitExceeded", "A resource can have at most 50 user-defined tags"));
    }
    Ok(())
}

pub fn check_eks_dependency(
    db: &Connection,
    ctx: &Context,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let workers: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ec2_eks_compute')", [], |r|r.get(0))?;
    if workers && db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_eks_compute WHERE account=?1 AND region=?2 AND released=0 AND ((?3='subnetIds' AND EXISTS(SELECT 1 FROM json_each(request,'$.subnets') WHERE value=?4)) OR (?3='securityGroupIds' AND json_extract(response,'$.clusterGroup')=?4)))",params![ctx.account,ctx.region,field,id],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("DependencyViolation", "An independent EKS worker group uses this resource"));
    }
    let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ec2_eks_networks')", [], |r| r.get(0))?;
    if remote && db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_eks_networks,json_each(response,?3) WHERE account=?1 AND region=?2 AND released=0 AND json_each.value=?4)",params![ctx.account,ctx.region,format!("$.config.{field}"),id],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("DependencyViolation", "An independent EKS cluster uses this resource"));
    }
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='eks_clusters')",
        [],
        |r| r.get(0),
    )?;
    if exists && db.query_row("SELECT EXISTS(SELECT 1 FROM eks_clusters,json_each(document,?3) WHERE account=?1 AND region=?2 AND json_each.value=?4)",params![ctx.account,ctx.region,format!("$.resourcesVpcConfig.{field}"),id],|r| r.get::<_,bool>(0))? {
        return Err(Error::new("DependencyViolation","An EKS cluster uses this resource"));
    }
    if field == "subnetIds" {
        let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='eks_nodegroups')",[],|r|r.get(0))?;
        if exists && db.query_row("SELECT EXISTS(SELECT 1 FROM eks_nodegroups,json_each(document,'$.subnets') WHERE account=?1 AND region=?2 AND json_each.value=?3)",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))? {
            return Err(Error::new("DependencyViolation","An EKS node group uses this subnet"));
        }
    }
    Ok(())
}

pub fn check_msk_dependency(
    db: &Connection,
    ctx: &Context,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let catalog: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='msk_clusters')",
        [],
        |row| row.get(0),
    )?;
    if !catalog {
        return Ok(());
    }
    let serverless_field = if field == "clientSubnets" {
        "subnetIds"
    } else {
        "securityGroupIds"
    };
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM msk_clusters, json_each(json_extract(info, ?3)) WHERE account=?1 AND region=?2 AND json_each.value=?4) OR EXISTS(SELECT 1 FROM msk_clusters, json_each(json_extract(info,'$.serverless.vpcConfigs')) AS configs, json_each(json_extract(configs.value,?5)) AS ids WHERE account=?1 AND region=?2 AND ids.value=?4)", params![ctx.account,ctx.region,format!("$.brokerNodeGroupInfo.{field}"),id,format!("$.{serverless_field}")], |row| row.get(0))?;
    if exists {
        return Err(Error::new(
            "DependencyViolation",
            "An MSK cluster uses this resource",
        ));
    }
    Ok(())
}

pub fn check_vpc_link_dependency(
    db: &Connection,
    ctx: &Context,
    path: &str,
    id: &str,
) -> Result<(), Error> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='apigateway_vpc_links' AND type='table')", [], |r| r.get(0))?;
    if exists {
        let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM apigateway_vpc_links l,json_each(l.document,?3) WHERE l.account=?1 AND l.region=?2 AND json_each.value=?4)",params![ctx.account,ctx.region,path,id],|r|r.get(0))?;
        if used {
            return Err(Error::new(
                "DependencyViolation",
                "Resource is in use by an API Gateway VPC link",
            ));
        }
    }
    let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_gateway_networks l,json_each(l.response,?3) WHERE l.account=?1 AND l.region=?2 AND l.released=0 AND json_each.value=?4)", params![ctx.account,ctx.region,path,id], |r| r.get(0))?;
    if used {
        return Err(Error::new(
            "DependencyViolation",
            "Resource is in use by an independent API Gateway VPC link",
        ));
    }
    Ok(())
}

pub fn check_elbv2_dependency(
    db: &Connection,
    ctx: &Context,
    path: &str,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let table: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='elbv2_resources')",
        [], |r| r.get(0),
    )?;
    let local = table && db.query_row("SELECT EXISTS(SELECT 1 FROM elbv2_resources,json_each(document,?3) WHERE account=?1 AND region=?2 AND kind IN ('loadbalancer','targetgroup') AND CASE WHEN ?4='$' THEN json_each.value ELSE json_extract(json_each.value,?4) END=?5)",params![ctx.account,ctx.region,path,field,id],|r|r.get::<_,bool>(0))?;
    let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_elbv2_networks,json_each(response,?3) WHERE account=?1 AND region=?2 AND released=0 AND CASE WHEN ?4='$' THEN json_each.value ELSE json_extract(json_each.value,?4) END=?5)",params![ctx.account,ctx.region,path,field,id],|r|r.get(0))?;
    if local || remote {
        return Err(Error::new("DependencyViolation", "Resource is in use by a load balancer or target group"));
    }
    Ok(())
}

pub fn check_rds_dependency(
    db: &Connection,
    ctx: &Context,
    path: &str,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let catalog: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='rds_resources')",
        [],
        |r| r.get(0),
    )?;
    let local = catalog && db.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources, json_each(json_extract(document,CASE WHEN kind='cluster' AND ?3='$.DBSubnetGroup.Subnets' THEN '$.Local.SubnetGroup.Subnets' ELSE ?3 END)) WHERE account=?1 AND region=?2 AND kind IN ('db','cluster') AND json_extract(document,'$.Local.NetworkToken') IS NULL AND json_extract(json_each.value,?4)=?5)",params![ctx.account,ctx.region,path,format!("$.{field}"),id],|r|r.get::<_,bool>(0))?;
    let key = if field == "SubnetIdentifier" { "subnets" } else { "groups" };
    let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_rds_networks,json_each(request,?3) WHERE account=?1 AND region=?2 AND released=0 AND json_each.value=?4)",params![ctx.account,ctx.region,format!("$.{key}"),id],|r|r.get(0))?;
    if local || remote {
        return Err(Error::new(
            "DependencyViolation",
            "An RDS database uses this resource",
        ));
    }
    Ok(())
}

pub fn check_elasticache_dependency(
    db: &Connection,
    ctx: &Context,
    path: &str,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let table: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='elasticache_resources')",
        [],
        |r| r.get(0),
    )?;
    let local = table && db.query_row("SELECT EXISTS(SELECT 1 FROM elasticache_resources, json_each(json_extract(document,?3)) WHERE account=?1 AND region=?2 AND kind='cluster' AND json_extract(document,'$.Local.NetworkToken') IS NULL AND CASE WHEN ?4='$' THEN json_each.value ELSE json_extract(json_each.value,?4) END = ?5)",params![ctx.account,ctx.region,path,field,id],|r|r.get::<_,bool>(0))?;
    let key=if field=="$" {"subnets"} else {"groups"};
    let remote:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_cache_networks,json_each(request,?3) WHERE account=?1 AND region=?2 AND released=0 AND json_each.value=?4)",params![ctx.account,ctx.region,format!("$.{key}"),id],|r|r.get(0))?;
    if local || remote {
        return Err(Error::new(
            "DependencyViolation",
            "Resource is in use by a cache cluster",
        ));
    }
    Ok(())
}

pub fn create_group(
    db: &Connection,
    ctx: &Context,
    name: &str,
    description: &str,
    vpc: &str,
    tags: Value,
) -> Result<String, Error> {
    let id = new_id("sg");
    save(
        db,
        ctx,
        "security-group",
        &id,
        &json!({"groupId":id,"groupName":name,"groupDescription":description,"vpcId":vpc,"ownerId":ctx.account,"tagSet":tags}),
    )?;
    let dual_stack = load(db, ctx, "vpc", vpc)?["ipv6CidrBlockAssociationSet"]
        .as_array()
        .is_some_and(|entries| {
            entries
                .iter()
                .any(|a| a["ipv6CidrBlockState"]["state"] == "associated")
        });
    for (field, range) in [("cidrIpv4", "0.0.0.0/0"), ("cidrIpv6", "::/0")]
        .into_iter()
        .take(if dual_stack { 2 } else { 1 })
    {
        let rule = json!({"securityGroupRuleId":new_id("sgr"),"groupId":id,"groupOwnerId":ctx.account,"isEgress":true,"ipProtocol":"-1",field:range,"tagSet":[]});
        save(
            db,
            ctx,
            "security-group-rule",
            text(&rule, "securityGroupRuleId"),
            &rule,
        )?;
    }
    Ok(id)
}
pub fn delete_group(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    check_eks_dependency(db, ctx, "securityGroupIds", id)?;
    check_msk_dependency(db, ctx, "securityGroups", id)?;
    check_vpc_link_dependency(db, ctx, "$.securityGroupIds", id)?;
    check_elbv2_dependency(db, ctx, "$.SecurityGroups", "$", id)?;
    check_rds_dependency(db, ctx, "$.VpcSecurityGroups", "VpcSecurityGroupId", id)?;
    check_elasticache_dependency(db, ctx, "$.SecurityGroups", "$.SecurityGroupId", id)?;

    if list(db, ctx, "network-interface")?.iter().any(|eni| {
        eni["groupSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|group| group["groupId"] == id)
    }) {
        return Err(Error::new(
            "DependencyViolation",
            "Security group is attached to a network interface",
        ));
    }
    for rule in list(db, ctx, "security-group-rule")? {
        if text(&rule, "groupId") != id
            && text(&rule["referencedGroupInfo"], "groupId") == id
            && rule["referencedGroupInfo"]
                .get("vpcPeeringConnectionId")
                .is_none()
            && rule["referencedGroupInfo"]["userId"]
                .as_str()
                .is_none_or(|owner| owner == ctx.account)
        {
            return Err(Error::new(
                "DependencyViolation",
                "Another security group references this group",
            ));
        }
    }
    for rule in list(db, ctx, "security-group-rule")? {
        if text(&rule, "groupId") == id {
            remove(
                db,
                ctx,
                "security-group-rule",
                text(&rule, "securityGroupRuleId"),
            )?;
        }
    }
    remove(db, ctx, "security-group", id)
}
pub fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    value: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) VALUES (?1,?2,?3,?4,?5) ON CONFLICT(account,region,kind,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,kind,id,value.to_string()])?;
    Ok(())
}
pub fn missing(kind: &str, id: &str) -> Error {
    let code = match kind {
        "ipam" => "InvalidIpamId.NotFound",
        "ipam-scope" => "InvalidIpamScopeId.NotFound",
        "ipam-pool" => "InvalidIpamPoolId.NotFound",
        "prefix-list" => "InvalidPrefixListID.NotFound",
        "vpc-peering-connection" => "InvalidVpcPeeringConnectionID.NotFound",
        "vpc-endpoint-service" => "InvalidVpcEndpointServiceId.NotFound",
        "flow-log" => "InvalidFlowLogId.NotFound",
        "vpc-endpoint" => "InvalidVpcEndpointId.NotFound",
        "transit-gateway-attachment" => "InvalidTransitGatewayAttachmentID.NotFound",
        "transit-gateway" => "InvalidTransitGatewayID.NotFound",
        "transit-gateway-route-table" => "InvalidRouteTableID.NotFound",
        "natgateway" => "NatGatewayNotFound",
        "elastic-ip" => "InvalidAllocationID.NotFound",
        "vpc" => "InvalidVpcID.NotFound",
        "dhcp-options" => "InvalidDhcpOptionID.NotFound",
        "subnet" => "InvalidSubnetID.NotFound",
        "security-group" => "InvalidGroup.NotFound",
        "security-group-rule" => "InvalidSecurityGroupRuleId.NotFound",
        "route-table" => "InvalidRouteTableID.NotFound",
        "network-acl" => "InvalidNetworkAclID.NotFound",
        "network-interface" => "InvalidNetworkInterfaceID.NotFound",
        "internet-gateway" => "InvalidInternetGatewayID.NotFound",
        "egress-only-internet-gateway" => "InvalidGatewayID.NotFound",
        "instance" => "InvalidInstanceID.NotFound",
        "placement-group" => "InvalidPlacementGroup.Unknown",
        "instance-event-window" => "InvalidInstanceEventWindowId.NotFound",
        "host" => "InvalidHostID.NotFound",
        "subnet-cidr-reservation" => "InvalidSubnetCidrReservationId.NotFound",
        "capacity-reservation-fleet" => "InvalidCapacityReservationFleetId.NotFound",
        "capacity-reservation" => "InvalidCapacityReservationId.NotFound",
        "fleet" => "InvalidFleetId.NotFound",
        "launch-template" => "InvalidLaunchTemplateId.NotFound",
        "volume" => "InvalidVolume.NotFound",
        "snapshot" => "InvalidSnapshot.NotFound",
        "image" => "InvalidAMIID.NotFound",
        "key-pair" => "InvalidKeyPair.NotFound",
        "iam-instance-profile-association" => "InvalidAssociationID.NotFound",
        _ => "InvalidID.NotFound",
    };
    Error::new(code, format!("The {kind} '{id}' does not exist"))
}
pub fn security_group_protocol(value: &str) -> Option<i16> {
    match value {
        "tcp" => Some(6),
        "udp" => Some(17),
        "icmp" => Some(1),
        "icmpv6" => Some(58),
        value => value.parse().ok().filter(|v| (-1..=255).contains(v)),
    }
}

// Older databases may contain host bits in CIDRs or numeric protocol aliases.
// Normalize reads too, so duplicate detection and revocation retain their IDs.
pub fn normalize_security_group_rule(rule: &mut Value) {
    if let Some(number) = rule["ipProtocol"]
        .as_str()
        .and_then(security_group_protocol)
    {
        rule["ipProtocol"] = json!(match number {
            6 => "tcp".into(),
            17 => "udp".into(),
            1 => "icmp".into(),
            58 => "icmpv6".into(),
            value => value.to_string(),
        });
        if !matches!(number, 6 | 17 | 1 | 58) {
            if let Some(fields) = rule.as_object_mut() {
                fields.remove("fromPort");
                fields.remove("toPort");
            }
        } else if number == 58 && rule.get("fromPort").is_none() && rule.get("toPort").is_none() {
            rule["fromPort"] = json!(-1);
            rule["toPort"] = json!(-1);
        }
    }
    if let Some(range) = rule["cidrIpv4"]
        .as_str()
        .and_then(|v| v.parse::<Ipv4Net>().ok())
    {
        rule["cidrIpv4"] = json!(range.trunc().to_string());
    }
    if let Some(range) = rule["cidrIpv6"]
        .as_str()
        .and_then(|v| v.parse::<ipnet::Ipv6Net>().ok())
    {
        rule["cidrIpv6"] = json!(range.trunc().to_string());
    }
}

pub fn instance_private_ip(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let instance = load(db, ctx, "instance", id)?;
    if instance["instanceState"]["name"] == "terminated" || !instance["privateIpAddress"].is_string() {
        return Err(missing("instance", id));
    }
    Ok(json!({"PrivateIpAddress":instance["privateIpAddress"]}))
}

pub fn load(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let value: String=db.query_row("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r| r.get(0)).optional()?.ok_or_else(|| missing(kind,id))?;
    let mut value = serde_json::from_str(&value)?;
    if kind == "security-group-rule" {
        normalize_security_group_rule(&mut value);
    }
    if kind == "network-interface" {
        value["connectionTrackingConfiguration"] =
            connection_tracking(&value["connectionTrackingConfiguration"], &Value::Null)?;
    }
    Ok(value)
}
/// Whether a configured local image or an available registered AMI exists.
pub fn image_available(db: &Connection, ctx: &Context, id: &str) -> Result<bool, Error> {
    if !id.strip_prefix("ami-").is_some_and(|suffix| {
        matches!(suffix.len(), 8 | 17) && suffix.bytes().all(|b| b.is_ascii_hexdigit())
    }) {
        return Ok(false);
    }
    let mapped: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_temp_master WHERE name='ec2_mapped_images' AND type='table')",
        [], |row| row.get(0))?;
    if mapped
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM temp.ec2_mapped_images WHERE id=?1)",
            [id],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Ok(true);
    }
    match load(db, ctx, "image", id) {
        Ok(image) => Ok(image["imageState"] == "available"),
        Err(error) if error.code == "InvalidAMIID.NotFound" => Ok(false),
        Err(error) => Err(error),
    }
}

pub fn list(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare(
        "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY id",
    )?;
    let rows = statement
        .query_map(params![ctx.account, ctx.region, kind], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|v| {
            let mut value = serde_json::from_str(&v)?;
            if kind == "security-group-rule" {
                normalize_security_group_rule(&mut value);
            }
            if kind == "network-interface" {
                value["connectionTrackingConfiguration"] =
                    connection_tracking(&value["connectionTrackingConfiguration"], &Value::Null)?;
            }
            Ok(value)
        })
        .collect()
}
pub fn remove(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
        params![ctx.account, ctx.region, kind, id],
    )?;
    Ok(())
}

pub async fn qmp(port: u16, command: Value) -> Result<Value, Error> {
    tokio::time::timeout(Duration::from_secs(3), async {
        let stream = TcpStream::connect(("127.0.0.1", port)).await?;
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        lines
            .next_line()
            .await?
            .ok_or_else(|| std::io::Error::other("QMP disconnected"))?;
        for (index, operation) in [json!({"execute":"qmp_capabilities"}), command]
            .into_iter()
            .enumerate()
        {
            write.write_all(format!("{operation}\n").as_bytes()).await?;
            loop {
                let line = lines
                    .next_line()
                    .await?
                    .ok_or_else(|| std::io::Error::other("QMP disconnected"))?;
                let value: Value = serde_json::from_str(&line)?;
                if value.get("error").is_some() {
                    return Err(std::io::Error::other(value.to_string()));
                }
                if let Some(result) = value.get("return") {
                    if index == 1 {
                        return Ok(result.clone());
                    }
                    break;
                }
            }
        }
        Err(std::io::Error::other("QMP sent no result"))
    })
    .await
    .map_err(|error| Error::internal(error.to_string()))?
    .map_err(|error| Error::internal(error.to_string()))
}

pub fn instance_attributes(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let value:String=db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0))?;
    Ok(serde_json::from_str(&value)?)
}
pub fn save_instance_attributes(
    db: &Connection,
    ctx: &Context,
    id: &str,
    attrs: &Value,
) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='instance' AND id=?4",params![attrs.to_string(),ctx.account,ctx.region,id])?;
    Ok(())
}
#[cfg(feature = "ec2")]
pub async fn forward_port(
    store: &crate::Store,
    ctx: &Context,
    id: &str,
    port: u16,
) -> Result<String, Error> {
    let _operation = store.ec2_operations.lock().await;
    let attrs = {
        let db = store.lock()?;
        let instance = load(&db, ctx, "instance", id)?;
        if instance["instanceState"]["name"] != "running" {
            return Err(Error::new(
                "InvalidInstanceState",
                "Target instance is not running",
            ));
        }
        instance_attributes(&db, ctx, id)?
    };
    let address = required(&attrs, "localAddress")?.to_owned();
    if attrs["ports"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|p| p.as_u64() == Some(port as u64))
    {
        return Ok(address);
    }
    let qmp_port = attrs["qmpPort"]
        .as_u64()
        .ok_or_else(|| Error::internal("Missing VM control port"))? as u16;
    let result = qmp(qmp_port, json!({"execute":"human-monitor-command","arguments":{"command-line":format!("hostfwd_add net0 tcp:{address}:{port}-:{port}")}})).await?;
    if result.as_str().is_none_or(|v| !v.trim().is_empty()) {
        return Err(Error::internal(format!(
            "Cannot forward target port: {result}"
        )));
    }
    let persist = (|| {
        let db = store.lock()?;
        let mut attrs = instance_attributes(&db, ctx, id)?;
        attrs["ports"]
            .as_array_mut()
            .ok_or_else(|| Error::internal("Missing VM port list"))?
            .push(json!(port));
        save_instance_attributes(&db, ctx, id, &attrs)
    })();
    if let Err(error) = persist {
        let _ = qmp(qmp_port, json!({"execute":"human-monitor-command","arguments":{"command-line":format!("hostfwd_remove net0 tcp:{address}:{port}")}})).await;
        return Err(error);
    }
    Ok(address)
}

/// Change EC2 tags in the caller's transaction, preserving metadata and system-tag rules.
pub fn change_tags(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if !matches!(action, "CreateTags" | "DeleteTags") {
        return Err(Error::unsupported(action));
    }
    let resources = values(input, "ResourceId");
    let changes = indexed(input, "Tag");
    if resources.is_empty() {
        return Err(Error::new("MissingParameter", "ResourceId is required"));
    }
    for id in resources {
        let kind = kind_for_id(&id)?;
        let mut resource = load(db, ctx, kind, &id)?;
        if kind == "image" && resource["imageState"] == "deregistered" {
            return Err(missing(kind, &id));
        }
        let mut tags = resource["tagSet"].as_array().cloned().unwrap_or_default();
        if action == "DeleteTags" && changes.is_empty() {
            tags.retain(|tag| text(tag, "key").to_ascii_lowercase().starts_with("aws:"));
        }
        for change in &changes {
            let key = required(change, "Key")?;
            if action == "CreateTags" {
                validate_user_tag(key, change["Value"].as_str().unwrap_or_default())?;
                tags.retain(|t| text(t, "key") != key);
                tags.push(json!({"key":key,"value":change["Value"].as_str().unwrap_or_default()}));
            } else {
                if key.to_ascii_lowercase().starts_with("aws:") {
                    return Err(invalid("The aws: tag prefix is reserved"));
                }
                tags.retain(|t| {
                    text(t, "key") != key || change.get("Value").is_some_and(|v| v != &t["value"])
                });
            }
        }
        if action == "CreateTags" {
            validate_tag_limit(&tags)?;
        }
        resource["tagSet"] = json!(tags);
        if kind == "instance" {
            validate_metadata_tags(&resource)?;
        }
        save(db, ctx, kind, &id, &resource)?;
    }
    Ok(json!({"return":true}))
}

pub fn kind_for_id(id: &str) -> Result<&'static str, Error> {
    for (prefix, kind) in [
        ("ipam-scope-", "ipam-scope"),
        ("ipam-pool-", "ipam-pool"),
        ("ipam-", "ipam"),
        ("pl-", "prefix-list"),
        ("pcx-", "vpc-peering-connection"),
        ("fl-", "flow-log"),
        ("vpce-svc-", "vpc-endpoint-service"),
        ("vpce-", "vpc-endpoint"),
        ("tgw-rtb-", "transit-gateway-route-table"),
        ("tgw-attach-", "transit-gateway-attachment"),
        ("tgw-", "transit-gateway"),
        ("nat-", "natgateway"),
        ("eipalloc-", "elastic-ip"),
        ("vpc-", "vpc"),
        ("dopt-", "dhcp-options"),
        ("subnet-", "subnet"),
        ("sg-", "security-group"),
        ("sgr-", "security-group-rule"),
        ("rtb-", "route-table"),
        ("acl-", "network-acl"),
        ("eni-", "network-interface"),
        ("igw-", "internet-gateway"),
        ("eigw-", "egress-only-internet-gateway"),
        ("i-", "instance"),
        ("pg-", "placement-group"),
        ("iew-", "instance-event-window"),
        ("h-", "host"),
        ("scr-", "subnet-cidr-reservation"),
        ("crf-", "capacity-reservation-fleet"),
        ("cr-", "capacity-reservation"),
        ("fleet-", "fleet"),
        ("vol-", "volume"),
        ("snap-", "snapshot"),
        ("ami-", "image"),
        ("lt-", "launch-template"),
        ("key-", "key-pair"),
    ] {
        if id.starts_with(prefix) {
            return Ok(kind);
        }
    }
    Err(Error::new(
        "InvalidID",
        format!("The ID '{id}' is not valid"),
    ))
}

pub fn validate_metadata_tags(instance: &Value) -> Result<(), Error> {
    if instance["metadataOptions"]["instanceMetadataTags"] == "enabled" {
        for tag in instance["tagSet"].as_array().into_iter().flatten() {
            let name = text(tag, "key");
            if name.is_empty()
                || [".", "..", "_index"].contains(&name)
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+-=.,_:@".contains(&b))
            {
                return Err(invalid("Tag key is invalid for instance metadata"));
            }
        }
    }
    Ok(())
}

#[cfg(feature = "ec2")]
pub fn target_instance(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
    id: &str,
) -> Result<Option<String>, Error> {
    let address = id.parse::<std::net::IpAddr>()
        .map_err(|_| Error::new("InvalidTarget", "Invalid target IP address"))?;
    if address.is_loopback() {
        return Ok(None);
    }
    let instance = db.query_row(
        "SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance'
         AND json_extract(document,'$.vpcId')=?3
         AND json_extract(document,'$.instanceState.name') NOT IN ('terminated','shutting-down')
         AND (json_extract(document,'$.privateIpAddress')=?4 OR (?5 AND EXISTS (
            SELECT 1 FROM json_each(document,'$.networkInterfaceSet') eni,
                          json_each(eni.value,'$.ipv6AddressesSet') ip
            WHERE json_extract(ip.value,'$.ipv6Address')=?4)))",
        params![ctx.account, ctx.region, vpc, id, address.is_ipv6()],
        |row| row.get(0),
    ).optional()?;
    if address.is_ipv6() && instance.is_none() {
        return Err(Error::unsupported("IPv6 targets require an attached EC2 address or loopback"));
    }
    Ok(instance)
}
