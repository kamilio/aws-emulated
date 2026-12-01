use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::net::IpAddr;

const KIND: &str = "dhcp-options";
const MARKER: &str = "default-dhcp-options";
const LEGACY_ID: &str = "dopt-00000000000000001";

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateDhcpOptions" | "DescribeDhcpOptions" | "AssociateDhcpOptions" | "DeleteDhcpOptions"
    )
}

// Preserve the ID previously returned by saved VPCs. The marker remains after
// deletion so neither a read nor a new VPC resurrects a deleted default set.
pub(super) fn initialize(db: &Connection, ctx: &Context) -> Result<String, Error> {
    let marker: Option<String> = db.query_row(
        "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='region-state' AND id=?3",
        params![ctx.account,ctx.region,MARKER], |row| row.get(0),
    ).optional()?;
    let id = if let Some(marker) = marker {
        let marker: Value = serde_json::from_str(&marker)?;
        required(&marker, "dhcpOptionsId")?.to_owned()
    } else {
        let id = if list(db, ctx, "vpc")?
            .iter()
            .any(|v| v["dhcpOptionsId"] == LEGACY_ID)
        {
            LEGACY_ID.to_owned()
        } else {
            new_id("dopt")
        };
        let domain = if ctx.region == "us-east-1" {
            "ec2.internal".to_owned()
        } else {
            format!("{}.compute.internal", ctx.region)
        };
        let configurations = vec![
            json!({"key":"domain-name","valueSet":[{"value":domain}]}),
            json!({"key":"domain-name-servers","valueSet":[{"value":"AmazonProvidedDNS"}]}),
            json!({"key":"ipv6-address-preferred-lease-time","valueSet":[{"value":"140"}]}),
        ];
        save(
            db,
            ctx,
            KIND,
            &id,
            &json!({"dhcpOptionsId":id,"ownerId":ctx.account,"dhcpConfigurationSet":configurations,"tagSet":[]}),
        )?;
        save(
            db,
            ctx,
            "region-state",
            MARKER,
            &json!({"dhcpOptionsId":id}),
        )?;
        id
    };
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4)",
        params![ctx.account,ctx.region,KIND,id], |row| row.get(0),
    )?;
    Ok(if exists { id } else { "default".to_owned() })
}

fn check_id(id: &str) -> Result<(), Error> {
    if !id
        .strip_prefix("dopt-")
        .is_some_and(|s| matches!(s.len(), 8 | 17) && s.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(Error::new(
            "InvalidDhcpOptionID.Malformed",
            "Invalid DHCP options ID",
        ));
    }
    Ok(())
}

fn configurations(input: &Value) -> Result<Vec<Value>, Error> {
    let entries = indexed(input, "DhcpConfiguration");
    if entries.is_empty() {
        return Err(Error::new(
            "MissingParameter",
            "DhcpConfiguration is required",
        ));
    }
    let mut result: Vec<Value> = Vec::new();
    for entry in entries {
        let key = required(&entry, "Key")?;
        let values = values(&entry, "Value");
        if values.is_empty()
            || values.iter().any(|v| v.trim().is_empty())
            || result.iter().any(|v| v["key"] == key)
        {
            return Err(invalid(
                "DHCP options require distinct keys and nonempty values",
            ));
        }
        let valid = match key {
            "domain-name" => true,
            "netbios-node-type" => {
                values.len() == 1 && matches!(values[0].as_str(), "1" | "2" | "4" | "8")
            }
            "ipv6-address-preferred-lease-time" => {
                values.len() == 1
                    && values[0]
                        .parse::<u32>()
                        .is_ok_and(|v| (140..=i32::MAX as u32).contains(&v))
            }
            "domain-name-servers" | "ntp-servers" | "netbios-name-servers" => {
                let mut ipv4 = 0;
                let mut ipv6 = 0;
                for value in &values {
                    match value.parse::<IpAddr>() {
                        Ok(IpAddr::V4(_)) => ipv4 += 1,
                        Ok(IpAddr::V6(_)) => ipv6 += 1,
                        Err(_) if key == "domain-name-servers" && value == "AmazonProvidedDNS" => {
                            ipv4 += 1
                        }
                        Err(_) => return Err(invalid(&format!("Invalid address for {key}"))),
                    }
                }
                if key == "netbios-name-servers" {
                    values.len() <= 4
                } else {
                    ipv4 <= 4 && ipv6 <= 4
                }
            }
            _ => return Err(invalid(&format!("Unknown DHCP option {key}"))),
        };
        if !valid {
            return Err(invalid(&format!("Invalid values for DHCP option {key}")));
        }
        result.push(json!({"key":key,"valueSet":values.iter().map(|value|json!({"value":value})).collect::<Vec<_>>()}));
    }
    Ok(result)
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateDhcpOptions" => {
            let configurations = configurations(input)?;
            for specification in indexed(input, "TagSpecification") {
                if required(&specification, "ResourceType")? != KIND {
                    return Err(invalid(
                        "CreateDhcpOptions only tags dhcp-options resources",
                    ));
                }
            }
            let id = new_id("dopt");
            let options = json!({"dhcpOptionsId":id,"ownerId":ctx.account,"dhcpConfigurationSet":configurations,"tagSet":tags(input,KIND)?});
            save(db, ctx, KIND, &id, &options)?;
            Ok(json!({"dhcpOptions":options}))
        }
        "AssociateDhcpOptions" => {
            let id = required(input, "DhcpOptionsId")?;
            let vid = required(input, "VpcId")?;
            if id != "default" {
                check_id(id)?;
                load(db, ctx, KIND, id)?;
            }
            let mut vpc = load(db, ctx, "vpc", vid)?;
            vpc["dhcpOptionsId"] = json!(id);
            save(db, ctx, "vpc", vid, &vpc)?;
            Ok(json!({"return":true}))
        }
        "DeleteDhcpOptions" => {
            let id = required(input, "DhcpOptionsId")?;
            check_id(id)?;
            load(db, ctx, KIND, id)?;
            if list(db, ctx, "vpc")?
                .iter()
                .any(|v| v["dhcpOptionsId"] == id)
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "DHCP options are associated with a VPC",
                ));
            }
            remove(db, ctx, KIND, id)?;
            Ok(json!({"return":true}))
        }
        "DescribeDhcpOptions" => {
            let ids = values(input, "DhcpOptionsId");
            for id in &ids {
                check_id(id)?;
            }
            if input.get("MaxResults").is_some() && !ids.is_empty() {
                return Err(Error::new(
                    "InvalidParameterCombination",
                    "DhcpOptionsId cannot be combined with MaxResults",
                ));
            }
            let limit = input["MaxResults"]
                .as_str()
                .map(|v| {
                    v.parse::<usize>()
                        .ok()
                        .filter(|n| (5..=1000).contains(n))
                        .ok_or_else(|| {
                            Error::new("InvalidMaxResults", "MaxResults must be between 5 and 1000")
                        })
                })
                .transpose()?
                .unwrap_or(1000);
            let mut query = input.clone();
            query.as_object_mut().expect("request").remove("NextToken");
            query.as_object_mut().expect("request").remove("MaxResults");
            let scope = json!({"account":ctx.account,"region":ctx.region,"query":query});
            let mut rows = selected(db, ctx, KIND, "DhcpOptionsId", input)?;
            rows.sort_by(|a, b| text(a, "dhcpOptionsId").cmp(text(b, "dhcpOptionsId")));
            if let Some(token) = input["NextToken"].as_str() {
                let bad = || {
                    Error::new(
                        "InvalidNextToken",
                        "Invalid DHCP options continuation token",
                    )
                };
                let decoded = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
                let cursor: Value = serde_json::from_slice(&decoded).map_err(|_| bad())?;
                let last = cursor["last"].as_str().ok_or_else(bad)?;
                if cursor["scope"] != scope || check_id(last).is_err() {
                    return Err(bad());
                }
                rows.retain(|row| text(row, "dhcpOptionsId") > last);
            }
            let more = rows.len() > limit;
            rows.truncate(limit);
            let mut response = json!({"dhcpOptionsSet":rows});
            if more {
                response["nextToken"] = json!(
                    URL_SAFE_NO_PAD.encode(
                        json!({"scope":scope,"last":rows.last().expect("page")["dhcpOptionsId"]})
                            .to_string()
                    )
                );
            }
            Ok(response)
        }
        _ => Err(Error::unsupported(action)),
    }
}

pub(super) fn network_config(
    db: &Connection,
    ctx: &Context,
    instance: &Value,
    amazon_dns: &str,
) -> Result<Value, Error> {
    let mut network =
        json!({"version":2,"ethernets":{"primary":{"match":{"name":"en*"},"dhcp4":true}}});
    let interface = load(
        db,
        ctx,
        "network-interface",
        required(&instance["networkInterfaceSet"][0], "networkInterfaceId")?,
    )?;
    let addresses = interface["ipv6AddressesSet"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry["ipv6Address"].as_str())
        .map(|ip| format!("{ip}/128"))
        .collect::<Vec<_>>();
    let primary = &mut network["ethernets"]["primary"];
    primary["dhcp6"] = json!(false);
    primary["accept-ra"] = json!(false);
    primary["routes"] = if addresses.is_empty() {
        json!([])
    } else {
        json!([{"to":"::/0","via":"fe80::1","on-link":true,"metric":100}])
    };
    primary["addresses"] = json!(addresses);
    let vpc = load(db, ctx, "vpc", required(instance, "vpcId")?)?;
    let id = required(&vpc, "dhcpOptionsId")?;
    let configurations = if id == "default" {
        // All supported families except T2 use Nitro, which supplies Amazon DNS
        // even when the VPC has no DHCP option set associated.
        if text(instance, "instanceType").starts_with("t2.") {
            json!([])
        } else {
            json!([{"key":"domain-name-servers","valueSet":[{"value":"AmazonProvidedDNS"}]}])
        }
    } else {
        let options: Option<String> = db.query_row(
            "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
            params![ctx.account,ctx.region,KIND,id], |row| row.get(0),
        ).optional()?;
        let Some(options) = options else {
            // A saved VM may boot before an EC2 API request materializes its
            // legacy placeholder. Keep its previous DHCP setup in that case.
            if id == LEGACY_ID {
                return Ok(network);
            }
            return Err(missing(KIND, id));
        };
        serde_json::from_str::<Value>(&options)?["dhcpConfigurationSet"].clone()
    };
    let mut addresses = Vec::new();
    let mut search = Vec::new();
    for configuration in configurations.as_array().into_iter().flatten() {
        for value in configuration["valueSet"].as_array().into_iter().flatten() {
            let value = text(value, "value");
            match text(configuration, "key") {
                "domain-name-servers" => addresses.push(
                    if value == "AmazonProvidedDNS" {
                        amazon_dns
                    } else {
                        value
                    }
                    .to_owned(),
                ),
                "domain-name" => search.extend(value.split_whitespace().map(str::to_owned)),
                _ => (),
            }
        }
    }
    network["ethernets"]["primary"]["dhcp4-overrides"] =
        json!({"use-dns":false,"use-domains":false});
    network["ethernets"]["primary"]["nameservers"] = json!({"addresses":addresses,"search":search});
    Ok(network)
}
