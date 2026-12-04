//! Durable IPAM pools and CIDR allocation; allocation shares the VPC transaction.
use super::*;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateIpam"
            | "DescribeIpams"
            | "ModifyIpam"
            | "DeleteIpam"
            | "CreateIpamScope"
            | "DescribeIpamScopes"
            | "ModifyIpamScope"
            | "DeleteIpamScope"
            | "CreateIpamPool"
            | "DescribeIpamPools"
            | "ModifyIpamPool"
            | "DeleteIpamPool"
            | "ProvisionIpamPoolCidr"
            | "DeprovisionIpamPoolCidr"
            | "GetIpamPoolCidrs"
            | "AllocateIpamPoolCidr"
            | "ReleaseIpamPoolAllocation"
            | "GetIpamPoolAllocations"
    )
}
fn arn(ctx: &Context, kind: &str, id: &str) -> String {
    format!(
        "arn:{}:ec2:{}:{}:{kind}/{id}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn net(value: &str) -> Result<IpNet, Error> {
    value
        .parse::<IpNet>()
        .map(|v| v.trunc())
        .map_err(|_| invalid("Invalid IPAM CIDR"))
}
fn range(net: IpNet) -> (u128, u128) {
    match net {
        IpNet::V4(n) => (
            u32::from(n.network()) as u128,
            u32::from(n.broadcast()) as u128,
        ),
        IpNet::V6(n) => {
            let start = u128::from(n.network());
            let mask = if n.prefix_len() == 0 {
                u128::MAX
            } else {
                u128::MAX >> n.prefix_len()
            };
            (start, start | mask)
        }
    }
}
fn family(net: IpNet) -> &'static str {
    if net.addr().is_ipv4() { "ipv4" } else { "ipv6" }
}
fn rows(db: &Connection, ctx: &Context, kind: &str, pool: &str) -> Result<Vec<Value>, Error> {
    Ok(list(db, ctx, kind)?
        .into_iter()
        .filter(|v| v["ipamPoolId"] == pool)
        .collect())
}
fn scope(
    db: &Connection,
    ctx: &Context,
    ipam: &Value,
    kind: &str,
    default: bool,
    input: &Value,
) -> Result<Value, Error> {
    let id = new_id("ipam-scope");
    let doc = json!({"ipamScopeId":id,"ownerId":ctx.account,"ipamScopeArn":arn(ctx,"ipam-scope",&id),"ipamArn":ipam["ipamArn"],"ipamId":ipam["ipamId"],"ipamScopeType":kind,"isDefault":default,"description":text(input,"Description"),"poolCount":0,"state":"create-complete","tagSet":tags(input,"ipam-scope")?});
    save(db, ctx, "ipam-scope", &id, &doc)?;
    Ok(doc)
}
fn dependencies(message: &str) -> Error {
    Error::new("DependencyViolation", message)
}
fn pool_rules(doc: &mut Value, input: &Value) -> Result<(), Error> {
    let bits = if doc["addressFamily"] == "ipv4" {
        32
    } else {
        128
    };
    for (key, field) in [
        ("AllocationMinNetmaskLength", "allocationMinNetmaskLength"),
        ("AllocationMaxNetmaskLength", "allocationMaxNetmaskLength"),
        (
            "AllocationDefaultNetmaskLength",
            "allocationDefaultNetmaskLength",
        ),
    ] {
        if let Some(value) = input[key].as_str() {
            let value = value
                .parse::<u8>()
                .ok()
                .filter(|v| *v <= bits)
                .ok_or_else(|| invalid("Invalid allocation netmask"))?;
            doc[field] = json!(value);
        }
    }
    let minimum = doc["allocationMinNetmaskLength"].as_u64().unwrap_or(0);
    let maximum = doc["allocationMaxNetmaskLength"]
        .as_u64()
        .unwrap_or(bits as u64);
    if minimum > maximum
        || doc["allocationDefaultNetmaskLength"]
            .as_u64()
            .is_some_and(|v| v < minimum || v > maximum)
    {
        return Err(invalid("Allocation netmask limits are inconsistent"));
    }
    if let Some(value) = input.get("Description") {
        doc["description"] = value.clone();
    }
    if let Some(value) = input["AutoImport"].as_str() {
        if boolean(value)? {
            return Err(Error::unsupported("IPAM automatic resource import"));
        }
        doc["autoImport"] = json!(false);
    }
    Ok(())
}
fn select(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id_key: &str,
    input: &Value,
) -> Result<Vec<Value>, Error> {
    let ids = values(input, id_key);
    let mut docs = if ids.is_empty() {
        list(db, ctx, kind)?
    } else {
        ids.iter()
            .map(|id| load(db, ctx, kind, id))
            .collect::<Result<_, _>>()?
    };
    for filter in indexed(input, "Filter").iter() {
        let field = match required(filter, "Name")? {
            "ipam-id" => "ipamId",
            "ipam-scope-id" => "ipamScopeId",
            "ipam-pool-id" => "ipamPoolId",
            "ipam-scope-type" => "ipamScopeType",
            "address-family" => "addressFamily",
            "locale" => "locale",
            "source-ipam-pool-id" => "sourceIpamPoolId",
            "state" => "state",
            name if name.starts_with("tag:") => name,
            _ => return Err(invalid("Unsupported IPAM filter")),
        };
        let wanted = values(filter, "Value");
        docs.retain(|doc| {
            if let Some(key) = field.strip_prefix("tag:") {
                doc["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|t| t["key"] == key && wanted.iter().any(|v| t["value"] == *v))
            } else {
                wanted.iter().any(|v| doc[field] == *v)
            }
        });
    }
    Ok(docs)
}
fn validate(action: &str, input: &Value) -> Result<(), Error> {
    let allowed: &[&str] = match action {
        "CreateIpam" => &[
            "Description",
            "OperatingRegion",
            "TagSpecification",
            "Tier",
            "ClientToken",
        ],
        "CreateIpamScope" => &["IpamId", "Description", "TagSpecification", "ClientToken"],
        "CreateIpamPool" => &[
            "IpamScopeId",
            "Locale",
            "SourceIpamPoolId",
            "Description",
            "AddressFamily",
            "AutoImport",
            "PubliclyAdvertisable",
            "AllocationMinNetmaskLength",
            "AllocationMaxNetmaskLength",
            "AllocationDefaultNetmaskLength",
            "TagSpecification",
            "ClientToken",
        ],
        "ModifyIpam" => &[
            "IpamId",
            "Description",
            "Tier",
            "AddOperatingRegion",
            "RemoveOperatingRegion",
        ],
        "ModifyIpamScope" => &["IpamScopeId", "Description"],
        "ModifyIpamPool" => &[
            "IpamPoolId",
            "Description",
            "AutoImport",
            "AllocationMinNetmaskLength",
            "AllocationMaxNetmaskLength",
            "AllocationDefaultNetmaskLength",
        ],
        "DescribeIpams" => &["IpamId", "Filter", "MaxResults", "NextToken"],
        "DescribeIpamScopes" => &["IpamScopeId", "Filter", "MaxResults", "NextToken"],
        "DescribeIpamPools" => &["IpamPoolId", "Filter", "MaxResults", "NextToken"],
        "ProvisionIpamPoolCidr" => &["IpamPoolId", "Cidr", "NetmaskLength", "ClientToken"],
        "AllocateIpamPoolCidr" => &[
            "IpamPoolId",
            "Cidr",
            "NetmaskLength",
            "Description",
            "ClientToken",
        ],
        "GetIpamPoolCidrs" | "GetIpamPoolAllocations" => &["IpamPoolId", "MaxResults", "NextToken"],
        "ReleaseIpamPoolAllocation" => &["IpamPoolId", "Cidr", "IpamPoolAllocationId"],
        "DeprovisionIpamPoolCidr" => &["IpamPoolId", "Cidr"],
        "DeleteIpamPool" => &["IpamPoolId"],
        "DeleteIpamScope" => &["IpamScopeId"],
        "DeleteIpam" => &["IpamId"],
        _ => return Err(Error::unsupported(action)),
    };
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        let base = key.split('.').next().unwrap();
        if matches!(base, "Action" | "Version") || allowed.contains(&base) {
            continue;
        }
        if matches!(base, "DryRun" | "Cascade") && value == "false" {
            continue;
        }
        return Err(Error::unsupported(&format!("{action} {key}")));
    }
    if let Some(token) = input["ClientToken"].as_str() {
        if token.is_empty() || token.len() > 64 || !token.is_ascii() {
            return Err(invalid("Invalid ClientToken"));
        }
    }
    Ok(())
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    validate(action, input)?;
    // Retry tokens bind the complete request, including chosen allocation limits.
    let token = input["ClientToken"]
        .as_str()
        .map(|v| format!("{action}:{v}"));
    if let Some(token) = &token {
        if let Ok(previous) = load(db, ctx, "ipam-request", token) {
            if previous["request"] != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken belongs to another request",
                ));
            }
            return Ok(previous["response"].clone());
        }
    }
    let response = operate(db, ctx, action, input)?;
    if let Some(token) = token {
        save(
            db,
            ctx,
            "ipam-request",
            &token,
            &json!({"request":input,"response":response}),
        )?;
    }
    Ok(response)
}
fn operate(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    match action {
        "CreateIpam" => {
            let id = new_id("ipam");
            let mut regions = indexed(input, "OperatingRegion")
                .iter()
                .map(|v| Ok(json!({"regionName":required(v,"RegionName")?})))
                .collect::<Result<Vec<_>, Error>>()?;
            if regions.is_empty() {
                regions.push(json!({"regionName":ctx.region}));
            }
            let mut doc = json!({"ipamId":id,"ownerId":ctx.account,"ipamArn":arn(ctx,"ipam",&id),"ipamRegion":ctx.region,"state":"create-complete","description":text(input,"Description"),"scopeCount":2,"operatingRegionSet":regions,"tier":input["Tier"].as_str().unwrap_or("advanced"),"tagSet":tags(input,"ipam")?});
            if !matches!(text(&doc, "tier"), "free" | "advanced") {
                return Err(invalid("Invalid IPAM tier"));
            }
            doc["privateDefaultScopeId"] =
                scope(db, ctx, &doc, "private", true, &json!({}))?["ipamScopeId"].clone();
            doc["publicDefaultScopeId"] =
                scope(db, ctx, &doc, "public", true, &json!({}))?["ipamScopeId"].clone();
            save(db, ctx, "ipam", &id, &doc)?;
            Ok(json!({"ipam":doc}))
        }
        "CreateIpamScope" => {
            let ipam = load(db, ctx, "ipam", required(input, "IpamId")?)?;
            Ok(json!({"ipamScope":scope(db,ctx,&ipam,"private",false,input)?}))
        }
        "CreateIpamPool" => {
            let scope = load(db, ctx, "ipam-scope", required(input, "IpamScopeId")?)?;
            let family = required(input, "AddressFamily")?;
            if !matches!(family, "ipv4" | "ipv6") {
                return Err(invalid("AddressFamily must be ipv4 or ipv6"));
            }
            let mut depth = 1;
            let mut locale = input["Locale"].as_str().map(str::to_owned);
            if let Some(parent) = input["SourceIpamPoolId"].as_str() {
                let parent = load(db, ctx, "ipam-pool", parent)?;
                if parent["ipamScopeId"] != scope["ipamScopeId"]
                    || parent["addressFamily"] != family
                {
                    return Err(invalid("Parent pool must share scope and address family"));
                }
                depth = parent["poolDepth"].as_u64().unwrap_or(1) + 1;
                if locale.is_none() {
                    locale = parent["locale"].as_str().map(str::to_owned);
                }
                if parent["locale"]
                    .as_str()
                    .is_some_and(|v| Some(v) != locale.as_deref())
                {
                    return Err(invalid("Child locale must match its localized parent"));
                }
            }
            if let Some(locale) = &locale {
                let ipam = load(db, ctx, "ipam", required(&scope, "ipamId")?)?;
                if !ipam["operatingRegionSet"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["regionName"] == *locale)
                {
                    return Err(invalid("Locale must be an IPAM operating region"));
                }
            }
            let id = new_id("ipam-pool");
            let mut doc = json!({"ipamPoolId":id,"ipamPoolArn":arn(ctx,"ipam-pool",&id),"ownerId":ctx.account,"ipamId":scope["ipamId"],"ipamScopeId":scope["ipamScopeId"],"ipamScopeType":scope["ipamScopeType"],"ipamScopeArn":scope["ipamScopeArn"],"ipamArn":scope["ipamArn"],"ipamRegion":ctx.region,"addressFamily":family,"locale":locale,"poolDepth":depth,"sourceIpamPoolId":input["SourceIpamPoolId"],"state":"create-complete","autoImport":false,"publiclyAdvertisable":input["PubliclyAdvertisable"]=="true","tagSet":tags(input,"ipam-pool")?});
            pool_rules(&mut doc, input)?;
            save(db, ctx, "ipam-pool", &id, &doc)?;
            Ok(json!({"ipamPool":doc}))
        }
        "DescribeIpams" | "DescribeIpamScopes" | "DescribeIpamPools" => {
            let (kind, key, set) = match action {
                "DescribeIpams" => ("ipam", "IpamId", "ipamSet"),
                "DescribeIpamScopes" => ("ipam-scope", "IpamScopeId", "ipamScopeSet"),
                _ => ("ipam-pool", "IpamPoolId", "ipamPoolSet"),
            };
            let mut docs = select(db, ctx, kind, key, input)?;
            for doc in &mut docs {
                if kind == "ipam" {
                    doc["scopeCount"] = json!(
                        list(db, ctx, "ipam-scope")?
                            .iter()
                            .filter(|s| s["ipamId"] == doc["ipamId"])
                            .count()
                    );
                }
                if kind == "ipam-scope" {
                    doc["poolCount"] = json!(
                        list(db, ctx, "ipam-pool")?
                            .iter()
                            .filter(|s| s["ipamScopeId"] == doc["ipamScopeId"])
                            .count()
                    );
                }
            }
            super::endpoints::page(docs, input, set)
        }
        "ModifyIpam" | "ModifyIpamScope" | "ModifyIpamPool" => {
            let (kind, key, result) = match action {
                "ModifyIpam" => ("ipam", "IpamId", "ipam"),
                "ModifyIpamScope" => ("ipam-scope", "IpamScopeId", "ipamScope"),
                _ => ("ipam-pool", "IpamPoolId", "ipamPool"),
            };
            let id = required(input, key)?;
            let mut doc = load(db, ctx, kind, id)?;
            if kind == "ipam-pool" {
                pool_rules(&mut doc, input)?;
            } else if let Some(description) = input.get("Description") {
                doc["description"] = description.clone();
            }
            if kind == "ipam" {
                if let Some(tier) = input["Tier"].as_str() {
                    if !matches!(tier, "free" | "advanced") {
                        return Err(invalid("Invalid IPAM tier"));
                    }
                    doc["tier"] = json!(tier);
                }
                let mut regions = doc["operatingRegionSet"].as_array().unwrap().clone();
                for row in indexed(input, "AddOperatingRegion").iter() {
                    let name = required(row, "RegionName")?;
                    if !regions.iter().any(|r| r["regionName"] == name) {
                        regions.push(json!({"regionName":name}));
                    }
                }
                for row in indexed(input, "RemoveOperatingRegion").iter() {
                    let name = required(row, "RegionName")?;
                    if list(db, ctx, "ipam-pool")?
                        .iter()
                        .any(|p| p["ipamId"] == id && p["locale"] == name)
                    {
                        return Err(dependencies("An IPAM pool uses the region"));
                    }
                    regions.retain(|r| r["regionName"] != name);
                }
                doc["operatingRegionSet"] = json!(regions);
            }
            save(db, ctx, kind, id, &doc)?;
            Ok(json!({result:doc}))
        }
        "ProvisionIpamPoolCidr" => {
            let id = required(input, "IpamPoolId")?;
            let pool = load(db, ctx, "ipam-pool", id)?;
            let cidr = if let Some(parent) = pool["sourceIpamPoolId"].as_str() {
                let allocation =
                    allocate(db, ctx, parent, input, Some((id, "ipam-pool", &ctx.region)))?;
                required(&allocation, "cidr")?.to_owned()
            } else {
                required(input, "Cidr")?.to_owned()
            };
            let network = net(&cidr)?;
            if family(network) != text(&pool, "addressFamily") {
                return Err(invalid("CIDR address family differs from pool"));
            }
            for existing in rows(db, ctx, "ipam-pool-cidr", id)? {
                let other = net(text(&existing, "cidr"))?;
                if network.contains(&other.network()) || other.contains(&network.network()) {
                    return Err(invalid("Pool CIDRs overlap"));
                }
            }
            let cidr_id = new_id("ipam-pool-cidr");
            let doc = json!({"ipamPoolCidrId":cidr_id,"ipamPoolId":id,"cidr":network.to_string(),"state":"provisioned"});
            save(db, ctx, "ipam-pool-cidr", &cidr_id, &doc)?;
            Ok(json!({"ipamPoolCidr":doc}))
        }
        "AllocateIpamPoolCidr" => Ok(
            json!({"ipamPoolAllocation":allocate(db,ctx,required(input,"IpamPoolId")?,input,None)?}),
        ),
        "GetIpamPoolCidrs" | "GetIpamPoolAllocations" => {
            let id = required(input, "IpamPoolId")?;
            load(db, ctx, "ipam-pool", id)?;
            let (kind, set) = if action == "GetIpamPoolCidrs" {
                ("ipam-pool-cidr", "ipamPoolCidrSet")
            } else {
                ("ipam-pool-allocation", "ipamPoolAllocationSet")
            };
            super::endpoints::page(rows(db, ctx, kind, id)?, input, set)
        }
        "ReleaseIpamPoolAllocation" => {
            let id = required(input, "IpamPoolAllocationId")?;
            let doc = load(db, ctx, "ipam-pool-allocation", id)?;
            if doc["ipamPoolId"] != required(input, "IpamPoolId")?
                || doc["cidr"] != net(required(input, "Cidr")?)?.to_string()
            {
                return Err(invalid("Allocation does not match pool and CIDR"));
            }
            if doc["resourceType"] != "custom" {
                return Err(dependencies(
                    "Delete the allocated resource to release this CIDR",
                ));
            }
            remove(db, ctx, "ipam-pool-allocation", id)?;
            Ok(json!({"success":true}))
        }
        "DeprovisionIpamPoolCidr" => {
            let pool = required(input, "IpamPoolId")?;
            let cidr = net(required(input, "Cidr")?)?;
            let mut doc = rows(db, ctx, "ipam-pool-cidr", pool)?
                .into_iter()
                .find(|r| r["cidr"] == cidr.to_string())
                .ok_or_else(|| invalid("Pool CIDR does not exist"))?;
            if rows(db, ctx, "ipam-pool-allocation", pool)?
                .iter()
                .any(|a| net(text(a, "cidr")).is_ok_and(|n| cidr.contains(&n.network())))
            {
                return Err(dependencies("Pool CIDR still contains allocations"));
            }
            release_resource(db, ctx, pool, Some(&cidr.to_string()))?;
            remove(db, ctx, "ipam-pool-cidr", required(&doc, "ipamPoolCidrId")?)?;
            doc["state"] = json!("deprovisioned");
            Ok(json!({"ipamPoolCidr":doc}))
        }
        "DeleteIpamPool" => {
            let id = required(input, "IpamPoolId")?;
            let doc = load(db, ctx, "ipam-pool", id)?;
            if !rows(db, ctx, "ipam-pool-allocation", id)?.is_empty()
                || list(db, ctx, "ipam-pool")?
                    .iter()
                    .any(|p| p["sourceIpamPoolId"] == id)
            {
                return Err(dependencies("Pool has allocations or child pools"));
            }
            for cidr in rows(db, ctx, "ipam-pool-cidr", id)? {
                release_resource(db, ctx, id, Some(text(&cidr, "cidr")))?;
                remove(
                    db,
                    ctx,
                    "ipam-pool-cidr",
                    required(&cidr, "ipamPoolCidrId")?,
                )?;
            }
            remove(db, ctx, "ipam-pool", id)?;
            let mut doc = doc;
            doc["state"] = json!("delete-complete");
            Ok(json!({"ipamPool":doc}))
        }
        "DeleteIpamScope" => {
            let id = required(input, "IpamScopeId")?;
            let mut doc = load(db, ctx, "ipam-scope", id)?;
            if doc["isDefault"] == true {
                return Err(invalid("Default scopes are deleted with their IPAM"));
            }
            if list(db, ctx, "ipam-pool")?
                .iter()
                .any(|p| p["ipamScopeId"] == id)
            {
                return Err(dependencies("Scope has pools"));
            }
            remove(db, ctx, "ipam-scope", id)?;
            doc["state"] = json!("delete-complete");
            Ok(json!({"ipamScope":doc}))
        }
        "DeleteIpam" => {
            let id = required(input, "IpamId")?;
            let mut doc = load(db, ctx, "ipam", id)?;
            if list(db, ctx, "ipam-pool")?
                .iter()
                .any(|p| p["ipamId"] == id)
            {
                return Err(dependencies("IPAM has pools"));
            }
            for scope in list(db, ctx, "ipam-scope")? {
                if scope["ipamId"] == id {
                    remove(db, ctx, "ipam-scope", required(&scope, "ipamScopeId")?)?;
                }
            }
            remove(db, ctx, "ipam", id)?;
            doc["state"] = json!("delete-complete");
            Ok(json!({"ipam":doc}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn allocate(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    resource: Option<(&str, &str, &str)>,
) -> Result<Value, Error> {
    let pool = load(db, ctx, "ipam-pool", id)?;
    let requested = input["Cidr"].as_str().map(net).transpose()?;
    if requested.is_some() && input.get("NetmaskLength").is_some() {
        return Err(invalid("Specify Cidr or NetmaskLength"));
    }
    let prefix = if let Some(net) = requested {
        net.prefix_len()
    } else if let Some(value) = input["NetmaskLength"].as_str() {
        value
            .parse()
            .map_err(|_| invalid("Invalid NetmaskLength"))?
    } else {
        pool["allocationDefaultNetmaskLength"]
            .as_u64()
            .ok_or_else(|| invalid("NetmaskLength is required without a pool default"))?
            as u8
    };
    let bits = if pool["addressFamily"] == "ipv4" {
        32
    } else {
        128
    };
    if prefix > bits
        || (prefix as u64) < pool["allocationMinNetmaskLength"].as_u64().unwrap_or(0)
        || (prefix as u64)
            > pool["allocationMaxNetmaskLength"]
                .as_u64()
                .unwrap_or(bits as u64)
    {
        return Err(invalid("NetmaskLength violates pool allocation limits"));
    }
    if requested.is_some_and(|n| family(n) != text(&pool, "addressFamily")) {
        return Err(invalid("Allocation address family differs from pool"));
    }
    let mut occupied = rows(db, ctx, "ipam-pool-allocation", id)?
        .iter()
        .map(|a| net(text(a, "cidr")).map(range))
        .collect::<Result<Vec<_>, _>>()?;
    occupied.sort_unstable();
    let mut selected = None;
    for provisioned in rows(db, ctx, "ipam-pool-cidr", id)? {
        let parent = net(text(&provisioned, "cidr"))?;
        if prefix < parent.prefix_len() {
            continue;
        }
        let (lo, hi) = range(parent);
        let host = bits - prefix;
        let mask = if host == 128 {
            u128::MAX
        } else {
            (1u128 << host) - 1
        };
        let mut start = requested.map(|n| range(n).0).unwrap_or(lo);
        loop {
            let end = start | mask;
            if start < lo || end > hi {
                break;
            }
            if let Some((_, conflict_end)) = occupied.iter().find(|(a, b)| start <= *b && end >= *a)
            {
                if requested.is_some() {
                    break;
                }
                let Some(next) = (*conflict_end | mask).checked_add(1) else {
                    break;
                };
                start = next;
                continue;
            }
            let address = if bits == 32 {
                IpAddr::V4(Ipv4Addr::from(start as u32))
            } else {
                IpAddr::V6(Ipv6Addr::from(start))
            };
            selected =
                Some(IpNet::new(address, prefix).map_err(|_| invalid("Invalid IPAM allocation"))?);
            break;
        }
        if selected.is_some() {
            break;
        }
    }
    let selected = selected.ok_or_else(|| {
        Error::new(
            "InsufficientCidrBlocks",
            "No free pool CIDR satisfies the request",
        )
    })?;
    let allocation_id = new_id("ipam-pool-alloc");
    let (resource_id, kind, region) = resource.unwrap_or(("", "custom", &ctx.region));
    let doc = json!({"ipamPoolAllocationId":allocation_id,"ipamPoolId":id,"cidr":selected.to_string(),"description":text(input,"Description"),"resourceId":resource_id,"resourceType":kind,"resourceRegion":region,"resourceOwner":ctx.account});
    save(db, ctx, "ipam-pool-allocation", &allocation_id, &doc)?;
    Ok(doc)
}

pub(super) fn vpc(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    id: &str,
) -> Result<Ipv4Net, Error> {
    let Some(pool) = input["Ipv4IpamPoolId"].as_str() else {
        return cidr(required(input, "CidrBlock")?);
    };
    if input.get("CidrBlock").is_some() {
        return Err(invalid(
            "CidrBlock and Ipv4IpamPoolId are mutually exclusive",
        ));
    }
    let region: Option<String> = db
        .query_row(
            "SELECT region FROM ec2_resources WHERE account=?1 AND kind='ipam-pool' AND id=?2",
            params![ctx.account, pool],
            |r| r.get(0),
        )
        .optional()?;
    let mut home = ctx.clone();
    home.region = region.ok_or_else(|| missing("ipam-pool", pool))?;
    if home.partition() != ctx.partition() {
        return Err(missing("ipam-pool", pool));
    }
    let selected = load(db, &home, "ipam-pool", pool)?;
    if selected["addressFamily"] != "ipv4"
        || selected["locale"] != ctx.region
        || selected["ipamScopeType"] != "private"
    {
        return Err(invalid(
            "VPC requires a private IPv4 pool localized to its region",
        ));
    }
    let mut request = json!({});
    if let Some(prefix) = input.get("Ipv4NetmaskLength") {
        request["NetmaskLength"] = prefix.clone();
    }
    let allocation = allocate(db, &home, pool, &request, Some((id, "vpc", &ctx.region)))?;
    cidr(required(&allocation, "cidr")?)
}
pub(super) fn release_resource(
    db: &Connection,
    ctx: &Context,
    id: &str,
    cidr: Option<&str>,
) -> Result<(), Error> {
    db.execute("DELETE FROM ec2_resources WHERE account=?1 AND kind='ipam-pool-allocation' AND json_extract(document,'$.resourceId')=?2 AND (?3 IS NULL OR json_extract(document,'$.cidr')=?3)",params![ctx.account,id,cidr])?;
    Ok(())
}
