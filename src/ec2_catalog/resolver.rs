//! EC2 owns Resolver endpoint interfaces and durable acquisition/release receipts.
use super::*;
use crate::Store;
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn owner_error(error: Error) -> Error {
    if error.code == "InternalError" {
        return error;
    }
    Error::new(
        if matches!(
            error.code.as_str(),
            "InvalidIPAddress.InUse" | "InsufficientFreeAddressesInSubnet"
        ) {
            "InvalidRequestException"
        } else {
            "InvalidParameterException"
        },
        error.message,
    )
}
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListResolverVpcs" {
        let db = store.lock()?;
        let mut stmt = db.prepare_cached("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc' AND (?3 IS NULL OR id=?3) ORDER BY id")?;
        let ids = stmt
            .query_map(
                params![ctx.account, ctx.region, input["VpcId"].as_str()],
                |row| row.get::<_, String>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(json!({"VpcIds":ids}));
    }
    if action == "ReadResolverVpc" {
        let db = store.lock()?;
        let vpc = load(&db, ctx, "vpc", required(input, "VpcId")?).map_err(owner_error)?;
        if let Some(address) = input["ReverseAddress"].as_str() {
            let ip = address
                .parse::<std::net::Ipv4Addr>()
                .map_err(|_| invalid("Invalid reverse address"))?;
            let id = required(input, "VpcId")?;
            if !dns_enabled(&db, &ctx.account, &ctx.region, id)? {
                return Ok(json!({}));
            }
            let prefix = vpc["cidrBlockAssociationSet"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|item| item["cidrBlockState"]["state"] == "associated")
                .filter_map(|item| item["cidrBlock"].as_str())
                .chain(vpc["cidrBlock"].as_str())
                .filter_map(|cidr| cidr.parse::<Ipv4Net>().ok())
                .filter(|net| net.contains(&ip))
                .map(|net| net.prefix_len())
                .max();
            let Some(prefix) = prefix else {
                return Ok(json!({}));
            };
            let assigned:bool = db.prepare_cached("SELECT EXISTS(
                SELECT 1 FROM ec2_resources e,json_each(e.document,'$.privateIpAddressesSet') a
                WHERE e.account=?1 AND e.region=?2 AND e.kind='network-interface'
                AND json_extract(e.document,'$.vpcId')=?3 AND json_extract(a.value,'$.privateIpAddress')=?4
            )")?.query_row(params![ctx.account,ctx.region,id,address],|r|r.get(0))?;
            return Ok(
                json!({"PrefixLength":prefix,"Hostname":assigned.then(|| private_dns(address,&ctx.region))}),
            );
        }
        return Ok(json!({"VpcId":vpc["vpcId"],"OwnerId":ctx.account}));
    }
    if !matches!(
        action,
        "AcquireResolverNetwork" | "ReleaseResolverNetwork" | "UpdateResolverNetwork"
    ) {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "Owner")?;
    let prefix = format!(
        "arn:{}:route53resolver:{}:{}:resolver-endpoint/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let endpoint = owner
        .strip_prefix(&prefix)
        .filter(|id| {
            (id.starts_with("rslvr-in-") || id.starts_with("rslvr-out-"))
                && id.len() <= 64
                && id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        })
        .ok_or_else(|| {
            invalid("Resolver network owner must match the caller account and region")
        })?;
    let _operation = store.ec2_operations.lock().await;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let old:Option<(String,String,bool)>=tx.query_row("SELECT request,response,released FROM ec2_resolver_networks WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if action == "ReleaseResolverNetwork" {
        let interfaces = {
            let mut stmt=tx.prepare("SELECT id,document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(attributes,'$.resolverOwner')=?3")?;
            stmt.query_map(params![ctx.account, ctx.region, owner], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        for (id, doc) in interfaces {
            let doc: Value = serde_json::from_str(&doc)?;
            remove(&tx, ctx, "network-interface", &id)?;
            update_subnet_capacity(&tx, ctx, required(&doc, "subnetId")?)?;
        }
        tx.execute("INSERT INTO ec2_resolver_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,'{}','{}',1) ON CONFLICT(account,region,owner) DO UPDATE SET released=1",params![ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if action == "UpdateResolverNetwork" {
        let (original, response, released) = old.ok_or_else(|| {
            Error::new(
                "ResourceNotFoundException",
                "Resolver network does not exist",
            )
        })?;
        if released {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Resolver network ownership has been released",
            ));
        }
        let original: Value = serde_json::from_str(&original)?;
        let mut response: Value = serde_json::from_str(&response)?;
        let change = required(input, "ChangeId")?;
        if response["ChangeId"] == change {
            return Ok(response);
        }
        if response["ChangeId"] != input["PreviousChangeId"] {
            return Err(Error::new(
                "InvalidRequestException",
                "Resolver network change is stale",
            ));
        }
        let network = &input["Network"];
        let addresses = network["IpAddresses"]
            .as_array()
            .filter(|v| v.len() >= 2 && v.len() <= 20)
            .ok_or_else(|| invalid("Supply two to twenty endpoint addresses"))?;
        let previous = response["IpAddresses"]
            .as_array()
            .ok_or_else(|| invalid("Missing endpoint addresses"))?;
        let mut result = Vec::new();
        for address in addresses {
            if let Some(ip_id) = address.get("IpId") {
                let saved = previous
                    .iter()
                    .find(|v| &v["IpId"] == ip_id)
                    .ok_or_else(|| invalid("Unknown endpoint IP ID"))?;
                if result.contains(saved) {
                    return Err(invalid("Duplicate endpoint IP ID"));
                }
                result.push(saved.clone());
                continue;
            }
            let subnet =
                load(&tx, ctx, "subnet", required(address, "SubnetId")?).map_err(owner_error)?;
            if subnet["outpostArn"] != original["OutpostArn"] {
                return Err(invalid("Subnet and endpoint Outpost must match"));
            }
            if subnet["vpcId"] != response["HostVPCId"] {
                return Err(invalid("Endpoint subnets must belong to one VPC"));
            }
            let mut request = json!({"SubnetId":address["SubnetId"],"Description":format!("Route 53 Resolver: {endpoint}")});
            if let Some(ip) = address.get("Ip") {
                request["PrivateIpAddress"] = ip.clone();
            }
            for (i, group) in network["SecurityGroupIds"]
                .as_array()
                .ok_or_else(|| invalid("Missing security groups"))?
                .iter()
                .enumerate()
            {
                request[format!("SecurityGroupId.{}", i + 1)] = group.clone();
            }
            let mut interface = create_interface(&tx, ctx, &request).map_err(owner_error)?;
            interface["status"] = json!("in-use");
            interface["requesterManaged"] = json!(true);
            interface["requesterId"] = json!("amazon-route53-resolver");
            let id = required(&interface, "networkInterfaceId")?;
            save(&tx, ctx, "network-interface", id, &interface)?;
            tx.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='network-interface' AND id=?3",params![ctx.account,ctx.region,id,json!({"runtime":"resolver","resolverOwner":owner}).to_string()])?;
            result.push(json!({"IpId":format!("rni-{}",&id[4..]),"SubnetId":interface["subnetId"],"Ip":interface["privateIpAddress"],"NetworkInterfaceId":id,"Status":"ATTACHED","StatusMessage":"This IP address is operational."}));
        }
        for address in previous {
            if !result.iter().any(|v| v["IpId"] == address["IpId"]) {
                remove(
                    &tx,
                    ctx,
                    "network-interface",
                    required(address, "NetworkInterfaceId")?,
                )?;
                update_subnet_capacity(&tx, ctx, required(address, "SubnetId")?)?;
            }
        }
        response["IpAddresses"] = json!(result);
        response["ChangeId"] = json!(change);
        tx.execute("UPDATE ec2_resolver_networks SET response=?4 WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner,response.to_string()])?;
        tx.commit()?;
        return Ok(response);
    }
    if let Some((request, response, released)) = old {
        if released {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Resolver network ownership has been released",
            ));
        }
        if serde_json::from_str::<Value>(&request)? != input["Network"] {
            return Err(Error::new(
                "ResourceExistsException",
                "Resolver network request changed",
            ));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    let network = &input["Network"];
    let addresses = network["IpAddresses"]
        .as_array()
        .filter(|v| v.len() >= 2 && v.len() <= 20)
        .ok_or_else(|| invalid("Supply two to twenty endpoint addresses"))?;
    let groups = network["SecurityGroupIds"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 5)
        .ok_or_else(|| invalid("Supply one to five security groups"))?;
    let mut vpc = String::new();
    for address in addresses {
        let subnet =
            load(&tx, ctx, "subnet", required(address, "SubnetId")?).map_err(owner_error)?;
        if subnet["outpostArn"] != network["OutpostArn"] {
            return Err(invalid("Subnet and endpoint Outpost must match"));
        }
        if !vpc.is_empty() && subnet["vpcId"] != vpc {
            return Err(invalid("Endpoint subnets must belong to one VPC"));
        }
        vpc = required(&subnet, "vpcId")?.to_owned();
    }
    let mut result = vec![Value::Null; addresses.len()];
    // Explicit addresses reserve first; automatically selected addresses cannot steal them.
    for explicit in [true, false] {
        for (index, address) in addresses.iter().enumerate() {
            if address.get("Ip").is_some() != explicit {
                continue;
            }
            let mut request = json!({"SubnetId":address["SubnetId"],"Description":format!("Route 53 Resolver: {endpoint}")});
            if let Some(ip) = address.get("Ip") {
                request["PrivateIpAddress"] = ip.clone();
            }
            for (i, group) in groups.iter().enumerate() {
                request[format!("SecurityGroupId.{}", i + 1)] = group.clone();
            }
            let mut interface = create_interface(&tx, ctx, &request).map_err(owner_error)?;
            interface["status"] = json!("in-use");
            interface["requesterManaged"] = json!(true);
            interface["requesterId"] = json!("amazon-route53-resolver");
            let id = required(&interface, "networkInterfaceId")?;
            save(&tx, ctx, "network-interface", id, &interface)?;
            tx.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='network-interface' AND id=?3",params![ctx.account,ctx.region,id,json!({"runtime":"resolver","resolverOwner":owner}).to_string()])?;
            result[index] = json!({"IpId":format!("rni-{}",&id[4..]),"SubnetId":interface["subnetId"],"Ip":interface["privateIpAddress"],"NetworkInterfaceId":id,"Status":"ATTACHED","StatusMessage":"This IP address is operational."});
        }
    }
    let response = json!({"HostVPCId":vpc,"IpAddresses":result});
    tx.execute("INSERT INTO ec2_resolver_networks(account,region,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,owner,network.to_string(),response.to_string()])?;
    tx.commit()?;
    Ok(response)
}
