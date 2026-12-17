//! Regional Transit Gateway control plane; packet forwarding is unsupported.
use super::*;

const GATEWAY: &str = "transit-gateway";
const TABLE: &str = "transit-gateway-route-table";

fn table(gateway: &str, tags: Value) -> Value {
    json!({"transitGatewayRouteTableId":new_id("tgw-rtb"),"transitGatewayId":gateway,
        "creationTime":chrono::Utc::now().to_rfc3339(),"state":"available","tagSet":tags,
        "defaultAssociationRouteTable":false,"defaultPropagationRouteTable":false})
}

fn options(input: &Value, opts: &mut Value) -> Result<(), Error> {
    if input.get("Options.EncryptionSupport").is_some() {
        return Err(Error::unsupported("Transit gateway encryption"));
    }
    if let Some(asn) = input["Options.AmazonSideAsn"].as_str() {
        let asn = asn
            .parse::<u32>()
            .map_err(|_| invalid("Invalid AmazonSideAsn"))?;
        if !matches!(asn,64512..=65534|4200000000..=4294967294) {
            return Err(invalid("AmazonSideAsn must be a private ASN"));
        }
        opts["amazonSideAsn"] = json!(asn);
    }
    for (field, key) in [
        (
            "Options.AutoAcceptSharedAttachments",
            "autoAcceptSharedAttachments",
        ),
        (
            "Options.DefaultRouteTableAssociation",
            "defaultRouteTableAssociation",
        ),
        (
            "Options.DefaultRouteTablePropagation",
            "defaultRouteTablePropagation",
        ),
        ("Options.DnsSupport", "dnsSupport"),
        ("Options.MulticastSupport", "multicastSupport"),
        ("Options.VpnEcmpSupport", "vpnEcmpSupport"),
    ] {
        if let Some(value) = input[field].as_str() {
            if !matches!(value, "enable" | "disable") {
                return Err(invalid("Expected enable or disable"));
            }
            opts[key] = json!(value);
        }
    }
    let mut blocks: Vec<IpNet> = opts["transitGatewayCidrBlocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            v.as_str()
                .unwrap_or_default()
                .parse()
                .map_err(|_| invalid("Invalid stored transit gateway CIDR"))
        })
        .collect::<Result<_, _>>()?;
    for raw in values(input, "Options.RemoveTransitGatewayCidrBlocks") {
        let pos = blocks
            .iter()
            .position(|b| b.to_string() == raw)
            .ok_or_else(|| invalid("Unknown transit gateway CIDR"))?;
        blocks.remove(pos);
    }
    for raw in values(input, "Options.TransitGatewayCidrBlocks")
        .into_iter()
        .chain(values(input, "Options.AddTransitGatewayCidrBlocks"))
    {
        let block = raw
            .parse::<IpNet>()
            .map_err(|_| invalid("Invalid transit gateway CIDR"))?
            .trunc();
        if block.prefix_len() > if block.addr().is_ipv4() { 24 } else { 64 }
            || blocks
                .iter()
                .any(|other| other.contains(&block) || block.contains(other))
        {
            return Err(invalid(
                "Transit gateway CIDR is too small or overlaps another block",
            ));
        }
        blocks.push(block);
    }
    opts["transitGatewayCidrBlocks"] =
        json!(blocks.iter().map(IpNet::to_string).collect::<Vec<_>>());
    Ok(())
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "DescribeTransitGateways" => {
            return endpoints::page(
                selected(db, ctx, GATEWAY, "TransitGatewayIds", input)?,
                input,
                "transitGatewaySet",
            );
        }
        "DescribeTransitGatewayRouteTables" => {
            return endpoints::page(
                selected(db, ctx, TABLE, "TransitGatewayRouteTableIds", input)?,
                input,
                "transitGatewayRouteTables",
            );
        }
        "CreateTransitGatewayRouteTable" => {
            let id = required(input, "TransitGatewayId")?;
            load(db, ctx, GATEWAY, id)?;
            let row = table(id, tags(input, TABLE)?);
            save(
                db,
                ctx,
                TABLE,
                text(&row, "transitGatewayRouteTableId"),
                &row,
            )?;
            return Ok(json!({"transitGatewayRouteTable":row}));
        }
        "DeleteTransitGatewayRouteTable" => {
            let id = required(input, "TransitGatewayRouteTableId")?;
            let mut row = load(db, ctx, TABLE, id)?;
            if row["defaultAssociationRouteTable"] == true
                || row["defaultPropagationRouteTable"] == true
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "Change the gateway defaults before deleting this table",
                ));
            }
            for kind in ["transit-gateway-association", "transit-gateway-propagation"] {
                if list(db,ctx,kind)?.iter().any(|a|a["transitGatewayRouteTableId"]==id) {
                    return Err(Error::new("DependencyViolation","Route table has attachment associations or propagations"));
                }
            }
            transit_routes::clear(db, ctx, id)?;
            remove(db, ctx, TABLE, id)?;
            row["state"] = json!("deleted");
            return Ok(json!({"transitGatewayRouteTable":row}));
        }
        _ => (),
    }
    let creating = action == "CreateTransitGateway";
    let id = if creating {
        new_id("tgw")
    } else {
        required(input, "TransitGatewayId")?.to_owned()
    };
    let mut gateway = if creating {
        json!({"transitGatewayId":id,"transitGatewayArn":format!("arn:{}:ec2:{}:{}:transit-gateway/{}",ctx.partition(),ctx.region,ctx.account,id),
        "ownerId":ctx.account,"creationTime":chrono::Utc::now().to_rfc3339(),"state":"available","tagSet":tags(input,GATEWAY)?,
        "options":{"amazonSideAsn":64512,"autoAcceptSharedAttachments":"disable","defaultRouteTableAssociation":"enable",
        "defaultRouteTablePropagation":"enable","dnsSupport":"enable","vpnEcmpSupport":"enable","multicastSupport":"disable","transitGatewayCidrBlocks":[]}})
    } else {
        load(db, ctx, GATEWAY, &id)?
    };
    if action == "DeleteTransitGateway" {
        if list(db,ctx,"transit-gateway-attachment")?.iter().any(|a|a["transitGatewayId"]==id) {
            return Err(Error::new("DependencyViolation","Transit gateway has VPC attachments"));
        }
        for row in list(db, ctx, TABLE)?
            .iter()
            .filter(|r| r["transitGatewayId"] == id)
        {
            transit_routes::clear(db, ctx, text(row, "transitGatewayRouteTableId"))?;
            remove(db, ctx, TABLE, text(row, "transitGatewayRouteTableId"))?;
        }
        remove(db, ctx, GATEWAY, &id)?;
        gateway["state"] = json!("deleted");
        return Ok(json!({"transitGateway":gateway}));
    }
    if let Some(description) = input.get("Description") {
        gateway["description"] = description.clone();
    }
    let opts = &mut gateway["options"];
    options(input, opts)?;
    // AWS shares one generated table when both defaults are enabled.
    let mut generated = None;
    for (flag, field, key, marker) in [
        (
            "defaultRouteTableAssociation",
            "Options.AssociationDefaultRouteTableId",
            "associationDefaultRouteTableId",
            "defaultAssociationRouteTable",
        ),
        (
            "defaultRouteTablePropagation",
            "Options.PropagationDefaultRouteTableId",
            "propagationDefaultRouteTableId",
            "defaultPropagationRouteTable",
        ),
    ] {
        let prior = opts[key].as_str();
        let desired = if opts[flag] == "disable" {
            if input.get(field).is_some() {
                return Err(invalid("Cannot select a disabled default table"));
            }
            None
        } else if let Some(target) = input[field].as_str().or(prior) {
            Some(target.to_owned())
        } else {
            if generated.is_none() {
                let row = table(&id, json!([]));
                let default = text(&row, "transitGatewayRouteTableId");
                save(db, ctx, TABLE, default, &row)?;
                generated = Some(default.to_owned());
            }
            generated.clone()
        };
        if prior == desired.as_deref() {
            continue;
        }
        if let Some(old) = prior {
            let mut row = load(db, ctx, TABLE, old)?;
            row[marker] = json!(false);
            save(db, ctx, TABLE, old, &row)?;
        }
        if let Some(new) = desired {
            let mut row = load(db, ctx, TABLE, &new)?;
            if row["transitGatewayId"] != id {
                return Err(invalid(
                    "Default route table belongs to another transit gateway",
                ));
            }
            row[marker] = json!(true);
            save(db, ctx, TABLE, &new, &row)?;
            opts[key] = json!(new);
        } else {
            opts.as_object_mut().unwrap().remove(key);
        }
    }
    save(db, ctx, GATEWAY, &id, &gateway)?;
    Ok(json!({"transitGateway":gateway}))
}
