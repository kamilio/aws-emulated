//! Transit gateway route selection. These records do not forward host traffic.
use super::*;

const STATIC: &str = "transit-gateway-route";
const ATTACHMENT: &str = "transit-gateway-attachment";

// A slash separates the table ID and CIDR. The next byte after '/' is '0',
// so both bounds use the EC2 catalog's account/region/kind/id primary key.
pub(super) fn clear(db: &Connection, ctx: &Context, table: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id>=?4 AND id<?5",
        params![
            ctx.account,
            ctx.region,
            STATIC,
            format!("{table}/"),
            format!("{table}0")
        ],
    )?;
    Ok(())
}

pub(super) fn detach(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET document=json_remove(json_set(document,'$.state','blackhole'),'$.transitGatewayAttachments')
        WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(document,'$.transitGatewayAttachments[0].transitGatewayAttachmentId')=?4",
        params![ctx.account,ctx.region,STATIC,id])?;
    Ok(())
}

fn network(raw: &str) -> Result<IpNet, Error> {
    raw.parse::<IpNet>()
        .map(|n| n.trunc())
        .map_err(|_| invalid("Invalid destination CIDR"))
}

fn target(attachment: &Value) -> Value {
    json!({"resourceType":"vpc","resourceId":attachment["vpcId"],
        "transitGatewayAttachmentId":attachment["transitGatewayAttachmentId"]})
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let table = required(input, "TransitGatewayRouteTableId")?;
    let owner = load(db, ctx, "transit-gateway-route-table", table)?;
    if action == "SearchTransitGatewayRoutes" {
        return search(db, ctx, table, input);
    }
    let destination = network(required(input, "DestinationCidrBlock")?)?;
    let key = format!("{table}/{destination}");
    let stored:Option<String>=db.query_row(
        "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
        params![ctx.account,ctx.region,STATIC,key],|r|r.get(0)).optional()?;
    match (action, stored) {
        ("CreateTransitGatewayRoute", Some(_)) => {
            return Err(Error::new(
                "RouteAlreadyExists",
                "A static route already exists for this destination",
            ));
        }
        ("DeleteTransitGatewayRoute" | "ReplaceTransitGatewayRoute", None) => {
            return Err(Error::new(
                "InvalidRoute.NotFound",
                "No static route for this destination",
            ));
        }
        ("DeleteTransitGatewayRoute", Some(raw)) => {
            let mut route: Value = serde_json::from_str(&raw)?;
            remove(db, ctx, STATIC, &key)?;
            route["state"] = json!("deleted");
            return Ok(json!({"route":route}));
        }
        _ => (),
    }
    let blackhole = boolean(input["Blackhole"].as_str().unwrap_or("false"))?;
    let mut route =
        json!({"destinationCidrBlock":destination.to_string(),"type":"static","state":"blackhole"});
    match (blackhole, input["TransitGatewayAttachmentId"].as_str()) {
        (true, None) => (),
        (false, Some(id)) => {
            let attachment = load(db, ctx, ATTACHMENT, id)?;
            if attachment["state"] != "available"
                || attachment["transitGatewayId"] != owner["transitGatewayId"]
            {
                return Err(invalid(
                    "Attachment must be available on the same transit gateway",
                ));
            }
            route["state"] = json!("active");
            route["transitGatewayAttachments"] = json!([target(&attachment)]);
        }
        _ => {
            return Err(invalid(
                "Specify either a transit gateway attachment or Blackhole=true",
            ));
        }
    }
    save(db, ctx, STATIC, &key, &route)?;
    Ok(json!({"route":route}))
}

fn search(db: &Connection, ctx: &Context, table: &str, input: &Value) -> Result<Value, Error> {
    let mut routes = BTreeMap::new();
    let mut query = db.prepare(
        "SELECT kind,document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind IN (?3,?4)
        AND id>=?5 AND id<?6 ORDER BY kind DESC,id",
    )?;
    let rows = query.query_map(
        params![
            ctx.account,
            ctx.region,
            STATIC,
            "transit-gateway-propagation",
            format!("{table}/"),
            format!("{table}0")
        ],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    )?;
    for row in rows {
        let (kind, raw) = row?;
        let doc: Value = serde_json::from_str(&raw)?;
        if kind == STATIC {
            routes.insert(network(required(&doc, "destinationCidrBlock")?)?, doc);
        } else if doc["state"] == "enabled" {
            let attachment = load(
                db,
                ctx,
                ATTACHMENT,
                required(&doc, "transitGatewayAttachmentId")?,
            )?;
            let vpc = load(db, ctx, "vpc", required(&attachment, "vpcId")?)?;
            for (set, field, state) in [
                ("cidrBlockAssociationSet", "cidrBlock", "cidrBlockState"),
                (
                    "ipv6CidrBlockAssociationSet",
                    "ipv6CidrBlock",
                    "ipv6CidrBlockState",
                ),
            ] {
                if field == "ipv6CidrBlock" && attachment["options"]["ipv6Support"] != "enable" {
                    continue;
                }
                for block in vpc[set]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|b| b[state]["state"] == "associated")
                {
                    let cidr = network(required(block, field)?)?;
                    // Static entries override equal propagated prefixes until deletion.
                    routes.entry(cidr).or_insert_with(||json!({"destinationCidrBlock":cidr.to_string(),"type":"propagated","state":"active","transitGatewayAttachments":[target(&attachment)]}));
                }
            }
        }
    }
    let mut longest = None;
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        let terms = values(&filter, "Value");
        if terms.is_empty() {
            return Err(invalid("Route filter needs values"));
        }
        match name {
            "route-search.exact-match"
            | "route-search.subnet-of-match"
            | "route-search.supernet-of-match"
            | "route-search.longest-prefix-match" => {
                let nets = terms
                    .iter()
                    .map(|t| network(t))
                    .collect::<Result<Vec<_>, _>>()?;
                if name == "route-search.longest-prefix-match" {
                    longest = Some(nets);
                    continue;
                }
                routes.retain(|cidr, _| {
                    nets.iter().any(|net| match name {
                        "route-search.exact-match" => cidr == net,
                        "route-search.subnet-of-match" => net.contains(cidr),
                        _ => cidr.contains(net),
                    })
                });
            }
            "type" | "state" => routes.retain(|_, r| terms.iter().any(|term| r[name] == *term)),
            "attachment.resource-id"
            | "attachment.resource-type"
            | "attachment.transit-gateway-attachment-id" => {
                let field = match name {
                    "attachment.resource-id" => "resourceId",
                    "attachment.resource-type" => "resourceType",
                    _ => "transitGatewayAttachmentId",
                };
                routes.retain(|_, r| {
                    terms
                        .iter()
                        .any(|term| r["transitGatewayAttachments"][0][field] == *term)
                });
            }
            "prefix-list-id" => {
                return Err(Error::unsupported("Transit gateway prefix list references"));
            }
            _ => return Err(invalid("Unsupported transit gateway route filter")),
        }
    }
    if let Some(nets) = longest {
        let best: Vec<_> = nets
            .iter()
            .filter_map(|net| {
                routes
                    .keys()
                    .filter(|r| r.contains(net))
                    .max_by_key(|r| r.prefix_len())
                    .copied()
            })
            .collect();
        routes.retain(|cidr, _| best.contains(cidr));
    }
    let mut page = endpoints::page(routes.into_values().collect(), input, "routeSet")?;
    page["additionalRoutesAvailable"] = json!(page.get("nextToken").is_some());
    Ok(page)
}

pub(super) fn attached(
    db: &Connection,
    ctx: &Context,
    gateway: &str,
    vpc: &str,
) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2
        AND kind='transit-gateway-attachment' AND json_extract(document,'$.transitGatewayId')=?3
        AND json_extract(document,'$.vpcId')=?4 AND json_extract(document,'$.state')='available')",
        params![ctx.account, ctx.region, gateway, vpc],
        |r| r.get(0),
    )?)
}
