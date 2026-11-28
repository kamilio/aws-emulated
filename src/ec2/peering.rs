use super::*;

const KIND: &str = "vpc-peering-connection";
const SIDES: [(&str, &str); 2] = [
    ("Requester", "requesterVpcInfo"),
    ("Accepter", "accepterVpcInfo"),
];

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateVpcPeeringConnection"
            | "AcceptVpcPeeringConnection"
            | "RejectVpcPeeringConnection"
            | "DeleteVpcPeeringConnection"
            | "DescribeVpcPeeringConnections"
            | "ModifyVpcPeeringConnectionOptions"
    )
}
fn owner(ctx: &Context, info: &Value) -> bool {
    info["ownerId"] == ctx.account && info["region"] == ctx.region
}
fn context(ctx: &Context, info: &Value) -> Context {
    Context {
        account: text(info, "ownerId").into(),
        region: text(info, "region").into(),
        ..ctx.clone()
    }
}
pub(super) fn remote<'a>(
    ctx: &Context,
    connection: &'a Value,
    vpc: &str,
) -> Result<&'a Value, Error> {
    for (local, remote) in [
        ("requesterVpcInfo", "accepterVpcInfo"),
        ("accepterVpcInfo", "requesterVpcInfo"),
    ] {
        if owner(ctx, &connection[local]) && connection[local]["vpcId"] == vpc {
            return Ok(&connection[remote]);
        }
    }
    Err(invalid("VPC is not an endpoint of this peering connection"))
}
fn status(connection: &mut Value, code: &str) {
    connection["status"] = json!({"code":code,"message":match code {
        "active" => "Active", "pending-acceptance" => "Pending Acceptance", "failed" => "VPC CIDR blocks overlap", "rejected" => "Rejected by accepter", "expired" => "Peering request expired", _ => "Deleted",
    }});
    if code != "pending-acceptance" {
        connection
            .as_object_mut()
            .expect("peering")
            .remove("expirationTime");
    }
}
// Both participants see the same connection state, but tags belong to each scope.
fn sync(db: &Connection, ctx: &Context, connection: &Value) -> Result<(), Error> {
    let id = text(connection, "vpcPeeringConnectionId");
    let mut visited = std::collections::HashSet::new();
    for (_, side) in SIDES {
        let scope = context(ctx, &connection[side]);
        if !visited.insert((scope.account.clone(), scope.region.clone())) {
            continue;
        }
        let old = load(db, &scope, KIND, id)?;
        let mut value = connection.clone();
        value["tagSet"] = old["tagSet"].clone();
        save(db, &scope, KIND, id, &value)?;
    }
    Ok(())
}
pub(super) fn delete_vpc(db: &Connection, ctx: &Context, vpc: &str) -> Result<(), Error> {
    for mut connection in list(db, ctx, KIND)? {
        if remote(ctx, &connection, vpc).is_ok() {
            status(&mut connection, "deleted");
            sync(db, ctx, &connection)?;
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
    for mut connection in list(db, ctx, KIND)? {
        if connection["status"]["code"] == "pending-acceptance"
            && connection["expirationTime"].as_str().is_some_and(|time| {
                chrono::DateTime::parse_from_rfc3339(time)
                    .is_ok_and(|time| time <= chrono::Utc::now())
            })
        {
            status(&mut connection, "expired");
            sync(db, ctx, &connection)?;
        }
    }
    if action == "CreateVpcPeeringConnection" {
        let vpc = load(db, ctx, "vpc", required(input, "VpcId")?)?;
        let peer_ctx = Context {
            account: input["PeerOwnerId"].as_str().unwrap_or(&ctx.account).into(),
            region: input["PeerRegion"].as_str().unwrap_or(&ctx.region).into(),
            ..ctx.clone()
        };
        if peer_ctx.account.len() != 12 || !peer_ctx.account.bytes().all(|c| c.is_ascii_digit()) {
            return Err(invalid("PeerOwnerId must contain 12 digits"));
        }
        if peer_ctx.partition() != ctx.partition()
            || !regions(ctx).0.contains(&peer_ctx.region.as_str())
        {
            return Err(invalid("Invalid peer region"));
        }
        let peer = load(db, &peer_ctx, "vpc", required(input, "PeerVpcId")?)?;
        if peer_ctx.account == ctx.account
            && peer_ctx.region == ctx.region
            && peer["vpcId"] == vpc["vpcId"]
        {
            return Err(invalid("A VPC cannot peer with itself"));
        }
        for connection in list(db, ctx, KIND)? {
            if matches!(
                text(&connection["status"], "code"),
                "pending-acceptance" | "active"
            ) && remote(ctx, &connection, text(&vpc, "vpcId")).is_ok_and(|other| {
                other["vpcId"] == peer["vpcId"]
                    && other["ownerId"] == peer_ctx.account
                    && other["region"] == peer_ctx.region
            }) {
                return Err(Error::new(
                    "VpcPeeringConnectionAlreadyExists",
                    "A peering connection already exists between these VPCs",
                ));
            }
        }
        let info = |vpc: &Value, ctx: &Context| json!({"vpcId":vpc["vpcId"],"ownerId":ctx.account,"region":ctx.region,"cidrBlock":vpc["cidrBlock"],"cidrBlockSet":[{"cidrBlock":vpc["cidrBlock"]}],"ipv6CidrBlockSet":[],"peeringOptions":{"allowDnsResolutionFromRemoteVpc":false,"allowEgressFromLocalClassicLinkToRemoteVpc":false,"allowEgressFromLocalVpcToRemoteClassicLink":false}});
        let id = new_id("pcx");
        let mut connection = json!({"vpcPeeringConnectionId":id,"requesterVpcInfo":info(&vpc, ctx),"accepterVpcInfo":info(&peer, &peer_ctx),"tagSet":tags(input, KIND)?,"expirationTime":(chrono::Utc::now()+chrono::Duration::days(7)).to_rfc3339()});
        let a = cidr(text(&vpc, "cidrBlock"))?;
        let b = cidr(text(&peer, "cidrBlock"))?;
        status(
            &mut connection,
            if a.contains(&b.network()) || b.contains(&a.network()) {
                "failed"
            } else {
                "pending-acceptance"
            },
        );
        save(db, ctx, KIND, &id, &connection)?;
        if peer_ctx.account != ctx.account || peer_ctx.region != ctx.region {
            let mut view = connection.clone();
            view["tagSet"] = json!([]);
            save(db, &peer_ctx, KIND, &id, &view)?;
        }
        return Ok(json!({"vpcPeeringConnection":connection}));
    }
    if action == "DescribeVpcPeeringConnections" {
        let rows = selected(db, ctx, KIND, "VpcPeeringConnectionId", input)?;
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
        if !(5..=1000).contains(&size) || offset > rows.len() {
            return Err(invalid("Invalid pagination"));
        }
        let end = offset.saturating_add(size).min(rows.len());
        let mut result = json!({"vpcPeeringConnectionSet":rows[offset..end]});
        if end < rows.len() {
            result["nextToken"] = json!(end.to_string());
        }
        return Ok(result);
    }
    let id = required(input, "VpcPeeringConnectionId")?;
    let mut connection = load(db, ctx, KIND, id)?;
    let current = text(&connection["status"], "code");
    if action == "ModifyVpcPeeringConnectionOptions" {
        if current != "active" {
            return Err(Error::new(
                "InvalidStateTransition",
                "Peering connection must be active",
            ));
        }
        let mut changed = false;
        let mut result = json!({});
        for (request, side) in SIDES {
            let prefix = format!("{request}PeeringConnectionOptions.");
            for (key, value) in input
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(key, _)| key.starts_with(&prefix))
            {
                if !owner(ctx, &connection[side]) {
                    return Err(Error::new(
                        "OperationNotPermitted",
                        "Only the local VPC owner can modify its peering options",
                    ));
                }
                let field = key.strip_prefix(&prefix).expect("option prefix");
                let supported = matches!(
                    field,
                    "AllowDnsResolutionFromRemoteVpc"
                        | "AllowEgressFromLocalClassicLinkToRemoteVpc"
                        | "AllowEgressFromLocalVpcToRemoteClassicLink"
                        | "AllowMultipathResilience"
                );
                if !supported {
                    return Err(Error::unsupported(field));
                }
                let value = boolean(value.as_str().unwrap_or_default())?;
                if value && field != "AllowDnsResolutionFromRemoteVpc" {
                    return Err(Error::unsupported(field));
                }
                let field = format!("{}{}", field[..1].to_ascii_lowercase(), &field[1..]);
                connection[side]["peeringOptions"][field] = json!(value);
                changed = true;
            }
            let field = format!("{}PeeringConnectionOptions", request.to_ascii_lowercase());
            result[field] = connection[side]["peeringOptions"].clone();
        }
        if !changed {
            return Err(invalid("No peering options supplied"));
        }
        sync(db, ctx, &connection)?;
        return Ok(result);
    }
    let next = match action {
        "AcceptVpcPeeringConnection" | "RejectVpcPeeringConnection" => {
            if !owner(ctx, &connection["accepterVpcInfo"]) {
                return Err(Error::new(
                    "OperationNotPermitted",
                    "Only the accepter VPC owner can accept or reject this request",
                ));
            }
            if current != "pending-acceptance" {
                return Err(Error::new(
                    "InvalidStateTransition",
                    "Peering request is not pending acceptance",
                ));
            }
            if action == "AcceptVpcPeeringConnection" {
                "active"
            } else {
                "rejected"
            }
        }
        _ => {
            if current == "pending-acceptance" && !owner(ctx, &connection["requesterVpcInfo"]) {
                return Err(Error::new(
                    "OperationNotPermitted",
                    "Only the requester can delete a pending request",
                ));
            }
            if !matches!(current, "active" | "pending-acceptance" | "deleted") {
                return Err(Error::new(
                    "InvalidStateTransition",
                    "Peering connection cannot be deleted in its current state",
                ));
            }
            "deleted"
        }
    };
    status(&mut connection, next);
    sync(db, ctx, &connection)?;
    Ok(if action == "AcceptVpcPeeringConnection" {
        json!({"vpcPeeringConnection":connection})
    } else {
        json!({"return":true})
    })
}
