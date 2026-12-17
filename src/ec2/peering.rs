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
            | "DescribeStaleSecurityGroups"
            | "DescribeSecurityGroupReferences"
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
fn active_connection(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
    account: &str,
    peer_vpc: &str,
) -> Result<Option<Value>, Error> {
    Ok(list(db, ctx, KIND)?.into_iter().find(|connection| {
        connection["status"]["code"] == "active"
            && remote(ctx, connection, vpc).is_ok_and(|info| {
                info["ownerId"] == account
                    && info["region"] == ctx.region
                    && info["vpcId"] == peer_vpc
            })
    }))
}
fn optional_group(db: &Connection, ctx: &Context, id: &str) -> Result<Option<Value>, Error> {
    match load(db, ctx, "security-group", id) {
        Ok(group) => Ok(Some(group)),
        Err(error) if error.code == "InvalidGroup.NotFound" => Ok(None),
        Err(error) => Err(error),
    }
}
// Authorize supplies the account explicitly. ModifySecurityGroupRules only has
// a group ID, so it may resolve that ID in an actively peered account.
pub(super) fn group(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
    reference: &Value,
) -> Result<Value, Error> {
    let id = required(reference, "groupId")?;
    let owner = reference["userId"].as_str();
    if owner.is_none_or(|owner| owner == ctx.account)
        && let Some(group) = optional_group(db, ctx, id)?
        && group["vpcId"] == vpc
    {
        return Ok(json!({"groupId":id,"userId":ctx.account,"vpcId":vpc}));
    }
    for connection in list(db, ctx, KIND)? {
        if connection["status"]["code"] != "active" {
            continue;
        }
        let Ok(info) = remote(ctx, &connection, vpc) else {
            continue;
        };
        if info["region"] != ctx.region || owner.is_some_and(|owner| info["ownerId"] != owner) {
            continue;
        }
        let scope = context(ctx, info);
        if let Some(group) = optional_group(db, &scope, id)?
            && group["vpcId"] == info["vpcId"]
        {
            return Ok(
                json!({"groupId":id,"userId":scope.account,"vpcId":info["vpcId"],"vpcPeeringConnectionId":connection["vpcPeeringConnectionId"],"peeringStatus":"active"}),
            );
        }
    }
    Err(missing("security-group", id))
}
// A reference follows the VPC pair, not the lifetime of one connection. Reads
// overlay the current peering, while retaining stale rules for explicit revoke.
pub(super) fn refresh_reference(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
    reference: &mut Value,
) -> Result<bool, Error> {
    let scope = Context {
        account: reference["userId"].as_str().unwrap_or(&ctx.account).into(),
        ..ctx.clone()
    };
    let group = optional_group(db, &scope, text(reference, "groupId"))?;
    let peer_vpc = reference["vpcId"].as_str().unwrap_or(vpc);
    if scope.account == ctx.account && peer_vpc == vpc {
        return Ok(group.is_some_and(|group| group["vpcId"] == vpc));
    }
    if let Some(connection) = active_connection(db, ctx, vpc, &scope.account, peer_vpc)? {
        let exists = group.is_some_and(|group| group["vpcId"] == peer_vpc);
        reference["vpcPeeringConnectionId"] = connection["vpcPeeringConnectionId"].clone();
        reference["peeringStatus"] = json!("active");
        return Ok(exists);
    }
    let status = if let Some(id) = reference["vpcPeeringConnectionId"].as_str() {
        match load(db, ctx, KIND, id) {
            Ok(connection) => connection["status"]["code"].clone(),
            Err(error) if error.code == "InvalidVpcPeeringConnectionID.NotFound" => {
                json!("deleted")
            }
            Err(error) => return Err(error),
        }
    } else {
        json!("deleted")
    };
    reference["peeringStatus"] = status;
    Ok(false)
}
pub(super) fn refresh_rules(
    db: &Connection,
    ctx: &Context,
    rules: &mut [Value],
) -> Result<(), Error> {
    for rule in rules {
        if rule["referencedGroupInfo"].is_object() {
            let group = load(db, ctx, "security-group", text(rule, "groupId"))?;
            refresh_reference(
                db,
                ctx,
                text(&group, "vpcId"),
                &mut rule["referencedGroupInfo"],
            )?;
        }
    }
    Ok(())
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
    if connection["status"]["code"] == "active" {
        // Recreated peering restores references between the same VPCs. Persist
        // the new connection ID so a later deletion reports the correct one.
        for (_, side) in SIDES {
            let scope = context(ctx, &connection[side]);
            let vpc = text(&connection[side], "vpcId");
            let other = remote(&scope, connection, vpc)?;
            if other["region"] != scope.region {
                continue;
            }
            for mut rule in list(db, &scope, "security-group-rule")? {
                let reference = &rule["referencedGroupInfo"];
                if reference["userId"] == other["ownerId"]
                    && reference["vpcId"] == other["vpcId"]
                    && reference["vpcPeeringConnectionId"] != id
                    && load(db, &scope, "security-group", text(&rule, "groupId"))?["vpcId"] == vpc
                {
                    rule["referencedGroupInfo"]["vpcPeeringConnectionId"] = json!(id);
                    rule["referencedGroupInfo"]["peeringStatus"] = json!("active");
                    save(
                        db,
                        &scope,
                        "security-group-rule",
                        text(&rule, "securityGroupRuleId"),
                        &rule,
                    )?;
                }
            }
        }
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
    if action == "DescribeStaleSecurityGroups" {
        let vpc = required(input, "VpcId")?;
        load(db, ctx, "vpc", vpc)?;
        let rules = list(db, ctx, "security-group-rule")?;
        let mut found = vec![];
        for group in list(db, ctx, "security-group")?
            .into_iter()
            .filter(|group| group["vpcId"] == vpc)
        {
            let mut row = json!({"groupId":group["groupId"],"groupName":group["groupName"],"description":group["groupDescription"],"vpcId":vpc,"staleIpPermissions":[],"staleIpPermissionsEgress":[]});
            for mut rule in rules
                .iter()
                .filter(|rule| {
                    rule["groupId"] == group["groupId"] && rule["referencedGroupInfo"].is_object()
                })
                .cloned()
            {
                if !refresh_reference(db, ctx, vpc, &mut rule["referencedGroupInfo"])? {
                    let key = if rule["isEgress"] == true {
                        "staleIpPermissionsEgress"
                    } else {
                        "staleIpPermissions"
                    };
                    row[key]
                        .as_array_mut()
                        .expect("permissions")
                        .push(permission(&rule));
                }
            }
            if !row["staleIpPermissions"]
                .as_array()
                .expect("permissions")
                .is_empty()
                || !row["staleIpPermissionsEgress"]
                    .as_array()
                    .expect("permissions")
                    .is_empty()
            {
                found.push(row);
            }
        }
        let offset = input["NextToken"]
            .as_str()
            .unwrap_or("0")
            .parse::<usize>()
            .map_err(|_| invalid("Invalid NextToken"))?;
        let size = input["MaxResults"]
            .as_str()
            .unwrap_or("255")
            .parse::<usize>()
            .map_err(|_| invalid("Invalid MaxResults"))?;
        if !(5..=255).contains(&size) || offset > found.len() {
            return Err(invalid("Invalid pagination"));
        }
        let end = offset.saturating_add(size).min(found.len());
        let mut result = json!({"staleSecurityGroupSet":found[offset..end]});
        if end < found.len() {
            result["nextToken"] = json!(end.to_string());
        }
        return Ok(result);
    }
    if action == "DescribeSecurityGroupReferences" {
        let ids = values(input, "GroupId");
        if ids.is_empty() {
            return Err(invalid("GroupId is required"));
        }
        let connections = list(db, ctx, KIND)?;
        let mut found = vec![];
        let mut seen = std::collections::HashSet::new();
        for id in ids {
            let group = load(db, ctx, "security-group", &id)?;
            for connection in connections
                .iter()
                .filter(|connection| connection["status"]["code"] == "active")
            {
                let Ok(info) = remote(ctx, connection, text(&group, "vpcId")) else {
                    continue;
                };
                if info["region"] != ctx.region {
                    continue;
                }
                let scope = context(ctx, info);
                for rule in list(db, &scope, "security-group-rule")? {
                    if rule["referencedGroupInfo"]["groupId"] == id
                        && rule["referencedGroupInfo"]["userId"] == ctx.account
                    {
                        let referencing =
                            load(db, &scope, "security-group", text(&rule, "groupId"))?;
                        if referencing["vpcId"] == info["vpcId"]
                            && seen.insert((
                                id.clone(),
                                text(connection, "vpcPeeringConnectionId").to_owned(),
                            ))
                        {
                            found.push(json!({"groupId":id,"referencingVpcId":info["vpcId"],"vpcPeeringConnectionId":connection["vpcPeeringConnectionId"]}));
                        }
                    }
                }
            }
        }
        return Ok(json!({"securityGroupReferenceSet":found}));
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
            || !ctx.regions().0.contains(&peer_ctx.region.as_str())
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
