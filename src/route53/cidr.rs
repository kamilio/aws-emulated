use super::*;

fn named(value: &str, max: usize) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > max
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    {
        return Err(invalid("Invalid CIDR collection or location name"));
    }
    Ok(())
}
fn block(value: &str) -> Result<String, Error> {
    let net = value
        .parse::<ipnet::IpNet>()
        .map_err(|_| invalid("Invalid CIDR block"))?;
    let max = if net.addr().is_ipv4() { 24 } else { 48 };
    if !(1..=max).contains(&net.prefix_len()) {
        return Err(invalid(
            "Route 53 CIDR prefixes must be /1 to /24 for IPv4 or /1 to /48 for IPv6",
        ));
    }
    Ok(net.trunc().to_string())
}

pub(super) fn location(
    db: &Connection,
    account: &str,
    id: &str,
    subnet: ipnet::IpNet,
) -> Result<Option<String>, Error> {
    let blocks: String = db.query_row(
        "SELECT blocks FROM route53_cidr_collections WHERE account=?1 AND id=?2",
        params![account, id],
        |row| row.get(0),
    )?;
    let mut blocks: BTreeMap<String, String> = serde_json::from_str(&blocks)?;
    // Look up canonical prefixes from most to least specific, regardless of collection size.
    let mut current = Some(subnet);
    while let Some(net) = current {
        if let Some(name) = blocks.remove(&net.to_string()) {
            return Ok(Some(name));
        }
        current = net.supernet();
    }
    Ok(None)
}

fn missing(code: &str) -> Error {
    let mut error = Error::new(code, "CIDR resource does not exist");
    error.status = StatusCode::NOT_FOUND;
    error
}
pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
) -> Result<(Value, BTreeMap<String, String>), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,blocks FROM route53_cidr_collections WHERE account=?1 AND id=?2",
            params![ctx.account, identifier],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (document, blocks) = row.ok_or_else(|| missing("NoSuchCidrCollectionException"))?;
    Ok((
        serde_json::from_str(&document)?,
        serde_json::from_str(&blocks)?,
    ))
}
fn page(
    db: &Connection,
    ctx: &Context,
    scope: &str,
    query: &Value,
    key: &str,
    rows: Vec<Value>,
) -> Result<Value, Error> {
    let max = integer(query, "maxresults", 100, 100)? as usize;
    if max == 0 {
        return Err(invalid("MaxResults must be positive"));
    }
    let start = if let Some(token) = query.get("nexttoken") {
        db.query_row(
            "SELECT position FROM route53_cidr_pages WHERE token=?1 AND account=?2 AND scope=?3",
            params![token.as_str().unwrap_or_default(), ctx.account, scope],
            |r| r.get::<_, u32>(0),
        )
        .optional()?
        .ok_or_else(|| invalid("Invalid NextToken"))? as usize
    } else {
        0
    };
    let mut out = json!({key:rows.iter().skip(start).take(max).collect::<Vec<_>>()});
    if start + max < rows.len() {
        let token = uuid::Uuid::new_v4().to_string();
        db.execute(
            "INSERT INTO route53_cidr_pages(token,account,scope,position) VALUES(?1,?2,?3,?4)",
            params![token, ctx.account, scope, (start + max) as i64],
        )?;
        out["NextToken"] = json!(token);
    }
    Ok(out)
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    parts: &[&str],
    query: &Value,
    input: &Value,
) -> Result<(StatusCode, &'static str, Value), Error> {
    if let Some(identifier) = parts.get(1) {
        if uuid::Uuid::parse_str(identifier).is_err() {
            return Err(invalid("Invalid CIDR collection UUID"));
        }
    }
    let mut status = StatusCode::OK;
    let (action, output) = match (method.as_str(), parts) {
        ("POST", ["cidrcollection"]) => {
            let name = required(input, "Name")?;
            named(name, 64)?;
            let reference = required(input, "CallerReference")?;
            if reference.len() > 64 || !reference.is_ascii() {
                return Err(invalid("Invalid CallerReference"));
            }
            let existing: Option<String> = db.query_row("SELECT document FROM route53_cidr_collections WHERE account=?1 AND (reference=?2 OR json_extract(document,'$.Name')=?3)",params![ctx.account,reference,name],|r|r.get(0)).optional()?;
            if let Some(raw) = existing {
                let collection: Value = serde_json::from_str(&raw)?;
                let same: bool = db.query_row(
                    "SELECT reference=?3 FROM route53_cidr_collections WHERE account=?1 AND id=?2",
                    params![ctx.account, text(&collection, "Id"), reference],
                    |r| r.get(0),
                )?;
                if !same || text(&collection, "Name") != name {
                    return Err(Error::new(
                        "CidrCollectionAlreadyExistsException",
                        "CIDR collection name or caller reference already exists",
                    ));
                }
                return Ok((
                    StatusCode::CREATED,
                    "CreateCidrCollection",
                    json!({"Collection":collection}),
                ));
            }
            let identifier = uuid::Uuid::new_v4().to_string();
            let collection = json!({"Id":identifier,"Arn":format!("arn:aws:route53:::cidrcollection/{identifier}"),"Name":name,"Version":1});
            db.execute(
                "INSERT INTO route53_cidr_collections VALUES(?1,?2,?3,?4,'{}')",
                params![ctx.account, identifier, reference, collection.to_string()],
            )?;
            status = StatusCode::CREATED;
            ("CreateCidrCollection", json!({"Collection":collection}))
        }
        ("GET", ["cidrcollection"]) => {
            let mut stmt = db.prepare(
                "SELECT document FROM route53_cidr_collections WHERE account=?1 ORDER BY id",
            )?;
            let rows = stmt
                .query_map([&ctx.account], |r| r.get::<_, String>(0))?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            (
                "ListCidrCollections",
                page(db, ctx, "collections", query, "CidrCollections", rows)?,
            )
        }
        ("GET", ["cidrcollection", identifier]) => {
            let (_, blocks) = load(db, ctx, identifier)?;
            let names = blocks.values().collect::<std::collections::BTreeSet<_>>();
            let rows = names
                .into_iter()
                .map(|name| json!({"LocationName":name}))
                .collect();
            (
                "ListCidrLocations",
                page(
                    db,
                    ctx,
                    &format!("locations:{identifier}"),
                    query,
                    "CidrLocations",
                    rows,
                )?,
            )
        }
        ("GET", ["cidrcollection", identifier, "cidrblocks"]) => {
            let (_, blocks) = load(db, ctx, identifier)?;
            let location = text(query, "location");
            if query.get("location").is_some() {
                named(location, 16)?;
                if !blocks.values().any(|v| v == location) {
                    return Err(missing("NoSuchCidrLocationException"));
                }
            }
            let rows = blocks
                .iter()
                .filter(|(_, v)| location.is_empty() || *v == location)
                .map(|(block, name)| json!({"CidrBlock":block,"LocationName":name}))
                .collect();
            (
                "ListCidrBlocks",
                page(
                    db,
                    ctx,
                    &format!("blocks:{identifier}:{location}"),
                    query,
                    "CidrBlocks",
                    rows,
                )?,
            )
        }
        ("DELETE", ["cidrcollection", identifier]) => {
            let (_, blocks) = load(db, ctx, identifier)?;
            if !blocks.is_empty() || db.query_row("SELECT EXISTS(SELECT 1 FROM route53_records WHERE json_extract(document,'$.CidrRoutingConfig.CollectionId')=?1)", [identifier], |r|r.get::<_,bool>(0))? {
                return Err(Error::new(
                    "CidrCollectionInUseException",
                    "Collection must be empty",
                ));
            }
            db.execute(
                "DELETE FROM route53_cidr_collections WHERE account=?1 AND id=?2",
                params![ctx.account, identifier],
            )?;
            ("DeleteCidrCollection", json!({}))
        }
        ("POST", ["cidrcollection", identifier]) => {
            let (mut collection, mut blocks) = load(db, ctx, identifier)?;
            let version = collection["Version"].as_u64().unwrap_or(1);
            if input.get("CollectionVersion").is_some() {
                let expected = integer(input, "CollectionVersion", version, u64::MAX)?;
                if expected == 0 {
                    return Err(invalid("CollectionVersion must be positive"));
                }
                if expected != version {
                    let mut error = Error::new(
                        "CidrCollectionVersionMismatchException",
                        "Collection version does not match",
                    );
                    error.status = StatusCode::CONFLICT;
                    return Err(error);
                }
            }
            let changes = list(input, "Changes");
            if changes.is_empty() || changes.len() > 1000 {
                return Err(invalid("Changes must contain 1 to 1000 entries"));
            }
            let mut entries = Vec::new();
            for change in changes {
                let location = required(&change, "LocationName")?;
                named(location, 16)?;
                let action = required(&change, "Action")?;
                if !["PUT", "DELETE_IF_EXISTS"].contains(&action) {
                    return Err(invalid("Invalid CIDR change action"));
                }
                let cidrs = list(&change, "CidrList");
                if cidrs.is_empty() {
                    return Err(invalid("CidrList must not be empty"));
                }
                for cidr in cidrs {
                    entries.push((
                        action.to_owned(),
                        location.to_owned(),
                        block(cidr.as_str().ok_or_else(|| invalid("Invalid CIDR block"))?)?,
                    ));
                }
            }
            if entries.len() > 1000 {
                return Err(invalid("At most 1000 CIDR blocks per request"));
            }
            // Apply removals first so a batch can move blocks between locations in either order.
            for (action, location, block) in &entries {
                if action == "DELETE_IF_EXISTS" && blocks.get(block) == Some(location) {
                    blocks.remove(block);
                }
            }
            for (action, location, block) in entries {
                if action == "PUT" {
                    if blocks.get(&block).is_some_and(|v| v != &location) {
                        return Err(Error::new(
                            "CidrBlockInUseException",
                            "CIDR block already belongs to another location",
                        ));
                    }
                    blocks.insert(block, location);
                }
            }
            collection["Version"] = json!(version + 1);
            db.execute("UPDATE route53_cidr_collections SET document=?3,blocks=?4 WHERE account=?1 AND id=?2",params![ctx.account,identifier,collection.to_string(),serde_json::to_string(&blocks)?])?;
            let change = super::change(db, ctx, "")?;
            ("ChangeCidrCollection", json!({"Id":change["Id"]}))
        }
        _ => return Err(Error::unsupported("Route53 CIDR collection operation")),
    };
    Ok((status, action, output))
}
