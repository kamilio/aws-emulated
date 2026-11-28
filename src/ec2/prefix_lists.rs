use super::*;
use ipnet::IpNet;
use std::collections::BTreeSet;

const KIND: &str = "prefix-list";

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateManagedPrefixList"
            | "DescribeManagedPrefixLists"
            | "ModifyManagedPrefixList"
            | "DeleteManagedPrefixList"
            | "GetManagedPrefixListEntries"
            | "GetManagedPrefixListAssociations"
            | "RestoreManagedPrefixListVersion"
    )
}

fn builtins(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    Ok(
        endpoints::control(db, ctx, "DescribePrefixLists", &json!({}))?["prefixListSet"]
            .as_array()
            .cloned()
            .unwrap_or_default(),
    )
}

pub(super) fn get(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    if let Some(prefix) = builtins(db, ctx)?
        .into_iter()
        .find(|prefix| prefix["prefixListId"] == id)
    {
        return Ok(managed(ctx, &prefix));
    }
    load(db, ctx, KIND, id)
}

fn managed(ctx: &Context, prefix: &Value) -> Value {
    json!({"prefixListId":prefix["prefixListId"],"prefixListName":prefix["prefixListName"],"prefixListArn":format!("arn:{}:ec2:{}:aws:prefix-list/{}",ctx.partition(),ctx.region,text(prefix,"prefixListId")),"addressFamily":"IPv4","maxEntries":prefix["cidrSet"].as_array().map_or(0,Vec::len),"ownerId":"AWS","state":"create-complete","version":1,"tagSet":[]})
}

fn attributes(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let value: String = db.query_row(
        "SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
        params![ctx.account, ctx.region, KIND, id],
        |row| row.get(0),
    )?;
    Ok(serde_json::from_str(&value)?)
}

fn persist(db: &Connection, ctx: &Context, prefix: &Value, attrs: &Value) -> Result<(), Error> {
    let id = required(prefix, "prefixListId")?;
    save(db, ctx, KIND, id, prefix)?;
    db.execute("UPDATE ec2_resources SET attributes=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,KIND,id,attrs.to_string()])?;
    Ok(())
}

fn name(input: &Value) -> Result<&str, Error> {
    let name = required(input, "PrefixListName")?;
    if name.chars().count() > 255 || name.starts_with("com.amazonaws") {
        return Err(invalid("Invalid or reserved prefix list name"));
    }
    Ok(name)
}

fn positive(input: &Value, field: &str) -> Result<i64, Error> {
    required(input, field)?
        .parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid(&format!("{field} must be positive")))
}

fn entries(input: &Value, key: &str, family: &str) -> Result<Vec<Value>, Error> {
    let mut result = Vec::new();
    let mut seen = BTreeSet::new();
    for entry in indexed(input, key) {
        let network = required(&entry, "Cidr")?
            .parse::<IpNet>()
            .map_err(|_| invalid("Invalid prefix list CIDR"))?
            .trunc();
        if matches!(network, IpNet::V4(_)) != (family == "IPv4") {
            return Err(invalid("CIDR must match the prefix list address family"));
        }
        let cidr = network.to_string();
        if !seen.insert(cidr.clone()) {
            return Err(invalid("Duplicate prefix list CIDR"));
        }
        let mut value = json!({"cidr":cidr});
        if let Some(description) = entry.get("Description") {
            if description.as_str().is_none_or(|s| s.chars().count() > 255) {
                return Err(invalid(
                    "Prefix list entry description exceeds 255 characters",
                ));
            }
            value["description"] = description.clone();
        }
        result.push(value);
    }
    if result.len() > 100 {
        return Err(invalid("At most 100 entries per request"));
    }
    result.sort_by(|a, b| text(a, "cidr").cmp(text(b, "cidr")));
    Ok(result)
}

fn version_entries(attrs: &Value, version: i64) -> Result<Vec<Value>, Error> {
    attrs["versions"][version.to_string()]
        .as_array()
        .cloned()
        .ok_or_else(|| invalid("Prefix list version does not exist"))
}

pub(super) fn cidrs(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<Value>, Error> {
    if let Some(prefix) = builtins(db, ctx)?
        .into_iter()
        .find(|prefix| prefix["prefixListId"] == id)
    {
        return Ok(prefix["cidrSet"].as_array().cloned().unwrap_or_default());
    }
    let prefix = load(db, ctx, KIND, id)?;
    Ok(version_entries(
        &attributes(db, ctx, id)?,
        prefix["version"].as_i64().expect("version"),
    )?
    .into_iter()
    .map(|entry| entry["cidr"].clone())
    .collect())
}

pub(super) fn associations(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<Value>, Error> {
    let mut resources = BTreeSet::new();
    for rule in list(db, ctx, "security-group-rule")? {
        if rule["prefixListId"] == id {
            resources.insert(text(&rule, "groupId").to_owned());
        }
    }
    for table in list(db, ctx, "route-table")? {
        if table["routeSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|route| route["destinationPrefixListId"] == id)
        {
            resources.insert(text(&table, "routeTableId").to_owned());
        }
    }
    Ok(resources
        .into_iter()
        .map(|id| json!({"resourceId":id,"resourceOwner":ctx.account}))
        .collect())
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input
        .get("IpamPrefixListResolverSyncEnabled")
        .is_some_and(|v| v != "false")
    {
        return Err(Error::unsupported("IPAM prefix list resolvers"));
    }
    if action == "CreateManagedPrefixList" {
        let name = name(input)?;
        let family = required(input, "AddressFamily")?;
        if !matches!(family, "IPv4" | "IPv6") {
            return Err(invalid("AddressFamily must be IPv4 or IPv6"));
        }
        let maximum = positive(input, "MaxEntries")?;
        if maximum > i32::MAX as i64 {
            return Err(invalid("Invalid MaxEntries"));
        }
        let entries = entries(input, "Entry", family)?;
        if entries.len() as i64 > maximum {
            return Err(invalid("Entries exceed MaxEntries"));
        }
        let token = input
            .get("ClientToken")
            .map(|value| {
                value
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 64 && s.is_ascii())
                    .ok_or_else(|| invalid("Invalid ClientToken"))
            })
            .transpose()?;
        if let Some(token) = token {
            let previous: Option<String> = db.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(attributes,'$.clientToken')=?4",params![ctx.account,ctx.region,KIND,token],|row|row.get(0)).optional()?;
            if let Some(id) = previous {
                if attributes(db, ctx, &id)?["request"] != *input {
                    return Err(Error::new(
                        "IdempotentParameterMismatch",
                        "ClientToken was used with different parameters",
                    ));
                }
                return Ok(json!({"prefixList":load(db,ctx,KIND,&id)?}));
            }
        }
        let id = new_id("pl");
        let prefix = json!({"prefixListId":id,"prefixListName":name,"prefixListArn":format!("arn:{}:ec2:{}:{}:prefix-list/{id}",ctx.partition(),ctx.region,ctx.account),"ownerId":ctx.account,"addressFamily":family,"maxEntries":maximum,"version":1,"state":"create-complete","tagSet":tags(input,KIND)?});
        persist(
            db,
            ctx,
            &prefix,
            &json!({"clientToken":token,"request":input,"versions":{"1":entries}}),
        )?;
        return Ok(json!({"prefixList":prefix}));
    }
    if action == "DescribeManagedPrefixLists" {
        let mut rows = list(db, ctx, KIND)?;
        rows.extend(builtins(db, ctx)?.iter().map(|prefix| managed(ctx, prefix)));
        let ids = values(input, "PrefixListId");
        for id in &ids {
            if !rows.iter().any(|row| row["prefixListId"] == *id) {
                return Err(missing(KIND, id));
            }
        }
        rows.retain(|row| ids.is_empty() || ids.iter().any(|id| row["prefixListId"] == *id));
        for filter in indexed(input, "Filter") {
            let field = required(&filter, "Name")?;
            let patterns = values(&filter, "Value")
                .into_iter()
                .map(|s| glob::Pattern::new(&s).map_err(|_| invalid("Invalid filter pattern")))
                .collect::<Result<Vec<_>, _>>()?;
            let key = match field {
                "prefix-list-id" => "prefixListId",
                "prefix-list-name" => "prefixListName",
                "owner-id" => "ownerId",
                "address-family" => "addressFamily",
                "state" => "state",
                field if field.starts_with("tag:") || field == "tag-key" => field,
                _ => return Err(invalid("Unsupported prefix list filter")),
            };
            rows.retain(|row| {
                if let Some(tag) = key.strip_prefix("tag:") {
                    row["tagSet"].as_array().into_iter().flatten().any(|value| {
                        value["key"] == tag
                            && patterns.iter().any(|p| p.matches(text(value, "value")))
                    })
                } else if key == "tag-key" {
                    row["tagSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|value| patterns.iter().any(|p| p.matches(text(value, "key"))))
                } else {
                    patterns.iter().any(|p| p.matches(text(row, key)))
                }
            });
        }
        rows.sort_by(|a, b| text(a, "prefixListId").cmp(text(b, "prefixListId")));
        return endpoints::page(rows, input, "prefixListSet");
    }
    let id = required(input, "PrefixListId")?;
    let mut prefix = get(db, ctx, id)?;
    if action == "GetManagedPrefixListAssociations" {
        return endpoints::page(
            associations(db, ctx, id)?,
            input,
            "prefixListAssociationSet",
        );
    }
    let builtin = prefix["ownerId"] == "AWS";
    if action == "GetManagedPrefixListEntries" {
        let version = if input.get("TargetVersion").is_some() {
            positive(input, "TargetVersion")?
        } else {
            prefix["version"].as_i64().expect("version")
        };
        let entries = if builtin {
            if version != 1 {
                return Err(invalid("Prefix list version does not exist"));
            }
            cidrs(db, ctx, id)?
                .into_iter()
                .map(|cidr| json!({"cidr":cidr}))
                .collect()
        } else {
            version_entries(&attributes(db, ctx, id)?, version)?
        };
        return endpoints::page(entries, input, "entrySet");
    }
    if builtin {
        return Err(Error::new(
            "OperationNotPermitted",
            "AWS-managed prefix lists cannot be changed",
        ));
    }
    if action == "DeleteManagedPrefixList" {
        if !associations(db, ctx, id)?.is_empty() {
            return Err(Error::new(
                "DependencyViolation",
                "Prefix list is referenced by a security group or route table",
            ));
        }
        remove(db, ctx, KIND, id)?;
        prefix["state"] = json!("delete-complete");
        return Ok(json!({"prefixList":prefix}));
    }
    let current = prefix["version"].as_i64().expect("version");
    if input.get("CurrentVersion").is_some() && positive(input, "CurrentVersion")? != current {
        return Err(Error::new(
            "PrefixListVersionMismatch",
            "The prefix list has the incorrect version number",
        ));
    }
    let mut attrs = attributes(db, ctx, id)?;
    let mut next = version_entries(&attrs, current)?;
    let revised = if action == "RestoreManagedPrefixListVersion" {
        positive(input, "CurrentVersion")?;
        next = version_entries(&attrs, positive(input, "PreviousVersion")?)?;
        prefix["state"] = json!("restore-complete");
        true
    } else {
        let add = entries(input, "AddEntry", text(&prefix, "addressFamily"))?;
        let remove = entries(input, "RemoveEntry", text(&prefix, "addressFamily"))?;
        if input.get("MaxEntries").is_some() {
            if !add.is_empty() || !remove.is_empty() {
                return Err(invalid(
                    "MaxEntries and entries cannot change in the same request",
                ));
            }
            let maximum = positive(input, "MaxEntries")?;
            if maximum > i32::MAX as i64 {
                return Err(invalid("Invalid MaxEntries"));
            }
            prefix["maxEntries"] = json!(maximum);
        }
        if input.get("PrefixListName").is_some() {
            prefix["prefixListName"] = json!(name(input)?);
        }
        if add
            .iter()
            .any(|a| remove.iter().any(|r| r["cidr"] == a["cidr"]))
        {
            return Err(invalid(
                "A CIDR cannot occur in both AddEntry and RemoveEntry",
            ));
        }
        for removed in &remove {
            if !next.iter().any(|entry| entry["cidr"] == removed["cidr"]) {
                return Err(invalid("The CIDR to remove does not exist"));
            }
        }
        next.retain(|entry| {
            !remove
                .iter()
                .any(|removed| removed["cidr"] == entry["cidr"])
        });
        for added in &add {
            if next.iter().any(|entry| entry["cidr"] == added["cidr"]) {
                return Err(invalid("The CIDR to add already exists"));
            }
            next.push(added.clone());
        }
        prefix["state"] = json!("modify-complete");
        !add.is_empty() || !remove.is_empty()
    };
    if next.len() as i64 > prefix["maxEntries"].as_i64().expect("max entries") {
        return Err(invalid("Entries exceed MaxEntries"));
    }
    if revised {
        for table in list(db, ctx, "route-table")? {
            for route in table["routeSet"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|route| route["destinationPrefixListId"] == id)
            {
                let field = if route.get("networkInterfaceId").is_some() {
                    "NetworkInterfaceId"
                } else if route.get("natGatewayId").is_some() {
                    "NatGatewayId"
                } else {
                    "GatewayId"
                };
                for entry in &next {
                    let network = text(entry, "cidr")
                        .parse::<Ipv4Net>()
                        .map_err(|_| Error::unsupported("IPv6 prefix-list routes"))?;
                    validate_route_network(db, ctx, &table, network, field, false)?;
                }
            }
        }
    }
    if revised {
        let version = current
            .checked_add(1)
            .ok_or_else(|| invalid("Prefix list version overflow"))?;
        next.sort_by(|a, b| text(a, "cidr").cmp(text(b, "cidr")));
        attrs["versions"][version.to_string()] = json!(next);
        prefix["version"] = json!(version);
    }
    persist(db, ctx, &prefix, &attrs)?;
    Ok(json!({"prefixList":prefix}))
}
