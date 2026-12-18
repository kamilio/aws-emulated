use super::*;

// Inventory is a metadata snapshot, not an agent heartbeat or registration record.
// Do not synthesize ping, registration, association, or agent freshness fields.
pub(super) fn nodes(db: &Connection, ctx: &Context) -> Result<BTreeMap<String, Value>, Error> {
    selected(db, ctx, None)
}

pub(super) fn selected(
    db: &Connection,
    ctx: &Context,
    id: Option<&str>,
) -> Result<BTreeMap<String, Value>, Error> {
    let mut statement = db.prepare(
        "SELECT info.instance,info.document,tags.document FROM ssm_inventory AS info
         LEFT JOIN ssm_inventory AS tags ON tags.account=info.account AND tags.region=info.region
         AND tags.instance=info.instance AND tags.kind='AWS:Tag'
         WHERE info.account=?1 AND info.region=?2 AND info.kind='AWS:InstanceInformation'
         AND (?3 IS NULL OR info.instance=?3) ORDER BY info.instance",
    )?;
    let mut rows = statement.query(params![ctx.account, ctx.region, id])?;
    let mut result = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let document: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let Some(info) = document["Content"].as_array().and_then(|rows| rows.first()) else {
            continue;
        };
        let mut node = json!({"InstanceId":id,"ResourceType":if id.starts_with("mi-") {"ManagedInstance"} else {"EC2Instance"},"_Tags":{}});
        for field in [
            "AgentVersion",
            "PlatformType",
            "PlatformName",
            "PlatformVersion",
            "ComputerName",
            "SourceId",
            "SourceType",
        ] {
            if let Some(value) = info.get(field) {
                node[field] = value.clone();
            }
        }
        if let Some(value) = info.get("IpAddress").or_else(|| info.get("IPAddress")) {
            node["IPAddress"] = value.clone();
        }
        let tags: Option<String> = row.get(2)?;
        if let Some(tags) = tags {
            let tags: Value = serde_json::from_str(&tags)?;
            for tag in tags["Content"].as_array().into_iter().flatten() {
                if let (Some(key), Some(value)) = (tag["Key"].as_str(), tag["Value"].as_str()) {
                    node["_Tags"][key] = json!(value);
                }
            }
        }
        node["_CaptureTime"] = document["CaptureTime"].clone();
        node["_NodeInfo"] = info.clone();
        result.insert(id, node);
    }
    Ok(result)
}

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("Filters").is_some() && input.get("InstanceInformationFilterList").is_some() {
        return Err(invalid(
            "Filters and InstanceInformationFilterList cannot be combined",
        ));
    }
    let legacy = input.get("InstanceInformationFilterList").is_some();
    let mut filters = Vec::new();
    let mut keys = BTreeSet::new();
    let mut tag_filters = false;
    let mut other_filters = false;
    let bad = || {
        Error::new(
            "InvalidInstanceInformationFilterValue",
            "Invalid instance information filter",
        )
    };
    if let Some(entries) = input.get(if legacy {
        "InstanceInformationFilterList"
    } else {
        "Filters"
    }) {
        for filter in entries.as_array().ok_or_else(bad)? {
            let key = filter[if legacy { "key" } else { "Key" }]
                .as_str()
                .ok_or_else(bad)?;
            let values = filter[if legacy { "valueSet" } else { "Values" }]
                .as_array()
                .filter(|values| {
                    !values.is_empty()
                        && values.len() <= 100
                        && values
                            .iter()
                            .all(|value| value.as_str().is_some_and(|s| !s.is_empty()))
                })
                .ok_or_else(bad)?;
            if !keys.insert(key) {
                return Err(bad());
            }
            let field = match key {
                "InstanceIds" => "InstanceId",
                "AgentVersion" => "AgentVersion",
                "PlatformTypes" => "PlatformType",
                "ResourceType" => "ResourceType",
                "SourceIds" if !legacy => "SourceId",
                "SourceTypes" if !legacy => "SourceType",
                "PingStatus" | "ActivationIds" | "IamRole" | "AssociationStatus" => {
                    return Err(Error::unsupported(
                        "Inventory snapshots do not provide agent connectivity, activation, IAM role, or association status",
                    ));
                }
                "tag-key" if !legacy => key,
                _ if !legacy && key.starts_with("tag:") && key.len() > 4 => key,
                _ => {
                    return Err(Error::new(
                        "InvalidFilterKey",
                        "Invalid instance information filter key",
                    ));
                }
            };
            if field == "tag-key" || field.starts_with("tag:") {
                tag_filters = true;
            } else {
                other_filters = true;
            }
            let allowed: &[&str] = match key {
                "PlatformTypes" => &["Windows", "Linux", "MacOS"],
                "ResourceType" => &["EC2Instance", "ManagedInstance"],
                "SourceTypes" => &[
                    "AWS::EC2::Instance",
                    "AWS::SSM::ManagedInstance",
                    "AWS::IoT::Thing",
                    "Microsoft.Compute/virtualMachines",
                    "compute.googleapis.com/Instance",
                ],
                _ => &[],
            };
            if !allowed.is_empty()
                && values
                    .iter()
                    .any(|v| !allowed.contains(&v.as_str().unwrap()))
            {
                return Err(bad());
            }
            filters.push((field, values));
        }
    }
    if tag_filters && other_filters {
        return Err(invalid(
            "Tag filters cannot be combined with other filter types",
        ));
    }
    let mut values = Vec::new();
    for mut node in nodes(db, ctx)?.into_values() {
        if !filters.iter().all(|(field, expected)| {
            expected.iter().any(|value| {
                if *field == "tag-key" {
                    node["_Tags"].get(value.as_str().unwrap()).is_some()
                } else if let Some(key) = field.strip_prefix("tag:") {
                    node["_Tags"][key] == *value
                } else {
                    node[*field] == *value
                }
            })
        }) {
            continue;
        }
        node.as_object_mut().expect("node").remove("_Tags");
        node.as_object_mut().expect("node").remove("_CaptureTime");
        node.as_object_mut().expect("node").remove("_NodeInfo");
        values.push(node);
    }
    let mut paging = input.clone();
    if paging.get("MaxResults").is_none() {
        paging["MaxResults"] = json!(10);
    }
    if paging["MaxResults"].as_u64().is_none_or(|n| n < 5) {
        return Err(invalid("MaxResults must be between 5 and 50"));
    }
    let mut result = super::page(ctx, "DescribeInstanceInformation", &paging, values, 50)?;
    result["InstanceInformationList"] = result
        .as_object_mut()
        .expect("page")
        .remove("Parameters")
        .expect("rows");
    Ok(result)
}

fn node_field(key: &str) -> Result<&str, Error> {
    match key {
        "InstanceId" | "AgentVersion" | "ComputerName" | "PlatformName" | "PlatformType"
        | "PlatformVersion" | "ResourceType" | "SourceId" | "SourceType" | "Region"
        | "AccountId" | "SourceLocation" | "AvailabilityZone" | "AvailabilityZoneId" => Ok(key),
        "IpAddress" => Ok("IPAddress"),
        "AgentType"
        | "InstanceStatus"
        | "ManagedStatus"
        | "OrganizationalUnitId"
        | "OrganizationalUnitPath" => Err(Error::unsupported(
            "Inventory snapshots do not provide agent state or organization membership",
        )),
        _ => Err(invalid("Invalid node filter key")),
    }
}

fn aggregate_paths<'a>(
    entries: &'a Value,
    prefix: &[&'a str],
    paths: &mut Vec<Vec<&'a str>>,
) -> Result<(), Error> {
    let entries = entries
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 2)
        .ok_or_else(|| invalid("Expected 1 to 2 aggregators"))?;
    for entry in entries {
        if entry["AggregatorType"] != "Count" || entry["TypeName"] != "Instance" {
            return Err(invalid("Expected Count aggregator for Instance"));
        }
        let attribute = required(entry, "AttributeName")?;
        if ![
            "AgentVersion",
            "PlatformName",
            "PlatformType",
            "PlatformVersion",
            "Region",
            "ResourceType",
            "SourceType",
            "AvailabilityZone",
        ]
        .contains(&attribute)
        {
            return Err(invalid("Invalid node aggregator attribute"));
        }
        if prefix.len() >= 2 || prefix.contains(&attribute) {
            return Err(invalid(
                "Expected at most two distinct aggregation dimensions",
            ));
        }
        let mut path = prefix.to_vec();
        path.push(attribute);
        if let Some(children) = entry.get("Aggregators") {
            aggregate_paths(children, &path, paths)?;
        } else {
            paths.push(path);
        }
    }
    Ok(())
}

pub(super) fn list(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if let Some(sync) = input.get("SyncName") {
        if sync
            .as_str()
            .is_none_or(|s| s.is_empty() || s.chars().count() > 64)
        {
            return Err(invalid("Invalid SyncName"));
        }
        return Err(Error::unsupported(
            "Cross-account resource data sync is not supported",
        ));
    }
    let mut filters = Vec::new();
    if let Some(entries) = input.get("Filters") {
        let entries = entries
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 5)
            .ok_or_else(|| invalid("Expected 1 to 5 node filters"))?;
        static PATTERN: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
            regex::Regex::new(r"\A[\p{L}\p{Z}\p{N}_.:/=+\-@]*\z").expect("node filter pattern")
        });
        for entry in entries {
            let field = node_field(required(entry, "Key")?)?;
            let operator = entry
                .get("Type")
                .map(|v| v.as_str().ok_or_else(|| invalid("Invalid filter operator")))
                .transpose()?
                .unwrap_or("Equal");
            if !["Equal", "NotEqual", "BeginWith"].contains(&operator) {
                return Err(invalid("Invalid node filter operator"));
            }
            let values = entry["Values"]
                .as_array()
                .filter(|v| !v.is_empty() && v.len() <= 5)
                .ok_or_else(|| invalid("Expected 1 to 5 filter values"))?;
            if values.iter().any(|v| {
                v.as_str()
                    .is_none_or(|s| s.chars().count() > 512 || !PATTERN.is_match(s))
            }) {
                return Err(invalid("Invalid node filter value"));
            }
            filters.push((field, operator, values));
        }
    }
    let mut paths = Vec::new();
    if action == "ListNodesSummary" {
        aggregate_paths(&input["Aggregators"], &[], &mut paths)?;
    }
    let mut selected = Vec::new();
    for mut node in nodes(db, ctx)?.into_values() {
        node["AccountId"] = json!(ctx.account);
        node["Region"] = json!(ctx.region);
        for key in ["SourceLocation", "AvailabilityZone", "AvailabilityZoneId"] {
            if let Some(value) = node["_NodeInfo"].get(key).cloned() {
                node[key] = value;
            }
        }
        if filters.iter().all(|(field, operator, values)| {
            node[*field].as_str().is_some_and(|actual| {
                let matches = values.iter().any(|value| {
                    let expected = value.as_str().expect("validated filter");
                    if *operator == "BeginWith" {
                        actual.starts_with(expected)
                    } else {
                        actual == expected
                    }
                });
                if *operator == "NotEqual" {
                    !matches
                } else {
                    matches
                }
            })
        }) {
            selected.push(node);
        }
    }
    let mut rows = Vec::new();
    if action == "ListNodesSummary" {
        for path in paths {
            let mut counts: BTreeMap<Vec<String>, usize> = BTreeMap::new();
            for node in &selected {
                if let Some(key) = path
                    .iter()
                    .map(|field| node[*field].as_str().map(str::to_owned))
                    .collect::<Option<Vec<_>>>()
                {
                    *counts.entry(key).or_default() += 1;
                }
            }
            for (key, count) in counts {
                let mut row = json!({"Count":count.to_string()});
                for (field, value) in path.iter().zip(key) {
                    row[*field] = json!(value);
                }
                rows.push(row);
            }
        }
    } else {
        for node in selected {
            let mut instance = json!({});
            for key in [
                "AgentVersion",
                "ComputerName",
                "PlatformName",
                "PlatformType",
                "PlatformVersion",
                "ResourceType",
                "SourceId",
                "SourceType",
                "SourceLocation",
                "AvailabilityZone",
                "AvailabilityZoneId",
            ] {
                if let Some(value) = node.get(key) {
                    instance[key] = value.clone();
                }
            }
            if let Some(value) = node.get("IPAddress") {
                instance["IpAddress"] = value.clone();
            }
            if let Some(name) = node["_Tags"].get("Name") {
                instance["Name"] = name.clone();
            }
            let mut row = json!({"Id":node["InstanceId"],"Owner":{"AccountId":ctx.account},"Region":ctx.region,"NodeType":{"Instance":instance}});
            if let Some(stamp) = node["_CaptureTime"]
                .as_str()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            {
                row["CaptureTime"] = json!(stamp.timestamp());
            }
            rows.push(row);
        }
    }
    let mut result = super::page(ctx, action, input, rows, 50)?;
    let rows = result
        .as_object_mut()
        .expect("page")
        .remove("Parameters")
        .expect("rows");
    result[if action == "ListNodesSummary" {
        "Summary"
    } else {
        "Nodes"
    }] = rows;
    Ok(result)
}
