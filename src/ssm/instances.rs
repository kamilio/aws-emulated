use super::*;

// Inventory is a metadata snapshot, not an agent heartbeat or registration record.
// Do not synthesize ping, registration, or agent freshness fields.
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

fn compare(field: &str, actual: &str, op: &str, expected: &str) -> bool {
    match op {
        "BeginWith" => actual.starts_with(expected),
        "LessThan" | "GreaterThan" => {
            let ordering = if field == "AgentVersion" {
                let version = |s: &str| {
                    s.split('.')
                        .map(str::parse::<u32>)
                        .collect::<Result<Vec<_>, _>>()
                };
                let (Ok(a), Ok(b)) = (version(actual), version(expected)) else {
                    return false;
                };
                a.cmp(&b)
            } else {
                actual.cmp(expected)
            };
            if op == "LessThan" {
                ordering.is_lt()
            } else {
                ordering.is_gt()
            }
        }
        _ => actual == expected,
    }
}

fn properties(node: &mut Value) {
    for key in [
        "SourceLocation",
        "AvailabilityZone",
        "Architecture",
        "InstanceType",
        "InstanceState",
        "KeyName",
    ] {
        if node.get(key).is_none()
            && let Some(value) = node["_NodeInfo"].get(key).cloned()
        {
            node[key] = value;
        }
    }
    if let Some(name) = node["_Tags"].get("Name").cloned() {
        node["Name"] = name;
    }
}

#[cfg(feature = "ec2")]
fn ec2_properties(
    db: &Connection,
    ctx: &Context,
    nodes: &mut BTreeMap<String, Value>,
) -> Result<(), Error> {
    let mut query=db.prepare_cached(
        "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3"
    )?;
    for (id, node) in nodes {
        if !id.starts_with("i-") {
            continue;
        }
        let Some(raw) = query
            .query_row(params![ctx.account, ctx.region, id], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
        else {
            continue;
        };
        let instance: Value = serde_json::from_str(&raw)?;
        for (key, value) in [
            ("InstanceType", &instance["instanceType"]),
            ("InstanceState", &instance["instanceState"]["name"]),
            ("Architecture", &instance["architecture"]),
            ("KeyName", &instance["keyName"]),
            (
                "AvailabilityZone",
                &instance["placement"]["availabilityZone"],
            ),
        ] {
            if value.is_string() {
                node[key] = value.clone();
            }
        }
        if let Some(time) = instance["launchTime"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        {
            node["LaunchTime"] = json!(time.timestamp_millis() as f64 / 1000.);
        }
        for tag in instance["tagSet"].as_array().into_iter().flatten() {
            if let (Some(key), Some(value)) = (tag["key"].as_str(), tag["value"].as_str()) {
                node["_Tags"][key] = json!(value);
            }
        }
    }
    Ok(())
}

pub(super) fn describe(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let props = action == "DescribeInstanceProperties";
    let (old, new, output, maximum) = if props {
        (
            "InstancePropertyFilterList",
            "FiltersWithOperator",
            "InstanceProperties",
            1000,
        )
    } else {
        (
            "InstanceInformationFilterList",
            "Filters",
            "InstanceInformationList",
            50,
        )
    };
    let legacy = input.get(old).is_some();
    if legacy && input.get(new).is_some() {
        return Err(invalid("Cannot combine both filter lists"));
    }
    let mut filters = Vec::new();
    let mut keys = BTreeSet::new();
    let mut tag_filters = false;
    let mut other_filters = false;
    let bad = || {
        Error::new(
            if props {
                "InvalidInstancePropertyFilterValue"
            } else {
                "InvalidInstanceInformationFilterValue"
            },
            "Invalid instance information filter",
        )
    };
    if let Some(entries) = input.get(if legacy { old } else { new }) {
        for filter in entries
            .as_array()
            .filter(|v| !props || (1..=40).contains(&v.len()))
            .ok_or_else(bad)?
        {
            let op = if props && !legacy {
                filter["Operator"].as_str().unwrap_or("Equal")
            } else {
                "Equal"
            };
            if !matches!(
                op,
                "Equal" | "NotEqual" | "BeginWith" | "GreaterThan" | "LessThan"
            ) {
                return Err(bad());
            }
            let key = filter[if legacy { "key" } else { "Key" }]
                .as_str()
                .ok_or_else(bad)?;
            let values = filter[if legacy { "valueSet" } else { "Values" }]
                .as_array()
                .filter(|values| {
                    !values.is_empty()
                        && values.len() <= if props { 40 } else { 100 }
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
                "AssociationStatus" => key,
                "DocumentName" if props => key,
                "Name" | "InstanceType" | "InstanceState" | "Architecture" | "AvailabilityZone"
                | "ComputerName" | "PlatformName" | "PlatformVersion" | "IPAddress"
                    if props && !legacy =>
                {
                    key
                }
                "PingStatus" | "ActivationIds" | "IamRole" => {
                    return Err(Error::unsupported(
                        "Inventory snapshots do not provide agent connectivity, activation or IAM role",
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
            if props
                && key == "InstanceIds"
                && op != "BeginWith"
                && values
                    .iter()
                    .any(|v| !inventory::valid_node(v.as_str().unwrap()))
            {
                return Err(Error::new("InvalidInstanceId", "Invalid managed node ID"));
            }
            filters.push((field, op, values));
        }
    }
    if !props && tag_filters && other_filters {
        return Err(invalid(
            "Tag filters cannot be combined with other filter types",
        ));
    }
    let mut values = Vec::new();
    let mut all = nodes(db, ctx)?;
    associations::enrich(db, ctx, &mut all)?;
    if props {
        #[cfg(feature = "ec2")]
        if !all.is_empty() {
            ec2_properties(db, ctx, &mut all)?;
        }
        for node in all.values_mut() {
            properties(node);
        }
    }
    for mut node in all.into_values() {
        if !filters.iter().all(|&(field, op, expected)| {
            let found = expected.iter().any(|value| {
                let check = |actual: &str| compare(field, actual, op, value.as_str().unwrap());
                if field == "tag-key" {
                    node["_Tags"]
                        .as_object()
                        .unwrap()
                        .keys()
                        .any(|key| check(key))
                } else if field == "DocumentName" {
                    node["_Documents"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .any(check)
                } else {
                    let actual = if let Some(key) = field.strip_prefix("tag:") {
                        &node["_Tags"][key]
                    } else {
                        &node[field]
                    };
                    actual.as_str().is_some_and(check)
                }
            });
            found != (op == "NotEqual")
        }) {
            continue;
        }
        node.as_object_mut()
            .unwrap()
            .retain(|k, _| !k.starts_with('_'));
        values.push(node);
    }
    let mut paging = input.clone();
    if paging.get("MaxResults").is_none() {
        paging["MaxResults"] = json!(10);
    }
    if paging["MaxResults"].as_u64().is_none_or(|n| n < 5) {
        return Err(invalid("MaxResults must be at least 5"));
    }
    let mut result = super::page(ctx, action, &paging, values, maximum)?;
    result[output] = result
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
