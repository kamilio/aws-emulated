use super::*;

// Inventory is a metadata snapshot, not an agent heartbeat or registration record.
// Do not synthesize ping, registration, association, or agent freshness fields.
pub(super) fn nodes(db: &Connection, ctx: &Context) -> Result<BTreeMap<String, Value>, Error> {
    let mut statement = db.prepare(
        "SELECT info.instance,info.document,tags.document FROM ssm_inventory AS info
         LEFT JOIN ssm_inventory AS tags ON tags.account=info.account AND tags.region=info.region
         AND tags.instance=info.instance AND tags.kind='AWS:Tag'
         WHERE info.account=?1 AND info.region=?2 AND info.kind='AWS:InstanceInformation'
         ORDER BY info.instance",
    )?;
    let mut rows = statement.query(params![ctx.account, ctx.region])?;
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
