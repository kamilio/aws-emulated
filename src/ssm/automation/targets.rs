use super::*;

pub(in crate::ssm) fn resolve(
    db: &Connection,
    ctx: &Context,
    request: &Value,
    automation: &Value,
    parameter_key: &str,
) -> Result<(Vec<Value>, String), Error> {
    let mut sets = Vec::new();
    let mut kind = String::new();
    if automation.get("Targets").is_some() || automation.get("TargetMaps").is_some() {
        let mut query = json!({"Name":request["DocumentName"]});
        if let Some(version) = request.get("DocumentVersion") {
            query["DocumentVersion"] = version.clone();
        }
        let doc = documents::handle(db, ctx, "DescribeDocument", &query)?;
        kind = doc["Document"]["TargetType"]
            .as_str()
            .unwrap_or("/")
            .to_owned();
    }
    if let Some(targets) = automation.get("Targets") {
        if automation.get("TargetMaps").is_some() {
            return Err(invalid("Targets and TargetMaps are mutually exclusive"));
        }
        let name = required(automation, parameter_key)?;
        if automation["Parameters"].get(name).is_some() {
            return Err(invalid("Target parameter also supplied in Parameters"));
        }
        let max = if parameter_key == "TargetParameterName" {
            1
        } else {
            5
        };
        let selectors = targets
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= max)
            .ok_or_else(|| invalid("Invalid number of target selectors"))?;
        let mut keys = BTreeSet::new();
        for selector in selectors {
            let key = required(selector, "Key")?;
            if !keys.insert(key)
                || !selector["Values"].as_array().is_some_and(|v| {
                    !v.is_empty() && v.len() <= 50 && v.iter().all(Value::is_string)
                })
            {
                return Err(invalid("Invalid target selector"));
            }
        }
        let first = &selectors[0];
        if first["Key"] == "ParameterValues" && selectors.len() == 1 {
            for value in first["Values"].as_array().unwrap() {
                sets.push(json!({(name):[value]}));
            }
        } else {
            if automation.get("TargetLocations").is_some() {
                return Err(Error::unsupported("Cross-location target discovery"));
            }
            for id in discover(db, ctx, selectors, kind.trim_start_matches('/'))? {
                sets.push(json!({(name):[id]}));
            }
        }
    } else if let Some(maps) = automation.get("TargetMaps") {
        for map in maps
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 300)
            .ok_or_else(|| invalid("Invalid TargetMaps"))?
        {
            let fields = map
                .as_object()
                .filter(|m| !m.is_empty() && m.len() <= 20)
                .ok_or_else(|| invalid("Invalid target map"))?;
            let count = fields
                .values()
                .next()
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            if !(1..=25).contains(&count)
                || fields
                    .values()
                    .any(|v| v.as_array().is_none_or(|a| a.len() != count))
            {
                return Err(invalid("Target map lists must have equal nonzero lengths"));
            }
            for index in 0..count {
                let mut row = json!({});
                for (key, values) in fields {
                    row[key] = json!([values[index]]);
                }
                sets.push(row);
            }
        }
    }
    if let Some(base) = automation.get("Parameters") {
        let fields = base
            .as_object()
            .filter(|v| (1..=200).contains(&v.len()))
            .ok_or_else(|| invalid("Invalid Parameters"))?;
        if sets.iter().any(|set| {
            set.as_object()
                .unwrap()
                .keys()
                .any(|key| fields.contains_key(key))
        }) {
            return Err(invalid("Target parameter also supplied in Parameters"));
        }
    }
    Ok((sets, kind))
}

fn discover(
    db: &Connection,
    ctx: &Context,
    selectors: &[Value],
    kind: &str,
) -> Result<Vec<String>, Error> {
    let first = &selectors[0];
    let group = first["Key"] == "ResourceGroup";
    if group
        || !matches!(
            kind,
            "" | "AWS::SSM::ManagedInstance" | "AWS::EC2::Instance"
        )
    {
        #[cfg(not(feature = "resourcegroups"))]
        return Err(Error::unsupported("Resource Groups module is disabled"));
        #[cfg(feature = "resourcegroups")]
        {
            let resources = if group {
                if selectors.len() != 1
                    || first["Values"].as_array().unwrap().len() != 1
                    || kind.is_empty()
                {
                    return Err(invalid(
                        "ResourceGroup requires one group and a document TargetType",
                    ));
                }
                crate::resourcegroups::maintenance_targets(
                    db,
                    ctx,
                    first["Values"][0].as_str().unwrap(),
                    &[kind],
                )?
            } else {
                let mut filters = Vec::new();
                for selector in selectors {
                    let tag = required(selector, "Key")?
                        .strip_prefix("tag:")
                        .filter(|v| !v.is_empty())
                        .ok_or_else(|| invalid("Expected a tag selector for this resource type"))?;
                    filters.push(json!({"Key":tag,"Values":selector["Values"]}));
                }
                crate::resourcegroups::tagged_targets(db, ctx, kind, filters)?
            };
            return resources
                .into_iter()
                .map(|v| Ok(required(&v, "ResourceArn")?.to_owned()))
                .collect();
        }
    }
    let ec2 = kind == "AWS::EC2::Instance";
    for selector in selectors {
        match required(selector, "Key")? {
            "InstanceIds" | "AWS::EC2::Instance" if selector["Values"] == json!(["*"]) => {}
            "InstanceIds"
                if selector["Values"].as_array().is_some_and(|ids| {
                    ids.iter()
                        .all(|id| id.as_str().is_some_and(inventory::valid_node))
                }) => {}
            "tag-key" => {}
            key if key.starts_with("tag:") && key.len() > 4 => {}
            _ => return Err(invalid("Unsupported inventory selector")),
        }
    }
    Ok(instances::nodes(db, ctx)?
        .into_iter()
        .filter_map(|(id, node)| {
            if ec2 && !id.starts_with("i-") {
                return None;
            }
            matches_node(selectors, &node).then_some(id)
        })
        .collect())
}

pub(in crate::ssm) fn matches_node(selectors: &[Value], node: &Value) -> bool {
    selectors.iter().all(|selector| {
        let key = selector["Key"].as_str().unwrap();
        let values = selector["Values"].as_array().unwrap();
        if key == "AWS::EC2::Instance" {
            node["ResourceType"] == "EC2Instance"
        } else if key == "ParameterValues" {
            values.contains(&node["InstanceId"])
        } else if key == "InstanceIds" {
            values.iter().any(|v| v == "*" || *v == node["InstanceId"])
        } else if let Some(tag) = key.strip_prefix("tag:") {
            values.contains(&node["_Tags"][tag])
        } else if key == "tag-key" {
            values
                .iter()
                .any(|v| node["_Tags"].get(v.as_str().unwrap()).is_some())
        } else {
            false
        }
    })
}
