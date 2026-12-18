use super::*;

const SCHEMAS: [(&str, &str, &str, &str); 5] = [
    ("AWS:Application", "1.1", "Application", "Name Version"),
    (
        "AWS:InstanceInformation",
        "1.0",
        "Platform",
        "PlatformName PlatformType PlatformVersion",
    ),
    ("AWS:ResourceGroup", "1.0", "ResourceGroup", "Name"),
    (
        "AWS:Service",
        "1.0",
        "Service",
        "Name DisplayName ServiceType Status StartType",
    ),
    (
        "AWS:WindowsRole",
        "1.0",
        "WindowsRole",
        "Name DisplayName FeatureType Installed",
    ),
];

pub(super) fn schemas(requested: Option<&str>) -> Vec<Value> {
    SCHEMAS
        .iter()
        .filter(|s| requested.is_none_or(|q| q == s.0))
        .map(|&(name, version, display, fields)| {
            let attributes = fields
                .split_whitespace()
                .map(|f| json!({"Name":f,"DataType":"string"}))
                .collect::<Vec<_>>();
            json!({"TypeName":name,"Version":version,"DisplayName":display,"Attributes":attributes})
        })
        .collect()
}

fn dimensions<'a>(value: &'a Value, fields: &mut Vec<(&'a str, &'a str)>) -> Result<(), Error> {
    if value.get("Groups").is_some() {
        return Err(Error::unsupported("Inventory aggregator groups"));
    }
    let bad = || {
        Error::new(
            "InvalidAggregatorException",
            "Expected TypeName.Attribute expression",
        )
    };
    let expression = value["Expression"].as_str().ok_or_else(bad)?;
    let (ty, field) = expression.rsplit_once('.').ok_or_else(bad)?;
    if !SCHEMAS
        .iter()
        .any(|&(name, _, _, fields)| name == ty && fields.split_whitespace().any(|f| f == field))
        || field == "Count"
        || fields.len() >= 10
    {
        return Err(bad());
    }
    if fields.iter().any(|&(_, existing)| existing == field) {
        return Err(Error::new(
            "InvalidAggregatorException",
            "Duplicate aggregate attribute",
        ));
    }
    fields.push((ty, field));
    if let Some(children) = value.get("Aggregators") {
        for child in children
            .as_array()
            .filter(|a| !a.is_empty())
            .ok_or_else(bad)?
        {
            dimensions(child, fields)?;
        }
    }
    Ok(())
}

pub(super) fn get(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let aggregators = input["Aggregators"]
        .as_array()
        .filter(|a| (1..=10).contains(&a.len()))
        .ok_or_else(|| Error::new("InvalidAggregatorException", "Expected 1 to 10 aggregators"))?;
    let mut results = Vec::new();
    for aggregator in aggregators {
        let mut fields = Vec::new();
        dimensions(aggregator, &mut fields)?;
        let root = fields[0].0;

        let mut types = BTreeMap::<&str, Vec<&str>>::new();
        for &(ty, field) in &fields {
            types.entry(ty).or_default().push(field);
        }
        let mut counts = BTreeMap::<Vec<(String, String)>, usize>::new();
        'nodes: for id in filtered_ids(db, ctx, input, root)? {
            let mut combinations = BTreeSet::from([Vec::new()]);
            for (ty, attributes) in &types {
                let Some(doc) = load(db, ctx, &id, ty)? else {
                    continue 'nodes;
                };
                let mut next = BTreeSet::new();
                for row in doc["Content"].as_array().into_iter().flatten() {
                    let Some(values) = attributes
                        .iter()
                        .map(|field| {
                            row[*field]
                                .as_str()
                                .map(|value| ((*field).to_owned(), value.to_owned()))
                        })
                        .collect::<Option<Vec<_>>>()
                    else {
                        continue;
                    };
                    for previous in &combinations {
                        let mut combination = previous.clone();
                        combination.extend(values.clone());
                        next.insert(combination);
                    }
                }
                combinations = next;
            }
            // A node counts once even when several inventory rows have the same attributes.
            for combination in combinations {
                *counts.entry(combination).or_default() += 1;
            }
        }
        for (values, count) in counts {
            let mut row = json!({"Count":count.to_string()});
            for (field, value) in values {
                row[field] = json!(value);
            }
            results.push(json!({"TypeName":root,"Row":row}));
        }
    }
    let mut result = page(ctx, "GetInventory", input, results, "Entities")?;
    let rows = result["Entities"].as_array_mut().unwrap();
    let mut data = json!({});
    for row in rows.drain(..) {
        let ty = row["TypeName"].as_str().unwrap();
        if data.get(ty).is_none() {
            data[ty] = json!({"Content":[]});
        }
        data[ty]["Content"]
            .as_array_mut()
            .unwrap()
            .push(row["Row"].clone());
    }
    rows.push(json!({"Data":data}));
    Ok(result)
}
