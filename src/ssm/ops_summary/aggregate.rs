use super::*;

fn invalid(message: &str) -> Error {
    Error::new("InvalidAggregatorException", message)
}

fn validate(input: &Value, ancestors: &mut Vec<String>) -> Result<(), Error> {
    let aggregators = input["Aggregators"]
        .as_array()
        .filter(|values| (1..=12).contains(&values.len()))
        .ok_or_else(|| invalid("Expected 1 to 12 aggregators"))?;
    for aggregator in aggregators {
        let object = aggregator
            .as_object()
            .ok_or_else(|| invalid("An aggregator must be an object"))?;
        if object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "AggregatorType"
                    | "TypeName"
                    | "AttributeName"
                    | "Values"
                    | "Filters"
                    | "Aggregators"
            )
        }) {
            return Err(invalid("Unknown aggregator member"));
        }
        match aggregator["TypeName"].as_str() {
            Some("AWS:OpsItem") => (),
            Some(_) => return Err(invalid("Unknown OpsData aggregator TypeName")),
            None => return Err(invalid("TypeName is required")),
        }
        match aggregator["AggregatorType"].as_str() {
            Some("count") => (),
            Some("sum" | "range") => {
                return Err(Error::unsupported(
                    "GetOpsSummary sum and range aggregators",
                ));
            }
            _ => return Err(invalid("Invalid AggregatorType")),
        }
        if let Some(values) = aggregator.get("Values") {
            let values = values
                .as_object()
                .ok_or_else(|| invalid("Values must be a map"))?;
            if !values.is_empty() {
                return Err(Error::unsupported("GetOpsSummary count aggregator Values"));
            }
        }
        super::filters(aggregator)?;
        let field = if let Some(value) = aggregator.get("AttributeName") {
            let key = value
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("AttributeName must be a nonempty string"))?;
            let field = super::field(key);
            if !super::FIELDS.contains(&field) {
                return Err(invalid("Unknown aggregate attribute"));
            }
            if ancestors.iter().any(|previous| previous == field) {
                return Err(invalid("Duplicate aggregate attribute"));
            }
            Some(field.to_owned())
        } else {
            None
        };
        if let Some(field) = &field {
            ancestors.push(field.clone());
        }
        if aggregator.get("Aggregators").is_some() {
            validate(aggregator, ancestors)?;
        }
        if field.is_some() {
            ancestors.pop();
        }
    }
    Ok(())
}

fn counts(input: &Value, rows: &[&Value], dimensions: &Value) -> Result<Vec<Value>, Error> {
    let mut result = Vec::new();
    for aggregator in input["Aggregators"].as_array().unwrap() {
        let filters = super::filters(aggregator)?;
        let selected = rows
            .iter()
            .copied()
            .filter(|row| super::matches(row, filters))
            .collect::<Vec<_>>();
        let field = aggregator["AttributeName"].as_str().map(super::field);
        let mut groups = BTreeMap::<String, Vec<&Value>>::new();
        if let Some(field) = field {
            for row in selected {
                if let Some(value) = row[field].as_str() {
                    groups.entry(value.to_owned()).or_default().push(row);
                }
            }
        } else {
            groups.insert(String::new(), selected);
        }
        for (value, group) in groups {
            let mut content = dimensions.clone();
            if let Some(field) = field {
                content[field] = json!(value);
            }
            if aggregator.get("Aggregators").is_some() {
                result.extend(counts(aggregator, &group, &content)?);
            } else {
                content["Count"] = json!(group.len().to_string());
                result.push(content);
            }
        }
    }
    Ok(result)
}

pub(super) fn get(input: &Value, rows: &[Value]) -> Result<Vec<Value>, Error> {
    validate(input, &mut Vec::new())?;
    let rows = rows.iter().collect::<Vec<_>>();
    let content = counts(input, &rows, &json!({}))?;
    // The modeled OpsEntityItem.Content list is capped at 10,000 entries.
    let mut entities = Vec::new();
    let mut rows = content.into_iter();
    loop {
        let chunk = rows.by_ref().take(10_000).collect::<Vec<_>>();
        entities.push(json!({"Data":{"AWS:OpsItem":{"Content":chunk}}}));
        if rows.len() == 0 {
            return Ok(entities);
        }
    }
}
