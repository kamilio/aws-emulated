use super::*;
fn reserved(name: &str) -> bool {
    name.starts_with("ecs.") || name.starts_with("com.amazonaws.ecs.")
}
fn validate(value: &Value, custom: bool) -> Result<(), Error> {
    let name = required(value, "name")?;
    if name.len() > 128
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_/.\\".contains(&b))
    {
        return Err(invalid("Invalid attribute name"));
    }
    if custom && reserved(name) {
        return Err(invalid(
            "Built-in ECS attributes cannot be changed through custom attribute APIs",
        ));
    }
    if let Some(value) = value.get("value") {
        let value = value
            .as_str()
            .ok_or_else(|| invalid("Attribute value must be a string"))?;
        if value.is_empty()
            || value.len() > 128
            || value.trim() != value
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_/.\\:@ ".contains(&b))
        {
            return Err(invalid("Invalid attribute value"));
        }
    }
    if value
        .get("targetType")
        .is_some_and(|v| v != "container-instance")
    {
        return Err(invalid("targetType must be container-instance"));
    }
    Ok(())
}
fn merge(doc: &mut Value, attribute: &Value) -> Result<Value, Error> {
    let target = required(doc, "containerInstanceArn")?.to_owned();
    let mut value =
        json!({"name":attribute["name"],"targetType":"container-instance","targetId":target});
    if let Some(v) = attribute.get("value") {
        value["value"] = v.clone();
    }
    let attrs = doc["attributes"].as_array_mut().expect("attributes");
    attrs.retain(|old| old["name"] != value["name"]);
    attrs.push(value.clone());
    attrs.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    if attrs
        .iter()
        .filter(|v| !reserved(v["name"].as_str().unwrap()))
        .count()
        > 10
    {
        return Err(Error::new(
            "AttributeLimitExceededException",
            "At most 10 custom attributes per resource",
        ));
    }
    Ok(value)
}
pub(super) fn register(doc: &mut Value, input: &Value) -> Result<(), Error> {
    let attrs = input
        .as_array()
        .filter(|v| v.len() <= 200)
        .ok_or_else(|| invalid("Invalid attributes"))?;
    for value in attrs {
        validate(value, false)?;
        if value.get("targetId").is_some_and(|v| {
            v != &doc["containerInstanceArn"]
                && v.as_str()
                    != doc["containerInstanceArn"]
                        .as_str()
                        .and_then(|s| s.rsplit('/').next())
        }) {
            return Err(invalid(
                "Attribute target does not match registered instance",
            ));
        }
        merge(doc, value)?;
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListAttributes" {
        if required(input, "targetType")? != "container-instance" {
            return Err(invalid("targetType must be container-instance"));
        }
        if input.get("attributeValue").is_some() && input.get("attributeName").is_none() {
            return Err(invalid("attributeValue requires attributeName"));
        }
        let mut values = Vec::new();
        for doc in rows(db, ctx, cluster, false)? {
            if doc["status"] == "INACTIVE" {
                continue;
            }
            for value in doc["attributes"].as_array().unwrap() {
                if input
                    .get("attributeName")
                    .is_some_and(|v| *v != value["name"])
                    || input
                        .get("attributeValue")
                        .is_some_and(|v| *v != value["value"])
                {
                    continue;
                }
                values.push(value.clone());
            }
        }
        return page(ctx, action, input, "attributes", values);
    }
    let input_attrs = input["attributes"]
        .as_array()
        .filter(|v| (1..=10).contains(&v.len()))
        .ok_or_else(|| invalid("Specify 1 to 10 attributes"))?;
    let mut response = Vec::new();
    for attribute in input_attrs {
        validate(attribute, true)?;
        let target = required(attribute, "targetId")?;
        if !target.starts_with("arn:") && attribute.get("targetType").is_none() {
            return Err(invalid("Short attribute target IDs require targetType"));
        }
        let mut doc = load(db, ctx, cluster, target)?
            .filter(|v| v["status"] != "INACTIVE")
            .ok_or_else(|| Error::new("TargetNotFoundException", "Attribute target not found"))?;
        if action == "PutAttributes" {
            response.push(merge(&mut doc, attribute)?);
        } else {
            let attrs = doc["attributes"].as_array_mut().unwrap();
            if let Some(index) = attrs.iter().position(|v| v["name"] == attribute["name"]) {
                response.push(attrs.remove(index));
            }
        }
        save(db, ctx, &doc)?;
    }
    Ok(json!({"attributes":response}))
}
