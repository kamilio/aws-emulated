use super::*;

const KIND: &str = "instance-event-notification-attributes";

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut row = list(db, ctx, KIND)?
        .into_iter()
        .next()
        .unwrap_or_else(|| json!({"includeAllTagsOfInstance":false,"instanceTagKeySet":[]}));
    if action == "DescribeInstanceEventNotificationAttributes" {
        return Ok(json!({"instanceTagAttribute":row}));
    }
    let registering = match action {
        "RegisterInstanceEventNotificationAttributes" => true,
        "DeregisterInstanceEventNotificationAttributes" => false,
        _ => return Err(Error::unsupported(action)),
    };
    let all = input["InstanceTagAttribute.IncludeAllTagsOfInstance"]
        .as_str()
        .map(boolean)
        .transpose()?;
    let keys = values(input, "InstanceTagAttribute.InstanceTagKey");
    if all.is_some() == !keys.is_empty() {
        return Err(invalid(
            "Specify either IncludeAllTagsOfInstance or InstanceTagKeys",
        ));
    }
    if let Some(all) = all {
        if all != registering {
            return Err(invalid(
                "Use true to register all tag keys or false to deregister all tag keys",
            ));
        }
        row["includeAllTagsOfInstance"] = json!(all);
        row["instanceTagKeySet"] = json!([]);
    } else {
        if keys.iter().any(|key| key.is_empty()) {
            return Err(invalid("Tag keys must not be empty"));
        }
        if row["includeAllTagsOfInstance"] == true {
            return Err(invalid(
                "Deregister all tag keys before changing individual tag keys",
            ));
        }
        let current = row["instanceTagKeySet"].as_array_mut().unwrap();
        for key in keys {
            let key = Value::String(key);
            if registering {
                if !current.contains(&key) {
                    current.push(key);
                }
            } else {
                current.retain(|value| value != &key);
            }
        }
    }
    save(db, ctx, KIND, "default", &row)?;
    Ok(json!({"instanceTagAttribute":row}))
}
