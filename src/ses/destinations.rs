//! Shared configuration-set event destinations for SES and SESv2.
use super::*;

fn definition(input: &Value) -> Result<Value, Error> {
    let object = input.as_object().ok_or_else(|| invalid("EventDestination must be an object"))?;
    let events = strings(input, "MatchingEventTypes")?;
    if events.is_empty() || events.iter().any(|event| ![
        "SEND", "REJECT", "BOUNCE", "COMPLAINT", "DELIVERY", "OPEN", "CLICK",
        "RENDERING_FAILURE", "DELIVERY_DELAY", "SUBSCRIPTION",
    ].contains(event)) {
        return Err(invalid("Invalid MatchingEventTypes"));
    }
    if input.get("Enabled").is_some_and(|v| !v.is_boolean()) {
        return Err(invalid("Enabled must be a boolean"));
    }
    let destinations = ["CloudWatchDestination", "KinesisFirehoseDestination", "SnsDestination", "EventBridgeDestination", "PinpointDestination"];
    if destinations.iter().filter(|key| input.get(**key).is_some()).count() != 1 {
        return Err(invalid("Exactly one event destination is required"));
    }
    for key in object.keys() {
        if key != "Enabled" && key != "MatchingEventTypes" && !destinations.contains(&key.as_str()) {
            return Err(invalid("Unknown event destination field"));
        }
    }
    for (key, fields) in [
        ("KinesisFirehoseDestination", &["IamRoleArn", "DeliveryStreamArn"][..]),
        ("SnsDestination", &["TopicArn"][..]),
        ("EventBridgeDestination", &["EventBusArn"][..]),
        ("PinpointDestination", &["ApplicationArn"][..]),
    ] {
        if let Some(destination) = input.get(key) {
            for field in fields {
                let arn = required(destination, field)?;
                let parts: Vec<_> = arn.splitn(6, ':').collect();
                if parts.len() != 6 || parts[0] != "arn" || parts[1].is_empty() || parts[2].is_empty() || parts[5].is_empty() {
                    return Err(invalid(format!("Invalid {field}")));
                }
            }
        }
    }
    if let Some(destination) = input.get("CloudWatchDestination") {
        let dimensions = destination["DimensionConfigurations"].as_array()
            .filter(|values| !values.is_empty())
            .ok_or_else(|| invalid("DimensionConfigurations must be a nonempty list"))?;
        for dimension in dimensions {
            for field in ["DimensionName", "DefaultDimensionValue"] {
                let value = required(dimension, field)?;
                if value.len() > 255 || !value.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b) || (field == "DefaultDimensionValue" && b"@.".contains(&b))) {
                    return Err(invalid(format!("Invalid {field}")));
                }
            }
            if !["MESSAGE_TAG", "EMAIL_HEADER", "LINK_TAG"].contains(&required(dimension, "DimensionValueSource")?) {
                return Err(invalid("Invalid DimensionValueSource"));
            }
        }
    }
    let mut result = input.clone();
    if result.get("Enabled").is_none() { result["Enabled"] = json!(false); }
    Ok(result)
}

pub(super) fn handle(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let set_name = required(input, "ConfigurationSetName")?;
    let mut set = load(db, ctx, "configuration-set", set_name)?;
    if action == "GetConfigurationSetEventDestinations" {
        return Ok(json!({"EventDestinations":set.get("EventDestinations").cloned().unwrap_or(json!([]))}));
    }
    let destination_name = required(input, "EventDestinationName")?;
    name(destination_name)?;
    let mut rows = set.get("EventDestinations").and_then(Value::as_array).cloned().unwrap_or_default();
    let position = rows.iter().position(|row| row["Name"] == destination_name);
    if action == "CreateConfigurationSetEventDestination" && position.is_some() {
        return Err(Error::new("EventDestinationAlreadyExists", "Event destination already exists"));
    }
    if action != "CreateConfigurationSetEventDestination" && position.is_none() {
        return Err(Error::new("EventDestinationDoesNotExist", "Event destination does not exist"));
    }
    if action == "DeleteConfigurationSetEventDestination" {
        rows.remove(position.unwrap());
    } else {
        let mut destination = definition(&input["EventDestination"])?;
        destination["Name"] = json!(destination_name);
        if let Some(position) = position { rows[position] = destination; }
        else { rows.push(destination); }
    }
    set["EventDestinations"] = json!(rows);
    save(db, ctx, "configuration-set", set_name, &set)?;
    Ok(json!({}))
}

// Classic SES uses different names for the same persisted destination fields.
pub(super) fn classic(destination: &mut Value, to_v2: bool) -> Result<(), Error> {
    let object = destination.as_object_mut().ok_or_else(|| invalid("EventDestination must be an object"))?;
    let (from, to) = if to_v2 { ("SNSDestination", "SnsDestination") } else { ("SnsDestination", "SNSDestination") };
    if let Some(value) = object.remove(from) { object.insert(to.into(), value); }
    for (field,classic,v2) in [
        (to, "TopicARN", "TopicArn"),
        ("KinesisFirehoseDestination", "IAMRoleARN", "IamRoleArn"),
        ("KinesisFirehoseDestination", "DeliveryStreamARN", "DeliveryStreamArn"),
    ] {
        let (source,target)=if to_v2 {(classic,v2)} else {(v2,classic)};
        if let Some(target_fields)=object.get_mut(field).and_then(Value::as_object_mut)
            && let Some(value)=target_fields.remove(source) {
            target_fields.insert(target.into(),value);
        }
    }
    if let Some(events) = destination["MatchingEventTypes"].as_array_mut() {
        for event in events {
            let pairs = [("send", "SEND"), ("reject", "REJECT"), ("bounce", "BOUNCE"),
                ("complaint", "COMPLAINT"), ("delivery", "DELIVERY"), ("open", "OPEN"),
                ("click", "CLICK"), ("renderingFailure", "RENDERING_FAILURE")];
            if let Some((old, new)) = pairs.iter().find(|(old, new)| *event == if to_v2 { *old } else { *new }) {
                *event = json!(if to_v2 { new } else { old });
            } else if to_v2 { return Err(invalid("Invalid MatchingEventTypes")); }
        }
    }
    if let Some(dimensions) = destination.get_mut("CloudWatchDestination").and_then(|v| v.get_mut("DimensionConfigurations")).and_then(Value::as_array_mut) {
        for dimension in dimensions {
            let pairs = [("messageTag", "MESSAGE_TAG"), ("emailHeader", "EMAIL_HEADER"), ("linkTag", "LINK_TAG")];
            if let Some((old, new)) = pairs.iter().find(|(old, new)| dimension["DimensionValueSource"] == if to_v2 { *old } else { *new }) {
                dimension["DimensionValueSource"] = json!(if to_v2 { new } else { old });
            } else if to_v2 { return Err(invalid("Invalid DimensionValueSource")); }
        }
    }
    Ok(())
}
