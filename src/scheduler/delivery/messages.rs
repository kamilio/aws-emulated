use super::*;

pub(super) fn validate(ctx: &Context, kind: &str, target: &Value) -> Result<(), Error> {
    if target.get("SqsParameters").is_some() {
        return Err(invalid(
            "Put SendMessage fields inside universal target Input",
        ));
    }
    let input: Value = serde_json::from_str(required(target, "Input")?)
        .map_err(|_| invalid("Universal target Input must be a JSON request object"))?;
    let (destination, list, fifo) = if kind == "sqs" {
        let queue = queue::arn(ctx, required(&input, "QueueUrl")?)?;
        ("QueueUrl", "Entries", queue.ends_with(".fifo"))
    } else {
        let topic = required(&input, "TopicArn")?;
        if universal(ctx, topic).is_some() || service(ctx, topic)? != "sns" {
            return Err(invalid("Expected a local SNS topic ARN"));
        }
        (
            "TopicArn",
            "PublishBatchRequestEntries",
            topic.ends_with(".fifo"),
        )
    };
    if required(target, "Arn")?.ends_with("Batch") {
        let fields = input
            .as_object()
            .ok_or_else(|| invalid("Expected a message batch request object"))?;
        for key in fields.keys() {
            if key != destination && key != list {
                return Err(invalid(format!(
                    "Unsupported {kind} batch request field {key}"
                )));
            }
        }
        let entries = input[list]
            .as_array()
            .filter(|entries| (1..=10).contains(&entries.len()))
            .ok_or_else(|| invalid("Batch requires 1 to 10 Entries"))?;
        let mut ids = std::collections::HashSet::new();
        for entry in entries {
            let id = required(entry, "Id")?;
            if id.len() > 80
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                || !ids.insert(id)
            {
                return Err(invalid("Batch requires distinct valid entry IDs"));
            }
            validate_request(kind, entry, fifo, "Id")?;
        }
        return Ok(());
    }
    validate_request(kind, &input, fifo, destination)
}

fn validate_request(kind: &str, input: &Value, fifo: bool, key_field: &str) -> Result<(), Error> {
    let fields = input
        .as_object()
        .ok_or_else(|| invalid("Expected a message request object"))?;
    for key in fields.keys() {
        match (kind, key.as_str()) {
            (_, field) if field == key_field => {}
            ("sqs", "MessageBody" | "DelaySeconds" | "MessageSystemAttributes")
            | ("sns", "Message" | "Subject" | "MessageStructure")
            | (_, "MessageAttributes" | "MessageGroupId" | "MessageDeduplicationId") => {}
            _ => return Err(invalid(format!("Unsupported {kind} request field {key}"))),
        }
    }
    if kind == "sqs" {
        required(input, "MessageBody")?;
        if let Some(delay) = input.get("DelaySeconds") {
            if delay.as_u64().is_none_or(|v| v > 900 || (fifo && v > 0)) {
                return Err(invalid("Invalid SendMessage DelaySeconds"));
            }
        }
    } else {
        required(input, "Message")?;
        if input.get("Subject").is_some_and(|s| {
            s.as_str()
                .is_none_or(|v| v.chars().count() >= 100 || v.chars().any(char::is_control))
        }) {
            return Err(invalid("Invalid Publish Subject"));
        }
        if input.get("MessageStructure").is_some_and(|v| v != "json") {
            return Err(invalid("Invalid Publish MessageStructure"));
        }
    }
    if fifo {
        required(input, "MessageGroupId")?;
    }
    for field in ["MessageGroupId", "MessageDeduplicationId"] {
        if input.get(field).is_some()
            && (required(input, field)?.len() > 128 || (!fifo && field == "MessageDeduplicationId"))
        {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    if let Some(attributes) = input.get("MessageSystemAttributes") {
        let attrs = attributes
            .as_object()
            .ok_or_else(|| invalid("MessageSystemAttributes must be an object"))?;
        for (name, attr) in attrs {
            if name != "AWSTraceHeader"
                || required(attr, "DataType")? != "String"
                || attr.get("BinaryValue").is_some()
            {
                return Err(invalid("Expected AWSTraceHeader with String data type"));
            }
            required(attr, "StringValue")?;
        }
    }
    if let Some(attributes) = input.get("MessageAttributes") {
        let attrs = attributes
            .as_object()
            .ok_or_else(|| invalid("MessageAttributes must be an object"))?;
        for attr in attrs.values() {
            let binary = required(attr, "DataType")?.split('.').next() == Some("Binary");
            if binary {
                let encoded = required(attr, "BinaryValue")?;
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|_| invalid("Invalid base64 BinaryValue"))?;
            } else {
                required(attr, "StringValue")?;
            }
            if attr
                .get(if binary { "StringValue" } else { "BinaryValue" })
                .is_some()
            {
                return Err(invalid(
                    "Expected one string or binary message attribute value",
                ));
            }
        }
    }
    Ok(())
}
