//! The AWS Lambda envelope shared by local and independent queue readers.
use serde_json::{Value, json};

pub(crate) fn record(message: &Value, source: &str, region: &str) -> Value {
    let mut attributes = serde_json::Map::new();
    if let Some(values) = message["MessageAttributes"].as_object() {
        for (name, value) in values {
            let mut attribute =
                json!({"dataType":value["DataType"],"stringListValues":[],"binaryListValues":[]});
            if let Some(value) = value.get("StringValue") {
                attribute["stringValue"] = value.clone();
            }
            if let Some(value) = value.get("BinaryValue") {
                attribute["binaryValue"] = value.clone();
            }
            attributes.insert(name.clone(), attribute);
        }
    }
    json!({"messageId":message["MessageId"],"receiptHandle":message["ReceiptHandle"],"body":message["Body"],"attributes":message.get("Attributes").cloned().unwrap_or(json!({})),"messageAttributes":attributes,"md5OfBody":message["MD5OfBody"],"eventSource":"aws:sqs","eventSourceARN":source,"awsRegion":region})
}
