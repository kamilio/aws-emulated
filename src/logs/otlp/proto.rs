use super::*;
use prost::Message;

#[derive(Clone, PartialEq, Message)]
struct ExportRequest {
    #[prost(message, repeated, tag = "1")]
    resource_logs: Vec<ResourceLogs>,
}

#[derive(Clone, PartialEq, Message)]
struct ResourceLogs {
    #[prost(message, optional, tag = "1")]
    resource: Option<Resource>,
    #[prost(message, repeated, tag = "2")]
    scope_logs: Vec<ScopeLogs>,
    #[prost(string, tag = "3")]
    schema_url: String,
}

#[derive(Clone, PartialEq, Message)]
struct Resource {
    #[prost(message, repeated, tag = "1")]
    attributes: Vec<KeyValue>,
    #[prost(uint32, tag = "2")]
    dropped_attributes_count: u32,
}

#[derive(Clone, PartialEq, Message)]
struct ScopeLogs {
    #[prost(message, optional, tag = "1")]
    scope: Option<Scope>,
    #[prost(message, repeated, tag = "2")]
    log_records: Vec<LogRecord>,
    #[prost(string, tag = "3")]
    schema_url: String,
}

#[derive(Clone, PartialEq, Message)]
struct Scope {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    version: String,
    #[prost(message, repeated, tag = "3")]
    attributes: Vec<KeyValue>,
    #[prost(uint32, tag = "4")]
    dropped_attributes_count: u32,
}

#[derive(Clone, PartialEq, Message)]
struct LogRecord {
    #[prost(fixed64, tag = "1")]
    time_unix_nano: u64,
    #[prost(int32, tag = "2")]
    severity_number: i32,
    #[prost(string, tag = "3")]
    severity_text: String,
    #[prost(message, optional, tag = "5")]
    body: Option<AnyValue>,
    #[prost(message, repeated, tag = "6")]
    attributes: Vec<KeyValue>,
    #[prost(uint32, tag = "7")]
    dropped_attributes_count: u32,
    #[prost(fixed32, tag = "8")]
    flags: u32,
    #[prost(bytes = "vec", tag = "9")]
    trace_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "10")]
    span_id: Vec<u8>,
    #[prost(fixed64, tag = "11")]
    observed_time_unix_nano: u64,
    #[prost(string, tag = "12")]
    event_name: String,
}

#[derive(Clone, PartialEq, Message)]
struct KeyValue {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(message, optional, tag = "2")]
    value: Option<AnyValue>,
}

#[derive(Clone, PartialEq, Message)]
struct AnyValue {
    #[prost(oneof = "Any", tags = "1, 2, 3, 4, 5, 6, 7")]
    value: Option<Any>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum Any {
    #[prost(string, tag = "1")]
    String(String),
    #[prost(bool, tag = "2")]
    Bool(bool),
    #[prost(int64, tag = "3")]
    Int(i64),
    #[prost(double, tag = "4")]
    Double(f64),
    #[prost(message, tag = "5")]
    Array(ArrayValue),
    #[prost(message, tag = "6")]
    Kvlist(KeyValueList),
    #[prost(bytes = "vec", tag = "7")]
    Bytes(Vec<u8>),
}

#[derive(Clone, PartialEq, Message)]
struct ArrayValue {
    #[prost(message, repeated, tag = "1")]
    values: Vec<AnyValue>,
}

#[derive(Clone, PartialEq, Message)]
struct KeyValueList {
    #[prost(message, repeated, tag = "1")]
    values: Vec<KeyValue>,
}

fn any(value: AnyValue) -> Value {
    match value.value {
        None => json!({}),
        Some(Any::String(v)) => json!({"stringValue": v}),
        Some(Any::Bool(v)) => json!({"boolValue": v}),
        Some(Any::Int(v)) => json!({"intValue": v.to_string()}),
        Some(Any::Double(v)) => {
            let v = if v.is_nan() {
                json!("NaN")
            } else if v == f64::INFINITY {
                json!("Infinity")
            } else if v == f64::NEG_INFINITY {
                json!("-Infinity")
            } else {
                json!(v)
            };
            json!({"doubleValue": v})
        }
        Some(Any::Array(v)) => {
            json!({"arrayValue": {"values": v.values.into_iter().map(any).collect::<Vec<_>>()}})
        }
        Some(Any::Kvlist(v)) => json!({"kvlistValue": {"values": attributes(v.values)}}),
        Some(Any::Bytes(v)) => {
            use base64::Engine;
            json!({"bytesValue": base64::engine::general_purpose::STANDARD.encode(v)})
        }
    }
}

fn attributes(values: Vec<KeyValue>) -> Vec<Value> {
    values
        .into_iter()
        .map(|v| {
            let mut result = json!({"key": v.key});
            if let Some(value) = v.value {
                result["value"] = any(value);
            }
            result
        })
        .collect()
}

fn record(v: LogRecord) -> Value {
    let mut result = json!({
        "timeUnixNano": v.time_unix_nano.to_string(),
        "observedTimeUnixNano": v.observed_time_unix_nano.to_string(),
        "severityNumber": v.severity_number,
        "severityText": v.severity_text,
        "attributes": attributes(v.attributes),
        "droppedAttributesCount": v.dropped_attributes_count,
        "flags": v.flags,
        "traceId": v.trace_id.iter().map(|b| format!("{b:02x}")).collect::<String>(),
        "spanId": v.span_id.iter().map(|b| format!("{b:02x}")).collect::<String>(),
        "eventName": v.event_name,
    });
    if let Some(body) = v.body {
        result["body"] = any(body);
    }
    result
}

pub(super) fn decode(bytes: &[u8]) -> Result<Value, Error> {
    let request =
        ExportRequest::decode(bytes).map_err(|e| invalid(format!("Invalid OTLP protobuf: {e}")))?;
    Ok(
        json!({"resourceLogs": request.resource_logs.into_iter().map(|v| {
        let scopes = v.scope_logs.into_iter().map(|s| {
            let mut result = json!({
                "logRecords": s.log_records.into_iter().map(record).collect::<Vec<_>>(),
                "schemaUrl": s.schema_url,
            });
            if let Some(scope) = s.scope {
                result["scope"] = json!({
                    "name": scope.name, "version": scope.version,
                    "attributes": attributes(scope.attributes),
                    "droppedAttributesCount": scope.dropped_attributes_count,
                });
            }
            result
        }).collect::<Vec<_>>();
        let mut result = json!({"scopeLogs": scopes, "schemaUrl": v.schema_url});
        if let Some(resource) = v.resource {
            result["resource"] = json!({
                "attributes": attributes(resource.attributes),
                "droppedAttributesCount": resource.dropped_attributes_count,
            });
        }
        result
    }).collect::<Vec<_>>()}),
    )
}

#[derive(Clone, PartialEq, Message)]
struct ExportResponse {
    #[prost(message, optional, tag = "1")]
    partial_success: Option<PartialSuccess>,
}

#[derive(Clone, PartialEq, Message)]
struct PartialSuccess {
    #[prost(int64, tag = "1")]
    rejected_log_records: i64,
    #[prost(string, tag = "2")]
    error_message: String,
}

pub(super) fn response(rejected: i64, message: String) -> Vec<u8> {
    ExportResponse {
        partial_success: (rejected != 0 || !message.is_empty()).then_some(PartialSuccess {
            rejected_log_records: rejected,
            error_message: message,
        }),
    }
    .encode_to_vec()
}
