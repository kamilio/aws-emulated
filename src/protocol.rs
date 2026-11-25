use axum::{
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub struct Context {
    pub account: String,
    pub region: String,
    pub endpoint: String,
}

impl Context {
    pub fn from_request(headers: &HeaderMap, uri: &Uri, endpoint: &str) -> Self {
        let auth = headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default();
        let credential = auth
            .split("Credential=")
            .nth(1)
            .map(|s| s.split(',').next().unwrap_or_default().to_string())
            .or_else(|| {
                uri.query().and_then(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .find(|(k, _)| k == "X-Amz-Credential")
                        .map(|(_, v)| v.into_owned())
                })
            })
            .unwrap_or_default();
        let parts: Vec<_> = credential.split('/').collect();
        let account = parts
            .first()
            .filter(|k| k.len() == 12 && k.bytes().all(|b| b.is_ascii_digit()))
            .copied()
            .unwrap_or("000000000000");
        Self {
            account: account.into(),
            region: parts
                .get(2)
                .filter(|r| !r.is_empty())
                .copied()
                .unwrap_or("us-east-1")
                .into(),
            endpoint: endpoint.into(),
        }
    }

    pub fn partition(&self) -> &str {
        if self.region.starts_with("cn-") {
            "aws-cn"
        } else if self.region.starts_with("us-gov-") {
            "aws-us-gov"
        } else {
            "aws"
        }
    }
}

#[derive(Debug)]
pub struct Error {
    pub code: String,
    pub message: String,
    pub status: StatusCode,
}

impl Error {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            status: StatusCode::BAD_REQUEST,
        }
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            code: "InternalError".into(),
            message: message.into(),
            status: StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
    pub fn unsupported(action: &str) -> Self {
        Self {
            code: "NotImplemented".into(),
            message: format!("Operation {action} is not implemented"),
            status: StatusCode::NOT_IMPLEMENTED,
        }
    }
    pub fn json_response(&self) -> Response {
        (
            self.status,
            [
                ("content-type", "application/x-amz-json-1.0"),
                ("x-amzn-errortype", self.code.as_str()),
            ],
            axum::Json(json!({"__type":self.code,"message":self.message})),
        )
            .into_response()
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        tracing::error!(%error, "Database operation failed");
        Self::internal("Database operation failed")
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::new("InvalidParameterValue", error.to_string())
    }
}

pub struct Request {
    pub service: String,
    pub action: String,
    pub input: Value,
    pub query: bool,
}

impl Request {
    pub fn parse(
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<Self, Error> {
        if (uri.path().starts_with("/v1/") || uri.path().starts_with("/api/v2/"))
            && let Some(request) = crate::msk::request(method, uri, body)?
        {
            return Ok(request);
        }
        if let Some(target) = headers.get("x-amz-target").and_then(|h| h.to_str().ok()) {
            let (prefix, action) = target
                .rsplit_once('.')
                .ok_or_else(|| Error::new("InvalidAction", "Invalid X-Amz-Target"))?;
            let service = match prefix {
                "AmazonSQS" => "sqs",
                _ => prefix,
            };
            return Ok(Self {
                service: service.into(),
                action: action.into(),
                input: serde_json::from_slice(body)?,
                query: false,
            });
        }
        let encoded = if method == Method::GET {
            uri.query().unwrap_or_default().as_bytes()
        } else {
            body
        };
        let form: BTreeMap<String, String> =
            url::form_urlencoded::parse(encoded).into_owned().collect();
        let action = form
            .get("Action")
            .cloned()
            .ok_or_else(|| Error::new("InvalidAction", "Missing Action or X-Amz-Target"))?;
        let signing_service = headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|auth| auth.split("Credential=").nth(1))
            .and_then(|credential| credential.split('/').nth(3));
        let service = if signing_service == Some("ec2") {
            "ec2"
        } else if action == "GetCallerIdentity" {
            "sts"
        } else {
            "sqs"
        };
        if service == "ec2" {
            return Ok(Self {
                service: service.into(),
                action,
                input: serde_json::to_value(form)?,
                query: true,
            });
        }
        let mut input = query_fields(&form)?;
        let prefix = format!("{action}RequestEntry.");
        let mut entries: BTreeMap<u32, BTreeMap<String, String>> = BTreeMap::new();
        for (key, value) in &form {
            if let Some((index, field)) = key.strip_prefix(&prefix).and_then(|k| k.split_once('.'))
            {
                let index = index.parse().map_err(|_| {
                    Error::new("InvalidParameterValue", "Invalid batch entry index")
                })?;
                entries
                    .entry(index)
                    .or_default()
                    .insert(field.into(), value.clone());
            }
        }
        if !entries.is_empty() {
            let values = entries
                .values()
                .map(|entry| query_fields(entry).map(Value::Object))
                .collect::<Result<Vec<_>, _>>()?;
            input.insert("Entries".into(), Value::Array(values));
        }
        if action == "CreateQueue"
            && let Some(tags) = input.remove("Tags")
        {
            input.insert("tags".into(), tags);
        }
        if !input.contains_key("QueueUrl") && uri.path() != "/" {
            input.insert("QueueUrl".into(), json!(uri.path()));
        }
        Ok(Self {
            service: service.into(),
            action,
            input: Value::Object(input),
            query: true,
        })
    }
}

fn query_fields(form: &BTreeMap<String, String>) -> Result<serde_json::Map<String, Value>, Error> {
    let mut input = serde_json::Map::new();
    for (key, value) in form {
        if !key.contains('.') {
            let value = if matches!(
                key.as_str(),
                "DelaySeconds"
                    | "MaxNumberOfMessages"
                    | "VisibilityTimeout"
                    | "WaitTimeSeconds"
                    | "MaxResults"
            ) {
                json!(value.parse::<i64>().map_err(|_| Error::new(
                    "InvalidParameterValue",
                    format!("{key} must be an integer")
                ))?)
            } else {
                json!(value)
            };
            input.insert(key.clone(), value);
        }
    }
    for (prefix, target, key_name) in [("Attribute", "Attributes", "Name"), ("Tag", "Tags", "Key")]
    {
        let mut map = serde_json::Map::new();
        for (key, name) in form {
            if let Some(index) = key
                .strip_prefix(&format!("{prefix}."))
                .and_then(|k| k.strip_suffix(&format!(".{key_name}")))
                && let Some(value) = form.get(&format!("{prefix}.{index}.Value"))
            {
                map.insert(name.clone(), json!(value));
            }
        }
        if !map.is_empty() {
            input.insert(target.into(), Value::Object(map));
        }
    }
    let mut attributes = serde_json::Map::new();
    for (key, name) in form {
        if let Some(index) = key
            .strip_prefix("MessageAttribute.")
            .and_then(|k| k.strip_suffix(".Name"))
        {
            let mut value = serde_json::Map::new();
            for field in ["DataType", "StringValue", "BinaryValue"] {
                if let Some(content) = form.get(&format!("MessageAttribute.{index}.Value.{field}"))
                {
                    value.insert(field.into(), json!(content));
                }
            }
            attributes.insert(name.clone(), Value::Object(value));
        }
    }
    if !attributes.is_empty() {
        input.insert("MessageAttributes".into(), Value::Object(attributes));
    }
    for field in ["AttributeName", "MessageAttributeName", "TagKey"] {
        let values: Vec<_> = form
            .iter()
            .filter(|(k, _)| k.starts_with(&format!("{field}.")))
            .map(|(_, v)| json!(v))
            .collect();
        if !values.is_empty() {
            input.insert(format!("{field}s"), Value::Array(values));
        }
    }
    Ok(input)
}

pub fn respond(service: &str, action: &str, query: bool, result: Result<Value, Error>) -> Response {
    let request_id = uuid::Uuid::new_v4().to_string();
    if service == "ec2" {
        return crate::ec2::respond(action, &request_id, result);
    }
    let query_error = if service == "sqs" {
        result.as_ref().err().map(|error| {
            format!(
                "{};{}",
                query_error_code(&error.code),
                if error.status.is_server_error() {
                    "Receiver"
                } else {
                    "Sender"
                }
            )
        })
    } else {
        None
    };
    let mut response = if query {
        let namespace = if service == "sts" {
            "https://sts.amazonaws.com/doc/2011-06-15/"
        } else {
            "http://queue.amazonaws.com/doc/2012-11-05/"
        };
        match result {
            Ok(body) => {
                let mut xml = format!("<{action}Response xmlns=\"{namespace}\"><{action}Result>");
                if let Some(map) = body.as_object() {
                    for (key, value) in map {
                        write_xml(&mut xml, key, value, action);
                    }
                }
                xml.push_str(&format!("</{action}Result><ResponseMetadata><RequestId>{request_id}</RequestId></ResponseMetadata></{action}Response>"));
                ([("content-type", "text/xml")], xml).into_response()
            }
            Err(error) => {
                let code = query_error_code(&error.code);
                let xml = format!(
                    "<ErrorResponse xmlns=\"{namespace}\"><Error><Type>Sender</Type><Code>{}</Code><Message>{}</Message></Error><RequestId>{request_id}</RequestId></ErrorResponse>",
                    escape(code),
                    escape(&error.message)
                );
                (error.status, [("content-type", "text/xml")], xml).into_response()
            }
        }
    } else {
        match result {
            Ok(body) => (
                [("content-type", "application/x-amz-json-1.0")],
                axum::Json(body),
            )
                .into_response(),
            Err(error) => error.json_response(),
        }
    };
    if let Some(query_error) = query_error
        && let Ok(value) = query_error.parse()
    {
        response.headers_mut().insert("x-amzn-query-error", value);
    }
    if service == "kafka" {
        response.headers_mut().insert(
            "content-type",
            "application/json".parse().expect("static header"),
        );
    }
    response.headers_mut().insert(
        "x-amzn-requestid",
        request_id.parse().expect("UUID is a header value"),
    );
    response
}

fn write_xml(out: &mut String, key: &str, value: &Value, action: &str) {
    if let Some(array) = value.as_array() {
        let item = match key {
            "Messages" => "Message",
            "QueueUrls" | "queueUrls" => "QueueUrl",
            "Successful" => match action {
                "SendMessageBatch" => "SendMessageBatchResultEntry",
                "DeleteMessageBatch" => "DeleteMessageBatchResultEntry",
                "ChangeMessageVisibilityBatch" => "ChangeMessageVisibilityBatchResultEntry",
                _ => "member",
            },
            "Failed" => "BatchResultErrorEntry",
            _ => "member",
        };
        for value in array {
            write_xml(out, item, value, action);
        }
    } else if let Some(map) = value.as_object() {
        if key == "Attributes" || key == "Tags" {
            let item = if key == "Attributes" {
                "Attribute"
            } else {
                "Tag"
            };
            let name_field = if key == "Tags" { "Key" } else { "Name" };
            for (name, value) in map {
                out.push_str(&format!(
                    "<{item}><{name_field}>{}</{name_field}><Value>{}</Value></{item}>",
                    escape(name),
                    escape(value.as_str().unwrap_or_default())
                ));
            }
        } else if key == "MessageAttributes" {
            for (name, value) in map {
                out.push_str(&format!(
                    "<MessageAttribute><Name>{}</Name><Value>",
                    escape(name)
                ));
                if let Some(fields) = value.as_object() {
                    for field in ["DataType", "StringValue", "BinaryValue"] {
                        if let Some(value) = fields.get(field) {
                            write_xml(out, field, value, action);
                        }
                    }
                }
                out.push_str("</Value></MessageAttribute>");
            }
        } else {
            out.push_str(&format!("<{key}>"));
            for (key, value) in map {
                write_xml(out, key, value, action);
            }
            out.push_str(&format!("</{key}>"));
        }
    } else {
        out.push_str(&format!(
            "<{key}>{}</{key}>",
            escape(
                &value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string())
            )
        ));
    }
}

fn escape(value: &str) -> String {
    quick_xml::escape::escape(value).into_owned()
}

fn query_error_code(code: &str) -> &str {
    match code {
        "QueueDoesNotExist" => "AWS.SimpleQueueService.NonExistentQueue",
        "QueueNameExists" => "QueueAlreadyExists",
        "TooManyEntriesInBatchRequest" => "AWS.SimpleQueueService.TooManyEntriesInBatchRequest",
        "EmptyBatchRequest" => "AWS.SimpleQueueService.EmptyBatchRequest",
        "BatchEntryIdsNotDistinct" => "AWS.SimpleQueueService.BatchEntryIdsNotDistinct",
        "InvalidBatchEntryId" => "AWS.SimpleQueueService.InvalidBatchEntryId",
        _ => code,
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}
