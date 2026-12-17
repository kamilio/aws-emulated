#[cfg(feature = "msk")]
mod msk;

use axum::{
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub use crate::{Context, Error};

pub struct Request {
    pub service: String,
    pub action: String,
    #[cfg_attr(
        not(any(
            feature = "sqs",
            feature = "ec2",
            feature = "kms",
            feature = "secretsmanager",
            feature = "iam"
        )),
        allow(dead_code)
    )]
    pub input: Value,
    pub query: bool,
    #[cfg(feature = "cloudwatch")]
    pub cbor: bool,
}

#[cfg(feature = "cloudwatch")]
pub fn widget_png(body: &Value) -> Response {
    use base64::{Engine, engine::general_purpose::STANDARD};
    match body["MetricWidgetImage"].as_str().and_then(|s| STANDARD.decode(s).ok()) {
        Some(bytes) => ([
            ("content-type", "image/png".to_owned()),
            ("x-amzn-requestid", crate::request_metadata::id()),
        ], bytes).into_response(),
        None => respond("cloudwatch", "GetMetricWidgetImage", true, Err(Error::internal("Invalid metric widget image"))),
    }
}

impl Request {
    #[cfg(feature = "cloudwatch")]
    pub fn raw_widget(&self) -> bool {
        self.query && self.service == "cloudwatch" && self.action == "GetMetricWidgetImage"
            && self.input["OutputFormat"] == "image/png"
    }

    pub fn parse(
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<Self, Error> {
        #[cfg(feature = "cloudwatch")]
        if crate::cloudwatch::is_query_get(method, uri, headers) {
            let form = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
            let (action, input) = crate::cloudwatch::query_get(&form)?;
            if action == "PutMetricData" && uri.query().unwrap_or_default().len() > 1024 * 1024 {
                return Err(Error::new(
                    "RequestEntityTooLarge",
                    "CloudWatch request exceeds 1 MiB",
                ));
            }
            return Ok(Self {
                service: "cloudwatch".into(),
                action,
                input,
                query: true,
                cbor: false,
            });
        }
        #[cfg(any(feature = "cloudwatch", feature = "msk"))]
        let decoded;
        #[cfg(any(feature = "cloudwatch", feature = "msk"))]
        let body = if headers.get("content-encoding").is_some_and(|v| v == "gzip") {
            use std::io::Read;
            let mut output = Vec::new();
            flate2::read::GzDecoder::new(body)
                .take(8 * 1024 * 1024 + 1)
                .read_to_end(&mut output)
                .map_err(|_| Error::new("InvalidParameterValue", "Invalid gzip request body"))?;
            if output.len() > 8 * 1024 * 1024 {
                return Err(Error::new(
                    "RequestEntityTooLarge",
                    "Decompressed request exceeds 8 MiB",
                ));
            }
            decoded = output;
            decoded.as_slice()
        } else {
            body
        };
        #[cfg(feature = "cloudwatch")]
        if let Some(action) = crate::cloudwatch::cbor::action(uri) {
            if method != Method::POST || action.is_empty() || action.contains('/') {
                return Err(Error::new(
                    "InvalidAction",
                    "Invalid CloudWatch CBOR operation",
                ));
            }
            if action == "PutMetricData" && body.len() > 1024 * 1024 {
                return Err(Error::new(
                    "RequestEntityTooLarge",
                    "CloudWatch request exceeds 1 MiB",
                ));
            }
            return Ok(Self {
                service: "cloudwatch".into(),
                action: action.into(),
                input: crate::cloudwatch::cbor::decode(body)?,
                query: false,
                cbor: true,
            });
        }
        #[cfg(feature = "msk")]
        if (uri.path().starts_with("/v1/") || uri.path().starts_with("/api/v2/") || uri.path().starts_with("/replication/v1/"))
            && let Some(request) = msk::request(method, uri, body)?
        {
            return Ok(request);
        }
        if let Some(target) = headers.get("x-amz-target").and_then(|h| h.to_str().ok()) {
            let (prefix, action) = target
                .rsplit_once('.')
                .ok_or_else(|| Error::new("InvalidAction", "Invalid X-Amz-Target"))?;
            let service = match prefix {
                "AmazonSQS" => "sqs",
                "AWSCognitoIdentityService" => "cognito-identity",
                "ServiceQuotasV20190624" => "servicequotas",
                "Route53Resolver" => "route53resolver",
                "ResourceGroupsTaggingAPI_20170126" => "resourcegroupstaggingapi",
                "com.amazonaws.cloudtrail.v20131101.CloudTrail_20131101" | "CloudTrail_20131101" => "cloudtrail",
                "AWSCognitoIdentityProviderService" => "cognito-idp",
                "AmazonEC2ContainerRegistry_V20150921" => "ecr",
                "AmazonEC2ContainerServiceV20141113" => "ecs",
                "AnyScaleFrontendService" => "application-autoscaling",
                "AWSEvents" => "events",
                "AWSStepFunctions" => "states",
                "GraniteServiceVersion20100801" => "cloudwatch",
                "AmazonSSM" => "ssm",
                "Logs" | "Logs_20140328" => "logs",
                "DynamoDB_20120810" => "dynamodb",
                "DynamoDBStreams_20120810" => "dynamodbstreams",
                "TrentService" => "kms",
                "CertificateManager" => "acm",
                _ => prefix,
            };
            if service == "cloudwatch" && action == "PutMetricData" && body.len() > 1024 * 1024 {
                return Err(Error::new(
                    "RequestEntityTooLarge",
                    "CloudWatch request exceeds 1 MiB",
                ));
            }
            return Ok(Self {
                service: service.into(),
                action: action.into(),
                input: match service {
                    #[cfg(feature = "cognitoidentity")]
                    "cognito-identity" => crate::cognitoidentity::parse_input(body)?,
                    #[cfg(feature = "servicequotas")]
                    "servicequotas" => crate::servicequotas::parse_input(body)?,
                    #[cfg(feature = "stepfunctions")]
                    "states" if matches!(action, "StartExecution" | "StartSyncExecution") => {
                        let mut input: Value = serde_json::from_slice(body)?;
                        if let Some(header) = headers.get("x-amzn-trace-id").and_then(|h| h.to_str().ok())
                            && let Some(fields) = input.as_object_mut()
                        {
                            fields.insert("traceHeader".into(), json!(header));
                        }
                        input
                    }
                    _ => serde_json::from_slice(body)?,
                },
                query: false,
                #[cfg(feature = "cloudwatch")]
                cbor: false,
            });
        }
        let encoded = if method == Method::GET {
            uri.query().unwrap_or_default().as_bytes()
        } else {
            body
        };
        let mut form: BTreeMap<String, String> =
            url::form_urlencoded::parse(encoded).into_owned().collect();
        let action = form
            .get("Action")
            .or_else(|| form.get("Operation"))
            .cloned()
            .ok_or_else(|| Error::new("InvalidAction", "Missing Action or X-Amz-Target"))?;
        if form.remove("Operation").is_some() {
            form.insert("Action".into(), action.clone());
        }
        let signing_service = headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|auth| auth.split("Credential=").nth(1))
            .and_then(|credential| credential.split('/').nth(3));
        let service = match signing_service {
            Some("ec2") => "ec2",
            Some("autoscaling") => "autoscaling",
            Some("elasticloadbalancing")
                if form.get("Version").is_some_and(|v| v == "2015-12-01") =>
            {
                "elbv2"
            }
            Some("iam") => "iam",
            Some("sts") => "sts",
            Some("sns") => "sns",
            Some("rds") => "rds",
            Some("elasticache") => "elasticache",
            Some("monitoring") => "cloudwatch",
            _ if form.get("Version").is_some_and(|v| v == "2015-02-02") => "elasticache",
            _ if form.get("Version").is_some_and(|v| v == "2015-12-01") => "elbv2",
            _ if form.get("Version").is_some_and(|v| v == "2011-01-01") => "autoscaling",
            _ if form.get("Version").is_some_and(|v| v == "2010-08-01") => "cloudwatch",
            _ if form
                .get("Version")
                .is_some_and(|version| version == "2014-10-31") =>
            {
                "rds"
            }
            _ if form
                .get("Version")
                .is_some_and(|version| version == "2010-03-31") =>
            {
                "sns"
            }
            _ if form
                .get("Version")
                .is_some_and(|version| version == "2010-05-08") =>
            {
                "iam"
            }
            _ if action == "GetCallerIdentity"
                || form
                    .get("Version")
                    .is_some_and(|version| version == "2011-06-15") =>
            {
                "sts"
            }
            _ => "sqs",
        };
        #[cfg(feature = "cloudwatch")]
        if service == "cloudwatch" {
            if action == "PutMetricData" && encoded.len() > 1024 * 1024 {
                return Err(Error::new(
                    "RequestEntityTooLarge",
                    "CloudWatch request exceeds 1 MiB",
                ));
            }
            return Ok(Self {
                service: service.into(),
                action,
                input: crate::cloudwatch::query(&form)?,
                query: true,
                #[cfg(feature = "cloudwatch")]
                cbor: false,
            });
        }
        if matches!(
            service,
            "iam" | "sts" | "sns" | "rds" | "elasticache" | "autoscaling" | "elbv2"
        ) {
            return Ok(Self {
                service: service.into(),
                action,
                input: serde_json::to_value(form)?,
                query: true,
                #[cfg(feature = "cloudwatch")]
                cbor: false,
            });
        }
        #[cfg(feature = "ec2")]
        if service == "ec2" {
            return Ok(Self {
                service: service.into(),
                action,
                input: serde_json::to_value(form)?,
                query: true,
                #[cfg(feature = "cloudwatch")]
                cbor: false,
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
            #[cfg(feature = "cloudwatch")]
            cbor: false,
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
                    | "MaxNumberOfMessagesPerSecond"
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
    for (prefix, target) in [
        ("MessageAttribute", "MessageAttributes"),
        ("MessageSystemAttribute", "MessageSystemAttributes"),
    ] {
        let mut attributes = serde_json::Map::new();
        for (key, name) in form {
            if let Some(index) = key
                .strip_prefix(&format!("{prefix}."))
                .and_then(|k| k.strip_suffix(".Name"))
            {
                let mut value = serde_json::Map::new();
                for field in ["DataType", "StringValue", "BinaryValue"] {
                    if let Some(content) = form.get(&format!("{prefix}.{index}.Value.{field}"))
                    {
                        value.insert(field.into(), json!(content));
                    }
                }
                attributes.insert(name.clone(), Value::Object(value));
            }
        }
        if !attributes.is_empty() {
            input.insert(target.into(), Value::Object(attributes));
        }
    }
    for (field, target) in [
        ("AttributeName", "AttributeNames"),
        ("MessageAttributeName", "MessageAttributeNames"),
        ("MessageSystemAttributeName", "MessageSystemAttributeNames"),
        ("TagKey", "TagKeys"),
        ("AWSAccountId", "AWSAccountIds"),
        ("ActionName", "Actions"),
    ] {
        let values: Vec<_> = form
            .iter()
            .filter(|(k, _)| k.starts_with(&format!("{field}.")))
            .map(|(_, v)| json!(v))
            .collect();
        if !values.is_empty() {
            input.insert(target.into(), Value::Array(values));
        }
    }
    Ok(input)
}

pub fn respond(service: &str, action: &str, query: bool, result: Result<Value, Error>) -> Response {
    #[cfg(feature = "cloudwatch")]
    let result = if service == "cloudwatch" && query {
        result.map(crate::cloudwatch::query_timestamps)
    } else {
        result
    };
    #[cfg(feature = "dynamodb")]
    if matches!(service, "dynamodb" | "dynamodbstreams") {
        return crate::dynamodb::respond(result);
    }
    #[cfg(feature = "elasticache")]
    if service == "elasticache" {
        return crate::elasticache::respond(action, result);
    }
    #[cfg(feature = "rds")]
    if service == "rds" {
        return crate::rds::respond(action, result);
    }
    let request_id = crate::request_metadata::id();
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
        let namespace = match service {
            "cloudwatch" => "http://monitoring.amazonaws.com/doc/2010-08-01/",
            "sts" => "https://sts.amazonaws.com/doc/2011-06-15/",
            "sns" => "http://sns.amazonaws.com/doc/2010-03-31/",
            "ses" => "http://ses.amazonaws.com/doc/2010-12-01/",
            "autoscaling" => "http://autoscaling.amazonaws.com/doc/2011-01-01/",
            "elbv2" => "http://elasticloadbalancing.amazonaws.com/doc/2015-12-01/",
            "iam" => "https://iam.amazonaws.com/doc/2010-05-08/",
            _ => "http://queue.amazonaws.com/doc/2012-11-05/",
        };
        match result {
            Ok(body) => {
                let mut xml = format!("<{action}Response xmlns=\"{namespace}\"><{action}Result>");
                if let Some(map) = body.as_object() {
                    for (key, value) in map {
                        write_xml(&mut xml, key, value, action, service != "sqs");
                    }
                }
                xml.push_str(&format!("</{action}Result><ResponseMetadata><RequestId>{request_id}</RequestId></ResponseMetadata></{action}Response>"));
                ([("content-type", "text/xml")], xml).into_response()
            }
            Err(error) => {
                if service == "cloudwatch" && error.code == "UnknownOperationException" {
                    return (
                        error.status,
                        [("content-type", "text/xml")],
                        "<UnknownOperationException/>",
                    )
                        .into_response();
                }
                let code = if service == "sqs" {
                    query_error_code(&error.code)
                } else {
                    &error.code
                };
                let mut details = String::new();
                if service == "cloudwatch" {
                    for (key, value) in &error.details {
                        write_xml(&mut details, key, value, action, true);
                    }
                }
                let xml = format!(
                    "<ErrorResponse xmlns=\"{namespace}\"><Error><Type>Sender</Type><Code>{}</Code><Message>{}</Message>{details}</Error><RequestId>{request_id}</RequestId></ErrorResponse>",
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
    if matches!(
        service,
        "kms"
            | "secretsmanager"
            | "ssm"
            | "logs"
            | "ecs"
            | "ecr"
            | "application-autoscaling"
            | "cognito-idp"
    ) {
        response.headers_mut().insert(
            "content-type",
            "application/x-amz-json-1.1".parse().expect("content type"),
        );
    }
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

fn write_xml(out: &mut String, key: &str, value: &Value, action: &str, wrapped_lists: bool) {
    if let Some(array) = value.as_array() {
        if wrapped_lists {
            out.push_str(&format!("<{key}>"));
        }
        let item = match key {
            "Messages" => "Message",
            "QueueUrls" | "queueUrls" => "QueueUrl",
            "Successful" => match action {
                "SendMessageBatch" => "SendMessageBatchResultEntry",
                "DeleteMessageBatch" => "DeleteMessageBatchResultEntry",
                "ChangeMessageVisibilityBatch" => "ChangeMessageVisibilityBatchResultEntry",
                _ => "member",
            },
            "Failed" if !wrapped_lists => "BatchResultErrorEntry",
            _ => "member",
        };
        for value in array {
            write_xml(out, item, value, action, wrapped_lists);
        }
        if wrapped_lists {
            out.push_str(&format!("</{key}>"));
        }
    } else if let Some(map) = value.as_object() {
        if matches!(key, "Attributes" | "attributes") && wrapped_lists {
            out.push_str(&format!("<{key}>"));
            for (name, value) in map {
                out.push_str(&format!(
                    "<entry><key>{}</key><value>{}</value></entry>",
                    escape(name),
                    escape(value.as_str().unwrap_or_default())
                ));
            }
            out.push_str(&format!("</{key}>"));
        } else if key == "Attributes" || key == "Tags" {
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
                            write_xml(out, field, value, action, wrapped_lists);
                        }
                    }
                }
                out.push_str("</Value></MessageAttribute>");
            }
        } else {
            out.push_str(&format!("<{key}>"));
            for (key, value) in map {
                write_xml(out, key, value, action, wrapped_lists);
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
        "BatchRequestTooLong" => "AWS.SimpleQueueService.BatchRequestTooLong",
        "KmsDisabled" => "KMS.DisabledException",
        "KmsNotFound" => "KMS.NotFoundException",
        "KmsInvalidState" => "KMS.InvalidStateException",
        "KmsInvalidKeyUsage" => "KMS.InvalidKeyUsageException",
        "KmsAccessDenied" => "KMS.AccessDeniedException",
        _ => code,
    }
}
