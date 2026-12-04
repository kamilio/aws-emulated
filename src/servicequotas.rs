//! Service Quotas catalogs and persistent pending increase requests.
use crate::{Context, Error, Store};
use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

const SERVICES: &[(&str, &str)] = &[
    ("cloudformation", "AWS CloudFormation"),
    ("codebuild", "AWS CodeBuild"),
    ("codepipeline", "AWS CodePipeline"),
    ("dynamodb", "Amazon DynamoDB"),
    ("ec2", "Amazon Elastic Compute Cloud (Amazon EC2)"),
    ("events", "Amazon EventBridge (CloudWatch Events)"),
    ("iam", "AWS Identity and Access Management (IAM)"),
    ("kms", "AWS Key Management Service (AWS KMS)"),
    ("lambda", "AWS Lambda"),
    ("logs", "Amazon CloudWatch Logs"),
    ("organizations", "AWS Organizations"),
    ("s3", "Amazon Simple Storage Service (Amazon S3)"),
    ("sns", "Amazon Simple Notification Service (Amazon SNS)"),
    ("sqs", "Amazon Simple Queue Service (Amazon SQS)"),
    ("vpc", "Amazon Virtual Private Cloud (Amazon VPC)"),
];

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS servicequotas_requests(
        account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,
        service TEXT NOT NULL,quota TEXT NOT NULL,document TEXT NOT NULL,
        PRIMARY KEY(account,region,id),UNIQUE(account,region,service,quota));",
    )?;
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("IllegalArgumentException", message)
}
fn serialization() -> Error {
    Error::new(
        "SerializationException",
        "The request could not be parsed as valid JSON.",
    )
}
pub(crate) fn parse_input(body: &[u8]) -> Result<Value, Error> {
    let input = if body.iter().all(u8::is_ascii_whitespace) {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| serialization())?
    };
    if !input.is_object() {
        return Err(serialization());
    }
    Ok(input)
}
fn missing_quota() -> Error {
    Error::new(
        "NoSuchResourceException",
        "The request failed because the specified service quota does not exist.",
    )
}
// Floci's JSON handler uses JsonNode.asText() for string-shaped fields.
fn text(input: &Value, field: &str) -> Option<String> {
    match &input[field] {
        Value::Null => None,
        Value::String(value) => Some(value.clone()),
        Value::Number(_) | Value::Bool(_) => Some(input[field].to_string()),
        _ => Some(String::new()),
    }
}
fn required(input: &Value, field: &str) -> Result<String, Error> {
    text(input, field)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("Invalid input: {field} must not be empty.")))
}
fn service(input: &Value) -> Result<String, Error> {
    let service = required(input, "ServiceCode")?;
    if !(2..=63).contains(&service.len())
        || !service.as_bytes()[0].is_ascii_alphabetic()
        || !service
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(invalid(
            "Invalid input: ServiceCode must match [a-zA-Z][a-zA-Z0-9-]{1,63} and be at most 63 characters.",
        ));
    }
    Ok(service)
}
fn name(service: &str) -> &str {
    SERVICES
        .iter()
        .find(|(code, _)| *code == service)
        .map(|(_, name)| *name)
        .unwrap_or(service)
}
fn quota(ctx: &Context, service: &str, code: &str, title: &str, value: f64, global: bool) -> Value {
    json!({"ServiceCode":service,"ServiceName":name(service),
        "QuotaArn":format!("arn:{}:servicequotas:{}:{}:{service}/{code}", ctx.partition(),ctx.region,ctx.account),
        "QuotaCode":code,"QuotaName":title,"Value":value,"Unit":"None","Adjustable":true,
        "GlobalQuota":global,"QuotaAppliedAtLevel":"ACCOUNT"})
}
fn catalog(ctx: &Context, service: &str, applied: bool, standard_vcpus: u32) -> Vec<Value> {
    let definitions: &[(&str, &str, f64, bool)] = match service {
        "codebuild" => &[("L-2DC20C30", "Concurrently running builds", 5000.0, false)],
        "lambda" => &[("L-B99A9384", "Concurrent executions", 5000.0, false)],
        "organizations" => &[("L-E619E033", "Maximum number of accounts", 50.0, true)],
        "ec2" => &[(
            "L-1216C47A",
            "Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances",
            5.0,
            false,
        )],
        "vpc" => &[
            (
                "L-FE5A380F",
                "NAT gateways per Availability Zone",
                5.0,
                false,
            ),
            ("L-2AEEBF1A", "Rules per network ACL", 20.0, false),
        ],
        _ => &[],
    };
    let mut quotas: Vec<_> = definitions
        .iter()
        .map(|(code, title, value, global)| {
            let value = if applied && service == "ec2" && *code == "L-1216C47A" {
                f64::from(standard_vcpus)
            } else {
                *value
            };
            quota(ctx, service, code, title, value, *global)
        })
        .collect();
    for title in [
        "Resources per Region",
        "Rate of requests per second",
        "Concurrent operations",
    ] {
        let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC)
            .checksum(format!("{service}/{title}").as_bytes());
        quotas.push(quota(
            ctx,
            service,
            &format!("L-{crc:08X}"),
            title,
            5000.0,
            service == "organizations",
        ));
    }
    quotas
}
fn max_results(input: &Value) -> Result<Option<i32>, Error> {
    let Some(value) = input.get("MaxResults").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let number = value.as_i64().and_then(|v|i32::try_from(v).ok()).ok_or_else(|| {
        Error::new("ValidationException", format!("1 validation error detected: Value '{}' at 'maxResults' failed to satisfy constraint: Member must be an integer.", text(input,"MaxResults").unwrap_or_default()))
    })?;
    Ok(Some(number))
}
fn page(input: &Value, values: Vec<Value>, field: &str, max: Option<i32>) -> Result<Value, Error> {
    if max.is_some_and(|value| !(1..=100).contains(&value)) {
        return Err(invalid(
            "Invalid input: MaxResults must be between 1 and 100.",
        ));
    }
    let invalid_token = || Error::new("InvalidPaginationTokenException", "Invalid NextToken.");
    let start = match text(input, "NextToken") {
        None => 0,
        Some(token) => {
            let bytes = URL_SAFE_NO_PAD
                .decode(&token)
                .or_else(|_| URL_SAFE.decode(&token))
                .map_err(|_| invalid_token())?;
            let number = std::str::from_utf8(&bytes)
                .ok()
                .and_then(|v| v.parse::<i32>().ok())
                .filter(|v| *v >= 0 && *v as usize <= values.len())
                .ok_or_else(invalid_token)?;
            number as usize
        }
    };
    let end = start
        .saturating_add(max.map(|value| value as usize).unwrap_or(values.len()))
        .min(values.len());
    let next = (end < values.len()).then(|| URL_SAFE_NO_PAD.encode(end.to_string()));
    let mut result =
        json!({field:values.into_iter().skip(start).take(end-start).collect::<Vec<_>>()});
    if let Some(next) = next {
        result["NextToken"] = json!(next);
    }
    Ok(result)
}

/// Execute a quota request. The configurable EC2 value is reported, not enforced.
pub fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    standard_vcpus: u32,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(serialization());
    }
    // The upstream JSON handler validates the integer shape before service fields.
    let max = if matches!(
        action,
        "ListServices"
            | "ListServiceQuotas"
            | "ListAWSDefaultServiceQuotas"
            | "ListRequestedServiceQuotaChangeHistoryByQuota"
    ) {
        max_results(input)?
    } else {
        None
    };
    if action == "ListServices" {
        return page(
            input,
            SERVICES
                .iter()
                .map(|(code, name)| json!({"ServiceCode":code,"ServiceName":name}))
                .collect(),
            "Services",
            max,
        );
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = match action {
        "GetRequestedServiceQuotaChange" => {
            let id = required(input, "RequestId")?;
            let raw:Option<String>=tx.query_row("SELECT document FROM servicequotas_requests WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
            let raw = raw.ok_or_else(|| {
                Error::new(
                    "NoSuchResourceException",
                    "The request failed because the specified request ID does not exist.",
                )
            })?;
            json!({"RequestedQuota":serde_json::from_str::<Value>(&raw)?})
        }
        "ListServiceQuotas"
        | "ListAWSDefaultServiceQuotas"
        | "GetServiceQuota"
        | "GetAWSDefaultServiceQuota"
        | "RequestServiceQuotaIncrease"
        | "ListRequestedServiceQuotaChangeHistoryByQuota" => {
            let service = service(input)?;
            let applied = matches!(action, "ListServiceQuotas" | "GetServiceQuota");
            let mut quotas = catalog(ctx, &service, applied, standard_vcpus);
            if matches!(action, "ListServiceQuotas" | "ListAWSDefaultServiceQuotas") {
                if let Some(code) = text(input, "QuotaCode").filter(|v| !v.is_empty()) {
                    quotas.retain(|q| q["QuotaCode"] == code);
                }
                if applied {
                    if let Some(level) =
                        text(input, "QuotaAppliedAtLevel").filter(|v| !v.trim().is_empty())
                    {
                        match level.as_str() {
                            "ALL" | "ACCOUNT" => {}
                            "RESOURCE" => quotas.clear(),
                            _ => {
                                return Err(invalid(format!(
                                    "Invalid value for QuotaAppliedAtLevel: {level}. Valid values: ACCOUNT, RESOURCE, ALL."
                                )));
                            }
                        }
                    }
                }
                page(input, quotas, "Quotas", max)?
            } else {
                let code = required(input, "QuotaCode")?;
                if action == "RequestServiceQuotaIncrease" {
                    let desired = input["DesiredValue"]
                        .as_f64()
                        .ok_or_else(|| invalid("Invalid input: DesiredValue must not be null."))?;
                    if !desired.is_finite() || !(0.0..=10000000000.0).contains(&desired) {
                        return Err(invalid(
                            "Invalid input: DesiredValue must be between 0 and 10000000000.",
                        ));
                    }
                    let quota = quotas
                        .into_iter()
                        .find(|q| q["QuotaCode"] == code)
                        .ok_or_else(missing_quota)?;
                    let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM servicequotas_requests WHERE account=?1 AND region=?2 AND service=?3 AND quota=?4)",params![ctx.account,ctx.region,service,code],|r|r.get(0))?;
                    if exists {
                        return Err(Error::new(
                            "ResourceAlreadyExistsException",
                            "Only one open service quota increase request is allowed per quota.",
                        ));
                    }
                    let id = uuid::Uuid::new_v4().to_string();
                    let now = chrono::Utc::now().timestamp();
                    let mut requested = json!({"Id":id,"ServiceCode":service,"ServiceName":quota["ServiceName"],"QuotaCode":code,"QuotaName":quota["QuotaName"],"QuotaArn":quota["QuotaArn"],"DesiredValue":desired,"Status":"PENDING","Requester":"aws-emulated","Unit":"None","GlobalQuota":quota["GlobalQuota"],"QuotaRequestedAtLevel":"ACCOUNT","Created":now,"LastUpdated":now});
                    if let Some(context) = text(input, "ContextId") {
                        requested["QuotaContext"] =
                            json!({"ContextId":context,"ContextScope":"RESOURCE"});
                    }
                    tx.execute("INSERT INTO servicequotas_requests(account,region,id,service,quota,document) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,id,service,code,requested.to_string()])?;
                    json!({"RequestedQuota":requested})
                } else {
                    if action == "ListRequestedServiceQuotaChangeHistoryByQuota"
                        && code.trim().is_empty()
                    {
                        return Err(invalid("Invalid input: QuotaCode must not be empty."));
                    }
                    let quota = quotas
                        .into_iter()
                        .find(|q| q["QuotaCode"] == code)
                        .ok_or_else(missing_quota)?;
                    if action == "ListRequestedServiceQuotaChangeHistoryByQuota" {
                        let mut statement=tx.prepare("SELECT document FROM servicequotas_requests WHERE account=?1 AND region=?2 AND service=?3 AND quota=?4 ORDER BY id")?;
                        let rows = statement
                            .query_map(params![ctx.account, ctx.region, service, code], |r| {
                                r.get::<_, String>(0)
                            })?
                            .collect::<Result<Vec<_>, _>>()?;
                        let rows = rows
                            .into_iter()
                            .map(|raw| serde_json::from_str(&raw))
                            .collect::<Result<Vec<Value>, _>>()?;
                        page(input, rows, "RequestedQuotas", max)?
                    } else {
                        json!({"Quota":quota})
                    }
                }
            }
        }
        _ => {
            return Err(Error::new(
                "UnknownOperationException",
                format!("Unknown operation: ServiceQuotasV20190624.{action}"),
            ));
        }
    };
    tx.commit()?;
    Ok(output)
}

/// Embed Service Quotas without the CLI or any other service modules.
pub fn router(
    data: impl AsRef<std::path::Path>,
    standard_vcpus: u32,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::{DefaultBodyLimit, State},
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            move |State(store): State<std::sync::Arc<Store>>,
                  method: Method,
                  uri: Uri,
                  headers: HeaderMap,
                  body: Bytes| async move {
                let result = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("Service Quotas HTTP method"));
                    }
                    let action = headers
                        .get("x-amz-target")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.strip_prefix("ServiceQuotasV20190624."))
                        .ok_or_else(|| invalid("Missing Service Quotas action"))?;
                    let mut ctx = Context::from_request(&headers, &uri, "");
                    ctx.resolve_credentials(&store, &headers, &uri)?;
                    handle(&store, &ctx, action, &parse_input(&body)?, standard_vcpus)
                })();
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().expect("content type"),
                );
                response.headers_mut().insert(
                    "x-amzn-requestid",
                    crate::request_metadata::id().parse().expect("request ID"),
                );
                response
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(store))
}
