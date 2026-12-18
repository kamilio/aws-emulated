#[cfg(feature = "discovery")]
mod discovered;
mod queue;
mod messages;
mod events;
mod streams;

use super::*;
use chrono::{DateTime, SecondsFormat, Utc};

fn dynamodb_action(arn: &str) -> Option<&'static str> {
    crate::service_role::dynamodb_action(arn.split_once(":::aws-sdk:")?.1)
}

// AWS documents the SDK identifier as sfn, rather than the API endpoint prefix.
fn universal(ctx: &Context, arn: &str) -> Option<&'static str> {
    match arn.strip_prefix(&format!("arn:{}:scheduler:::aws-sdk:", ctx.partition()))? {
        sdk if crate::service_role::dynamodb_action(sdk).is_some() => Some("dynamodb"),
        "eventbridge:putEvents" => Some("events"),
        "kinesis:putRecord" | "kinesis:putRecords" => Some("kinesis"),
        "lambda:putFunctionScalingConfig" => Some("lambda"),
        "ecs:runTask" => Some("ecs"),
        "sfn:startExecution" => Some("states"),
        "sqs:sendMessage" | "sqs:sendMessageBatch" => Some("sqs"),
        "sns:publish" | "sns:publishBatch" => Some("sns"),
        _ => None,
    }
}

fn service<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    if let Some(service) = universal(ctx, arn) { return Ok(service); }
    let parts: Vec<_> = arn.split(':').collect();
    if arn.len() > 1600
        || parts.len() < 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[3] != ctx.region
        || parts[4] != ctx.account
        || parts[5].is_empty()
    {
        return Err(invalid(
            "Target ARN must belong to this local account and region",
        ));
    }
    let valid = match parts[2] {
        "sqs" | "sns" => parts.len() == 6,
        "lambda" => {
            (parts.len() == 7 || parts.len() == 8) && parts[5] == "function" && !parts[6].is_empty()
        }
        "states" => {
            (parts.len() == 7 || parts.len() == 8)
                && parts[5] == "stateMachine"
                && !parts[6].is_empty()
        }
        "kinesis" => parts.len() == 6 && parts[5].starts_with("stream/") && parts[5].len() > 7,
        "events" => parts.len() == 6 && parts[5].starts_with("event-bus/") && parts[5].len() > 10,
        "ecs" => parts.len() == 6 && parts[5].starts_with("cluster/") && parts[5].len() > 8,
        _ => return Err(Error::unsupported("Scheduler target service")),
    };
    if !valid {
        return Err(invalid("Invalid target ARN"));
    }
    Ok(parts[2])
}
pub(super) fn validate_target(ctx: &Context, target: &Value) -> Result<(), Error> {
    for field in [
        "RetryPolicy",
        "DeadLetterConfig",
        "SqsParameters",
        "KinesisParameters",
        "EventBridgeParameters",
    ] {
        if target.get(field).is_some_and(|v| !v.is_object()) {
            return Err(invalid(format!("{field} must be an object")));
        }
    }
    let arn = required(target, "Arn")?;
    let service = service(ctx, arn)?;
    if matches!(universal(ctx, arn), Some("sqs" | "sns")) {
        messages::validate(ctx, service, target)?;
    } else if service == "dynamodb" {
        let input: Value = serde_json::from_str(required(target, "Input")?)
            .map_err(|_| invalid("Expected a DynamoDB request object"))?;
        match dynamodb_action(arn) {
            Some("BatchWriteItem") => {
                if !input["RequestItems"].as_object().is_some_and(|items| !items.is_empty()) {
                    return Err(invalid("Expected a nonempty RequestItems map"));
                }
            }
            Some("TransactWriteItems") => {
                if !input["TransactItems"].as_array().is_some_and(|items| !items.is_empty()) {
                    return Err(invalid("Expected a nonempty TransactItems array"));
                }
            }
            action => {
                required(&input, "TableName")?;
                let field = if action == Some("PutItem") { "Item" } else { "Key" };
                if !input[field].is_object() {
                    return Err(invalid(format!("Expected a DynamoDB {field} map")));
                }
            }
        }
    } else if universal(ctx, arn) == Some("lambda") {
        let input: Value = serde_json::from_str(required(target, "Input")?)
            .map_err(|_| invalid("Expected a PutFunctionScalingConfig request"))?;
        let fields = input.as_object().ok_or_else(|| invalid("Expected a scaling request object"))?;
        if fields.keys().any(|k| !matches!(k.as_str(), "FunctionName" | "Qualifier" | "FunctionScalingConfig")) {
            return Err(invalid("Unsupported PutFunctionScalingConfig field"));
        }
        let function = required(&input, "FunctionName")?;
        let prefix = format!("arn:{}:lambda:{}:{}:function:",ctx.partition(),ctx.region,ctx.account);
        let name = function.strip_prefix(&prefix)
            .or_else(||function.strip_prefix(&format!("{}:function:",ctx.account))).unwrap_or(function);
        if name.is_empty() || name.len() > 64 || !name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')) {
            return Err(invalid("Expected a local unqualified Lambda function name or ARN"));
        }
        if !crate::lambda_scaling::qualifier(required(&input, "Qualifier")?) {
            return Err(invalid("Scaling requires a published version"));
        }
        crate::lambda_scaling::settings(&input).map_err(invalid)?;
    } else if universal(ctx, arn) == Some("states") {
        let input: Value=serde_json::from_str(required(target,"Input")?).map_err(|_|invalid("Universal target Input must be a JSON request object"))?;
        let fields=input.as_object().ok_or_else(||invalid("Universal target Input must be a JSON request object"))?;
        if fields.keys().any(|key|!matches!(key.as_str(),"StateMachineArn"|"Name"|"Input"|"TraceHeader")) {
            return Err(invalid("Unsupported StartExecution request field"));
        }
        let machine=required(&input,"StateMachineArn")?;
        if universal(ctx,machine).is_some() || self::service(ctx,machine)? != "states" {
            return Err(invalid("StateMachineArn must identify a local state machine"));
        }
        for (field,limit) in [("Name",80),("TraceHeader",256)] {
            if input.get(field).is_some_and(|value|value.as_str().is_none_or(|value|field=="Name" && value.is_empty() || field=="TraceHeader" && !value.is_ascii() || value.chars().count()>limit)) {
                return Err(invalid(format!("Invalid StartExecution {field}")));
            }
        }
        if let Some(payload)=input.get("Input") {
            let payload=payload.as_str().ok_or_else(||invalid("StartExecution Input must be a JSON string"))?;
            if payload.len()>262144 || serde_json::from_str::<Value>(payload).is_err() {
                return Err(invalid("StartExecution Input must be a valid JSON string of at most 262144 bytes"));
            }
        }
    }
    let role = required(target, "RoleArn")?;
    let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if !role.starts_with(&prefix) || role.len() <= prefix.len() || role.len() > 1600 {
        return Err(invalid("Target RoleArn must identify a local account role"));
    }
    for field in [
        "SageMakerPipelineParameters",
        "EventBridgePutEventsV2Parameters",
        "EventBridgePutRawEventsParameters",
    ] {
        if target.get(field).is_some() {
            return Err(Error::unsupported(&format!("Scheduler {field}")));
        }
    }
    if universal(ctx, arn) == Some("ecs") {
        super::ecs::validate_universal(ctx, target)?;
    } else if service == "ecs" {
        super::ecs::validate(ctx, &target["EcsParameters"])?;
    } else if target.get("EcsParameters").is_some() {
        return Err(invalid("EcsParameters requires an ECS cluster target"));
    }
    if let Some(input) = target.get("Input") {
        let input = input
            .as_str()
            .filter(|v| !v.is_empty() && v.len() <= 262144)
            .ok_or_else(|| invalid("Target Input must contain 1–262144 bytes"))?;
        if !matches!(service, "sqs" | "sns") && serde_json::from_str::<Value>(input).is_err() {
            return Err(invalid("Target Input must be valid JSON"));
        }
        if service == "ecs" && !serde_json::from_str::<Value>(input)?.is_object() {
            return Err(invalid("ECS target input must be an overrides object"));
        }
    }
    for (field, minimum, maximum) in [
        ("MaximumRetryAttempts", 0, 185),
        ("MaximumEventAgeInSeconds", 60, 86400),
    ] {
        if let Some(value) = target["RetryPolicy"].get(field)
            && !value
                .as_u64()
                .is_some_and(|v| (minimum..=maximum).contains(&v))
        {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    if let Some(value) = target["DeadLetterConfig"].get("Arn") {
        let arn = value
            .as_str()
            .ok_or_else(|| invalid("Invalid dead-letter ARN"))?;
        if service_for_queue(ctx, arn).is_err() || arn.ends_with(".fifo") {
            return Err(invalid(
                "DeadLetterConfig requires a local standard SQS queue",
            ));
        }
    }
    if let Some(parameters) = target.get("SqsParameters")
        && (service != "sqs" || required(parameters, "MessageGroupId")?.len() > 128)
    {
        return Err(invalid(
            "SqsParameters requires SQS and a valid MessageGroupId",
        ));
    }
    if service == "sqs"
        && arn.ends_with(".fifo")
        && target["SqsParameters"]["MessageGroupId"].as_str().is_none()
    {
        return Err(invalid("FIFO targets require SqsParameters.MessageGroupId"));
    }
    if service == "sns" && arn.ends_with(".fifo") {
        return Err(Error::unsupported("Scheduler SNS FIFO targets"));
    }
    if universal(ctx, arn) == Some("kinesis") {
        streams::validate(ctx, target, arn.ends_with(":putRecords"))?;
    } else if service == "kinesis" {
        if required(&target["KinesisParameters"], "PartitionKey")?
            .chars()
            .count()
            > 256
        {
            return Err(invalid("Kinesis PartitionKey exceeds 256 characters"));
        }
    } else if target.get("KinesisParameters").is_some() {
        return Err(invalid("KinesisParameters requires a Kinesis target"));
    }
    if universal(ctx, arn) == Some("events") {
        events::validate(ctx, target)?;
    } else if service == "events" {
        for field in ["Source", "DetailType"] {
            if required(&target["EventBridgeParameters"], field)?.len() > 256 {
                return Err(invalid(format!("Invalid EventBridge {field}")));
            }
        }
        if target["EventBridgeParameters"]["Source"]
            .as_str()
            .is_some_and(|v| v.starts_with("aws."))
        {
            return Err(invalid("Custom events cannot use AWS service sources"));
        }
    } else if target.get("EventBridgeParameters").is_some() {
        return Err(invalid(
            "EventBridgeParameters requires an EventBridge target",
        ));
    }
    Ok(())
}
// Bind at configuration time. Catalogs retained after a module is removed still
// own their resources; adding a module must not redirect saved remote schedules.
pub(super) fn sources(
    db: &Connection,
    ctx: &Context,
    document: &Value,
    previous: Option<&Value>,
) -> Result<(String, String), Error> {
    let saved: Option<(String, String)> = db
        .query_row(
            "SELECT target_source,dead_letter_source FROM scheduler_schedules WHERE arn=?1",
            [required(document, "Arn")?],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let owns = |table: &str| {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |r| r.get::<_, bool>(0),
        )
        .map_err(Error::from)
    };
    let target = service(ctx, required(&document["Target"], "Arn")?)?;
    let same_service = previous
        .and_then(|p| p["Target"]["Arn"].as_str())
        .is_some_and(|arn| service(ctx, arn).ok() == Some(target));
    let target_source = if same_service {
        saved.as_ref().expect("existing schedule").0.clone()
    } else {
        let table = match target {
            "dynamodb" => "dynamodb_tables",
            "ecs" => "ecs_clusters",
            "sqs" => "queues",
            "sns" => "sns_topics",
            "lambda" => "lambda_functions",
            "kinesis" => "kinesis_streams",
            "events" => "eventbridge_buses",
            "states" => "stepfunctions_machines",
            _ => unreachable!("validated target"),
        };
        if owns(table)? { "local".into() } else { target.into() }
    };
    let dead_letter_source = if document["Target"]["DeadLetterConfig"]["Arn"]
        .as_str()
        .is_none()
    {
        "local".into()
    } else if previous.is_some_and(|p| p["Target"]["DeadLetterConfig"]["Arn"].as_str().is_some()) {
        saved.as_ref().expect("existing schedule").1.clone()
    } else if !owns("queues")? {
        "sqs".into()
    } else {
        "local".into()
    };
    Ok((target_source, dead_letter_source))
}

fn service_for_queue(ctx: &Context, arn: &str) -> Result<(), Error> {
    if universal(ctx, arn).is_some() || service(ctx, arn)? != "sqs" {
        return Err(invalid("Expected SQS queue ARN"));
    }
    Ok(())
}
fn stamp(clock: f64) -> Result<String, Error> {
    Ok(
        DateTime::<Utc>::from_timestamp_millis((clock * 1000.0) as i64)
            .ok_or_else(|| invalid("Invalid occurrence time"))?
            .to_rfc3339_opts(SecondsFormat::Secs, true),
    )
}
fn payload(
    ctx: &Context,
    schedule: &Value,
    id: &str,
    due: f64,
    attempt: i64,
    execution: &str,
) -> Result<String, Error> {
    let time = stamp(due)?;
    if let Some(input) = schedule["Target"]["Input"].as_str() {
        let attempt=attempt.to_string();
        let context=[
            ("<aws.scheduler.schedule-arn>", required(schedule, "Arn")?),
            ("<aws.scheduler.scheduled-time>", &time),
            ("<aws.scheduler.execution-id>", execution),
            ("<aws.scheduler.attempt-number>", &attempt),
        ];
        let mut expanded=substitute(input,&context);
        if let Some(kind @ ("sqs" | "sns" | "states" | "events")) = universal(ctx, required(&schedule["Target"], "Arn")?) {
            let mut request: Value=serde_json::from_str(&expanded)?;
            if kind == "events" {
                events::expand(&mut request, &context)?;
            }
            let (batch, field) = match kind {
                "sqs" => (Some("Entries"), "MessageBody"),
                "sns" => (Some("PublishBatchRequestEntries"), "Message"),
                _ => (None, "Input"),
            };
            if let Some(entries) = batch.and_then(|key| request.get_mut(key)).and_then(Value::as_array_mut) {
                for entry in entries {
                    entry[field] = json!(substitute(required(entry, field)?, &context));
                }
            } else if let Some(nested) = request[field].as_str() {
                request[field] = json!(substitute(nested, &context));
            }
            expanded=request.to_string();
        }
        Ok(expanded)
    } else {
        Ok(json!({"version":"0","id":id,"detail-type":"Scheduled Event","source":"aws.scheduler","account":ctx.account,"region":ctx.region,"time":time,"resources":[schedule["Arn"]],"detail":"{}"}).to_string())
    }
}
// Terraform JSON escapes the angle brackets. Decode individual JSON strings so
// substitution also works there, while preserving whitespace and numeric literals.
fn substitute(input: &str, context: &[(&str, &str)]) -> String {
    let replace = |text: &str| {
        context.iter().fold(text.to_owned(), |text, (key, value)| {
            text.replace(key, value)
        })
    };
    if serde_json::from_str::<Value>(input).is_err() {
        return replace(input);
    }
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let (mut index, mut copied) = (0, 0);
    while index < bytes.len() {
        if bytes[index] != b'"' {
            index += 1;
            continue;
        }
        let start = index;
        index += 1;
        while index < bytes.len() {
            if bytes[index] == b'\\' {
                index += 2;
                continue;
            }
            if bytes[index] == b'"' {
                index += 1;
                break;
            }
            index += 1;
        }
        let decoded: String =
            serde_json::from_str(&input[start..index]).expect("validated JSON string");
        let replaced = replace(&decoded);
        if replaced != decoded {
            output.push_str(&input[copied..start]);
            output.push_str(&serde_json::to_string(&replaced).expect("string"));
            copied = index;
        }
    }
    output.push_str(&input[copied..]);
    output
}

fn request(ctx: &Context, target: &Value, payload: &str) -> Result<Value, Error> {
    let arn = required(target, "Arn")?;
    Ok(match service(ctx, arn)? {
        "ecs" if universal(ctx, arn).is_some() => super::ecs::universal_request(payload)?,
        "sqs" | "sns" | "events" | "kinesis" | "lambda" | "dynamodb" if universal(ctx, arn).is_some() => serde_json::from_str(payload)?,
        "ecs" => super::ecs::request(target, payload)?,
        "sqs" => {
            let name = arn.rsplit(':').next().expect("ARN");
            let suffix = if ctx.partition() == "aws-cn" {
                "amazonaws.com.cn"
            } else {
                "amazonaws.com"
            };
            let mut request = json!({"QueueUrl":format!("https://sqs.{}.{suffix}/{}/{name}",ctx.region,ctx.account),"MessageBody":payload});
            if let Some(group) = target["SqsParameters"].get("MessageGroupId") {
                request["MessageGroupId"] = group.clone();
            }
            request
        }
        "sns" => json!({"TopicArn":arn,"Message":payload}),
        "states" if universal(ctx, arn).is_some() => {
            let input: Value=serde_json::from_str(payload)?;
            let mut request=json!({"stateMachineArn":input["StateMachineArn"]});
            for (source,target) in [("Input","input"),("Name","name"),("TraceHeader","traceHeader")] {
                if let Some(value)=input.get(source) {request[target]=value.clone();}
            }
            request
        }
        "states" => json!({"stateMachineArn":arn,"input":payload}),
        "lambda" => json!({"FunctionName":arn,"InvocationType":"Event","Payload":payload}),
        "kinesis" => {
            json!({"StreamARN":arn,"PartitionKey":target["KinesisParameters"]["PartitionKey"],"Data":base64::engine::general_purpose::STANDARD.encode(payload)})
        }
        "events" => {
            json!({"Entries":[{"EventBusName":arn,"Source":target["EventBridgeParameters"]["Source"],"DetailType":target["EventBridgeParameters"]["DetailType"],"Detail":payload}]})
        }
        _ => unreachable!("validated service"),
    })
}
fn service_input(ctx: &Context, document: &Value, request: &Value) -> Result<Value, Error> {
    let mut input = request.clone();
    input.as_object_mut().expect("delivery request").extend(authorization::request(ctx, document)?.as_object().expect("role request").clone());
    input["ChainDepth"] = json!(0);
    Ok(input)
}

fn send(
    _db: &Connection,
    ctx: &Context,
    document: &Value,
    _request: &Value,
    #[cfg(feature = "ecs")] tasks: &crate::ecs::Tasks,
) -> Result<(), Error> {
    let target = &document["Target"];
    match service(ctx, required(target, "Arn")?)? {
        #[cfg(feature = "dynamodb")]
        "dynamodb" => {
            let action = dynamodb_action(required(target, "Arn")?).expect("validated action");
            let identity = crate::service_role::identity(_db, ctx, &authorization::request(ctx, document)?)?;
            let caller = Context { identity: Some(identity), ..ctx.clone() };
            crate::dynamodb::dispatch(_db, &caller, action, _request)?;
            Ok(())
        }
        #[cfg(feature = "ecs")]
        "ecs" => {
            let result = tasks.request(_db, ctx, "RunTask", _request, false)?;
            if result["failures"].as_array().is_some_and(|v| !v.is_empty()) {
                return Err(Error::new(
                    "TaskAdmissionFailed",
                    result["failures"].to_string(),
                ));
            }
            Ok(())
        }
        #[cfg(feature = "sqs")]
        "sqs" => {
            let mut input = service_input(ctx, document, _request)?;
            input["QueueArn"] = json!(queue::arn(ctx, required(_request, "QueueUrl")?)?);
            crate::sqs::service::send(_db, ctx, &input)?;
            Ok(())
        }
        #[cfg(feature = "sns")]
        "sns" => {
            crate::sns::publish_service(_db, ctx, &service_input(ctx, document, _request)?, 0)?;
            Ok(())
        }
        #[cfg(feature = "stepfunctions")]
        "states" => {
            crate::stepfunctions::service::start(_db, ctx, &service_input(ctx, document, _request)?)?;
            Ok(())
        }
        #[cfg(feature = "lambda")]
        "lambda" if universal(ctx, required(target, "Arn")?).is_some() => {
            crate::lambda::scaling::put(_db, ctx, required(_request, "FunctionName")?,
                required(_request, "Qualifier")?, _request)?;
            Ok(())
        }
        #[cfg(feature = "lambda")]
        "lambda" => crate::lambda::enqueue_event(
            _db,
            ctx,
            required(target, "Arn")?,
            required(_request, "Payload")?.as_bytes(),
            0,
        ),
        #[cfg(feature = "kinesis")]
        "kinesis" => {
            crate::kinesis::put_records(_db, ctx, streams::action(_request), _request)?;
            Ok(())
        }
        #[cfg(feature = "eventbridge")]
        "events" => {
            let response = crate::eventbridge::put_events(_db, ctx, _request, 0, false)?;
            events::check(&response)
        }
        _ => Err(Error::new(
            "ServiceDisabled",
            "The Scheduler target service is not enabled in this build",
        )),
    }
}
#[cfg(any(feature = "sqs", feature = "discovery"))]
fn dead_letter_input(terminal: &Value) -> Value {
    let mut attributes = json!({});
    for (key, value) in terminal["Attributes"].as_object().expect("attributes") {
        attributes[key] = json!({"DataType":"String","StringValue":value});
    }
    json!({"MessageBody":terminal["Request"].to_string(),"MessageAttributes":attributes,"DeadLetter":true})
}

fn metric(db: &Connection, ctx: &Context, document: &Value, name: &str) -> Result<(), Error> {
    let group = document["GroupName"].as_str().unwrap_or("default");
    let sample = |dimensions: Value| json!({"MetricName":name,"Value":1,"Unit":"Count","Timestamp":now(),"Dimensions":dimensions});
    crate::service_metrics::enqueue(db, ctx, &json!({"Namespace":"AWS/Scheduler","MetricData":[
        sample(json!([])),sample(json!([{"Name":"ScheduleGroup","Value":group}]))
    ]}))
}

fn dead_letter_sent(db: &Connection, ctx: &Context, document: &Value, terminal: &Value) -> Result<(), Error> {
    metric(db, ctx, document, "InvocationsSentToDeadLetterCount")?;
    if terminal["Attributes"]["IS_PAYLOAD_TRUNCATED"] == "true" {
        metric(db, ctx, document, "InvocationsSentToDeadLetterCount_Truncated_MessageSizeExceeded")?;
    }
    Ok(())
}

fn dead_letter_failed(db: &Connection, ctx: &Context, document: &Value, error: &Error) -> Result<(), Error> {
    if error.code == "ServiceDisabled" { return Ok(()); }
    let code = match error.code.as_str() {
        "QueueDoesNotExist" => "AWS.SimpleQueueService.NonExistentQueue",
        code => code,
    };
    metric(db, ctx, document, "InvocationsFailedToBeSentToDeadLetterCount")?;
    metric(db, ctx, document, &format!("InvocationsFailedToBeSentToDeadLetterCount_{code}"))
}

// Only a definitive size rejection permits changing a saved dead letter.
// Keep the original target and execution metadata across the retry.
fn truncate_dead_letter(terminal: &mut Value, error: &Error) -> bool {
    let Some(limit) = error.details.get("maxBodyBytes").and_then(Value::as_u64) else {
        return false;
    };
    // "true" takes one byte less than "false" in the message attributes.
    let limit = limit as usize + usize::from(terminal["Attributes"]["IS_PAYLOAD_TRUNCATED"] == "false");
    let request = &mut terminal["Request"];
    if request.as_object().is_some_and(|v| v.is_empty()) { return false; }
    let original = request.to_string().len();
    for field in ["MessageBody", "Message", "input", "Payload", "Data"] {
        if let Some(text) = request[field].as_str() {
            let overhead = original - (serde_json::to_string(text).unwrap().len() - 2);
            let mut room = limit.saturating_sub(overhead);
            let mut end = 0;
            for ch in text.chars() {
                let bytes = match ch {
                    '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
                    '\0'..='\u{1f}' => 6,
                    _ => ch.len_utf8(),
                };
                if bytes > room { break; }
                room -= bytes;
                end += ch.len_utf8();
            }
            request[field] = json!(&text[..end]);
            break;
        }
    }
    for (list, field) in [("Entries", "Detail"), ("Records", "Data")] {
        if let Some(entries) = request.get_mut(list).and_then(Value::as_array_mut) {
            for entry in entries {
                if let Some(value) = entry.get_mut(field) {
                    *value = json!("");
                }
            }
        }
    }
    if let Some(overrides) = request.get_mut("overrides") {
        *overrides = json!({});
    }
    if request.to_string().len() > limit {
        *request = json!({});
    }
    terminal["Attributes"]["IS_PAYLOAD_TRUNCATED"] = json!("true");
    true
}

fn attempt_metrics(db: &Connection, ctx: &Context, document: &Value, error: Option<&Error>) -> Result<(), Error> {
    metric(db, ctx, document, "InvocationAttemptCount")?;
    if let Some(error) = error {
        metric(db, ctx, document, "TargetErrorCount")?;
        if error.code.contains("Throttl") || error.code == "TooManyRequestsException" {
            metric(db, ctx, document, "TargetErrorThrottledCount")?;
        }
    }
    Ok(())
}

fn dead_letter(_db: &Connection, _ctx: &Context, document: &Value, terminal: &Value) -> Result<(), Error> {
    let target = &document["Target"];
    let Some(_arn) = target["DeadLetterConfig"]["Arn"].as_str() else {
        return Ok(());
    };
    #[cfg(feature = "sqs")]
    {
        let mut input = service_input(_ctx, document, &dead_letter_input(terminal))?;
        input["QueueArn"] = json!(_arn);
        crate::sqs::service::send(_db, _ctx, &input)?;
        Ok(())
    }
    #[cfg(not(feature = "sqs"))]
    {
        let _ = terminal;
        Err(Error::new(
            "ServiceDisabled",
            "Scheduler dead letters require SQS",
        ))
    }
}

/// Commit each occurrence and its next checkpoint together, then deliver accepted work.
type PendingDelivery = (
    String,
    String,
    String,
    String,
    f64,
    f64,
    i64,
    Option<String>,
);

// https://docs.aws.amazon.com/general/latest/gr/eventbridgescheduler.html
fn invocation_limit(region: &str) -> i64 {
    match region {
        "us-east-1" | "us-east-2" | "us-west-2" | "ap-northeast-1" | "ap-south-1"
        | "ap-southeast-1" | "ap-southeast-2" | "eu-central-1" | "eu-west-1" | "eu-west-2"
        | "sa-east-1" => 1000,
        _ => 500,
    }
}

fn accept_due(store: &Store) -> Result<Vec<PendingDelivery>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let clock = now();
    let due = {
        let mut stmt = tx.prepare(
            "SELECT document,due FROM scheduler_schedules WHERE due<=?1 ORDER BY due,arn LIMIT 100",
        )?;
        stmt.query_map([clock], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (raw, due) in due {
        let document: Value = serde_json::from_str(&raw)?;
        let id = uuid::Uuid::new_v4().to_string();
        let delay = if document["FlexibleTimeWindow"]["Mode"] == "FLEXIBLE" {
            let limit = document["FlexibleTimeWindow"]["MaximumWindowInMinutes"]
                .as_u64()
                .expect("window")
                * 60;
            u64::from_be_bytes(
                Sha256::digest(id.as_bytes())[..8]
                    .try_into()
                    .expect("digest"),
            ) % limit
        } else {
            0
        };
        // Flexible windows begin at the scheduled occurrence, including after a restart.
        let available = due + delay as f64;
        let next = timing::next(&document, due, clock)?;
        tx.execute("INSERT INTO scheduler_deliveries(id,schedule,document,scheduled,created,available,target_source,dead_letter_source) SELECT ?1,?2,?3,?4,?5,?6,target_source,dead_letter_source FROM scheduler_schedules WHERE arn=?2",params![id,required(&document,"Arn")?,raw,due,available,available])?;
        tx.execute(
            "UPDATE scheduler_schedules SET due=?2,completed=?3 WHERE arn=?1",
            params![required(&document, "Arn")?, next, next.is_none()],
        )?;
    }
    let rows = {
        let mut stmt=tx.prepare("SELECT d.id,s.account,s.region,d.document,d.scheduled,d.created,d.attempts,d.terminal FROM scheduler_deliveries d JOIN scheduler_schedules s ON s.arn=d.schedule WHERE d.available<=?1 ORDER BY d.available,d.id LIMIT 100")?;
        stmt.query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, f64>(4)?,
                r.get::<_, f64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, Option<String>>(7)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    if rows.is_empty() {
        tx.commit()?;
        return Ok(rows);
    }
    // Reserve target invocations in the same transaction as the occurrence.
    // A delayed delivery retains its original payload, age and attempt number.
    let second = clock as i64;
    let mut admitted = Vec::with_capacity(rows.len());
    let mut reserve = tx.prepare_cached(
        "INSERT INTO scheduler_invocation_usage(account,region,second,used) VALUES(?1,?2,?3,1)
         ON CONFLICT(account,region) DO UPDATE SET second=excluded.second,
           used=CASE WHEN second=excluded.second THEN used+1 ELSE 1 END
         WHERE second<>excluded.second OR used<?4",
    )?;
    for row in rows {
        let (id, account, region, raw, _, _, _, terminal) = &row;
        if terminal.is_some()
            || reserve.execute(params![account, region, second, invocation_limit(region)])? > 0
        {
            admitted.push(row);
            continue;
        }
        tx.execute(
            "UPDATE scheduler_deliveries SET available=?2 WHERE id=?1",
            params![id, second + 1],
        )?;
        let ctx = context(account.clone(), region.clone());
        metric(&tx, &ctx, &serde_json::from_str(raw)?, "InvocationThrottleCount")?;
    }
    drop(reserve);
    tx.commit()?;
    Ok(admitted)
}

fn cleanup(store: &Store) -> Result<(), Error> {
    store.lock()?.execute("DELETE FROM scheduler_schedules WHERE completed=1 AND json_extract(document,'$.ActionAfterCompletion')='DELETE' AND NOT EXISTS(SELECT 1 FROM scheduler_deliveries d WHERE d.schedule=scheduler_schedules.arn)",[])?;
    Ok(())
}

#[cfg(all(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"), feature = "discovery"))]
enum PreparedDelivery {
    #[cfg(feature = "dynamodb")]
    DynamoDb(Context, &'static str),
    #[cfg(feature = "stepfunctions")]
    States(Context),
    #[cfg(feature = "sns")]
    Sns(Context),
    #[cfg(feature = "sqs")]
    Sqs(crate::sqs::PreparedDelivery),
    #[cfg(feature = "kinesis")]
    Kinesis(crate::kinesis::discovered::PreparedPut),
    #[cfg(feature = "ecs")]
    Ecs(crate::ecs::PreparedRun),
}

fn deliver_one(
    store: &Store,
    row: PendingDelivery,
    endpoint: &str,
    assumed: Option<&Result<Value, Error>>,
    #[cfg(feature = "ecs")] tasks: &crate::ecs::Tasks,
    #[cfg(all(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"), feature = "discovery"))]
    mut prepared: Option<(String, Result<Option<PreparedDelivery>, Error>)>,
) -> Result<usize, Error> {
    let (id, account, region, raw, scheduled, created, attempts, terminal) = row;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE id=?1 AND attempts=?2 AND terminal IS ?3 AND available<=?4)",
        params![id, attempts, terminal, now()],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(0);
    }
    let (target_source, dead_letter_source): (String, String) = tx.query_row(
        "SELECT target_source,dead_letter_source FROM scheduler_deliveries WHERE id=?1",
        [&id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let clock = now();
    let mut count = 0;
    let mut ctx = context(account, region);
    ctx.endpoint = endpoint.to_owned();
    let document: Value = serde_json::from_str(&raw)?;
    let target = &document["Target"];
    let mut terminal: Option<Value> = terminal.map(|v| serde_json::from_str(&v)).transpose()?;
    if terminal.is_none() {
        #[cfg(all(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"), feature = "discovery"))]
        let execution = prepared
            .as_ref()
            .map(|v| v.0.clone())
            .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string()[..16].to_owned());
        #[cfg(not(all(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"), feature = "discovery")))]
        let execution = uuid::Uuid::new_v4().simple().to_string()[..16].to_owned();
        let payload = payload(&ctx, &document, &id, scheduled, attempts + 1, &execution)?;
        let request = request(&ctx, target, &payload)?;
        let expired = clock - created
            >= target["RetryPolicy"]["MaximumEventAgeInSeconds"]
                .as_f64()
                .unwrap_or(86400.0);
        tx.execute_batch("SAVEPOINT scheduler_delivery")?;
        let result = if expired {
            Err(Error::new(
                "EventAgeExceeded",
                "Event exceeded MaximumEventAgeInSeconds",
            ))
        } else if target_source != "local" {
            Err(Error::new(
                "ServiceDisabled",
                "Independent Scheduler targets require discovered delivery",
            ))
        } else {
            let local = || {
                send(
                    &tx,
                    &ctx,
                    &document,
                    &request,
                    #[cfg(feature = "ecs")]
                    tasks,
                )
            };
            let authorized = authorization::check(&tx, &ctx, &document, assumed);
            #[cfg(all(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"), feature = "discovery"))]
            {
                authorized.and_then(|_| match prepared.take() {
                    Some((_, prepared)) => prepared.and_then(|p| {
                        if let Some(p) = p {
                            match p {
                                #[cfg(feature = "dynamodb")]
                                PreparedDelivery::DynamoDb(caller, action) => crate::dynamodb::dispatch(&tx, &caller, action, &request).map(|_| ()),
                                #[cfg(feature = "stepfunctions")]
                                PreparedDelivery::States(caller) => crate::stepfunctions::request(&tx, &caller, "StartExecution", &request).map(|_| ()),
                                #[cfg(feature = "sns")]
                                PreparedDelivery::Sns(caller) => crate::sns::publish_service(&tx, &caller, &service_input(&ctx, &document, &request)?, 0).map(|_| ()),
                                #[cfg(feature = "sqs")]
                                PreparedDelivery::Sqs(p) => p.send(&tx, &queue::arn(&ctx, required(&request, "QueueUrl")?)?, &request).map(|_| ()),
                                #[cfg(feature = "kinesis")]
                                PreparedDelivery::Kinesis(p) => p.commit(&tx, &ctx).map(|_| ()),
                                #[cfg(feature = "ecs")]
                                PreparedDelivery::Ecs(p) => tasks
                                    .request_prepared(
                                        &tx,
                                        &ctx,
                                        "RunTask",
                                        &request,
                                        false,
                                        Some(&p),
                                    )
                                    .map(|_| ()),
                            }
                        } else {
                            local()
                        }
                    }),
                    None => local(),
                })
            }
            #[cfg(not(all(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"), feature = "discovery")))]
            authorized.and_then(|_| local())
        };
        match result {
            Ok(()) => {
                tx.execute_batch("RELEASE scheduler_delivery")?;
                attempt_metrics(&tx, &ctx, &document, None)?;
                tx.execute("DELETE FROM scheduler_deliveries WHERE id=?1", [&id])?;
                count += 1;
                tx.commit()?;
                return Ok(count);
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO scheduler_delivery; RELEASE scheduler_delivery")?;
                if error.code == "ServiceDisabled" {
                    tx.execute(
                        "UPDATE scheduler_deliveries SET available=?2,last_error=?3 WHERE id=?1",
                        params![id, clock + 1.0, error.to_string()],
                    )?;
                    tx.commit()?;
                    return Ok(count);
                }
                if !expired { attempt_metrics(&tx, &ctx, &document, Some(&error))?; }
                if expired
                    || attempts
                        >= target["RetryPolicy"]["MaximumRetryAttempts"]
                            .as_i64()
                            .unwrap_or(185)
                {
                    metric(&tx, &ctx, &document, "InvocationDroppedCount")?;
                    terminal = Some(
                        json!({"Request":request,"Attributes":{"ERROR_CODE":error.code,"ERROR_MESSAGE":error.message,"EXECUTION_ID":execution,"EXHAUSTED_RETRY_CONDITION":if expired {"MaximumEventAgeInSeconds"} else {"MaximumRetryAttempts"},"IS_PAYLOAD_TRUNCATED":"false","RETRY_ATTEMPTS":attempts.to_string(),"SCHEDULED_TIME":stamp(scheduled)?,"SCHEDULE_ARN":document["Arn"],"TARGET_ARN":target["Arn"]}}),
                    );
                } else {
                    tx.execute("UPDATE scheduler_deliveries SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",params![id,attempts+1,clock+(1i64<<attempts.min(6)).min(60) as f64,error.to_string()])?;
                    tx.commit()?;
                    return Ok(count);
                }
            }
        }
        // Target preparation belongs to the failed attempt, not its dead letter.
        #[cfg(all(feature = "sqs", feature = "discovery"))]
        { prepared = None; }
    }
    let mut terminal = terminal.expect("exhausted delivery");
    tx.execute_batch("SAVEPOINT scheduler_deadletter")?;
    let result = if dead_letter_source == "local" {
        let authorized = if target["DeadLetterConfig"]["Arn"].is_string() {
            authorization::check(&tx, &ctx, &document, assumed)
        } else { Ok(()) };
        #[cfg(all(feature = "sqs", feature = "discovery"))]
        {
            authorized.and_then(|_| match prepared.take() {
                Some((_, result)) => result.and_then(|p| match p {
                    Some(PreparedDelivery::Sqs(p)) => p.send(&tx, required(&target["DeadLetterConfig"], "Arn")?, &dead_letter_input(&terminal)).map(|_| ()),
                    _ => dead_letter(&tx, &ctx, &document, &terminal),
                }),
                None => dead_letter(&tx, &ctx, &document, &terminal),
            })
        }
        #[cfg(not(all(feature = "sqs", feature = "discovery")))]
        authorized.and_then(|_| dead_letter(&tx, &ctx, &document, &terminal))
    } else {
        Err(Error::new(
            "ServiceDisabled",
            "Independent Scheduler dead letters require discovered delivery",
        ))
    };
    match result {
        Ok(()) => {
            tx.execute_batch("RELEASE scheduler_deadletter")?;
            if target["DeadLetterConfig"]["Arn"].is_string() { dead_letter_sent(&tx, &ctx, &document, &terminal)?; }
            tx.execute("DELETE FROM scheduler_deliveries WHERE id=?1", [&id])?;
            count += 1;
        }
        Err(error) => {
            tx.execute_batch("ROLLBACK TO scheduler_deadletter; RELEASE scheduler_deadletter")?;
            let truncated = truncate_dead_letter(&mut terminal, &error);
            if !truncated { dead_letter_failed(&tx, &ctx, &document, &error)?; }
            tx.execute("UPDATE scheduler_deliveries SET terminal=?2,available=?3,last_error=?4 WHERE id=?1",
                params![id,terminal.to_string(),if truncated {clock} else {clock+1.0},error.to_string()])?;
        }
    }
    tx.commit()?;
    Ok(count)
}

pub fn tick(
    store: &Store,
    endpoint: &str,
    #[cfg(feature = "ecs")] tasks: &crate::ecs::Tasks,
) -> Result<usize, Error> {
    let mut count = 0;
    for row in accept_due(store)? {
        count += deliver_one(
            store,
            row,
            endpoint,
            None,
            #[cfg(feature = "ecs")]
            tasks,
            #[cfg(all(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"), feature = "discovery"))]
            None,
        )?;
    }
    cleanup(store)?;
    Ok(count)
}

#[cfg(feature = "discovery")]
pub async fn tick_discovered(
    store: &Store,
    endpoint: &str,
    services: Option<&crate::discovery::Discovery>,
    #[cfg(feature = "ecs")] tasks: &crate::ecs::Tasks,
) -> Result<usize, Error> {
    let mut count = 0;
    for row in accept_due(store)? {
        let mut ctx = context(row.1.clone(), row.2.clone());
        ctx.endpoint = endpoint.to_owned();
        let document: Value = serde_json::from_str(&row.3)?;
        let assumed = authorization::prepare(store, &ctx, &document, services).await;
        if let Some(delivered) = discovered::deliver(store, &row, services, &assumed).await? {
            count += delivered;
            continue;
        }
        #[cfg(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"))]
        let prepared = {
            let target = &document["Target"];
            let prepared = if row.7.is_none() {
                let execution = uuid::Uuid::new_v4().simple().to_string()[..16].to_owned();
                let prepared = async {
                    authorization::check(&*store.lock()?, &ctx, &document, Some(&assumed))?;
                    let payload = payload(&ctx, &document, &row.0, row.4, row.6 + 1, &execution)?;
                    let request = request(&ctx, target, &payload)?;
                    match service(&ctx, required(target, "Arn")?)? {
                        #[cfg(feature = "dynamodb")]
                        "dynamodb" => {
                            let action = dynamodb_action(required(target, "Arn")?).expect("validated action");
                            let caller = Context { identity: Some(assumed.as_ref().expect("validated role").clone()), ..ctx.clone() };
                            let caller = crate::dynamodb::authorization::resolve(store, &caller, services).await?;
                            Ok(Some(PreparedDelivery::DynamoDb(caller, action)))
                        }
                        #[cfg(feature = "stepfunctions")]
                        "states" => crate::stepfunctions::service::context(store, &ctx, &service_input(&ctx, &document, &request)?, services).await.map(|ctx|Some(PreparedDelivery::States(ctx))),
                        #[cfg(feature = "sqs")]
                        "sqs" => {
                            let mut input = service_input(&ctx, &document, &request)?;
                            input["QueueArn"] = json!(queue::arn(&ctx, required(&request, "QueueUrl")?)?);
                            crate::sqs::service::prepare(store, &ctx, &input, services).await.map(|p| Some(PreparedDelivery::Sqs(p)))
                        },
                        #[cfg(feature = "sns")]
                        "sns" => crate::sns::service_context(store, &ctx, &service_input(&ctx, &document, &request)?, services).await.map(|ctx|Some(PreparedDelivery::Sns(ctx))),
                        #[cfg(feature = "kinesis")]
                        "kinesis" => crate::kinesis::discovered::prepare_put(
                            store,
                            &ctx,
                            streams::action(&request),
                            &request,
                            services,
                        )
                        .await
                        .map(|p| p.map(PreparedDelivery::Kinesis)),
                        #[cfg(feature = "ecs")]
                        "ecs" => tasks
                            .prepare_run(&ctx, &request)
                            .await
                            .map(|p| p.map(PreparedDelivery::Ecs)),
                        _ => Ok(None),
                    }
                }
                .await;
                Some((execution, prepared))
            } else {
                #[cfg(feature = "sqs")]
                {
                    if let (Some(services), Some(arn)) = (services, target["DeadLetterConfig"]["Arn"].as_str()) {
                        let terminal: Value = serde_json::from_str(row.7.as_ref().expect("terminal"))?;
                        let prepared = async {
                            authorization::check(&*store.lock()?, &ctx, &document, Some(&assumed))?;
                            let mut input = service_input(&ctx, &document, &dead_letter_input(&terminal))?;
                            input["QueueArn"] = json!(arn);
                            crate::sqs::service::prepare(store, &ctx, &input, Some(services))
                                .await.map(|p| Some(PreparedDelivery::Sqs(p)))
                        }.await;
                        Some((String::new(), prepared))
                    } else { None }
                }
                #[cfg(not(feature = "sqs"))]
                None
            };
            prepared
        };
        count += deliver_one(
            store,
            row,
            endpoint,
            Some(&assumed),
            #[cfg(feature = "ecs")]
            tasks,
            #[cfg(any(feature = "dynamodb", feature = "kinesis", feature = "ecs", feature = "sqs", feature = "sns", feature = "stepfunctions"))]
            prepared,
        )?;
    }
    cleanup(store)?;
    Ok(count)
}
