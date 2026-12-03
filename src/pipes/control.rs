use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

fn tags(v: &Value) -> Result<(), Error> {
    let tags = v
        .as_object()
        .filter(|t| t.len() <= 50)
        .ok_or_else(|| invalid("Tags must be an object with at most 50 entries"))?;
    for (k, v) in tags {
        if k.is_empty()
            || k.len() > 128
            || k.to_ascii_lowercase().starts_with("aws:")
            || v.as_str().is_none_or(|s| s.len() > 256)
        {
            return Err(invalid("Invalid tag"));
        }
    }
    Ok(())
}
fn fields(v: &Value, allowed: &[&str]) -> Result<(), Error> {
    let o = v
        .as_object()
        .ok_or_else(|| invalid("Parameters must be an object"))?;
    if let Some(k) = o.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(invalid(format!("Unsupported parameter: {k}")));
    }
    Ok(())
}
fn number(v: &Value, key: &str, min: u64, max: u64) -> Result<(), Error> {
    if let Some(v) = v.get(key) {
        if v.as_u64().is_none_or(|n| n < min || n > max) {
            return Err(invalid(format!("{key} must be between {min} and {max}")));
        }
    }
    Ok(())
}
fn validate(ctx: &Context, v: &Value) -> Result<(), Error> {
    let name = required(v, "Name")?;
    if name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(invalid("Invalid pipe name"));
    }
    if !matches!(required(v, "DesiredState")?, "RUNNING" | "STOPPED") {
        return Err(invalid("Invalid DesiredState"));
    }
    let role = required(v, "RoleArn")?;
    if !role.starts_with(&format!(
        "arn:{}:iam::{}:role/",
        ctx.partition(),
        ctx.account
    )) || role.ends_with('/')
    {
        return Err(invalid("Invalid pipe RoleArn"));
    }
    if v.get("Description")
        .is_some_and(|v| v.as_str().is_none_or(|s| s.len() > 512))
    {
        return Err(invalid("Description must be text of at most 512 bytes"));
    }
    let source = service(ctx, required(v, "Source")?)?;
    if !matches!(source, "sqs" | "kinesis" | "dynamodb" | "kafka") {
        return Err(invalid("Unsupported pipe source"));
    }
    let source_kind = match source {
        "kinesis" => "KinesisStreamParameters",
        "dynamodb" => "DynamoDBStreamParameters",
        "kafka" => "ManagedStreamingKafkaParameters",
        _ => "SqsQueueParameters",
    };
    if source == "kafka" && !v["SourceParameters"][source_kind].is_object() {
        return Err(invalid("ManagedStreamingKafkaParameters is required"));
    }
    let target = service(ctx, required(v, "Target")?)?;
    if !matches!(
        target,
        "sqs" | "sns" | "lambda" | "states" | "events" | "kinesis"
    ) {
        return Err(invalid("Unsupported pipe target"));
    }
    if v["Source"] == v["Target"] {
        return Err(invalid("Source and target must differ"));
    }
    if let Some(p) = v.get("SourceParameters") {
        fields(p, &[source_kind, "FilterCriteria"])?;
        if let Some(q) = p.get(source_kind) {
            if source == "sqs" {
                fields(q, &["BatchSize", "MaximumBatchingWindowInSeconds"])?;
            } else if source == "kafka" {
                fields(
                    q,
                    &[
                        "TopicName",
                        "ConsumerGroupID",
                        "Credentials",
                        "StartingPosition",
                        "BatchSize",
                        "MaximumBatchingWindowInSeconds",
                    ],
                )?;
                if let Some(credentials) = q.get("Credentials") {
                    fields(credentials, &["SaslScram512Auth"])?;
                    if service(ctx, required(credentials, "SaslScram512Auth")?)? != "secretsmanager"
                    {
                        return Err(invalid(
                            "SCRAM credentials must reference a Secrets Manager secret",
                        ));
                    }
                }
                let topic = required(q, "TopicName")?;
                if topic.len() > 249
                    || matches!(topic, "." | "..")
                    || !topic
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                {
                    return Err(invalid("Invalid Kafka topic"));
                }
                if q.get("ConsumerGroupID").is_some_and(|v| {
                    v.as_str().is_none_or(|s| {
                        s.is_empty() || s.len() > 200 || s.chars().any(char::is_control)
                    })
                }) {
                    return Err(invalid("Invalid Kafka consumer group"));
                }
                if q.get("StartingPosition")
                    .is_some_and(|v| v != "LATEST" && v != "TRIM_HORIZON")
                {
                    return Err(invalid("Invalid Kafka starting position"));
                }
            } else {
                fields(
                    q,
                    &[
                        "BatchSize",
                        "MaximumBatchingWindowInSeconds",
                        "StartingPosition",
                        "StartingPositionTimestamp",
                        "DeadLetterConfig",
                        "MaximumRecordAgeInSeconds",
                        "MaximumRetryAttempts",
                        "ParallelizationFactor",
                        "OnPartialBatchItemFailure",
                    ],
                )?;
                let position = if q.get("StartingPosition").is_some() {
                    required(q, "StartingPosition")?
                } else {
                    "TRIM_HORIZON"
                };
                if !matches!(position, "TRIM_HORIZON" | "LATEST" | "AT_TIMESTAMP")
                    || (source == "dynamodb" && position == "AT_TIMESTAMP")
                {
                    return Err(invalid("Invalid StartingPosition"));
                }
                if position == "AT_TIMESTAMP" {
                    if q["StartingPositionTimestamp"]
                        .as_f64()
                        .is_none_or(|t| !t.is_finite() || t < 0.0 || t > now())
                    {
                        return Err(invalid("Invalid StartingPositionTimestamp"));
                    }
                } else if q.get("StartingPositionTimestamp").is_some() {
                    return Err(invalid("StartingPositionTimestamp requires AT_TIMESTAMP"));
                }
                number(q, "ParallelizationFactor", 1, 10)?;
                for (key, max) in [
                    ("MaximumRecordAgeInSeconds", 604800),
                    ("MaximumRetryAttempts", 10000),
                ] {
                    if q.get(key)
                        .is_some_and(|v| v.as_i64().is_none_or(|n| n < -1 || n > max))
                    {
                        return Err(invalid(format!("Invalid {key}")));
                    }
                }
                if q.get("OnPartialBatchItemFailure")
                    .is_some_and(|v| v != "AUTOMATIC_BISECT")
                {
                    return Err(invalid("Invalid OnPartialBatchItemFailure"));
                }
                if let Some(dlq) = q.get("DeadLetterConfig") {
                    fields(dlq, &["Arn"])?;
                    if let Some(arn) = dlq.get("Arn") {
                        if service(
                            ctx,
                            arn.as_str()
                                .ok_or_else(|| invalid("Invalid dead-letter ARN"))?,
                        )? != "sqs"
                        {
                            return Err(invalid("Pipes dead letters require SQS"));
                        }
                    }
                }
            }
            number(q, "BatchSize", 1, 10000)?;
            number(q, "MaximumBatchingWindowInSeconds", 0, 300)?;
        }
        if let Some(f) = p.get("FilterCriteria") {
            fields(f, &["Filters"])?;
            if let Some(filters) = f.get("Filters") {
                let filters = filters
                    .as_array()
                    .filter(|v| v.len() <= 5)
                    .ok_or_else(|| invalid("At most five filters are supported"))?;
                for filter in filters {
                    fields(filter, &["Pattern"])?;
                    crate::event_pattern::parse(required(filter, "Pattern")?)
                        .map_err(|e| invalid(e.message))?;
                }
            }
        }
    }
    if let Some(arn) = v.get("Enrichment") {
        if !arn.as_str().is_some_and(str::is_empty)
            && service(ctx, required(v, "Enrichment")?)? != "lambda"
        {
            return Err(invalid("Only Lambda enrichment is currently supported"));
        }
    }
    if let Some(p) = v.get("EnrichmentParameters") {
        fields(p, &["InputTemplate"])?;
        template(p)?;
    }
    if let Some(p) = v.get("TargetParameters") {
        let kind = match target {
            "sqs" => "SqsQueueParameters",
            "lambda" => "LambdaFunctionParameters",
            "states" => "StepFunctionStateMachineParameters",
            "events" => "EventBridgeEventBusParameters",
            "kinesis" => "KinesisStreamParameters",
            _ => "",
        };
        fields(p, &["InputTemplate", kind])?;
        template(p)?;
        if let Some(q) = p.get(kind) {
            match target {
                "sqs" => {
                    fields(q, &["MessageGroupId", "MessageDeduplicationId"])?;
                    for key in ["MessageGroupId", "MessageDeduplicationId"] {
                        if let Some(v) = q.get(key) {
                            let text = v
                                .as_str()
                                .filter(|s| !s.is_empty() && s.len() <= 256)
                                .ok_or_else(|| invalid("Invalid SQS target parameter"))?;
                            transform::validate_dynamic(text)?;
                        }
                    }
                    if !required(v, "Target")?.ends_with(".fifo")
                        && q.get("MessageDeduplicationId").is_some()
                    {
                        return Err(invalid("MessageDeduplicationId requires a FIFO queue"));
                    }
                }
                "lambda" | "states" => {
                    fields(q, &["InvocationType"])?;
                    if q.get("InvocationType").is_some_and(|v| {
                        !matches!(v.as_str(), Some("REQUEST_RESPONSE" | "FIRE_AND_FORGET"))
                    }) {
                        return Err(invalid("Invalid InvocationType"));
                    }
                }
                "kinesis" => {
                    fields(q, &["PartitionKey"])?;
                    let key = required(q, "PartitionKey")?;
                    if key.chars().count() > 256 {
                        return Err(invalid("PartitionKey exceeds 256 characters"));
                    }
                    transform::validate_dynamic(key)?;
                }
                "events" => {
                    fields(
                        q,
                        &["Source", "DetailType", "EndpointId", "Resources", "Time"],
                    )?;
                    for key in ["Source", "DetailType"] {
                        if let Some(v) = q.get(key) {
                            transform::validate_dynamic(
                                v.as_str()
                                    .ok_or_else(|| invalid("Invalid event parameter"))?,
                            )?;
                        }
                    }
                    if q.get("EndpointId").is_some() {
                        return Err(invalid("Global EventBridge endpoints are not implemented"));
                    }
                }
                _ => {}
            }
        }
    }
    if target == "sqs" && required(v, "Target")?.ends_with(".fifo") {
        required(
            &v["TargetParameters"]["SqsQueueParameters"],
            "MessageGroupId",
        )?;
    }
    if target == "kinesis" {
        required(
            &v["TargetParameters"]["KinesisStreamParameters"],
            "PartitionKey",
        )?;
    }
    if let Some(v) = v.get("Tags") {
        tags(v)?;
    }
    if let Some(log) = v.get("LogConfiguration") {
        fields(
            log,
            &[
                "Level",
                "IncludeExecutionData",
                "CloudwatchLogsLogDestination",
            ],
        )?;
        if log
            .get("Level")
            .is_some_and(|v| !matches!(v.as_str(), Some("OFF" | "ERROR" | "INFO" | "TRACE")))
        {
            return Err(invalid("Invalid Pipes log level"));
        }
        if log.get("IncludeExecutionData").is_some_and(|v| {
            v.as_array()
                .is_none_or(|v| v.len() > 1 || v.iter().any(|v| v != "ALL"))
        }) {
            return Err(invalid("IncludeExecutionData must be empty or contain ALL"));
        }
        if let Some(destination) = log.get("CloudwatchLogsLogDestination") {
            fields(destination, &["LogGroupArn"])?;
            required(destination, "LogGroupArn")?;
        }
        logging::destination(ctx, v)?;
    }
    if v.get("KmsKeyIdentifier").is_some() {
        return Err(invalid("KmsKeyIdentifier is not implemented for Pipes"));
    }
    Ok(())
}
fn template(v: &Value) -> Result<(), Error> {
    if let Some(t) = v.get("InputTemplate") {
        if t.as_str().is_none_or(|s| s.is_empty() || s.len() > 8192) {
            return Err(invalid("InputTemplate must contain 1–8192 bytes"));
        }
    }
    Ok(())
}
fn bindings(ctx: &Context, v: &Value, old: Option<(&Value, &Value)>) -> Result<Value, Error> {
    let mut b = json!({});
    let destination = logging::destination(ctx, v)?;
    b["Logs"] = if let Some((_, bindings)) = old.filter(|(previous, _)| {
        logging::destination(ctx, previous)
            .ok()
            .flatten()
            .map(|(group, _)| group)
            == destination.as_ref().map(|(group, _)| group.clone())
    }) {
        bindings.get("Logs").cloned().unwrap_or_else(|| {
            json!(if !ctx.endpoint.is_empty() && cfg!(feature = "logs") {
                "local"
            } else {
                "remote"
            })
        })
    } else {
        json!(if !ctx.endpoint.is_empty() && cfg!(feature = "logs") {
            "local"
        } else {
            "remote"
        })
    };
    for key in ["Source", "Target", "Enrichment"] {
        if let Some(arn) = v[key].as_str().filter(|s| !s.is_empty()) {
            b[key] = if let Some((_, bindings)) = old.filter(|(old, _)| old[key] == v[key]) {
                bindings[key].clone()
            } else {
                json!(if !ctx.endpoint.is_empty() && local(service(ctx, arn)?) {
                    "local"
                } else {
                    "remote"
                })
            };
        }
    }
    if let Some(arn) = dead_letter(v) {
        b["DeadLetter"] = if let Some((_, bindings)) =
            old.filter(|(previous, _)| dead_letter(previous) == Some(arn))
        {
            bindings["DeadLetter"].clone()
        } else {
            json!(if !ctx.endpoint.is_empty() && local(service(ctx, arn)?) {
                "local"
            } else {
                "remote"
            })
        };
    }
    if let Some(arn) = scram_secret(v) {
        b["Credentials"] = if let Some((_, bindings)) =
            old.filter(|(previous, _)| scram_secret(previous) == Some(arn))
        {
            bindings["Credentials"].clone()
        } else {
            json!(if !ctx.endpoint.is_empty() && local("secretsmanager") {
                "local"
            } else {
                "remote"
            })
        };
    }
    if let Some((_, bindings)) = old {
        if let Some(identity) = bindings.get("SourceIdentity") {
            b["SourceIdentity"] = identity.clone();
        }
    }
    Ok(b)
}
fn summary(v: &Value, list: bool) -> Value {
    let keys = if list {
        &[
            "Arn",
            "Name",
            "Source",
            "Target",
            "Enrichment",
            "DesiredState",
            "CurrentState",
            "CreationTime",
            "LastModifiedTime",
        ][..]
    } else {
        &[
            "Arn",
            "Name",
            "DesiredState",
            "CurrentState",
            "CreationTime",
            "LastModifiedTime",
        ][..]
    };
    let mut out = json!({});
    for k in keys {
        if let Some(v) = v.get(*k) {
            out[*k] = v.clone();
        }
    }
    out
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    input: &Value,
) -> Result<Value, Error> {
    let query: Vec<_> = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let q = |key: &str| {
        query
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    };
    if uri.path() == "/v1/pipes" && method == Method::GET {
        let limit = q("Limit")
            .map(str::parse::<usize>)
            .transpose()
            .map_err(|_| invalid("Invalid Limit"))?
            .unwrap_or(100);
        if !(1..=100).contains(&limit) {
            return Err(invalid("Limit must be between 1 and 100"));
        }
        let filters = json!([
            q("NamePrefix"),
            q("SourcePrefix"),
            q("TargetPrefix"),
            q("DesiredState"),
            q("CurrentState")
        ]);
        let scope = json!([ctx.account, ctx.region, filters]);
        let after = if let Some(token) = q("NextToken") {
            if token.len() > 8192 {
                return Err(invalid("Invalid NextToken"));
            }
            let v: Value = serde_json::from_slice(
                &URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(|_| invalid("Invalid NextToken"))?,
            )
            .map_err(|_| invalid("Invalid NextToken"))?;
            if v["scope"] != scope || !v["after"].is_string() {
                return Err(invalid("Invalid NextToken scope"));
            }
            v["after"].as_str().unwrap().to_owned()
        } else {
            String::new()
        };
        let mut stmt = db.prepare(
            "SELECT document FROM pipes WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name",
        )?;
        let mut out = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region, after], |r| {
            r.get::<_, String>(0)
        })? {
            let v: Value = serde_json::from_str(&row?)?;
            if ["Name", "Source", "Target"].iter().any(|k| {
                q(&format!("{k}Prefix"))
                    .is_some_and(|p| !v[k].as_str().unwrap_or_default().starts_with(p))
            }) || ["DesiredState", "CurrentState"]
                .iter()
                .any(|k| q(k).is_some_and(|s| v[k] != s))
            {
                continue;
            }
            out.push(summary(&v, true));
            if out.len() > limit {
                break;
            }
        }
        let more = out.len() > limit;
        out.truncate(limit);
        let next = more.then(|| {
            URL_SAFE_NO_PAD
                .encode(json!({"scope":scope,"after":out.last().unwrap()["Name"]}).to_string())
        });
        let mut result = json!({"Pipes":out});
        if let Some(next) = next {
            result["NextToken"] = json!(next);
        }
        return Ok(result);
    }
    if let Some(raw) = uri.path().strip_prefix("/tags/") {
        let arn = percent_encoding::percent_decode_str(raw)
            .decode_utf8()
            .map_err(|_| invalid("Invalid resource ARN"))?;
        let prefix = format!(
            "arn:{}:pipes:{}:{}:pipe/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let name = arn.strip_prefix(&prefix).ok_or_else(missing)?;
        let (id, mut v, _) = get(db, ctx, name)?;
        match method.as_str() {
            "GET" => return Ok(json!({"tags":v["Tags"]})),
            "POST" => {
                tags(&input["tags"])?;
                for (k, t) in input["tags"].as_object().unwrap() {
                    v["Tags"][k] = t.clone();
                }
                tags(&v["Tags"])?;
            }
            "DELETE" => {
                let keys: Vec<_> = query
                    .iter()
                    .filter(|(k, _)| k == "tagKeys")
                    .map(|(_, v)| v)
                    .collect();
                if keys.is_empty() {
                    return Err(invalid("tagKeys is required"));
                }
                for key in keys {
                    v["Tags"].as_object_mut().unwrap().remove(key);
                }
            }
            _ => return Err(missing()),
        }
        db.execute(
            "UPDATE pipes SET document=?2 WHERE id=?1",
            params![id, v.to_string()],
        )?;
        return Ok(json!({}));
    }
    let path = uri.path().strip_prefix("/v1/pipes/").ok_or_else(missing)?;
    let mut parts = path.split('/');
    let name = percent_encoding::percent_decode_str(parts.next().unwrap())
        .decode_utf8()
        .map_err(|_| invalid("Invalid name"))?;
    let suffix = parts.next();
    if parts.next().is_some() {
        return Err(missing());
    }
    if method == Method::POST && suffix.is_none() {
        if db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pipes WHERE account=?1 AND region=?2 AND name=?3)",
            params![ctx.account, ctx.region, name],
            |r| r.get::<_, bool>(0),
        )? {
            let mut e = Error::new("ConflictException", "Pipe already exists");
            e.status = StatusCode::CONFLICT;
            return Err(e);
        }
        fields(
            input,
            &[
                "Description",
                "DesiredState",
                "Source",
                "SourceParameters",
                "Enrichment",
                "EnrichmentParameters",
                "Target",
                "TargetParameters",
                "RoleArn",
                "Tags",
                "LogConfiguration",
                "KmsKeyIdentifier",
            ],
        )?;
        let mut v = input.clone();
        v["Name"] = json!(name);
        if v.get("DesiredState").is_none() {
            v["DesiredState"] = json!("RUNNING");
        }
        if v.get("Tags").is_none() {
            v["Tags"] = json!({});
        }
        validate(ctx, &v)?;
        v["Arn"] = json!(format!(
            "arn:{}:pipes:{}:{}:pipe/{name}",
            ctx.partition(),
            ctx.region,
            ctx.account
        ));
        v["CurrentState"] = v["DesiredState"].clone();
        v["CreationTime"] = json!(now());
        v["LastModifiedTime"] = v["CreationTime"].clone();
        let b = bindings(ctx, &v, None)?;
        db.execute(
            "INSERT INTO pipes(id,account,region,name,document,bindings) VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                uuid::Uuid::new_v4().to_string(),
                ctx.account,
                ctx.region,
                name,
                v.to_string(),
                b.to_string()
            ],
        )?;
        return Ok(summary(&v, false));
    }
    let (id, mut v, old_bindings) = get(db, ctx, &name)?;
    let old = v.clone();
    match (method.as_str(), suffix) {
        ("GET", None) => return Ok(v),
        ("DELETE", None) => {
            if service(ctx, required(&v, "Source")?)? != "sqs" {
                db.execute("INSERT OR IGNORE INTO pipe_batches(id,pipe,account,region,document) VALUES(?1,?2,?3,?4,?5)",params![uuid::Uuid::new_v4().to_string(),id,ctx.account,ctx.region,json!({"config":v,"bindings":old_bindings,"release":true,"retry_at":0}).to_string()])?;
            }
            if service(ctx, required(&v, "Source")?)? == "kafka" {
                // Cleanup authenticates with the latest credentials, even when
                // an older delivery driver still owns a pending target snapshot.
                db.execute("UPDATE pipe_batches SET document=json_set(document,'$.config',json(?2),'$.bindings',json(?3)) WHERE pipe=?1",params![id,v.to_string(),old_bindings.to_string()])?;
                let mut q=db.prepare("SELECT shard,json_extract(document,'$.after') FROM pipe_stream_shards WHERE pipe=?1")?;
                let positions = q
                    .query_map([&id], |r| {
                        Ok(json!({"ShardId":r.get::<_,String>(0)?,"After":r.get::<_,i64>(1)?}))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                db.execute("UPDATE pipe_batches SET document=json_set(document,'$.positions',json(?2)) WHERE pipe=?1",params![id,json!(positions).to_string()])?;
            }
            db.execute("UPDATE pipe_batches SET document=json_set(document,'$.release',json('true')) WHERE pipe=?1",[&id])?;
            db.execute("DELETE FROM pipes WHERE id=?1", [id])?;
            v["CurrentState"] = json!("DELETING");
            return Ok(summary(&v, false));
        }
        ("PUT", None) => {
            fields(
                input,
                &[
                    "Description",
                    "DesiredState",
                    "SourceParameters",
                    "Enrichment",
                    "EnrichmentParameters",
                    "Target",
                    "TargetParameters",
                    "RoleArn",
                    "LogConfiguration",
                    "KmsKeyIdentifier",
                ],
            )?;
            required(input, "RoleArn")?;
            for (k, value) in input.as_object().unwrap() {
                if !value.is_null() {
                    v[k] = value.clone();
                }
            }
        }
        ("POST", Some("start")) => v["DesiredState"] = json!("RUNNING"),
        ("POST", Some("stop")) => v["DesiredState"] = json!("STOPPED"),
        _ => return Err(missing()),
    }
    if method == Method::PUT
        && service(ctx, required(&v, "Source")?)? != "sqs"
        && input.get("SourceParameters").is_some()
    {
        let key = if v["Source"].as_str().unwrap().contains(":kinesis:") {
            "KinesisStreamParameters"
        } else if v["Source"].as_str().unwrap().contains(":kafka:") {
            "ManagedStreamingKafkaParameters"
        } else {
            "DynamoDBStreamParameters"
        };
        if v["SourceParameters"].get(key).is_none() {
            v["SourceParameters"][key] = json!({});
        }
        let immutable: &[&str] = if key == "ManagedStreamingKafkaParameters" {
            &["StartingPosition", "TopicName", "ConsumerGroupID"]
        } else {
            &["StartingPosition", "StartingPositionTimestamp"]
        };
        for &field in immutable {
            if input["SourceParameters"][key].get(field).is_some() {
                return Err(invalid("Starting position cannot be updated"));
            }
            if let Some(value) = old["SourceParameters"][key].get(field) {
                v["SourceParameters"][key][field] = value.clone();
            }
        }
    }
    validate(ctx, &v)?;
    v["CurrentState"] = v["DesiredState"].clone();
    v["LastModifiedTime"] = json!(now());
    v.as_object_mut().unwrap().remove("StateReason");
    let b = bindings(ctx, &v, Some((&old, &old_bindings)))?;
    db.execute(
        "UPDATE pipes SET document=?2,bindings=?3,next=0 WHERE id=?1",
        params![id, v.to_string(), b.to_string()],
    )?;
    Ok(summary(&v, false))
}
