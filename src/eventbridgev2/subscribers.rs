use super::*;

const SETTINGS: &[&str] = &[
    "Description",
    "State",
    "FilterConfiguration",
    "BatchConfiguration",
    "Transformer",
    "RetryPolicy",
    "OnFailureConfiguration",
    "LogConfiguration",
];
pub(super) fn local(service: &str) -> bool {
    match service {
        "sqs" => cfg!(feature = "sqs"),
        "lambda" => cfg!(feature = "lambda"),
        _ => false,
    }
}
fn choice<'a>(
    input: &'a Value,
    field: &str,
    choices: &[&str],
    default: &'a str,
) -> Result<&'a str, Error> {
    let value = text(input, field)?.unwrap_or(default);
    if !choices.contains(&value) {
        return Err(invalid(format!("Invalid {field}: {value}")));
    }
    Ok(value)
}
fn bounded(input: &Value, field: &str, bounds: &[(&str, u64, u64)]) -> Result<(), Error> {
    if let Some(v) = structure(input, field)? {
        for (key, min, max) in bounds {
            if let Some(n) = v.get(key).filter(|v| !v.is_null())
                && !n.as_u64().is_some_and(|n| (*min..=*max).contains(&n))
            {
                return Err(invalid(format!(
                    "{field}.{key} must be between {min} and {max}."
                )));
            }
        }
    }
    Ok(())
}
fn expressions(config: &Value, fields: &[&str]) -> Result<(), Error> {
    for field in fields {
        if let Some(value) = text(config, field)? {
            super::filters::expression(value)?;
        }
    }
    Ok(())
}
fn settings(ctx: &Context, input: &Value) -> Result<Value, Error> {
    // Reuse the bus's description validation without applying its other settings.
    let description =
        create_settings(&json!({"Name":"subscriber","Description":input.get("Description")}))?.0;
    let mut output = json!({"State":choice(input,"State", &["RUNNING","STOPPED"],"RUNNING")?});
    if let Some(v) = description.get("Description") {
        output["Description"] = v.clone();
    }
    let invoke = structure(input, "InvokeConfiguration")?
        .ok_or_else(|| invalid("InvokeConfiguration is required."))?;
    let role = required(invoke, "RoleArn")?;
    let pattern =
        regex::Regex::new(r"\Aarn:aws(?:-[a-z0-9]+)*:iam::[0-9]{12}:role/[\w+=,.@/-]+\z").unwrap();
    if role.len() > 1600 || !pattern.is_match(role) {
        return Err(invalid(
            "InvokeConfiguration.RoleArn must be the ARN of an IAM role.",
        ));
    }
    let target = required(invoke, "TargetArn")?;
    let parts: Vec<_> = target.splitn(6, ':').collect();
    if parts.len() != 6 || parts[0] != "arn" || parts[5].is_empty() {
        return Err(invalid("InvokeConfiguration.TargetArn must be an ARN."));
    }
    if !matches!(parts[2], "lambda" | "sqs") {
        return Err(invalid(
            "EventBridge V2 delivers only to SQS queues and Lambda functions.",
        ));
    }
    if parts[1] != ctx.partition() {
        return Err(invalid(
            "Target partition must match the subscriber partition.",
        ));
    }
    let lambda = parts[2] == "lambda";
    if lambda {
        let resource: Vec<_> = parts[5].split(':').collect();
        if !(2..=3).contains(&resource.len())
            || resource[0] != "function"
            || resource.iter().any(|s| s.is_empty())
        {
            return Err(invalid(
                "InvokeConfiguration.TargetArn: TargetArn resource must be of the form function:{name}[:{qualifier}]",
            ));
        }
    }
    if parts[3] != ctx.region {
        return Err(invalid(format!(
            "InvokeConfiguration.TargetArn: TargetArn must be in region {}",
            ctx.region
        )));
    }
    if parts[4] != ctx.account {
        return Err(invalid(format!(
            "Target resource account ({}) must match the subscriber account ({})",
            parts[4], ctx.account
        )));
    }
    let expected = if lambda {
        "LambdaParameters"
    } else {
        "SqsParameters"
    };
    for field in [
        "LambdaParameters",
        "SqsParameters",
        "SnsParameters",
        "KinesisParameters",
        "StepFunctionsParameters",
        "HttpParameters",
        "UniversalTargetParameters",
        "EventBusV2Parameters",
        "MskParameters",
    ] {
        if field != expected && invoke.get(field).is_some_and(|v| !v.is_null()) {
            return Err(invalid(format!(
                "{field} is not supported for target {target}. Expected {expected}"
            )));
        }
    }
    if let Some(params) = structure(invoke, expected)? {
        if lambda {
            if text(params, "InvocationType")?
                .is_some_and(|v| !matches!(v, "REQUEST_RESPONSE" | "EVENT"))
            {
                return Err(invalid(
                    "1 validation error detected: Value at 'invokeConfiguration.lambdaParameters.invocationType' failed to satisfy constraint: Member must satisfy enum value set: [REQUEST_RESPONSE, EVENT]",
                ));
            }
            expressions(
                params,
                &[
                    "InvocationTimeoutSeconds",
                    "Qualifier",
                    "TenantId",
                    "DurableExecutionName",
                ],
            )?;
            if let Some(timeout) = text(params, "InvocationTimeoutSeconds")?
                && filters::expression(timeout)?.is_none()
            {
                let value = timeout.trim().parse::<i32>().map_err(|_| {
                    invalid(
                        "InvocationTimeoutSeconds must be a valid integer or a JSONata expression",
                    )
                })?;
                if !(1..=30).contains(&value) {
                    return Err(invalid("InvocationTimeoutSeconds must be between 1 and 30"));
                }
            }
        } else {
            expressions(
                params,
                &["MessageGroupId", "MessageDeduplicationId", "DelaySeconds"],
            )?;
            if let Some(attributes) = structure(params, "MessageAttributes")? {
                for (key, value) in attributes.as_object().unwrap() {
                    super::filters::expression(key)?;
                    expressions(value, &["StringValue"])?;
                }
            }
        }
    }
    output["InvokeConfiguration"] = invoke.clone();
    if let Some(filter) = structure(input, "FilterConfiguration")? {
        super::filters::validate(filter)?;
    }
    if let Some(transformer) = structure(input, "Transformer")? {
        choice(transformer, "Type", &["RAW", "WITH_METADATA"], "RAW")?;
    }
    bounded(
        input,
        "BatchConfiguration",
        &[
            ("MaxBatchSize", 1, 500),
            ("MaxBatchWindowInSeconds", 0, 300),
        ],
    )?;
    bounded(
        input,
        "RetryPolicy",
        &[
            ("MaxRetryAttempts", 0, 185),
            ("MaxEventAgeInSeconds", 60, 86400),
        ],
    )?;
    if let Some(policy) = structure(input, "RetryPolicy")? {
        choice(policy, "RetryStrategy", &["ALL"], "ALL")?;
    }
    if let Some(failure) = structure(input, "OnFailureConfiguration")?
        && let Some(arn) = text(failure, "Arn")?
    {
        if arn.split(':').nth(2) != Some("sqs") {
            return Err(invalid(
                "OnFailureConfiguration.Arn must be an SQS queue ARN.",
            ));
        }
    }
    if let Some(log) = structure(input, "LogConfiguration")? {
        choice(log, "Level", &["OFF", "ERROR", "INFO"], "OFF")?;
        choice(log, "IncludePayload", &["FULL", "ON_ERROR_ONLY"], "FULL")?;
    }
    for field in &SETTINGS[2..] {
        if let Some(v) = input.get(*field).filter(|v| !v.is_null()) {
            output[*field] = v.clone();
        }
    }
    Ok(output)
}
pub(super) fn read(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM eventbridgev2_subscribers WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(|| {
        error(
            "ResourceNotFoundException",
            format!("Subscriber {arn} does not exist."),
            StatusCode::NOT_FOUND,
        )
    })?)?)
}
fn response(document: &Value, time: &str) -> Value {
    let mut result = json!({});
    for key in [
        "SubscriberArn",
        "Name",
        "EventBusArn",
        "Type",
        "StartingPosition",
        "PointInTimeConfiguration",
        "State",
        time,
    ] {
        if let Some(v) = document.get(key) {
            result[key] = v.clone();
        }
    }
    result
}
fn save(db: &Connection, ctx: &Context, document: &Value) -> Result<(), Error> {
    db.execute("UPDATE eventbridgev2_subscribers SET document=?4 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,document["SubscriberArn"].as_str(),document.to_string()])?;
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateSubscriber" => {
            let sub_name = required(input, "Name")?;
            name(sub_name, "Name")?;
            let bus = required(input, "EventBusArn")?;
            let tags = match input.get("Tags").filter(|v| !v.is_null()) {
                Some(v) => tags(v)?,
                None => Map::new(),
            };
            if tags.len() > 200 {
                return Err(invalid("Tags may hold at most 200 tags."));
            }
            let token = text(input, "ClientToken")?;
            if token.is_some_and(|v| {
                v.is_empty() || v.len() > 64 || !v.bytes().all(|b| (33..=126).contains(&b))
            }) {
                return Err(invalid("Invalid ClientToken"));
            }
            reserved(tags.keys())?;
            if let Some(filter) = structure(input, "FilterConfiguration")? {
                super::filters::validate(filter)?;
            }
            let mut request = input.clone();
            request.as_object_mut().unwrap().remove("ClientToken");
            if let Some(token) = token {
                let previous:Option<(String,String)>=db.query_row("SELECT document,request FROM eventbridgev2_subscribers WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((saved, original)) = previous {
                    let saved: Value = serde_json::from_str(&saved)?;
                    if saved["Name"] != sub_name {
                        tag_limit(tags.len())?;
                    }
                    if serde_json::from_str::<Value>(&original)? != request {
                        return Err(error(
                            "IdempotentParameterMismatchException",
                            format!("ClientToken {token} was used with a different request."),
                            StatusCode::CONFLICT,
                        ));
                    }
                    return Ok(response(&saved, "CreationTime"));
                }
            }
            super::read(db, ctx, bus)?;
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridgev2_subscribers WHERE account=?1 AND region=?2 AND bus=?3 AND name=?4)",params![ctx.account,ctx.region,bus,sub_name],|r|r.get(0))?;
            if exists {
                return Err(error(
                    "ResourceAlreadyExistsException",
                    "Resource already exists",
                    StatusCode::CONFLICT,
                ));
            }
            let kind = choice(input, "Type", &["FIFO", "UNORDERED"], "UNORDERED")?;
            let starting = choice(
                input,
                "StartingPosition",
                &["LATEST", "POINT_IN_TIME"],
                "LATEST",
            )?;
            let point = structure(input, "PointInTimeConfiguration")?;
            if starting == "POINT_IN_TIME" && point.is_none() {
                return Err(invalid(
                    "StartingPosition POINT_IN_TIME requires PointInTimeConfiguration.",
                ));
            }
            let mut document = settings(ctx, input)?;
            if let Some(point) = point {
                choice(point, "PointType", &["HORIZON", "TIMESTAMP"], "HORIZON")?;
                let mut point = point.clone();
                for key in ["StartingPoint", "EndPoint"] {
                    if let Some(v) = point.get(key).filter(|v| !v.is_null()) {
                        point[key] =
                            json!(super::filters::timestamp(v)?.timestamp_millis() as f64 / 1000.0);
                    }
                }
                document["PointInTimeConfiguration"] = point;
            }
            tag_limit(tags.len())?;
            let arn = format!(
                "arn:{}:events:{}:{}:subscriber/{}/{}",
                ctx.partition(),
                ctx.region,
                ctx.account,
                sub_name,
                &uuid::Uuid::new_v4().simple().to_string()[..25]
            );
            let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
            for (k, v) in [
                ("SubscriberArn", json!(arn)),
                ("Name", json!(sub_name)),
                ("EventBusArn", json!(bus)),
                ("Type", json!(kind)),
                ("StartingPosition", json!(starting)),
                ("CreationTime", json!(now)),
                ("LastModifiedTime", json!(now)),
            ] {
                document[k] = v;
            }
            let service = document["InvokeConfiguration"]["TargetArn"]
                .as_str()
                .unwrap()
                .split(':')
                .nth(2)
                .unwrap();
            let owner = if local(service) && !ctx.endpoint.is_empty() {
                "local"
            } else {
                "remote"
            };
            db.execute("INSERT INTO eventbridgev2_subscribers(account,region,bus,name,arn,document,tags,request,token,owner) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![ctx.account,ctx.region,bus,sub_name,arn,document.to_string(),Value::Object(tags).to_string(),request.to_string(),token,owner])?;
            Ok(response(&document, "CreationTime"))
        }
        "DescribeSubscriber" => {
            let mut document = read(db, ctx, required(input, "SubscriberArn")?)?;
            let exists: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM eventbridgev2_buses WHERE arn=?1)",
                [document["EventBusArn"].as_str()],
                |r| r.get(0),
            )?;
            if !exists {
                if document.get("Description").is_some() {
                    document["Description"] = json!("*** Not accessible: event bus deleted ***");
                }
                for key in [
                    "InvokeConfiguration",
                    "FilterConfiguration",
                    "BatchConfiguration",
                    "Transformer",
                    "RetryPolicy",
                    "OnFailureConfiguration",
                    "LogConfiguration",
                ] {
                    document.as_object_mut().unwrap().remove(key);
                }
            }
            Ok(document)
        }
        "UpdateSubscriber" => {
            let mut saved = read(db, ctx, required(input, "SubscriberArn")?)?;
            choice(
                input,
                "ResumePosition",
                &["LAST_PROCESSED", "LATEST"],
                "LAST_PROCESSED",
            )?;
            let invoke = structure(input, "InvokeConfiguration")?;
            if invoke.is_some_and(|v| v.get("TargetArn").is_some()) {
                return Err(invalid("InvokeConfiguration.TargetArn cannot be updated."));
            }
            let mut merged = saved.clone();
            for key in SETTINGS {
                if let Some(v) = input.get(*key).filter(|v| !v.is_null()) {
                    merged[*key] = v.clone();
                }
            }
            if let Some(invoke) = invoke {
                merged["InvokeConfiguration"] = invoke.clone();
                merged["InvokeConfiguration"]["TargetArn"] =
                    saved["InvokeConfiguration"]["TargetArn"].clone();
            }
            let changed = settings(ctx, &merged)?;
            if saved["Revoked"] == true {
                return Err(error(
                    "InvalidStateException",
                    "Subscriber is revoked and cannot be updated",
                    StatusCode::CONFLICT,
                ));
            }
            for (key, value) in changed.as_object().unwrap() {
                saved[key] = value.clone();
            }
            saved["LastModifiedTime"] =
                json!(chrono::Utc::now().timestamp_millis() as f64 / 1000.0);
            save(db, ctx, &saved)?;
            Ok(response(&saved, "LastModifiedTime"))
        }
        "DeleteSubscriber" => {
            let arn = required(input, "SubscriberArn")?;
            read(db, ctx, arn)?;
            db.execute("DELETE FROM eventbridgev2_subscribers WHERE arn=?1", [arn])?;
            db.execute(
                "DELETE FROM eventbridgev2_deliveries WHERE subscriber=?1",
                [arn],
            )?;
            Ok(json!({}))
        }
        "RevokeResource" => {
            let arn = required(input, "Arn")?;
            tag_arn(&json!({"ResourceArn":arn}), ctx)?;
            if arn.split(':').nth(4) != Some(ctx.account.as_str()) {
                return Err(error(
                    "AccessDeniedException",
                    "Access denied.",
                    StatusCode::FORBIDDEN,
                ));
            }
            if !arn
                .split(':')
                .nth(5)
                .is_some_and(|v| v.starts_with("subscriber/"))
            {
                return Err(invalid(
                    "Only subscribers can be revoked by this implementation.",
                ));
            }
            let mut saved = read(db, ctx, arn).map_err(|e| {
                if e.status == StatusCode::NOT_FOUND {
                    error(
                        "AccessDeniedException",
                        "Access denied.",
                        StatusCode::FORBIDDEN,
                    )
                } else {
                    e
                }
            })?;
            if saved["Revoked"] != true {
                saved["Revoked"] = json!(true);
                saved["LastModifiedTime"] =
                    json!(chrono::Utc::now().timestamp_millis() as f64 / 1000.0);
                save(db, ctx, &saved)?;
                db.execute(
                    "DELETE FROM eventbridgev2_deliveries WHERE subscriber=?1",
                    [arn],
                )?;
            }
            Ok(json!({"Arn":arn}))
        }
        "ListSubscribers" => list(db, ctx, input),
        _ => unreachable!(),
    }
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let prefix = text(input, "NamePrefix")?;
    if let Some(prefix) = prefix {
        name(prefix, "NamePrefix")?;
    }
    let bus = text(input, "EventBusArn")?;
    if let Some(bus) = bus {
        super::read(db, ctx, bus)?;
    }
    let max = match input.get("MaxResults").filter(|v| !v.is_null()) {
        None => 100,
        Some(v) => v
            .as_u64()
            .filter(|n| (1..=100).contains(n))
            .ok_or_else(|| invalid("MaxResults must be between 1 and 100."))?
            as usize,
    };
    let binding = json!(["subscriber", ctx.account, ctx.region, bus, prefix]);
    let mut last = String::new();
    if let Some(token) = text(input, "NextToken")? {
        let bad = || invalid("NextToken is not valid.");
        if token.is_empty() || token.len() > 4096 {
            return Err(bad());
        }
        let v: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?)
            .map_err(|_| bad())?;
        if v["scope"] != binding {
            return Err(bad());
        }
        last = v["last"].as_str().ok_or_else(bad)?.to_owned();
    }
    let mut statement=db.prepare("SELECT document FROM eventbridgev2_subscribers WHERE account=?1 AND region=?2 AND (?3 IS NULL OR bus=?3) AND substr(name,1,length(?4))=?4")?;
    let mut rows = Vec::new();
    for row in statement.query_map(
        params![ctx.account, ctx.region, bus, prefix.unwrap_or_default()],
        |r| r.get::<_, String>(0),
    )? {
        let document: Value = serde_json::from_str(&row?)?;
        let cursor = format!(
            "{}::{}::{}",
            document["EventBusArn"]
                .as_str()
                .unwrap()
                .split('/')
                .nth(1)
                .unwrap(),
            document["Name"].as_str().unwrap(),
            document["SubscriberArn"].as_str().unwrap()
        );
        if cursor > last {
            rows.push((cursor, document));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    let more = rows.len() > max;
    rows.truncate(max);
    let mut output = json!({"Subscribers":[]});
    if more {
        output["NextToken"] = json!(
            URL_SAFE_NO_PAD
                .encode(json!({"scope":binding,"last":rows.last().unwrap().0}).to_string())
        );
    }
    for (_, v) in rows {
        let mut summary = json!({"TargetArn":v["InvokeConfiguration"]["TargetArn"],"SubscriberAccountId":ctx.account});
        for key in [
            "SubscriberArn",
            "Name",
            "EventBusArn",
            "Type",
            "State",
            "CreationTime",
            "LastModifiedTime",
            "Revoked",
        ] {
            if let Some(v) = v.get(key) {
                summary[key] = v.clone();
            }
        }
        output["Subscribers"].as_array_mut().unwrap().push(summary);
    }
    Ok(output)
}
