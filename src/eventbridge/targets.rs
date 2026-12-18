use super::*;

#[cfg(any(feature = "stepfunctions", feature = "discovery"))]
pub(super) fn states_input(rule: &Value, target: &Value, payload: &str) -> Value {
    json!({"stateMachineArn":target["Arn"],"input":payload,"RoleArn":target["RoleArn"],"Service":"events","SourceArn":rule["Arn"]})
}

#[cfg(any(feature = "sns", feature = "discovery"))]
pub(super) fn sns_input(rule: &Value, target: &Value, payload: &str, depth: u32) -> Value {
    let mut input = json!({"TopicArn":target["Arn"],"Message":payload,"ChainDepth":depth,"Service":"events","SourceArn":rule["Arn"]});
    if let Some(role) = target.get("RoleArn") { input["RoleArn"] = role.clone(); }
    input
}

pub(super) fn role(ctx: &Context, value: &Value) -> Result<(), Error> {
    let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if !value
        .as_str()
        .is_some_and(|v| v.starts_with(&prefix) && v.len() > prefix.len() && v.len() <= 1600)
    {
        return Err(invalid("RoleArn must identify a local account role"));
    }
    Ok(())
}
pub(super) fn service<'a>(ctx: &Context, resource: &'a str) -> Result<&'a str, Error> {
    let parts: Vec<_> = resource.split(':').collect();
    if resource.len() > 1600
        || parts.len() < 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[5].is_empty()
    {
        return Err(invalid("Targets must have a valid ARN in this partition"));
    }
    if parts[2] == "events" && parts.len() == 6 && parts[5].starts_with("event-busv2/") {
        let path: Vec<_> = parts[5].split('/').collect();
        if parts[3]!=ctx.region || parts[4]!=ctx.account || path.len()!=3 || path[2].len()!=25
            || !path[2].bytes().all(|b|b.is_ascii_lowercase()||b.is_ascii_digit()) {
            return Err(invalid("Invalid local V2 event bus target"));
        }
        name(path[1],256)?;
        return Ok("eventsv2");
    }
    if resource.starts_with(&arn(ctx, "api-destination/")) && parts.len() == 6 {
        destinations::resource_name(resource, "api-destination")?;
        return Ok("api-destination");
    }
    if parts[2] == "events" && parts.len() == 6 {
        let selected = parts[5]
            .strip_prefix("event-bus/")
            .ok_or_else(|| invalid("Invalid event bus target ARN"))?;
        name(selected, 256)?;
        let destination = Context {
            account: parts[4].into(),
            region: parts[3].into(),
            ..ctx.clone()
        };
        if destination.partition() != ctx.partition()
            || parts[3].is_empty()
            || !parts[3]
                .bytes()
                .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
            || parts[4].len() != 12
            || !parts[4].bytes().all(|v| v.is_ascii_digit())
        {
            return Err(invalid("Invalid event bus target account or region"));
        }
        return Ok("events");
    }
    if parts[3] != ctx.region || parts[4] != ctx.account {
        return Err(invalid(
            "SQS, SNS, Lambda, Kinesis, Firehose and Step Functions targets must belong to this account and region",
        ));
    }
    match parts[2] {
        "states"
            if matches!(parts.len(), 7 | 8)
                && parts[5] == "stateMachine"
                && !parts[6].is_empty()
                && parts.get(7).is_none_or(|value| !value.is_empty()) =>
        {
            Ok("states")
        }
        "firehose" if parts.len() == 6 => {
            name(
                parts[5]
                    .strip_prefix("deliverystream/")
                    .ok_or_else(|| invalid("Invalid Firehose stream ARN"))?,
                64,
            )?;
            Ok("firehose")
        }
        "kinesis" if parts.len() == 6 => {
            name(
                parts[5]
                    .strip_prefix("stream/")
                    .ok_or_else(|| invalid("Invalid Kinesis stream ARN"))?,
                128,
            )?;
            Ok("kinesis")
        }
        "sqs" if parts.len() == 6 => Ok("sqs"),
        "sns" if parts.len() == 6 && !resource.ends_with(".fifo") => Ok("sns"),
        "lambda"
            if (parts.len() == 7 || parts.len() == 8)
                && parts[5] == "function"
                && !parts[6].is_empty() =>
        {
            Ok("lambda")
        }
        _ => Err(Error::unsupported(
            "EventBridge target type; supported targets are event buses, SQS, standard SNS, Lambda, Kinesis, Firehose and Step Functions",
        )),
    }
}
fn cross_account_bus(ctx: &Context, target: &Value) -> bool {
    let parts: Vec<_> = target["Arn"]
        .as_str()
        .unwrap_or_default()
        .split(':')
        .collect();
    parts.len() == 6 && parts[2] == "events" && parts[4] != ctx.account
}

fn validate(ctx: &Context, target: &Value) -> Result<(), Error> {
    if target.get("_V2").is_some() {return Err(invalid("Reserved target member"));}
    name(required(target, "Id")?, 64)?;
    let kind = service(ctx, required(target, "Arn")?)?;
    if cross_account_bus(ctx, target)
        && ["Input", "InputPath", "InputTransformer"]
            .iter()
            .any(|key| target.get(key).is_some())
    {
        return Err(invalid(
            "Cross-account bus targets do not support input transformations",
        ));
    }
    if matches!(kind, "states" | "firehose" | "api-destination") && target.get("RoleArn").is_none() {
        return Err(invalid(
            "Step Functions, Firehose and API destination targets require RoleArn",
        ));
    }
    if let Some(v) = target.get("RoleArn") {
        role(ctx, v)?;
    }
    for field in [
        "RunCommandParameters",
        "EcsParameters",
        "BatchParameters",

        "RedshiftDataParameters",
        "SageMakerPipelineParameters",
        "AppSyncParameters",
    ] {
        if target.get(field).is_some() {
            return Err(Error::unsupported(&format!("EventBridge {field}")));
        }
    }
    if target.get("HttpParameters").is_some() && kind != "api-destination" {
        return Err(invalid("HttpParameters requires an API destination"));
    }
    if let Some(parameters) = target.get("KinesisParameters") {
        if kind != "kinesis" || !parameters.is_object() {
            return Err(invalid(
                "KinesisParameters requires a Kinesis stream target",
            ));
        }
        if !parameters["PartitionKeyPath"]
            .as_str()
            .is_some_and(|v| v.chars().count() <= 256)
        {
            return Err(invalid(
                "PartitionKeyPath must be text of at most 256 characters",
            ));
        }
    }
    if let Some(sqs) = target.get("SqsParameters") {
        if !sqs.is_object() {
            return Err(invalid("SqsParameters must be an object"));
        }
        if kind != "sqs" {
            return Err(invalid("SqsParameters requires an SQS target"));
        }
        if let Some(group) = sqs.get("MessageGroupId")
            && !group.as_str().is_some_and(|v| {
                !v.is_empty() && v.len() <= 100 && v.bytes().all(|b| b.is_ascii_graphic())
            })
        {
            return Err(invalid("Invalid MessageGroupId"));
        }
    }
    if kind == "sqs"
        && required(target, "Arn")?.ends_with(".fifo")
        && target["SqsParameters"]["MessageGroupId"].as_str().is_none()
    {
        return Err(invalid("FIFO SQS targets require MessageGroupId"));
    }
    if let Some(retry) = target.get("RetryPolicy") {
        if !retry.is_object() {
            return Err(invalid("RetryPolicy must be an object"));
        }
        for (key, min, max) in [
            ("MaximumRetryAttempts", 0, 185),
            ("MaximumEventAgeInSeconds", 60, 86400),
        ] {
            if retry
                .get(key)
                .is_some_and(|v| !v.as_u64().is_some_and(|v| v >= min && v <= max))
            {
                return Err(invalid(format!("Invalid {key}")));
            }
        }
    }
    if let Some(dlq) = target.get("DeadLetterConfig") {
        if !dlq.is_object() {
            return Err(invalid("DeadLetterConfig must be an object"));
        }
        if let Some(arn) = dlq.get("Arn") {
            let arn = arn
                .as_str()
                .ok_or_else(|| invalid("Invalid dead-letter ARN"))?;
            if service(ctx, arn)? != "sqs" || arn.ends_with(".fifo") {
                return Err(invalid("Dead letters require a standard SQS queue"));
            }
        }
    }
    super::input::validate(target)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let selected = bus_name(ctx, input.get("EventBusName"))?;
    bus(db, ctx, &selected)?;
    let n = required(input, "Rule")?;
    let managed_rule = rule(db, ctx, &selected, n)?;
    if action != "ListTargetsByRule" {super::managed::protected(&managed_rule, action=="RemoveTargets" && input["Force"]==true)?;}
    if action == "ListTargetsByRule" {
        let mut stmt=db.prepare("SELECT document FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4 ORDER BY id")?;
        let values = stmt
            .query_map(params![ctx.account, ctx.region, selected, n], |r| {
                r.get::<_, String>(0)
            })?
            .map(|r| Ok(serde_json::from_str(&r?)?))
            .collect::<Result<Vec<Value>, Error>>()?;
        return page(ctx, action, input, values, "Targets");
    }
    let values = input[if action == "PutTargets" {
        "Targets"
    } else {
        "Ids"
    }]
    .as_array()
    .filter(|v| !v.is_empty() && v.len() <= 100)
    .ok_or_else(|| invalid("Supply 1 to 100 targets or IDs"))?;
    let mut failures = Vec::new();
    for value in values {
        let result = (|| {
            if action == "RemoveTargets" {
                let id = value
                    .as_str()
                    .ok_or_else(|| invalid("Target IDs must be strings"))?;
                name(id, 64)?;
                db.execute("DELETE FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4 AND id=?5",params![ctx.account,ctx.region,selected,n,id])?;
            } else {
                validate(ctx, value)?;
                if service(ctx, required(value, "Arn")?)? == "api-destination" {
                    destinations::validate_target(db, ctx, value)?;
                }
                let id = required(value, "Id")?;
                let count:i64=db.query_row("SELECT count(*) FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4 AND id<>?5",params![ctx.account,ctx.region,selected,n,id],|r|r.get(0))?;
                if count >= 5 {
                    return Err(Error::new(
                        "LimitExceededException",
                        "At most five targets per rule",
                    ));
                }
                let mut value = value.clone();
                if cross_account_bus(ctx, &value) && value.get("RoleArn").is_none() {
                    let previous: Option<String> = db.query_row("SELECT document FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4 AND id=?5", params![ctx.account,ctx.region,selected,n,id], |r| r.get(0)).optional()?;
                    if let Some(previous) = previous {
                        let previous: Value = serde_json::from_str(&previous)?;
                        if previous["Arn"] == value["Arn"]
                            && let Some(role) = previous.get("RoleArn")
                        {
                            value["RoleArn"] = role.clone();
                        }
                    }
                }
                db.execute("INSERT INTO eventbridge_targets(account,region,bus,rule,id,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,bus,rule,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,selected,n,id,value.to_string()])?;
            }
            Ok::<_, Error>(())
        })();
        if let Err(error) = result {
            if error.status == axum::http::StatusCode::INTERNAL_SERVER_ERROR {
                return Err(error);
            }
            failures.push(json!({"TargetId":if action=="PutTargets"{value["Id"].clone()}else{value.clone()},"ErrorCode":error.code,"ErrorMessage":error.message}));
        }
    }
    Ok(json!({"FailedEntryCount":failures.len(),"FailedEntries":failures}))
}
pub(crate) fn route(
    db: &Connection,
    ctx: &Context,
    selected: &str,
    event: &Value,
    forwarded: bool,
    chain_depth: u32,
) -> Result<(), Error> {
    route_selected(db,ctx,selected,event,forwarded,chain_depth,None,None)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn route_selected(
    db: &Connection, ctx: &Context, selected: &str, event: &Value,
    forwarded: bool, chain_depth: u32, filters: Option<&Vec<Value>>, _request:Option<&str>,
) -> Result<(), Error> {
    super::archives::capture(db,ctx,selected,event)?;
    #[cfg(feature="logs")]
    let trace=bus_logs::ingest(db,ctx,selected,event,_request);
    #[cfg(feature="logs")]
    let mut matched=false;
    // Publishing to a nonexistent bus succeeds but has no recipients, as on AWS.
    let mut stmt=db.prepare("SELECT document FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus=?3 ORDER BY name")?;
    let rules = stmt
        .query_map(params![ctx.account, ctx.region, selected], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for document in rules {
        let rule: Value = serde_json::from_str(&document)?;
        if filters.is_some_and(|filters|!filters.iter().any(|arn|arn==&rule["Arn"]))
            || rule["State"] == "DISABLED"
            || rule.get("EventPattern").is_none()
            || !pattern::matches(&pattern::parse(required(&rule, "EventPattern")?)?, event)
        {
            continue;
        }
        #[cfg(feature="logs")]
        {matched=true;}
        enqueue(db, ctx, selected, &rule, event, forwarded, chain_depth, #[cfg(feature="logs")] trace.as_ref())?;
    }
    #[cfg(feature="logs")]
    if !matched && let Some(trace)=trace {trace.emit("NO_STANDARD_RULES_MATCHED",json!({}),None);}
    Ok(())
}
#[allow(clippy::too_many_arguments)]
pub(super) fn enqueue(
    db: &Connection,
    ctx: &Context,
    selected: &str,
    rule: &Value,
    event: &Value,
    forwarded: bool,
    chain_depth: u32,
    #[cfg(feature="logs")] trace:Option<&bus_logs::Trace>,
) -> Result<(), Error> {
    let created = now();
    #[cfg(feature="logs")]
    let mut matched=Vec::new();
    let mut stmt=db.prepare("SELECT document FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4 ORDER BY id")?;
    for target in stmt.query_map(
        params![ctx.account, ctx.region, selected, required(rule, "Name")?],
        |r| r.get::<_, String>(0),
    )? {
        let target = target?;
        let mut target: Value = serde_json::from_str(&target)?;
        if service(ctx,required(&target,"Arn")?)? == "eventsv2" {
            if selected != "default" || !rule["ManagedBy"].is_string() {continue;}
            let binding:Option<(String,String)>=db.query_row("SELECT source,owner FROM eventbridge_v2_rules WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,rule["Name"].as_str()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let Some((source,owner))=binding else {continue};
            target["_V2"]=json!({"SourceArn":source,"Owner":owner,"RuleArn":rule["Arn"]});
        }
        // A forwarded event cannot be forwarded again. Filter before persisting immutable
        // target snapshots, so retries, rule edits and restarts cannot bypass this limit.
        if forwarded && service(ctx, required(&target, "Arn")?)? == "events" {
            continue;
        }
        let mut replicated;
        let event=if let Some(endpoint)=target.get("_EndpointArn").filter(|_|rule["ManagedBy"]=="events.amazonaws.com") {
            replicated=event.clone();
            let resources=replicated["resources"].as_array_mut().ok_or_else(||invalid("Event resources must be an array"))?;
            if !resources.contains(endpoint){resources.push(endpoint.clone());}
            &replicated
        } else {event};
        #[cfg(feature="logs")]
        if let Some(trace)=trace {
            let id=uuid::Uuid::new_v4().to_string();
            matched.push((target["Arn"].clone(),id.clone()));
            target["_BusLog"]=json!({"request":trace.request,"invocation":id});
        }
        let target=target.to_string();
        db.execute("INSERT INTO eventbridge_deliveries(account,region,rule,target,event,created,available,chain_depth) VALUES(?1,?2,?3,?4,?5,?6,?6,?7)",params![ctx.account,ctx.region,rule.to_string(),target,event.to_string(),created,chain_depth])?;
    }
    #[cfg(feature="logs")]
    if let Some(trace)=trace {
        let (targets,ids):(Vec<_>,Vec<_>)=matched.into_iter().unzip();
        trace.emit("RULE_MATCH",json!({"rule_arn":rule["Arn"],"target_arns":targets,"invocation_ids":ids}),None);
    }
    Ok(())
}

#[cfg(any(feature = "kinesis", feature = "discovery"))]
pub(super) fn partition_key(target: &Value, event: &Value) -> Result<String, Error> {
    if let Some(path) = target["KinesisParameters"]["PartitionKeyPath"].as_str() {
        Ok(super::input::select(path, event)
            .ok()
            .flatten()
            .unwrap_or_else(|| json!({}))
            .to_string())
    } else {
        Ok(required(event, "id")?.to_owned())
    }
}

pub(super) fn send(
    _db: &Connection,
    ctx: &Context,
    _rule: &Value,
    target: &Value,
    _payload: &str,
    _event: &Value,
    chain_depth: u32,
) -> Result<(), Error> {
    match service(ctx, required(target, "Arn")?)? {
        "eventsv2" => {
            if !super::managed::accepts_delivery(_db, ctx, target)? {return Ok(());}
            if target["_V2"]["Owner"]!="local" {
                return Err(Error::new("ServiceDisabled","V2 target requires its independent owner"));
            }
            #[cfg(feature="eventbridgev2")]
            { crate::eventbridgev2::accept_service_event(_db,ctx,&json!({"SourceArn":target["_V2"]["SourceArn"],"RuleArn":target["_V2"]["RuleArn"],"EventBusArn":target["Arn"],"Event":_event}))?; Ok(()) }
            #[cfg(not(feature="eventbridgev2"))]
            { Err(Error::new("ServiceDisabled","The local V2 owner is disabled")) }
        }
        "events" => {
            let parts: Vec<_> = required(target, "Arn")?.split(':').collect();
            let destination = Context {
                account: parts[4].into(),
                region: parts[3].into(),
                ..ctx.clone()
            };
            let event: Value = serde_json::from_str(_payload)
                .map_err(|_| invalid("Forwarded events must be JSON objects"))?;
            if !event.is_object() {
                return Err(invalid("Forwarded events must be JSON objects"));
            }
            route(
                _db,
                &destination,
                parts[5]
                    .strip_prefix("event-bus/")
                    .expect("validated bus ARN"),
                &event,
                true,
                chain_depth,
            )
        }
        #[cfg(feature = "stepfunctions")]
        "states" => {
            crate::stepfunctions::service::start(
                _db,
                ctx,
                &states_input(_rule, target, _payload),
            )?;
            Ok(())
        }
        #[cfg(feature = "firehose")]
        "firehose" => {
            crate::firehose::put_to_arn(_db, ctx, required(target, "Arn")?, _payload.as_bytes())
        }
        #[cfg(feature = "kinesis")]
        "kinesis" => {
            let partition = partition_key(target, _event)?;
            crate::kinesis::put_record(
                _db,
                ctx,
                &json!({"StreamARN":target["Arn"],"PartitionKey":partition,"Data":base64::engine::general_purpose::STANDARD.encode(_payload)}),
            )?;
            Ok(())
        }
        #[cfg(feature = "sqs")]
        "sqs" => {
            let mut input = json!({"MessageBody":_payload});
            if let Some(group) = target["SqsParameters"].get("MessageGroupId") {
                input["MessageGroupId"] = group.clone();
            }
            crate::sqs::send_to_arn(_db, required(target, "Arn")?, &input)?;
            Ok(())
        }
        #[cfg(feature = "sns")]
        "sns" => {
            crate::sns::publish_service(
                _db,
                ctx,
                &sns_input(_rule, target, _payload, chain_depth),
                chain_depth,
            )?;
            Ok(())
        }
        #[cfg(feature = "lambda")]
        "lambda" => crate::lambda::enqueue_event(
            _db,
            ctx,
            required(target, "Arn")?,
            _payload.as_bytes(),
            chain_depth,
        ),
        _ => Err(Error::new(
            "ServiceDisabled",
            "The EventBridge target service is not enabled in this build",
        )),
    }
}
#[cfg(any(feature = "sqs", feature = "discovery"))]
pub(super) fn dead_letter_input(
    target: &Value,
    rule: &Value,
    event: &Value,
    error: &Error,
    attempts: i64,
    condition: &str,
) -> Result<Value, Error> {
    let mut attrs = json!({});
    for (key, value) in [
        ("RULE_ARN", required(rule, "Arn")?.to_owned()),
        ("TARGET_ARN", required(target, "Arn")?.to_owned()),
        (
            "ERROR_CODE",
            if error.code.contains("NotFound")
                || error.code.contains("NonExistent")
                || matches!(
                    error.code.as_str(),
                    "QueueDoesNotExist" | "StateMachineDoesNotExist"
                )
            {
                "NO_RESOURCE"
            } else if error.code == "FailedToAssumeRole" {
                "FAILED_TO_ASSUME_ROLE"
            } else if error.code.contains("AccessDenied") || error.code == "AuthorizationError" {
                "NO_PERMISSIONS"
            } else if error.code.contains("Throttl") || error.code == "TooManyRequestsException" {
                "THROTTLING"
            } else if error.status.is_server_error() {
                "INTERNAL_ERROR"
            } else {
                "INVALID_PARAMETER"
            }
            .into(),
        ),
        ("ERROR_MESSAGE", error.message.clone()),
        ("RETRY_ATTEMPTS", attempts.to_string()),
        ("EXHAUSTED_RETRY_CONDITION", condition.into()),
    ] {
        if key == "EXHAUSTED_RETRY_CONDITION" && value.is_empty() {
            continue;
        }
        attrs[key] = json!({"DataType":"String","StringValue":value});
    }
    Ok(json!({"MessageBody":event.to_string(),"MessageAttributes":attrs}))
}
fn dead_letter(
    db: &Connection,
    delivery: &Delivery,
    error: &Error,
    condition: &str,
) -> Result<(), Error> {
    let Some(_arn) = delivery.target["DeadLetterConfig"]["Arn"].as_str() else {
        return Ok(());
    };
    #[cfg(feature = "sqs")]
    {
        crate::sqs::send_to_arn(
            db,
            _arn,
            &dead_letter_input(
                &delivery.target,
                &delivery.rule,
                &delivery.event,
                error,
                delivery.attempts,
                condition,
            )?,
        )?;
        Ok(())
    }
    #[cfg(not(feature = "sqs"))]
    {
        let _ = (db, error, condition);
        Err(Error::new(
            "ServiceDisabled",
            "EventBridge dead letters require SQS",
        ))
    }
}

pub(super) struct Delivery {
    pub id: i64,
    pub ctx: Context,
    pub rule: Value,
    pub target: Value,
    pub event: Value,
    pub created: f64,
    pub attempts: i64,
    pub terminal: Option<Value>,
    pub chain_depth: u32,
}

pub(super) fn due(db: &Connection, clock: f64, http: bool) -> Result<Vec<Delivery>, Error> {
    let mut stmt = db.prepare("SELECT id,account,region,rule,target,event,created,attempts,terminal_error,chain_depth FROM eventbridge_deliveries WHERE available<=?1
        AND (terminal_error IS NULL AND instr(json_extract(target,'$.Arn'),':api-destination/')>0)=?2
        ORDER BY id LIMIT 100")?;
    let rows = stmt
        .query_map(params![clock,http], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, f64>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, u32>(9)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(
                id,
                account,
                region,
                rule,
                target,
                event,
                created,
                attempts,
                terminal,
                chain_depth,
            )| {
                Ok(Delivery {
                    id,
                    ctx: Context {
                        account,
                        region,
                        endpoint: String::new(),
                        identity: None,
                        access_key: String::new(),
                    },
                    rule: serde_json::from_str(&rule)?,
                    target: serde_json::from_str(&target)?,
                    event: serde_json::from_str(&event)?,
                    created,
                    attempts,
                    terminal: terminal.map(|s| serde_json::from_str(&s)).transpose()?,
                    chain_depth,
                })
            },
        )
        .collect()
}

impl Delivery {
    // Accepted events retain their original rule/target snapshots, even after deletion.
    // Only pending delivery state determines whether an asynchronous result is current.
    pub fn pending(&self, db: &Connection) -> Result<bool, Error> {
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM eventbridge_deliveries WHERE id=?1 AND attempts=?2 AND terminal_error IS ?3 AND available<=?4)",
            params![self.id, self.attempts, self.terminal.as_ref().map(Value::to_string), now()],
            |r| r.get(0),
        )?)
    }

    pub fn payload(&self, clock: f64) -> Result<String, Error> {
        if let Some(terminal) = &self.terminal {
            let mut error = Error::new(required(terminal, "Code")?, required(terminal, "Message")?);
            if let Some(status) = terminal["Status"]
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .and_then(|v| axum::http::StatusCode::from_u16(v).ok())
            {
                error.status = status;
            }
            Err(error)
        } else if self.expired(clock) {
            Err(Error::new(
                "EventAgeExceeded",
                "Event exceeded MaximumEventAgeInSeconds",
            ))
        } else {
            super::input::apply(&self.target, &self.event, &self.rule, self.created)
        }
    }

    fn expired(&self, clock: f64) -> bool {
        clock - self.created
            >= self.target["RetryPolicy"]["MaximumEventAgeInSeconds"]
                .as_f64()
                .unwrap_or(86400.0)
    }

    pub fn acknowledge(&self, db: &Connection) -> Result<(), Error> {
        #[cfg(feature="logs")]
        bus_logs::completed(db,self);
        db.execute("DELETE FROM eventbridge_deliveries WHERE id=?1", [self.id])?;
        Ok(())
    }

    /// Persist retry or terminal intent before attempting a dead-letter handoff.
    pub fn failed(
        &mut self,
        db: &Connection,
        error: &Error,
        clock: f64,
    ) -> Result<Option<String>, Error> {
        if error.code == "ServiceDisabled" {
            db.execute(
                "UPDATE eventbridge_deliveries SET available=?2,last_error=?3 WHERE id=?1",
                params![self.id, clock + 1.0, error.to_string()],
            )?;
            return Ok(None);
        }
        let expired = self.expired(clock);
        let limit = self.target["RetryPolicy"]["MaximumRetryAttempts"]
            .as_i64()
            .unwrap_or(185);
        let retry_after = error.details.get("RetryAfter").and_then(Value::as_i64).unwrap_or(0);
        let retryable = error.status.is_server_error()
            || (error.code == "HttpError" && matches!(error.status.as_u16(), 401 | 407 | 409 | 429))
            || matches!(
                error.code.as_str(),
                "ThrottlingException" | "TooManyRequestsException" | "ResourceInUseException" | "RequestThrottled"
            );
        let terminal=retry_after < 0 || self.terminal.is_some() || expired || !retryable || self.attempts >= limit;
        #[cfg(feature="logs")]
        if self.terminal.is_none() {bus_logs::failed(db,self,error,terminal);}
        if terminal {
            let condition = self
                .terminal
                .as_ref()
                .and_then(|v| v["Condition"].as_str())
                .unwrap_or(if expired {
                    "MaximumEventAgeInSeconds"
                } else if self.attempts >= limit {
                    "MaximumRetryAttempts"
                } else {
                    ""
                }).to_owned();
            let terminal = json!({"Code":error.code,"Message":error.message,"Status":error.status.as_u16(),"Condition":condition});
            db.execute("UPDATE eventbridge_deliveries SET terminal_error=?2 WHERE id=?1", params![self.id, terminal.to_string()])?;
            self.terminal = Some(terminal);
            Ok(Some(condition))
        } else {
            db.execute("UPDATE eventbridge_deliveries SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",params![self.id,self.attempts+1,clock+(1i64<<self.attempts.min(6)).min(60).max(retry_after) as f64,error.to_string()])?;
            Ok(None)
        }
    }

    pub fn defer_dead_letter(
        &self,
        db: &Connection,
        error: &Error,
        clock: f64,
    ) -> Result<(), Error> {
        db.execute(
            "UPDATE eventbridge_deliveries SET available=?2,last_error=?3 WHERE id=?1",
            params![self.id, clock + 60.0, error.to_string()],
        )?;
        tracing::warn!(%error,id=self.id,"EventBridge dead-letter delivery will retry");
        Ok(())
    }
}

/// Transfer accepted events into target outboxes atomically with delivery acknowledgements.
pub fn tick(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let clock = now();
    super::archives::tick(&tx, clock)?;
    super::schedule::tick(&tx, clock)?;
    #[cfg(feature="logs")]
    bus_logs::drain(&tx)?;
    let mut sent = 0;
    for mut delivery in due(&tx, clock, false)? {
        #[cfg(feature="logs")]
        bus_logs::started(&tx,&delivery);
        tx.execute_batch("SAVEPOINT eventbridge_delivery")?;
        let outcome = delivery.payload(clock).and_then(|payload| {
            send(
                &tx,
                &delivery.ctx,
                &delivery.rule,
                &delivery.target,
                &payload,
                &delivery.event,
                delivery.chain_depth,
            )
        });
        match outcome {
            Ok(()) => {
                tx.execute_batch("RELEASE eventbridge_delivery")?;
                delivery.acknowledge(&tx)?;
                sent += 1;
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO eventbridge_delivery; RELEASE eventbridge_delivery")?;
                if let Some(condition) = delivery.failed(&tx, &error, clock)? {
                    tx.execute_batch("SAVEPOINT eventbridge_dead_letter")?;
                    match dead_letter(&tx, &delivery, &error, &condition) {
                        Ok(()) => {
                            tx.execute_batch("RELEASE eventbridge_dead_letter")?;
                            delivery.acknowledge(&tx)?;
                            sent += 1;
                        }
                        Err(error) => {
                            tx.execute_batch("ROLLBACK TO eventbridge_dead_letter; RELEASE eventbridge_dead_letter")?;
                            delivery.defer_dead_letter(&tx, &error, clock)?;
                        }
                    }
                }
            }
        }
    }
    tx.commit()?;
    Ok(sent)
}
