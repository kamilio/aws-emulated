use super::*;
mod records;
mod wire;
mod worker;
pub(super) use worker::run;

fn cluster(db: &Connection, ctx: &Context, arn: &str) -> Result<(Value, Vec<Value>), Error> {
    let saved: Option<(String, String)> = db
        .query_row(
            "SELECT info,brokers FROM msk_clusters WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (info, brokers) = saved.ok_or_else(|| {
        invalid("MSK source cluster does not exist in the function account and region")
    })?;
    let info: Value = serde_json::from_str(&info)?;
    if !matches!(info["state"].as_str(), Some("ACTIVE" | "UPDATING")) {
        return Err(invalid("MSK source cluster is not active"));
    }
    let brokers: Vec<Value> = serde_json::from_str(&brokers)?;
    if brokers.is_empty()
        || brokers.iter().any(|v| {
            ["backend", "backend_tls", "backend_iam"]
                .iter()
                .all(|k| v[*k].is_null())
        })
    {
        return Err(Error::unsupported(
            "Lambda MSK polling of SCRAM-only clusters",
        ));
    }
    Ok((info, brokers))
}

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    previous: Option<&Value>,
) -> Result<(Value, String, String), Error> {
    for key in [
        "Queues",
        "SelfManagedEventSource",
        "SelfManagedKafkaEventSourceConfig",
        "DocumentDBEventSourceConfig",
        "ProvisionedPollerConfig",
        "LoggingConfig",
        "ScalingConfig",
        "TumblingWindowInSeconds",
        "ParallelizationFactor",
        "DestinationConfig",
        "ConsumptionMode",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!(
                "MSK event-source mapping {key}"
            )));
        }
    }
    for (key, default) in [
        ("MaximumRetryAttempts", json!(-1)),
        ("MaximumRecordAgeInSeconds", json!(-1)),
        ("BisectBatchOnFunctionError", json!(false)),
        ("FunctionResponseTypes", json!([])),
        ("SourceAccessConfigurations", json!([])),
        ("KMSKeyArn", json!("")),
        ("MetricsConfig", json!({})),
    ] {
        if input.get(key).is_some_and(|v| *v != default) {
            return Err(Error::unsupported(&format!(
                "MSK event-source mapping {key}"
            )));
        }
    }
    let mut doc=previous.cloned().unwrap_or_else(||json!({"UUID":id,"EventSourceMappingArn":format!("arn:{}:lambda:{}:{}:event-source-mapping:{id}",ctx.partition(),ctx.region,ctx.account),"BatchSize":100,"MaximumBatchingWindowInSeconds":0,"State":"Enabled","StateTransitionReason":"USER_INITIATED","LastProcessingResult":"OK","FunctionResponseTypes":[],"AmazonManagedKafkaEventSourceConfig":{"ConsumerGroupId":id}}));
    if previous.is_some() {
        for key in ["Topics", "StartingPosition", "StartingPositionTimestamp"] {
            if input.get(key).is_some() {
                return Err(invalid(&format!("{key} cannot be updated")));
            }
        }
    }
    for key in [
        "EventSourceArn",
        "Topics",
        "BatchSize",
        "MaximumBatchingWindowInSeconds",
        "AmazonManagedKafkaEventSourceConfig",
    ] {
        if let Some(value) = input.get(key) {
            doc[key] = value.clone();
        }
    }
    if doc["Topics"].as_array().is_none_or(|v| v.len() != 1) {
        return Err(invalid("Topics must contain exactly one Kafka topic"));
    }
    let topic = doc["Topics"][0]
        .as_str()
        .ok_or_else(|| invalid("Invalid Kafka topic"))?;
    if topic.is_empty()
        || topic.len() > 249
        || matches!(topic, "." | "..")
        || !topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(invalid("Invalid Kafka topic"));
    }
    if doc["AmazonManagedKafkaEventSourceConfig"]
        .as_object()
        .is_none_or(|v| v.keys().any(|k| k != "ConsumerGroupId"))
    {
        return Err(Error::unsupported("Kafka schema registry configuration"));
    }
    if doc["AmazonManagedKafkaEventSourceConfig"]
        .get("ConsumerGroupId")
        .is_none()
    {
        doc["AmazonManagedKafkaEventSourceConfig"]["ConsumerGroupId"] = json!(id);
    }
    let group = required(
        &doc["AmazonManagedKafkaEventSourceConfig"],
        "ConsumerGroupId",
    )?;
    if group.is_empty()
        || group.len() > 200
        || !group
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b" -/*:_+=.@".contains(&b))
    {
        return Err(invalid("Invalid Kafka consumer group ID"));
    }
    if previous
        .is_some_and(|p| p["AmazonManagedKafkaEventSourceConfig"]["ConsumerGroupId"] != group)
    {
        return Err(invalid("ConsumerGroupId cannot be updated"));
    }
    let duplicate:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_mappings WHERE account=?1 AND region=?2 AND id<>?3 AND json_extract(document,'$.AmazonManagedKafkaEventSourceConfig.ConsumerGroupId')=?4)",params![ctx.account,ctx.region,id,group],|r|r.get(0))?;
    if duplicate {
        return Err(conflict(
            "ConsumerGroupId already belongs to another Kafka mapping",
        ));
    }
    if previous.is_none() {
        let position = match input.get("StartingPosition") {
            None => "LATEST",
            Some(value) => value
                .as_str()
                .ok_or_else(|| invalid("Invalid StartingPosition"))?,
        };
        if !matches!(position, "TRIM_HORIZON" | "LATEST" | "AT_TIMESTAMP") {
            return Err(invalid("Invalid StartingPosition"));
        }
        doc["StartingPosition"] = json!(position);
        if position == "AT_TIMESTAMP" {
            let stamp = input["StartingPositionTimestamp"]
                .as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0 && *v <= now())
                .ok_or_else(|| invalid("StartingPositionTimestamp must not be in the future"))?;
            doc["StartingPositionTimestamp"] = json!(stamp);
        } else if input.get("StartingPositionTimestamp").is_some() {
            return Err(invalid("StartingPositionTimestamp requires AT_TIMESTAMP"));
        }
    }
    if doc["BatchSize"]
        .as_u64()
        .is_none_or(|v| !(1..=10000).contains(&v))
    {
        return Err(invalid("BatchSize must be between 1 and 10000"));
    }
    if doc["MaximumBatchingWindowInSeconds"]
        .as_u64()
        .is_none_or(|v| v > 300)
    {
        return Err(invalid(
            "MaximumBatchingWindowInSeconds must be between 0 and 300",
        ));
    }
    filters::configure(input, &mut doc)?;
    if let Some(enabled) = input.get("Enabled") {
        doc["State"] = json!(if enabled
            .as_bool()
            .ok_or_else(|| invalid("Enabled must be a boolean"))?
        {
            "Enabled"
        } else {
            "Disabled"
        });
    }
    cluster(db, ctx, required(&doc, "EventSourceArn")?)?;
    let target = input
        .get("FunctionName")
        .and_then(Value::as_str)
        .or_else(|| previous.and_then(|p| p["FunctionArn"].as_str()))
        .ok_or_else(|| invalid("FunctionName is required"))?;
    let (name, version) = resolve(ctx, target, None)?;
    let (function, _, _) = load(db, ctx, &name, &version, false)?;
    if aliases::timeout(db, ctx, &name, &version)? > 840 {
        return Err(invalid(
            "MSK event-source functions must have a timeout of at most 840 seconds",
        ));
    }
    doc["FunctionArn"] = function["FunctionArn"].clone();
    doc["LastModified"] = json!(now());
    doc["StateTransitionReason"] = json!("USER_INITIATED");
    Ok((doc, name, version))
}
pub(super) fn configure(db: &Connection, id: &str, input: &Value) -> Result<(), Error> {
    let window = input["MaximumBatchingWindowInSeconds"].as_f64();
    db.execute("INSERT INTO lambda_kafka_sources(mapping,window) VALUES(?1,?2) ON CONFLICT(mapping) DO UPDATE SET window=COALESCE(?3,window)",params![id,window.unwrap_or(0.5),window])?;
    Ok(())
}
