use super::*;
mod auth;
use crate::kafka_wire::{client as wire, records};
mod worker;
pub(super) use worker::run;

#[cfg(feature = "discovery")]
pub(super) mod discovered;

fn cluster(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    #[cfg(feature = "msk")]
    {
        crate::kafka_wire::source::lambda_source(db, ctx, arn)
    }
    #[cfg(not(feature = "msk"))]
    {
        let _ = (db, ctx, arn);
        Err(Error::unsupported(
            "Locally bound MSK source requires the MSK module",
        ))
    }
}

fn validate_topic(topic: &str) -> Result<(), Error> {
    if topic.is_empty()
        || topic.len() > 249
        || matches!(topic, "." | "..")
        || !topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(invalid("Invalid Kafka topic"));
    }
    Ok(())
}

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    previous: Option<&Value>,
    observed: Option<&Value>,
    discovery: bool,
) -> Result<(Value, String, String), Error> {
    for key in [
        "Queues",
        "SelfManagedEventSource",
        "SelfManagedKafkaEventSourceConfig",
        "DocumentDBEventSourceConfig",
        "LoggingConfig",
        "ScalingConfig",
        "TumblingWindowInSeconds",
        "ParallelizationFactor",
        "ConsumptionMode",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!(
                "MSK event-source mapping {key}"
            )));
        }
    }
    if input.get("KMSKeyArn").is_some_and(|v| v != "") {
        return Err(Error::unsupported("MSK event-source mapping KMSKeyArn"));
    }
    if let Some(config) = input.get("MetricsConfig") {
        let groups = config["Metrics"]
            .as_array()
            .ok_or_else(|| invalid("MetricsConfig.Metrics must be an array"))?;
        for (i, group) in groups.iter().enumerate() {
            if !matches!(
                group.as_str(),
                Some("EventCount" | "ErrorCount" | "KafkaMetrics")
            ) || groups[..i].contains(group)
            {
                return Err(invalid("Invalid or duplicate MSK metric group"));
            }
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
        "MaximumRetryAttempts",
        "MaximumRecordAgeInSeconds",
        "BisectBatchOnFunctionError",
        "FunctionResponseTypes",
        "MetricsConfig",
        "Topics",
        "BatchSize",
        "MaximumBatchingWindowInSeconds",
        "AmazonManagedKafkaEventSourceConfig",
        "SourceAccessConfigurations",
    ] {
        if let Some(value) = input.get(key) {
            doc[key] = value.clone();
        }
    }
    if let Some(config) = input.get("ProvisionedPollerConfig") {
        let fields = config
            .as_object()
            .ok_or_else(|| invalid("Invalid ProvisionedPollerConfig"))?;
        if fields.is_empty() {
            doc.as_object_mut()
                .unwrap()
                .remove("ProvisionedPollerConfig");
        } else {
            let old = &doc["ProvisionedPollerConfig"];
            let value = |key: &str| fields.get(key).or_else(|| old.get(key));
            let group = value("PollerGroupName")
                .map_or(Some(""), Value::as_str)
                .filter(|name| {
                    name.len() <= 128
                        && name
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
                })
                .ok_or_else(|| invalid("Invalid PollerGroupName"))?;
            let min = value("MinimumPollers").map_or(Some(1), Value::as_u64);
            let max = value("MaximumPollers").map_or(Some(200), Value::as_u64);
            if !matches!(min, Some(1..=200)) || !matches!(max, Some(1..=2000)) || min > max {
                return Err(invalid("Invalid MSK poller limits"));
            }
            let mut config = json!({"MinimumPollers":min,"MaximumPollers":max});
            if !group.is_empty() {
                config["PollerGroupName"] = json!(group);
            }
            doc["ProvisionedPollerConfig"] = config;
        }
    }
    let retries = doc
        .get("MaximumRetryAttempts")
        .map_or(Some(-1), Value::as_i64);
    let age = doc
        .get("MaximumRecordAgeInSeconds")
        .map_or(Some(-1), Value::as_i64);
    let split = doc
        .get("BisectBatchOnFunctionError")
        .map_or(Some(false), Value::as_bool);
    if !matches!(retries, Some(-1..=10000))
        || !matches!(age, Some(-1 | 60..=604800))
        || split.is_none()
        || (doc["FunctionResponseTypes"] != json!([])
            && doc["FunctionResponseTypes"] != json!(["ReportBatchItemFailures"]))
    {
        return Err(invalid("Invalid Kafka retry configuration"));
    }
    if !doc["ProvisionedPollerConfig"].is_object()
        && (retries != Some(-1)
            || age != Some(-1)
            || split == Some(true)
            || doc["FunctionResponseTypes"][0] == "ReportBatchItemFailures")
    {
        return Err(invalid("Kafka retry controls require provisioned pollers"));
    }
    if doc["Topics"].as_array().is_none_or(|v| v.len() != 1) {
        return Err(invalid("Topics must contain exactly one Kafka topic"));
    }
    let topic = doc["Topics"][0]
        .as_str()
        .ok_or_else(|| invalid("Invalid Kafka topic"))?;
    validate_topic(topic)?;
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
    stream_destinations::configuration(db, ctx, input, &mut doc, observed)?;
    if let Some(target) = doc["DestinationConfig"]["OnFailure"]["Destination"]
        .as_str()
        .and_then(|v| v.strip_prefix("kafka://"))
    {
        validate_topic(target)?;
        if doc["Topics"][0] == target {
            return Err(invalid(
                "Kafka destination must differ from the source topic",
            ));
        }
        if !doc["ProvisionedPollerConfig"].is_object() {
            return Err(invalid(
                "Kafka topic destinations require provisioned pollers",
            ));
        }
    }
    let local;
    let source = if let Some(source) = observed.filter(|v| v["Brokers"].is_array()) {
        source
    } else {
        local = cluster(db, ctx, required(&doc, "EventSourceArn")?)?;
        &local
    };
    let brokers = source["Brokers"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid MSK source brokers"))?;
    auth::validate(
        ctx,
        &doc,
        brokers,
        auth::remote(db, id, &doc, previous, discovery)?,
    )?;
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
    if input.get("ProvisionedPollerConfig").is_some() {
        let config = &doc["ProvisionedPollerConfig"];
        if let Some(group) = config["PollerGroupName"].as_str() {
            let vpc = source["VpcId"]
                .as_str()
                .ok_or_else(|| invalid("Missing MSK source VPC for poller group"))?;
            let pool = format!("{}:{}:{vpc}:{group}", ctx.account, ctx.region);
            let (members, total): (i64,i64) = db.query_row(
                "SELECT count(*),coalesce(sum(json_extract(document,'$.ProvisionedPollerConfig.MaximumPollers')),0)
                 FROM lambda_kafka_groups g JOIN lambda_mappings m ON m.id=g.mapping
                 WHERE g.pool=?1 AND g.mapping<>?2",
                params![pool,id], |r| Ok((r.get(0)?,r.get(1)?)))?;
            if members >= 100
                || total + config["MaximumPollers"].as_i64().expect("poller limit") > 2000
            {
                return Err(invalid(
                    "A poller group supports at most 100 mappings and 2000 maximum pollers",
                ));
            }
            db.execute(
                "INSERT INTO lambda_kafka_groups(mapping,pool) VALUES(?1,?2)
                        ON CONFLICT(mapping) DO UPDATE SET pool=excluded.pool,demand=0",
                params![id, pool],
            )?;
        } else {
            db.execute("DELETE FROM lambda_kafka_groups WHERE mapping=?1", [id])?;
        }
    }
    doc["FunctionArn"] = function["FunctionArn"].clone();
    doc["LastModified"] = json!(now());
    doc["StateTransitionReason"] = json!("USER_INITIATED");
    Ok((doc, name, version))
}
pub(super) fn configure(
    db: &Connection,
    id: &str,
    input: &Value,
    document: &Value,
    previous: Option<&Value>,
    observed: Option<&Value>,
    discovery: bool,
) -> Result<(), Error> {
    let remote = observed.is_some_and(|v| v["Brokers"].is_array());
    let destination = input["DestinationConfig"]["OnFailure"]["Destination"]
        .as_str()
        .map(|arn| observed.is_some_and(|v| v["Destination"] == arn));
    let window = input["MaximumBatchingWindowInSeconds"].as_f64();
    let secret = auth::remote(db, id, document, previous, discovery)?;
    db.execute("INSERT INTO lambda_kafka_sources(mapping,window,remote_source,remote_secret,remote_destination) VALUES(?1,?2,?4,?5,COALESCE(?6,0)) ON CONFLICT(mapping) DO UPDATE SET window=COALESCE(?3,window),remote_secret=excluded.remote_secret,remote_destination=COALESCE(?6,remote_destination)",params![id,window.unwrap_or(0.5),window,remote,secret,destination])?;
    Ok(())
}

async fn source(
    store: &Store,
    ctx: &Context,
    id: &str,
    doc: &Value,
    runtimes: &Runtimes,
) -> Result<Value, Error> {
    let arn = required(doc, "EventSourceArn")?;
    let remote: bool = store.lock()?.query_row(
        "SELECT remote_source FROM lambda_kafka_sources WHERE mapping=?1",
        [id],
        |r| r.get(0),
    )?;
    if !remote {
        return cluster(&*store.lock()?, ctx, arn);
    }
    #[cfg(feature = "discovery")]
    {
        discovered::read(ctx, arn, runtimes.services.as_ref()).await
    }
    #[cfg(not(feature = "discovery"))]
    {
        let _ = runtimes;
        Err(Error::unsupported(
            "Independent MSK sources require discovery",
        ))
    }
}
