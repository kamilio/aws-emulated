use super::{
    App, Broker, Context, Error, bad, cluster, missing, required, runtime_error, wire::request,
};
use axum::http::StatusCode;
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use kafka_protocol::{messages::*, protocol::StrBytes};
use serde_json::{Value, json};
use std::time::Duration;

fn check(code: i16, message: Option<&str>) -> Result<(), Error> {
    if code == 0 {
        return Ok(());
    }
    let (kind, status) = match code {
        3 => ("NotFoundException", StatusCode::NOT_FOUND),
        7 => ("KafkaTimeoutException", StatusCode::CONFLICT),
        36 => ("TopicExistsException", StatusCode::CONFLICT),
        37 | 38 => ("BadRequestException", StatusCode::BAD_REQUEST),
        41 => ("NotControllerException", StatusCode::CONFLICT),
        29 => ("ForbiddenException", StatusCode::FORBIDDEN),
        _ => ("KafkaRequestException", StatusCode::BAD_REQUEST),
    };
    let mut error = Error::new(
        kind,
        message
            .map(str::to_owned)
            .unwrap_or_else(|| format!("Native Kafka error {code}")),
    );
    error.status = status;
    Err(error)
}
fn topic_name(input: &Value) -> Result<&str, Error> {
    let name = required(input, "topicName")?;
    if name.len() > 249
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(bad("Invalid Kafka topic name"));
    }
    Ok(name)
}
fn count(input: &Value, key: &str) -> Result<i32, Error> {
    input[key]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .filter(|n| *n > 0)
        .ok_or_else(|| bad(format!("{key} must be a positive integer")))
}
fn configs(input: &Value) -> Result<Vec<(StrBytes, Option<StrBytes>)>, Error> {
    let Some(value) = input.get("configs") else {
        return Ok(Vec::new());
    };
    let data = STANDARD
        .decode(
            value
                .as_str()
                .ok_or_else(|| bad("configs must be a Base64 string"))?,
        )
        .map_err(|_| bad("Invalid Base64 configs"))?;
    let decoded: Value =
        serde_json::from_slice(&data).map_err(|_| bad("configs must encode a JSON object"))?;
    let values = decoded
        .as_object()
        .ok_or_else(|| bad("configs must encode a JSON object"))?;
    values
        .iter()
        .map(|(key, value)| {
            // Redpanda silently ignores unknown and several Kafka-only settings
            // during creation. Accept only Kafka properties it actually implements.
            if !matches!(
                key.as_str(),
                "cleanup.policy"
                    | "compression.type"
                    | "delete.retention.ms"
                    | "max.compaction.lag.ms"
                    | "max.message.bytes"
                    | "message.timestamp.type"
                    | "message.timestamp.before.max.ms"
                    | "message.timestamp.after.max.ms"
                    | "min.cleanable.dirty.ratio"
                    | "min.compaction.lag.ms"
                    | "retention.bytes"
                    | "retention.ms"
                    | "segment.bytes"
                    | "segment.ms"
            ) {
                return Err(Error::new(
                    "KafkaRequestException",
                    format!("Unsupported native topic configuration: {key}"),
                ));
            }
            let value = if value.is_null() {
                None
            } else {
                Some(
                    value
                        .as_str()
                        .ok_or_else(|| bad("Configuration values must be strings or null"))?
                        .to_owned()
                        .into(),
                )
            };
            Ok((key.clone().into(), value))
        })
        .collect()
}
fn summary(arn: &str, topic: &metadata_response::MetadataResponseTopic) -> Value {
    let name = topic.name.as_ref().map(|n| n.as_str()).unwrap_or("");
    let replicas = topic
        .partitions
        .first()
        .map(|p| p.replica_nodes.len())
        .unwrap_or(0);
    let unsynced: usize = topic
        .partitions
        .iter()
        .map(|p| p.replica_nodes.len().saturating_sub(p.isr_nodes.len()))
        .sum();
    json!({"topicArn":format!("{}/{name}",arn.replacen(":cluster/",":topic/",1)),"topicName":name,"partitionCount":topic.partitions.len(),"replicationFactor":replicas,"outOfSyncReplicaCount":unsynced})
}
async fn describe_configs(brokers: &[Broker], node: usize, name: &str) -> Result<Value, Error> {
    let response = request(
        brokers,
        node,
        4,
        DescribeConfigsRequest::default().with_resources(vec![
            describe_configs_request::DescribeConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(name.to_owned().into())
                .with_configuration_keys(None),
        ]),
    )
    .await?;
    let resource = response
        .results
        .into_iter()
        .next()
        .ok_or_else(|| runtime_error("Missing native topic configuration"))?;
    check(
        resource.error_code,
        resource.error_message.as_ref().map(|s| s.as_str()),
    )?;
    let values: serde_json::Map<String, Value> = resource
        .configs
        .into_iter()
        .map(|config| {
            (
                config.name.to_string(),
                if config.is_sensitive {
                    Value::Null
                } else {
                    config
                        .value
                        .map(|s| json!(s.as_str()))
                        .unwrap_or(Value::Null)
                },
            )
        })
        .collect();
    Ok(Value::Object(values))
}
fn ready(topic: &metadata_response::MetadataResponseTopic) -> bool {
    topic.error_code == 0
        && !topic.partitions.is_empty()
        && topic
            .partitions
            .iter()
            .all(|p| p.error_code == 0 && p.leader_id.0 >= 0)
}

async fn wait_for_partitions(brokers: &[Broker], name: &str, count: usize) -> Result<(), Error> {
    // A controller acknowledgement can precede the other brokers' metadata updates.
    // New clients may bootstrap from any broker, so check each before returning.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let mut converged = true;
            for node in 0..brokers.len() {
                let response = request(
                    brokers,
                    node,
                    12,
                    MetadataRequest::default()
                        .with_topics(None)
                        .with_allow_auto_topic_creation(false),
                )
                .await?;
                let topic = response
                    .topics
                    .iter()
                    .find(|t| t.name.as_ref().is_some_and(|n| n.as_str() == name));
                converged &= if count == 0 {
                    topic.is_none()
                } else {
                    topic.is_some_and(|t| t.partitions.len() == count && ready(t))
                };
            }
            if converged {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| {
        let mut error = Error::new(
            "KafkaTimeoutException",
            "Native topic metadata has not converged",
        );
        error.status = StatusCode::CONFLICT;
        error
    })?
}

fn assignments(
    start: i32,
    end: i32,
    replicas: usize,
    nodes: usize,
) -> Result<Vec<Vec<BrokerId>>, Error> {
    if (end - start) as usize * (replicas * 4 + 16) > 100 * 1024 * 1024 {
        return Err(bad("Replica assignments exceed the native request limit"));
    }
    Ok((start..end)
        .map(|partition| {
            (0..replicas)
                .map(|replica| BrokerId(((partition as usize + replica) % nodes) as i32))
                .collect()
        })
        .collect())
}

pub(super) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[2] != "kafka"
        || !parts[5].starts_with("cluster/")
        || parts[5].split('/').count() != 3
    {
        return Err(bad("Invalid cluster ARN"));
    }
    let brokers: Vec<Broker> = {
        let db = app.store.lock()?;
        let info = cluster(&db, ctx, arn)?;
        if info["clusterType"] == "SERVERLESS" {
            return Err(Error::new(
                "ServerlessUnsupportedException",
                "Topic APIs are not supported on serverless clusters.",
            ));
        }
        if info["state"] != "ACTIVE" {
            return Err(bad("The cluster must be ACTIVE for topic operations"));
        }
        let saved: String = db.query_row(
            "SELECT brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |r| r.get(0),
        )?;
        serde_json::from_str(&saved)?
    };
    let name = if action == "ListTopics" {
        None
    } else {
        Some(topic_name(input)?)
    };
    // Native metadata is authoritative, including topics and changes made by Kafka clients.
    let metadata = request(
        &brokers,
        0,
        12,
        MetadataRequest::default()
            .with_topics(None)
            .with_allow_auto_topic_creation(false),
    )
    .await?;
    let controller = usize::try_from(metadata.controller_id.0)
        .ok()
        .filter(|id| *id < brokers.len())
        .ok_or_else(|| runtime_error("Native Kafka controller is unavailable"))?;
    if action == "ListTopics" {
        let limit = match input.get("maxResults") {
            None => 100,
            Some(value) => value
                .as_u64()
                .or_else(|| value.as_str()?.parse().ok())
                .filter(|n| (1..=100).contains(n))
                .ok_or_else(|| bad("maxResults must be between 1 and 100"))?
                as usize,
        };
        let filter = input
            .get("topicNameFilter")
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| bad("topicNameFilter must be a string"))
            })
            .transpose()?
            .unwrap_or("");
        let scope = json!([ctx.account, ctx.region, arn, filter]);
        let after = if let Some(token) = input.get("nextToken") {
            let invalid = || bad("Invalid nextToken for this topic list");
            let decoded = URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
            let cursor: Value = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
            if cursor["scope"] != scope {
                return Err(invalid());
            }
            cursor["after"].as_str().ok_or_else(invalid)?.to_owned()
        } else {
            String::new()
        };
        let mut topics = Vec::new();
        for topic in &metadata.topics {
            check(topic.error_code, None)?;
            if let Some(name) = &topic.name
                && name.as_str().starts_with(filter)
                && name.as_str() > after.as_str()
            {
                topics.push(summary(arn, topic));
            }
        }
        topics.sort_by(|a, b| a["topicName"].as_str().cmp(&b["topicName"].as_str()));
        let mut result = json!({});
        if topics.len() > limit {
            topics.truncate(limit);
            result["nextToken"] = json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(
                &json!({"scope":scope,"after":topics.last().expect("page")["topicName"]})
            )?));
        }
        result["topics"] = json!(topics);
        return Ok(result);
    }
    let name = name.expect("topic operation");
    let mut output = json!({"topicArn":format!("{}/{name}",arn.replacen(":cluster/",":topic/",1)),"topicName":name});
    if action == "CreateTopic" {
        let partitions = count(input, "partitionCount")?;
        let replicas = count(input, "replicationFactor")? as usize;
        if replicas > brokers.len() {
            return Err(bad(format!(
                "Replication factor: {replicas} larger than available brokers: {}.",
                brokers.len()
            )));
        }
        let configs = configs(input)?;
        let assignments = assignments(0, partitions, replicas, brokers.len())?
            .into_iter()
            .enumerate()
            .map(|(index, replicas)| {
                create_topics_request::CreatableReplicaAssignment::default()
                    .with_partition_index(index as i32)
                    .with_broker_ids(replicas)
            })
            .collect();
        let topic = create_topics_request::CreatableTopic::default()
            .with_name(TopicName(name.to_owned().into()))
            .with_num_partitions(-1)
            .with_replication_factor(-1)
            .with_assignments(assignments)
            .with_configs(
                configs
                    .into_iter()
                    .map(|(name, value)| {
                        create_topics_request::CreatableTopicConfig::default()
                            .with_name(name)
                            .with_value(value)
                    })
                    .collect(),
            );
        let response = request(
            &brokers,
            controller,
            7,
            CreateTopicsRequest::default()
                .with_timeout_ms(10000)
                .with_topics(vec![topic]),
        )
        .await?;
        let topic = response
            .topics
            .first()
            .ok_or_else(|| runtime_error("Missing native topic creation result"))?;
        check(
            topic.error_code,
            topic.error_message.as_ref().map(|s| s.as_str()),
        )?;
        wait_for_partitions(&brokers, name, partitions as usize).await?;
        output["status"] = json!("CREATING");
        return Ok(output);
    }
    let topic = metadata
        .topics
        .iter()
        .find(|t| t.name.as_ref().is_some_and(|n| n.as_str() == name))
        .ok_or_else(missing)?;
    check(topic.error_code, None)?;
    match action {
        "DescribeTopicPartitions" => {
            let limit = input
                .get("maxResults")
                .map(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
                .unwrap_or(Some(100))
                .filter(|n| (1..=100).contains(n))
                .ok_or_else(|| bad("maxResults must be between 1 and 100"))?
                as usize;
            let scope = json!([ctx.account, ctx.region, arn, name, "partitions"]);
            let after = if let Some(token) = input.get("nextToken") {
                let invalid = || bad("Invalid nextToken for this partition list");
                let decoded = URL_SAFE_NO_PAD
                    .decode(token.as_str().ok_or_else(invalid)?)
                    .map_err(|_| invalid())?;
                let cursor: Value = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
                if cursor["scope"] != scope {
                    return Err(invalid());
                }
                cursor["after"]
                    .as_i64()
                    .filter(|n| *n >= 0)
                    .ok_or_else(invalid)?
            } else {
                -1
            };
            let mut selected = topic
                .partitions
                .iter()
                .filter(|p| i64::from(p.partition_index) > after)
                .collect::<Vec<_>>();
            selected.sort_by_key(|p| p.partition_index);
            output = json!({});
            if selected.len() > limit {
                selected.truncate(limit);
                output["nextToken"] = json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(
                    &json!({"scope":scope,"after":selected.last().expect("page").partition_index})
                )?));
            }
            let partitions=selected.into_iter().map(|p| {
                check(p.error_code,None)?;
                Ok(json!({"partition":p.partition_index,"leader":p.leader_id.0,"replicas":p.replica_nodes.iter().map(|v|v.0).collect::<Vec<_>>(),"isr":p.isr_nodes.iter().map(|v|v.0).collect::<Vec<_>>()}))
            }).collect::<Result<Vec<_>,Error>>()?;
            output["partitions"] = json!(partitions);
        }
        "DescribeTopic" => {
            output = summary(arn, topic);
            output
                .as_object_mut()
                .expect("topic")
                .remove("outOfSyncReplicaCount");
            output["configs"] = json!(STANDARD.encode(serde_json::to_vec(
                &describe_configs(&brokers, controller, name).await?
            )?));
            output["status"] = json!(if ready(topic) { "ACTIVE" } else { "UPDATING" });
        }
        "DeleteTopic" => {
            let response = request(
                &brokers,
                controller,
                5,
                DeleteTopicsRequest::default()
                    .with_topic_names(vec![TopicName(name.to_owned().into())])
                    .with_timeout_ms(10000),
            )
            .await?;
            let result = response
                .responses
                .first()
                .ok_or_else(|| runtime_error("Missing native topic deletion result"))?;
            check(
                result.error_code,
                result.error_message.as_ref().map(|s| s.as_str()),
            )?;
            wait_for_partitions(&brokers, name, 0).await?;
            output["status"] = json!("DELETING");
        }
        "UpdateTopic" => {
            if input.get("configs").is_some() == input.get("partitionCount").is_some() {
                return Err(bad("Specify either configs or partitionCount to update"));
            }
            if input.get("configs").is_some() {
                let configs = configs(input)?;
                let resource = incremental_alter_configs_request::AlterConfigsResource::default()
                    .with_resource_type(2)
                    .with_resource_name(name.to_owned().into())
                    .with_configs(
                        configs
                            .into_iter()
                            .map(|(name, value)| {
                                incremental_alter_configs_request::AlterableConfig::default()
                                    .with_name(name)
                                    .with_config_operation(if value.is_some() { 0 } else { 1 })
                                    .with_value(value)
                            })
                            .collect(),
                    );
                let response = request(
                    &brokers,
                    controller,
                    1,
                    IncrementalAlterConfigsRequest::default().with_resources(vec![resource]),
                )
                .await?;
                let result = response
                    .responses
                    .first()
                    .ok_or_else(|| runtime_error("Missing native topic update result"))?;
                check(
                    result.error_code,
                    result.error_message.as_ref().map(|s| s.as_str()),
                )?;
            } else {
                let partitions = count(input, "partitionCount")?;
                let previous = topic.partitions.len() as i32;
                if partitions <= previous {
                    return Err(bad(
                        "partitionCount must exceed the current partition count",
                    ));
                }
                let topic = create_partitions_request::CreatePartitionsTopic::default()
                    .with_name(TopicName(name.to_owned().into()))
                    .with_count(partitions)
                    .with_assignments(None);
                let response = request(
                    &brokers,
                    controller,
                    3,
                    CreatePartitionsRequest::default()
                        .with_timeout_ms(10000)
                        .with_topics(vec![topic]),
                )
                .await?;
                let result = response
                    .results
                    .first()
                    .ok_or_else(|| runtime_error("Missing native partition update result"))?;
                check(
                    result.error_code,
                    result.error_message.as_ref().map(|s| s.as_str()),
                )?;
                wait_for_partitions(&brokers, name, partitions as usize).await?;
            }
            output["status"] = json!("UPDATING");
        }
        _ => unreachable!("topic operation"),
    }
    Ok(output)
}
