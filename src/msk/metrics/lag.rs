//! Consumer offsets and group state read from the native Kafka control listener.
use super::*;
use kafka_protocol::{messages::*, protocol::Request};
use std::time::Duration;
use tokio::net::TcpStream;

async fn request<Q: Request>(
    brokers: &[Broker],
    node: usize,
    version: i16,
    value: Q,
) -> Result<Q::Response, Error> {
    let port = brokers
        .get(node)
        .and_then(|broker| broker.monitor)
        .ok_or_else(|| runtime_error("Missing broker monitoring listener"))?;
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut socket = TcpStream::connect(("127.0.0.1", port))
            .await
            .map_err(runtime_error)?;
        aws_mock::kafka_wire::exchange(&mut socket, "aws-emulated-msk-monitor", version, value)
            .await
    })
    .await
    .map_err(runtime_error)?
}

fn eligible(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 1024
        && name.is_ascii()
        && !name.contains(':')
        && !name.chars().any(char::is_control)
}
fn estimate(previous: &Value, topic_id: &str, committed: i64, lag: i64, time: f64) -> Option<f64> {
    if lag == 0 {
        return Some(0.0);
    }
    if previous["topicId"] != topic_id {
        return None;
    }
    let elapsed = time - previous["time"].as_f64()?;
    let progress = committed.checked_sub(previous["offset"].as_i64()?)?;
    (elapsed > 0.0 && progress > 0).then(|| lag as f64 * elapsed / progress as f64)
}

pub(super) async fn collect(
    brokers: &[Broker],
    cluster: &str,
    level: &str,
    previous: &Value,
) -> Result<(Vec<Value>, Value), Error> {
    let mut groups = BTreeMap::new();
    for node in 0..brokers.len() {
        let response = request(brokers, node, 4, ListGroupsRequest::default()).await?;
        if response.error_code != 0 {
            return Err(runtime_error(format!(
                "Kafka ListGroups returned {}",
                response.error_code
            )));
        }
        for group in response.groups {
            if eligible(group.group_id.as_str())
                && matches!(group.group_state.as_str(), "Stable" | "Empty")
            {
                groups.insert(group.group_id.to_string(), node);
            }
        }
    }
    if groups.is_empty() {
        return Ok((Vec::new(), json!({})));
    }
    let metadata = request(
        brokers,
        0,
        12,
        MetadataRequest::default()
            .with_topics(None)
            .with_allow_auto_topic_creation(false),
    )
    .await?;
    let mut requests: BTreeMap<
        usize,
        BTreeMap<String, Vec<list_offsets_request::ListOffsetsPartition>>,
    > = BTreeMap::new();
    let mut identities = BTreeMap::new();
    for topic in metadata.topics {
        if topic.error_code != 0 {
            continue;
        }
        let Some(name) = topic.name else { continue };
        identities.insert(name.to_string(), topic.topic_id.to_string());
        for partition in topic.partitions {
            let Ok(node) = usize::try_from(partition.leader_id.0) else {
                continue;
            };
            if partition.error_code != 0 || node >= brokers.len() {
                continue;
            }
            requests
                .entry(node)
                .or_default()
                .entry(name.to_string())
                .or_default()
                .push(
                    list_offsets_request::ListOffsetsPartition::default()
                        .with_partition_index(partition.partition_index)
                        .with_current_leader_epoch(partition.leader_epoch)
                        .with_timestamp(-1),
                );
        }
    }
    let mut ends = BTreeMap::new();
    for (node, topics) in requests {
        let request_body = ListOffsetsRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_isolation_level(0)
            .with_topics(
                topics
                    .into_iter()
                    .map(|(topic, partitions)| {
                        list_offsets_request::ListOffsetsTopic::default()
                            .with_name(TopicName(topic.into()))
                            .with_partitions(partitions)
                    })
                    .collect(),
            );
        let response = request(brokers, node, 4, request_body).await?;
        for topic in response.topics {
            for partition in topic.partitions {
                if partition.error_code == 0 && partition.offset >= 0 {
                    ends.insert(
                        (topic.name.to_string(), partition.partition_index),
                        partition.offset,
                    );
                }
            }
        }
    }
    let mut data = Vec::new();
    let mut checkpoint = serde_json::Map::new();
    for (group, node) in groups {
        let offsets = request(
            brokers,
            node,
            5,
            OffsetFetchRequest::default()
                .with_group_id(GroupId(group.clone().into()))
                .with_topics(None),
        )
        .await?;
        if offsets.error_code != 0 {
            continue;
        }
        // Recheck after reading offsets: rebalancing and disappearing groups must not emit zero lag.
        let described = request(
            brokers,
            node,
            5,
            DescribeGroupsRequest::default().with_groups(vec![GroupId(group.clone().into())]),
        )
        .await?;
        if !described.groups.iter().any(|value| {
            value.group_id.as_str() == group
                && value.error_code == 0
                && matches!(value.group_state.as_str(), "Stable" | "Empty")
        }) {
            continue;
        }
        let time = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        for topic in offsets.topics {
            let Some(topic_id) = identities.get(topic.name.as_str()) else {
                continue;
            };
            let mut values = Vec::new();
            let mut valid = true;
            for partition in topic.partitions {
                if partition.error_code != 0 {
                    valid = false;
                    break;
                }
                if partition.committed_offset < 0 {
                    continue;
                }
                let Some(end) = ends.get(&(topic.name.to_string(), partition.partition_index))
                else {
                    valid = false;
                    break;
                };
                let lag = end.saturating_sub(partition.committed_offset).max(0);
                let key =
                    json!([group, topic.name.as_str(), partition.partition_index]).to_string();
                let seconds = estimate(
                    &previous[&key],
                    topic_id,
                    partition.committed_offset,
                    lag,
                    time,
                );
                values.push((
                    partition.partition_index,
                    lag,
                    seconds,
                    key,
                    partition.committed_offset,
                ));
            }
            if !valid || values.is_empty() {
                continue;
            }
            let dimensions = json!([{"Name":"Cluster Name","Value":cluster},{"Name":"Consumer Group","Value":group},{"Name":"Topic","Value":topic.name.as_str()}]);
            data.push(datum(
                "SumOffsetLag",
                "Count",
                values.iter().map(|v| v.1 as f64).sum(),
                &dimensions,
            ));
            data.push(datum(
                "MaxOffsetLag",
                "Count",
                values.iter().map(|v| v.1).max().expect("partitions") as f64,
                &dimensions,
            ));
            if values.iter().all(|v| v.2.is_some()) {
                data.push(datum(
                    "EstimatedMaxTimeLag",
                    "Seconds",
                    values.iter().filter_map(|v| v.2).fold(0.0, f64::max),
                    &dimensions,
                ));
            }
            for (partition, lag, seconds, key, committed) in values {
                checkpoint.insert(
                    key,
                    json!({"topicId":topic_id,"offset":committed,"time":time}),
                );
                if level == "PER_TOPIC_PER_PARTITION" {
                    let dimensions = json!([{"Name":"Consumer Group","Value":group},{"Name":"Topic","Value":topic.name.as_str()},{"Name":"Partition","Value":partition.to_string()}]);
                    data.push(datum("OffsetLag", "Count", lag as f64, &dimensions));
                    if let Some(seconds) = seconds {
                        data.push(datum("EstimatedTimeLag", "Seconds", seconds, &dimensions));
                    }
                }
            }
        }
    }
    Ok((data, Value::Object(checkpoint)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn names_and_estimates_obey_committed_progress() {
        assert!(eligible("group.with,quotes\"and\\slashes"));
        for name in ["", "group:colon", "λ", "line\nfeed"] {
            assert!(!eligible(name));
        }
        let previous = json!({"topicId":"id","offset":10,"time":100.0});
        assert_eq!(estimate(&previous, "id", 20, 30, 110.0), Some(30.0));
        assert_eq!(estimate(&previous, "id", 10, 30, 110.0), None);
        assert_eq!(estimate(&previous, "id", 9, 30, 110.0), None);
        assert_eq!(estimate(&previous, "new-topic", 20, 30, 110.0), None);
        assert_eq!(estimate(&previous, "id", 20, 30, 99.0), None);
        assert_eq!(estimate(&Value::Null, "id", 0, 0, 100.0), Some(0.0));
    }
}
