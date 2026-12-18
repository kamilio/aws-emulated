use super::exchange;
use crate::Error;
use kafka_protocol::{messages::*, protocol::Request};
use std::time::Duration;
use tokio::net::TcpStream;

pub(crate) struct Client<'a> {
    pub ports: &'a [u16],
    pub credentials: Option<(String, String)>,
}

fn failure(error: impl std::fmt::Display) -> Error {
    Error::new("KafkaOperationFailed", format!("Kafka: {error}"))
}
fn check(code: i16) -> Result<(), Error> {
    if code == 0 {
        Ok(())
    } else {
        Err(failure(format!(
            "broker error {code}: {:?}",
            kafka_protocol::ResponseError::try_from_code(code)
        )))
    }
}
impl Client<'_> {
    fn port(&self, node: BrokerId) -> Result<u16, Error> {
        usize::try_from(node.0)
            .ok()
            .and_then(|index| self.ports.get(index).copied())
            .ok_or_else(|| failure("Unknown broker ID"))
    }
    async fn request<Q: Request>(
        &self,
        node: BrokerId,
        version: i16,
        value: Q,
    ) -> Result<Q::Response, Error> {
        let port = self.port(node)?;
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut socket = TcpStream::connect(("127.0.0.1", port))
                .await
                .map_err(failure)?;
            if let Some((username, password)) = &self.credentials {
                #[cfg(any(feature = "msk", feature = "lambda"))]
                super::scram::authenticate(&mut socket, username, password).await?;
                #[cfg(not(any(feature = "msk", feature = "lambda")))]
                {
                    let _ = (username, password);
                    return Err(failure("SCRAM requires the MSK module"));
                }
            }
            exchange(&mut socket, "aws-emulated", version, value).await
        })
        .await
        .map_err(|_| failure("Request timed out"))?
    }

    #[cfg(any(feature="lambda", feature="firehose"))]
    pub(crate) async fn metadata(
        &self,
        topic: &str,
    ) -> Result<metadata_response::MetadataResponseTopic, Error> {
        self.metadata_optional(topic)
            .await?
            .ok_or_else(|| failure("Topic does not exist"))
    }
    pub(crate) async fn metadata_optional(
        &self,
        topic: &str,
    ) -> Result<Option<metadata_response::MetadataResponseTopic>, Error> {
        let mut last = None;
        for (index, _) in self.ports.iter().enumerate() {
            let value = MetadataRequest::default()
                .with_topics(Some(vec![
                    metadata_request::MetadataRequestTopic::default()
                        .with_name(Some(TopicName(topic.to_owned().into()))),
                ]))
                .with_allow_auto_topic_creation(false);
            match self.request(BrokerId(index as i32), 12, value).await {
                Ok(response) => {
                    let topic = response
                        .topics
                        .into_iter()
                        .find(|v| v.name.as_ref().is_some_and(|v| v.as_str() == topic))
                        .ok_or_else(|| failure("Topic missing from metadata"))?;
                    if topic.error_code == 3 {
                        return Ok(None);
                    }
                    check(topic.error_code)?;
                    for partition in &topic.partitions {
                        check(partition.error_code)?;
                    }
                    if topic.topic_id.is_nil() {
                        return Err(failure("Broker did not provide a topic ID"));
                    }
                    return Ok(Some(topic));
                }
                Err(error) => last = Some(error),
            }
        }
        Err(last.unwrap_or_else(|| failure("No brokers available")))
    }
    async fn coordinator(&self, group: &str) -> Result<BrokerId, Error> {
        let mut last = None;
        for (index, _) in self.ports.iter().enumerate() {
            match self
                .request(
                    BrokerId(index as i32),
                    1,
                    FindCoordinatorRequest::default()
                        .with_key(group.to_owned().into())
                        .with_key_type(0),
                )
                .await
            {
                Ok(response) => {
                    check(response.error_code)?;
                    return Ok(response.node_id);
                }
                Err(error) => last = Some(error),
            }
        }
        Err(last.unwrap_or_else(|| failure("No group coordinator available")))
    }
    #[cfg(any(feature = "lambda", feature = "msk"))]
    pub(crate) async fn committed(
        &self,
        group: &str,
        topic: &str,
        partition: i32,
    ) -> Result<i64, Error> {
        self.committed_offsets(group, topic, vec![partition]).await?
            .remove(&partition)
            .ok_or_else(|| failure("Partition missing from offset response"))
    }

    #[cfg(any(feature = "lambda", feature = "msk"))]
    pub(crate) async fn committed_offsets(
        &self,
        group: &str,
        topic: &str,
        partitions: Vec<i32>,
    ) -> Result<std::collections::BTreeMap<i32, i64>, Error> {
        let node = self.coordinator(group).await?;
        let value = OffsetFetchRequest::default()
            .with_group_id(GroupId(group.to_owned().into()))
            .with_topics(Some(vec![
                offset_fetch_request::OffsetFetchRequestTopic::default()
                    .with_name(TopicName(topic.to_owned().into()))
                    .with_partition_indexes(partitions),
            ]));
        let response = self.request(node, 5, value).await?;
        check(response.error_code)?;
        let topic = response
            .topics
            .into_iter()
            .find(|v| v.name.as_str() == topic)
            .ok_or_else(|| failure("Topic missing from offset response"))?;
        topic.partitions.into_iter().map(|partition| {
            check(partition.error_code)?;
            Ok((partition.partition_index, partition.committed_offset))
        }).collect()
    }
    pub(crate) async fn offset(
        &self,
        topic: &str,
        partition: &metadata_response::MetadataResponsePartition,
        timestamp: i64,
    ) -> Result<i64, Error> {
        let value = ListOffsetsRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_isolation_level(1)
            .with_topics(vec![
                list_offsets_request::ListOffsetsTopic::default()
                    .with_name(TopicName(topic.to_owned().into()))
                    .with_partitions(vec![
                        list_offsets_request::ListOffsetsPartition::default()
                            .with_partition_index(partition.partition_index)
                            .with_current_leader_epoch(partition.leader_epoch)
                            .with_timestamp(timestamp),
                    ]),
            ]);
        let response = self.request(partition.leader_id, 4, value).await?;
        let topic = response
            .topics
            .into_iter()
            .find(|v| v.name.as_str() == topic)
            .ok_or_else(|| failure("Topic missing from list-offset response"))?;
        let result = topic
            .partitions
            .into_iter()
            .find(|v| v.partition_index == partition.partition_index)
            .ok_or_else(|| failure("Partition missing from list-offset response"))?;
        check(result.error_code)?;
        Ok(result.offset)
    }
    pub(crate) async fn fetch(
        &self,
        topic: &str,
        partition: &metadata_response::MetadataResponsePartition,
        offset: i64,
    ) -> Result<fetch_response::PartitionData, Error> {
        let value = FetchRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_max_wait_ms(100)
            .with_min_bytes(1)
            .with_max_bytes(8 * 1024 * 1024)
            .with_isolation_level(1)
            .with_session_id(0)
            .with_session_epoch(-1)
            .with_topics(vec![
                fetch_request::FetchTopic::default()
                    .with_topic(TopicName(topic.to_owned().into()))
                    .with_partitions(vec![
                        fetch_request::FetchPartition::default()
                            .with_partition(partition.partition_index)
                            .with_current_leader_epoch(partition.leader_epoch)
                            .with_fetch_offset(offset)
                            .with_partition_max_bytes(8 * 1024 * 1024),
                    ]),
            ]);
        let response = self.request(partition.leader_id, 11, value).await?;
        check(response.error_code)?;
        let topic = response
            .responses
            .into_iter()
            .find(|v| v.topic.as_str() == topic)
            .ok_or_else(|| failure("Topic missing from fetch response"))?;
        let result = topic
            .partitions
            .into_iter()
            .find(|v| v.partition_index == partition.partition_index)
            .ok_or_else(|| failure("Partition missing from fetch response"))?;
        check(result.error_code)?;
        Ok(result)
    }
    pub(crate) async fn commit(
        &self,
        group: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<(), Error> {
        let node = self.coordinator(group).await?;
        let value = OffsetCommitRequest::default()
            .with_group_id(GroupId(group.to_owned().into()))
            .with_generation_id_or_member_epoch(-1)
            .with_topics(vec![
                offset_commit_request::OffsetCommitRequestTopic::default()
                    .with_name(TopicName(topic.to_owned().into()))
                    .with_partitions(vec![
                        offset_commit_request::OffsetCommitRequestPartition::default()
                            .with_partition_index(partition)
                            .with_committed_offset(offset),
                    ]),
            ]);
        let response = self.request(node, 7, value).await?;
        let topic = response
            .topics
            .into_iter()
            .find(|v| v.name.as_str() == topic)
            .ok_or_else(|| failure("Topic missing from commit response"))?;
        let result = topic
            .partitions
            .into_iter()
            .find(|v| v.partition_index == partition)
            .ok_or_else(|| failure("Partition missing from commit response"))?;
        check(result.error_code)
    }
}
