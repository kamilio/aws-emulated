use super::{Error, Request};
use axum::http::{Method, Uri};
use serde_json::json;

pub(super) fn request(method: &Method, uri: &Uri, body: &[u8]) -> Result<Option<Request>, Error> {
    let parts = uri
        .path()
        .split('/')
        .filter(|p| !p.is_empty())
        .map(|p| {
            percent_encoding::percent_decode_str(p)
                .decode_utf8()
                .map(|v| v.into_owned())
                .map_err(|_| Error::new("BadRequestException", "Invalid path encoding"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let p = parts.iter().map(String::as_str).collect::<Vec<_>>();
    let mut input = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body)?
    };
    if !input.is_object() {
        return Err(Error::new(
            "BadRequestException",
            "Request must be a JSON object",
        ));
    }
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        if key == "tagKeys" {
            input
                .as_object_mut()
                .expect("object")
                .entry("tagKeys")
                .or_insert(json!([]))
                .as_array_mut()
                .ok_or_else(|| Error::new("BadRequestException", "tagKeys must be a list"))?
                .push(json!(value));
        } else {
            input[key.as_ref()] = json!(value);
        }
    }
    let action = match (method.as_str(), p.as_slice()) {
        ("POST", ["replication", "v1", "replicators"]) => "CreateReplicator",
        ("GET", ["replication", "v1", "replicators"]) => "ListReplicators",
        (method @ ("GET" | "DELETE"), ["replication", "v1", "replicators", arn]) => {
            input["replicatorArn"] = json!(arn);
            if method == "GET" {
                "DescribeReplicator"
            } else {
                "DeleteReplicator"
            }
        }
        ("PUT", ["replication", "v1", "replicators", arn, "replication-info"]) => {
            input["replicatorArn"] = json!(arn);
            "UpdateReplicationInfo"
        }
        ("GET", ["v1", "compatible-kafka-versions"]) => "GetCompatibleKafkaVersions",
        (method @ ("GET" | "POST"), ["v1", "clusters", arn, "channels"]) => {
            input["clusterArn"] = json!(arn);
            if method == "GET" {
                "ListChannels"
            } else {
                "CreateChannel"
            }
        }
        (method @ ("GET" | "PUT" | "DELETE"), ["v1", "clusters", arn, "channels", channel]) => {
            input["clusterArn"] = json!(arn);
            input["channelArn"] = json!(channel);
            match method {
                "GET" => "DescribeChannel",
                "PUT" => "UpdateChannel",
                _ => "DeleteChannel",
            }
        }
        ("GET", ["v1", "clusters", arn, "topics", topic, "partitions"]) => {
            input["clusterArn"] = json!(arn);
            input["topicName"] = json!(topic);
            "DescribeTopicPartitions"
        }
        (
            "PUT",
            [
                "v1",
                "clusters",
                arn,
                operation @ ("version" | "rebalancing"),
            ],
        ) => {
            input["clusterArn"] = json!(arn);
            if *operation == "version" {
                "UpdateClusterKafkaVersion"
            } else {
                "UpdateRebalancing"
            }
        }
        ("POST", ["api", "v2", "clusters"]) => "CreateClusterV2",
        ("GET", ["api", "v2", "clusters"]) => "ListClustersV2",
        ("GET", ["api", "v2", "clusters", arn]) => {
            input["clusterArn"] = json!(arn);
            "DescribeClusterV2"
        }
        ("POST", ["v1", "clusters"]) => "CreateCluster",
        ("GET", ["v1", "clusters"]) => "ListClusters",
        ("GET", ["v1", "clusters", arn]) => {
            input["clusterArn"] = json!(arn);
            "DescribeCluster"
        }
        ("DELETE", ["v1", "clusters", arn]) => {
            input["clusterArn"] = json!(arn);
            "DeleteCluster"
        }
        (method @ ("GET" | "PUT" | "DELETE"), ["v1", "clusters", arn, "policy"]) => {
            input["clusterArn"] = json!(arn);
            match method {
                "GET" => "GetClusterPolicy",
                "PUT" => "PutClusterPolicy",
                _ => "DeleteClusterPolicy",
            }
        }
        ("GET", ["v1", "clusters", arn, "bootstrap-brokers"]) => {
            input["clusterArn"] = json!(arn);
            "GetBootstrapBrokers"
        }
        (method @ ("GET" | "POST"), ["v1", "clusters", arn, "topics"]) => {
            input["clusterArn"] = json!(arn);
            if method == "GET" {
                "ListTopics"
            } else {
                "CreateTopic"
            }
        }
        (method @ ("GET" | "PUT" | "DELETE"), ["v1", "clusters", arn, "topics", name]) => {
            input["clusterArn"] = json!(arn);
            input["topicName"] = json!(name);
            match method {
                "GET" => "DescribeTopic",
                "PUT" => "UpdateTopic",
                _ => "DeleteTopic",
            }
        }
        ("GET", ["v1", "clusters", arn, "nodes"]) => {
            input["clusterArn"] = json!(arn);
            "ListNodes"
        }
        ("POST", ["v1", "clusters", arn, "scram-secrets"]) => {
            input["clusterArn"] = json!(arn);
            "BatchAssociateScramSecret"
        }
        ("PATCH", ["v1", "clusters", arn, "scram-secrets"]) => {
            input["clusterArn"] = json!(arn);
            "BatchDisassociateScramSecret"
        }
        ("GET", ["v1", "clusters", arn, "scram-secrets"]) => {
            input["clusterArn"] = json!(arn);
            "ListScramSecrets"
        }
        ("PUT", ["v1", "clusters", arn, "nodes", "storage"]) => {
            input["clusterArn"] = json!(arn);
            "UpdateBrokerStorage"
        }
        ("PUT", ["v1", "clusters", arn, "storage"]) => {
            input["clusterArn"] = json!(arn);
            "UpdateStorage"
        }
        ("PUT", ["v1", "clusters", arn, "reboot-broker"]) => {
            input["clusterArn"] = json!(arn);
            "RebootBroker"
        }
        ("PUT", ["v1", "clusters", arn, "nodes", "type"]) => {
            input["clusterArn"] = json!(arn);
            "UpdateBrokerType"
        }
        ("PUT", ["v1", "clusters", arn, "nodes", "count"]) => {
            input["clusterArn"] = json!(arn);
            "UpdateBrokerCount"
        }
        ("PATCH", ["v1", "clusters", arn, "security"]) => {
            input["clusterArn"] = json!(arn);
            "UpdateSecurity"
        }
        ("PUT", ["v1", "clusters", arn, "monitoring"]) => {
            input["clusterArn"] = json!(arn);
            "UpdateMonitoring"
        }
        ("PUT", ["v1", "clusters", arn, "configuration"]) => {
            input["clusterArn"] = json!(arn);
            "UpdateClusterConfiguration"
        }
        ("GET", ["v1", "operations", arn]) => {
            input["clusterOperationArn"] = json!(arn);
            "DescribeClusterOperation"
        }
        ("GET", ["api", "v2", "operations", arn]) => {
            input["clusterOperationArn"] = json!(arn);
            "DescribeClusterOperationV2"
        }
        ("GET", ["v1", "clusters", arn, "operations"]) => {
            input["clusterArn"] = json!(arn);
            "ListClusterOperations"
        }
        ("GET", ["api", "v2", "clusters", arn, "operations"]) => {
            input["clusterArn"] = json!(arn);
            "ListClusterOperationsV2"
        }
        ("POST", ["v1", "configurations"]) => "CreateConfiguration",
        ("GET", ["v1", "configurations"]) => "ListConfigurations",
        ("GET", ["v1", "configurations", arn]) => {
            input["arn"] = json!(arn);
            "DescribeConfiguration"
        }
        ("PUT", ["v1", "configurations", arn]) => {
            input["arn"] = json!(arn);
            "UpdateConfiguration"
        }
        ("DELETE", ["v1", "configurations", arn]) => {
            input["arn"] = json!(arn);
            "DeleteConfiguration"
        }
        ("GET", ["v1", "configurations", arn, "revisions", revision]) => {
            input["arn"] = json!(arn);
            input["revision"] = json!(revision);
            "DescribeConfigurationRevision"
        }
        ("GET", ["v1", "configurations", arn, "revisions"]) => {
            input["arn"] = json!(arn);
            "ListConfigurationRevisions"
        }
        ("GET", ["v1", "tags", arn]) => {
            input["resourceArn"] = json!(arn);
            "ListTagsForResource"
        }
        ("POST", ["v1", "tags", arn]) => {
            input["resourceArn"] = json!(arn);
            "TagResource"
        }
        ("DELETE", ["v1", "tags", arn]) => {
            input["resourceArn"] = json!(arn);
            "UntagResource"
        }
        ("GET", ["v1", "kafka-versions"]) => "ListKafkaVersions",
        _ => return Ok(None),
    };
    Ok(Some(Request {
        service: "kafka".into(),
        action: action.into(),
        input,
        query: false,
        #[cfg(feature = "cloudwatch")]
        cbor: false,
    }))
}
