use super::{App, Broker, Context, Error, runtime_error};
mod lag;
use rusqlite::params;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
};

fn allocated(path: &Path) -> Result<u64, Error> {
    let mut total = 0u64;
    for entry in fs::read_dir(path).map_err(runtime_error)? {
        let entry = entry.map_err(runtime_error)?;
        let kind = entry.file_type().map_err(runtime_error)?;
        let used = if kind.is_dir() {
            allocated(&entry.path())?
        } else if kind.is_file() {
            entry
                .metadata()
                .map_err(runtime_error)?
                .blocks()
                .saturating_mul(512)
        } else {
            0
        };
        total = total.saturating_add(used);
    }
    Ok(total)
}

struct Sample {
    name: String,
    labels: BTreeMap<String, String>,
    value: f64,
}

// Redpanda's text exposition uses Prometheus quoted labels (JSON-compatible escapes).
fn parse(text: &str) -> Result<Vec<Sample>, Error> {
    let mut samples = Vec::new();
    for line in text
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let (name, labels, value) = if let Some((name, rest)) = line.split_once('{') {
            let (labels, value) = rest
                .rsplit_once('}')
                .ok_or_else(|| runtime_error("Invalid broker metric labels"))?;
            (name, labels, value)
        } else {
            let (name, value) = line
                .split_once(' ')
                .ok_or_else(|| runtime_error("Invalid broker metric"))?;
            (name, "", value)
        };
        let value = value
            .trim()
            .split_whitespace()
            .next()
            .unwrap_or("")
            .parse::<f64>()
            .map_err(runtime_error)?;
        if !value.is_finite() {
            continue;
        }
        let mut rest = labels;
        let mut labels = BTreeMap::new();
        while !rest.is_empty() {
            let (key, quoted) = rest
                .split_once('=')
                .ok_or_else(|| runtime_error("Invalid broker metric label"))?;
            let mut string = serde_json::Deserializer::from_str(quoted).into_iter::<String>();
            let value = string
                .next()
                .ok_or_else(|| runtime_error("Missing broker metric label"))??;
            labels.insert(key.to_owned(), value);
            rest = &quoted[string.byte_offset()..];
            if !rest.is_empty() {
                rest = rest
                    .strip_prefix(',')
                    .ok_or_else(|| runtime_error("Invalid broker metric label separator"))?;
            }
        }
        samples.push(Sample {
            name: name.to_owned(),
            labels,
            value,
        });
    }
    Ok(samples)
}

fn datum(name: &str, unit: &str, value: f64, dimensions: &Value) -> Value {
    json!({"MetricName":name,"Unit":unit,"Value":value,"Dimensions":dimensions})
}
fn sum(samples: &[Sample], name: &str) -> f64 {
    samples
        .iter()
        .filter(|s| s.name == name)
        .map(|s| s.value)
        .sum()
}
fn label<'a>(sample: &'a Sample, key: &str) -> &'a str {
    sample
        .labels
        .get(key)
        .map(String::as_str)
        .unwrap_or_default()
}

fn broker_metrics(
    samples: &[Sample],
    previous: &Value,
    identity: &str,
    now: f64,
    dimensions: &Value,
    level: &str,
) -> (Vec<Value>, Value) {
    let mut result = Vec::new();
    let mut counters = serde_json::Map::new();
    let seconds = now - previous["time"].as_f64().unwrap_or(now);
    let baseline = previous["identity"] == identity && seconds > 0.0;
    let mut delta = |sample: &Sample| {
        let key = json!([sample.name, sample.labels]).to_string();
        counters.insert(key.clone(), json!(sample.value));
        if !baseline {
            return None;
        }
        previous["counters"][&key]
            .as_f64()
            .filter(|old| *old <= sample.value)
            .map(|old| sample.value - old)
    };
    for (source, target, unit) in [
        ("vectorized_memory_allocated_memory", "MemoryUsed", "Bytes"),
        ("vectorized_memory_free_memory", "MemoryFree", "Bytes"),
        (
            "vectorized_kafka_rpc_active_connections",
            "ConnectionCount",
            "Count",
        ),
    ] {
        let mut value = sum(samples, source);
        if target == "ConnectionCount" {
            value += sum(samples, "vectorized_internal_rpc_active_connections");
        }
        result.push(datum(target, unit, value, dimensions));
    }
    let partitions: Vec<_> = samples
        .iter()
        .filter(|s| {
            s.name == "vectorized_cluster_partition_leader" && label(s, "namespace") == "kafka"
        })
        .collect();
    result.push(datum(
        "PartitionCount",
        "Count",
        partitions.len() as f64,
        dimensions,
    ));
    result.push(datum(
        "LeaderCount",
        "Count",
        partitions.iter().map(|s| s.value).sum(),
        dimensions,
    ));
    let under = samples
        .iter()
        .filter(|s| {
            s.name == "vectorized_cluster_partition_under_replicated_replicas"
                && label(s, "namespace") == "kafka"
                && s.value > 0.0
        })
        .count();
    result.push(datum(
        "UnderReplicatedPartitions",
        "Count",
        under as f64,
        dimensions,
    ));

    for (source, target, unit) in [
        (
            "vectorized_cluster_partition_bytes_produced_total",
            "BytesInPerSec",
            "Bytes/Second",
        ),
        (
            "vectorized_cluster_partition_bytes_fetched_total",
            "BytesOutPerSec",
            "Bytes/Second",
        ),
        (
            "vectorized_cluster_partition_records_produced",
            "MessagesInPerSec",
            "Count/Second",
        ),
    ] {
        let mut topics: BTreeMap<&str, f64> = BTreeMap::new();
        let mut active_topics = BTreeSet::new();
        for sample in samples
            .iter()
            .filter(|s| s.name == source && label(s, "namespace") == "kafka")
        {
            if sample.value > 0.0 {
                active_topics.insert(label(sample, "topic"));
            }
            if let Some(value) = delta(sample) {
                *topics.entry(label(sample, "topic")).or_default() += value / seconds;
            }
        }
        if !topics.is_empty() {
            result.push(datum(target, unit, topics.values().sum(), dimensions));
        }
        // AWS exposes per-topic byte rates at DEFAULT, and per-topic message rates at PER_TOPIC_PER_BROKER.
        if target != "MessagesInPerSec"
            || matches!(level, "PER_TOPIC_PER_BROKER" | "PER_TOPIC_PER_PARTITION")
        {
            for (topic, value) in topics {
                if target == "MessagesInPerSec" && !active_topics.contains(topic) {
                    continue;
                }
                let mut scoped = dimensions.clone();
                scoped
                    .as_array_mut()
                    .expect("dimensions")
                    .push(json!({"Name":"Topic","Value":topic}));
                result.push(datum(target, unit, value, &scoped));
            }
        }
    }
    for (source, target, unit) in [
        (
            "vectorized_reactor_aio_bytes_read",
            "VolumeReadBytes",
            "Bytes",
        ),
        (
            "vectorized_reactor_aio_bytes_write",
            "VolumeWriteBytes",
            "Bytes",
        ),
        ("vectorized_reactor_aio_reads", "VolumeReadOps", "Count"),
        ("vectorized_reactor_aio_writes", "VolumeWriteOps", "Count"),
    ] {
        let values: Vec<_> = samples
            .iter()
            .filter(|s| s.name == source)
            .filter_map(&mut delta)
            .collect();
        if level != "DEFAULT" && !values.is_empty() {
            result.push(datum(target, unit, values.iter().sum(), dimensions));
        }
    }
    let mut latency: BTreeMap<String, (f64, f64)> = BTreeMap::new();
    for sample in samples.iter().filter(|s| {
        matches!(
            s.name.as_str(),
            "vectorized_kafka_handler_latency_microseconds_sum"
                | "vectorized_kafka_handler_latency_microseconds_count"
        )
    }) {
        if let Some(value) = delta(sample) {
            let pair = latency
                .entry(label(sample, "handler").to_owned())
                .or_default();
            if sample.name.ends_with("_sum") {
                pair.0 += value;
            } else {
                pair.1 += value;
            }
        }
    }
    for (handler, target) in [
        ("produce", "ProduceTotalTimeMsMean"),
        ("fetch", "FetchConsumerTotalTimeMsMean"),
    ] {
        if (handler == "produce" || level != "DEFAULT")
            && let Some((total, count)) = latency.get(handler)
            && *count > 0.0
        {
            result.push(datum(
                target,
                "Milliseconds",
                total / count / 1000.0,
                dimensions,
            ));
        }
    }
    (
        result,
        json!({"identity":identity,"time":now,"counters":counters}),
    )
}

async fn tick(app: &App) -> Result<(), Error> {
    let slot = chrono::Utc::now().timestamp() / 60 * 60;
    let rows = {
        let db = app.store.lock()?;
        let mut stmt = db.prepare("SELECT c.account,c.region,c.arn,c.info,c.brokers,COALESCE(m.sample,'{}') FROM msk_clusters c LEFT JOIN msk_metric_checkpoints m ON m.cluster=c.arn WHERE json_extract(c.info,'$.state')='ACTIVE' AND COALESCE(json_extract(c.info,'$.clusterType'),'PROVISIONED')='PROVISIONED' AND COALESCE(m.slot,-1)<?1 AND (m.owner='remote' OR (?2 AND m.owner='local') OR m.owner IS NULL) ORDER BY c.arn")?;
        stmt.query_map(params![slot,cfg!(feature="cloudwatch")], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, arn, document, brokers, previous) in rows {
        let result = async {
            {
                let db = app.store.lock()?;
                if !aws_mock::msk_storage::bind_metric_owner(&db, &arn, app.services.is_some())? {
                    return Ok(());
                }
            }
            let info: Value = serde_json::from_str(&document)?;
            let brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
            let previous: Value = serde_json::from_str(&previous)?;
            let level = info["enhancedMonitoring"].as_str().unwrap_or("DEFAULT");
            let root = app.brokers.directory(&arn);
            let mut data = Vec::new();
            let mut checkpoints = Vec::new();
            let mut bytes = Vec::new();
            let mut topics = BTreeSet::new();
            let mut partitions = BTreeSet::new();
            let mut controllers = 0.0;
            let cluster_dimensions = json!([{"Name":"Cluster Name","Value":info["clusterName"]}]);
            for (id,broker) in brokers.iter().enumerate() {
                let pid = fs::read_to_string(root.join(id.to_string()).join("data/pid.lock")).map_err(runtime_error)?;
                let stat = fs::read_to_string(format!("/proc/{}/stat",pid.trim())).map_err(runtime_error)?;
                let started = stat.rsplit_once(") ").and_then(|(_,fields)| fields.split_whitespace().nth(19)).ok_or_else(|| runtime_error("Invalid broker process identity"))?;
                let identity = format!("{}:{started}",pid.trim());
                let response = app.brokers.http.get(format!("http://127.0.0.1:{}/metrics",broker.admin)).send().await.and_then(reqwest::Response::error_for_status).map_err(runtime_error)?;
                let samples = parse(&response.text().await.map_err(runtime_error)?)?;
                let time = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
                let dimensions = json!([{"Name":"Cluster Name","Value":info["clusterName"]},{"Name":"Broker ID","Value":id.to_string()}]);
                let (mut metrics,checkpoint) = broker_metrics(&samples,&previous["brokers"][id],&identity,time,&dimensions,level);
                data.append(&mut metrics);checkpoints.push(checkpoint);
                bytes.push(allocated(&root.join(id.to_string()).join("data"))?);
                for sample in samples.iter().filter(|s| s.name == "vectorized_cluster_partition_leader") {
                    if label(sample,"namespace") == "kafka" {
                        topics.insert(label(sample,"topic").to_owned());
                        partitions.insert((label(sample,"topic").to_owned(),label(sample,"partition").to_owned()));
                    } else if label(sample,"namespace") == "redpanda" && label(sample,"topic") == "controller" { controllers += sample.value; }
                }
            }
            data.push(datum("ActiveControllerCount","Count",controllers,&cluster_dimensions));
            data.push(datum("GlobalTopicCount","Count",topics.len() as f64,&cluster_dimensions));
            data.push(datum("GlobalPartitionCount","Count",partitions.len() as f64,&cluster_dimensions));
            let lag = match lag::collect(&brokers,super::required(&info,"clusterName")?,level,&previous["lag"]).await {
                Ok((mut samples,checkpoint)) => {data.append(&mut samples);checkpoint},
                Err(error) => {tracing::warn!(%arn,%error,"Cannot sample MSK consumer lag");json!({})},
            };
            let ctx = Context { account,region,endpoint:app.endpoint.clone(),identity:None,access_key:String::new() };
            aws_mock::msk_storage::publish_metrics(&app.store,&ctx,&arn,super::required(&info,"currentVersion")?,slot,&json!({"bytes":bytes,"data":data,"brokers":checkpoints,"lag":lag}))
        }.await;
        if let Err(error) = result {
            tracing::warn!(%arn,%error,"Cannot sample MSK broker metrics");
        }
    }
    Ok(())
}

pub(crate) async fn monitor(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) = tick(&app).await {
            tracing::warn!(%error,"Cannot collect MSK broker metrics");
        }
    }
}

pub(crate) async fn deliver(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) =
            aws_mock::msk_storage::deliver_metrics(&app.store, app.services.as_ref()).await
        {
            tracing::warn!(%error,"MSK metric delivery will retry");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoted_labels_and_malformed_exposition() {
        let parsed=parse("# HELP ignored\nrate{group=\"comma,quote\\\"and\\\\slash\",topic=\"t\"} 12\nunused NaN\n").unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(label(&parsed[0], "group"), "comma,quote\"and\\slash");
        assert_eq!(parsed[0].value, 12.0);
        assert!(parse("rate{group=\"missing end} 12").is_err());
        assert!(parse("rate{group=\"g\"oops} 12").is_err());
    }

    #[test]
    fn rates_use_elapsed_time_and_never_subtract_different_processes() {
        let dimensions =
            json!([{"Name":"Cluster Name","Value":"example"},{"Name":"Broker ID","Value":"0"}]);
        let old=parse("vectorized_cluster_partition_records_produced{namespace=\"kafka\",topic=\"orders\",partition=\"0\"} 7").unwrap();
        let (_, baseline) = broker_metrics(
            &old,
            &Value::Null,
            "100:200",
            10.0,
            &dimensions,
            "PER_TOPIC_PER_BROKER",
        );
        let new=parse("vectorized_cluster_partition_records_produced{namespace=\"kafka\",topic=\"orders\",partition=\"0\"} 27").unwrap();
        let (data, _) = broker_metrics(
            &new,
            &baseline,
            "100:200",
            20.0,
            &dimensions,
            "PER_TOPIC_PER_BROKER",
        );
        let rates: Vec<_> = data
            .iter()
            .filter(|v| v["MetricName"] == "MessagesInPerSec")
            .collect();
        assert_eq!(rates.len(), 2);
        assert!(rates.iter().all(|v| v["Value"] == 2.0));
        for (samples, identity, time) in [
            (&old, "100:201", 20.0),
            (&new, "100:200", 10.0),
            (&old, "100:200", 9.0),
        ] {
            let (data, _) = broker_metrics(
                samples,
                &baseline,
                identity,
                time,
                &dimensions,
                "PER_TOPIC_PER_BROKER",
            );
            assert!(!data.iter().any(|v| v["MetricName"] == "MessagesInPerSec"));
        }
        let (_, higher) =
            broker_metrics(&new, &Value::Null, "100:200", 10.0, &dimensions, "DEFAULT");
        let (data, _) = broker_metrics(&old, &higher, "100:200", 20.0, &dimensions, "DEFAULT");
        assert!(!data.iter().any(|v| v["MetricName"] == "MessagesInPerSec"));
    }
}
