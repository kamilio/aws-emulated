//! Enhanced shard observations from successful public record operations.
use super::*;
use std::collections::BTreeSet;

const SUPPORTED: [&str; 5] = ["IncomingBytes", "IncomingRecords", "OutgoingBytes", "OutgoingRecords", "IteratorAgeMilliseconds"];

pub(super) fn enabled(stream: &Stream) -> bool {
    stream.doc["EnhancedMonitoring"][0]["ShardLevelMetrics"].as_array().is_some_and(|metrics| !metrics.is_empty())
}

pub(super) fn configure(db: &Connection, stream: &mut Stream, input: &Value, enable: bool) -> Result<Value, Error> {
    let requested = input["ShardLevelMetrics"].as_array().filter(|v| !v.is_empty() && v.len() <= 8)
        .ok_or_else(|| invalid("ShardLevelMetrics requires 1 to 8 metric names"))?;
    let mut selected = BTreeSet::new();
    for value in requested {
        let name = value.as_str().ok_or_else(|| invalid("Invalid shard metric name"))?;
        if matches!(name, "ALL" | "ReadProvisionedThroughputExceeded" | "WriteProvisionedThroughputExceeded") {
            if name == "ALL" && !enable { selected.extend(SUPPORTED); continue; }
            return Err(Error::unsupported("Kinesis provisioned-throughput throttle metrics and enabling ALL"));
        }
        if !SUPPORTED.contains(&name) { return Err(invalid("Invalid shard metric name")); }
        selected.insert(name);
    }
    let current = stream.doc["EnhancedMonitoring"][0]["ShardLevelMetrics"].clone();
    let mut desired: BTreeSet<&str> = current.as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    for name in selected {
        if enable { desired.insert(name); } else { desired.remove(name); }
    }
    let desired = json!(desired);
    stream.doc["EnhancedMonitoring"] = json!([{"ShardLevelMetrics":desired}]);
    save(db, stream)?;
    Ok(json!({"StreamName":stream.doc["StreamName"],"StreamARN":stream.doc["StreamARN"],"CurrentShardLevelMetrics":current,"DesiredShardLevelMetrics":desired}))
}

pub(super) fn publish(db: &Connection, ctx: &Context, stream: &Stream, values: impl IntoIterator<Item=(String, &'static str, f64)>) -> Result<(), Error> {
    let enabled = stream.doc["EnhancedMonitoring"][0]["ShardLevelMetrics"].as_array();
    let timestamp = now();
    let data: Vec<_> = values.into_iter().filter(|(_,name,_)| enabled.is_some_and(|v| v.iter().any(|v|v == name)))
        .map(|(shard,name,value)| json!({"MetricName":name,"Dimensions":[{"Name":"StreamName","Value":stream.doc["StreamName"]},{"Name":"ShardId","Value":shard}],"Timestamp":timestamp,"Value":value,"Unit":if name.ends_with("Bytes") {"Bytes"} else if name == "IteratorAgeMilliseconds" {"Milliseconds"} else {"Count"}})).collect();
    if !data.is_empty() {
        crate::service_metrics::enqueue(db,ctx,&json!({"Namespace":"AWS/Kinesis","MetricData":data}))?;
    }
    Ok(())
}

pub(super) fn read(db: &Connection, ctx: &Context, stream: &Stream, shard: &str, result: &Value, iterator_age: bool) -> Result<(), Error> {
    if !enabled(stream) { return Ok(()); }
    let records = result["Records"].as_array().expect("record response");
    // Our response contains canonical padded base64; count raw payload bytes, not wire encoding.
    let bytes: usize = records.iter().map(|record| {
        let encoded = record["Data"].as_str().expect("record data");
        encoded.len()/4*3-encoded.as_bytes().iter().rev().take_while(|byte| **byte == b'=').count()
    }).sum();
    let mut values = vec![(shard.to_owned(),"OutgoingRecords",records.len() as f64),(shard.to_owned(),"OutgoingBytes",bytes as f64)];
    if iterator_age {
        let age = records.last().and_then(|record|record["ApproximateArrivalTimestamp"].as_f64()).map(|arrival|((now()-arrival)*1000.0).max(0.0)).unwrap_or(0.0);
        values.push((shard.to_owned(),"IteratorAgeMilliseconds",age));
    }
    publish(db,ctx,stream,values)
}
