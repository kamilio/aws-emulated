//! Snapshot local Logs deliveries when the distribution is selected. Each
//! destination gets its own retryable entry in the standard log queue.
use super::*;
use crate::logs::vended;

pub(super) fn snapshot(
    db: &Connection,
    doc: &mut Value,
    partition: &str,
    account: &str,
) -> Result<(), Error> {
    let id = text(doc, "Id");
    let arn = format!("arn:{partition}:cloudfront::{account}:distribution/{id}");
    let mut targets = vec![];
    for (region, log_type, delivery, dest) in vended::bindings(db, account, partition, &arn)? {
        if log_type != "ACCESS_LOGS" {
            continue;
        }
        let mut ctx = standard_logs::context(partition, account.into());
        ctx.region = region;
        if ctx.partition() != partition {
            continue;
        }
        let arn = &dest["deliveryDestinationConfiguration"]["destinationResourceArn"];
        let kind = text(&delivery, "deliveryDestinationType");
        if !arn.is_string() {
            continue;
        }
        let format =
            dest["outputFormat"]
                .as_str()
                .unwrap_or(if kind == "S3" { "w3c" } else { "json" });
        let fields = delivery
            .get("recordFields")
            .cloned()
            .unwrap_or_else(|| json!(crate::cloudfront_v2_fields().collect::<Vec<_>>()));
        targets.push(json!({
            "Operation":"V2","DeliveryId":delivery["id"],"Owner":"local","Bucket":arn,"Region":ctx.region,
            "DestinationAccount":dest["arn"].as_str().and_then(|v|v.split(':').nth(4)), "Kind":kind,"Arn":arn,"Format":format,"DistributionId":id,
            "Fields":fields,"Delimiter":delivery["fieldDelimiter"],
            "S3":delivery["s3DeliveryConfiguration"]
        }));
    }
    if !targets.is_empty() {
        doc["_V2Logs"] = Value::Array(targets);
    }
    Ok(())
}

pub(super) fn capture(doc: &Value, path: &str, timestamp: i64) -> Vec<Value> {
    let Some(targets) = doc["_V2Logs"].as_array() else {
        return vec![];
    };
    let normalized =
        serving::normalize(&percent_encoding::percent_decode_str(path).decode_utf8_lossy());
    let behavior = serving::select_behavior(&doc["DistributionConfig"], &normalized);
    targets
        .iter()
        .cloned()
        .map(|mut target| {
            target["Timestamp"] = json!(timestamp);
            target["Key"] = json!(etag());
            target["Pattern"] = json!(behavior["PathPattern"].as_str().unwrap_or("*"));
            target
        })
        .collect()
}

enum Payload {
    Text(String),
    Object(Vec<u8>),
}

fn project<'a>(
    target: &'a Value,
    values: &'a [String],
    timestamp: &'a str,
) -> Result<Vec<(&'a str, &'a str)>, Error> {
    let names = target["Fields"]
        .as_array()
        .ok_or_else(|| invalid("Missing CloudFront delivery fields"))?;
    let standard = crate::CLOUDFRONT_LOG_FIELDS
        .split_whitespace()
        .zip(values)
        .collect::<std::collections::HashMap<_, _>>();
    let mut fields = Vec::with_capacity(names.len());
    for name in names {
        let name = name
            .as_str()
            .ok_or_else(|| invalid("Invalid CloudFront delivery field"))?;
        let value = match name {
            "timestamp(ms)" => timestamp,
            "cache-behavior-path-pattern" => text(target, "Pattern"),
            _ => standard.get(name).map(|v| v.as_str()).unwrap_or("-"),
        };
        fields.push((name, value));
    }
    Ok(fields)
}

fn render(batch: &[standard_logs::Pending]) -> Result<Payload, Error> {
    let target = &batch[0].target;
    let values = batch
        .iter()
        .map(|record| {
            let fields = record
                .fields
                .as_deref()
                .ok_or_else(|| invalid("Missing viewer fields"))?;
            Ok((
                serde_json::from_str::<Vec<String>>(fields)?,
                record.target["Timestamp"].to_string(),
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let mut rows = batch
        .iter()
        .zip(&values)
        .map(|(record, (fields, timestamp))| project(&record.target, fields, timestamp));
    if target["Format"] == "parquet" && target["Kind"] == "S3" {
        let rows = rows.collect::<Result<Vec<_>, _>>()?;
        return parquet(&rows)
            .map(Payload::Object)
            .map_err(|e| Error::internal(e.to_string()));
    }
    let fields = rows.next().expect("nonempty delivery")?;
    let message = match text(target, "Format") {
        "json" => Ok(serde_json::to_string(
            &fields
                .into_iter()
                .map(|(name, value)| {
                    (
                        name,
                        percent_encoding::percent_decode_str(value).decode_utf8_lossy(),
                    )
                })
                .collect::<std::collections::BTreeMap<_, _>>(),
        )?),
        "plain" | "raw" | "w3c" => Ok(fields
            .into_iter()
            .map(|(_, v)| v)
            .collect::<Vec<_>>()
            .join(target["Delimiter"].as_str().unwrap_or("\t"))),
        _ => Err(Error::unsupported("CloudFront v2 delivery format")),
    }?;
    if target["Kind"] == "S3" {
        vended::gzip(target, &message).map(Payload::Object)
    } else {
        Ok(Payload::Text(message))
    }
}

pub(super) fn deliver(
    store: &Store,
    ctx: &Context,
    batch: &[standard_logs::Pending],
) -> Result<(), Error> {
    // Ready records are immutable. Encode before locking the store.
    let target = &batch[0].target;
    let payload = render(batch)?;
    let ids = json!(batch.iter().map(|r| r.id).collect::<Vec<_>>()).to_string();
    let mut ctx = ctx.clone();
    ctx.region = required(target, "Region")?.into();
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // A concurrent drain may have committed some or all of this batch.
    // Returning without a commit leaves every other row available for retry.
    if tx.execute("DELETE FROM cloudfront_log_deliveries WHERE id IN (SELECT value FROM json_each(?1)) AND ready=1",[ids])? != batch.len() {
        return Ok(());
    }
    match payload {
        Payload::Object(data) => vended::s3(&tx, &ctx, target, &data)?,
        Payload::Text(message) if target["Kind"] == "FH" => {
            vended::firehose(&tx, &ctx, target, &message)?
        }
        Payload::Text(message) if target["Kind"] == "CWL" => {
            let stream = format!("CloudFront/{}", required(target, "DistributionId")?);
            vended::cloudwatch(&tx, &ctx, target, &stream, &message)?;
        }
        _ => return Err(Error::unsupported("CloudFront v2 delivery destination")),
    }
    tx.commit()?;
    Ok(())
}

// Keep the selected field order and literal CloudFront names, including
// parentheses. Values use the same string representation as JSON delivery.
fn parquet(rows: &[Vec<(&str, &str)>]) -> parquet::errors::Result<Vec<u8>> {
    use parquet::{
        basic::{Compression, LogicalType, Repetition, Type as PhysicalType},
        data_type::{ByteArray, ByteArrayType},
        file::{properties::WriterProperties, writer::SerializedFileWriter},
        schema::types::Type,
    };
    let columns = rows[0]
        .iter()
        .map(|(name, _)| {
            Type::primitive_type_builder(name, PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .with_logical_type(Some(LogicalType::String))
                .build()
                .map(std::sync::Arc::new)
        })
        .collect::<parquet::errors::Result<Vec<_>>>()?;
    let schema = Type::group_type_builder("cloudfront")
        .with_fields(columns)
        .build()?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = SerializedFileWriter::new(Vec::new(), schema.into(), properties.into())?;
    let mut group = writer.next_row_group()?;
    for index in 0..rows[0].len() {
        let mut column = group.next_column()?.expect("one column per selected field");
        let values = rows
            .iter()
            .map(|row| {
                let text = percent_encoding::percent_decode_str(row[index].1).decode_utf8_lossy();
                ByteArray::from(text.as_ref())
            })
            .collect::<Vec<_>>();
        column
            .typed::<ByteArrayType>()
            .write_batch(&values, None, None)?;
        column.close()?;
    }
    group.close()?;
    writer.into_inner()
}
