//! Snapshot local Logs deliveries when the distribution is selected. Each
//! destination gets its own retryable entry in the standard log queue.
use super::*;

pub(super) fn snapshot(
    db: &Connection,
    doc: &mut Value,
    partition: &str,
    account: &str,
) -> Result<(), Error> {
    let id = text(doc, "Id");
    let arn = format!("arn:{partition}:cloudfront::{account}:distribution/{id}");
    // Fix the join order so the viewer path starts with this distribution's
    // indexed sources, including when the account has many unrelated deliveries.
    let mut stmt=db.prepare_cached("SELECT s.region,d.document,t.document
        FROM logs_delivery_resources s
        CROSS JOIN logs_delivery_resources d INDEXED BY logs_delivery_pair ON d.account=s.account AND d.region=s.region
          AND d.kind='delivery' AND json_extract(d.document,'$.deliverySourceName')=json_extract(s.document,'$.name')
        CROSS JOIN logs_delivery_resources t ON t.account=s.account AND t.region=s.region
          AND t.kind='delivery-destination'
          AND t.name=substr(json_extract(d.document,'$.deliveryDestinationArn'),
                            length('arn:'||?3||':logs:'||s.region||':'||s.account||':delivery-destination:')+1)
          AND json_extract(t.document,'$.arn')=json_extract(d.document,'$.deliveryDestinationArn')
        WHERE s.account=?1 AND s.kind='delivery-source'
          AND json_extract(s.document,'$.resourceArns[0]')=?2
          AND json_extract(s.document,'$.logType')='ACCESS_LOGS'")?;
    let mut rows = stmt.query(params![account, arn, partition])?;
    let mut targets = vec![];
    while let Some(row) = rows.next()? {
        let mut ctx = standard_logs::context(partition, account.into());
        ctx.region = row.get(0)?;
        if ctx.partition() != partition {
            continue;
        }
        let delivery: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let dest: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
        let arn = &dest["deliveryDestinationConfiguration"]["destinationResourceArn"];
        let kind = text(&delivery, "deliveryDestinationType");
        if !arn.is_string() || dest["deliveryDestinationType"] != kind {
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
            "Kind":kind,"Arn":arn,"Format":format,"DistributionId":id,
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
        return super::v2_sinks::parquet(&rows)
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
        super::v2_sinks::gzip(target, &message).map(Payload::Object)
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
        Payload::Object(data) => super::v2_sinks::s3(&tx, &ctx, target, &data)?,
        Payload::Text(message) if target["Kind"] == "FH" => {
            super::v2_sinks::firehose(&tx, &ctx, target, &message)?
        }
        Payload::Text(message) if target["Kind"] == "CWL" => {
            let prefix = format!(
                "arn:{}:logs:{}:{}:log-group:",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let group = required(target, "Arn")?
                .strip_prefix(&prefix)
                .ok_or_else(|| invalid("Expected local log group ARN"))?
                .trim_end_matches(":*");
            let stream = format!("CloudFront/{}", required(target, "DistributionId")?);
            if !tx.query_row("SELECT EXISTS(SELECT 1 FROM logs_streams s JOIN logs_groups g ON g.id=s.group_id WHERE g.account=?1 AND g.region=?2 AND g.name=?3 AND s.name=?4)",params![ctx.account,ctx.region,group,stream],|r|r.get::<_,bool>(0))? {
                crate::logs::dispatch(&tx,&ctx,"CreateLogStream",&json!({"logGroupName":group,"logStreamName":stream}))?;
            }
            crate::logs::dispatch(
                &tx,
                &ctx,
                "PutLogEvents",
                &json!({"logGroupName":group,"logStreamName":stream,
            "logEvents":[{"timestamp":target["Timestamp"],"message":message}]}),
            )?;
        }
        _ => return Err(Error::unsupported("CloudFront v2 delivery destination")),
    }
    tx.commit()?;
    Ok(())
}
