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
        if format == "parquet" {
            tracing::warn!(%id, "Skipping existing CloudFront v2 binding with unsupported Parquet encoding");
            continue;
        }
        let fields = delivery
            .get("recordFields")
            .cloned()
            .unwrap_or_else(|| json!(crate::cloudfront_v2_fields().collect::<Vec<_>>()));
        targets.push(json!({
            "Operation":"V2","Owner":"local","Bucket":arn,"Region":ctx.region,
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

fn render(target: &Value, values: &[String]) -> Result<String, Error> {
    let names = target["Fields"]
        .as_array()
        .ok_or_else(|| invalid("Missing CloudFront delivery fields"))?;
    let timestamp = target["Timestamp"].to_string();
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
            "timestamp(ms)" => timestamp.as_str(),
            "cache-behavior-path-pattern" => text(target, "Pattern"),
            _ => standard.get(name).map(|v| v.as_str()).unwrap_or("-"),
        };
        fields.push((name, value));
    }
    match text(target, "Format") {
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
    }
}

pub(super) fn deliver(store: &Store, ctx: &Context, id: i64) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let Some((raw, fields)) = tx
        .query_row(
            "SELECT input,fields FROM cloudfront_log_deliveries WHERE id=?1 AND ready=1",
            [id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    else {
        return Ok(());
    };
    let target: Value = serde_json::from_str(&raw)?;
    let fields: Vec<String> = serde_json::from_str(&fields)?;
    let message = render(&target, &fields)?;
    let mut ctx = ctx.clone();
    ctx.region = required(&target, "Region")?.into();
    if target["Kind"] == "CWL" {
        let prefix = format!(
            "arn:{}:logs:{}:{}:log-group:",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let group = required(&target, "Arn")?
            .strip_prefix(&prefix)
            .ok_or_else(|| invalid("Expected local log group ARN"))?
            .trim_end_matches(":*");
        let stream = format!("CloudFront/{}", required(&target, "DistributionId")?);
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
    } else {
        super::v2_sinks::put(&tx, &ctx, &target, &message)?;
    }
    tx.execute("DELETE FROM cloudfront_log_deliveries WHERE id=?1", [id])?;
    tx.commit()?;
    Ok(())
}
