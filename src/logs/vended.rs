//! Shared local delivery bindings and transaction-scoped destination writes.
use super::*;

#[cfg(feature = "s3")]
pub(crate) fn s3(db: &Connection, ctx: &Context, target: &Value, data: &[u8]) -> Result<(), Error> {
    let parquet = target["Format"] == "parquet";
    let arn = required(target, "Arn")?;
    let prefix = format!("arn:{}:s3:::", ctx.partition());
    let resource = arn
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Invalid S3 delivery ARN"))?;
    let (bucket, prefix) = resource.split_once('/').unwrap_or((resource, ""));
    let timestamp = target["Timestamp"]
        .as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .ok_or_else(|| invalid("Invalid delivery timestamp"))?;
    let config = &target["S3"];
    let hive = config["enableHiveCompatiblePath"]
        .as_bool()
        .unwrap_or(false);
    let mut suffix = config["suffixPath"].as_str().unwrap_or_default().to_owned();
    let mut variables = vec![
        ("accountid", "accountid", ctx.account.clone()),
        ("yyyy", "year", timestamp.format("%Y").to_string()),
        ("MM", "month", timestamp.format("%m").to_string()),
        ("dd", "day", timestamp.format("%d").to_string()),
        ("HH", "hour", timestamp.format("%H").to_string()),
    ];
    let filename = if let Some(id) = target["DistributionId"].as_str() {
        variables.extend([
            ("DistributionId", "distributionid", id.to_owned()),
            ("distributionid", "distributionid", id.to_owned()),
        ]);
        format!(
            "{id}.{}.{}.{}",
            timestamp.format("%Y-%m-%d-%H"),
            required(target, "Key")?,
            if parquet { "parquet" } else { "gz" }
        )
    } else {
        variables.extend([
            ("region", "region", ctx.region.clone()),
            (
                "eventbusname",
                "eventbusname",
                required(target, "EventBusName")?.to_owned(),
            ),
        ]);
        format!("{}.json.gz", uuid::Uuid::new_v4())
    };
    for (variable, name, value) in variables {
        suffix = suffix.replace(
            &format!("{{{variable}}}"),
            &if hive {
                format!("{name}={value}")
            } else {
                value
            },
        );
    }
    if suffix.contains(['{', '}']) {
        return Err(invalid("Unsupported S3 delivery suffix variable"));
    }
    let default_prefix;
    let prefix = if target["EventBusName"].is_string() && prefix.trim_matches('/').is_empty() {
        default_prefix = format!("AWSLogs/{}/events", ctx.account);
        &default_prefix
    } else {
        prefix.trim_matches('/')
    };
    let key = [prefix, suffix.trim_matches('/'), &filename]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("/");
    let mut destination = ctx.clone();
    if let Some(owner) = target["DestinationAccount"].as_str() {
        destination.account = owner.into();
    }
    if let Some(region) = db
        .query_row(
            "SELECT region FROM s3_buckets WHERE name=?1",
            [bucket],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    {
        destination.region = region;
    }
    crate::s3::put_delivery_object(
        db,
        &destination,
        bucket,
        &key,
        data,
        (!parquet).then_some("gzip"),
        None,
        None,
    )
}

#[cfg(feature = "firehose")]
pub(crate) fn firehose(
    db: &Connection,
    ctx: &Context,
    target: &Value,
    message: &str,
) -> Result<(), Error> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let parts = required(target, "Arn")?.splitn(6, ':').collect::<Vec<_>>();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[2] != "firehose"
        || parts[4] != target["DestinationAccount"].as_str().unwrap_or(&ctx.account)
    {
        return Err(invalid("Invalid Firehose delivery ARN"));
    }
    let stream = parts[5]
        .strip_prefix("deliverystream/")
        .filter(|name| !name.is_empty())
        .ok_or_else(|| invalid("Invalid Firehose delivery stream"))?;
    let mut destination = ctx.clone();
    destination.account = parts[4].into();
    destination.region = parts[3].into();
    crate::firehose::dispatch(
        db,
        &destination,
        "PutRecord",
        &json!({
            "DeliveryStreamName":stream,
            "Record":{"Data":STANDARD.encode(format!("{message}\n"))}
        }),
    )?;
    Ok(())
}

#[cfg(not(feature = "s3"))]
pub(crate) fn s3(
    _db: &Connection,
    _ctx: &Context,
    _target: &Value,
    _data: &[u8],
) -> Result<(), Error> {
    Err(Error::unsupported(
        "Vended S3 delivery requires the S3 module",
    ))
}

#[cfg(not(feature = "firehose"))]
pub(crate) fn firehose(
    _db: &Connection,
    _ctx: &Context,
    _target: &Value,
    _message: &str,
) -> Result<(), Error> {
    Err(Error::unsupported(
        "Vended Firehose delivery requires the Firehose module",
    ))
}

pub(crate) fn gzip(target: &Value, message: &str) -> Result<Vec<u8>, Error> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    if target["Format"] == "w3c" {
        let fields = target["Fields"]
            .as_array()
            .ok_or_else(|| invalid("Delivery fields are required"))?
            .iter()
            .map(|field| {
                field
                    .as_str()
                    .ok_or_else(|| invalid("Invalid delivery field"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        writeln!(encoder, "#Version: 1.0\n#Fields: {}", fields.join(" "))
            .map_err(|e| Error::internal(e.to_string()))?;
    }
    writeln!(encoder, "{message}").map_err(|e| Error::internal(e.to_string()))?;
    encoder.finish().map_err(|e| Error::internal(e.to_string()))
}

pub(crate) fn bindings(
    db: &Connection,
    account: &str,
    partition: &str,
    arn: &str,
) -> Result<Vec<(String, String, Value, Value)>, Error> {
    // Fix the join order so the lookup starts with the resource’s
    // indexed sources, including when the account has many unrelated deliveries.
    let mut stmt=db.prepare_cached("SELECT s.region,d.document,t.document,json_extract(s.document,'$.logType')
        FROM logs_delivery_resources s
        CROSS JOIN logs_delivery_resources d INDEXED BY logs_delivery_pair ON d.account=s.account AND d.region=s.region
          AND d.kind='delivery' AND json_extract(d.document,'$.deliverySourceName')=json_extract(s.document,'$.name')
        CROSS JOIN logs_delivery_resources t ON t.region=s.region
          AND t.account=substr(json_extract(d.document,'$.deliveryDestinationArn'),
                               length('arn:'||?3||':logs:'||s.region||':')+1,12)
          AND t.kind='delivery-destination'
          AND t.name=substr(json_extract(d.document,'$.deliveryDestinationArn'),
                            length('arn:'||?3||':logs:'||s.region||':'||s.account||':delivery-destination:')+1)
          AND json_extract(t.document,'$.arn')=json_extract(d.document,'$.deliveryDestinationArn')
        WHERE s.account=?1 AND s.kind='delivery-source'
          AND json_extract(s.document,'$.resourceArns[0]')=?2")?;
    let mut rows = stmt.query(params![account, arn, partition])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        let delivery: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let destination: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
        if delivery["deliveryDestinationType"] == destination["deliveryDestinationType"] {
            result.push((row.get(0)?, row.get(3)?, delivery, destination));
        }
    }
    Ok(result)
}

pub(crate) fn cloudwatch(
    db: &Connection,
    ctx: &Context,
    target: &Value,
    stream: &str,
    message: &str,
) -> Result<(), Error> {
    let mut destination = ctx.clone();
    if let Some(owner) = target["DestinationAccount"].as_str() {
        destination.account = owner.into();
    }
    let ctx = &destination;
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
    if !db.query_row("SELECT EXISTS(SELECT 1 FROM logs_streams s JOIN logs_groups g ON g.id=s.group_id WHERE g.account=?1 AND g.region=?2 AND g.name=?3 AND s.name=?4)",params![ctx.account,ctx.region,group,stream],|r|r.get::<_,bool>(0))? {
        dispatch(db,ctx,"CreateLogStream",&json!({"logGroupName":group,"logStreamName":stream}))?;
    }
    dispatch(
        db,
        ctx,
        "PutLogEvents",
        &json!({"logGroupName":group,"logStreamName":stream,
        "logEvents":[{"timestamp":target["Timestamp"],"message":message}]}),
    )?;
    Ok(())
}
