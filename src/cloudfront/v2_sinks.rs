//! Local destinations participate in the caller's delivery transaction.
use super::*;

pub(super) fn put(
    db: &Connection,
    ctx: &Context,
    target: &Value,
    message: &str,
) -> Result<(), Error> {
    match required(target, "Kind")? {
        "S3" => s3(db, ctx, target, message),
        "FH" => firehose(db, ctx, target, message),
        _ => Err(Error::unsupported("CloudFront v2 delivery destination")),
    }
}

#[cfg(feature = "s3")]
fn s3(db: &Connection, ctx: &Context, target: &Value, message: &str) -> Result<(), Error> {
    use std::io::Write as _;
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
    let mut suffix = text(config, "suffixPath").to_owned();
    for (variable, name, value) in [
        ("accountid", "accountid", ctx.account.clone()),
        (
            "DistributionId",
            "distributionid",
            required(target, "DistributionId")?.into(),
        ),
        (
            "distributionid",
            "distributionid",
            required(target, "DistributionId")?.into(),
        ),
        ("yyyy", "year", timestamp.format("%Y").to_string()),
        ("MM", "month", timestamp.format("%m").to_string()),
        ("dd", "day", timestamp.format("%d").to_string()),
        ("HH", "hour", timestamp.format("%H").to_string()),
    ] {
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
    let filename = format!(
        "{}.{}.{}.gz",
        required(target, "DistributionId")?,
        timestamp.format("%Y-%m-%d-%H"),
        required(target, "Key")?
    );
    let key = [
        prefix.trim_matches('/'),
        suffix.trim_matches('/'),
        &filename,
    ]
    .into_iter()
    .filter(|part| !part.is_empty())
    .collect::<Vec<_>>()
    .join("/");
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
    let data = encoder
        .finish()
        .map_err(|e| Error::internal(e.to_string()))?;
    let mut destination = ctx.clone();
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
        &data,
        Some("gzip"),
        None,
        None,
    )
}

#[cfg(feature = "firehose")]
fn firehose(db: &Connection, ctx: &Context, target: &Value, message: &str) -> Result<(), Error> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let parts = required(target, "Arn")?.splitn(6, ':').collect::<Vec<_>>();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[2] != "firehose"
        || parts[4] != ctx.account
    {
        return Err(invalid("Invalid Firehose delivery ARN"));
    }
    let stream = parts[5]
        .strip_prefix("deliverystream/")
        .filter(|name| !name.is_empty())
        .ok_or_else(|| invalid("Invalid Firehose delivery stream"))?;
    let mut destination = ctx.clone();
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
fn s3(_db: &Connection, _ctx: &Context, _target: &Value, _message: &str) -> Result<(), Error> {
    Err(Error::unsupported(
        "CloudFront v2 S3 delivery requires the S3 module",
    ))
}

#[cfg(not(feature = "firehose"))]
fn firehose(
    _db: &Connection,
    _ctx: &Context,
    _target: &Value,
    _message: &str,
) -> Result<(), Error> {
    Err(Error::unsupported(
        "CloudFront v2 Firehose delivery requires the Firehose module",
    ))
}
