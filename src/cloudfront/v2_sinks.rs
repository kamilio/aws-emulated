//! Local destinations participate in the caller's delivery transaction.
use super::*;

#[cfg(feature = "s3")]
pub(super) fn s3(db: &Connection, ctx: &Context, target: &Value, data: &[u8]) -> Result<(), Error> {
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
        "{}.{}.{}.{}",
        required(target, "DistributionId")?,
        timestamp.format("%Y-%m-%d-%H"),
        required(target, "Key")?,
        if parquet { "parquet" } else { "gz" }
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
        data,
        (!parquet).then_some("gzip"),
        None,
        None,
    )
}

#[cfg(feature = "firehose")]
pub(super) fn firehose(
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
pub(super) fn s3(
    _db: &Connection,
    _ctx: &Context,
    _target: &Value,
    _data: &[u8],
) -> Result<(), Error> {
    Err(Error::unsupported(
        "CloudFront v2 S3 delivery requires the S3 module",
    ))
}

#[cfg(not(feature = "firehose"))]
pub(super) fn firehose(
    _db: &Connection,
    _ctx: &Context,
    _target: &Value,
    _message: &str,
) -> Result<(), Error> {
    Err(Error::unsupported(
        "CloudFront v2 Firehose delivery requires the Firehose module",
    ))
}

pub(super) fn gzip(target: &Value, message: &str) -> Result<Vec<u8>, Error> {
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

// Keep the selected field order and literal CloudFront names, including
// parentheses. Values use the same string representation as JSON delivery.
pub(super) fn parquet(rows: &[Vec<(&str, &str)>]) -> parquet::errors::Result<Vec<u8>> {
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
