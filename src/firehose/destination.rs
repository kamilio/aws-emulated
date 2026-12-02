use super::*;
use chrono::{DateTime, Utc};
use std::io::{Cursor, Write};

pub(super) fn validate(ctx: &Context, value: &Value) -> Result<Value, Error> {
    let mut value = value.clone();
    let object = value
        .as_object()
        .ok_or_else(|| invalid("Destination must be an object"))?;
    for key in object.keys() {
        if ![
            "RoleARN",
            "BucketARN",
            "Prefix",
            "ErrorOutputPrefix",
            "BufferingHints",
            "CompressionFormat",
            "EncryptionConfiguration",
            "CloudWatchLoggingOptions",
            "ProcessingConfiguration",
            "S3BackupMode",
            "DataFormatConversionConfiguration",
            "DynamicPartitioningConfiguration",
            "FileExtension",
            "CustomTimeZone",
        ]
        .contains(&key.as_str())
        {
            return Err(Error::unsupported(key));
        }
    }
    let role = required(&value, "RoleARN")?;
    if !role.starts_with(&format!(
        "arn:{}:iam::{}:role/",
        ctx.partition(),
        ctx.account
    )) || role.ends_with('/')
    {
        return Err(invalid("Destination role must belong to this account"));
    }
    required(&value, "BucketARN")?
        .strip_prefix(&format!("arn:{}:s3:::", ctx.partition()))
        .filter(|v| !v.is_empty() && !v.contains('/'))
        .ok_or_else(|| invalid("Invalid BucketARN"))?;
    let hints = value.get("BufferingHints").cloned().unwrap_or(json!({}));
    if !hints.is_object() {
        return Err(invalid("Invalid BufferingHints"));
    }
    value["BufferingHints"] = json!({"SizeInMBs":number(&hints,"SizeInMBs",5,1,128)?,"IntervalInSeconds":number(&hints,"IntervalInSeconds",300,0,900)?});
    let compression = value
        .get("CompressionFormat")
        .map(|_| required(&value, "CompressionFormat"))
        .transpose()?
        .unwrap_or("UNCOMPRESSED");
    if !["UNCOMPRESSED", "GZIP", "ZIP", "Snappy", "HADOOP_SNAPPY"].contains(&compression) {
        return Err(invalid("Invalid CompressionFormat"));
    }
    value["CompressionFormat"] = json!(compression);
    if value.get("EncryptionConfiguration").is_none() {
        value["EncryptionConfiguration"] = json!({"NoEncryptionConfig":"NoEncryption"});
    }
    let encryption = &value["EncryptionConfiguration"];
    if encryption["NoEncryptionConfig"] != "NoEncryption"
        && encryption["KMSEncryptionConfig"]["AWSKMSKeyARN"]
            .as_str()
            .is_none_or(|v| {
                !v.starts_with(&format!(
                    "arn:{}:kms:{}:{}:key/",
                    ctx.partition(),
                    ctx.region,
                    ctx.account
                ))
            })
    {
        return Err(invalid("Invalid EncryptionConfiguration"));
    }
    if encryption.get("NoEncryptionConfig").is_some()
        && encryption.get("KMSEncryptionConfig").is_some()
    {
        return Err(invalid("Specify one encryption configuration"));
    }
    for key in [
        "CloudWatchLoggingOptions",
        "ProcessingConfiguration",
        "DataFormatConversionConfiguration",
        "DynamicPartitioningConfiguration",
    ] {
        if let Some(config) = value.get(key) {
            if !config.is_object() || config.get("Enabled").is_some_and(|v| !v.is_boolean()) {
                return Err(invalid(format!("Invalid {key}")));
            }
            if config["Enabled"] == true {
                return Err(Error::unsupported(key));
            }
            if config
                .get("Processors")
                .is_some_and(|v| v.as_array().is_none_or(|v| !v.is_empty()))
            {
                return Err(Error::unsupported("Firehose processors"));
            }
        }
    }
    if value.get("S3BackupMode").is_some_and(|v| v != "Disabled") {
        return Err(Error::unsupported("Firehose S3 backup"));
    }
    value["S3BackupMode"] = json!("Disabled");
    for key in ["Prefix", "ErrorOutputPrefix"] {
        if let Some(prefix) = value.get(key) {
            if prefix.as_str().is_none_or(|v| v.len() > 1024) {
                return Err(invalid(format!("Invalid {key}")));
            }
            // Resolve once for validation; delivery uses the oldest arrival time.
            prefix_value(
                prefix.as_str().expect("prefix"),
                Utc::now(),
                key == "ErrorOutputPrefix",
            )?;
        }
    }
    if let Some(extension) = value.get("FileExtension") {
        let extension = extension
            .as_str()
            .ok_or_else(|| invalid("Invalid FileExtension"))?;
        if extension.len() > 128
            || (!extension.is_empty()
                && (!extension.starts_with('.')
                    || !extension.bytes().all(|b| {
                        b.is_ascii_lowercase() || b.is_ascii_digit() || b".!-_*'()".contains(&b)
                    })))
        {
            return Err(invalid("Invalid FileExtension"));
        }
    }
    if let Some(zone) = value.get("CustomTimeZone") {
        zone.as_str()
            .and_then(|v| v.parse::<chrono_tz::Tz>().ok())
            .ok_or_else(|| invalid("Invalid CustomTimeZone"))?;
    }
    Ok(value)
}

fn timestamp<T: chrono::TimeZone>(pattern: &str, time: DateTime<T>) -> Result<String, Error>
where
    T::Offset: std::fmt::Display,
{
    let mut chars = pattern.chars().peekable();
    let mut output = String::new();
    let mut quoted = false;
    while let Some(c) = chars.next() {
        if c == '\'' {
            if chars.peek() == Some(&'\'') {
                chars.next();
                output.push('\'');
            } else {
                quoted = !quoted;
            }
        } else if quoted || !c.is_ascii_alphabetic() {
            output.push(c);
        } else {
            let mut count = 1;
            while chars.peek() == Some(&c) {
                chars.next();
                count += 1;
            }
            let format = match (c, count) {
                ('y', 4) => "%Y",
                ('y', 2) => "%y",
                ('M', 2) => "%m",
                ('M', 1) => "%-m",
                ('d', 2) => "%d",
                ('d', 1) => "%-d",
                ('H', 2) => "%H",
                ('H', 1) => "%-H",
                ('m', 2) => "%M",
                ('m', 1) => "%-M",
                ('s', 2) => "%S",
                ('s', 1) => "%-S",
                ('S', 3) => "%3f",
                ('D', 3) => "%j",
                ('X', 3) => "%:z",
                ('Z', 1) => "%z",
                _ => return Err(Error::unsupported("Firehose timestamp pattern token")),
            };
            output.push_str(&time.format(format).to_string());
        }
    }
    if quoted {
        return Err(invalid("Unclosed timestamp literal"));
    }
    Ok(output)
}
fn prefix_value<T: chrono::TimeZone>(
    mut prefix: &str,
    time: DateTime<T>,
    error: bool,
) -> Result<String, Error>
where
    T::Offset: std::fmt::Display,
{
    let mut output = String::new();
    let mut has_timestamp = false;
    while let Some(start) = prefix.find("!{") {
        output.push_str(&prefix[..start]);
        let expression = &prefix[start + 2..];
        let end = expression
            .find('}')
            .ok_or_else(|| invalid("Unclosed prefix expression"))?;
        let expression = &expression[..end];
        if let Some(pattern) = expression.strip_prefix("timestamp:") {
            output.push_str(&timestamp(pattern, time.clone())?);
            has_timestamp = true;
        } else if expression == "firehose:random-string" {
            output.push_str(&uuid::Uuid::new_v4().simple().to_string()[..11]);
        } else if error && expression == "firehose:error-output-type" {
            output.push_str("processing-failed");
        } else {
            return Err(Error::unsupported("Firehose prefix expression"));
        }
        prefix = &prefix[start + 2 + end + 1..];
    }
    output.push_str(prefix);
    if !error && !has_timestamp {
        output.push_str(&time.format("%Y/%m/%d/%H/").to_string());
    }
    Ok(output)
}
pub(super) fn key(
    config: &Value,
    name: &str,
    version: &str,
    arrived: f64,
) -> Result<String, Error> {
    let utc = DateTime::from_timestamp_millis((arrived * 1000.0) as i64)
        .ok_or_else(|| Error::internal("Invalid record timestamp"))?;
    let zone = config["CustomTimeZone"]
        .as_str()
        .unwrap_or("UTC")
        .parse::<chrono_tz::Tz>()
        .map_err(|_| invalid("Invalid time zone"))?;
    let time = utc.with_timezone(&zone);
    let prefix = prefix_value(config["Prefix"].as_str().unwrap_or(""), time, false)?;
    let extension = config["FileExtension"]
        .as_str()
        .filter(|v| !v.is_empty())
        .unwrap_or(
            match config["CompressionFormat"]
                .as_str()
                .unwrap_or("UNCOMPRESSED")
            {
                "GZIP" => ".gz",
                "ZIP" => ".zip",
                "Snappy" | "HADOOP_SNAPPY" => ".snappy",
                _ => "",
            },
        );
    let key = format!(
        "{prefix}{name}-{version}-{}-{}{extension}",
        time.format("%Y-%m-%d-%H-%M-%S"),
        uuid::Uuid::new_v4()
    );
    if key.len() > 1024 {
        return Err(invalid("Delivered object key exceeds 1024 bytes"));
    }
    Ok(key)
}
pub(super) fn compress(
    format: &str,
    data: Vec<u8>,
) -> Result<(Vec<u8>, Option<&'static str>), Error> {
    let error = |e: std::io::Error| Error::internal(e.to_string());
    match format {
        "UNCOMPRESSED" => Ok((data, None)),
        "GZIP" => {
            let mut writer =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            writer.write_all(&data).map_err(error)?;
            Ok((writer.finish().map_err(error)?, Some("gzip")))
        }
        "ZIP" => {
            let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
            writer
                .start_file(
                    uuid::Uuid::new_v4().to_string(),
                    zip::write::SimpleFileOptions::default()
                        .compression_method(zip::CompressionMethod::Deflated),
                )
                .map_err(|e| Error::internal(e.to_string()))?;
            writer.write_all(&data).map_err(error)?;
            Ok((
                writer
                    .finish()
                    .map_err(|e| Error::internal(e.to_string()))?
                    .into_inner(),
                Some("zip"),
            ))
        }
        "Snappy" | "HADOOP_SNAPPY" => {
            let mut output = Vec::new();
            let xerial = format == "Snappy";
            if xerial {
                output.extend_from_slice(b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01");
            }
            for chunk in data.chunks(if xerial { 32 * 1024 } else { 256 * 1024 }) {
                let compressed = snap::raw::Encoder::new()
                    .compress_vec(chunk)
                    .map_err(|e| Error::internal(e.to_string()))?;
                if !xerial {
                    output.extend_from_slice(&(chunk.len() as u32).to_be_bytes());
                }
                output.extend_from_slice(&(compressed.len() as u32).to_be_bytes());
                output.extend_from_slice(&compressed);
            }
            Ok((
                output,
                Some(if xerial {
                    "snappy-java"
                } else {
                    "hadoop-snappy"
                }),
            ))
        }
        _ => Err(invalid("Invalid CompressionFormat")),
    }
}

pub(super) fn bucket(db: &Connection, ctx: &Context, config: &Value) -> Result<(), Error> {
    let bucket = required(config, "BucketARN")?
        .rsplit(':')
        .next()
        .expect("bucket ARN");
    let available: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='s3_buckets')",
        [],
        |r| r.get(0),
    )?;
    let exists = available
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM s3_buckets WHERE name=?1 AND account=?2 AND region=?3)",
            params![bucket, ctx.account, ctx.region],
            |r| r.get::<_, bool>(0),
        )?;
    if !exists {
        return Err(invalid(
            "Create the destination bucket in this account and region first",
        ));
    }
    Ok(())
}
