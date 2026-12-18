use super::*;

const SOURCES: &[(&str, &str, &[&str])] = &[
    (
        "events",
        "event-bus",
        &["ERROR_LOGS", "INFO_LOGS", "TRACE_LOGS"],
    ),
    ("cloudfront", "distribution", &["ACCESS_LOGS"]),
];

fn suffix_fields(service: &str) -> &'static [&'static str] {
    match service {
        "events" => &[
            "region",
            "eventbusname",
            "accountid",
            "yyyy",
            "MM",
            "dd",
            "HH",
        ],
        "cloudfront" => &[
            "DistributionId",
            "distributionid",
            "yyyy",
            "MM",
            "dd",
            "HH",
            "accountid",
        ],
        _ => &[],
    }
}

pub(super) fn check_suffix(source: &Value, suffix: &str) -> Result<(), Error> {
    let fields = suffix_fields(source["service"].as_str().unwrap_or_default());
    if fields.is_empty() {
        return Ok(());
    }
    let mut rest = suffix;
    while let Some(start) = rest.find(['{', '}']) {
        let (_, tail) = rest[start..]
            .strip_prefix('{')
            .and_then(|s| s.split_once('}'))
            .filter(|(field, _)| fields.contains(field))
            .ok_or_else(|| validation("Invalid S3 delivery suffix variable."))?;
        rest = tail;
    }
    Ok(())
}

fn defaults(ctx: &Context, service: &str, kind: &str) -> Value {
    if service == "events" {
        return json!({
            "recordFields":["resource_arn","message_timestamp_ms","event_bus_name","request_id","event_id","invocation_id","message_type","log_level","details","error"],
            "s3DeliveryConfiguration":{"enableHiveCompatiblePath":false,"suffixPath":"{region}/{yyyy}/{MM}/{dd}/{HH}/"}
        });
    }
    // CloudFront standard logging v2 includes two fields beyond the legacy header.
    let fields = crate::cloudfront_v2_fields().collect::<Vec<_>>();
    let mut config = json!({"recordFields":fields,"fieldDelimiter":"\t"});
    if kind == "S3" {
        config["s3DeliveryConfiguration"] = json!({"enableHiveCompatiblePath":false,"suffixPath":format!("AWSLogs/{}/CloudFront",ctx.account)});
    }
    config
}

pub(super) fn apply(
    ctx: &Context,
    source: &Value,
    destination: &Value,
    doc: &mut Value,
) -> Result<(), Error> {
    let Some(parts) = source["resourceArns"][0].as_str().and_then(arn_parts) else {
        return Ok(());
    };
    let Some((resource, _)) = parts[5].split_once('/') else {
        return Ok(());
    };
    let Some(kind) = destination["deliveryDestinationType"].as_str() else {
        return Ok(());
    };
    let log_type = source["logType"].as_str().unwrap_or_default();
    if !SOURCES.iter().any(|&(service, ty, logs)| {
        service == parts[2] && ty == resource && logs.contains(&log_type)
    }) {
        return Ok(());
    }
    if kind == "XRAY" {
        return Err(validation(
            "This log source does not support X-Ray delivery.",
        ));
    }
    if parts[2] == "cloudfront" && kind != "S3" && destination["outputFormat"] == "parquet" {
        return Err(validation(
            "CloudFront Parquet delivery requires an S3 destination.",
        ));
    }
    let mut config = defaults(ctx, parts[2], kind);
    if parts[2] == "cloudfront"
        && kind == "S3"
        && destination["deliveryDestinationConfiguration"]["destinationResourceArn"]
            .as_str()
            .is_some_and(|arn| arn.trim_end_matches('/').contains('/'))
    {
        config["s3DeliveryConfiguration"]["suffixPath"] = json!("");
    }
    doc.as_object_mut()
        .unwrap()
        .append(config.as_object_mut().unwrap());
    Ok(())
}

pub(super) fn describe(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let matches = |key: &str, value: &str| {
        input[key]
            .as_array()
            .is_none_or(|list| list.iter().any(|item| item == value))
    };
    let mut entries = Vec::new();
    for &(service, resource, logs) in SOURCES {
        if input["service"].as_str().is_some_and(|s| s != service)
            || !matches("resourceTypes", resource)
        {
            continue;
        }
        for &log in logs {
            if !matches("logTypes", log) {
                continue;
            }
            for kind in ["CWL", "FH", "S3"] {
                if !matches("deliveryDestinationTypes", kind) {
                    continue;
                }
                let config = defaults(ctx, service, kind);
                let mut fields = config["recordFields"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| json!({"name":name}))
                    .collect::<Vec<_>>();
                let mut formats = vec!["json"];
                let mut template = json!({"service":service,"resourceType":resource,"logType":log,"deliveryDestinationType":kind});
                if service == "cloudfront" {
                    // https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/standard-logging.html
                    let extra = "timestamp(ms) origin-fbl origin-lbl asn viewer-request-log-data viewer-response-log-data s-ip primary-distribution-id primary-distribution-dns-name r-host sr-reason x-edge-mqcs cmcd-encoded-bitrate cmcd-buffer-length cmcd-buffer-starvation cmcd-content-id cmcd-object-duration cmcd-deadline cmcd-measured-throughput cmcd-next-object-request cmcd-next-range-request cmcd-object-type cmcd-playback-rate cmcd-requested-maximum-throughput cmcd-streaming-format cmcd-session-id cmcd-stream-type cmcd-startup cmcd-top-bitrate cmcd-version";
                    fields.extend(extra.split_whitespace().map(|name| json!({"name":name})));
                    formats.extend(["plain", "w3c", "raw"]);
                    if kind == "S3" {
                        formats.push("parquet");
                    }
                }
                if kind == "S3" {
                    template["allowedSuffixPathFields"] = json!(suffix_fields(service));
                }
                template["allowedFields"] = Value::Array(fields);
                template["allowedOutputFormats"] = json!(formats);
                template["defaultDeliveryConfigValues"] = config;
                entries.push((format!("{service}/{resource}/{log}/{kind}"), template));
            }
        }
    }
    page(
        ctx,
        "DescribeConfigurationTemplates",
        input,
        ctx.partition(),
        entries,
        "configurationTemplates",
        false,
    )
}
