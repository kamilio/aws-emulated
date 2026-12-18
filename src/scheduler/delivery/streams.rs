use super::*;
use base64::engine::general_purpose::STANDARD;

pub(super) fn validate(ctx: &Context, target: &Value, batch: bool) -> Result<(), Error> {
    if target.get("KinesisParameters").is_some() {
        return Err(invalid(
            "Kinesis parameters belong in universal target Input",
        ));
    }
    let input: Value = serde_json::from_str(required(target, "Input")?)
        .map_err(|_| invalid("Expected a Kinesis request"))?;
    if input.get("StreamId").is_some() {
        return Err(Error::unsupported("Kinesis StreamId addressing"));
    }
    if input.as_object().is_none_or(|fields| {
        fields.keys().any(|key| match key.as_str() {
            "StreamName" | "StreamARN" => false,
            "Records" => !batch,
            "Data" | "PartitionKey" | "ExplicitHashKey" | "SequenceNumberForOrdering" => batch,
            _ => true,
        })
    }) {
        return Err(invalid("Invalid Kinesis request fields"));
    }
    let valid_name = |name: &str| {
        (1..=128).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    };
    if let Some(name) = input.get("StreamName")
        && !name.as_str().is_some_and(valid_name)
    {
        return Err(invalid("Invalid Kinesis StreamName"));
    }
    if let Some(arn) = input.get("StreamARN") {
        let prefix = format!(
            "arn:{}:kinesis:{}:{}:stream/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let name = arn
            .as_str()
            .and_then(|arn| arn.strip_prefix(&prefix))
            .filter(|name| valid_name(name))
            .ok_or_else(|| invalid("StreamARN must identify a local Kinesis stream"))?;
        if input.get("StreamName").is_some_and(|value| value != name) {
            return Err(invalid("StreamName and StreamARN disagree"));
        }
    } else if input.get("StreamName").is_none() {
        return Err(invalid("StreamName or StreamARN is required"));
    }
    let records = if batch {
        input["Records"]
            .as_array()
            .filter(|records| (1..=500).contains(&records.len()))
            .ok_or_else(|| invalid("PutRecords requires 1 to 500 records"))?
            .as_slice()
    } else {
        std::slice::from_ref(&input)
    };
    for record in records {
        if batch
            && record.as_object().is_none_or(|fields| {
                fields
                    .keys()
                    .any(|key| !matches!(key.as_str(), "Data" | "PartitionKey" | "ExplicitHashKey"))
            })
        {
            return Err(invalid("Invalid PutRecords record fields"));
        }
        if let Some(key) = record.get("PartitionKey")
            && !key
                .as_str()
                .is_some_and(|key| (1..=256).contains(&key.chars().count()))
        {
            return Err(invalid(
                "Kinesis PartitionKey must contain 1 to 256 characters",
            ));
        }
        let data = record["Data"]
            .as_str()
            .ok_or_else(|| invalid("Kinesis Data must be a base64 string"))?;
        STANDARD
            .decode(data)
            .map_err(|_| invalid("Invalid base64 Kinesis Data"))?;

        if let Some(hash) = record.get("ExplicitHashKey") {
            let hash = hash
                .as_str()
                .ok_or_else(|| invalid("Invalid ExplicitHashKey"))?;
            if !(1..=39).contains(&hash.len())
                || !hash.bytes().all(|b| b.is_ascii_digit())
                || hash.len() > 1 && hash.starts_with('0')
                || hash.parse::<u128>().is_err()
            {
                return Err(invalid("Invalid ExplicitHashKey"));
            }
        }
        if let Some(sequence) = record.get("SequenceNumberForOrdering")
            && !sequence.as_str().is_some_and(|sequence| {
                (1..=129).contains(&sequence.len()) && sequence.bytes().all(|b| b.is_ascii_digit())
            })
        {
            return Err(invalid("Invalid SequenceNumberForOrdering"));
        }
    }
    Ok(())
}

#[cfg(any(feature = "kinesis", feature = "discovery"))]
pub(super) fn action(request: &Value) -> &'static str {
    if request.get("Records").is_some() {
        "PutRecords"
    } else {
        "PutRecord"
    }
}
