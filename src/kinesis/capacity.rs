use super::*;

pub(super) fn account(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM kinesis_account_settings WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    let mut value: Value = saved
        .map(|v| serde_json::from_str(&v))
        .transpose()?
        .unwrap_or_else(|| json!({"Status":"DISABLED"}));
    if value["Status"] == "ENABLED_UNTIL_EARLIEST_ALLOWED_END"
        && value["EarliestAllowedEndAt"]
            .as_f64()
            .is_some_and(|end| end <= now())
    {
        value["Status"] = json!("DISABLED");
        value["EndedAt"] = value["EarliestAllowedEndAt"].clone();
    }
    Ok(value)
}
pub(super) fn update_account(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let status = required(&input["MinimumThroughputBillingCommitment"], "Status")?;
    let mut value = account(db, ctx)?;
    match status {
        "ENABLED" => {
            if value["Status"] == "DISABLED" {
                let time = (now() * 1000.0).floor() / 1000.0;
                value = json!({"Status":"ENABLED","StartedAt":time,"EarliestAllowedEndAt":time+86400.0});
            } else {
                value["Status"] = json!("ENABLED");
            }
        }
        "DISABLED" => {
            if value["Status"] != "DISABLED" {
                if value["EarliestAllowedEndAt"]
                    .as_f64()
                    .is_some_and(|end| end > now())
                {
                    value["Status"] = json!("ENABLED_UNTIL_EARLIEST_ALLOWED_END");
                } else {
                    value["Status"] = json!("DISABLED");
                    value["EndedAt"] = json!(now());
                }
            }
        }
        _ => {
            return Err(invalid(
                "Invalid minimum throughput billing commitment Status",
            ));
        }
    }
    db.execute("INSERT INTO kinesis_account_settings(account,region,document) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,value.to_string()])?;
    Ok(json!({"MinimumThroughputBillingCommitment":value}))
}
pub(super) fn strategy(input: &Value, mode: &str) -> Result<String, Error> {
    let strategy = match input.get("RecordDistributionStrategy") {
        None => "USER_PARTITION_KEY",
        Some(v) => v
            .as_str()
            .ok_or_else(|| invalid("Invalid RecordDistributionStrategy"))?,
    };
    if !matches!(strategy, "AUTO" | "USER_PARTITION_KEY")
        || (strategy == "AUTO" && mode != "ON_DEMAND")
    {
        return Err(invalid(
            "AUTO requires an on-demand stream; strategy must be AUTO or USER_PARTITION_KEY",
        ));
    }
    Ok(strategy.to_owned())
}
pub(super) fn warm(
    db: &Connection,
    ctx: &Context,
    mode: &str,
    input: &Value,
) -> Result<u64, Error> {
    if mode != "ON_DEMAND" || account(db, ctx)?["Status"] == "DISABLED" {
        return Err(invalid(
            "Warm throughput requires an on-demand stream and an enabled minimum throughput billing commitment",
        ));
    }
    if input.get("WarmThroughputMiBps").is_none() {
        return Err(invalid("WarmThroughputMiBps is required"));
    }
    number(input, "WarmThroughputMiBps", 0, 0, 10240)
}
pub(super) fn describe(db: &Connection, ctx: &Context, doc: &mut Value) -> Result<(), Error> {
    if doc["StreamModeDetails"]["StreamMode"] == "ON_DEMAND"
        && account(db, ctx)?["Status"] != "DISABLED"
    {
        if doc.get("WarmThroughput").is_none() {
            doc["WarmThroughput"] = json!({"CurrentMiBps":4,"TargetMiBps":4});
        }
    } else {
        doc.as_object_mut().unwrap().remove("WarmThroughput");
    }
    if doc.get("RecordDistributionStrategy").is_none() {
        doc["RecordDistributionStrategy"] = json!("USER_PARTITION_KEY");
    }
    Ok(())
}

pub(super) fn settle(db: &Connection, ctx: &Context) -> Result<(), Error> {
    db.execute("UPDATE kinesis_streams SET document=json_set(document,'$.StreamStatus','ACTIVE','$.WarmThroughput.CurrentMiBps',json_extract(document,'$.WarmThroughput.TargetMiBps')),warm_ready=NULL WHERE account=?1 AND region=?2 AND warm_ready<=?3",params![ctx.account,ctx.region,now()])?;
    Ok(())
}

const ON_DEMAND_LIMIT: u32 = 50;

// Default per-account quotas from https://docs.aws.amazon.com/general/latest/gr/ak.html
fn shard_limit(region: &str) -> u64 {
    match region {
        "us-east-1" | "us-west-2" | "eu-west-1" => 20_000,
        "us-east-2" | "ap-northeast-1" | "ap-south-1" | "ap-southeast-1" | "ap-southeast-2"
        | "eu-central-1" | "eu-west-3" => 6_000,
        _ => 1_000,
    }
}

// The stream document's open count is updated atomically with every reshard.
// On-demand shards are visible in DescribeLimits but don't use provisioned quota.
fn usage(db: &Connection, ctx: &Context) -> Result<(u32, u32, u32), Error> {
    Ok(db.query_row(
        "SELECT coalesce(sum(shards),0), coalesce(sum(shards) FILTER (WHERE mode='PROVISIONED'),0),
                count(*) FILTER (WHERE mode='ON_DEMAND')
         FROM (SELECT json_extract(document,'$.OpenShardCount') AS shards,
                      json_extract(document,'$.StreamModeDetails.StreamMode') AS mode
               FROM kinesis_streams WHERE account=?1 AND region=?2)",
        params![ctx.account, ctx.region],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?)
}

pub(super) fn limits(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    channels::settle(db)?;
    let (open, _, demand) = usage(db, ctx)?;
    let channels: u32 = db.query_row(
        "SELECT count(*) FROM kinesis_channels WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region],
        |row| row.get(0),
    )?;
    // One general-purpose S3 delivery per on-demand stream. The separate
    // streaming-table delivery slot is not implemented by the local runtime.
    Ok(
        json!({"OpenShardCount":open,"ShardLimit":shard_limit(&ctx.region),
        "OnDemandStreamCount":demand,"OnDemandStreamCountLimit":ON_DEMAND_LIMIT,
        "ChannelCount":channels,"ChannelCountLimit":ON_DEMAND_LIMIT}),
    )
}

pub(super) fn admit(db: &Connection, ctx: &Context, mode: &str, shards: u64) -> Result<(), Error> {
    let (_, provisioned, demand) = usage(db, ctx)?;
    if mode == "ON_DEMAND" {
        if demand >= ON_DEMAND_LIMIT {
            return Err(Error::new(
                "LimitExceededException",
                "On-demand stream quota exceeded",
            ));
        }
    } else if u64::from(provisioned) + shards > shard_limit(&ctx.region) {
        return Err(Error::new(
            "LimitExceededException",
            "Provisioned shard quota exceeded",
        ));
    }
    Ok(())
}
