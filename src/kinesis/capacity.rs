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
