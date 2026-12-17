//! Transactional point-in-time history and restores into independent local tables.
use super::*;

pub(super) fn time() -> f64 {
    (now() * 1_000_000.0).floor() / 1_000_000.0
}

pub(super) fn handle(
    db: &Connection,
    table: &Table,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let at = time();
    if action == "UpdateContinuousBackups" {
        let spec = &input["PointInTimeRecoverySpecification"];
        let enabled = spec["PointInTimeRecoveryEnabled"]
            .as_bool()
            .ok_or_else(|| invalid("PointInTimeRecoveryEnabled must be a boolean"))?;
        let days = spec
            .get("RecoveryPeriodInDays")
            .map(|value| {
                value
                    .as_i64()
                    .filter(|days| (1..=35).contains(days))
                    .ok_or_else(|| invalid("RecoveryPeriodInDays must be from 1 to 35"))
            })
            .transpose()?;
        let previous: Option<i64> = db
            .query_row(
                "SELECT days FROM dynamodb_pitr WHERE table_id=?1",
                [table.id],
                |r| r.get(0),
            )
            .optional()?;
        if enabled {
            let days = days.or(previous).unwrap_or(35);
            if previous.is_some() {
                // Extending retention cannot recover history already outside the old window.
                db.execute("UPDATE dynamodb_pitr SET earliest=max(earliest,?2-days*86400,?2-?3*86400),days=?3,pruned=0 WHERE table_id=?1", params![table.id,at,days])?;
            } else {
                db.execute(
                    "INSERT INTO dynamodb_pitr(table_id,earliest,days,pruned) VALUES(?1,?2,?3,?2)",
                    params![table.id, at, days],
                )?;
                db.execute("INSERT INTO dynamodb_pitr_items(table_id,key,item,size,created) SELECT table_id,key,item,size,?2 FROM dynamodb_items WHERE table_id=?1", params![table.id,at])?;
                db.execute("INSERT INTO dynamodb_pitr_descriptions(table_id,description,created) VALUES(?1,?2,?3)", params![table.id,table.description.to_string(),at])?;
            }
        } else {
            db.execute("DELETE FROM dynamodb_pitr WHERE table_id=?1", [table.id])?;
        }
    }
    let config: Option<(f64, i64)> = db
        .query_row(
            "SELECT earliest,days FROM dynamodb_pitr WHERE table_id=?1",
            [table.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let recovery = match config {
        Some((earliest, days)) => {
            json!({"PointInTimeRecoveryStatus":"ENABLED","RecoveryPeriodInDays":days,"EarliestRestorableDateTime":earliest.max(at-days as f64*86400.0),"LatestRestorableDateTime":at})
        }
        None => json!({"PointInTimeRecoveryStatus":"DISABLED"}),
    };
    Ok(
        json!({"ContinuousBackupsDescription":{"ContinuousBackupsStatus":"ENABLED","PointInTimeRecoveryDescription":recovery}}),
    )
}

/// Finalize every change in one transaction with the same timestamp, including TTL and batches.
/// Keep the last version before the retention boundary as the baseline for later restores.
pub(super) fn finish(db: &Connection) -> Result<(), Error> {
    let at = time();
    db.execute(
        "UPDATE dynamodb_pitr_items SET created=?1 WHERE created IS NULL",
        [at],
    )?;
    db.execute(
        "UPDATE dynamodb_pitr_descriptions SET created=?1 WHERE created IS NULL",
        [at],
    )?;
    let mut statement = db.prepare(
        "SELECT table_id,max(earliest,?1-days*86400) FROM dynamodb_pitr WHERE pruned<=?1-60",
    )?;
    let due = statement
        .query_map([at], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, f64>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    for (id, cutoff) in due {
        db.execute("DELETE FROM dynamodb_pitr_items WHERE table_id=?1 AND created<?2 AND seq NOT IN (SELECT max(seq) FROM dynamodb_pitr_items WHERE table_id=?1 AND created<?2 GROUP BY key)", params![id,cutoff])?;
        db.execute("DELETE FROM dynamodb_pitr_descriptions WHERE table_id=?1 AND created<?2 AND seq!=(SELECT max(seq) FROM dynamodb_pitr_descriptions WHERE table_id=?1 AND created<?2)", params![id,cutoff])?;
        db.execute(
            "UPDATE dynamodb_pitr SET earliest=?2,pruned=?3 WHERE table_id=?1",
            params![id, cutoff, at],
        )?;
    }
    Ok(())
}

pub(super) fn window(db: &Connection, table: &Table) -> Result<(f64, f64), Error> {
    let config: Option<(f64, i64)> = db
        .query_row(
            "SELECT earliest,days FROM dynamodb_pitr WHERE table_id=?1",
            [table.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (earliest, days) = config.ok_or_else(|| {
        Error::new(
            "PointInTimeRecoveryUnavailableException",
            "Point-in-time recovery is not enabled",
        )
    })?;
    let latest = time();
    let earliest = earliest.max(latest - days as f64 * 86400.0);
    Ok((earliest, latest))
}

pub(super) const ITEMS_AT: &str = "SELECT key,item,size FROM dynamodb_pitr_items WHERE seq IN (SELECT max(seq) FROM dynamodb_pitr_items WHERE table_id=?1 AND created<=?2 GROUP BY key) AND item IS NOT NULL";

pub(super) fn restore(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let source = match (input.get("SourceTableName"), input.get("SourceTableArn")) {
        (Some(_), None) => required(input, "SourceTableName")?,
        (None, Some(_)) => required(input, "SourceTableArn")?,
        _ => {
            return Err(invalid(
                "Specify exactly one of SourceTableName and SourceTableArn",
            ));
        }
    };
    let table = load(db, ctx, source)?;
    let (earliest, latest) = window(db, &table)?;
    let use_latest = input
        .get("UseLatestRestorableTime")
        .map(|value| {
            value
                .as_bool()
                .ok_or_else(|| invalid("UseLatestRestorableTime must be a boolean"))
        })
        .transpose()?
        .unwrap_or(false);
    let at = if use_latest {
        if input.get("RestoreDateTime").is_some() {
            return Err(invalid(
                "UseLatestRestorableTime and RestoreDateTime cannot both be specified",
            ));
        }
        latest
    } else {
        input["RestoreDateTime"]
            .as_f64()
            .filter(|value| value.is_finite())
            .ok_or_else(|| {
                invalid("RestoreDateTime is required unless UseLatestRestorableTime is true")
            })?
    };
    if at < earliest || at > latest {
        return Err(Error::new(
            "InvalidRestoreTimeException",
            "RestoreDateTime must be within the restorable time range",
        ));
    }
    let description: String = db.query_row("SELECT description FROM dynamodb_pitr_descriptions WHERE table_id=?1 AND created<=?2 ORDER BY seq DESC LIMIT 1", params![table.id,at], |r|r.get(0))?;
    let description: Value = serde_json::from_str(&description)?;
    let mut restored = restored_table(db, ctx, input, &description)?;
    db.execute(&format!("INSERT INTO dynamodb_items(table_id,key,item,size) SELECT ?3,key,item,size FROM ({ITEMS_AT})"), params![table.id,at,restored.id])?;
    restored.description["RestoreSummary"] = json!({"SourceTableArn":table.description["TableArn"],"RestoreDateTime":at,"RestoreInProgress":false});
    save(db, &restored)?;
    Ok(json!({"TableDescription":describe(db,&restored)?}))
}

// Share schema/index and restore override validation with on-demand backups.
pub(super) fn restored_table(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    description: &Value,
) -> Result<Table, Error> {
    let billing = input
        .get("BillingModeOverride")
        .unwrap_or(&description["BillingModeSummary"]["BillingMode"]);
    let mut config = json!({"TableName":required(input,"TargetTableName")?,"KeySchema":description["KeySchema"],"AttributeDefinitions":description["AttributeDefinitions"],"BillingMode":billing,"TableClass":description["TableClassSummary"]["TableClass"]});
    for field in ["OnDemandThroughputOverride", "WarmThroughputOverride"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(field));
        }
    }
    if let Some(sse) = input.get("SSESpecificationOverride") {
        config["SSESpecification"] = sse.clone();
    }
    if billing == "PROVISIONED" {
        config["ProvisionedThroughput"] = input
            .get("ProvisionedThroughputOverride")
            .unwrap_or(&description["ProvisionedThroughput"])
            .clone();
    } else if input.get("ProvisionedThroughputOverride").is_some() {
        return Err(invalid(
            "On-demand tables do not accept provisioned throughput",
        ));
    }
    for (field, override_field) in [
        ("GlobalSecondaryIndexes", "GlobalSecondaryIndexOverride"),
        ("LocalSecondaryIndexes", "LocalSecondaryIndexOverride"),
    ] {
        let indexes = input
            .get(override_field)
            .or_else(|| description.get(field).filter(|value| !value.is_null()));
        if let Some(indexes) = indexes {
            let indexes = indexes
                .as_array()
                .ok_or_else(|| invalid("Index override must be an array"))?;
            let mut restored = Vec::new();
            for index in indexes {
                let name = required(index, "IndexName")?;
                if !description[field]
                    .as_array()
                    .is_some_and(|indexes| indexes.iter().any(|index| index["IndexName"] == name))
                {
                    return Err(invalid(
                        "Restores can only include indexes present at the restore point",
                    ));
                }
                if field == "GlobalSecondaryIndexes"
                    && billing == "PAY_PER_REQUEST"
                    && input.get(override_field).is_some()
                    && index.get("ProvisionedThroughput").is_some()
                {
                    return Err(invalid(
                        "On-demand indexes do not accept provisioned throughput",
                    ));
                }
                let mut value = json!({"IndexName":name,"KeySchema":index["KeySchema"],"Projection":index["Projection"]});
                if field == "GlobalSecondaryIndexes" && billing == "PROVISIONED" {
                    value["ProvisionedThroughput"] = index
                        .get("ProvisionedThroughput")
                        .unwrap_or(&config["ProvisionedThroughput"])
                        .clone();
                }
                for unsupported in ["OnDemandThroughput", "WarmThroughput"] {
                    if input.get(override_field).is_some() && index.get(unsupported).is_some() {
                        return Err(Error::unsupported(unsupported));
                    }
                }
                restored.push(value);
            }
            config[field] = json!(restored);
        }
    }
    // Excluding indexes also excludes attribute definitions used only by those indexes.
    let mut names = indexes::schema(&config["KeySchema"])?;
    for field in ["GlobalSecondaryIndexes", "LocalSecondaryIndexes"] {
        for index in config[field].as_array().into_iter().flatten() {
            names.extend(indexes::schema(&index["KeySchema"])?);
        }
    }
    config["AttributeDefinitions"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Invalid stored attribute definitions"))?
        .retain(|definition| {
            definition["AttributeName"]
                .as_str()
                .is_some_and(|name| names.contains(name))
        });
    create(db, ctx, &config)?;
    load(db, ctx, required(input, "TargetTableName")?)
}
