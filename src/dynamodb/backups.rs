//! Atomic on-demand snapshots independent of the lifetime of their source table.
use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreateBackup" {
        let name = required(input, "BackupName")?;
        if !(3..=255).contains(&name.len())
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        {
            return Err(invalid("Invalid BackupName"));
        }
        let table = load(db, ctx, required(input, "TableName")?).map_err(|error| {
            if error.code == "ResourceNotFoundException" {
                Error::new("TableNotFoundException", "Source table does not exist")
            } else {
                error
            }
        })?;
        let source = describe(db, &table)?;
        let at = (now() * 1_000_000.0).floor() / 1_000_000.0;
        let arn = format!(
            "{}/backup/{:016}-{}",
            required(&source, "TableArn")?,
            (at * 1000.0) as u64,
            uuid::Uuid::new_v4().simple()
        );
        let details = json!({"BackupArn":arn,"BackupName":name,"BackupSizeBytes":source["TableSizeBytes"],"BackupStatus":"AVAILABLE","BackupType":"USER","BackupCreationDateTime":at});
        let mut source_details = json!({"TableName":source["TableName"],"TableId":source["TableId"],"TableArn":source["TableArn"],"TableSizeBytes":source["TableSizeBytes"],"KeySchema":source["KeySchema"],"TableCreationDateTime":source["CreationDateTime"],"ProvisionedThroughput":source["ProvisionedThroughput"],"ItemCount":source["ItemCount"],"BillingMode":source["BillingModeSummary"]["BillingMode"]});
        if let Some(value) = source.get("OnDemandThroughput") {
            source_details["OnDemandThroughput"] = value.clone();
        }
        let mut features = json!({"TimeToLiveDescription":ttl::handle(db,&table,"DescribeTimeToLive",&json!({}))?["TimeToLiveDescription"]});
        for field in [
            "LocalSecondaryIndexes",
            "GlobalSecondaryIndexes",
            "SSEDescription",
        ] {
            if let Some(value) = source.get(field).filter(|value| !value.is_null()) {
                features[field] = value.clone();
            }
        }
        for field in ["LocalSecondaryIndexes", "GlobalSecondaryIndexes"] {
            for index in features
                .get_mut(field)
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                index
                    .as_object_mut()
                    .expect("stored index")
                    .retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "IndexName"
                                | "KeySchema"
                                | "Projection"
                                | "ProvisionedThroughput"
                                | "OnDemandThroughput"
                        )
                    });
            }
        }
        if source["StreamSpecification"]["StreamEnabled"] == true {
            features["StreamDescription"] = source["StreamSpecification"].clone();
        }
        let description = json!({"BackupDetails":details,"SourceTableDetails":source_details,"SourceTableFeatureDetails":features});
        db.execute("INSERT INTO dynamodb_backups(account,region,arn,table_name,created,description,source_description) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,arn,required(&source,"TableName")?,at,description.to_string(),source.to_string()])?;
        let id = db.last_insert_rowid();
        db.execute("INSERT INTO dynamodb_backup_items(backup_id,key,item,size) SELECT ?2,key,item,size FROM dynamodb_items WHERE table_id=?1",params![table.id,id])?;
        return Ok(json!({"BackupDetails":details}));
    }
    if action == "ListBackups" {
        return list(db, ctx, input);
    }
    let arn = required(input, "BackupArn")?;
    let row=db.query_row("SELECT id,description,source_description FROM dynamodb_backups WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))).optional()?.ok_or_else(||Error::new("BackupNotFoundException","Backup does not exist"))?;
    let mut description: Value = serde_json::from_str(&row.1)?;
    match action {
        "DescribeBackup" => Ok(json!({"BackupDescription":description})),
        "DeleteBackup" => {
            db.execute("DELETE FROM dynamodb_backups WHERE id=?1", [row.0])?;
            description["BackupDetails"]["BackupStatus"] = json!("DELETED");
            Ok(json!({"BackupDescription":description}))
        }
        "RestoreTableFromBackup" => {
            let source: Value = serde_json::from_str(&row.2)?;
            let mut restored = pitr::restored_table(db, ctx, input, &source).map_err(|error| {
                if error.code == "ResourceInUseException" {
                    Error::new("TableAlreadyExistsException", "Target table already exists")
                } else {
                    error
                }
            })?;
            db.execute("INSERT INTO dynamodb_items(table_id,key,item,size) SELECT ?2,key,item,size FROM dynamodb_backup_items WHERE backup_id=?1",params![row.0,restored.id])?;
            restored.description["RestoreSummary"] = json!({"SourceBackupArn":arn,"SourceTableArn":source["TableArn"],"RestoreDateTime":description["BackupDetails"]["BackupCreationDateTime"],"RestoreInProgress":false});
            save(db, &restored)?;
            Ok(json!({"TableDescription":describe(db,&restored)?}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let maximum = limit(input, "Limit", 100, 100)?;
    let kind = input["BackupType"].as_str().unwrap_or("USER");
    if !matches!(kind, "ALL" | "USER" | "SYSTEM" | "AWS_BACKUP") {
        return Err(invalid("Invalid BackupType"));
    }
    let bound = |key: &str, default: f64| -> Result<f64, Error> {
        input
            .get(key)
            .map(|v| {
                v.as_f64()
                    .filter(|n| n.is_finite() && *n >= 0.0)
                    .ok_or_else(|| invalid(format!("Invalid {key}")))
            })
            .unwrap_or(Ok(default))
    };
    let lower = bound("TimeRangeLowerBound", 0.0)?;
    let upper = bound("TimeRangeUpperBound", f64::MAX)?;
    if lower > upper {
        return Err(invalid(
            "TimeRangeLowerBound must not exceed TimeRangeUpperBound",
        ));
    }
    let table = input
        .get("TableName")
        .map(|_| required(input, "TableName"))
        .transpose()?;
    let start = input
        .get("ExclusiveStartBackupArn")
        .map(|_| required(input, "ExclusiveStartBackupArn"))
        .transpose()?
        .unwrap_or("");
    let mut statement=db.prepare("SELECT description FROM dynamodb_backups WHERE account=?1 AND region=?2 AND (?3 IS NULL OR table_name=?3 OR json_extract(description,'$.SourceTableDetails.TableArn')=?3) AND arn>?4 AND created>=?5 AND created<?6 ORDER BY arn LIMIT ?7")?;
    let mut summaries = Vec::new();
    if matches!(kind, "ALL" | "USER") {
        for row in statement.query_map(
            params![
                ctx.account,
                ctx.region,
                table,
                start,
                lower,
                upper,
                maximum + 1
            ],
            |r| r.get::<_, String>(0),
        )? {
            let description: Value = serde_json::from_str(&row?)?;
            let mut summary = description["BackupDetails"].clone();
            for field in ["TableName", "TableId", "TableArn"] {
                summary[field] = description["SourceTableDetails"][field].clone();
            }
            summaries.push(summary);
        }
    }
    let mut result = json!({});
    if summaries.len() > maximum as usize {
        summaries.pop();
        result["LastEvaluatedBackupArn"] = summaries.last().unwrap()["BackupArn"].clone();
    }
    result["BackupSummaries"] = json!(summaries);
    Ok(result)
}
