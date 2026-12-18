use super::*;

pub(super) fn deliver(
    tx: &mut rusqlite::Transaction<'_>,
    ctx: &Context,
    input: &Value,
) -> Result<(), Error> {
    let destinations=tx.prepare_cached("SELECT document FROM ssm_syncs WHERE account=?1 AND region=?2 AND kind='SyncToDestination' AND (?3 IS NULL OR name=?3)")?
        .query_map(params![ctx.account,ctx.region,input["SyncName"].as_str()],|r|r.get::<_,String>(0))?
        .collect::<Result<Vec<_>,_>>()?;
    for raw in destinations {
        let mut sync: Value = serde_json::from_str(&raw)?;
        sync["LastSyncTime"] = json!(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_secs_f64()
        );
        // A failed destination must not discard a valid inventory upload or expose half a batch.
        let mut batch = tx.savepoint()?;
        let full = sync["LastStatus"] != "Successful";
        match export(
            &batch,
            ctx,
            &sync["S3Destination"],
            if full { None } else { Some(input) },
        ) {
            Ok(()) => {
                batch.commit()?;
                sync["LastStatus"] = json!("Successful");
                sync["LastSuccessfulSyncTime"] = sync["LastSyncTime"].clone();
                sync.as_object_mut()
                    .unwrap()
                    .remove("LastSyncStatusMessage");
            }
            Err(error) => {
                batch.rollback()?;
                batch.commit()?;
                sync["LastStatus"] = json!("Failed");
                sync["LastSyncStatusMessage"] = json!(format!("{}: {}", error.code, error.message));
            }
        }
        tx.execute("UPDATE ssm_syncs SET document=?4 WHERE account=?1 AND region=?2 AND name=?3 AND kind='SyncToDestination'",params![ctx.account,ctx.region,required(&sync,"SyncName")?,sync.to_string()])?;
    }
    Ok(())
}

#[cfg(not(feature = "s3"))]
fn export(_: &Connection, _: &Context, _: &Value, _: Option<&Value>) -> Result<(), Error> {
    Err(Error::unsupported("Inventory delivery requires local S3"))
}

#[cfg(feature = "s3")]
fn export(
    db: &Connection,
    ctx: &Context,
    destination: &Value,
    update: Option<&Value>,
) -> Result<(), Error> {
    if destination.get("AWSKMSKeyARN").is_some()
        || destination.get("DestinationDataSharing").is_some()
    {
        return Err(Error::unsupported("Inventory KMS or shared destinations"));
    }
    let bucket = required(destination, "BucketName")?;
    let target = Context {
        region: required(destination, "Region")?.into(),
        ..ctx.clone()
    };
    crate::s3::destination_bucket(db, &target, bucket)?;
    let mut prefix = destination["Prefix"].as_str().unwrap_or("").to_owned();
    if !prefix.is_empty() && !prefix.ends_with('/') {
        prefix.push('/');
    }
    let mut query = if update.is_some() {
        db.prepare_cached("SELECT instance,kind,document FROM ssm_inventory WHERE account=?1 AND region=?2 AND instance=?3 AND kind IN (SELECT value FROM json_each(?4))")?
    } else {
        db.prepare_cached(
            "SELECT instance,kind,document FROM ssm_inventory WHERE account=?1 AND region=?2",
        )?
    };
    let mut rows = if let Some(input) = update {
        let kinds: Vec<_> = input["Items"]
            .as_array()
            .expect("validated inventory")
            .iter()
            .map(|item| &item["TypeName"])
            .collect();
        query.query(params![
            ctx.account,
            ctx.region,
            required(input, "InstanceId")?,
            serde_json::to_string(&kinds)?
        ])?
    } else {
        query.query(params![ctx.account, ctx.region])?
    };
    let mut body = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let kind: String = row.get(1)?;
        let mut item: Value = serde_json::from_str(
            row.get_ref(2)?
                .as_str()
                .map_err(|_| Error::internal("Invalid inventory"))?,
        )?;
        let resource = if id.starts_with("mi-") {
            "ManagedInstance"
        } else {
            "EC2Instance"
        };
        let key = format!(
            "{prefix}{kind}/accountid={}/region={}/resourcetype={resource}/{id}.json",
            ctx.account, ctx.region
        );
        body.clear();
        for entry in item["Content"].as_array_mut().expect("validated inventory") {
            let field = if kind == "AWS:InstanceInformation" {
                "InstanceId"
            } else {
                "ResourceId"
            };
            entry[field] = json!(id);
            serde_json::to_writer(&mut body, entry)?;
            body.push(b'\n');
        }
        crate::s3::put_delivery_object(db, &target, bucket, &key, &body, None, None, None)?;
    }
    Ok(())
}
