use super::*;

// Association results can arrive in a worker transaction. Coalesce all changed
// nodes in that transaction before writing either compliance view.
pub(super) fn flush(tx: &mut rusqlite::Transaction<'_>, endpoint: &str) -> Result<(), Error> {
    let scopes = tx
        .prepare_cached("SELECT DISTINCT account,region FROM ssm_compliance_pending WHERE dirty=1")?
        .query_map([], |row| {
            Ok(Context {
                account: row.get(0)?,
                region: row.get(1)?,
                endpoint: endpoint.into(),
                identity: None,
                access_key: String::new(),
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for ctx in scopes {
        deliver(tx, &ctx, &Value::Null)?;
    }
    Ok(())
}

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
        sync["LastSyncTime"] = json!(std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_secs_f64());
        // A failed destination must not discard a valid inventory upload or expose half a batch.
        let name = required(&sync, "SyncName")?.to_owned();
        let scope = params![ctx.account, ctx.region, name];
        let mut batch = tx.savepoint()?;
        let full = sync["LastStatus"] != "Successful";
        match export(&batch, ctx, &sync, if full { None } else { Some(input) }) {
            Ok(()) => {
                batch.commit()?;
                tx.execute(
                    "DELETE FROM ssm_compliance_pending WHERE account=?1 AND region=?2 AND name=?3",
                    scope,
                )?;
                sync["LastStatus"] = json!("Successful");
                sync["LastSuccessfulSyncTime"] = sync["LastSyncTime"].clone();
                sync.as_object_mut()
                    .unwrap()
                    .remove("LastSyncStatusMessage");
            }
            Err(error) => {
                batch.rollback()?;
                batch.commit()?;
                // Keep cleared node IDs for the next full retry, without retrying on every tick.
                tx.execute("UPDATE ssm_compliance_pending SET dirty=0 WHERE account=?1 AND region=?2 AND name=?3",scope)?;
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
    sync: &Value,
    update: Option<&Value>,
) -> Result<(), Error> {
    let destination = &sync["S3Destination"];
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
    let mut body = Vec::new();
    let mut write = |id: &str, kind: &str, mut item: Value| -> Result<(), Error> {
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
        Ok(())
    };
    if let Some(input) = update {
        if let Some(items) = input["Items"].as_array() {
            let id = required(input, "InstanceId")?;
            for item in items {
                let kind = required(item, "TypeName")?;
                if let Some(doc) = inventory::load(db, ctx, id, kind)? {
                    write(id, kind, doc)?;
                }
            }
        }
    } else {
        let mut query = db.prepare_cached(
            "SELECT instance,kind,document FROM ssm_inventory
            WHERE account=?1 AND region=?2 AND kind NOT IN (?3,?4)",
        )?;
        let [item, summary] = inventory::COMPLIANCE;
        let mut rows = query.query(params![ctx.account, ctx.region, item, summary])?;
        while let Some(row) = rows.next()? {
            write(
                &row.get::<_, String>(0)?,
                &row.get::<_, String>(1)?,
                serde_json::from_str(&row.get::<_, String>(2)?)?,
            )?;
        }
    }
    let mut pending = db.prepare_cached(
        "SELECT resource FROM ssm_compliance_pending WHERE account=?1 AND region=?2 AND name=?3",
    )?;
    let changed = pending
        .query_map(
            params![ctx.account, ctx.region, required(sync, "SyncName")?],
            |r| r.get::<_, String>(0),
        )?
        .collect::<Result<BTreeSet<_>, _>>()?;
    for kind in inventory::COMPLIANCE {
        // A cleared report no longer appears in a full scan. Keep its ID until
        // the destination has replaced the old object with an empty snapshot.
        let mut ids = changed.clone();
        if update.is_none() {
            ids.extend(inventory::ids(db, ctx, kind)?);
        }
        for id in ids {
            let doc = inventory::load(db, ctx, &id, kind)?.unwrap_or_else(|| json!({"Content":[]}));
            write(&id, kind, doc)?;
        }
    }
    Ok(())
}
