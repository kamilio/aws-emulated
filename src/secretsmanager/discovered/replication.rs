use super::*;

/// Complete durable regional copies. Call periodically when embedding discovery.
/// Missing discovery leaves pending work intact; explicit KMS builds use local keys.
pub async fn deliver(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    if services.is_none() && !cfg!(feature = "kms") {
        return Ok(());
    }
    let jobs = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT j.arn,j.region,s.account,s.region FROM secret_replication_jobs j JOIN secrets s ON s.arn=j.arn WHERE j.available<=?1 ORDER BY j.available LIMIT 32")?;
        query
            .query_map([now()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (arn, region, account, primary_region) in jobs {
        let ctx = Context {
            account,
            region: primary_region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = copy(store, &ctx, &arn, &region, services).await {
            tracing::warn!(%error, "Secret replication checkpoint will retry");
        }
        // Rotate unfinished jobs so unavailable encrypted copies cannot starve
        // other regions or plaintext copies in a later batch.
        store.lock()?.execute(
            "UPDATE secret_replication_jobs SET available=MAX(available,?3) WHERE arn=?1 AND region=?2",
            params![arn, region, now() + 5.0],
        )?;
    }
    Ok(())
}

pub(super) async fn flush(
    store: &Store,
    ctx: &Context,
    arn: &str,
    services: &Discovery,
) -> Result<(), Error> {
    let regions = {
        let db = store.lock()?;
        let mut query =
            db.prepare("SELECT region FROM secret_replication_jobs WHERE arn=?1 ORDER BY region")?;
        query
            .query_map([arn], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for region in regions {
        copy(store, ctx, arn, &region, Some(services)).await?;
    }
    Ok(())
}

fn existing(db: &Connection, ctx: &Context, name: &str) -> Result<Option<Value>, Error> {
    match load(db, ctx, name) {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.code == "ResourceNotFoundException" => Ok(None),
        Err(error) => Err(error),
    }
}

fn job(db: &Connection, arn: &str, region: &str) -> Result<Option<(String, bool)>, Error> {
    Ok(db
        .query_row(
            "SELECT generation,overwrite FROM secret_replication_jobs WHERE arn=?1 AND region=?2",
            params![arn, region],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

// Access dates are independent read-side metadata, and must survive delayed copies.
fn without_access(value: &Value) -> Value {
    let mut value = value.clone();
    value
        .as_object_mut()
        .expect("secret document")
        .remove("LastAccessedDate");
    value
}

fn preserve_access(value: &mut Value, current: Option<&Value>) {
    value
        .as_object_mut()
        .expect("secret document")
        .remove("LastAccessedDate");
    if let Some(date) = current.and_then(|value| value.get("LastAccessedDate")) {
        value["LastAccessedDate"] = date.clone();
    }
}

async fn prepare(
    ctx: &Context,
    source: &Value,
    target: &Value,
    old: Option<&Value>,
    previous: &BTreeMap<String, Value>,
    mut values: BTreeMap<String, Value>,
    overwrite: bool,
    services: &Discovery,
) -> Result<(Value, BTreeMap<String, Value>), Error> {
    let target_ctx = local_replication::target_context(ctx, required(target, "Region")?)?;
    let arn = local_replication::regional_arn(source, &target_ctx.region)?;
    let same = local_replication::check_target(ctx, &arn, old, overwrite)?;
    let mut replica = local_replication::replica_metadata(ctx, source, &arn, old);
    if let Some(key) = local_replication::replica_key(source, target) {
        replica["KmsKeyId"] = json!(resolve_key(&target_ctx, &json!(key), services).await?);
    }
    for (id, version) in &mut values {
        let old = previous.get(id).filter(|_| same);
        let payload = if let Some(old) = old.filter(|old| old["KmsKeyId"] == replica["KmsKeyId"]) {
            old.clone()
        } else {
            let value = match read_value(ctx, required(source, "ARN")?, id, version, services).await
            {
                Ok(value) => value,
                Err(error) if error.code == "DecryptionFailure" && old.is_some() => {
                    read_value(
                        &target_ctx,
                        &arn,
                        id,
                        old.expect("replica version"),
                        services,
                    )
                    .await?
                }
                Err(error) => return Err(error),
            };
            encrypted_value(&target_ctx, &replica, id, &value, services).await?
        };
        for field in ["SecretString", "SecretBinary", "KmsKeyId", "KmsCiphertext"] {
            version.as_object_mut().expect("version").remove(field);
            if let Some(value) = payload.get(field) {
                version[field] = value.clone();
            }
        }
        preserve_access(version, old);
    }
    Ok((replica, values))
}

async fn copy(
    store: &Store,
    ctx: &Context,
    arn: &str,
    region: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let target_ctx = local_replication::target_context(ctx, region)?;
    for _ in 0..3 {
        let (generation, overwrite, source, target, old, previous, values) = {
            let mut db = store.lock()?;
            let Some((generation, overwrite)) = job(&db, arn, region)? else {
                return Ok(());
            };
            let source = load(&db, ctx, arn)?;
            let target = source["ReplicationStatus"]
                .as_array()
                .and_then(|rows| rows.iter().find(|row| row["Region"] == region))
                .cloned()
                .ok_or_else(|| Error::internal("Missing replication status"))?;
            if cfg!(feature = "kms") {
                // State created by standalone services also recovers in combined builds.
                let tx = db.transaction()?;
                let status = local_replication::copy_status(&tx, ctx, &source, &target, overwrite)?;
                finish(&tx, source, status, region)?;
                tx.commit()?;
                return Ok(());
            }
            let old = existing(&db, &target_ctx, required(&source, "Name")?)?;
            let replica_arn = local_replication::regional_arn(&source, region)?;
            let previous = versions(&db, &replica_arn)?;
            let values = versions(&db, arn)?;
            (generation, overwrite, source, target, old, previous, values)
        };
        let Some(services) = services else {
            return Ok(());
        };
        let prepared = prepare(
            ctx,
            &source,
            &target,
            old.as_ref(),
            &previous,
            values,
            overwrite,
            services,
        )
        .await;
        if prepared
            .as_ref()
            .is_err_and(|error| error.code == "ServiceDisabled")
        {
            return Ok(());
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        // Every primary mutation changes the generation. Removal/promotion cancels it.
        if job(&tx, arn, region)?.is_none_or(|(current, _)| current != generation) {
            continue;
        }
        let source = load(&tx, ctx, arn)?;
        let current = existing(&tx, &target_ctx, required(&source, "Name")?)?;
        let replica_arn = local_replication::regional_arn(&source, region)?;
        let current_values = versions(&tx, &replica_arn)?;
        if current.as_ref().map(without_access) != old.as_ref().map(without_access)
            || current_values.len() != previous.len()
            || previous.iter().any(|(id, value)| {
                current_values
                    .get(id)
                    .is_none_or(|current| without_access(current) != without_access(value))
            })
        {
            continue;
        }
        tx.execute_batch("SAVEPOINT discovered_replica")?;
        let result = prepared.and_then(|(mut replica, mut values)| {
            preserve_access(&mut replica, current.as_ref());
            let same = current
                .as_ref()
                .is_some_and(|old| old["ARN"] == replica_arn && old["PrimaryRegion"] == ctx.region);
            for (id, value) in &mut values {
                preserve_access(value, current_values.get(id).filter(|_| same));
            }
            local_replication::store_replica(
                &tx,
                &target_ctx,
                &replica,
                &values,
                current.as_ref(),
                &current_values,
            )
        });
        let mut status = target;
        match result {
            Ok(()) => {
                tx.execute_batch("RELEASE SAVEPOINT discovered_replica")?;
                status["Status"] = json!("InSync");
                status["StatusMessage"] = json!("Replication succeeded.");
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO SAVEPOINT discovered_replica; RELEASE SAVEPOINT discovered_replica")?;
                status["Status"] = json!("Failed");
                status["StatusMessage"] = json!(error.message);
            }
        }
        finish(&tx, source, status, region)?;
        tx.commit()?;
        return Ok(());
    }
    // Concurrent mutations remain durable and will be retried by the worker.
    Ok(())
}

fn finish(db: &Connection, mut source: Value, status: Value, region: &str) -> Result<(), Error> {
    if let Some(rows) = source["ReplicationStatus"].as_array_mut() {
        if let Some(row) = rows.iter_mut().find(|row| row["Region"] == region) {
            *row = status;
        }
    }
    save(db, &source)?;
    db.execute(
        "DELETE FROM secret_replication_jobs WHERE arn=?1 AND region=?2",
        params![required(&source, "ARN")?, region],
    )?;
    Ok(())
}
