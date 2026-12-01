use super::*;

pub(super) fn writable(secret: &Value) -> Result<(), Error> {
    if secret.get("PrimaryRegion").is_some() {
        return Err(Error::new(
            "InvalidRequestException",
            "Modify the primary secret instead of its replica",
        ));
    }
    Ok(())
}

pub(super) fn target_context(ctx: &Context, region: &str) -> Result<Context, Error> {
    let parts: Vec<_> = region.split('-').collect();
    let target = Context {
        region: region.into(),
        ..ctx.clone()
    };
    if !(3..=5).contains(&parts.len())
        || region.len() > 32
        || region == ctx.region
        || target.partition() != ctx.partition()
        || !matches!(
            parts[0],
            "af" | "ap" | "ca" | "cn" | "eu" | "il" | "me" | "mx" | "sa" | "us"
        )
        || !parts[1..parts.len() - 1]
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_lowercase()))
        || parts
            .last()
            .and_then(|part| part.parse::<u16>().ok())
            .is_none_or(|number| number == 0)
    {
        return Err(invalid(
            "Replica regions must be distinct from the primary region and in its partition",
        ));
    }
    Ok(target)
}

pub(super) fn regional_arn(secret: &Value, region: &str) -> Result<String, Error> {
    let mut parts: Vec<_> = required(secret, "ARN")?.splitn(6, ':').collect();
    parts[3] = region;
    Ok(parts.join(":"))
}

pub(super) fn add(
    db: &Connection,
    ctx: &Context,
    secret: &mut Value,
    input: &Value,
    deferred: bool,
) -> Result<Value, Error> {
    writable(secret)?;
    active(secret)?;
    let targets = input["AddReplicaRegions"]
        .as_array()
        .filter(|rows| !rows.is_empty())
        .ok_or_else(|| invalid("AddReplicaRegions must contain at least one region"))?;
    let overwrite = match input.get("ForceOverwriteReplicaSecret") {
        None => false,
        Some(value) => value
            .as_bool()
            .ok_or_else(|| invalid("ForceOverwriteReplicaSecret must be a boolean"))?,
    };
    let mut regions = BTreeSet::new();
    for target in targets {
        let region = required(target, "Region")?;
        target_context(ctx, region)?;
        if !regions.insert(region) {
            return Err(invalid("Replica regions must be unique"));
        }
        if let Some(key) = target.get("KmsKeyId") {
            if key
                .as_str()
                .is_none_or(|id| id.is_empty() || id.len() > 2048)
            {
                return Err(invalid("Invalid replica KmsKeyId"));
            }
        }
    }
    let mut statuses = secret["ReplicationStatus"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    for target in targets {
        let region = required(target, "Region")?;
        statuses.retain(|row| row["Region"] != region);
        statuses.push(if deferred {
            enqueue(db, secret, target, Some(overwrite))?
        } else {
            copy_status(db, ctx, secret, target, overwrite)?
        });
    }
    statuses.sort_by(|a, b| a["Region"].as_str().cmp(&b["Region"].as_str()));
    secret["ReplicationStatus"] = json!(statuses);
    secret["LastChangedDate"] = json!(now());
    save(db, secret)?;
    let mut result = identity(secret);
    result["ReplicationStatus"] = secret["ReplicationStatus"].clone();
    Ok(result)
}

pub(super) fn copy_status(
    db: &Connection,
    ctx: &Context,
    source: &Value,
    target: &Value,
    overwrite: bool,
) -> Result<Value, Error> {
    db.execute_batch("SAVEPOINT secrets_replica")?;
    let result = copy(db, ctx, source, target, overwrite);
    let mut status = json!({"Region":target["Region"]});
    if let Some(key) = target.get("KmsKeyId") {
        status["KmsKeyId"] = key.clone();
    }
    match result {
        Ok(()) => {
            db.execute_batch("RELEASE SAVEPOINT secrets_replica")?;
            status["Status"] = json!("InSync");
            status["StatusMessage"] = json!("Replication succeeded.");
        }
        Err(error) => {
            db.execute_batch(
                "ROLLBACK TO SAVEPOINT secrets_replica; RELEASE SAVEPOINT secrets_replica",
            )?;
            status["Status"] = json!("Failed");
            status["StatusMessage"] = json!(error.message);
        }
    }
    db.execute(
        "DELETE FROM secret_replication_jobs WHERE arn=?1 AND region=?2",
        params![required(source, "ARN")?, required(target, "Region")?],
    )?;
    Ok(status)
}

fn copy(
    db: &Connection,
    ctx: &Context,
    source: &Value,
    target: &Value,
    overwrite: bool,
) -> Result<(), Error> {
    let target_ctx = target_context(ctx, required(target, "Region")?)?;
    let arn = regional_arn(source, &target_ctx.region)?;
    let existing = match load(db, &target_ctx, required(source, "Name")?) {
        Ok(value) => Some(value),
        Err(error) if error.code == "ResourceNotFoundException" => None,
        Err(error) => return Err(error),
    };
    let same_replica = check_target(ctx, &arn, existing.as_ref(), overwrite)?;
    let mut replica = replica_metadata(ctx, source, &arn, existing.as_ref());
    if let Some(key) = replica_key(source, target) {
        replica["KmsKeyId"] = json!(resolve_key(db, &target_ctx, key)?);
    }
    let mut values = versions(db, required(source, "ARN")?)?;
    let previous = versions(db, &arn)?;
    for (id, version) in &mut values {
        // Version IDs identify immutable values. Reuse only this primary's own
        // replica: a promoted or unrelated secret can hold different data under
        // the same client-supplied version token.
        let old = previous.get(id).filter(|_| same_replica);
        let plaintext = if old.is_some_and(|old| old["KmsKeyId"] == replica["KmsKeyId"]) {
            None
        } else {
            Some(
                match read_value(db, ctx, required(source, "ARN")?, id, version) {
                    Ok(value) => value,
                    Err(error) if error.code == "DecryptionFailure" && old.is_some() => {
                        // A retired source key need not strand a value that was
                        // already copied under an accessible regional key.
                        read_value(
                            db,
                            &target_ctx,
                            &arn,
                            id,
                            old.expect("existing replica version"),
                        )?
                    }
                    Err(error) => return Err(error),
                },
            )
        };
        let payload = plaintext.as_ref().or(old).expect("replica payload");
        for field in ["SecretString", "SecretBinary", "KmsCiphertext", "KmsKeyId"] {
            version.as_object_mut().expect("version").remove(field);
            if let Some(value) = payload.get(field) {
                version[field] = value.clone();
            }
        }
        version
            .as_object_mut()
            .expect("version")
            .remove("LastAccessedDate");
        if let Some(accessed) = old.and_then(|old| old.get("LastAccessedDate")) {
            version["LastAccessedDate"] = accessed.clone();
        }
        if plaintext.is_some() {
            encrypt_value(db, &target_ctx, &replica, id, version)?;
        }
    }
    store_replica(
        db,
        &target_ctx,
        &replica,
        &values,
        existing.as_ref(),
        &previous,
    )
}

pub(super) fn check_target(
    ctx: &Context,
    arn: &str,
    existing: Option<&Value>,
    overwrite: bool,
) -> Result<bool, Error> {
    if existing.is_some_and(|secret| secret.get("OwningService").is_some()) {
        return Err(Error::new(
            "InvalidRequestException",
            "A service-managed secret cannot be overwritten by replication",
        ));
    }
    let same = existing.is_some_and(|old| old["ARN"] == arn && old["PrimaryRegion"] == ctx.region);
    if existing.is_some() && !same && !overwrite {
        return Err(Error::new(
            "ResourceExistsException",
            "An unrelated secret already exists in the replica region",
        ));
    }
    Ok(same)
}

pub(super) fn replica_metadata(
    ctx: &Context,
    source: &Value,
    arn: &str,
    existing: Option<&Value>,
) -> Value {
    let mut replica = source.clone();
    for field in [
        "ReplicationStatus",
        "KmsKeyId",
        "LastAccessedDate",
        "VersionIdsToStages",
    ] {
        replica.as_object_mut().expect("secret").remove(field);
    }
    replica["ARN"] = json!(arn);
    replica["PrimaryRegion"] = json!(ctx.region);
    if let Some(accessed) = existing.and_then(|old| old.get("LastAccessedDate")) {
        replica["LastAccessedDate"] = accessed.clone();
    }
    replica
}

pub(super) fn replica_key<'a>(source: &Value, target: &'a Value) -> Option<&'a str> {
    target["KmsKeyId"]
        .as_str()
        .or_else(|| source.get("KmsKeyId").map(|_| "alias/aws/secretsmanager"))
}

pub(super) fn store_replica(
    db: &Connection,
    ctx: &Context,
    replica: &Value,
    values: &BTreeMap<String, Value>,
    existing: Option<&Value>,
    previous: &BTreeMap<String, Value>,
) -> Result<(), Error> {
    let arn = required(replica, "ARN")?;
    // The caller's transaction/savepoint also protects explicitly overwritten secrets.
    if let Some(old) = existing
        && old["ARN"] != arn
    {
        db.execute("DELETE FROM secrets WHERE arn=?1", [required(old, "ARN")?])?;
    }
    // A promoted secret can have its own pending copies before a force overwrite.
    // Becoming a replica cancels those copies, including any remote work in flight.
    db.execute("DELETE FROM secret_replication_jobs WHERE arn=?1", [arn])?;
    db.execute("INSERT INTO secrets(arn,account,region,name,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(arn) DO UPDATE SET document=excluded.document",params![arn,ctx.account,ctx.region,required(replica,"Name")?,replica.to_string()])?;
    save_versions(db, arn, values)?;
    for id in previous.keys().filter(|id| !values.contains_key(*id)) {
        db.execute(
            "DELETE FROM secret_versions WHERE arn=?1 AND id=?2",
            params![arn, id],
        )?;
    }
    Ok(())
}

fn enqueue(
    db: &Connection,
    source: &Value,
    target: &Value,
    overwrite: Option<bool>,
) -> Result<Value, Error> {
    let arn = required(source, "ARN")?;
    let region = required(target, "Region")?;
    let overwrite = match overwrite {
        Some(value) => value,
        None => db
            .query_row(
                "SELECT overwrite FROM secret_replication_jobs WHERE arn=?1 AND region=?2",
                params![arn, region],
                |row| row.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false),
    };
    // Let the initiating request finish first; interrupted work becomes eligible
    // for the recovery worker after five seconds.
    db.execute("INSERT INTO secret_replication_jobs(arn,region,generation,overwrite,available) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(arn,region) DO UPDATE SET generation=excluded.generation,overwrite=excluded.overwrite,available=excluded.available", params![arn,region,uuid::Uuid::new_v4().to_string(),overwrite,now()+5.0])?;
    let mut status =
        json!({"Region":region,"Status":"InProgress","StatusMessage":"Replication is pending."});
    if let Some(key) = target.get("KmsKeyId") {
        status["KmsKeyId"] = key.clone();
    }
    Ok(status)
}

pub(super) fn synchronize(
    db: &Connection,
    ctx: &Context,
    secret: &mut Value,
    deferred: bool,
) -> Result<(), Error> {
    let Some(mut statuses) = secret["ReplicationStatus"].as_array().cloned() else {
        return Ok(());
    };
    for status in &mut statuses {
        if matches!(status["Status"].as_str(), Some("InSync" | "InProgress")) {
            *status = if deferred {
                enqueue(db, secret, status, None)?
            } else {
                copy_status(db, ctx, secret, status, false)?
            };
        }
    }
    secret["ReplicationStatus"] = json!(statuses);
    save(db, secret)
}

pub(super) fn remove(
    db: &Connection,
    ctx: &Context,
    secret: &mut Value,
    input: &Value,
) -> Result<Value, Error> {
    writable(secret)?;
    let regions = input["RemoveReplicaRegions"]
        .as_array()
        .filter(|rows| !rows.is_empty())
        .ok_or_else(|| invalid("RemoveReplicaRegions must contain at least one region"))?;
    for region in regions {
        target_context(
            ctx,
            region
                .as_str()
                .ok_or_else(|| invalid("Replica regions must be strings"))?,
        )?;
    }
    let mut statuses = secret["ReplicationStatus"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    for region in regions {
        let region = region.as_str().expect("validated region");
        let arn = regional_arn(secret, region)?;
        db.execute(
            "DELETE FROM secret_replication_jobs WHERE arn=?1 AND region=?2",
            params![required(secret, "ARN")?, region],
        )?;
        db.execute(
            "DELETE FROM secrets WHERE arn=?1 AND json_extract(document,'$.PrimaryRegion')=?2",
            params![arn, ctx.region],
        )?;
        statuses.retain(|row| row["Region"] != region);
    }
    secret["ReplicationStatus"] = json!(statuses);
    secret["LastChangedDate"] = json!(now());
    save(db, secret)?;
    let mut result = identity(secret);
    result["ReplicationStatus"] = secret["ReplicationStatus"].clone();
    Ok(result)
}

pub(super) fn promote(db: &Connection, ctx: &Context, secret: &mut Value) -> Result<Value, Error> {
    let region = secret["PrimaryRegion"]
        .as_str()
        .ok_or_else(|| Error::new("InvalidRequestException", "The secret is not a replica"))?;
    let primary_ctx = Context {
        region: region.into(),
        ..ctx.clone()
    };
    let primary_arn = regional_arn(secret, region)?;
    db.execute(
        "DELETE FROM secret_replication_jobs WHERE arn=?1 AND region=?2",
        params![primary_arn, ctx.region],
    )?;
    match load(db, &primary_ctx, &primary_arn) {
        Ok(mut primary) => {
            if let Some(statuses) = primary["ReplicationStatus"].as_array_mut() {
                statuses.retain(|status| status["Region"] != ctx.region);
            }
            save(db, &primary)?;
        }
        Err(error) if error.code == "ResourceNotFoundException" => {}
        Err(error) => return Err(error),
    }
    secret
        .as_object_mut()
        .expect("secret")
        .remove("PrimaryRegion");
    secret["LastChangedDate"] = json!(now());
    save(db, secret)?;
    Ok(identity(secret))
}
