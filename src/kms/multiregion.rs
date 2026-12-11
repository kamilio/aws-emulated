use super::*;

// Regional resources keep independent database identities and share the public mrk- ID.
// Existing single-region IDs and their foreign keys remain unchanged.
pub(super) fn stored_id(ctx: &Context, id: &str) -> String {
    if id.starts_with("mrk-") {
        format!("{}/{}/{id}", ctx.account, ctx.region)
    } else {
        id.to_owned()
    }
}

pub(super) fn require_primary(key: &Key) -> Result<(), Error> {
    if key.metadata["MultiRegion"] != true
        || key.metadata["MultiRegionConfiguration"]["MultiRegionKeyType"] != "PRIMARY"
    {
        return Err(Error::new(
            "UnsupportedOperationException",
            "The operation requires a multi-Region primary key",
        ));
    }
    Ok(())
}

fn members(db: &Connection, key: &Key) -> Result<Vec<(String, Value)>, Error> {
    let mut statement = db.prepare("SELECT id,metadata FROM kms_keys WHERE account=?1 AND json_extract(metadata,'$.KeyId')=?2 AND json_extract(metadata,'$.MultiRegion')=1 ORDER BY region")?;
    let rows = statement.query_map(
        params![
            key.metadata["AWSAccountId"].as_str(),
            key.metadata["KeyId"].as_str()
        ],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    )?;
    rows.map(|row| {
        let (id, metadata) = row?;
        Ok((id, serde_json::from_str(&metadata)?))
    })
    .collect()
}

pub(super) fn describe(db: &Connection, key: &mut Key) -> Result<(), Error> {
    if key.metadata["MultiRegion"] != true {
        return Ok(());
    }
    let replicas: Vec<_> = members(db, key)?
        .into_iter()
        .filter(|(_, metadata)| {
            metadata["MultiRegionConfiguration"]["MultiRegionKeyType"] == "REPLICA"
        })
        .map(|(_, metadata)| {
            let arn = metadata["Arn"].as_str().expect("key ARN");
            json!({"Arn":arn,"Region":arn.split(':').nth(3).expect("key region")})
        })
        .collect();
    key.metadata["MultiRegionConfiguration"]["ReplicaKeys"] = json!(replicas);
    Ok(())
}

pub(super) fn replicate(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let identifier = required(input, "KeyId")?;
    if identifier.starts_with("alias/") || identifier.contains(":alias/") {
        return Err(Error::new(
            "InvalidArnException",
            "Replication requires a key ID or ARN",
        ));
    }
    let primary = load(db, ctx, identifier)?;
    require_primary(&primary)?;
    usable(&primary)?;
    let region = required(input, "ReplicaRegion")?;
    let parts: Vec<_> = region.split('-').collect();
    if !(3..=5).contains(&parts.len())
        || region.len() > 32
        || !matches!(
            parts[0],
            "af" | "ap" | "ca" | "cn" | "eu" | "il" | "me" | "mx" | "sa" | "us"
        )
        || !parts[1..parts.len() - 1]
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_lowercase()))
        || parts
            .last()
            .and_then(|p| p.parse::<u16>().ok())
            .is_none_or(|n| n == 0)
    {
        return Err(validation("Invalid ReplicaRegion"));
    }
    let replica_ctx = Context {
        region: region.into(),
        ..ctx.clone()
    };
    if replica_ctx.partition() != ctx.partition() {
        return Err(Error::new(
            "UnsupportedOperationException",
            "The replica must be in the primary key's partition",
        ));
    }
    let public_id = primary.metadata["KeyId"].as_str().expect("key ID");
    let id = stored_id(&replica_ctx, public_id);
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM kms_keys WHERE id=?1)",
        [&id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Error::new(
            "AlreadyExistsException",
            "This multi-Region key already exists in the requested region",
        ));
    }
    let description = input["Description"].as_str().unwrap_or_default();
    if description.len() > 8192 {
        return Err(validation("Description is too long"));
    }
    let policy = input["Policy"].as_str().map(str::to_owned).unwrap_or_else(||json!({"Version":"2012-10-17","Id":"key-default-1","Statement":[{"Sid":"Enable IAM User Permissions","Effect":"Allow","Principal":{"AWS":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account)},"Action":"kms:*","Resource":"*"}]}).to_string());
    validate_policy(&policy)?;
    let mut tags = BTreeMap::new();
    add_tags(&mut tags, input.get("Tags"))?;
    let mut replica = Key {
        id,
        metadata: primary.metadata.clone(),
        material: primary.material.clone(),
        policy,
        tags,
        rotation: primary.rotation.clone(),
    };
    replica.metadata["Arn"] = json!(arn(&replica_ctx, "key", public_id));
    replica.metadata["CreationDate"] = json!(now());
    replica.metadata["Description"] = json!(description);
    replica.metadata["MultiRegionConfiguration"]["MultiRegionKeyType"] = json!("REPLICA");
    if primary.metadata["Origin"] == "EXTERNAL" {
        replica.material.clear();
        replica.metadata["Enabled"] = json!(false);
        replica.metadata["KeyState"] = json!("PendingImport");
        for field in ["ValidTo", "ExpirationModel", "CurrentKeyMaterialId"] {
            replica
                .metadata
                .as_object_mut()
                .expect("key metadata")
                .remove(field);
        }
    }
    super::authorization::policy_lockout(db, &replica_ctx, &replica, input)?;
    db.execute("INSERT INTO kms_keys(id,account,region,metadata,material,policy,tags,rotation) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![replica.id,ctx.account,region,replica.metadata.to_string(),replica.material,replica.policy,serde_json::to_string(&replica.tags)?,replica.rotation.to_string()])?;
    if primary.metadata["Origin"] == "EXTERNAL" {
        db.execute("INSERT INTO kms_imported_material(key_id,material_id) SELECT ?2,material_id FROM kms_imported_material WHERE key_id=?1",params![primary.id,replica.id])?;
    } else {
        copy_history(db, &primary.id, &replica.id)?;
    }
    describe(db, &mut replica)?;
    Ok(
        json!({"ReplicaKeyMetadata":replica.metadata,"ReplicaPolicy":replica.policy,"ReplicaTags":replica.tags.iter().map(|(key,value)|json!({"TagKey":key,"TagValue":value})).collect::<Vec<_>>()}),
    )
}

fn copy_history(db: &Connection, primary: &str, replica: &str) -> Result<(), Error> {
    db.execute("INSERT INTO kms_key_materials(key_id,sequence,material_id,material,rotated,rotation_type) SELECT ?2,sequence,material_id,material,rotated,rotation_type FROM kms_key_materials WHERE key_id=?1 ON CONFLICT(key_id,sequence) DO NOTHING",params![primary,replica])?;
    Ok(())
}

pub(super) fn synchronize(db: &Connection, primary: &Key) -> Result<(), Error> {
    if primary.metadata["MultiRegion"] != true {
        return Ok(());
    }
    require_primary(primary)?;
    for (id, mut metadata) in members(db, primary)? {
        if id == primary.id {
            continue;
        }
        if let Some(material) = primary.metadata.get("CurrentKeyMaterialId") {
            metadata["CurrentKeyMaterialId"] = material.clone();
        }
        db.execute(
            "UPDATE kms_keys SET material=?2,metadata=?3,rotation=?4 WHERE id=?1",
            params![
                id,
                primary.material,
                metadata.to_string(),
                primary.rotation.to_string()
            ],
        )?;
        copy_history(db, &primary.id, &id)?;
    }
    Ok(())
}

pub(super) fn refresh_replica(db: &Connection, ctx: &Context, key: &mut Key) -> Result<(), Error> {
    if key.metadata["MultiRegionConfiguration"]["MultiRegionKeyType"] != "REPLICA"
        || key.metadata["Origin"] != "AWS_KMS"
    {
        return Ok(());
    }
    let region = key.metadata["MultiRegionConfiguration"]["PrimaryKey"]["Region"]
        .as_str()
        .expect("primary region");
    let primary_ctx = Context {
        region: region.into(),
        ..ctx.clone()
    };
    let primary = load(
        db,
        &primary_ctx,
        key.metadata["KeyId"].as_str().expect("key ID"),
    )?;
    key.material = primary.material;
    key.rotation = primary.rotation;
    if let Some(material) = primary.metadata.get("CurrentKeyMaterialId") {
        key.metadata["CurrentKeyMaterialId"] = material.clone();
    }
    Ok(())
}

pub(super) fn has_replicas(db: &Connection, key: &Key) -> Result<bool, Error> {
    Ok(
        key.metadata["MultiRegionConfiguration"]["MultiRegionKeyType"] == "PRIMARY"
            && members(db, key)?.len() > 1,
    )
}

// The primary's waiting period starts only after its last replica is actually deleted.
pub(super) fn start_deletion_waits(db: &Connection) -> Result<(), Error> {
    let mut statement = db.prepare("SELECT id,metadata FROM kms_keys WHERE json_extract(metadata,'$.KeyState')='PendingReplicaDeletion'")?;
    let rows = statement
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    for (id, metadata) in rows {
        let mut metadata: Value = serde_json::from_str(&metadata)?;
        let count:i64 = db.query_row("SELECT COUNT(*) FROM kms_keys WHERE account=?1 AND json_extract(metadata,'$.KeyId')=?2 AND json_extract(metadata,'$.MultiRegion')=1",params![metadata["AWSAccountId"].as_str(),metadata["KeyId"].as_str()],|r|r.get(0))?;
        if count > 1 {
            continue;
        }
        metadata["KeyState"] = json!("PendingDeletion");
        metadata["DeletionDate"] = json!(
            now()
                + metadata["PendingDeletionWindowInDays"]
                    .as_f64()
                    .unwrap_or(30.)
                    * 86400.
        );
        metadata
            .as_object_mut()
            .expect("key metadata")
            .remove("PendingDeletionWindowInDays");
        db.execute(
            "UPDATE kms_keys SET metadata=?2 WHERE id=?1",
            params![id, metadata.to_string()],
        )?;
    }
    Ok(())
}
