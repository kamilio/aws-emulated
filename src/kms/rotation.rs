use super::{
    Context, Error, Key, STANDARD, Value, customer_key, json, load, now, number, params, random,
    required, usable, validation,
};
use base64::Engine;
use rusqlite::{Connection, OptionalExtension};
use sha2::{Digest, Sha256};

pub(super) fn fingerprint(id: &str, material: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(id.as_bytes());
    hash.update(material);
    hash.finalize().into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(super) fn select_material(db: &Connection, key: &mut Key, blob: &[u8]) -> Result<(), Error> {
    if blob.starts_with(b"AMK2") || blob.starts_with(b"AMK3") {
        if blob[20..52]
            == fingerprint(
                key.metadata["KeyId"].as_str().expect("key ID"),
                &key.material,
            )
        {
            return Ok(());
        }
        key.material = db
            .query_row(
                "SELECT material FROM kms_key_materials WHERE key_id=?1 AND material_id=?2",
                params![key.id, hex(&blob[20..52])],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                Error::new(
                    "InvalidCiphertextException",
                    "Unknown ciphertext key material",
                )
            })?;
    } else if key.metadata["Origin"] == "AWS_KMS"
        && key.metadata.get("CurrentKeyMaterialId").is_some()
    {
        // Every AMK1 envelope predates the key's first rotation.
        key.material = db.query_row(
            "SELECT material FROM kms_key_materials WHERE key_id=?1 AND sequence=0",
            [&key.id],
            |r| r.get(0),
        )?;
    }
    Ok(())
}

fn rotate(db: &Connection, key: &mut Key, kind: &str) -> Result<(), Error> {
    if kind == "ON_DEMAND" {
        customer_key(key)?;
    }
    usable(key)?;
    if key.metadata["MultiRegion"] == true {
        super::multiregion::require_primary(key)?;
    }
    if key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT" {
        return Err(Error::new(
            "UnsupportedOperationException",
            "Only symmetric encryption keys can rotate",
        ));
    }
    if key.metadata["Origin"] == "EXTERNAL" {
        return Err(Error::new(
            "KMSInvalidStateException",
            "No imported material is pending rotation",
        ));
    }
    let count: i64 = db.query_row(
        "SELECT COUNT(*) FROM kms_key_materials WHERE key_id=?1 AND rotation_type='ON_DEMAND'",
        [&key.id],
        |r| r.get(0),
    )?;
    if kind == "ON_DEMAND" && count >= 25 {
        return Err(Error::new(
            "LimitExceededException",
            "The key has reached its 25 on-demand rotations",
        ));
    }
    let original = hex(&fingerprint(
        key.metadata["KeyId"].as_str().expect("key ID"),
        &key.material,
    ));
    db.execute("INSERT INTO kms_key_materials(key_id,sequence,material_id,material) VALUES(?1,0,?2,?3) ON CONFLICT(key_id,sequence) DO NOTHING", params![key.id,original,key.material])?;
    let sequence: i64 = db.query_row(
        "SELECT MAX(sequence)+1 FROM kms_key_materials WHERE key_id=?1",
        [&key.id],
        |r| r.get(0),
    )?;
    let material = random(32)?;
    let id = hex(&fingerprint(
        key.metadata["KeyId"].as_str().expect("key ID"),
        &material,
    ));
    let date = now();
    db.execute("INSERT INTO kms_key_materials(key_id,sequence,material_id,material,rotated,rotation_type) VALUES(?1,?2,?3,?4,?5,?6)", params![key.id,sequence,id,material,date,kind])?;
    key.material = material;
    key.metadata["CurrentKeyMaterialId"] = json!(id);
    if kind == "ON_DEMAND" {
        key.rotation["OnDemandRotationStartDate"] = json!(date);
    } else {
        let period = key.rotation["RotationPeriodInDays"]
            .as_f64()
            .unwrap_or(365.);
        key.rotation["NextRotationDate"] = json!(date + period * 86400.);
    }
    db.execute(
        "UPDATE kms_keys SET material=?2,metadata=?3,rotation=?4 WHERE id=?1",
        params![
            key.id,
            key.material,
            key.metadata.to_string(),
            key.rotation.to_string()
        ],
    )?;
    super::multiregion::synchronize(db, key)
}

// Key access is the synchronization point for due rotations, including service consumers.
// The savepoint also protects callers that hold a connection without an outer transaction.
pub(super) fn automatic(db: &Connection, key: &mut Key) -> Result<(), Error> {
    if key.metadata["MultiRegionConfiguration"]["MultiRegionKeyType"] == "REPLICA"
        || key.metadata["Origin"] != "AWS_KMS"
        || key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT"
        || key.metadata["KeyState"] != "Enabled"
        || key.rotation["KeyRotationEnabled"] != true
    {
        return Ok(());
    }
    let due = match key.rotation["NextRotationDate"].as_f64() {
        Some(date) => date,
        None => {
            let period = key.rotation["RotationPeriodInDays"]
                .as_f64()
                .unwrap_or(365.);
            let due = key.metadata["CreationDate"].as_f64().unwrap_or_else(now) + period * 86400.;
            key.rotation["NextRotationDate"] = json!(due);
            if due > now() {
                db.execute(
                    "UPDATE kms_keys SET rotation=?2 WHERE id=?1",
                    params![key.id, key.rotation.to_string()],
                )?;
            }
            due
        }
    };
    if due > now() {
        return Ok(());
    }
    db.execute_batch("SAVEPOINT kms_automatic_rotation")?;
    let result = (|| {
        rotate(db, key, "AUTOMATIC")?;
        db.execute_batch("RELEASE SAVEPOINT kms_automatic_rotation")?;
        Ok(())
    })();
    if result.is_err() {
        let _ = db.execute_batch("ROLLBACK TO SAVEPOINT kms_automatic_rotation; RELEASE SAVEPOINT kms_automatic_rotation");
    }
    result
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = required(input, "KeyId")?;
    if id.is_empty() || id.len() > 2048 {
        return Err(validation("KeyId must contain 1 to 2048 characters"));
    }
    if id.starts_with("alias/") || id.contains(":alias/") {
        return Err(Error::new(
            "InvalidArnException",
            "Rotation operations require a key ID or key ARN",
        ));
    }
    if action == "RotateKeyOnDemand" {
        let mut key = load(db, ctx, id)?;
        rotate(db, &mut key, "ON_DEMAND")?;
        return Ok(json!({"KeyId":key.metadata["Arn"]}));
    }
    let include = match input.get("IncludeKeyMaterial") {
        None => "ROTATIONS_ONLY",
        Some(value) => value
            .as_str()
            .ok_or_else(|| validation("Invalid IncludeKeyMaterial"))?,
    };
    if !matches!(include, "ROTATIONS_ONLY" | "ALL_KEY_MATERIAL") {
        return Err(validation("Invalid IncludeKeyMaterial"));
    }
    let limit = number(input, "Limit", 100, 1, 1000)?;
    let key = load(db, ctx, id)?;
    if input.get("IncludeKeyMaterial").is_some() && key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT" {
        return Err(Error::new(
            "UnsupportedOperationException",
            "IncludeKeyMaterial requires a symmetric key",
        ));
    }
    let scope = json!(["ListKeyRotations", key.metadata["Arn"], include]);
    let invalid_marker = || {
        Error::new(
            "InvalidMarkerException",
            "The rotation marker is invalid for this request",
        )
    };
    let after = match input.get("Marker") {
        None => -1,
        Some(marker) => {
            let bytes = STANDARD
                .decode(marker.as_str().ok_or_else(invalid_marker)?)
                .map_err(|_| invalid_marker())?;
            let marker: Value = serde_json::from_slice(&bytes).map_err(|_| invalid_marker())?;
            if marker["scope"] != scope {
                return Err(invalid_marker());
            }
            marker["after"]
                .as_i64()
                .filter(|after| *after >= 0)
                .ok_or_else(invalid_marker)?
        }
    };
    let all = include == "ALL_KEY_MATERIAL";
    let mut rows = Vec::new();
    if key.metadata["KeySpec"] == "SYMMETRIC_DEFAULT" {
        if key.metadata["Origin"] == "EXTERNAL" {
            if all && after < 0 {
                if let Some(id) = db
                    .query_row(
                        "SELECT material_id FROM kms_imported_material WHERE key_id=?1",
                        [&key.id],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()?
                {
                    let mut row = json!({"KeyId":key.metadata["Arn"],"KeyMaterialId":id,"KeyMaterialState":"CURRENT","ImportState":if key.material.is_empty() { "PENDING_IMPORT" } else { "IMPORTED" }});
                    for field in ["ExpirationModel", "ValidTo"] {
                        if let Some(value) = key.metadata.get(field) {
                            row[field] = value.clone();
                        }
                    }
                    rows.push((0, row));
                }
            }
        } else if key.metadata.get("CurrentKeyMaterialId").is_none() {
            if all && after < 0 {
                rows.push((0,json!({"KeyId":key.metadata["Arn"],"KeyMaterialId":hex(&fingerprint(key.metadata["KeyId"].as_str().expect("key ID"),&key.material)),"KeyMaterialState":"CURRENT"})));
            }
        } else {
            let mut statement = db.prepare("SELECT sequence,material_id,rotated,rotation_type FROM kms_key_materials WHERE key_id=?1 AND sequence>?2 AND (?3 OR rotated IS NOT NULL) ORDER BY sequence LIMIT ?4")?;
            let records = statement.query_map(params![key.id, after, all, limit + 1], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<f64>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ))
            })?;
            for row in records {
                let (sequence, id, date, kind) = row?;
                let mut row = json!({"KeyId":key.metadata["Arn"],"KeyMaterialId":id,"KeyMaterialState":if key.metadata["CurrentKeyMaterialId"] == id { "CURRENT" } else { "NON_CURRENT" }});
                if let Some(date) = date {
                    row["RotationDate"] = json!(date);
                }
                if let Some(kind) = kind {
                    row["RotationType"] = json!(kind);
                }
                rows.push((sequence, row));
            }
        }
    }
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let mut result =
        json!({"Truncated":more,"Rotations":rows.iter().map(|(_,row)|row).collect::<Vec<_>>()});
    if more {
        result["NextMarker"] = json!(
            STANDARD
                .encode(json!({"scope":scope,"after":rows.last().expect("page").0}).to_string())
        );
    }
    Ok(result)
}
