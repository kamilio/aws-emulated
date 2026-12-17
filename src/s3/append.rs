use super::*;

fn algorithm(headers: &BTreeMap<String, String>) -> Option<&str> {
    headers
        .keys()
        .filter_map(|k| k.strip_prefix("x-amz-checksum-"))
        .find(|k| *k != "type")
}

pub(super) fn first_part(
    db: &Connection,
    headers: &BTreeMap<String, String>,
    size: usize,
) -> Result<(), Error> {
    let checksum = headers
        .iter()
        .find(|(key, _)| checksum_field(key).is_some_and(|field| field != "ChecksumType"))
        .ok_or_else(|| invalid("Unsupported append checksum"))?
        .1;
    db.execute(
        "INSERT INTO s3_object_parts(object_id,number,size,checksum) VALUES(?1,1,?2,?3)",
        params![db.last_insert_rowid(), size as i64, checksum],
    )?;
    Ok(())
}

// The stored CRC is finalized and reflected. Resume it without rereading prior parts.
fn extend_crc(name: &str, previous: &str, data: &[u8]) -> Result<String, Error> {
    let invalid_crc = || Error::internal("Invalid stored CRC");
    let bytes = STANDARD.decode(previous).map_err(|_| invalid_crc())?;
    if name == "crc64nvme" {
        let old = u64::from_be_bytes(bytes.try_into().map_err(|_| invalid_crc())?);
        let crc = crc::Crc::<u64>::new(&crc::CRC_64_NVME);
        let mut state = crc.digest_with_initial((!old).reverse_bits());
        state.update(data);
        return Ok(STANDARD.encode(state.finalize().to_be_bytes()));
    }
    let old = u32::from_be_bytes(bytes.try_into().map_err(|_| invalid_crc())?);
    let crc = crc::Crc::<u32>::new(if name == "crc32" {
        &crc::CRC_32_ISO_HDLC
    } else {
        &crc::CRC_32_ISCSI
    });
    let mut state = crc.digest_with_initial((!old).reverse_bits());
    state.update(data);
    Ok(STANDARD.encode(state.finalize().to_be_bytes()))
}

pub(super) fn write(
    db: &Connection,
    bucket: &str,
    key: &str,
    mut object: Object,
    data: &[u8],
    upload: &mut BTreeMap<String, String>,
    modified: i64,
) -> Result<String, Error> {
    let invalid_request = |message| s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", message);
    if object.version != "null" || storage::class(&object.headers) != "EXPRESS_ONEZONE" {
        return Err(invalid_request(
            "Only EXPRESS_ONEZONE objects support append",
        ));
    }
    let encryption = "x-amz-server-side-encryption";
    if object.headers.get(encryption) != upload.get(encryption) {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "EncryptionTypeMismatch",
            "Append must use the original encryption type",
        ));
    }
    if object
        .headers
        .get(encryption)
        .is_some_and(|s| s == "aws:kms")
    {
        return Err(Error::unsupported("S3 append with KMS encryption"));
    }
    let (id, last): (i64, i64) = db.query_row(
        "SELECT id,COALESCE((SELECT MAX(number) FROM s3_object_parts WHERE object_id=o.id),0)
         FROM s3_objects o WHERE bucket=?1 AND key=?2 AND version='null'",
        params![bucket, key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if last >= 10000 {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "TooManyParts",
            "Copy the object to reset its part count",
        ));
    }
    let prior = algorithm(&object.headers);
    let name = algorithm(upload)
        .or(prior)
        .unwrap_or("crc64nvme")
        .to_owned();
    if prior.is_some_and(|old| old != name)
        || !matches!(
            name.as_str(),
            "sha1" | "sha256" | "crc32" | "crc32c" | "crc64nvme"
        )
    {
        return Err(invalid_request(
            "Append must use the object's checksum algorithm",
        ));
    }
    let field = format!("x-amz-checksum-{name}");
    let part = match upload.get(&field) {
        Some(value) => value.clone(),
        None => digest(&name, data)?,
    };
    let previous = match object.headers.get(&field) {
        Some(value) if !value.contains('-') || name.starts_with("sha") => value.clone(),
        // Ordinary puts may lack a checksum. Composite CRC uploads need one full CRC once.
        _ => {
            let mut stmt = db.prepare("SELECT body FROM s3_objects WHERE id=?1")?;
            let mut rows = stmt.query([id])?;
            let row = rows
                .next()?
                .ok_or_else(|| Error::internal("Missing append source"))?;
            digest(
                &name,
                row.get_ref(0)?
                    .as_blob()
                    .map_err(|_| Error::internal("Invalid object body"))?,
            )?
        }
    };
    let insert = |number: i64, size: usize, checksum: &str| {
        db.execute(
            "INSERT INTO s3_object_parts(object_id,number,size,checksum) VALUES(?1,?2,?3,?4)",
            params![id, number, size as i64, checksum],
        )
    };
    if last == 0 {
        insert(1, object.size, &previous)?;
    }
    let number = last.max(1) + 1;
    insert(number, data.len(), &part)?;
    let (checksum, kind) = if name.starts_with("sha") {
        let mut stmt =
            db.prepare("SELECT checksum FROM s3_object_parts WHERE object_id=?1 ORDER BY number")?;
        let mut rows = stmt.query([id])?;
        let mut parts = Vec::new();
        while let Some(row) = rows.next()? {
            STANDARD
                .decode_vec(row.get::<_, String>(0)?, &mut parts)
                .map_err(|_| Error::internal("Invalid part checksum"))?;
        }
        (format!("{}-{number}", digest(&name, &parts)?), "COMPOSITE")
    } else {
        (extend_crc(&name, &previous, data)?, "FULL_OBJECT")
    };
    object.headers.insert(field.clone(), checksum);
    object
        .headers
        .insert("x-amz-checksum-type".into(), kind.into());
    upload.insert(field, part);
    let etag = format!(
        "\"{:x}-{number}\"",
        Md5::new()
            .chain_update(object.etag)
            .chain_update(data)
            .finalize()
    );
    db.execute("UPDATE s3_objects SET body=CAST(body || ?2 AS BLOB),size=?3,modified=?4,etag=?5,headers=?6 WHERE id=?1",
        params![id,data,(object.size+data.len()) as i64,modified,etag,serde_json::to_string(&object.headers)?])?;
    Ok(etag)
}
