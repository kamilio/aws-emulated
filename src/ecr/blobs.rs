use super::*;

pub(super) const PART_SIZE: usize = 20 * 1024 * 1024;
const CHUNK: usize = 1024 * 1024;

pub(super) fn initiate(db: &Connection, repository: i64) -> Result<String, Error> {
    let id = uuid::Uuid::new_v4().to_string();
    db.execute(
        "INSERT INTO ecr_uploads(id,repository,created) VALUES(?1,?2,?3)",
        params![id, repository, now()],
    )?;
    Ok(id)
}
pub(super) fn size(db: &Connection, repository: i64, id: &str) -> Result<i64, Error> {
    db.query_row(
        "SELECT size FROM ecr_uploads WHERE id=?1 AND repository=?2",
        params![id, repository],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| Error::new("UploadNotFoundException", "Layer upload does not exist"))
}
pub(super) fn append(
    db: &Connection,
    repository: i64,
    id: &str,
    offset: i64,
    data: &[u8],
) -> Result<i64, Error> {
    let held = size(db, repository, id)?;
    if held != offset {
        return Err(Error::new(
            "InvalidLayerPartException",
            "partFirstByte does not match the next upload offset",
        ));
    }
    if offset.saturating_add(data.len() as i64) > 10 * 1024 * 1024 * 1024 {
        return Err(Error::new(
            "LimitExceededException",
            "Layers are limited to 10 GiB",
        ));
    }
    for (index, chunk) in data.chunks(CHUNK).enumerate() {
        db.execute(
            "INSERT INTO ecr_upload_parts(upload,offset,data) VALUES(?1,?2,?3)",
            params![id, offset + index as i64 * CHUNK as i64, chunk],
        )?;
    }
    let size = offset + data.len() as i64;
    db.execute(
        "UPDATE ecr_uploads SET size=?2 WHERE id=?1",
        params![id, size],
    )?;
    Ok(size)
}
pub(super) fn complete(
    db: &Connection,
    repository: i64,
    id: &str,
    expected: &str,
) -> Result<(), Error> {
    if !valid_digest(expected) {
        return Err(invalid("Invalid layer digest"));
    }
    let length = size(db, repository, id)?;
    let mut hasher = Sha256::new();
    let mut received = 0i64;
    let mut statement =
        db.prepare("SELECT offset,data FROM ecr_upload_parts WHERE upload=?1 ORDER BY offset")?;
    let mut rows = statement.query([id])?;
    while let Some(row) = rows.next()? {
        let offset: i64 = row.get(0)?;
        let data: Vec<u8> = row.get(1)?;
        if offset != received {
            return Err(Error::internal("Layer upload has a gap"));
        }
        received += data.len() as i64;
        hasher.update(&data);
    }
    if received != length || format!("sha256:{:x}", hasher.finalize()) != expected {
        return Err(Error::new(
            "InvalidLayerException",
            "Layer digest does not match its bytes",
        ));
    }
    let created = db.execute(
        "INSERT OR IGNORE INTO ecr_blobs(repository,digest,size) VALUES(?1,?2,?3)",
        params![repository, expected, length],
    )?;
    if created != 0 {
        db.execute("INSERT INTO ecr_blob_chunks(repository,digest,offset,data) SELECT ?1,?2,offset,data FROM ecr_upload_parts WHERE upload=?3",params![repository,expected,id])?;
    }
    db.execute("DELETE FROM ecr_uploads WHERE id=?1", [id])?;
    Ok(())
}
pub(super) fn length(db: &Connection, repository: i64, digest: &str) -> Result<Option<i64>, Error> {
    Ok(db
        .query_row(
            "SELECT size FROM ecr_blobs WHERE repository=?1 AND digest=?2",
            params![repository, digest],
            |r| r.get(0),
        )
        .optional()?)
}
pub(super) fn mount(
    db: &Connection,
    source: i64,
    target: i64,
    digest: &str,
) -> Result<bool, Error> {
    let Some(length) = length(db, source, digest)? else {
        return Ok(false);
    };
    if db.execute(
        "INSERT OR IGNORE INTO ecr_blobs(repository,digest,size) VALUES(?1,?2,?3)",
        params![target, digest, length],
    )? != 0
    {
        db.execute("INSERT INTO ecr_blob_chunks(repository,digest,offset,data) SELECT ?1,digest,offset,data FROM ecr_blob_chunks WHERE repository=?2 AND digest=?3",params![target,source,digest])?;
    }
    Ok(true)
}
