use super::*;
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
};
fn io(e: impl std::fmt::Display) -> Error {
    Error::internal(format!("Native EFS: {e}"))
}
fn root(db: &Connection) -> Result<PathBuf, Error> {
    let path = db
        .path()
        .filter(|p| !p.is_empty())
        .ok_or_else(|| bad("Native EFS requires a file-backed database"))?;
    Ok(Path::new(path).with_extension("efs"))
}
fn directory(db: &Connection, ctx: &Context, id: &str) -> Result<PathBuf, Error> {
    Ok(root(db)?.join(&ctx.account).join(&ctx.region).join(id))
}
pub(super) fn lock(store: &Store, wait: bool) -> Result<Option<fs::File>, Error> {
    let root = root(&*store.lock()?)?;
    fs::create_dir_all(&root).map_err(io)?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join("replication.lock"))
        .map_err(io)?;
    if wait {
        file.lock().map_err(io)?;
    } else if let Err(e) = file.try_lock() {
        return match e {
            std::fs::TryLockError::WouldBlock => Ok(None),
            _ => Err(io(e)),
        };
    }
    Ok(Some(file))
}
pub fn native_path(
    store: &Store,
    ctx: &Context,
    id: &str,
    writable: bool,
) -> Result<PathBuf, Error> {
    let _lock = lock(store, true)?;
    let db = store.lock()?;
    let (doc, _) = filesystem(&db, ctx, id)?;
    if writable && doc["FileSystemProtection"]["ReplicationOverwriteProtection"] == "REPLICATING" {
        return Err(error(
            "FileSystemInUse",
            StatusCode::CONFLICT,
            "Replication destinations are read-only",
        ));
    }
    let path = directory(&db, ctx, id)?;
    fs::create_dir_all(&path).map_err(io)?;
    Ok(path)
}
pub(super) fn create_root(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    fs::create_dir_all(directory(db, ctx, id)?).map_err(io)
}
pub(super) fn delete_root(store: &Store, ctx: &Context, id: &str) -> Result<(), Error> {
    let path = directory(&*store.lock()?, ctx, id)?;
    remove(&path)?;
    remove(&path.with_extension("staging"))?;
    remove(&path.with_extension("previous"))?;
    store.lock()?.execute(
        "DELETE FROM efs_deletions WHERE account=?1 AND region=?2 AND id=?3",
        params![ctx.account, ctx.region, id],
    )?;
    Ok(())
}
pub(super) fn mounted(db: &Connection, ctx: &Context, id: &str) -> Result<bool, Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ecs_tasks')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(false);
    }
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks t,json_each(t.internal,'$.definition.volumes') v WHERE t.account=?1 AND t.region=?2 AND json_extract(t.internal,'$.local')=1 AND json_extract(t.document,'$.lastStatus')!='STOPPED' AND json_extract(v.value,'$.efsVolumeConfiguration.fileSystemId')=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?)
}
fn cleanup(store: &Store) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut s = db.prepare("SELECT account,region,id FROM efs_deletions")?;
        s.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, id) in rows {
        let path = root(&*store.lock()?)?
            .join(&account)
            .join(&region)
            .join(&id);
        remove(&path)?;
        remove(&path.with_extension("staging"))?;
        remove(&path.with_extension("previous"))?;
        store.lock()?.execute(
            "DELETE FROM efs_deletions WHERE account=?1 AND region=?2 AND id=?3",
            params![account, region, id],
        )?;
    }
    Ok(())
}
pub(super) fn in_use(db: &Connection, ctx: &Context, id: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM efs_replications WHERE account=?1 AND ((source_region=?2 AND source_id=?3) OR (destination_region=?2 AND destination_id=?3)))",params![ctx.account,ctx.region,id],|r|r.get(0))?)
}
fn same(a: &Path, b: &Path) -> Result<bool, Error> {
    let Ok(metadata) = fs::symlink_metadata(b) else {
        return Ok(false);
    };
    if !metadata.is_file() || fs::metadata(a).map_err(io)?.len() != metadata.len() {
        return Ok(false);
    }
    let (mut a, mut b) = (
        fs::File::open(a).map_err(io)?,
        fs::File::open(b).map_err(io)?,
    );
    let (mut x, mut y) = ([0u8; 65536], [0u8; 65536]);
    loop {
        let n = a.read(&mut x).map_err(io)?;
        b.read_exact(&mut y[..n]).map_err(io)?;
        if x[..n] != y[..n] {
            return Ok(false);
        }
        if n == 0 {
            return Ok(true);
        }
    }
}
fn tree(source: &Path, previous: &Path, target: &Path) -> Result<(), Error> {
    fs::create_dir(target).map_err(io)?;
    for entry in fs::read_dir(source).map_err(io)? {
        let entry = entry.map_err(io)?;
        let path = entry.path();
        let dest = target.join(entry.file_name());
        let old = previous.join(entry.file_name());
        let metadata = fs::symlink_metadata(&path).map_err(io)?;
        if metadata.is_dir() {
            tree(&path, &old, &dest)?;
        } else if metadata.is_file() {
            if same(&path, &old)?
                && fs::symlink_metadata(&old).map_err(io)?.permissions() == metadata.permissions()
            {
                fs::hard_link(&old, &dest).map_err(io)?;
            } else {
                fs::copy(&path, &dest).map_err(io)?;
                fs::File::open(&dest)
                    .map_err(io)?
                    .set_times(fs::FileTimes::new().set_modified(metadata.modified().map_err(io)?))
                    .map_err(io)?;
            }
            let after = fs::symlink_metadata(&path).map_err(io)?;
            if after.len() != metadata.len()
                || after.modified().map_err(io)? != metadata.modified().map_err(io)?
            {
                return Err(io(
                    "Source changed during replication; retrying on the next tick",
                ));
            }
        } else if metadata.file_type().is_symlink() {
            std::os::unix::fs::symlink(fs::read_link(path).map_err(io)?, dest).map_err(io)?;
        } else {
            return Err(bad(
                "Native EFS replication supports regular files, directories and symbolic links only",
            ));
        }
    }
    fs::set_permissions(target, fs::metadata(source).map_err(io)?.permissions()).map_err(io)?;
    Ok(())
}
fn remove(path: &Path) -> Result<(), Error> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => fs::remove_dir_all(path).map_err(io),
        Ok(_) => fs::remove_file(path).map_err(io),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io(e)),
    }
}
fn copy(source: &Path, destination: &Path) -> Result<String, Error> {
    let stage = destination.with_extension("staging");
    let previous = destination.with_extension("previous");
    if !destination.exists() && previous.exists() {
        fs::rename(&previous, destination).map_err(io)?;
    }
    remove(&stage)?;
    if !fs::symlink_metadata(source).map_err(io)?.is_dir() {
        return Err(io("Source data directory is unavailable"));
    }
    let source_signature = signature(source)?;
    if let Err(error) = tree(source, destination, &stage) {
        let _ = remove(&stage);
        return Err(error);
    }
    if signature(source)? != source_signature {
        remove(&stage)?;
        return Err(io(
            "Source changed during replication; retrying on next tick",
        ));
    }
    remove(&previous)?;
    if destination.exists() {
        fs::rename(destination, &previous).map_err(io)?;
    }
    if let Err(e) = fs::rename(&stage, destination) {
        let _ = fs::rename(&previous, destination);
        return Err(io(e));
    }
    remove(&previous)?;
    Ok(source_signature)
}
fn signature(path: &Path) -> Result<String, Error> {
    use std::{
        hash::{Hash, Hasher},
        os::unix::fs::MetadataExt,
    };
    fn walk(path: &Path, hash: &mut std::hash::DefaultHasher) -> Result<(), Error> {
        let metadata = fs::symlink_metadata(path).map_err(io)?;
        (
            metadata.ino(),
            metadata.size(),
            metadata.mode(),
            metadata.mtime(),
            metadata.mtime_nsec(),
            metadata.ctime(),
            metadata.ctime_nsec(),
        )
            .hash(hash);
        if metadata.is_dir() {
            let mut entries = fs::read_dir(path)
                .map_err(io)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(io)?;
            entries.sort_by_key(|e| e.file_name());
            for entry in entries {
                entry.file_name().hash(hash);
                walk(&entry.path(), hash)?;
            }
        }
        Ok(())
    }
    let mut hash = std::hash::DefaultHasher::new();
    walk(path, &mut hash)?;
    Ok(hash.finish().to_string())
}
fn synchronize(store: &Store) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT account,source_region,source_id,destination_region,destination_id,document,signature FROM efs_replications")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, source, dest_region, dest, raw, previous_signature) in rows {
        let (from, to) = {
            let db = store.lock()?;
            let root = root(&db)?.join(&account);
            (
                root.join(&region).join(&source),
                root.join(&dest_region).join(&dest),
            )
        };
        let before = signature(&from);
        let current = before
            .as_ref()
            .ok()
            .zip(signature(&to).ok())
            .map(|(source, dest)| format!("{source}/{dest}"));
        if current.as_deref() == Some(previous_signature.as_str()) {
            continue;
        }
        let mut document: Value = serde_json::from_str(&raw)?;
        let mut fingerprint = String::new();
        match copy(&from, &to) {
            Ok(source_signature) => {
                fingerprint = format!("{}/{}", source_signature, signature(&to)?);
                document["Destinations"][0]["Status"] = json!("ENABLED");
                document["Destinations"][0]["LastReplicatedTimestamp"] = json!(now());
                document["Destinations"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("StatusMessage");
            }
            Err(error) => {
                document["Destinations"][0]["Status"] = json!("ERROR");
                document["Destinations"][0]["StatusMessage"] = json!(error.message);
            }
        }
        store.lock()?.execute("UPDATE efs_replications SET document=?4,signature=?5 WHERE account=?1 AND source_region=?2 AND source_id=?3",params![account,region,source,document.to_string(),fingerprint])?;
    }
    Ok(())
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
pub fn reconcile(store: &Store) -> Result<(), Error> {
    if !store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM efs_replications) OR EXISTS(SELECT 1 FROM efs_deletions)",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    let Some(_lock) = lock(store, false)? else {
        return Ok(());
    };
    cleanup(store)?;
    synchronize(store)
}

pub(super) fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeReplicationConfigurations" {
        let db = store.lock()?;
        let id = text(input, "FileSystemId")?;
        if let Some(id) = id {
            filesystem(&db, ctx, id)?;
        }
        let mut stmt=db.prepare("SELECT document FROM efs_replications WHERE account=?1 AND (source_region=?2 OR destination_region=?2)")?;
        let strings = stmt
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut rows = Vec::new();
        for raw in strings {
            let doc: Value = serde_json::from_str(&raw)?;
            if id.is_none_or(|id| {
                (doc["SourceFileSystemRegion"] == ctx.region && doc["SourceFileSystemId"] == id)
                    || (doc["Destinations"][0]["Region"] == ctx.region
                        && doc["Destinations"][0]["FileSystemId"] == id)
            }) {
                rows.push(doc)
            }
        }
        return page(
            &db,
            ctx,
            action,
            input,
            rows,
            "SourceFileSystemId",
            "Replications",
            true,
        );
    }
    let _lock = lock(store, true)?;
    let source = required(input, "SourceFileSystemId")?;
    if action == "DeleteReplicationConfiguration" {
        enumeration(
            input,
            "DeletionMode",
            &["ALL_CONFIGURATIONS", "LOCAL_CONFIGURATION_ONLY"],
        )?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        filesystem(&tx, ctx, source)?;
        let row:Option<(String,String)>=tx.query_row("SELECT destination_region,destination_id FROM efs_replications WHERE account=?1 AND source_region=?2 AND source_id=?3",params![ctx.account,ctx.region,source],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let (region, id) = row.ok_or_else(|| {
            error(
                "ReplicationNotFound",
                StatusCode::NOT_FOUND,
                "Replication does not exist",
            )
        })?;
        let mut other = ctx.clone();
        other.region = region;
        let (mut doc, settings) = filesystem(&tx, &other, &id)?;
        doc["FileSystemProtection"]["ReplicationOverwriteProtection"] = json!("ENABLED");
        save(&tx, &other, &id, &doc, &settings)?;
        tx.execute(
            "DELETE FROM efs_replications WHERE account=?1 AND source_region=?2 AND source_id=?3",
            params![ctx.account, ctx.region, source],
        )?;
        tx.commit()?;
        return Ok(json!({}));
    }
    let destinations = array(input, "Destinations")?;
    if destinations.len() != 1 {
        return Err(bad("Exactly one replication destination is required"));
    }
    let spec = &destinations[0];
    if spec.get("RoleArn").is_some() {
        return Err(bad(
            "Native EFS replication supports the same local account only",
        ));
    }
    let region = text(spec, "Region")?.unwrap_or(&ctx.region);
    if region.is_empty()
        || !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(bad("Invalid destination Region"));
    }
    let mut other = ctx.clone();
    other.region = region.to_owned();
    let existing = text(spec, "FileSystemId")?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let (source_doc, _) = filesystem(&tx, ctx, source)?;
    if in_use(&tx, ctx, source)? {
        return Err(error(
            "ConflictException",
            StatusCode::CONFLICT,
            "Source already participates in replication",
        ));
    }
    let id = existing
        .map(str::to_owned)
        .unwrap_or_else(|| identifier("fs"));
    let (mut destination, settings) = if existing.is_some() {
        let (doc, settings) = filesystem(&tx, &other, &id)?;
        if in_use(&tx, &other, &id)?
            || mounted(&tx, &other, &id)?
            || doc["FileSystemProtection"]["ReplicationOverwriteProtection"] != "DISABLED"
        {
            return Err(error(
                "ConflictException",
                StatusCode::CONFLICT,
                "Destination must be unmounted and have replication overwrite protection disabled",
            ));
        }
        if spec.get("KmsKeyId").is_some() || spec.get("AvailabilityZoneName").is_some() {
            return Err(bad(
                "KmsKeyId and AvailabilityZoneName apply only to new destinations",
            ));
        }
        (doc, settings)
    } else {
        let mut doc = json!({"FileSystemId":id,"FileSystemArn":format!("arn:{}:elasticfilesystem:{}:{}:file-system/{id}",ctx.partition(),region,ctx.account),"CreationToken":uuid::Uuid::new_v4().to_string(),"CreationTime":now(),"OwnerId":ctx.account,"LifeCycleState":"available","NumberOfMountTargets":0,"PerformanceMode":source_doc["PerformanceMode"],"ThroughputMode":"bursting","Encrypted":true,"SizeInBytes":{"Value":0,"ValueInStandard":0,"ValueInIA":0},"Tags":[]});
        if let Some(zone) = text(spec, "AvailabilityZoneName")? {
            if !zone.starts_with(region) {
                return Err(bad("Availability zone must match destination Region"));
            }
            doc["AvailabilityZoneName"] = json!(zone);
            doc["AvailabilityZoneId"] = json!(zone_id(region, zone));
        }
        if let Some(key) = text(spec, "KmsKeyId")? {
            doc["KmsKeyId"] = json!(key);
        }
        let settings = json!({"BackupPolicy":{"Status":"ENABLED"},"LifecyclePolicies":[]});
        insert(&tx, &other, "fs", &doc, settings.clone())?;
        (doc, settings)
    };
    if other.region == ctx.region && id == source {
        return Err(bad("Source and destination must differ"));
    }
    destination["FileSystemProtection"] = json!({"ReplicationOverwriteProtection":"REPLICATING"});
    save(&tx, &other, &id, &destination, &settings)?;
    let document = json!({"SourceFileSystemId":source,"SourceFileSystemRegion":ctx.region,"SourceFileSystemArn":source_doc["FileSystemArn"],"OriginalSourceFileSystemArn":source_doc["FileSystemArn"],"SourceFileSystemOwnerId":ctx.account,"CreationTime":now(),"Destinations":[{"Status":"ENABLING","FileSystemId":id,"Region":region,"OwnerId":ctx.account}]});
    tx.execute("INSERT INTO efs_replications(account,source_region,source_id,destination_region,destination_id,document) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,source,region,id,document.to_string()])?;
    create_root(&tx, ctx, source)?;
    create_root(&tx, &other, &id)?;
    tx.commit()?;
    drop(db);
    synchronize(store)?;
    let raw:String=store.lock()?.query_row("SELECT document FROM efs_replications WHERE account=?1 AND source_region=?2 AND source_id=?3",params![ctx.account,ctx.region,source],|r|r.get(0))?;
    Ok(serde_json::from_str(&raw)?)
}
