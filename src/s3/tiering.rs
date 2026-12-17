//! Intelligent-Tiering uses real per-version access ages; archived bytes stay local.
use super::*;

pub(super) fn archived(tier: Option<&str>) -> bool {
    matches!(tier, Some("ARCHIVE_ACCESS" | "DEEP_ARCHIVE_ACCESS"))
}
pub(super) fn access(
    db: &Connection,
    bucket: &str,
    key: &str,
    object: &Object,
) -> Result<(), Error> {
    if storage::class(&object.headers) == "INTELLIGENT_TIERING" {
        db.execute("UPDATE s3_objects SET accessed=?4,access_tier='FREQUENT_ACCESS' WHERE bucket=?1 AND key=?2 AND version=?3", params![bucket,key,object.version,now()])?;
    }
    Ok(())
}
pub(super) fn sweep(db: &Connection) -> Result<usize, Error> {
    let buckets = {
        let mut statement =
            db.prepare("SELECT name,configuration FROM s3_buckets WHERE coalesce(json_extract(configuration,'$.tieringScannedAt'),0)<?1 AND EXISTS(SELECT 1 FROM s3_objects WHERE bucket=s3_buckets.name AND deleted=0 AND coalesce(size,length(body))>=131072 AND json_extract(headers,'$.\"x-amz-storage-class\"')='INTELLIGENT_TIERING') ORDER BY coalesce(json_extract(configuration,'$.tieringScannedAt'),0),name LIMIT 16")?;
        statement
            .query_map([now()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut changed = 0;
    for (bucket, raw) in buckets {
        let mut config: Value = serde_json::from_str(&raw)?;
        let cursor = config["tieringCursor"].as_i64().unwrap_or(0);
        let rows = {
            let mut statement=db.prepare("SELECT id,key,coalesce(accessed,modified),tags,access_tier FROM s3_objects WHERE bucket=?1 AND id>?2 AND deleted=0 AND coalesce(size,length(body))>=131072 AND json_extract(headers,'$.\"x-amz-storage-class\"')='INTELLIGENT_TIERING' ORDER BY id LIMIT 256")?;
            statement
                .query_map(params![bucket, cursor], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        let next = if rows.len() == 256 {
            rows.last().unwrap().0
        } else {
            0
        };
        config["tieringCursor"] = json!(next);
        config["tieringScannedAt"] = json!(now());
        db.execute(
            "UPDATE s3_buckets SET configuration=?2 WHERE name=?1",
            params![bucket, config.to_string()],
        )?;
        for (id, key, accessed, tags, current) in rows {
            let days = (now() - accessed).max(0) / 86400;
            let mut target = if days >= 90 {
                "ARCHIVE_INSTANT_ACCESS"
            } else if days >= 30 {
                "INFREQUENT_ACCESS"
            } else {
                "FREQUENT_ACCESS"
            };
            let document = xml(tags.as_bytes())?;
            let tags = document
                .descendants()
                .filter(|n| n.has_tag_name("Tag"))
                .filter_map(|n| {
                    Some((
                        child_text(n, "Key")?.to_owned(),
                        child_text(n, "Value").unwrap_or_default().to_owned(),
                    ))
                })
                .collect::<BTreeMap<_, _>>();
            for rule in config["intelligent-tiering"]
                .as_object()
                .into_iter()
                .flat_map(|v| v.values())
            {
                if rule["Status"] != "Enabled" || !metrics::matches(&rule["Filter"], &key, &tags) {
                    continue;
                }
                for tier in rule["Tierings"].as_array().into_iter().flatten() {
                    if tier["Days"].as_i64().is_some_and(|age| days >= age) {
                        let next = tier["AccessTier"].as_str().unwrap();
                        if target != "DEEP_ARCHIVE_ACCESS" {
                            target = next;
                        }
                    }
                }
            }
            // Removing a rule must not make already archived objects readable.
            if current.as_deref() == Some("DEEP_ARCHIVE_ACCESS")
                || (current.as_deref() == Some("ARCHIVE_ACCESS") && target != "DEEP_ARCHIVE_ACCESS")
            {
                continue;
            }
            if current.as_deref() != Some(target) {
                changed += db.execute(
                    "UPDATE s3_objects SET access_tier=?2 WHERE id=?1",
                    params![id, target],
                )?;
                if archived(Some(target)) {
                    let (version,size,etag):(String,i64,String)=db.query_row("SELECT version,coalesce(size,length(body)),etag FROM s3_objects WHERE id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                    notifications::emit(db,&bucket,&key,&config,"IntelligentTiering",&version,Some((size as usize,&etag)))?;
                }
            }
        }
    }
    Ok(changed)
}
