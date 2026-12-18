//! Daily snapshots share immutable files with the native point-in-time baseline.
use super::*;
use crate::rds::backups as catalog;
use chrono::{DateTime, Utc};

pub(super) fn window(source: &Value, now: DateTime<Utc>) -> Result<Option<i64>, Error> {
    if source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0 {
        return Ok(None);
    }
    let Some(backup) = text(source, "PreferredBackupWindow") else {
        return Ok(None);
    };
    Ok(maintenance::windows::active_backup(backup, now)?.map(|start| start.timestamp()))
}

// The runtime operation lock serializes capture with source deletion and restore.
pub(super) async fn reconcile(runtime: &Databases, store: &Store) -> Result<(), Error> {
    if runtime.pglite.is_some() {
        return Ok(());
    }
    let rows = {
        let db = store.lock()?;
        let mut q = db.prepare_cached("SELECT account,region,kind,name,document FROM rds_resources
            WHERE (kind IN ('db','cluster') AND (kind='cluster' OR document->>'DBClusterIdentifier' IS NULL)
                AND document->>'BackupRetentionPeriod'>0)
            OR (kind IN ('auto-backup','cluster-auto-backup') AND document->>'Status'='retained')
            OR (kind IN ('snapshot','cluster-snapshot') AND document->>'SnapshotType'='automated')")?;
        q.query_map([], |row| {
            Ok((
                Context {
                    account: row.get(0)?,
                    region: row.get(1)?,
                    endpoint: String::new(),
                    identity: None,
                    access_key: String::new(),
                },
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let now = Utc::now();
    let mut cutoffs = HashMap::new();
    let mut snapshots = Vec::new();
    for (ctx, kind, name, raw) in rows {
        let mut doc: Value = serde_json::from_str(&raw)?;
        if matches!(kind.as_str(), "snapshot" | "cluster-snapshot") {
            snapshots.push((ctx, kind, name, doc));
            continue;
        }
        let retained = doc["Status"] == "retained";
        let Some(id) = text(&doc["Local"], if retained { "SourceId" } else { "Id" }) else {
            continue;
        };
        let key = (ctx.account.clone(), ctx.region.clone(), id.to_owned());
        let cutoff = catalog::cutoff(&doc, now)?;
        if retained {
            cutoffs.entry(key).or_insert(cutoff);
            continue;
        }
        cutoffs.insert(key, cutoff);
        if (doc["DBInstanceStatus"] == "available" || doc["Status"] == "available")
            && let Some(start) = window(&doc, now)?
            && let Err(error) = publish(runtime, store, &ctx, &name, &mut doc, start).await
        {
            tracing::warn!(%error, %name, "Automated snapshot capture failed");
        }
    }
    for (ctx, kind, name, mut doc) in snapshots {
        let local = &doc["Local"];
        let key = (
            ctx.account.clone(),
            ctx.region.clone(),
            required(local, "SourceId")?.to_owned(),
        );
        if let Some(cutoff) = cutoffs.get(&key)
            && catalog::time(&doc["SnapshotCreateTime"])? > *cutoff
        {
            continue;
        }
        // A destination in another region may still be reading this archive.
        let busy=store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources WHERE
            (kind IN ('db','cluster') AND document->>'$.Local.RestoreSnapshotId'=?1)
            OR (kind IN ('snapshot','cluster-snapshot') AND document->>'Status'='copying' AND document->>'$.Local.CopySnapshotId'=?1))",
            [required(local,"Id")?],|r|r.get::<_,bool>(0))?;
        if !busy {
            doc["Status"] = json!("deleting");
            save(&*store.lock()?, &ctx, &kind, &name, &doc)?;
            snapshots::remove(store, runtime, &ctx, &doc)?;
        }
    }
    Ok(())
}

async fn publish(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    name: &str,
    source: &mut Value,
    start: i64,
) -> Result<(), Error> {
    let cluster = source.get("DBClusterArn").is_some();
    let kind = if cluster {
        "cluster-snapshot"
    } else {
        "snapshot"
    };
    let id = required(&source["Local"], "Id")?;
    {
        let db = store.lock()?;
        if db.query_row(
            "SELECT EXISTS(SELECT 1 FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3
            AND document->>'$.Local.SourceId'=?4 AND (document->>'Status' IN ('copying','creating')
            OR (document->>'SnapshotType'='automated' AND document->>'$.Local.Window'=?5)))",
            params![ctx.account, ctx.region, kind, id, start],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
    }
    history::maintain(runtime, store, ctx, source).await?;
    let Some(base) = source["Local"]["History"]
        .as_array()
        .and_then(|entries| entries.last())
    else {
        return Ok(());
    };
    if base["Window"] != start {
        return Ok(());
    }
    let time = catalog::time(&base["Time"])?;
    let identifier = format!("rds:{name}-{}", time.format("%Y-%m-%d-%H-%M"));
    let tags = if source["CopyTagsToSnapshot"] == true {
        source["Tags"].clone()
    } else {
        json!({})
    };
    let mut doc = snapshots::snapshot(ctx, source, &identifier, tags);
    doc["SnapshotType"] = json!("automated");
    doc["SnapshotCreateTime"] = base["Time"].clone();
    if !cluster {
        doc["OriginalSnapshotCreateTime"] = base["Time"].clone();
    }
    doc["Local"]["Baseline"] = base["Id"].clone();
    doc["Local"]["Window"] = json!(start);
    {
        let db = store.lock()?;
        absent(&db, ctx, kind, &identifier)?;
        save(&db, ctx, kind, &identifier, &doc)?;
    }
    snapshots::finish(store, runtime, ctx, &mut doc).await
}
