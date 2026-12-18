//! Native history retained after a cluster leaves its group.
use super::*;
use crate::rds::backups as catalog;
use std::collections::HashSet;

pub(super) async fn detach(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    input: &Value,
) -> Result<Option<Value>, Error> {
    let mut source = {
        let db = store.lock()?;
        let group_id =
            cluster_groups::identifier(&db, ctx, required(input, "DBClusterGroupIdentifier")?)?;
        let group = load(&db, ctx, "cluster-group", &group_id)?;
        let cluster_id = clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?;
        let cluster = load(&db, ctx, "cluster", &cluster_id)?;
        if cluster["Status"] != "available"
            || cluster["DBClusterGroupIdentifier"] != group_id
            || !matches!(text(&group, "Status"), Some("available" | "failed"))
            || list(&db, ctx, "db")?
                .iter()
                .any(|instance| instance["DBClusterIdentifier"] == cluster_id)
        {
            return Ok(None);
        }
        snapshots::guard_source(&db, ctx, &cluster)?;
        cluster
    };
    history::maintain(runtime, store, ctx, &mut source).await?;
    history::checkpoint(runtime, store, ctx, &mut source).await?;
    if source["Local"].get("HistoryLatestTime").is_none() {
        return Err(Error::unsupported(
            "Group backup requires native database history",
        ));
    }
    let mut archive = source.clone();
    let id = uuid::Uuid::new_v4().to_string();
    archive["Local"]["Id"] = json!(id);
    archive["Local"]
        .as_object_mut()
        .unwrap()
        .remove("StandbySource");
    // Publish ownership first so interrupted copies can be reclaimed.
    save(&*store.lock()?, ctx, "group-archive", &id, &archive)?;
    history::retain(runtime, &source, &mut archive).await?;
    Ok(Some(archive))
}

pub(super) fn cleanup(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let db = store.lock()?;
    let rows = {
        let mut query = db.prepare("SELECT account,region,kind,name,document FROM rds_resources WHERE kind IN ('cluster-group','cluster-group-auto-backup','group-archive')")?;
        query
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let now = chrono::Utc::now();
    let mut referenced = HashSet::new();
    for (account, region, kind, name, raw) in &rows {
        if kind == "group-archive" {
            continue;
        }
        let mut document: Value = serde_json::from_str(raw)?;
        // Existing groups had no membership journal. Begin at upgrade without
        // inventing earlier membership for a cluster that may have rejoined.
        if kind == "cluster-group" && document["Local"].get("Intervals").is_none() {
            let ctx = Context {
                account: account.clone(),
                region: region.clone(),
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            document["Local"]["Intervals"] = json!([]);
            for cluster in list(&db, &ctx, "cluster")?
                .iter()
                .filter(|cluster| cluster["DBClusterGroupIdentifier"] == name.as_str())
            {
                cluster_groups::join(&mut document, cluster);
            }
            document["Local"]["BackupStart"] = json!(chrono::Utc::now().to_rfc3339());
            save(&db, &ctx, kind, name, &document)?;
        }
        let cutoff = catalog::cutoff(&document, now)?;
        if kind == "cluster-group-auto-backup"
            && document["Local"]
                .get("BackupEnd")
                .is_some_and(|end| catalog::time(end).is_ok_and(|end| end < cutoff))
        {
            db.execute(
                "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
                params![account, region, kind, name],
            )?;
            continue;
        }
        if let Some(intervals) = document["Local"]["Intervals"].as_array_mut() {
            let before = intervals.len();
            intervals.retain(|interval| {
                !interval["MembershipInterval"]
                    .get("End")
                    .is_some_and(|end| catalog::time(end).is_ok_and(|end| end < cutoff))
            });
            for interval in intervals.iter() {
                if let Some(id) = interval["Local"]["Id"].as_str() {
                    referenced.insert(id.to_owned());
                }
            }
            if intervals.len() != before {
                db.execute("UPDATE rds_resources SET document=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4", params![account, region, kind, name, serde_json::to_string(&document)?])?;
            }
        }
    }
    for (account, region, kind, name, raw) in &rows {
        if kind != "group-archive" || referenced.contains(name) {
            continue;
        }
        let document: Value = serde_json::from_str(raw)?;
        let directory = runtime.directory(&document)?;
        if directory.exists() {
            fs::remove_dir_all(directory).map_err(runtime_error)?;
        }
        db.execute(
            "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
            params![account, region, kind, name],
        )?;
    }
    Ok(())
}
