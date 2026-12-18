//! In-place Aurora MySQL recovery with retained native history branches.
use super::*;
use crate::rds::backups as catalog;

pub(super) fn configure(input: &Value, doc: &mut Value, creating: bool) -> Result<(), Error> {
    let Some(value) = text(input, "BacktrackWindow") else {
        return Ok(());
    };
    let window = value
        .parse::<u64>()
        .ok()
        .filter(|n| *n <= 259200)
        .ok_or_else(|| invalid("BacktrackWindow must be between 0 and 259200 seconds"))?;
    if doc["Engine"] != "aurora-mysql" {
        return Err(invalid("Backtrack is supported only by Aurora MySQL"));
    }
    if window > 0 {
        if !creating && doc["BacktrackWindow"].as_u64().unwrap_or(0) == 0 {
            return Err(invalid(
                "Backtrack cannot be enabled on an existing cluster",
            ));
        }
        if doc["StorageEncrypted"] == true
            || doc["EngineMode"] == "serverless"
            || input.get("GlobalClusterIdentifier").is_some()
            || input.get("ReplicationSourceIdentifier").is_some()
        {
            return Err(Error::unsupported(
                "Native backtrack for encrypted, global or serverless v1 clusters",
            ));
        }
    }
    doc["BacktrackWindow"] = json!(window);
    Ok(())
}

fn remove_archive(runtime: &Databases, doc: &Value) -> Result<(), Error> {
    let path = runtime.directory(doc)?;
    if path.exists() {
        fs::remove_dir_all(path).map_err(runtime_error)?;
    }
    Ok(())
}

fn records(store: &Store, ctx: &Context, doc: &Value) -> Result<Vec<Value>, Error> {
    Ok(list(&*store.lock()?, ctx, "cluster-backtrack")?
        .into_iter()
        .filter(|r| r["Local"]["ClusterId"] == doc["Local"]["Id"])
        .collect())
}
fn save_record(store: &Store, ctx: &Context, record: &Value) -> Result<(), Error> {
    save(
        &*store.lock()?,
        ctx,
        "cluster-backtrack",
        required(record, "BacktrackIdentifier")?,
        record,
    )
}
fn state(message: &str) -> Error {
    Error::new("InvalidDBClusterStateFault", message)
}

pub(super) fn describe(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?;
    let doc = load(&*store.lock()?, ctx, "cluster", &name)?;
    let mut values = records(store, ctx, &doc)?;
    if let Some(id) = text(input, "BacktrackIdentifier") {
        values.retain(|record| record["BacktrackIdentifier"] == id);
        if values.is_empty() {
            return Err(Error::new(
                "DBClusterBacktrackNotFoundFault",
                "Backtrack does not exist",
            ));
        }
    }
    for filter in members(input, "Filters")?.into_values() {
        let key = match required(&filter, "Name")? {
            "db-cluster-backtrack-id" => "BacktrackIdentifier",
            "db-cluster-backtrack-status" => "Status",
            _ => return Err(invalid("Unsupported backtrack filter")),
        };
        let wanted = members(&filter, "Values")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<Vec<_>, Error>>()?;
        if wanted.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        values.retain(|record| wanted.iter().any(|v| record[key] == *v));
    }
    values.sort_by(|a, b| {
        a["BacktrackRequestCreationTime"]
            .as_str()
            .cmp(&b["BacktrackRequestCreationTime"].as_str())
    });
    page(
        ctx,
        "DescribeDBClusterBacktracks",
        input,
        "DBClusterBacktracks",
        values.into_iter().map(public).collect(),
    )
}

pub(super) async fn prepare(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
) -> Result<String, Error> {
    if doc.get("DBClusterGroupIdentifier").is_some() {
        return Err(state("Remove the cluster from its group before backtracking"));
    }
    if doc["Engine"] != "aurora-mysql" || doc["BacktrackWindow"].as_u64().unwrap_or(0) == 0 {
        return Err(state(
            "Cluster does not have Aurora MySQL Backtrack enabled",
        ));
    }
    if doc["Status"] != "available" || doc["Local"].get("Backtrack").is_some() {
        return Err(state("Cluster must be available"));
    }
    if doc["StorageEncrypted"] == true
        || doc["EngineMode"] == "serverless"
        || doc.get("GlobalClusterIdentifier").is_some()
        || doc["Local"].get("GlobalSource").is_some()
    {
        return Err(Error::unsupported(
            "Native backtrack for encrypted, global or serverless v1 clusters",
        ));
    }
    let force = clusters::boolean(input, "Force", false)?;
    let earliest = clusters::boolean(input, "UseEarliestTimeOnPointInTimeUnavailable", false)?;
    if doc["Local"]["Parameters"]
        .get("binlog_format")
        .is_some_and(|value| value["ParameterValue"] != "OFF")
        && !force
    {
        return Err(state(
            "Backtracking a binlog-enabled cluster requires Force=true",
        ));
    }
    snapshots::guard_source(&*store.lock()?, ctx, doc)?;
    let now = chrono::Utc::now();
    let mut time = catalog::time(&input["BacktrackTo"])?;
    if time > now {
        return Err(invalid("BacktrackTo cannot be in the future"));
    }
    history::checkpoint(runtime, store, ctx, doc).await?;
    let cutoff = now - chrono::Duration::seconds(doc["BacktrackWindow"].as_i64().unwrap());
    let mut sources = records(store, ctx, doc)?
        .into_iter()
        .filter_map(|mut record| record["Local"].as_object_mut()?.remove("Timeline"))
        .collect::<Vec<_>>();
    sources.push(doc.clone());
    let minimum = sources
        .iter()
        .filter_map(|source| catalog::time(&source["Local"]["History"][0]["Time"]).ok())
        .min()
        .ok_or_else(|| state("No native history is available for backtrack"))?
        .max(cutoff);
    if time < minimum {
        if !earliest {
            return Err(invalid(
                "BacktrackTo precedes the earliest available backtrack time",
            ));
        }
        time = minimum;
    }
    // New branches take precedence only for timestamps they actually contain.
    sources.sort_by(|a, b| {
        a["Local"]["History"][0]["Time"]
            .as_str()
            .cmp(&b["Local"]["History"][0]["Time"].as_str())
    });
    let source = sources
        .iter()
        .rev()
        .find(|source| {
            catalog::time(&source["Local"]["History"][0]["Time"]).is_ok_and(|start| start <= time)
                && catalog::time(&source["Local"]["HistoryLatestTime"]).is_ok_and(|end| time <= end)
        })
        .ok_or_else(|| invalid("Requested time is outside the retained native history"))?;
    let id = uuid::Uuid::new_v4().to_string();
    let archive = json!({"Engine":"aurora-mysql","StorageEncrypted":false,"Local":{"Id":uuid::Uuid::new_v4().to_string()}});
    let mut timeline = doc.clone();
    timeline["Local"]["Id"] = json!(uuid::Uuid::new_v4().to_string());
    let record = json!({"DBClusterIdentifier":doc["DBClusterIdentifier"],"BacktrackIdentifier":id,
        "BacktrackTo":time.to_rfc3339(),"BacktrackedFrom":doc["Local"]["HistoryLatestTime"],
        "BacktrackRequestCreationTime":now.to_rfc3339(),"Status":"applying",
        "Local":{"ClusterId":doc["Local"]["Id"],"Stage":"materializing","Archive":archive,"Timeline":timeline,"Source":source}});
    doc["Local"]["Backtrack"] = json!(id);
    doc["Status"] = json!("backtracking");
    let saved = (|| -> Result<(), Error> {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        save(&tx, ctx, "cluster-backtrack", &id, &record)?;
        save(
            &tx,
            ctx,
            "cluster",
            required(doc, "DBClusterIdentifier")?,
            doc,
        )?;
        tx.commit()?;
        Ok(())
    })();
    if let Err(error) = saved {
        let _ = remove_archive(runtime, &archive);
        return Err(error);
    }
    Ok(id)
}

pub(super) async fn resume(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    let Some(id) = text(&doc["Local"], "Backtrack").map(str::to_owned) else {
        return Ok(());
    };
    let mut record = load(&*store.lock()?, ctx, "cluster-backtrack", &id)?;
    let root = runtime.directory(doc)?;
    let previous = runtime.directory(&record["Local"]["Timeline"])?;
    if record["Local"]["Stage"] == "materializing" {
        let source = record["Local"]["Source"].clone();
        let time = catalog::time(&record["BacktrackTo"])?;
        history::materialize(runtime, &source, &mut record["Local"]["Archive"], time).await?;
        record["Local"].as_object_mut().unwrap().remove("Source");
        record["Local"]["Stage"] = json!("prepared");
        save_record(store, ctx, &record)?;
    }
    if record["Local"]["Stage"] == "prepared" {
        let native_id = required(&doc["Local"], "Id")?.to_owned();
        members::stop(runtime, &format!("{native_id}:endpoint")).await?;
        custom_endpoints::stop(runtime, doc).await?;
        readers::stop_endpoint(runtime, doc).await?;
        members::stop_cluster(runtime, store, ctx, doc, "stopped").await?;
        readers::stop(live, doc).await;
        if let Some(mut child) = live.remove(&native_id) {
            stop_child(&mut child).await;
        }
        if root.exists() {
            mysql::fence(runtime, doc).await?;
        }
        for reader in readers::documents(doc, true) {
            mysql::fence(runtime, &reader).await?;
            runtime.remove(&reader).await?;
        }
        // The unique destination proves whether a pre-crash rename succeeded.
        if !previous.exists() {
            fs::rename(&root, &previous).map_err(runtime_error)?;
            fs::File::open(root.parent().unwrap())
                .and_then(|f| f.sync_all())
                .map_err(runtime_error)?;
        }
        record["Local"]["Stage"] = json!("restoring");
        save_record(store, ctx, &record)?;
    }
    if record["Local"]["Stage"] == "restoring" {
        for key in [
            "History",
            "HistoryLatestTime",
            "HistoryBinlogEnd",
            "HistoryPauses",
        ] {
            doc["Local"].as_object_mut().unwrap().remove(key);
        }
        doc["Local"]["RestoreSnapshotId"] = record["Local"]["Archive"]["Local"]["Id"].clone();
        doc["Local"]["RestoreSnapshotEncrypted"] = json!(false);
        doc["Local"]["RestoreTime"] = record["BacktrackTo"].clone();
        doc["Local"]["Initialized"] = json!(false);
        save_database(store, ctx, doc)?;
        runtime.start(live, doc).await?;
        doc["Local"]["Initialized"] = json!(true);
        record["Local"]["Stage"] = json!("restored");
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        save(&tx, ctx, "cluster-backtrack", &id, &record)?;
        save(
            &tx,
            ctx,
            "cluster",
            required(doc, "DBClusterIdentifier")?,
            doc,
        )?;
        tx.commit()?;
    }
    Ok(())
}

pub(super) async fn complete(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let Some(id) = text(&doc["Local"], "Backtrack").map(str::to_owned) else {
        return Ok(());
    };
    let mut record = load(&*store.lock()?, ctx, "cluster-backtrack", &id)?;
    record["Status"] = json!("completed");
    record["Local"]["Stage"] = json!("completed");
    doc["Local"].as_object_mut().unwrap().remove("Backtrack");
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        save(&tx, ctx, "cluster-backtrack", &id, &record)?;
        save(
            &tx,
            ctx,
            "cluster",
            required(doc, "DBClusterIdentifier")?,
            doc,
        )?;
        tx.commit()?;
    }
    prune(runtime, store, ctx, doc).await
}

pub(super) async fn prune(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    doc: &Value,
) -> Result<(), Error> {
    let cutoff = chrono::Utc::now()
        - chrono::Duration::seconds(doc["BacktrackWindow"].as_i64().unwrap_or(0));
    for mut record in records(store, ctx, doc)? {
        if record["Status"] != "completed" {
            continue;
        }
        let before = record.clone();
        if let Some(archive) = record["Local"].get("Archive").cloned() {
            remove_archive(runtime, &archive)?;
            record["Local"].as_object_mut().unwrap().remove("Archive");
        }
        if let Some(timeline) = record["Local"].get("Timeline").cloned() {
            if catalog::time(&timeline["Local"]["HistoryLatestTime"])? < cutoff {
                remove_archive(runtime, &timeline)?;
                record["Local"].as_object_mut().unwrap().remove("Timeline");
            } else {
                // Keep only immutable baselines and binlogs after recovery commits.
                let data = runtime.directory(&timeline)?.join("mysql-data");
                if data.exists() {
                    fs::remove_dir_all(data).map_err(runtime_error)?;
                }
            }
        }
        if record != before {
            save_record(store, ctx, &record)?;
        }
    }
    Ok(())
}

pub(super) async fn remove(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    doc: &Value,
) -> Result<(), Error> {
    for record in records(store, ctx, doc)? {
        for key in ["Archive", "Timeline"] {
            if let Some(source) = record["Local"].get(key) {
                remove_archive(runtime, source)?;
            }
        }
        store.lock()?.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='cluster-backtrack' AND name=?3",
            params![ctx.account,ctx.region,required(&record,"BacktrackIdentifier")?])?;
    }
    Ok(())
}
