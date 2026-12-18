//! PostgreSQL data groups use in-place tablespaces so the database owns the data.
use super::*;

const KIND: &str = "data-group";
const ID: &str = "DataGroupIdentifier";
const CLUSTER: &str = "DBClusterIdentifier";
const TARGET: &str = "TargetDBClusterIdentifier";

fn key(ctx: &Context, value: &str) -> Result<String, Error> {
    if value.starts_with("arn:") {
        let (kind, id) = resource(ctx, value)?;
        if kind != KIND {
            return Err(invalid("Expected data group ARN"));
        }
        return Ok(id.into());
    }
    Ok(value.to_owned())
}

fn state(message: &str) -> Error {
    Error::new("InvalidDataGroupStateFault", message)
}

fn eligible(cluster: &Value) -> Result<(), Error> {
    if cluster["Status"] != "available"
        || cluster["Engine"] != "aurora-postgresql"
        || cluster["StorageType"] != "aurora-iopt1"
        || cluster.get("DBClusterGroupIdentifier").is_some()
        || cluster["ClusterScalabilityType"] == "limitless"
        || !cluster["DBClusterMembers"]
            .as_array()
            .is_some_and(|ms| ms.iter().any(|m| m["IsClusterWriter"] == true))
    {
        return Err(clusters::state_error(
            "Data groups require an available I/O-optimized Aurora PostgreSQL cluster with a writer",
        ));
    }
    Ok(())
}

fn vacancy(db: &Connection, ctx: &Context, cluster: &str, name: &str) -> Result<(), Error> {
    let docs = list(db, ctx, KIND)?;
    let mut count = 0;
    for doc in docs
        .iter()
        .filter(|d| d[CLUSTER] == cluster || d[TARGET] == cluster)
    {
        if doc["DataGroupName"] == name {
            return Err(Error::new(
                "DataGroupNameInUseFault",
                "Data group name is already in use",
            ));
        }
        count += 1;
    }
    if count >= 100 {
        return Err(Error::new(
            "DataGroupQuotaExceededFault",
            "Maximum 100 data groups per cluster",
        ));
    }
    Ok(())
}

fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut docs = if let Some(id) = text(input, ID) {
        vec![load(db, ctx, KIND, &key(ctx, id)?)?]
    } else {
        list(db, ctx, KIND)?
    };
    if let Some(cluster) = text(input, CLUSTER) {
        let name = clusters::cluster_name(ctx, cluster)?;
        load(db, ctx, "cluster", &name)?;
        docs.retain(|doc| doc[CLUSTER] == name);
    }
    for filter in members(input, "Filters")?.into_values() {
        let field = match required(&filter, "Name")? {
            "datagroup-id" => ID,
            "datagroup-name" => "DataGroupName",
            "db-cluster-id" => CLUSTER,
            "target-db-cluster-id" => TARGET,
            "datagroup-status" => "Status",
            _ => return Err(invalid("Unsupported data group filter")),
        };
        let values = members(&filter, "Values")?
            .into_values()
            .map(|v| {
                let value = required(&v, "Value")?;
                match field {
                    CLUSTER | TARGET => clusters::cluster_name(ctx, value),
                    ID => key(ctx, value),
                    _ => Ok(value.to_lowercase()),
                }
            })
            .collect::<Result<Vec<_>, Error>>()?;
        if values.is_empty() {
            return Err(invalid("Empty filter"));
        }
        docs.retain(|doc| values.iter().any(|v| doc[field] == *v));
    }
    page(
        ctx,
        "DescribeDataGroups",
        input,
        "DataGroups",
        docs.into_iter().map(public).collect(),
    )
}

pub(super) async fn create_space(
    runtime: &Databases,
    cluster: &Value,
    name: &str,
) -> Result<(), Error> {
    let owner = identifier(required(cluster, "MasterUsername")?);
    runtime.admin_sql(cluster,&format!("SET allow_in_place_tablespaces=on;\nCREATE TABLESPACE {} LOCATION '';\nGRANT CREATE ON TABLESPACE {} TO {owner};",identifier(name),identifier(name))).await?;
    Ok(())
}

pub(super) async fn drop_space(
    runtime: &Databases,
    cluster: &Value,
    name: &str,
) -> Result<(), Error> {
    runtime
        .admin_sql(cluster, &format!("DROP TABLESPACE {};", identifier(name)))
        .await
        .map_err(|_| state("Drop databases and objects in the data group first"))?;
    Ok(())
}

pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    cluster: &mut Value,
    doc: &Value,
    add: bool,
) -> Result<(), Error> {
    let journal = cluster["Local"]
        .as_object_mut()
        .unwrap()
        .entry("DataGroups")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .unwrap();
    if add {
        journal.push(json!({"DataGroupIdentifier":doc[ID],"DataGroupName":doc["DataGroupName"],"Tags":doc["Tags"],"Start":chrono::Utc::now().to_rfc3339()}));
    } else if let Some(row) = journal
        .iter_mut()
        .rev()
        .find(|row| row[ID] == doc[ID] && row.get("End").is_none())
    {
        row["End"] = json!(chrono::Utc::now().to_rfc3339());
    }
    cluster["CustomDataGroupPresent"] = json!(journal.iter().any(|row| row.get("End").is_none()));
    save(db, ctx, "cluster", required(cluster, CLUSTER)?, cluster)
}

const SELECTION: &str = "DataGroupRestoreConfigurations";

pub(super) fn selection(input: &Value) -> Result<Option<BTreeSet<String>>, Error> {
    if !input.as_object().is_some_and(|fields| {
        fields
            .keys()
            .any(|key| key.split('.').next() == Some(SELECTION))
    }) {
        return Ok(None);
    }
    if text(input, "RestoreType") == Some("copy-on-write") {
        return Err(Error::new(
            "InvalidParameterCombination",
            "A clone includes all data groups",
        ));
    }
    let configs = members(input, SELECTION)?;
    if configs.len() > 100 || configs.is_empty() && input.get(SELECTION) != Some(&json!("")) {
        return Err(invalid("Expected a list of up to 100 data groups"));
    }
    let mut selected = BTreeSet::new();
    for config in configs.into_values() {
        let id = required(&config, ID)?;
        if config.get("KmsKeyId").is_some() {
            return Err(Error::unsupported("Independent data group KMS keys"));
        }
        if config.as_object().unwrap().len() != 1 {
            return Err(invalid(
                "Expected DataGroupIdentifier without additional encryption settings",
            ));
        }
        if !selected.insert(id.to_owned()) {
            return Err(invalid("Duplicate data group identifier"));
        }
    }
    Ok(Some(selected))
}

pub(super) fn restore(
    db: &Connection,
    ctx: &Context,
    cluster: &mut Value,
    backup: &Value,
    mut selected: Option<BTreeSet<String>>,
) -> Result<String, Error> {
    use crate::rds::backups::time;
    let mut sql = String::new();
    let at = backup["Local"].get("RestoreTime").map(time).transpose()?;
    for row in backup["Local"]["DataGroups"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if let Some(at) = at {
            if at < time(&row["Start"])?
                || row
                    .get("End")
                    .map(time)
                    .transpose()?
                    .is_some_and(|end| at >= end)
            {
                continue;
            }
        } else if row.get("End").is_some() {
            continue;
        }
        if cluster["StorageType"] != "aurora-iopt1" {
            return Err(clusters::state_error(
                "Restoring data groups requires I/O-optimized storage",
            ));
        }
        if let Some(ids) = &mut selected
            && !ids.remove(required(row, ID)?)
        {
            // The native backup includes all tablespaces. Filter the private copy
            // before publishing it. The operations can replay after interruption.
            let name = required(row, "DataGroupName")?;
            sql.push_str(&format!("SELECT format('DROP DATABASE %I',datname) FROM pg_database d JOIN pg_tablespace t ON d.dattablespace=t.oid WHERE t.spcname={} AND NOT d.datistemplate AND d.datname <> 'postgres'\n\\gexec\nDROP TABLESPACE IF EXISTS {};\n",quote(name),identifier(name)));
            continue;
        }
        let id = format!("dg-{}", uuid::Uuid::new_v4());
        let doc = json!({"DataGroupIdentifier":id,"DataGroupArn":arn(ctx,KIND,&id),"DataGroupName":row["DataGroupName"],"DBClusterIdentifier":cluster[CLUSTER],
            "Status":"restoring","DataGroupCreateTime":chrono::Utc::now().to_rfc3339(),"Tags":row["Tags"],"Local":{}});
        save(db, ctx, KIND, &id, &doc)?;
        record(db, ctx, cluster, &doc, true)?;
    }
    if selected.is_some_and(|ids| !ids.is_empty()) {
        return Err(invalid(
            "Requested data group is absent at the restore point",
        ));
    }
    Ok(sql)
}

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeDataGroups" {
        return describe(&*store.lock()?, ctx, input);
    }
    if action == "DescribeDBClusterSnapshotDataGroups"
        || action == "DescribeDataGroupRestoreWindows"
    {
        return history_view(&*store.lock()?, ctx, input, action);
    }
    if runtime.pglite.is_some() {
        return Err(Error::unsupported("Data groups require native PostgreSQL"));
    }
    let create = action == "CreateDataGroup";
    let mut doc = if create {
        let name = required(input, "DataGroupName")?.to_ascii_lowercase();
        if name.len() > 36
            || !name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            || !name.bytes().all(|c| c.is_ascii_alphanumeric())
        {
            return Err(invalid("Invalid data group name"));
        }
        if input.get("KmsKeyId").is_some() {
            return Err(Error::unsupported("Independent data group KMS keys"));
        }
        if input
            .as_object()
            .unwrap()
            .keys()
            .any(|k| k.starts_with("AdditionalEncryptionContext"))
        {
            return Err(invalid("AdditionalEncryptionContext requires KmsKeyId"));
        }
        let id = format!("dg-{}", uuid::Uuid::new_v4());
        json!({"DataGroupIdentifier":id,"DataGroupArn":arn(ctx,KIND,&id),"DataGroupName":name,"DBClusterIdentifier":clusters::cluster_name(ctx,required(input,CLUSTER)?)?,
            "Status":"creating","DataGroupCreateTime":chrono::Utc::now().to_rfc3339(),"Tags":tags(input)?,"Local":{}})
    } else {
        load(&*store.lock()?, ctx, KIND, &key(ctx, required(input, ID)?)?)?
    };
    let id = required(&doc, ID)?.to_owned();
    let name = required(&doc, "DataGroupName")?.to_owned();
    let owner = required(&doc, CLUSTER)?.to_owned();
    let mut source = load(&*store.lock()?, ctx, "cluster", &owner)?;
    eligible(&source)?;
    let mut removed = false;
    match action {
        "CreateDataGroup" => {
            vacancy(&*store.lock()?, ctx, &owner, &name)?;
            data_endpoints::configure(&*store.lock()?, ctx, input, &mut doc, &source)?;
            create_space(runtime, &source, &name).await?;
        }
        "ModifyDataGroup" if doc["Status"] == "active" => {
            data_endpoints::configure(&*store.lock()?, ctx, input, &mut doc, &source)?;
            doc["Status"] = json!("modifying");
        }
        "DeleteDataGroup" if doc["Status"] == "active" => {
            if source["BackupRetentionPeriod"] != 0 {
                history::maintain(runtime, store, ctx, &mut source).await?;
                history::checkpoint(runtime, store, ctx, &mut source).await?;
            }
            if let Err(error) = drop_space(runtime, &source, &name).await {
                let occupied = runtime.admin_sql(&source, &format!(
                    "SELECT EXISTS(SELECT FROM pg_tablespace t CROSS JOIN LATERAL pg_tablespace_databases(t.oid) WHERE t.spcname={})", quote(&name)
                )).await?;
                if occupied.trim() == "t" {
                    events::data_group_failure(
                        &*store.lock()?,
                        ctx,
                        &doc,
                        537,
                        "Data group not empty and cannot be deleted",
                    )?;
                }
                return Err(error);
            }
            doc["Status"] = json!("deleting");
            removed = true;
        }
        "MoveDataGroup" => {
            let op = required(input, "MoveOperation")?;
            match op {
                "prepare-move" if doc["Status"] == "active" => {
                    let to = clusters::cluster_name(ctx, required(input, TARGET)?)?;
                    if to == owner {
                        return Err(invalid("Source and target must differ"));
                    }
                    let db = store.lock()?;
                    let destination = load(&db, ctx, "cluster", &to)?;
                    eligible(&destination)?;
                    if source["DataGroupDomainIdentifier"]
                        != destination["DataGroupDomainIdentifier"]
                        || source["EngineVersion"] != destination["EngineVersion"]
                        || source["Port"] != destination["Port"]
                        || source["StorageEncrypted"] != destination["StorageEncrypted"]
                    {
                        return Err(clusters::state_error(
                            "Target engine version, port and encryption must match",
                        ));
                    }
                    vacancy(&db, ctx, &to, &name)?;
                    data_endpoints::configure(&db, ctx, input, &mut doc, &destination)?;
                    doc["Local"]["TargetId"] = destination["Local"]["Id"].clone();
                    doc[TARGET] = json!(to);
                    doc["Status"] = json!("preparing-for-move");
                }
                "cancel-move"
                    if matches!(
                        text(&doc, "Status"),
                        Some("preparing-for-move" | "ready-to-move")
                    ) =>
                {
                    doc.as_object_mut().unwrap().remove(TARGET);
                    doc["Status"] = json!("cancelling-move");
                }
                "execute-move" if doc["Status"] == "ready-to-move" => {
                    let to = clusters::cluster_name(ctx, required(input, TARGET)?)?;
                    if doc[TARGET] != to {
                        return Err(state("Target differs from prepared move"));
                    }
                    let destination = load(&*store.lock()?, ctx, "cluster", &to)?;
                    eligible(&destination)?;
                    if destination["Local"]["Id"] != doc["Local"]["TargetId"] {
                        return Err(state("The prepared target was replaced"));
                    }
                    data_moves::transfer(
                        runtime,
                        store,
                        ctx,
                        &mut doc,
                        &source,
                        &destination,
                        &name,
                    )
                    .await?;
                    return Ok(json!({"DataGroup":public(doc)}));
                }
                "prepare-move" | "execute-move" | "cancel-move" => {
                    return Err(state("Invalid move state"));
                }
                _ => return Err(invalid("Invalid MoveOperation")),
            }
        }
        _ => return Err(state("Data group must be active")),
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if create || removed {
        record(&tx, ctx, &mut source, &doc, create)?;
    }
    save(&tx, ctx, KIND, &id, &doc)?;
    tx.commit()?;
    Ok(json!({"DataGroup":public(doc)}))
}

pub(super) async fn reconcile(runtime: &Databases, store: &Store) -> Result<(), Error> {
    data_moves::recover(runtime, store).await?;
    data_endpoints::reconcile(runtime, store).await?;
    let db = store.lock()?;
    db.execute("UPDATE rds_resources AS dg SET document=json_set(document,'$.Status','active') WHERE kind='data-group' AND json_extract(document,'$.Status')='restoring' AND EXISTS(SELECT 1 FROM rds_resources c WHERE c.kind='cluster' AND c.account=dg.account AND c.region=dg.region AND c.name=json_extract(dg.document,'$.DBClusterIdentifier') AND json_extract(c.document,'$.Status')='available' AND json_array_length(c.document,'$.DBClusterMembers')>0)",[])?;
    db.execute("DELETE FROM rds_resources WHERE kind='data-group' AND json_extract(document,'$.Status')='deleting'",[])?;
    db.execute("UPDATE rds_resources SET document=json_set(document,'$.Status',CASE json_extract(document,'$.Status') WHEN 'preparing-for-move' THEN 'ready-to-move' ELSE 'active' END) WHERE kind='data-group' AND json_extract(document,'$.Local.Move') IS NULL AND json_extract(document,'$.Status') IN ('creating','modifying','preparing-for-move','cancelling-move','move-in-progress')",[])?;
    Ok(())
}

fn history_view(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    action: &str,
) -> Result<Value, Error> {
    use crate::rds::backups::{document, expired, time};
    let id = text(input, ID).map(|v| key(ctx, v)).transpose()?;
    let mut rows = Vec::new();
    if action == "DescribeDBClusterSnapshotDataGroups" {
        let snapshots = if let Some(name) = text(input, "DBClusterSnapshotIdentifier") {
            vec![load(
                db,
                ctx,
                "cluster-snapshot",
                &crate::rds::snapshots::identifier(ctx, name, "cluster-snapshot")?,
            )?]
        } else {
            list(db, ctx, "cluster-snapshot")?
        };
        for snapshot in snapshots {
            for dg in snapshot["Local"]["DataGroups"]
                .as_array()
                .into_iter()
                .flatten()
            {
                if dg.get("End").is_none() && id.as_ref().is_none_or(|id| dg[ID] == *id) {
                    rows.push(json!({"DataGroupIdentifier":dg[ID],"DataGroupName":dg["DataGroupName"],"DBClusterSnapshotIdentifier":snapshot["DBClusterSnapshotIdentifier"],"DBClusterIdentifier":snapshot[CLUSTER],"DBClusterSnapshotCreateTime":snapshot["SnapshotCreateTime"]}));
                }
            }
        }
        if rows.is_empty() && id.is_some() {
            return Err(Error::new(
                "DBClusterSnapshotDataGroupNotFoundFault",
                "No snapshot contains this data group",
            ));
        }
        return page(ctx, action, input, "DBClusterSnapshotDataGroups", rows);
    }
    let arn = text(input, "DBClusterAutomatedBackupsArn");
    let at = input.get("RestoreToTime").map(time).transpose()?;
    if id.is_some() == arn.is_some() || arn.is_some() && at.is_none() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify a data group or an automated backup ARN with RestoreToTime",
        ));
    }
    let mut backups = list(db, ctx, "cluster-auto-backup")?;
    backups.retain(|b| !expired(b));
    for cluster in list(db, ctx, "cluster")? {
        if cluster["Local"].get("DataGroups").is_some() && cluster["BackupRetentionPeriod"] != 0 {
            backups.push(document(ctx, &cluster)?);
        }
    }
    if let Some(arn) = arn
        && !backups
            .iter()
            .any(|b| b["DBClusterAutomatedBackupsArn"] == arn)
    {
        return Err(Error::new(
            "DBClusterAutomatedBackupNotFoundFault",
            "No such automated backup",
        ));
    }
    for backup in backups {
        if arn.is_some_and(|a| backup["DBClusterAutomatedBackupsArn"] != a) {
            continue;
        }
        let window = &backup["RestoreWindow"];
        if window.get("LatestTime").is_none() {
            continue;
        }
        for dg in backup["Local"]["DataGroups"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if id.as_ref().is_some_and(|id| dg[ID] != *id) {
                continue;
            }
            let start = time(&dg["Start"])?.max(time(&window["EarliestTime"])?);
            let end = time(dg.get("End").unwrap_or(&window["LatestTime"]))?
                .min(time(&window["LatestTime"])?);
            if start > end || at.is_some_and(|t| t < start || t > end) {
                continue;
            }
            rows.push(json!({"DataGroupIdentifier":dg[ID],"DBClusterAutomatedBackupsArn":backup["DBClusterAutomatedBackupsArn"],"RestoreWindow":{"EarliestTime":start.to_rfc3339(),"LatestTime":end.to_rfc3339()}}));
        }
    }
    if rows.is_empty() {
        return Err(Error::new(
            "DataGroupRestoreWindowNotFoundFault",
            "No matching data group restore window",
        ));
    }
    page(ctx, action, input, "DataGroupRestoreWindows", rows)
}
