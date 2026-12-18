//! Group snapshots own an independent native archive for each captured cluster.
use super::*;
use crate::rds::snapshots::identifier;

const KIND: &str = "cluster-group-snapshot";
const ID: &str = "DBClusterGroupSnapshotIdentifier";
const GROUP: &str = "DBClusterGroupIdentifier";

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "RestoreDBClusterGroupFromSnapshot" {
        return restore(store, runtime, ctx, input, None).await;
    }
    if action == "RestoreDBClusterGroupToPointInTime" {
        let mut fields = input.clone();
        let backup = recovery_point(store, runtime, ctx, &mut fields).await?;
        return restore(store, runtime, ctx, &fields, Some(backup)).await;
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(key.as_str(), "Action" | "Version")
            && key != ID
            && !(action == "CreateDBClusterGroupSnapshot"
                && (key == GROUP || key.starts_with("Tags.Tag.")))
            && !(action == "DescribeDBClusterGroupSnapshots"
                && (matches!(
                    key.as_str(),
                    "DBClusterGroupIdentifier" | "SnapshotType" | "MaxRecords" | "Marker"
                ) || key.starts_with("Filters.Filter.")))
        {
            return Err(Error::unsupported(&format!("{action} {key}")));
        }
    }
    if action == "DescribeDBClusterGroupSnapshots" {
        return describe(store, ctx, input);
    }
    if action == "DeleteDBClusterGroupSnapshot" {
        let name = identifier(ctx, required(input, ID)?, KIND)?;
        let mut doc = load(&*store.lock()?, ctx, KIND, &name)?;
        if !matches!(
            text(&doc, "Status"),
            Some("available" | "failed" | "deleting")
        ) {
            return Err(Error::new(
                "InvalidDBClusterGroupSnapshotState",
                "Snapshot is still being created",
            ));
        }
        guard_restore(&*store.lock()?, ctx, &doc)?;
        doc["Status"] = json!("deleting");
        save(&*store.lock()?, ctx, KIND, &name, &doc)?;
        remove(store, runtime, ctx, &doc)?;
        doc["Status"] = json!("deleted");
        return Ok(json!({"DBClusterGroupSnapshot":public(doc)}));
    }
    let name = name(input, ID)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    absent(&tx, ctx, KIND, &name)?;
    if list(&tx, ctx, KIND)?.len() >= 10 {
        return Err(Error::new(
            "DBClusterGroupSnapshotQuotaExceeded",
            "Manual group snapshot quota exceeded",
        ));
    }
    let group_name = super::cluster_groups::identifier(&tx, ctx, required(input, GROUP)?)?;
    let group = load(&tx, ctx, "cluster-group", &group_name)?;
    if group["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBClusterGroupState",
            "Group must be available",
        ));
    }
    let sources: Vec<_> = list(&tx, ctx, "cluster")?
        .into_iter()
        .filter(|doc| doc[GROUP] == group_name)
        .collect();
    if sources.is_empty() || sources.iter().any(|doc| doc["Status"] != "available") {
        return Err(Error::new(
            "InvalidDBClusterGroupState",
            "Group must contain available clusters",
        ));
    }
    let mut snapshot_tags = json!(tags(input)?);
    if snapshot_tags
        .as_object()
        .is_some_and(|tags| tags.is_empty())
        && group["CopyTagsToSnapshot"] == true
    {
        snapshot_tags = group["Tags"].clone();
    }
    let members: Vec<_> = sources
        .iter()
        .map(|source| snapshots::snapshot(ctx, source, &name, json!({})))
        .collect();
    let public_members: Vec<_> = sources.iter().map(|source| {
        let mut member = json!({"DBClusterIdentifier":source["DBClusterIdentifier"],"DBClusterResourceId":source["DbClusterResourceId"],"EngineVersion":source["EngineVersion"]});
        for key in ["KmsKeyId", "StorageEncryptionType"] {
            if let Some(value) = source.get(key) { member[key] = value.clone(); }
        }
        member
    }).collect();
    let mut doc = json!({
        "DBClusterGroupSnapshotIdentifier":name,"DBClusterGroupIdentifier":group_name,
        "DBClusterGroupResourceId":group["DBClusterGroupResourceId"],
        "DBClusterGroupSnapshotArn":arn(ctx,KIND,&name),"SnapshotType":"manual",
        "SnapshotCreateTime":chrono::Utc::now().to_rfc3339(),"Engine":group["Engine"],"Status":"creating",
        "DBClusterGroupMemberSnapshots":public_members,"Tags":snapshot_tags,
        "Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":group["Local"]["Id"],"Members":members}
    });
    for key in [
        "BackupRetentionPeriod",
        "PreferredBackupWindow",
        "AdminUsername",
    ] {
        if let Some(value) = group.get(key) {
            doc[key] = value.clone();
        }
    }
    save(&tx, ctx, KIND, &name, &doc)?;
    tx.commit()?;
    Ok(json!({"DBClusterGroupSnapshot":public(doc)}))
}

fn describe(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let db = store.lock()?;
    let mut docs = if let Some(id) = text(input, ID) {
        vec![load(&db, ctx, KIND, &identifier(ctx, id, KIND)?)?]
    } else {
        list(&db, ctx, KIND)?
    };
    if let Some(group) = text(input, GROUP) {
        let group = super::cluster_groups::identifier(&db, ctx, group)?;
        docs.retain(|doc| doc[GROUP] == group);
    }
    if let Some(kind) = text(input, "SnapshotType") {
        if !matches!(kind, "manual" | "automated") {
            return Err(invalid("Invalid SnapshotType"));
        }
        docs.retain(|doc| doc["SnapshotType"] == kind);
    }
    for filter in members(input, "Filters")?.into_values() {
        let key = match required(&filter, "Name")? {
            "db-cluster-group-id" => GROUP,
            "db-cluster-group-snapshot-id" => ID,
            _ => return Err(invalid("Unsupported group snapshot filter")),
        };
        let values = members(&filter, "Values")?
            .into_values()
            .map(|value| {
                if key == ID {
                    identifier(ctx, required(&value, "Value")?, KIND)
                } else {
                    super::cluster_groups::identifier(&db, ctx, required(&value, "Value")?)
                }
            })
            .collect::<Result<Vec<_>, Error>>()?;
        if values.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        docs.retain(|doc| values.iter().any(|value| doc[key] == *value));
    }
    page(
        ctx,
        "DescribeDBClusterGroupSnapshots",
        input,
        "DBClusterGroupSnapshots",
        docs.into_iter().map(public).collect(),
    )
}

pub(super) async fn reconcile(runtime: &Databases, store: &Store) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement = db.prepare("SELECT account,region,name FROM rds_resources WHERE kind='cluster-group-snapshot' AND json_extract(document,'$.Status') IN ('creating','deleting')")?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc = load(&*store.lock()?, &ctx, KIND, &name)?;
        if doc["Status"] == "deleting" {
            remove(store, runtime, &ctx, &doc)?;
            continue;
        }
        let result = capture(store, runtime, &ctx, &mut doc).await;
        // Preserve tag changes made while native backup processes were running.
        let mut latest = load(&*store.lock()?, &ctx, KIND, &name)?;
        if latest["Local"]["Id"] != doc["Local"]["Id"] || latest["Status"] != "creating" {
            continue;
        }
        latest["Local"]["Members"] = doc["Local"]["Members"].clone();
        if result.is_ok() {
            latest["SnapshotDatabaseTime"] = latest["SnapshotCreateTime"].clone();
        }
        latest["Status"] = json!(if result.is_ok() {
            "available"
        } else {
            "failed"
        });
        save(&*store.lock()?, &ctx, KIND, &name, &latest)?;
        if let Err(error) = result {
            tracing::warn!(%error, "Group snapshot capture failed");
        }
    }
    reconcile_restores(store)?;
    Ok(())
}

async fn capture(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let group = load(&*store.lock()?, ctx, "cluster-group", required(doc, GROUP)?)?;
    if group["Local"]["Id"] != doc["Local"]["SourceId"] || group["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBClusterGroupState",
            "Original group is not available",
        ));
    }
    let group_name = required(doc, GROUP)?.to_owned();
    // Select once, before any checkpoint. Later writes must not move the recovery target.
    let at = crate::rds::backups::time(&doc["SnapshotCreateTime"])?;
    let members = doc["Local"]["Members"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Missing group snapshot members"))?;
    for member in members {
        let mut source = load(
            &*store.lock()?,
            ctx,
            "cluster",
            required(member, "DBClusterIdentifier")?,
        )?;
        if source["Local"]["Id"] != member["Local"]["SourceId"]
            || source["Status"] != "available"
            || source[GROUP] != group_name
        {
            return Err(Error::new(
                "InvalidDBClusterGroupState",
                "Original member is no longer available in this group",
            ));
        }
        history::maintain(runtime, store, ctx, &mut source).await?;
        history::checkpoint(runtime, store, ctx, &mut source).await?;
        history::materialize(runtime, &source, member, at).await?;
        member["DBClusterGroupUpgradeWave"] = source["DBClusterGroupUpgradeWave"].clone();
        member["Status"] = json!("available");
        member["PercentProgress"] = json!(100);
    }
    Ok(())
}

fn remove(store: &Store, runtime: &Databases, ctx: &Context, doc: &Value) -> Result<(), Error> {
    guard_restore(&*store.lock()?, ctx, doc)?;
    let members = doc["Local"]["Members"]
        .as_array()
        .ok_or_else(|| Error::internal("Missing group snapshot members"))?;
    for member in members {
        let directory = runtime.directory(member)?;
        if directory.exists() {
            fs::remove_dir_all(directory).map_err(runtime_error)?;
        }
    }
    store.lock()?.execute(
        "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, KIND, required(doc, ID)?],
    )?;
    Ok(())
}

fn guard_restore(db: &Connection, ctx: &Context, snapshot: &Value) -> Result<(), Error> {
    let members = snapshot["Local"]["Members"]
        .as_array()
        .ok_or_else(|| Error::internal("Missing group snapshot members"))?;
    if list(db, ctx, "cluster")?.iter().any(|cluster| {
        members
            .iter()
            .any(|member| cluster["Local"]["RestoreSnapshotId"] == member["Local"]["Id"])
    }) {
        return Err(Error::new(
            "InvalidDBClusterGroupSnapshotState",
            "Snapshot members are being restored",
        ));
    }
    Ok(())
}

async fn recovery_point(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    fields: &mut Value,
) -> Result<Value, Error> {
    use crate::rds::backups::time;
    let latest = clusters::boolean(fields, "UseLatestRestorableTime", false)?;
    let fields = fields
        .as_object_mut()
        .ok_or_else(|| invalid("Expected Query fields"))?;
    fields.remove("UseLatestRestorableTime");
    let target = fields.remove("RestoreToTime");
    if latest == target.is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify a restore time or UseLatestRestorableTime=true",
        ));
    }
    let mut selector = json!({});
    for key in [GROUP, "DBClusterGroupResourceId"] {
        if let Some(value) = fields.remove(&format!("Source{key}")) {
            selector[key] = value;
        }
    }
    let mut group = {
        let db = store.lock()?;
        if let Some(id) = text(&selector, GROUP)
            && selector.get("DBClusterGroupResourceId").is_none()
        {
            load(
                &db,
                ctx,
                "cluster-group",
                &cluster_groups::identifier(&db, ctx, id)?,
            )?
        } else {
            group_backups::select(&db, ctx, &selector)?
        }
    };
    let window = group_backups::window(&group)?;
    let at = time(target.as_ref().unwrap_or(&window["LatestTime"]))?;
    if at < time(&window["EarliestTime"])? || at > time(&window["LatestTime"])? {
        return Err(invalid("Restore time is outside the group backup window"));
    }
    let mut copies = Vec::new();
    for interval in group["Local"]["Intervals"].as_array().into_iter().flatten() {
        if !group_backups::includes(interval, at)? {
            continue;
        }
        let source = if let Some(id) = text(&interval["Local"], "Id") {
            load(&*store.lock()?, ctx, "group-archive", id)?
        } else {
            let mut source = load(
                &*store.lock()?,
                ctx,
                "cluster",
                required(interval, "DBClusterIdentifier")?,
            )?;
            if source["DbClusterResourceId"] != interval["DBClusterResourceId"]
                || source["Status"] != "available"
            {
                return Err(clusters::state_error("Original member is unavailable"));
            }
            history::maintain(runtime, store, ctx, &mut source).await?;
            history::checkpoint(runtime, store, ctx, &mut source).await?;
            source
        };
        if time(&source["Local"]["HistoryLatestTime"])? < at {
            return Err(invalid("Member history does not cover the requested time"));
        }
        let mut copy = snapshots::snapshot(ctx, &source, "restore", json!({}));
        copy["DBClusterArn"] = source["DBClusterArn"].clone();
        copy["DBClusterGroupUpgradeWave"] = source["DBClusterGroupUpgradeWave"].clone();
        let id = required(&copy["Local"], "Id")?.to_owned();
        // The ordinary restore cleanup owns staged archives, including interrupted requests.
        save(&*store.lock()?, ctx, "cluster-restore", &id, &copy)?;
        history::materialize(runtime, &source, &mut copy, at).await?;
        copies.push(copy);
    }
    if copies.is_empty() {
        return Err(Error::new(
            "InvalidDBClusterGroupState",
            "No members at the requested time",
        ));
    }
    group["Local"]["Members"] = json!(copies);
    Ok(group)
}

async fn restore(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
    recovery: Option<Value>,
) -> Result<Value, Error> {
    let snapshot = match recovery {
        Some(group) => group,
        None => {
            let name = identifier(ctx, required(input, ID)?, KIND)?;
            let snapshot = load(&*store.lock()?, ctx, KIND, &name)?;
            if snapshot["Status"] != "available" {
                return Err(Error::new(
                    "InvalidDBClusterGroupSnapshotState",
                    "Snapshot must be available",
                ));
            }
            snapshot
        }
    };
    let version = runtime.version_for(required(&snapshot, "Engine")?).await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut group_input = json!({});
    let mut common = json!({});
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        if key == ID || key.starts_with("MemberClusterOverrides.") {
            continue;
        }
        if let Some(field) = key.strip_prefix("MemberClusterProvisioningConfiguration.") {
            common[field] = value.clone();
        } else {
            group_input[key] = value.clone();
        }
    }
    group_input["Engine"] = snapshot["Engine"].clone();
    for key in ["BackupRetentionPeriod", "PreferredBackupWindow"] {
        if group_input.get(key).is_none() {
            if let Some(value) = snapshot.get(key) {
                group_input[key] = json!(
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                );
            }
        }
    }
    if let Some(admin) = snapshot.get("AdminUsername") {
        if input.get("AdminUsername").is_some() {
            return Err(invalid("Snapshot already has an admin user"));
        }
        group_input["AdminUsername"] = admin.clone();
    }
    let snapshot_members = snapshot["Local"]["Members"]
        .as_array()
        .filter(|members| !members.is_empty())
        .ok_or_else(|| Error::internal("Missing group snapshot members"))?;
    let mut overrides = BTreeMap::new();
    for entry in members(input, "MemberClusterOverrides")?.into_values() {
        for key in entry.as_object().unwrap().keys() {
            if !matches!(
                key.as_str(),
                "SourceDBClusterResourceId" | "DBClusterIdentifier"
            ) && !key.starts_with("ProvisioningConfiguration.")
            {
                return Err(Error::unsupported(&format!("MemberClusterOverrides {key}")));
            }
        }
        let source = required(&entry, "SourceDBClusterResourceId")?.to_owned();
        if !snapshot_members
            .iter()
            .any(|member| member["DbClusterResourceId"] == source)
            || overrides.insert(source, entry).is_some()
        {
            return Err(invalid(
                "Member overrides must identify distinct snapshot members",
            ));
        }
    }
    super::cluster_groups::dispatch(&tx, ctx, "CreateDBClusterGroup", &group_input, None)?;
    let group_name = name(&group_input, GROUP)?;
    let mut group = load(&tx, ctx, "cluster-group", &group_name)?;
    let mut restored = Vec::new();
    for (index, member) in snapshot_members.iter().enumerate() {
        let mut fields = common.clone();
        let entry = overrides.get(required(member, "DbClusterResourceId")?);
        if let Some(entry) = entry {
            for (key, value) in entry.as_object().unwrap() {
                if let Some(field) = key.strip_prefix("ProvisioningConfiguration.") {
                    fields[field] = value.clone();
                }
            }
        }
        fields["DBClusterIdentifier"] = entry
            .and_then(|entry| entry.get("DBClusterIdentifier"))
            .cloned()
            .unwrap_or_else(|| {
                json!(format!(
                    "{}-{}",
                    &group_name[..group_name.len().min(58)],
                    index + 1
                ))
            });
        for key in fields.as_object().unwrap().keys() {
            if !matches!(
                key.as_str(),
                "CopyTagsToSnapshot"
                    | "DBSubnetGroupName"
                    | "DeletionProtection"
                    | "EngineLifecycleSupport"
                    | "DBClusterIdentifier"
            ) && !key.starts_with("Tags.Tag.")
            {
                return Err(Error::unsupported(&format!(
                    "MemberClusterProvisioningConfiguration {key}"
                )));
            }
        }
        fields["Engine"] = member["Engine"].clone();
        fields["PreferredBackupWindow"] = group["PreferredBackupWindow"].clone();
        fields["BackupRetentionPeriod"] = json!(group["BackupRetentionPeriod"].to_string());
        let mut cluster = clusters::create(
            &tx,
            runtime,
            ctx,
            &fields,
            &version,
            None,
            Some(member),
            None,
        )?;
        super::cluster_groups::validate_member(&group, &cluster)?;
        cluster["DBClusterGroupUpgradeWave"] =
            json!(member["DBClusterGroupUpgradeWave"].as_u64().unwrap_or(1));
        cluster[GROUP] = json!(group_name);
        let cluster_name = required(&cluster, "DBClusterIdentifier")?.to_owned();
        restored.push(json!({"Name":cluster_name,"Id":cluster["Local"]["Id"]}));
        save(&tx, ctx, "cluster", &cluster_name, &cluster)?;
    }
    group["Status"] = json!("restoring");
    group["Local"]["RestoreSnapshotId"] = snapshot["Local"]["Id"].clone();
    group["Local"]["RestoreMembers"] = json!(restored);
    save(&tx, ctx, "cluster-group", &group_name, &group)?;
    let result = super::cluster_groups::output(&tx, ctx, group)?;
    tx.commit()?;
    Ok(json!({"DBClusterGroup":result}))
}

fn reconcile_restores(store: &Store) -> Result<(), Error> {
    let db = store.lock()?;
    let rows = {
        let mut statement = db.prepare("SELECT account,region,name FROM rds_resources WHERE kind='cluster-group' AND json_extract(document,'$.Status')='restoring'")?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut group = load(&db, &ctx, "cluster-group", &name)?;
        let expected = group["Local"]["RestoreMembers"]
            .as_array()
            .ok_or_else(|| Error::internal("Missing restored members"))?;
        let clusters = list(&db, &ctx, "cluster")?;
        let mut ready = true;
        let mut failed = false;
        for member in expected {
            match clusters
                .iter()
                .find(|cluster| cluster["Local"]["Id"] == member["Id"])
            {
                Some(cluster) if cluster["Status"] == "available" => {}
                Some(cluster) if cluster["Status"] == "creating" => ready = false,
                _ => failed = true,
            }
        }
        if failed || ready {
            for cluster in clusters.iter().filter(|c| c[GROUP] == name) {
                cluster_groups::join(&mut group, cluster);
            }
            group["Status"] = json!(if failed { "failed" } else { "available" });
            group["Local"]
                .as_object_mut()
                .unwrap()
                .remove("RestoreSnapshotId");
            group["Local"]
                .as_object_mut()
                .unwrap()
                .remove("RestoreMembers");
            save(&db, &ctx, "cluster-group", &name, &group)?;
        }
    }
    Ok(())
}
