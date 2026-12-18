//! Aurora group metadata; each member retains its independent database runtime.
use super::*;

const KIND: &str = "cluster-group";
const ID: &str = "DBClusterGroupIdentifier";

pub(in crate::rds) fn identifier(
    db: &Connection,
    ctx: &Context,
    value: &str,
) -> Result<String, Error> {
    if value.starts_with("arn:") {
        let (kind, resource_id) = resource(ctx, value)?;
        if kind != KIND {
            return Err(invalid("Expected a DB cluster group ARN"));
        }
        return list(db, ctx, KIND)?
            .into_iter()
            .find(|doc| doc["DBClusterGroupResourceId"] == resource_id)
            .map(|doc| required(&doc, ID).map(str::to_owned))
            .unwrap_or_else(|| Err(Error::new("DBClusterGroupNotFound", "Group does not exist")));
    }
    let id = name(&json!({ID:value}), ID)?;
    if id.len() > 63 {
        return Err(invalid(
            "DBClusterGroupIdentifier cannot exceed 63 characters",
        ));
    }
    Ok(id)
}

pub(super) fn wave(input: &Value) -> Result<u64, Error> {
    text(input, "DBClusterGroupUpgradeWave")
        .unwrap_or("1")
        .parse::<u64>()
        .ok()
        .filter(|n| (1..=10).contains(n))
        .ok_or_else(|| invalid("DBClusterGroupUpgradeWave must be 1 to 10"))
}

pub(super) fn validate_member(group: &Value, cluster: &Value) -> Result<(), Error> {
    if cluster["CustomDataGroupPresent"] == true || cluster.get("GlobalClusterIdentifier").is_some()
        || cluster["ClusterScalabilityType"] == "limitless"
        || cluster["EngineMode"] == "serverless"
        || cluster["ServerlessV2ScalingConfiguration"]["MinCapacity"].as_f64() == Some(0.0)
    {
        return Err(clusters::state_error(
            "Groups require a standalone cluster without automatic pause",
        ));
    }
    if group["Engine"] != cluster["Engine"] {
        return Err(clusters::state_error(
            "Member engine must match the group engine",
        ));
    }
    if group["BackupRetentionPeriod"].as_u64().unwrap_or(1)
        > cluster["BackupRetentionPeriod"].as_u64().unwrap_or(0)
    {
        return Err(clusters::state_error(
            "Member backup retention must be at least the group retention",
        ));
    }
    maintenance::windows::validate(
        required(group, "PreferredBackupWindow")?,
        required(cluster, "PreferredMaintenanceWindow")?,
    )
    .map_err(|_| {
        clusters::state_error("Group backup window must not overlap member maintenance")
    })?;
    Ok(())
}

pub(super) fn output(db: &Connection, ctx: &Context, mut group: Value) -> Result<Value, Error> {
    let mut members: Vec<_> = list(db, ctx, "cluster")?
        .into_iter()
        .filter(|cluster| cluster[ID] == group[ID])
        .collect();
    members.sort_by_cached_key(|cluster| {
        text(cluster, "EngineVersion")
            .unwrap_or_default()
            .split('.')
            .filter_map(|n| n.parse::<u32>().ok())
            .collect::<Vec<_>>()
    });
    if let (Some(first), Some(last)) = (members.first(), members.last()) {
        if group["Status"] == "available" {
            let window = group_backups::window(&group)?;
            group["EarliestRestorableTime"] = window["EarliestTime"].clone();
            group["LatestRestorableTime"] = window["LatestTime"].clone();
        }
        group["MinEngineVersion"] = first["EngineVersion"].clone();
        group["MaxEngineVersion"] = last["EngineVersion"].clone();
    }
    group["DBClusterGroupMembers"] = json!(
        members
            .iter()
            .map(|cluster| json!({"DBClusterArn":cluster["DBClusterArn"]}))
            .collect::<Vec<_>>()
    );
    Ok(public(group))
}

pub(super) fn join(group: &mut Value, cluster: &Value) {
    let mut interval = json!({
        "DBClusterIdentifier":cluster["DBClusterIdentifier"],
        "DBClusterResourceId":cluster["DbClusterResourceId"],
        "EngineVersion":cluster["EngineVersion"],
        "EnableIAMDatabaseAuthentication":cluster["IAMDatabaseAuthenticationEnabled"],
        "MembershipInterval":{"Start":chrono::Utc::now().to_rfc3339()}
    });
    for key in ["StorageEncryptionType", "KmsKeyId"] {
        if let Some(value) = cluster.get(key) {
            interval[key] = value.clone();
        }
    }
    group["Local"]
        .as_object_mut()
        .unwrap()
        .entry("Intervals")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .unwrap()
        .push(interval);
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    archive: Option<&Value>,
) -> Result<Value, Error> {
    if action.contains("AutomatedBackup") {
        return group_backups::dispatch(db, ctx, action, input);
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        let allowed = matches!(key.as_str(), "Action" | "Version")
            || key == ID
            || match action {
                "CreateDBClusterGroup" => {
                    matches!(
                        key.as_str(),
                        "Engine"
                            | "EnableRouting"
                            | "BackupRetentionPeriod"
                            | "PreferredBackupWindow"
                            | "PreferredMaintenanceWindow"
                            | "CopyTagsToSnapshot"
                            | "DeletionProtection"
                    ) || key.starts_with("Tags.Tag.")
                }
                "ModifyDBClusterGroup" => matches!(
                    key.as_str(),
                    "EnableRouting"
                        | "BackupRetentionPeriod"
                        | "PreferredBackupWindow"
                        | "PreferredMaintenanceWindow"
                        | "CopyTagsToSnapshot"
                        | "DeletionProtection"
                        | "ApplyImmediately"
                ),
                "DescribeDBClusterGroups" => {
                    matches!(key.as_str(), "MaxRecords" | "Marker")
                        || key.starts_with("Filters.Filter.")
                }
                "AddDBClusterToDBClusterGroup" => matches!(
                    key.as_str(),
                    "DBClusterIdentifier" | "DBClusterGroupUpgradeWave"
                ),
                "RemoveDBClusterFromDBClusterGroup" => key == "DBClusterIdentifier",
                "DeleteDBClusterGroup" => key == "DeleteAutomatedBackups",
                _ => return Err(Error::unsupported(action)),
            };
        if !allowed {
            return Err(Error::unsupported(&format!("{action} {key}")));
        }
    }
    if action == "DescribeDBClusterGroups" {
        let mut groups = if let Some(value) = text(input, ID) {
            vec![load(db, ctx, KIND, &identifier(db, ctx, value)?)?]
        } else {
            list(db, ctx, KIND)?
        };
        for filter in members(input, "Filters")?.into_values() {
            let key = match required(&filter, "Name")? {
                "db-cluster-group-id" => ID,
                "engine" => "Engine",
                _ => return Err(invalid("Unsupported DB cluster group filter")),
            };
            let values = members(&filter, "Values")?
                .into_values()
                .map(|value| {
                    let value = required(&value, "Value")?;
                    if key == ID {
                        identifier(db, ctx, value)
                    } else {
                        Ok(value.to_owned())
                    }
                })
                .collect::<Result<Vec<_>, Error>>()?;
            if values.is_empty() {
                return Err(invalid("Filter Values cannot be empty"));
            }
            groups.retain(|group| values.iter().any(|value| group[key] == *value));
        }
        return page(
            ctx,
            action,
            input,
            "DBClusterGroups",
            groups
                .into_iter()
                .map(|group| output(db, ctx, group))
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    let creating = action == "CreateDBClusterGroup";
    let id = if creating {
        let id = name(input, ID)?;
        if id.len() > 63 {
            return Err(invalid(
                "DBClusterGroupIdentifier cannot exceed 63 characters",
            ));
        }
        id
    } else {
        identifier(db, ctx, required(input, ID)?)?
    };
    let mut group = if creating {
        absent(db, ctx, KIND, &id)?;
        if list(db, ctx, KIND)?.len() >= 5 {
            return Err(Error::new(
                "DBClusterGroupQuotaExceeded",
                "At most five DB cluster groups are supported",
            ));
        }
        let engine = required(input, "Engine")?;
        if !matches!(engine, "aurora-postgresql" | "aurora-mysql") {
            return Err(invalid("Engine must be aurora-postgresql or aurora-mysql"));
        }
        let resource_id = format!("cluster-group-{}", uuid::Uuid::new_v4().simple());
        let (backup, maintenance) = maintenance::windows::defaults(
            text(input, "PreferredBackupWindow"),
            text(input, "PreferredMaintenanceWindow"),
        )?;
        json!({ID:id,"DBClusterGroupArn":arn(ctx,KIND,&resource_id),"DBClusterGroupResourceId":resource_id,
            "Engine":engine,"Status":"available","RoutingEnabled":false,"BackupRetentionPeriod":1,
            "PreferredBackupWindow":backup,"PreferredMaintenanceWindow":maintenance,
            "CopyTagsToSnapshot":false,"DeletionProtection":false,
            "DBClusterGroupCreateTime":chrono::Utc::now().to_rfc3339(),"Tags":tags(input)?,
            "Local":{"Id":uuid::Uuid::new_v4().to_string(),"Intervals":[]}})
    } else {
        load(db, ctx, KIND, &id)?
    };
    if group["Status"] != "available"
        && !(group["Status"] == "failed"
            && matches!(
                action,
                "RemoveDBClusterFromDBClusterGroup"
                    | "DeleteDBClusterGroup"
                    | "ModifyDBClusterGroup"
            ))
    {
        return Err(Error::new(
            "InvalidDBClusterGroupState",
            "Group must be available",
        ));
    }
    match action {
        "CreateDBClusterGroup" | "ModifyDBClusterGroup" => {
            if clusters::boolean(input, "EnableRouting", false)? {
                return Err(Error::unsupported("DB cluster group routing"));
            }
            clusters::boolean(input, "ApplyImmediately", false)?;
            if let Some(value) = text(input, "BackupRetentionPeriod") {
                if !creating {
                    // Longer retention cannot bring expired membership history back.
                    group["Local"]["BackupStart"] =
                        group_backups::window(&group)?["EarliestTime"].clone();
                }
                group["BackupRetentionPeriod"] = json!(
                    value
                        .parse::<u64>()
                        .ok()
                        .filter(|n| (1..=35).contains(n))
                        .ok_or_else(|| invalid("BackupRetentionPeriod must be 1 to 35"))?
                );
            }
            for key in ["CopyTagsToSnapshot", "DeletionProtection"] {
                if input.get(key).is_some() {
                    group[key] = json!(clusters::boolean(input, key, false)?);
                }
            }
            for key in ["PreferredBackupWindow", "PreferredMaintenanceWindow"] {
                if let Some(value) = text(input, key) {
                    group[key] = json!(value);
                }
            }
            maintenance::windows::validate(
                required(&group, "PreferredBackupWindow")?,
                required(&group, "PreferredMaintenanceWindow")?,
            )?;
            for cluster in list(db, ctx, "cluster")?
                .iter()
                .filter(|cluster| cluster[ID] == id)
            {
                validate_member(&group, cluster)?;
            }
            save(db, ctx, KIND, &id, &group)?;
        }
        "DeleteDBClusterGroup" => {
            if group["DeletionProtection"] == true
                || list(db, ctx, "cluster")?
                    .iter()
                    .any(|cluster| cluster[ID] == id)
            {
                return Err(Error::new(
                    "InvalidDBClusterGroupState",
                    "Remove members and disable deletion protection before deleting the group",
                ));
            }
            if !clusters::boolean(input, "DeleteAutomatedBackups", true)? {
                group["Local"]["BackupEnd"] = json!(chrono::Utc::now().to_rfc3339());
                group["Status"] = json!("retained");
                save(
                    db,
                    ctx,
                    "cluster-group-auto-backup",
                    required(&group, "DBClusterGroupResourceId")?,
                    &group,
                )?;
            }
            db.execute(
                "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
                params![ctx.account, ctx.region, KIND, id],
            )?;
            group["Status"] = json!("deleting");
        }
        "AddDBClusterToDBClusterGroup" | "RemoveDBClusterFromDBClusterGroup" => {
            let cluster_id = clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?;
            let mut cluster = load(db, ctx, "cluster", &cluster_id)?;
            if cluster["Status"] != "available"
                && !(action == "RemoveDBClusterFromDBClusterGroup" && cluster["Status"] == "failed")
            {
                return Err(clusters::state_error("Cluster must be available"));
            }
            if list(db, ctx, "db")?
                .iter()
                .any(|instance| instance["DBClusterIdentifier"] == cluster_id)
            {
                return Err(clusters::state_error(
                    "Group membership changes require a cluster without DB instances",
                ));
            }
            if action == "AddDBClusterToDBClusterGroup" {
                let wave = wave(input)?;
                if cluster.get(ID).is_some() {
                    return Err(clusters::state_error("Cluster already belongs to a group"));
                }
                if list(db, ctx, "cluster")?
                    .iter()
                    .filter(|cluster| cluster[ID] == id)
                    .count()
                    >= 20
                {
                    return Err(Error::new(
                        "DBClusterGroupMemberQuotaExceeded",
                        "At most twenty member clusters are supported",
                    ));
                }
                validate_member(&group, &cluster)?;
                join(&mut group, &cluster);
                cluster[ID] = json!(id);
                cluster["DBClusterGroupUpgradeWave"] = json!(wave);
            } else {
                if cluster[ID] != id {
                    return Err(clusters::state_error(
                        "Cluster is not a member of this group",
                    ));
                }
                snapshots::guard_source(db, ctx, &cluster)?;
                if let Some(entry) =
                    group["Local"]["Intervals"]
                        .as_array_mut()
                        .and_then(|entries| {
                            entries.iter_mut().rev().find(|entry| {
                                entry["DBClusterResourceId"] == cluster["DbClusterResourceId"]
                                    && entry["MembershipInterval"].get("End").is_none()
                            })
                        })
                {
                    if let Some(archive) = archive {
                        entry["Local"]["Id"] = archive["Local"]["Id"].clone();
                        entry["MembershipInterval"]["End"] =
                            archive["Local"]["HistoryLatestTime"].clone();
                    } else {
                        entry["MembershipInterval"]["End"] = json!(chrono::Utc::now().to_rfc3339());
                    }
                }
                cluster.as_object_mut().unwrap().remove(ID);
                cluster
                    .as_object_mut()
                    .unwrap()
                    .remove("DBClusterGroupUpgradeWave");
            }
            save(db, ctx, KIND, &id, &group)?;
            save(db, ctx, "cluster", &cluster_id, &cluster)?;
            return Ok(json!({}));
        }
        _ => return Err(Error::unsupported(action)),
    }
    Ok(json!({"DBClusterGroup":output(db,ctx,group)?}))
}
