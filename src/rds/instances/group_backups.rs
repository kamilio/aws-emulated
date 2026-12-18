//! Automated backup catalog and historical membership for cluster groups.
use super::*;
use crate::rds::backups::time;

const KIND: &str = "cluster-group-auto-backup";
const ID: &str = "DBClusterGroupIdentifier";
const RESOURCE: &str = "DBClusterGroupResourceId";

fn missing() -> Error {
    Error::new(
        "DBClusterGroupAutomatedBackupNotFound",
        "Group automated backup does not exist",
    )
}

pub(super) fn window(group: &Value) -> Result<Value, Error> {
    let now = chrono::Utc::now();
    let latest = group["Local"]
        .get("BackupEnd")
        .map(time)
        .transpose()?
        .unwrap_or(now);
    let start = group["Local"]
        .get("BackupStart")
        .unwrap_or(&group["DBClusterGroupCreateTime"]);
    let earliest = time(start)?
        .max(now - chrono::Duration::days(group["BackupRetentionPeriod"].as_i64().unwrap_or(1)));
    if earliest > latest {
        return Err(missing());
    }
    Ok(json!({"EarliestTime":earliest.to_rfc3339(),"LatestTime":latest.to_rfc3339()}))
}

pub(super) fn select(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get(ID).is_some() == input.get(RESOURCE).is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify one group identifier or resource ID",
        ));
    }
    let live = list(db, ctx, "cluster-group")?;
    let group = if let Some(id) = text(input, ID) {
        let id = super::cluster_groups::identifier(db, ctx, id)?;
        live.into_iter()
            .find(|group| group[ID] == id)
            .ok_or_else(missing)?
    } else {
        let id = required(input, RESOURCE)?;
        match live.into_iter().find(|group| group[RESOURCE] == id) {
            Some(group) => group,
            None => list(db, ctx, KIND)?
                .into_iter()
                .find(|group| group[RESOURCE] == id)
                .ok_or_else(missing)?,
        }
    };
    window(&group)?;
    Ok(group)
}

pub(super) fn includes(member: &Value, at: chrono::DateTime<chrono::Utc>) -> Result<bool, Error> {
    let interval = &member["MembershipInterval"];
    Ok(at >= time(&interval["Start"])?
        && interval
            .get("End")
            .map(time)
            .transpose()?
            .is_none_or(|end| at < end))
}

fn output(ctx: &Context, group: &Value) -> Result<Value, Error> {
    let mut doc = json!({
        "DBClusterGroupAutomatedBackupArn":arn(ctx,KIND,required(group,RESOURCE)?),
        "Region":ctx.region,
        "Status":if group["Local"].get("BackupEnd").is_some() { "retained" } else { "active" },
        "RestoreWindow":window(group)?
    });
    for key in [
        "Engine",
        "DBClusterGroupArn",
        ID,
        RESOURCE,
        "BackupRetentionPeriod",
        "PreferredBackupWindow",
        "DBClusterGroupCreateTime",
    ] {
        if let Some(value) = group.get(key) {
            doc[key] = value.clone();
        }
    }
    doc["TagList"] = json!(
        group["Tags"]
            .as_object()
            .map(|tags| tags
                .iter()
                .map(|(key, value)| json!({"Key":key,"Value":value}))
                .collect::<Vec<_>>())
            .unwrap_or_default()
    );
    Ok(doc)
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        let allowed = matches!(key.as_str(), "Action" | "Version")
            || key == RESOURCE
            || match action {
                "DeleteDBClusterGroupAutomatedBackup" => false,
                "DescribeDBClusterGroupAutomatedBackups" => {
                    key == ID
                        || matches!(key.as_str(), "MaxRecords" | "Marker")
                        || key.starts_with("Filters.Filter.")
                }
                "DescribeDBClusterGroupAutomatedBackupMembers" => {
                    key == ID
                        || matches!(
                            key.as_str(),
                            "DBClusterResourceId" | "RestoreToTime" | "MaxRecords" | "Marker"
                        )
                }
                _ => return Err(Error::unsupported(action)),
            };
        if !allowed {
            return Err(Error::unsupported(&format!("{action} {key}")));
        }
    }
    match action {
        "DescribeDBClusterGroupAutomatedBackupMembers" => {
            let group = select(db, ctx, input)?;
            let at = time(&json!(required(input, "RestoreToTime")?))?;
            let restore_window = window(&group)?;
            if at < time(&restore_window["EarliestTime"])?
                || at > time(&restore_window["LatestTime"])?
            {
                return Err(invalid("Restore time is outside the restorable window"));
            }
            let mut docs = Vec::new();
            for member in group["Local"]["Intervals"].as_array().into_iter().flatten() {
                if text(input, "DBClusterResourceId")
                    .is_some_and(|id| member["DBClusterResourceId"] != id)
                {
                    continue;
                }
                if includes(member, at)? {
                    let mut member = member.clone();
                    member.as_object_mut().unwrap().remove("Local");
                    docs.push(member);
                }
            }
            page(
                ctx,
                action,
                input,
                "DBClusterGroupAutomatedBackupMembers",
                docs,
            )
        }
        "DescribeDBClusterGroupAutomatedBackups" => {
            if input.get(ID).is_some() && input.get(RESOURCE).is_some() {
                return Err(Error::new(
                    "InvalidParameterCombination",
                    "Specify one group identifier or resource ID",
                ));
            }
            let mut groups = list(db, ctx, "cluster-group")?;
            groups.extend(list(db, ctx, KIND)?);
            groups.retain(|group| window(group).is_ok());
            if let Some(id) = text(input, ID) {
                if id.starts_with("arn:") {
                    let (kind, resource_id) = resource(ctx, id)?;
                    if kind != "cluster-group" {
                        return Err(invalid("Expected a DB cluster group ARN"));
                    }
                    groups.retain(|group| group[RESOURCE] == resource_id);
                } else {
                    let id = name(input, ID)?;
                    groups.retain(|group| group[ID] == id);
                }
            }
            if let Some(id) = text(input, RESOURCE) {
                groups.retain(|group| group[RESOURCE] == id);
            }
            if groups.is_empty() && (input.get(ID).is_some() || input.get(RESOURCE).is_some()) {
                return Err(missing());
            }
            let mut docs = groups
                .iter()
                .map(|group| output(ctx, group))
                .collect::<Result<Vec<_>, _>>()?;
            for filter in members(input, "Filters")?.into_values() {
                let key = match required(&filter, "Name")? {
                    "db-cluster-group-id" => ID,
                    "db-cluster-group-resource-id" => RESOURCE,
                    "status" => "Status",
                    _ => return Err(invalid("Unsupported group automated backup filter")),
                };
                let values = members(&filter, "Values")?
                    .into_values()
                    .map(|value| required(&value, "Value").map(str::to_owned))
                    .collect::<Result<Vec<_>, _>>()?;
                if values.is_empty() {
                    return Err(invalid("Filter Values cannot be empty"));
                }
                docs.retain(|doc| values.iter().any(|value| doc[key] == *value));
            }
            page(ctx, action, input, "DBClusterGroupAutomatedBackups", docs)
        }
        "DeleteDBClusterGroupAutomatedBackup" => {
            let id = required(input, RESOURCE)?;
            if list(db, ctx, "cluster-group")?
                .iter()
                .any(|group| group[RESOURCE] == id)
            {
                return Err(Error::new(
                    "InvalidDBClusterGroupAutomatedBackupState",
                    "Backup belongs to a live group",
                ));
            }
            let group = select(db, ctx, input)?;
            let mut doc = output(ctx, &group)?;
            db.execute(
                "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
                params![ctx.account, ctx.region, KIND, id],
            )?;
            doc["Status"] = json!("deleting");
            Ok(json!({"DBClusterGroupAutomatedBackup":doc}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
