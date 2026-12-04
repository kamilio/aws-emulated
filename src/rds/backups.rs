//! Aurora retained-backup metadata and restore windows.
use super::*;

pub(super) fn retention(input: &Value, default: u64) -> Result<u64, Error> {
    match text(input, "BackupRetentionPeriod") {
        None => Ok(default),
        Some(value) => value
            .parse::<u64>()
            .ok()
            .filter(|v| *v <= 35)
            .ok_or_else(|| invalid("BackupRetentionPeriod must be between 0 and 35")),
    }
}

pub(super) fn time(value: &Value) -> Result<chrono::DateTime<chrono::Utc>, Error> {
    chrono::DateTime::parse_from_rfc3339(value.as_str().unwrap_or_default())
        .map(|v| v.with_timezone(&chrono::Utc))
        .map_err(|_| invalid("Invalid restore timestamp"))
}

pub(super) fn window(source: &Value) -> Result<Value, Error> {
    let now = chrono::Utc::now();
    let earliest = time(&source["ClusterCreateTime"])?
        .max(now - chrono::Duration::days(source["BackupRetentionPeriod"].as_i64().unwrap_or(1)));
    Ok(json!({"EarliestTime":earliest.to_rfc3339(),"LatestTime":now.to_rfc3339()}))
}

pub(super) fn expired(doc: &Value) -> bool {
    time(&doc["RestoreWindow"]["LatestTime"]).is_ok_and(|latest| {
        latest + chrono::Duration::days(doc["BackupRetentionPeriod"].as_i64().unwrap_or(1))
            <= chrono::Utc::now()
    })
}

pub(super) fn missing() -> Error {
    let mut error = Error::new(
        "DBClusterAutomatedBackupNotFoundFault",
        "Retained cluster backup does not exist",
    );
    error.status = StatusCode::NOT_FOUND;
    error
}

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let live = list(db, ctx, "cluster")?;
    let mut values = list(db, ctx, "cluster-auto-backup")?
        .into_iter()
        .filter(|d| {
            d["Status"] == "retained"
                && !expired(d)
                && !live
                    .iter()
                    .any(|s| s["Local"]["Id"] == d["Local"]["SourceId"])
        })
        .collect::<Vec<_>>();
    if let Some(id) = text(input, "DbClusterResourceId") {
        values
            .retain(|v| text(v, "DbClusterResourceId").is_some_and(|s| s.eq_ignore_ascii_case(id)));
    }
    if let Some(id) = text(input, "DBClusterIdentifier") {
        values.retain(|v| {
            text(v, "DBClusterIdentifier").is_some_and(|s| s.eq_ignore_ascii_case(id))
                || v["DBClusterArn"] == id
        });
    }
    if values.is_empty()
        && (input.get("DbClusterResourceId").is_some()
            || input.get("DBClusterIdentifier").is_some())
    {
        return Err(missing());
    }
    for filter in members(input, "Filters")?.into_values() {
        let key = match required(&filter, "Name")? {
            "status" => "Status",
            "db-cluster-id" => "DBClusterIdentifier",
            "db-cluster-resource-id" => "DbClusterResourceId",
            _ => return Err(invalid("Unsupported automated backup filter")),
        };
        let terms = members(&filter, "Values")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<Vec<_>, Error>>()?;
        if terms.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        values.retain(|v| {
            terms.iter().any(|t| {
                v[key] == *t
                    || key == "DBClusterIdentifier" && v["DBClusterArn"] == *t
                    || key == "DbClusterResourceId" && v["DBClusterAutomatedBackupsArn"] == *t
            })
        });
    }
    page(
        ctx,
        "DescribeDBClusterAutomatedBackups",
        input,
        "DBClusterAutomatedBackups",
        values.into_iter().map(public).collect(),
    )
}
