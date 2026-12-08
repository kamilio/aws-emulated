//! RDS retained-backup metadata and restore windows.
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
    let earliest = time(
        &source[if source.get("DBClusterArn").is_some() {
            "ClusterCreateTime"
        } else {
            "InstanceCreateTime"
        }],
    )?
    .max(now - chrono::Duration::days(source["BackupRetentionPeriod"].as_i64().unwrap_or(1)));
    Ok(json!({"EarliestTime":earliest.to_rfc3339(),"LatestTime":now.to_rfc3339()}))
}

pub(super) fn expired(doc: &Value) -> bool {
    time(&doc["RestoreWindow"]["LatestTime"]).is_ok_and(|latest| {
        latest + chrono::Duration::days(doc["BackupRetentionPeriod"].as_i64().unwrap_or(1))
            <= chrono::Utc::now()
    })
}

pub(super) fn missing(cluster: bool) -> Error {
    let mut error = Error::new(
        if cluster {
            "DBClusterAutomatedBackupNotFoundFault"
        } else {
            "DBInstanceAutomatedBackupNotFound"
        },
        "Retained database backup does not exist",
    );
    error.status = StatusCode::NOT_FOUND;
    error
}

pub(super) fn describe(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    cluster: bool,
) -> Result<Value, Error> {
    let resource = if cluster {
        "DbClusterResourceId"
    } else {
        "DbiResourceId"
    };
    let identifier = if cluster {
        "DBClusterIdentifier"
    } else {
        "DBInstanceIdentifier"
    };
    let source_arn = if cluster {
        "DBClusterArn"
    } else {
        "DBInstanceArn"
    };
    let backup_arn = if cluster {
        "DBClusterAutomatedBackupsArn"
    } else {
        "DBInstanceAutomatedBackupsArn"
    };
    let live = list(db, ctx, if cluster { "cluster" } else { "db" })?;
    let mut values = list(
        db,
        ctx,
        if cluster {
            "cluster-auto-backup"
        } else {
            "auto-backup"
        },
    )?
    .into_iter()
    .filter(|d| {
        d["Status"] == "retained"
            && !expired(d)
            && !live
                .iter()
                .any(|s| s["Local"]["Id"] == d["Local"]["SourceId"])
    })
    .collect::<Vec<_>>();
    if !cluster {
        for source in &live {
            if source.get("DBClusterIdentifier").is_none()
                && source["BackupRetentionPeriod"].as_u64().unwrap_or(0) > 0
                && matches!(
                    text(source, "DBInstanceStatus"),
                    Some("available" | "stopped")
                )
            {
                let mut backup = document(ctx, source)?;
                backup["Status"] = json!("active");
                values.push(backup);
            }
        }
    }
    for key in [resource, identifier, backup_arn] {
        if let Some(id) = text(input, key) {
            values.retain(|v| {
                text(v, key).is_some_and(|value| value.eq_ignore_ascii_case(id))
                    || key == identifier && v[source_arn] == id
            });
        }
    }
    if values.is_empty()
        && [resource, identifier, backup_arn]
            .iter()
            .any(|key| input.get(key).is_some())
    {
        return Err(missing(cluster));
    }
    for filter in members(input, "Filters")?.into_values() {
        let key = match required(&filter, "Name")? {
            "status" => "Status",
            "db-cluster-id" if cluster => identifier,
            "db-cluster-resource-id" if cluster => resource,
            "db-instance-id" if !cluster => identifier,
            "dbi-resource-id" if !cluster => resource,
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
                    || key == identifier && v[source_arn] == *t
                    || key == resource && v[backup_arn] == *t
            })
        });
    }
    page(
        ctx,
        if cluster {
            "DescribeDBClusterAutomatedBackups"
        } else {
            "DescribeDBInstanceAutomatedBackups"
        },
        input,
        if cluster {
            "DBClusterAutomatedBackups"
        } else {
            "DBInstanceAutomatedBackups"
        },
        values.into_iter().map(public).collect(),
    )
}

pub(super) fn document(ctx: &Context, source: &Value) -> Result<Value, Error> {
    let cluster = source.get("DBClusterArn").is_some();
    let resource_key = if cluster {
        "DbClusterResourceId"
    } else {
        "DbiResourceId"
    };
    let resource = required(source, resource_key)?;
    let mut doc = json!({resource_key:resource,"Region":ctx.region,"Status":"creating",
        "RestoreWindow":window(source)?,"Tags":source["Tags"],
        "VpcId":source["Local"]["SubnetGroup"]["VpcId"],
        "Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":source["Local"]["Id"]}});
    doc[if cluster {
        "DBClusterAutomatedBackupsArn"
    } else {
        "DBInstanceAutomatedBackupsArn"
    }] = json!(arn(
        ctx,
        if cluster {
            "cluster-auto-backup"
        } else {
            "auto-backup"
        },
        resource
    ));
    for key in [
        "DBClusterIdentifier",
        "DBClusterArn",
        "ClusterCreateTime",
        "DBInstanceIdentifier",
        "DBInstanceArn",
        "DbiResourceId",
        "InstanceCreateTime",
        "MasterUsername",
        "Engine",
        "EngineVersion",
        "EngineMode",
        "AllocatedStorage",
        "Port",
        "AvailabilityZones",
        "AvailabilityZone",
        "BackupRetentionPeriod",
        "PreferredBackupWindow",
        "IAMDatabaseAuthenticationEnabled",
        "StorageType",
        "LicenseModel",
    ] {
        if let Some(value) = source.get(key) {
            doc[key] = value.clone();
        }
    }
    if cluster {
        doc["StorageEncrypted"] = source["StorageEncrypted"].clone();
        doc["Local"]["DatabaseName"] = source["DatabaseName"].clone();
    } else {
        doc["Encrypted"] = source["StorageEncrypted"].clone();
        doc["Port"] = source["Endpoint"]["Port"].clone();
        doc["Local"]["DBName"] = source["DBName"].clone();
        doc["Local"]["DBInstanceClass"] = source["DBInstanceClass"].clone();
        doc["DBInstanceAutomatedBackupsReplications"] = json!([]);
    }
    Ok(doc)
}
