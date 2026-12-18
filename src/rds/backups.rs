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

// RDS excludes stopped intervals from the automated-backup retention period.
pub(super) fn cutoff(
    source: &Value,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<chrono::DateTime<chrono::Utc>, Error> {
    let mut cursor = now;
    let mut remaining =
        chrono::Duration::days(source["BackupRetentionPeriod"].as_i64().unwrap_or(1));
    for pause in source["Local"]["HistoryPauses"]
        .as_array()
        .into_iter()
        .flatten()
        .rev()
    {
        let start = time(&pause["Start"])?;
        let end = pause
            .get("End")
            .map(time)
            .transpose()?
            .unwrap_or(now)
            .min(cursor);
        let active = cursor - end;
        if active > remaining {
            return Ok(cursor - remaining);
        }
        remaining -= active;
        cursor = start;
    }
    Ok(cursor - remaining)
}

pub(super) fn window(source: &Value) -> Result<Value, Error> {
    let Some(first) = source["Local"]["History"]
        .as_array()
        .and_then(|v| v.first())
    else {
        return Ok(json!({}));
    };
    let Some(latest) = source["Local"].get("HistoryLatestTime") else {
        return Ok(json!({}));
    };
    let earliest = time(&first["Time"])?.max(cutoff(source, chrono::Utc::now())?);
    let latest = time(latest)?;
    if earliest > latest {
        return Ok(json!({}));
    }
    Ok(json!({"EarliestTime":earliest.to_rfc3339(),"LatestTime":latest.to_rfc3339()}))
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
        (d["Status"] == "retained" || d["Status"] == "active" && d["Local"]["Replicated"] == true)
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
                    Some("available" | "stopped" | "failed")
                )
            {
                let mut backup = document(ctx, source)?;
                backup["Status"] = json!(if backup["RestoreWindow"].get("LatestTime").is_some() {
                    "active"
                } else {
                    "creating"
                });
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
    if let Some(groups)=source["Local"].get("DataGroups"){doc["Local"]["DataGroups"]=groups.clone();}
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
        doc["DBInstanceAutomatedBackupsReplications"] = source.get("DBInstanceAutomatedBackupsReplications").cloned().unwrap_or_else(||json!([]));
    }
    Ok(doc)
}

#[cfg(test)]
mod retention_tests {
    use super::*;

    #[test]
    fn stopped_intervals_do_not_consume_retention() {
        let now = time(&json!("2026-12-08T00:00:00Z")).unwrap();
        let mut source = json!({"BackupRetentionPeriod":1,"Local":{"HistoryPauses":[
            {"Start":"2026-12-05T00:00:00Z","End":"2026-12-07T00:00:00Z"}
        ]}});
        assert_eq!(
            cutoff(&source, now).unwrap().to_rfc3339(),
            "2026-12-05T00:00:00+00:00"
        );
        source["BackupRetentionPeriod"] = json!(2);
        assert_eq!(
            cutoff(&source, now).unwrap().to_rfc3339(),
            "2026-12-04T00:00:00+00:00"
        );
        source["Local"]["HistoryPauses"][0]
            .as_object_mut()
            .unwrap()
            .remove("End");
        assert_eq!(
            cutoff(&source, now).unwrap().to_rfc3339(),
            "2026-12-03T00:00:00+00:00"
        );
        source["Local"]["HistoryPauses"] = json!([
            {"Start":"2026-12-01T00:00:00Z","End":"2026-12-03T00:00:00Z"},
            {"Start":"2026-12-04T00:00:00Z","End":"2026-12-07T00:00:00Z"}
        ]);
        assert_eq!(
            cutoff(&source, now).unwrap().to_rfc3339(),
            "2026-12-01T00:00:00+00:00"
        );
    }
}
