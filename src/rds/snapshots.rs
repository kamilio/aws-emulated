//! Manual snapshot metadata and Query reads, including the configuration-only router.
use super::*;

pub(super) fn identifier(ctx: &Context, value: &str, expected: &str) -> Result<String, Error> {
    if value.starts_with("arn:") {
        let (kind, name) = resource(ctx, value)?;
        if kind != expected {
            return Err(invalid("Expected DB snapshot ARN"));
        }
        Ok(name.into())
    } else {
        Ok(value.to_lowercase())
    }
}

pub(super) fn describe(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let cluster = action.contains("DBClusterSnapshot");
    let kind = if cluster {
        "cluster-snapshot"
    } else {
        "snapshot"
    };
    let id_key = if cluster {
        "DBClusterSnapshotIdentifier"
    } else {
        "DBSnapshotIdentifier"
    };
    let source_key = if cluster {
        "DBClusterIdentifier"
    } else {
        "DBInstanceIdentifier"
    };
    if matches!(
        action,
        "DescribeDBSnapshotAttributes" | "DescribeDBClusterSnapshotAttributes"
    ) {
        let name = identifier(ctx, required(input, id_key)?, kind)?;
        let doc = load(db, ctx, kind, &name)?;
        return Ok(attributes(&doc, cluster));
    }
    for key in ["IncludeShared", "IncludePublic"] {
        if text(input, key).is_some_and(|v| !matches!(v, "true" | "false")) {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    let snapshot_type = text(input, "SnapshotType");
    if snapshot_type.is_some_and(|v| {
        !matches!(
            v,
            "manual" | "automated" | "shared" | "public" | "awsbackup"
        )
    }) {
        return Err(invalid("Invalid SnapshotType"));
    }
    let mut values = if let Some(name) = text(input, id_key) {
        let (owner, mut snapshot) = readable(db, ctx, name, kind)?;
        if owner.account != ctx.account {
            snapshot["SnapshotType"] = json!(if grants(&snapshot).contains("all") {
                "public"
            } else {
                "shared"
            });
        }
        vec![snapshot]
    } else {
        let mut own = list(db, ctx, kind)?;
        if matches!(snapshot_type, Some("shared" | "public")) {
            own.clear();
        }
        if snapshot_type.is_none() || matches!(snapshot_type, Some("shared" | "public")) {
            let shared =
                text(input, "IncludeShared") == Some("true") || snapshot_type == Some("shared");
            let public =
                text(input, "IncludePublic") == Some("true") || snapshot_type == Some("public");
            if shared || public {
                let mut statement=db.prepare("SELECT document FROM rds_resources WHERE region=?1 AND kind=?2 AND account!=?3 AND json_extract(document,'$.SnapshotType')='manual' AND EXISTS(SELECT 1 FROM json_each(document,'$.Local.RestoreAttributes') WHERE (value=?3 AND ?4) OR (value='all' AND ?5)) ORDER BY account,name")?;
                let rows = statement.query_map(
                    params![ctx.region, kind, ctx.account, shared, public],
                    |row| row.get::<_, String>(0),
                )?;
                for raw in rows {
                    let mut snapshot: Value = serde_json::from_str(&raw?)?;
                    snapshot["SnapshotType"] = json!(if grants(&snapshot).contains("all") {
                        "public"
                    } else {
                        "shared"
                    });
                    own.push(snapshot);
                }
            }
        }
        own
    };
    if let Some(source) = text(input, source_key) {
        let source = if source.starts_with("arn:") {
            let (kind, name) = resource(ctx, source)?;
            if kind != if cluster { "cluster" } else { "db" } {
                return Err(invalid("Expected DB instance ARN"));
            }
            name.to_owned()
        } else {
            source.to_lowercase()
        };
        values.retain(|v| v[source_key] == source);
    }
    if let Some(resource) = text(input, "DbiResourceId") {
        values.retain(|v| v["DbiResourceId"] == resource);
    }
    if let Some(kind) = snapshot_type {
        values.retain(|v| v["SnapshotType"] == kind);
    }
    for filter in members(input, "Filters")?.into_values() {
        let key = match required(&filter, "Name")? {
            "db-instance-id" if !cluster => "DBInstanceIdentifier",
            "db-cluster-id" if cluster => "DBClusterIdentifier",
            "db-snapshot-id" if !cluster => "DBSnapshotIdentifier",
            "db-cluster-snapshot-id" if cluster => "DBClusterSnapshotIdentifier",
            "dbi-resource-id" => "DbiResourceId",
            "snapshot-type" => "SnapshotType",
            "engine" => "Engine",
            _ => return Err(invalid("Unsupported DB snapshot filter")),
        };
        let terms = members(&filter, "Values")?;
        if terms.is_empty() {
            return Err(invalid("Filter Values must not be empty"));
        }
        let terms = terms
            .values()
            .map(|v| required(v, "Value"))
            .collect::<Result<Vec<_>, _>>()?;
        values.retain(|v| {
            terms.iter().any(|term| {
                v[key] == *term
                    || match key {
                        "DBSnapshotIdentifier" => v["DBSnapshotArn"] == *term,
                        "DBClusterSnapshotIdentifier" => v["DBClusterSnapshotArn"] == *term,
                        "DBClusterIdentifier" => v[key]
                            .as_str()
                            .is_some_and(|name| arn(ctx, "cluster", name) == *term),
                        "DBInstanceIdentifier" => v[key]
                            .as_str()
                            .is_some_and(|name| arn(ctx, "db", name) == *term),
                        _ => false,
                    }
            })
        });
    }
    page(
        ctx,
        action,
        input,
        if cluster {
            "DBClusterSnapshots"
        } else {
            "DBSnapshots"
        },
        values.into_iter().map(public).collect(),
    )
}

fn grants(document: &Value) -> std::collections::BTreeSet<String> {
    document["Local"]["RestoreAttributes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}
fn attributes(document: &Value, cluster: bool) -> Value {
    json!({(if cluster{"DBClusterSnapshotAttributesResult"}else{"DBSnapshotAttributesResult"}):{
        (if cluster{"DBClusterSnapshotIdentifier"}else{"DBSnapshotIdentifier"}):document[if cluster{"DBClusterSnapshotIdentifier"}else{"DBSnapshotIdentifier"}],
        (if cluster{"DBClusterSnapshotAttributes"}else{"DBSnapshotAttributes"}):[{"AttributeName":"restore","AttributeValues":grants(document)}]
    }})
}
pub(super) fn modify_attributes(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let cluster = action.contains("DBClusterSnapshot");
    let kind = if cluster {
        "cluster-snapshot"
    } else {
        "snapshot"
    };
    let id_key = if cluster {
        "DBClusterSnapshotIdentifier"
    } else {
        "DBSnapshotIdentifier"
    };
    let name = identifier(ctx, required(input, id_key)?, kind)?;
    let mut document = load(db, ctx, kind, &name)?;
    if document["Local"]["DataGroups"].as_array().is_some_and(|rows|rows.iter().any(|row|row.get("End").is_none())){
        return Err(Error::new("InvalidDBClusterSnapshotStateFault","Cannot share a snapshot containing data groups"));
    }
    if required(input, "AttributeName")? != "restore" {
        return Err(invalid("Only the restore snapshot attribute is supported"));
    }
    if document["Status"] != "available" || document["SnapshotType"] != "manual" {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterSnapshotStateFault"
            } else {
                "InvalidDBSnapshotState"
            },
            "Only available manual snapshots can be shared",
        ));
    }
    let mut values = grants(&document);
    for (field, add) in [("ValuesToRemove", false), ("ValuesToAdd", true)] {
        for entry in members(input, field)?.into_values() {
            let value = required(&entry, "Value")?;
            if value != "all" && !(value.len() == 12 && value.bytes().all(|v| v.is_ascii_digit())) {
                return Err(invalid(
                    "Snapshot sharing values must be 12-digit account IDs or all",
                ));
            }
            if add {
                if value == "all"
                    && (document["Encrypted"] == true || document["StorageEncrypted"] == true)
                {
                    return Err(invalid("Encrypted snapshots cannot be public"));
                }
                values.insert(value.to_owned());
            } else {
                values.remove(value);
            }
        }
    }
    if values.iter().filter(|v| v.as_str() != "all").count() > 20 {
        return Err(Error::new(
            "SharedSnapshotQuotaExceeded",
            "A snapshot can be shared with at most 20 accounts",
        ));
    }
    document["Local"]["RestoreAttributes"] = json!(values);
    save(db, ctx, kind, &name, &document)?;
    Ok(attributes(&document, cluster))
}
/// Resolve an owned or explicitly shared snapshot in this region; ARN names identify the owner.
pub(super) fn readable(
    db: &Connection,
    ctx: &Context,
    value: &str,
    kind: &str,
) -> Result<(Context, Value), Error> {
    let mut owner = ctx.clone();
    if value.starts_with("arn:") {
        let parts: Vec<_> = value.splitn(7, ':').collect();
        if parts.len() != 7
            || parts[1] != ctx.partition()
            || parts[2] != "rds"
            || parts[3] != ctx.region
            || parts[5] != kind
            || parts[4].len() != 12
            || !parts[4].bytes().all(|b| b.is_ascii_digit())
        {
            return Err(invalid(
                "Invalid snapshot ARN for this region and partition",
            ));
        }
        owner.account = parts[4].to_owned();
    }
    let name = identifier(&owner, value, kind)?;
    let document = load(db, &owner, kind, &name)?;
    if owner.account != ctx.account
        && (document["SnapshotType"] != "manual"
            || !grants(&document)
                .iter()
                .any(|value| value == "all" || value == &ctx.account))
    {
        let mut error = Error::new(
            if kind == "cluster-snapshot" {
                "DBClusterSnapshotNotFoundFault"
            } else {
                "DBSnapshotNotFound"
            },
            "Snapshot is not shared with this account",
        );
        error.status = StatusCode::NOT_FOUND;
        return Err(error);
    }
    Ok((owner, document))
}
