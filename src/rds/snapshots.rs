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
        return Ok(
            json!({(if cluster {"DBClusterSnapshotAttributesResult"} else {"DBSnapshotAttributesResult"}):{
                (id_key):doc[id_key],
                (if cluster {"DBClusterSnapshotAttributes"} else {"DBSnapshotAttributes"}):[{"AttributeName":"restore","AttributeValues":[]}]
            }}),
        );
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
        vec![load(db, ctx, kind, &identifier(ctx, name, kind)?)?]
    } else {
        list(db, ctx, kind)?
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
