//! Manual snapshot metadata and Query reads, including the configuration-only router.
use super::*;

pub(super) fn identifier(ctx: &Context, value: &str) -> Result<String, Error> {
    if value.starts_with("arn:") {
        let (kind, name) = resource(ctx, value)?;
        if kind != "snapshot" {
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
    if action == "DescribeDBSnapshotAttributes" {
        let name = identifier(ctx, required(input, "DBSnapshotIdentifier")?)?;
        let doc = load(db, ctx, "snapshot", &name)?;
        return Ok(json!({"DBSnapshotAttributesResult":{
            "DBSnapshotIdentifier":doc["DBSnapshotIdentifier"],
            "DBSnapshotAttributes":[{"AttributeName":"restore","AttributeValues":[]}]
        }}));
    }
    for key in ["IncludeShared", "IncludePublic"] {
        if text(input, key).is_some_and(|v| !matches!(v, "true" | "false")) {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    let kind = text(input, "SnapshotType");
    if kind.is_some_and(|v| {
        !matches!(
            v,
            "manual" | "automated" | "shared" | "public" | "awsbackup"
        )
    }) {
        return Err(invalid("Invalid SnapshotType"));
    }
    let mut values = if let Some(name) = text(input, "DBSnapshotIdentifier") {
        vec![load(db, ctx, "snapshot", &identifier(ctx, name)?)?]
    } else {
        list(db, ctx, "snapshot")?
    };
    if let Some(source) = text(input, "DBInstanceIdentifier") {
        let source = if source.starts_with("arn:") {
            let (kind, name) = resource(ctx, source)?;
            if kind != "db" {
                return Err(invalid("Expected DB instance ARN"));
            }
            name.to_owned()
        } else {
            source.to_lowercase()
        };
        values.retain(|v| v["DBInstanceIdentifier"] == source);
    }
    if let Some(resource) = text(input, "DbiResourceId") {
        values.retain(|v| v["DbiResourceId"] == resource);
    }
    if let Some(kind) = kind {
        values.retain(|v| v["SnapshotType"] == kind);
    }
    for filter in members(input, "Filters")?.into_values() {
        let key = match required(&filter, "Name")? {
            "db-instance-id" => "DBInstanceIdentifier",
            "db-snapshot-id" => "DBSnapshotIdentifier",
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
        "DBSnapshots",
        values.into_iter().map(public).collect(),
    )
}
