//! Synthetic IAM role associations retained with the database catalog.
use super::*;

pub(super) async fn dispatch(
    store: &Store,
    databases: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let cluster = action.ends_with("DBCluster");
    let prefix = if cluster {
        "DBClusterRole"
    } else {
        "DBInstanceRole"
    };
    let name = if cluster {
        clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?
    } else {
        instance_name(ctx, required(input, "DBInstanceIdentifier")?)?
    };
    let arn = required(input, "RoleArn")?;
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if arn.len() < 20
        || arn.len() > 2048
        || parts.len() != 6
        || parts[0] != "arn"
        || !parts[1].starts_with("aws")
        || parts[2] != "iam"
        || !parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || !parts[5].starts_with("role/")
        || parts[5].len() == 5
    {
        return Err(invalid("RoleArn must be an IAM role ARN"));
    }
    let feature = if cluster && input.get("FeatureName").is_none() {
        None
    } else {
        Some(required(input, "FeatureName")?)
    };
    let _operation = databases.children.lock().await;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let kind = if cluster { "cluster" } else { "db" };
    let mut document = load(&tx, ctx, kind, &name)?;
    let status = if cluster {
        "Status"
    } else {
        "DBInstanceStatus"
    };
    if document[status] != "available" {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterStateFault"
            } else {
                "InvalidDBInstanceState"
            },
            "Database must be available to change role associations",
        ));
    }
    if document.get("AssociatedRoles").is_none() {
        document["AssociatedRoles"] = json!([]);
    }
    let roles = document["AssociatedRoles"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Invalid database role associations"))?;
    let position = roles
        .iter()
        .position(|role| role["RoleArn"] == arn && role["FeatureName"].as_str() == feature);
    if action.starts_with("Add") {
        if position.is_some() {
            return Err(Error::new(
                &format!("{prefix}AlreadyExists"),
                "Role is already associated with this database feature",
            ));
        }
        if roles.len() >= 5 {
            return Err(Error::new(
                &format!("{prefix}QuotaExceeded"),
                "The database already has five associated roles",
            ));
        }
        let mut role = json!({"RoleArn":arn,"Status":"ACTIVE"});
        if let Some(feature) = feature {
            role["FeatureName"] = json!(feature);
        }
        roles.push(role);
    } else {
        let position = position.ok_or_else(|| {
            let mut error = Error::new(
                &format!("{prefix}NotFound"),
                "Role is not associated with this database feature",
            );
            error.status = StatusCode::NOT_FOUND;
            error
        })?;
        roles.remove(position);
    }
    save(&tx, ctx, kind, &name, &document)?;
    tx.commit()?;
    Ok(json!({}))
}
