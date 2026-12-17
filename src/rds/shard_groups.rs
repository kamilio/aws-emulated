//! Aurora Limitless control-plane records; distributed SQL is not emulated.
use super::*;
const KIND: &str = "shard-group";

pub(super) fn engine(engine: &str, version: &str, mode: &str) -> Result<(), Error> {
    let mut parts = version.split('.');
    let major = parts
        .next()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(0);
    let minor = parts
        .next()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(0);
    if engine != "aurora-postgresql"
        || major < 16
        || major == 16 && minor < 4
        || mode != "provisioned"
    {
        return Err(Error::new(
            "UnsupportedDBEngineVersionFault",
            "Limitless requires provisioned Aurora PostgreSQL 16.4 or later",
        ));
    }
    Ok(())
}
pub(super) fn guard(db: &Connection, ctx: &Context, cluster: &str) -> Result<(), Error> {
    if list(db, ctx, KIND)?
        .iter()
        .any(|d| d["DBClusterIdentifier"] == cluster)
    {
        return Err(Error::new(
            "InvalidDBClusterStateFault",
            "Delete the DB shard group first",
        ));
    }
    Ok(())
}
fn view(mut doc: Value) -> Value {
    let tags = doc
        .as_object_mut()
        .unwrap()
        .remove("Tags")
        .unwrap_or(json!({}));
    doc["TagList"] = json!(
        tags.as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| json!({"Key":k,"Value":v}))
            .collect::<Vec<_>>()
    );
    doc
}
fn capacity(input: &Value, key: &str, default: f64) -> Result<f64, Error> {
    let value = match text(input, key) {
        Some(v) => v
            .parse::<f64>()
            .map_err(|_| invalid(format!("Invalid {key}")))?,
        None => default,
    };
    if !value.is_finite() || !(16.0..=6144.0).contains(&value) {
        return Err(invalid(format!("{key} must be between 16 and 6144 ACUs")));
    }
    Ok(value)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeDBShardGroups" {
        let mut docs = if text(input, "DBShardGroupIdentifier").is_some() {
            vec![load(
                db,
                ctx,
                KIND,
                &name(input, "DBShardGroupIdentifier")?,
            )?]
        } else {
            list(db, ctx, KIND)?
        };
        for filter in members(input, "Filters")?.into_values() {
            let field = match required(&filter, "Name")? {
                "db-cluster-id" => "DBClusterIdentifier",
                "db-shard-group-id" => "DBShardGroupIdentifier",
                _ => return Err(invalid("Unsupported DB shard group filter")),
            };
            let values = members(&filter, "Values")?
                .into_values()
                .map(|v| Ok(required(&v, "Value")?.to_ascii_lowercase()))
                .collect::<Result<Vec<_>, Error>>()?;
            if values.is_empty() {
                return Err(invalid("Filter Values cannot be empty"));
            }
            docs.retain(|d| values.iter().any(|v| d[field] == *v));
        }
        return page(
            ctx,
            action,
            input,
            "DBShardGroups",
            docs.into_iter().map(view).collect(),
        );
    }
    let id = name(input, "DBShardGroupIdentifier")?;
    if id.len() > 63 {
        return Err(invalid("DBShardGroupIdentifier exceeds 63 characters"));
    }
    let create = action == "CreateDBShardGroup";
    let mut doc = if create {
        absent(db, ctx, KIND, &id)?;
        let cluster_id = name(input, "DBClusterIdentifier")?;
        let cluster = load(db, ctx, "cluster", &cluster_id)?;
        engine(
            required(&cluster, "Engine")?,
            required(&cluster, "EngineVersion")?,
            text(&cluster, "EngineMode").unwrap_or("provisioned"),
        )?;
        if cluster["ClusterScalabilityType"] != "limitless" || cluster["Status"] != "available" {
            return Err(Error::new(
                "InvalidDBClusterStateFault",
                "Cluster must be available with limitless scalability",
            ));
        }
        if list(db, ctx, KIND)?
            .iter()
            .any(|d| d["DBClusterIdentifier"] == cluster_id)
        {
            return Err(Error::new(
                "MaxDBShardGroupLimitReached",
                "A cluster supports one DB shard group",
            ));
        }
        required(input, "MaxACU")?;
        let public = match text(input, "PubliclyAccessible") {
            None => cluster["PubliclyAccessible"].as_bool().unwrap_or(false),
            Some("true") => true,
            Some("false") => false,
            _ => return Err(invalid("PubliclyAccessible must be a boolean")),
        };
        json!({"DBShardGroupIdentifier":id,"DBShardGroupResourceId":format!("shardgroup-{}",uuid::Uuid::new_v4().simple()),"DBClusterIdentifier":cluster_id,"DBShardGroupArn":arn(ctx,KIND,&id),"Status":"available","PubliclyAccessible":public,"Tags":tags(input)?,"Endpoint":cluster["Endpoint"]})
    } else {
        load(db, ctx, KIND, &id)?
    };
    if doc["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBShardGroupStateFault",
            "DB shard group must be available",
        ));
    }
    if action != "RebootDBShardGroup" {
        let cluster = load(db, ctx, "cluster", required(&doc, "DBClusterIdentifier")?)?;
        if cluster["Status"] != "available" {
            return Err(Error::new(
                "InvalidDBClusterStateFault",
                "DB cluster must be available",
            ));
        }
    }
    if create || action == "ModifyDBShardGroup" {
        let max = capacity(input, "MaxACU", doc["MaxACU"].as_f64().unwrap_or(16.0))?;
        let min = capacity(input, "MinACU", doc["MinACU"].as_f64().unwrap_or(16.0))?;
        if min > max {
            return Err(invalid("MinACU cannot exceed MaxACU"));
        }
        let redundancy = match text(input, "ComputeRedundancy") {
            Some(v) => v
                .parse::<u32>()
                .ok()
                .filter(|n| *n <= 2)
                .ok_or_else(|| invalid("ComputeRedundancy must be 0, 1 or 2"))?,
            None => doc["ComputeRedundancy"].as_u64().unwrap_or(0) as u32,
        };
        doc["MaxACU"] = json!(max);
        doc["MinACU"] = json!(min);
        doc["ComputeRedundancy"] = json!(redundancy);
    }
    if action == "DeleteDBShardGroup" {
        db.execute(
            "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
            params![ctx.account, ctx.region, KIND, id],
        )?;
        doc["Status"] = json!("deleting");
    } else {
        save(db, ctx, KIND, &id, &doc)?;
    }
    Ok(view(doc))
}
