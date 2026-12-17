//! Native replica target tracking from measured consumed capacity.
//! Evaluation occurs on DynamoDB requests using the last complete minute.
//! This does not emulate CloudWatch alarm delays or external Application Auto Scaling APIs.
use super::*;

pub(super) fn handle(
    db: &Connection,
    table: &Table,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let version: Option<String> = db
        .query_row(
            "SELECT version FROM dynamodb_global_replicas WHERE table_id=?1",
            [table.id],
            |r| r.get(0),
        )
        .optional()?;
    if version.as_deref() != Some("2019.11.21") {
        return Err(invalid(
            "Replica auto scaling requires a current-version global table",
        ));
    }
    let mut query=db.prepare("SELECT t.id,t.region,t.description,t.tags FROM dynamodb_global_replicas own JOIN dynamodb_global_replicas peer ON own.account=peer.account AND own.name=peer.name JOIN dynamodb_tables t ON t.id=peer.table_id WHERE own.table_id=?1 ORDER BY t.region")?;
    let rows = query
        .query_map([table.id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut tables = Vec::new();
    for (id, region, description, tags) in rows {
        tables.push((
            region,
            Table {
                id,
                description: serde_json::from_str(&description)?,
                tags: serde_json::from_str(&tags)?,
            },
        ));
    }
    if action == "UpdateTableReplicaAutoScaling" {
        if input
            .get("ProvisionedWriteCapacityAutoScalingUpdate")
            .is_none()
            && input.get("GlobalSecondaryIndexUpdates").is_none()
            && input.get("ReplicaUpdates").is_none()
        {
            return Err(invalid("At least one auto scaling update is required"));
        }
        for (_, replica) in &tables {
            if let Some(settings) = input.get("ProvisionedWriteCapacityAutoScalingUpdate") {
                update(db, replica, "", "write", settings)?;
            }
            if let Some(indexes) = input.get("GlobalSecondaryIndexUpdates") {
                let mut seen = BTreeSet::new();
                for index in array(indexes, "GlobalSecondaryIndexUpdates")? {
                    let name = required(index, "IndexName")?;
                    if !seen.insert(name) {
                        return Err(invalid("Duplicate index update"));
                    }
                    let settings = index
                        .get("ProvisionedWriteCapacityAutoScalingUpdate")
                        .ok_or_else(|| {
                            invalid("ProvisionedWriteCapacityAutoScalingUpdate is required")
                        })?;
                    update(db, replica, name, "write", settings)?;
                }
            }
        }
        if let Some(replicas) = input.get("ReplicaUpdates") {
            let mut seen = BTreeSet::new();
            for replica in array(replicas, "ReplicaUpdates")? {
                let region = required(replica, "RegionName")?;
                if !seen.insert(region) {
                    return Err(invalid("Duplicate replica update"));
                }
                let table = &tables
                    .iter()
                    .find(|(r, _)| r == region)
                    .ok_or_else(|| invalid("Region is not a replica"))?
                    .1;
                if replica
                    .get("ReplicaProvisionedReadCapacityAutoScalingUpdate")
                    .is_none()
                    && replica.get("ReplicaGlobalSecondaryIndexUpdates").is_none()
                {
                    return Err(invalid("Replica update requires scaling settings"));
                }
                if let Some(settings) =
                    replica.get("ReplicaProvisionedReadCapacityAutoScalingUpdate")
                {
                    update(db, table, "", "read", settings)?;
                }
                if let Some(indexes) = replica.get("ReplicaGlobalSecondaryIndexUpdates") {
                    let mut seen = BTreeSet::new();
                    for index in array(indexes, "ReplicaGlobalSecondaryIndexUpdates")? {
                        let name = required(index, "IndexName")?;
                        if !seen.insert(name) {
                            return Err(invalid("Duplicate index update"));
                        }
                        let settings = index
                            .get("ProvisionedReadCapacityAutoScalingUpdate")
                            .ok_or_else(|| {
                                invalid("ProvisionedReadCapacityAutoScalingUpdate is required")
                            })?;
                        update(db, table, name, "read", settings)?;
                    }
                }
            }
        }
    }
    let mut replicas = Vec::new();
    for (region, table) in tables {
        let mut replica = json!({"RegionName":region,"ReplicaStatus":"ACTIVE"});
        for (dimension, field) in [
            ("read", "ReplicaProvisionedReadCapacityAutoScalingSettings"),
            (
                "write",
                "ReplicaProvisionedWriteCapacityAutoScalingSettings",
            ),
        ] {
            if let Some(settings) = load_settings(db, table.id, "", dimension)? {
                replica[field] = settings;
            }
        }
        let mut indexes = Vec::new();
        for index in table.description["GlobalSecondaryIndexes"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let name = required(index, "IndexName")?;
            let mut index = json!({"IndexName":name,"IndexStatus":"ACTIVE"});
            for (dimension, field) in [
                ("read", "ProvisionedReadCapacityAutoScalingSettings"),
                ("write", "ProvisionedWriteCapacityAutoScalingSettings"),
            ] {
                if let Some(settings) = load_settings(db, table.id, name, dimension)? {
                    index[field] = settings;
                }
            }
            indexes.push(index);
        }
        if !indexes.is_empty() {
            replica["GlobalSecondaryIndexes"] = json!(indexes);
        }
        replicas.push(replica);
    }
    Ok(
        json!({"TableAutoScalingDescription":{"TableName":table.description["TableName"],"TableStatus":table.description["TableStatus"],"Replicas":replicas}}),
    )
}
fn array<'a>(input: &'a Value, field: &str) -> Result<&'a Vec<Value>, Error> {
    input
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{field} must be a nonempty array")))
}
fn load_settings(
    db: &Connection,
    table: i64,
    index: &str,
    dimension: &str,
) -> Result<Option<Value>, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM dynamodb_replica_scaling WHERE table_id=?1 AND index_name=?2 AND dimension=?3",params![table,index,dimension],|r|r.get(0)).optional()?;
    Ok(raw.map(|v| serde_json::from_str(&v)).transpose()?)
}
fn update(
    db: &Connection,
    table: &Table,
    index: &str,
    dimension: &str,
    input: &Value,
) -> Result<(), Error> {
    if table.description["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST" {
        return Err(invalid("Auto scaling settings require provisioned billing"));
    }
    if !index.is_empty()
        && !table.description["GlobalSecondaryIndexes"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|i| i["IndexName"] == index)
    {
        return Err(invalid("Global secondary index does not exist"));
    }
    let fields = input
        .as_object()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Auto scaling settings must be a nonempty object"))?;
    let mut settings = load_settings(db, table.id, index, dimension)?.unwrap_or_else(|| json!({}));
    for (field, value) in fields {
        match field.as_str() {
            "MinimumUnits" | "MaximumUnits" => {
                if value
                    .as_u64()
                    .filter(|v| *v > 0 && *v <= i64::MAX as u64)
                    .is_none()
                {
                    return Err(invalid("Capacity bounds must be positive integers"));
                }
                settings[field] = value.clone();
            }
            "AutoScalingDisabled" => {
                if !value.is_boolean() {
                    return Err(invalid("AutoScalingDisabled must be Boolean"));
                }
                settings[field] = value.clone();
            }
            "AutoScalingRoleArn" => {
                return Err(Error::unsupported("DynamoDB auto scaling role integration"));
            }
            "ScalingPolicyUpdate" => {
                let config = &value["TargetTrackingScalingPolicyConfiguration"];
                let target = config["TargetValue"]
                    .as_f64()
                    .filter(|v| v.is_finite() && *v >= 20.0 && *v <= 90.0)
                    .ok_or_else(|| invalid("TargetValue must be between 20 and 90 percent"))?;
                let mut policy = json!({"PolicyName":value["PolicyName"].as_str().unwrap_or("DynamoDBReplicaTargetTracking"),"TargetTrackingScalingPolicyConfiguration":{"TargetValue":target}});
                if policy["PolicyName"].as_str().unwrap().is_empty() {
                    return Err(invalid("PolicyName must not be empty"));
                }
                for field in ["ScaleInCooldown", "ScaleOutCooldown"] {
                    if let Some(v) = config.get(field) {
                        if v.as_u64().filter(|v| *v <= i32::MAX as u64).is_none() {
                            return Err(invalid("Cooldown must be a nonnegative integer"));
                        }
                        policy["TargetTrackingScalingPolicyConfiguration"][field] = v.clone();
                    }
                }
                if let Some(v) = config.get("DisableScaleIn") {
                    if !v.is_boolean() {
                        return Err(invalid("DisableScaleIn must be Boolean"));
                    }
                    policy["TargetTrackingScalingPolicyConfiguration"]["DisableScaleIn"] =
                        v.clone();
                }
                settings["ScalingPolicies"] = json!([policy]);
            }
            _ => return Err(invalid(format!("Unknown auto scaling field {field}"))),
        }
    }
    if settings.get("AutoScalingDisabled").is_none() {
        settings["AutoScalingDisabled"] = json!(false);
    }
    if settings["AutoScalingDisabled"] != true
        && settings["ScalingPolicies"]
            .as_array()
            .is_none_or(Vec::is_empty)
    {
        return Err(invalid(
            "Enabled auto scaling requires a target tracking policy",
        ));
    }
    let minimum = settings["MinimumUnits"]
        .as_u64()
        .ok_or_else(|| invalid("MinimumUnits is required for a new configuration"))?;
    let maximum = settings["MaximumUnits"]
        .as_u64()
        .ok_or_else(|| invalid("MaximumUnits is required for a new configuration"))?;
    if minimum > maximum {
        return Err(invalid("MinimumUnits must not exceed MaximumUnits"));
    }
    db.execute("INSERT INTO dynamodb_replica_scaling(table_id,index_name,dimension,document) VALUES(?1,?2,?3,?4) ON CONFLICT(table_id,index_name,dimension) DO UPDATE SET document=excluded.document",params![table.id,index,dimension,settings.to_string()])?;
    Ok(())
}

pub(super) fn observe(
    db: &Connection,
    table: &Table,
    index: &str,
    dimension: &str,
    units: f64,
) -> Result<(), Error> {
    db.execute("INSERT INTO dynamodb_scaling_usage(table_id,index_name,dimension,minute,units) SELECT table_id,index_name,dimension,?4,?5 FROM dynamodb_replica_scaling WHERE table_id=?1 AND index_name=?2 AND dimension=?3 AND json_extract(document,'$.AutoScalingDisabled')=0 ON CONFLICT(table_id,index_name,dimension,minute) DO UPDATE SET units=units+excluded.units",params![table.id,index,dimension,(now()/60.0).floor() as i64,units])?;
    Ok(())
}
pub(super) fn tracks_writes(db: &Connection, id: i64) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM dynamodb_replica_scaling WHERE table_id=?1 AND dimension='write' AND json_extract(document,'$.AutoScalingDisabled')=0)",[id],|r|r.get(0))?)
}
pub(super) fn observe_write(
    db: &Connection,
    table: &Table,
    old: Option<&Value>,
    new: Option<&Value>,
    units: f64,
) -> Result<(), Error> {
    if !tracks_writes(db, table.id)? {
        return Ok(());
    }
    observe(db, table, "", "write", units)?;
    for index in table.description["GlobalSecondaryIndexes"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let mut before = old.and_then(|v| indexes::projected(table, index, v));
        let mut after = new.and_then(|v| indexes::projected(table, index, v));
        if before == after {
            continue;
        }
        let a = before.as_mut().map(values::item).transpose()?.unwrap_or(0);
        let b = after.as_mut().map(values::item).transpose()?.unwrap_or(0);
        let moved = before.as_ref().zip(after.as_ref()).is_some_and(|(a, b)| {
            indexes::cursor(table, index, a) != indexes::cursor(table, index, b)
        });
        let units = if moved {
            (a as f64 / 1024.0).ceil().max(1.0) + (b as f64 / 1024.0).ceil().max(1.0)
        } else {
            (a.max(b) as f64 / 1024.0).ceil().max(1.0)
        };
        observe(db, table, required(index, "IndexName")?, "write", units)?;
    }
    Ok(())
}
/// Request-driven local controller; one complete minute supplies utilization.
/// Read capacity is regional. Write capacity uses the busiest replica's observation.
pub(super) fn tick(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let minute = (now() / 60.0).floor() as i64;
    db.execute("DELETE FROM dynamodb_scaling_usage WHERE minute<?1 AND table_id IN (SELECT id FROM dynamodb_tables WHERE account=?2)",params![minute-2,ctx.account])?;
    let due:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM dynamodb_scaling_usage u JOIN dynamodb_tables t ON t.id=u.table_id WHERE u.minute=?1 AND t.account=?2)",params![minute-1,ctx.account],|r|r.get(0))?;
    if !due {
        return Ok(());
    }

    let mut stmt=db.prepare("SELECT s.table_id,s.index_name,s.dimension,s.document,s.last_scaled,t.tags FROM dynamodb_replica_scaling s JOIN dynamodb_tables t ON t.id=s.table_id WHERE t.account=?1 AND json_extract(s.document,'$.AutoScalingDisabled')=0")?;
    let rows = stmt
        .query_map([&ctx.account], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, f64>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (id, index, dimension, raw, last_scaled, tags) in rows {
        // Reload each time: table read/write and index policies may update the same description.
        let description: String = db.query_row(
            "SELECT description FROM dynamodb_tables WHERE id=?1",
            [id],
            |r| r.get(0),
        )?;
        let mut table = Table {
            id,
            description: serde_json::from_str(&description)?,
            tags: serde_json::from_str(&tags)?,
        };
        if table.description["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST" {
            continue;
        }
        let settings: Value = serde_json::from_str(&raw)?;
        let policy = &settings["ScalingPolicies"][0]["TargetTrackingScalingPolicyConfiguration"];
        let Some(target) = policy["TargetValue"].as_f64() else {
            continue;
        };
        let units: Option<f64> = if dimension == "write" {
            db.query_row("SELECT MAX(u.units) FROM dynamodb_scaling_usage u JOIN dynamodb_global_replicas peer ON peer.table_id=u.table_id JOIN dynamodb_global_replicas own ON own.account=peer.account AND own.name=peer.name WHERE own.table_id=?1 AND u.index_name=?2 AND u.dimension=?3 AND u.minute=?4",params![id,index,dimension,minute-1],|r|r.get(0))?
        } else {
            db.query_row("SELECT units FROM dynamodb_scaling_usage WHERE table_id=?1 AND index_name=?2 AND dimension=?3 AND minute=?4",params![id,index,dimension,minute-1],|r|r.get(0)).optional()?
        };
        // Missing observations are not evidence of zero usage.
        let Some(units) = units else { continue };
        let throughput = if index.is_empty() {
            &mut table.description["ProvisionedThroughput"]
        } else {
            let Some(indexes) = table
                .description
                .get_mut("GlobalSecondaryIndexes")
                .and_then(Value::as_array_mut)
            else {
                continue;
            };
            let Some(index) = indexes.iter_mut().find(|v| v["IndexName"] == index) else {
                continue;
            };
            &mut index["ProvisionedThroughput"]
        };
        let field = if dimension == "read" {
            "ReadCapacityUnits"
        } else {
            "WriteCapacityUnits"
        };
        let current = throughput[field].as_u64().unwrap_or(1);
        let desired = ((units / 60.0 / (target / 100.0)).ceil() as u64).clamp(
            settings["MinimumUnits"].as_u64().unwrap(),
            settings["MaximumUnits"].as_u64().unwrap(),
        );
        if desired == current || (desired < current && policy["DisableScaleIn"] == true) {
            continue;
        }
        let cooldown = policy[if desired < current {
            "ScaleInCooldown"
        } else {
            "ScaleOutCooldown"
        }]
        .as_f64()
        .unwrap_or(60.0);
        if now() - last_scaled < cooldown {
            continue;
        }
        throughput[field] = json!(desired);
        throughput[if desired < current {
            "LastDecreaseDateTime"
        } else {
            "LastIncreaseDateTime"
        }] = json!(now());
        save(db, &table)?;
        db.execute("UPDATE dynamodb_replica_scaling SET last_scaled=?4 WHERE table_id=?1 AND index_name=?2 AND dimension=?3",params![id,index,dimension,now()])?;
    }
    db.execute("DELETE FROM dynamodb_scaling_usage WHERE minute=?1 AND table_id IN (SELECT id FROM dynamodb_tables WHERE account=?2)",params![minute-1,ctx.account])?;
    Ok(())
}
