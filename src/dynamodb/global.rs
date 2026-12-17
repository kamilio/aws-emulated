//! Regional replicas share committed item mutations; each retains its own table and stream.
use super::*;

pub(super) fn describe(db: &Connection, table: &Table, value: &mut Value) -> Result<(), Error> {
    let mut stmt = db.prepare("SELECT t.region FROM dynamodb_global_replicas own JOIN dynamodb_global_replicas peer ON own.account=peer.account AND own.name=peer.name JOIN dynamodb_tables t ON t.id=peer.table_id WHERE own.table_id=?1 AND peer.table_id!=?1 ORDER BY t.region")?;
    let regions = stmt
        .query_map([table.id], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let member: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM dynamodb_global_replicas WHERE table_id=?1)",
        [table.id],
        |r| r.get(0),
    )?;
    if member {
        value["GlobalTableVersion"] = json!(db.query_row(
            "SELECT version FROM dynamodb_global_replicas WHERE table_id=?1",
            [table.id],
            |r| r.get::<_, String>(0)
        )?);
        value["Replicas"] = json!(
            regions
                .into_iter()
                .map(|region| json!({"RegionName":region,"ReplicaStatus":"ACTIVE"}))
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

pub(super) fn update(
    db: &Connection,
    ctx: &Context,
    table: &mut Table,
    input: &Value,
) -> Result<(), Error> {
    if input.get("GlobalSecondaryIndexUpdates").is_some() || input.get("VectorIndexUpdates").is_some() {
        let member: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM dynamodb_global_replicas WHERE table_id=?1)",
            [table.id],
            |r| r.get(0),
        )?;
        if member {
            return Err(Error::unsupported("Global table index updates"));
        }
    }
    let Some(updates) = input.get("ReplicaUpdates") else {
        return Ok(());
    };
    let updates = updates
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("Exactly one replica update is supported per request"))?;
    let update = updates[0]
        .as_object()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("Specify exactly one replica operation"))?;
    let (action, spec) = update.iter().next().unwrap();
    if !matches!(action.as_str(), "Create" | "Delete") {
        return Err(Error::unsupported("Replica Update/Disassociate"));
    }
    let region = required(spec, "RegionName")?;
    if region == ctx.region
        || region.split('-').count() < 3
        || !region
            .bytes()
            .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
    {
        return Err(invalid("Invalid replica region"));
    }
    for field in spec
        .as_object()
        .ok_or_else(|| invalid("Invalid replica specification"))?
        .keys()
    {
        if field != "RegionName" {
            return Err(Error::unsupported(&format!("Replica {field}")));
        }
    }
    let name = required(&table.description, "TableName")?.to_owned();
    let mut target = ctx.clone();
    target.account = resource_account(ctx, required(&table.description, "TableArn")?)?.to_owned();
    target.region = region.to_owned();
    let group: Option<String> = db
        .query_row(
            "SELECT version FROM dynamodb_global_replicas WHERE account=?1 AND name=?2 LIMIT 1",
            params![target.account, name],
            |r| r.get(0),
        )
        .optional()?;
    let member: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM dynamodb_global_replicas WHERE table_id=?1)",
        [table.id],
        |r| r.get(0),
    )?;
    if group.is_some() && (!member || group.as_deref() != Some("2019.11.21")) {
        return Err(invalid(
            "Table belongs to a different global table generation or group",
        ));
    }
    if action == "Create" {
        match load(db, &target, &name) {
            Ok(_) => {
                return Err(Error::new(
                    "ResourceInUseException",
                    "Replica table already exists",
                ));
            }
            Err(e) if e.code == "ResourceNotFoundException" => (),
            Err(e) => return Err(e),
        }
        let stream = json!({"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}});
        if table.description["StreamSpecification"]["StreamEnabled"] != true {
            streams::configure(db, ctx, table, &stream)?;
        }
        let mut description = table.description.clone();
        description["TableArn"] = json!(arn(&target, &name));
        for field in ["GlobalSecondaryIndexes", "LocalSecondaryIndexes", "VectorIndexes"] {
            if let Some(indexes) = description.get_mut(field).and_then(Value::as_array_mut) {
                for index in indexes {
                    index["IndexArn"] = json!(format!(
                        "{}/index/{}",
                        arn(&target, &name),
                        required(index, "IndexName")?
                    ));
                }
            }
        }
        description["TableId"] = json!(uuid::Uuid::new_v4().to_string());
        description["CreationDateTime"] = json!(now());
        for field in [
            "StreamSpecification",
            "LatestStreamArn",
            "LatestStreamLabel",
        ] {
            description.as_object_mut().unwrap().remove(field);
        }
        db.execute("INSERT INTO dynamodb_tables(account,region,name,description,tags) VALUES(?1,?2,?3,?4,'{}')",params![target.account,region,name,description.to_string()])?;
        let mut replica = load(db, &target, &name)?;
        streams::configure(db, &target, &mut replica, &stream)?;
        save(db, &replica)?;
        db.execute("INSERT INTO dynamodb_items(table_id,key,item,size) SELECT ?1,key,item,size FROM dynamodb_items WHERE table_id=?2",params![replica.id,table.id])?;
        // Global write policies follow the table and GSIs. Usage is local to each replica.
        db.execute(
            "INSERT INTO dynamodb_replica_scaling(table_id,index_name,dimension,document,last_scaled)
             SELECT ?1,index_name,dimension,document,last_scaled FROM dynamodb_replica_scaling
             WHERE table_id=?2 AND dimension='write'",
            params![replica.id, table.id],
        )?;
        for id in [table.id, replica.id] {
            db.execute("INSERT OR IGNORE INTO dynamodb_global_replicas(table_id,account,name) VALUES(?1,?2,?3)",params![id,target.account,name])?;
        }
    } else {
        let replica = load(db, &target, &name)?;
        let member: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM dynamodb_global_replicas WHERE table_id=?1 AND account=?2 AND name=?3) AND EXISTS(SELECT 1 FROM dynamodb_global_replicas WHERE table_id=?4)",params![replica.id,target.account,name,table.id],|r|r.get(0))?;
        if !member {
            return Err(invalid("Table is not a replica"));
        }
        if replica.description["DeletionProtectionEnabled"] == true {
            return Err(invalid("Replica deletion protection is enabled"));
        }
        streams::close(db, &replica)?;
        db.execute("DELETE FROM dynamodb_tables WHERE id=?1", [replica.id])?;
    }
    Ok(())
}

pub(super) fn replicate(
    db: &Connection,
    table: &Table,
    key: &str,
    new: Option<&Value>,
) -> Result<(), Error> {
    let mut stmt = db.prepare("SELECT t.id,t.description,t.tags FROM dynamodb_global_replicas own JOIN dynamodb_global_replicas peer ON own.account=peer.account AND own.name=peer.name JOIN dynamodb_tables t ON t.id=peer.table_id WHERE own.table_id=?1 AND peer.table_id!=?1")?;
    let rows = stmt
        .query_map([table.id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        return Ok(());
    }
    let size = new
        .map(|item| values::item(&mut item.clone()))
        .transpose()?;
    for (id, description, tags) in rows {
        let replica = Table {
            id,
            description: serde_json::from_str(&description)?,
            tags: serde_json::from_str(&tags)?,
        };
        let old: Option<String> = db
            .query_row(
                "SELECT item FROM dynamodb_items WHERE table_id=?1 AND key=?2",
                params![id, key],
                |r| r.get(0),
            )
            .optional()?;
        let old = old.map(|v| serde_json::from_str::<Value>(&v)).transpose()?;
        streams::record(db, &replica, key, old.as_ref(), new, false)?;
        if super::replica_scaling::tracks_writes(db,replica.id)? {
            let old_size = old.as_ref().map(|item|values::item(&mut item.clone())).transpose()?.unwrap_or(0);
            super::replica_scaling::observe_write(db,&replica,old.as_ref(),new,(size.unwrap_or(0).max(old_size) as f64/1024.0).ceil().max(1.0))?;
        }
        if let Some(item) = new {
            let size = size.unwrap();
            db.execute("INSERT INTO dynamodb_items(table_id,key,item,size) VALUES(?1,?2,?3,?4) ON CONFLICT(table_id,key) DO UPDATE SET item=excluded.item,size=excluded.size",params![id,key,item.to_string(),size as i64])?;
        } else {
            db.execute(
                "DELETE FROM dynamodb_items WHERE table_id=?1 AND key=?2",
                params![id, key],
            )?;
        }
    }
    Ok(())
}

pub(super) fn legacy(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListGlobalTables" {
        let start = input["ExclusiveStartGlobalTableName"]
            .as_str()
            .unwrap_or("");
        let limit = limit(input, "Limit", 100, 100)?;
        let mut stmt = db.prepare("SELECT DISTINCT name FROM dynamodb_global_replicas WHERE account=?1 AND version='2017.11.29' AND name>?2 ORDER BY name")?;
        let names = stmt
            .query_map(params![ctx.account, start], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut tables = Vec::new();
        for name in names {
            let doc = legacy_description(db, ctx, &name)?;
            if let Some(region) = input["RegionName"].as_str() {
                if !doc["ReplicationGroup"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["RegionName"] == region)
                {
                    continue;
                }
            }
            tables.push(json!({"GlobalTableName":name,"ReplicationGroup":doc["ReplicationGroup"]}));
        }
        let mut result = json!({});
        if tables.len() > limit as usize {
            tables.truncate(limit as usize);
            result["LastEvaluatedGlobalTableName"] =
                tables.last().unwrap()["GlobalTableName"].clone();
        }
        result["GlobalTables"] = json!(tables);
        return Ok(result);
    }
    let name = required(input, "GlobalTableName")?;
    if action == "DescribeGlobalTable" {
        return Ok(json!({"GlobalTableDescription":legacy_description(db,ctx,name)?}));
    }
    let existing: i64 = db.query_row(
        "SELECT count(*) FROM dynamodb_global_replicas WHERE account=?1 AND name=?2",
        params![ctx.account, name],
        |r| r.get(0),
    )?;
    if action == "CreateGlobalTable" && existing > 0 {
        return Err(Error::new(
            "GlobalTableAlreadyExistsException",
            "Global table already exists",
        ));
    }
    if action == "UpdateGlobalTable" {
        legacy_description(db, ctx, name)?;
    }
    let updates = if action == "CreateGlobalTable" {
        input["ReplicationGroup"]
            .as_array()
            .ok_or_else(|| invalid("ReplicationGroup is required"))?
            .iter()
            .map(|r| json!({"Create":r}))
            .collect::<Vec<_>>()
    } else {
        input["ReplicaUpdates"]
            .as_array()
            .ok_or_else(|| invalid("ReplicaUpdates is required"))?
            .clone()
    };
    if updates.is_empty() {
        return Err(invalid("At least one replica is required"));
    }
    let mut regions = BTreeSet::new();
    let mut reference: Option<Value> = None;
    for update in updates {
        let object = update
            .as_object()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Specify one replica operation"))?;
        let (operation, spec) = object.iter().next().unwrap();
        let region = required(spec, "RegionName")?;
        if !regions.insert(region.to_owned()) {
            return Err(invalid("Duplicate replica region"));
        }
        let mut target = ctx.clone();
        target.region = region.to_owned();
        let table = load(db, &target, name)?;
        if operation == "Create" {
            let member: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM dynamodb_global_replicas WHERE table_id=?1)",
                [table.id],
                |r| r.get(0),
            )?;
            if member {
                return Err(Error::new(
                    "ReplicaAlreadyExistsException",
                    "Replica already exists",
                ));
            }
            let count: i64 = db.query_row(
                "SELECT count(*) FROM dynamodb_items WHERE table_id=?1",
                [table.id],
                |r| r.get(0),
            )?;
            if count != 0
                || table.description["StreamSpecification"]["StreamEnabled"] != true
                || table.description["StreamSpecification"]["StreamViewType"]
                    != "NEW_AND_OLD_IMAGES"
            {
                return Err(invalid(
                    "Legacy replicas must be empty with NEW_AND_OLD_IMAGES streams",
                ));
            }
            if reference.is_none() {
                let previous:Option<String>=db.query_row("SELECT t.description FROM dynamodb_global_replicas g JOIN dynamodb_tables t ON t.id=g.table_id WHERE g.account=?1 AND g.name=?2 LIMIT 1",params![ctx.account,name],|r|r.get(0)).optional()?;
                reference = previous.map(|v| serde_json::from_str(&v)).transpose()?;
            }
            if let Some(ref original) = reference {
                if original["ProvisionedThroughput"]["WriteCapacityUnits"]
                    != table.description["ProvisionedThroughput"]["WriteCapacityUnits"]
                {
                    return Err(invalid("Legacy replica write capacities must match"));
                }
                for field in [
                    "KeySchema",
                    "AttributeDefinitions",
                    "GlobalSecondaryIndexes",
                    "LocalSecondaryIndexes",
                ] {
                    // Index descriptions contain regional ARNs, which are not part of the schema.
                    let normalize = |v: &Value| {
                        let mut v = v.clone();
                        if let Some(a) = v.as_array_mut() {
                            for i in a {
                                if let Some(o) = i.as_object_mut() {
                                    o.remove("IndexArn");
                                }
                            }
                        }
                        v
                    };
                    if normalize(&original[field]) != normalize(&table.description[field]) {
                        return Err(invalid("Legacy replica schemas must match"));
                    }
                }
            }
            db.execute("INSERT INTO dynamodb_items(table_id,key,item,size) SELECT ?1,key,item,size FROM dynamodb_items WHERE table_id=(SELECT table_id FROM dynamodb_global_replicas WHERE account=?2 AND name=?3 LIMIT 1)",params![table.id,ctx.account,name])?;
            reference = Some(table.description.clone());
            db.execute("INSERT INTO dynamodb_global_replicas(table_id,account,name,version) VALUES(?1,?2,?3,'2017.11.29')",params![table.id,ctx.account,name])?;
        } else if operation == "Delete" {
            if db.execute(
                "DELETE FROM dynamodb_global_replicas WHERE table_id=?1 AND version='2017.11.29'",
                [table.id],
            )? == 0
            {
                return Err(Error::new("ReplicaNotFoundException", "Replica not found"));
            }
        } else {
            return Err(invalid("Invalid replica operation"));
        }
    }
    Ok(json!({"GlobalTableDescription":legacy_description(db,ctx,name)?}))
}
fn legacy_description(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let mut stmt=db.prepare("SELECT t.region,t.description FROM dynamodb_global_replicas g JOIN dynamodb_tables t ON t.id=g.table_id WHERE g.account=?1 AND g.name=?2 AND g.version='2017.11.29' ORDER BY t.region")?;
    let rows = stmt
        .query_map(params![ctx.account, name], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        return Err(Error::new(
            "GlobalTableNotFoundException",
            "Global table not found",
        ));
    }
    let created: Value = serde_json::from_str(&rows[0].1)?;
    Ok(
        json!({"GlobalTableName":name,"GlobalTableArn":format!("arn:{}:dynamodb::{}:global-table/{name}",ctx.partition(),ctx.account),"GlobalTableStatus":"ACTIVE","CreationDateTime":created["CreationDateTime"],"ReplicationGroup":rows.into_iter().map(|(region,_)|json!({"RegionName":region,"ReplicaStatus":"ACTIVE"})).collect::<Vec<_>>()}),
    )
}

pub(super) fn settings(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let name = required(input, "GlobalTableName")?;
    let global = legacy_description(db, ctx, name)?;
    let mut updates = std::collections::BTreeMap::new();
    if action == "UpdateGlobalTableSettings" {
        for field in input.as_object().unwrap().keys() {
            if !matches!(
                field.as_str(),
                "GlobalTableName"
                    | "GlobalTableBillingMode"
                    | "GlobalTableProvisionedWriteCapacityUnits"
                    | "ReplicaSettingsUpdate"
            ) {
                return Err(Error::unsupported(field));
            }
        }
        if let Some(specs) = input.get("ReplicaSettingsUpdate") {
            for spec in specs
                .as_array()
                .ok_or_else(|| invalid("ReplicaSettingsUpdate must be an array"))?
            {
                for field in spec
                    .as_object()
                    .ok_or_else(|| invalid("Invalid replica settings"))?
                    .keys()
                {
                    if !matches!(
                        field.as_str(),
                        "RegionName" | "ReplicaProvisionedReadCapacityUnits" | "ReplicaTableClass"
                    ) {
                        return Err(Error::unsupported(field));
                    }
                }
                let region = required(spec, "RegionName")?;
                if !global["ReplicationGroup"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["RegionName"] == region)
                {
                    return Err(Error::new("ReplicaNotFoundException", "Replica not found"));
                }
                if updates.insert(region, spec).is_some() {
                    return Err(invalid("Duplicate replica settings"));
                }
            }
        }
    }
    let mut result = Vec::new();
    for replica in global["ReplicationGroup"].as_array().unwrap() {
        let region = required(replica, "RegionName")?;
        let mut target = ctx.clone();
        target.region = region.to_owned();
        let mut table = load(db, &target, name)?;
        if action == "UpdateGlobalTableSettings" {
            let spec = updates.get(region).copied().unwrap_or(&Value::Null);
            let billing = input["GlobalTableBillingMode"]
                .as_str()
                .unwrap_or(
                    table.description["BillingModeSummary"]["BillingMode"]
                        .as_str()
                        .unwrap_or("PROVISIONED"),
                )
                .to_owned();
            let read = spec
                .get("ReplicaProvisionedReadCapacityUnits")
                .unwrap_or(&table.description["ProvisionedThroughput"]["ReadCapacityUnits"]);
            let write = input
                .get("GlobalTableProvisionedWriteCapacityUnits")
                .unwrap_or(&table.description["ProvisionedThroughput"]["WriteCapacityUnits"]);
            if billing == "PAY_PER_REQUEST"
                && (input
                    .get("GlobalTableProvisionedWriteCapacityUnits")
                    .is_some()
                    || spec.get("ReplicaProvisionedReadCapacityUnits").is_some())
            {
                return Err(invalid(
                    "On-demand tables do not accept provisioned throughput",
                ));
            }
            table.description["ProvisionedThroughput"] = throughput(
                &billing,
                &json!({"ReadCapacityUnits":read,"WriteCapacityUnits":write}),
            )?;
            if billing == "PAY_PER_REQUEST"
                && table.description["BillingModeSummary"]["BillingMode"] != billing
            {
                table.description["BillingModeSummary"]["LastUpdateToPayPerRequestDateTime"] =
                    json!(now());
            }
            table.description["BillingModeSummary"]["BillingMode"] = json!(billing);
            if let Some(class) = spec.get("ReplicaTableClass") {
                table.description["TableClassSummary"] = table_class(class)?;
            }
            save(db, &table)?;
        }
        result.push(json!({"RegionName":region,"ReplicaStatus":"ACTIVE","ReplicaBillingModeSummary":table.description["BillingModeSummary"],"ReplicaProvisionedReadCapacityUnits":table.description["ProvisionedThroughput"]["ReadCapacityUnits"],"ReplicaProvisionedWriteCapacityUnits":table.description["ProvisionedThroughput"]["WriteCapacityUnits"],"ReplicaTableClassSummary":table.description["TableClassSummary"]}));
    }
    Ok(json!({"GlobalTableName":name,"ReplicaSettings":result}))
}
