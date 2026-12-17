use super::{
    Table, arn, condition, expressions, indexes, invalid, item_action, key, load, now, projection,
    required, stored, update, values,
};
use crate::{Context, Error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const MAX_BYTES: usize = 4 * 1024 * 1024;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    statements: Option<&Value>,
) -> Result<Value, Error> {
    let write = action == "TransactWriteItems";
    let items = input["TransactItems"]
        .as_array()
        .filter(|items| !items.is_empty() && items.len() <= 100)
        .ok_or_else(|| invalid("TransactItems must contain 1 to 100 actions"))?;
    let capacity = option(
        input,
        "ReturnConsumedCapacity",
        &["NONE", "TOTAL", "INDEXES"],
    )?;
    let metrics = if write {
        option(input, "ReturnItemCollectionMetrics", &["NONE", "SIZE"])?
    } else {
        "NONE"
    };
    let token = if write {
        input
            .get("ClientRequestToken")
            .map(|value| {
                value
                    .as_str()
                    .filter(|token| (1..=36).contains(&token.chars().count()))
                    .ok_or_else(|| invalid("ClientRequestToken must contain 1 to 36 characters"))
            })
            .transpose()?
    } else {
        None
    };
    let mut actions = Vec::new();
    let mut payload_size = 0;
    let mut table_account = None;
    // Validate the envelope and typed values before any operation can write.
    for item in items {
        let object = item
            .as_object()
            .filter(|map| map.len() == 1)
            .ok_or_else(|| invalid("Each transaction entry requires exactly one action"))?;
        let (operation, args) = object.iter().next().expect("one action");
        if if write {
            !matches!(
                operation.as_str(),
                "Put" | "Update" | "Delete" | "ConditionCheck"
            )
        } else {
            operation != "Get"
        } {
            return Err(invalid("Invalid transaction action"));
        }
        let mut args = args
            .as_object()
            .cloned()
            .map(Value::Object)
            .ok_or_else(|| invalid("Transaction action must be an object"))?;
        for field in [
            "Expected",
            "AttributeUpdates",
            "ConditionalOperator",
            "AttributesToGet",
            "ReturnValues",
        ] {
            if args.get(field).is_some() {
                return Err(invalid(format!("{field} is not supported in transactions")));
            }
        }
        let name = required(&args, "TableName")?;
        let table_arn = if name.starts_with("arn:") {
            name.to_owned()
        } else {
            arn(ctx, name)
        };
        let account = super::resource_account(ctx, &table_arn)?;
        if table_account.as_deref().is_some_and(|previous| previous != account) {
            return Err(invalid("Transaction tables must belong to the same AWS account"));
        }
        table_account = Some(account.to_owned());
        args["TableName"] = json!(table_arn);
        payload_size += values::item(&mut args[if operation == "Put" { "Item" } else { "Key" }])?;
        if let Some(values) = args.get_mut("ExpressionAttributeValues") {
            let values = values
                .as_object_mut()
                .ok_or_else(|| invalid("ExpressionAttributeValues must be a map"))?;
            for (name, value) in values {
                payload_size += name.len() + values::attribute(value, 0)?;
            }
        }
        if write {
            let failure = option(
                &args,
                "ReturnValuesOnConditionCheckFailure",
                &["NONE", "ALL_OLD"],
            )?;
            args["ReturnValuesOnConditionCheckFailure"] = json!(failure);
            if operation == "ConditionCheck" {
                required(&args, "ConditionExpression")?;
            }
            if operation == "Update" {
                required(&args, "UpdateExpression")?;
                update::validate(&args)?;
            }
            expressions::parse(&args, "ConditionExpression")?;
        } else {
            expressions::projection_paths(&args)?;
        }
        expressions::validate_bindings(
            &args,
            if write {
                &["UpdateExpression", "ConditionExpression"]
            } else {
                &["ProjectionExpression"]
            },
        )?;
        actions.push((operation.clone(), args));
    }
    if write && payload_size > MAX_BYTES {
        return Err(invalid(format!(
            "Transaction payload size cannot exceed 4MB. Payload Size: {payload_size}"
        )));
    }
    let mut fingerprint = json!({"TransactItems": actions.iter().map(|(operation,args)| json!({operation:args})).collect::<Vec<_>>(), "ReturnConsumedCapacity":capacity,"ReturnItemCollectionMetrics":metrics});
    if let Some(statements) = statements { fingerprint["PartiQLStatements"] = statements.clone(); }
    canonical_sets(&mut fingerprint);
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&fingerprint).expect("JSON"))
    );
    if let Some(token) = token {
        let cached: Option<(String, String)> = db.query_row("SELECT fingerprint,response FROM dynamodb_transactions WHERE account=?1 AND region=?2 AND token=?3 AND expires>?4", params![ctx.account,ctx.region,token,now()], |row| Ok((row.get(0)?,row.get(1)?))).optional()?;
        if let Some((previous, response)) = cached {
            if previous != fingerprint {
                return Err(Error::new(
                    "IdempotentParameterMismatchException",
                    "Specified idempotent token was used with different request parameters within the idempotency window",
                ));
            }
            return Ok(serde_json::from_str(&response)?);
        }
    }
    let mut prepared = Vec::new();
    let mut seen = BTreeSet::new();
    for (operation, args) in &actions {
        let table = load(db, ctx, required(args, "TableName")?)?;
        table.available()?;
        let key = key(
            &table,
            &args[if operation == "Put" { "Item" } else { "Key" }],
            operation != "Put",
        );
        if let Ok(key) = &key
            && !seen.insert((table.id, key.clone()))
        {
            return Err(invalid(
                "Transaction cannot include multiple operations on one item",
            ));
        }
        prepared.push((table, key));
    }
    let mut responses = Vec::new();
    let mut reasons = Vec::new();
    let mut charges = Vec::new();
    let mut replay_charges = Vec::new();
    let mut affected = BTreeMap::new();
    let mut total_size = 0;
    for ((operation, args), (table, key)) in actions.iter().zip(&prepared) {
        let result: Result<(), Error> = (|| {
            let key = key.as_ref().map_err(|error| invalid(&error.message))?;
            let mut old = stored(db, table, key)?;
            let old_size = old.as_mut().map(values::item).transpose()?.unwrap_or(0);
            if !write {
                super::replica_scaling::observe(db,table,"","read",units(old_size,4096))?;
                super::insights::read(db,table,"",&args["Key"],units(old_size,4096))?;
                total_size += old_size;
                let mut response = json!({});
                if let Some(old) = old {
                    let selected = projection(args, old)?;
                    if selected.as_object().is_some_and(|map| !map.is_empty()) {
                        response["Item"] = selected;
                    }
                }
                responses.push(response);
                charge(&mut charges, table, units(old_size, 4096), 0.0, capacity);
                return Ok(());
            }
            // Conditions are evaluated against the pre-image, including for updates
            // whose runtime operands would otherwise fail on a missing attribute.
            condition(args, old.as_ref())?;
            match operation.as_str() {
                "Put" => {
                    item_action(db, table, "PutItem", args)?;
                }
                "Delete" => {
                    item_action(db, table, "DeleteItem", args)?;
                }
                "Update" => {
                    update::handle(db, table, args)?;
                }
                "ConditionCheck" => {}
                _ => unreachable!("validated operation"),
            }
            let mut new = stored(db, table, key)?;
            let new_size = new.as_mut().map(values::item).transpose()?.unwrap_or(0);
            let size = old_size.max(new_size);
            if operation=="ConditionCheck" {super::replica_scaling::observe(db,table,"","read",units(old_size,4096))?;super::insights::read(db,table,"",&args["Key"],units(old_size,4096))?;}else{
                super::replica_scaling::observe_write(db,table,old.as_ref(),new.as_ref(),units(size,1024)/2.0)?;
                // The operation already recorded ordinary write capacity; a
                // transactional write consumes one additional capacity unit set.
                super::insights::read(db,table,"",new.as_ref().or(old.as_ref()).unwrap_or(&args["Key"]),units(size,1024)*1.5)?;
            }
            charge(&mut replay_charges, table, units(size, 4096), 0.0, capacity);
            if operation == "ConditionCheck" {
                charge(&mut charges, table, units(old_size, 4096), 0.0, capacity);
            } else {
                charge(&mut charges, table, 0.0, units(size, 1024), capacity);
                if metrics == "SIZE" {
                    let image = new.as_ref().or(old.as_ref()).unwrap_or(&args["Key"]);
                    let hash = hash_name(table);
                    affected
                        .entry(table.id)
                        .or_insert_with(|| (table, BTreeMap::new()))
                        .1
                        .insert(image[hash].to_string(), image[hash].clone());
                }
            }
            Ok(())
        })();
        match result {
            Ok(()) => reasons.push(json!({"Code":"None"})),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "ConditionalCheckFailedException" | "ValidationException"
                ) =>
            {
                let code = if error.code == "ConditionalCheckFailedException" {
                    "ConditionalCheckFailed"
                } else {
                    "ValidationError"
                };
                let mut reason = json!({"Code":code,"Message":error.message});
                if let Some(item) = error.details.get("Item") {
                    reason["Item"] = item.clone();
                }
                reasons.push(reason);
            }
            Err(error) => return Err(error),
        }
    }
    if reasons.iter().any(|reason| reason["Code"] != "None") {
        let codes = reasons
            .iter()
            .map(|reason| reason["Code"].as_str().expect("code"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut error = Error::new(
            "TransactionCanceledException",
            format!(
                "Transaction cancelled, please refer cancellation reasons for specific reasons [{codes}]"
            ),
        );
        error
            .details
            .insert("CancellationReasons".into(), json!(reasons));
        return Err(error);
    }
    if total_size > MAX_BYTES {
        return Err(invalid("Payload in response is too large."));
    }
    let mut response = if write {
        json!({})
    } else {
        json!({"Responses":responses})
    };
    if capacity != "NONE" {
        response["ConsumedCapacity"] = json!(charges);
    }
    if metrics == "SIZE" {
        let mut collections = serde_json::Map::new();
        for (_, (table, hashes)) in affected {
            let Some(local_indexes) = table.description["LocalSecondaryIndexes"]
                .as_array()
                .filter(|indexes| !indexes.is_empty())
            else {
                continue;
            };
            let hash = hash_name(table);
            let mut sizes: BTreeMap<_, _> =
                hashes.keys().map(|key| (key.clone(), 0usize)).collect();
            let mut statement =
                db.prepare("SELECT item,size FROM dynamodb_items WHERE table_id=?1")?;
            let mut rows = statement.query([table.id])?;
            while let Some(row) = rows.next()? {
                let item: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
                if let Some(size) = sizes.get_mut(&item[hash].to_string()) {
                    *size += row.get::<_, i64>(1)? as usize;
                    for index in local_indexes {
                        if let Some(mut projected) = indexes::projected(table, index, &item) {
                            *size += values::item(&mut projected)?;
                        }
                    }
                }
            }
            collections.insert(
                table.description["TableName"]
                    .as_str()
                    .expect("name")
                    .into(),
                json!(hashes.into_iter().map(|(key,value)| {
                let size = sizes[&key] as f64 / (1024.0*1024.0*1024.0);
                json!({"ItemCollectionKey":{hash:value},"SizeEstimateRangeGB":[size,size]})
            }).collect::<Vec<_>>()),
            );
        }
        if !collections.is_empty() {
            response["ItemCollectionMetrics"] = Value::Object(collections);
        }
    }
    if write {
        db.execute(
            "DELETE FROM dynamodb_transactions WHERE expires<=?1",
            [now()],
        )?;
        if let Some(token) = token {
            let mut replay = response.clone();
            if capacity != "NONE" {
                replay["ConsumedCapacity"] = json!(replay_charges);
            }
            db.execute("INSERT INTO dynamodb_transactions(account,region,token,fingerprint,response,expires) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,token,fingerprint,replay.to_string(),now()+600.0])?;
        }
    }
    Ok(response)
}

fn option<'a>(input: &'a Value, name: &str, allowed: &[&str]) -> Result<&'a str, Error> {
    match input.get(name) {
        Some(value) => value
            .as_str()
            .filter(|value| allowed.contains(value))
            .ok_or_else(|| invalid(format!("Invalid {name}"))),
        None => Ok("NONE"),
    }
}
fn hash_name(table: &Table) -> &str {
    table.description["KeySchema"]
        .as_array()
        .expect("schema")
        .iter()
        .find(|field| field["KeyType"] == "HASH")
        .expect("HASH")["AttributeName"]
        .as_str()
        .expect("name")
}
fn units(size: usize, unit: usize) -> f64 {
    size.div_ceil(unit).max(1) as f64 * 2.0
}
fn charge(charges: &mut Vec<Value>, table: &Table, read: f64, write: f64, level: &str) {
    if level == "NONE" {
        return;
    }
    let name = &table.description["TableName"];
    let index = charges.iter().position(|entry| entry["TableName"] == *name).unwrap_or_else(|| {
        charges.push(json!({"TableName":name,"CapacityUnits":0.0,"ReadCapacityUnits":0.0,"WriteCapacityUnits":0.0}));
        charges.len()-1
    });
    let entry = &mut charges[index];
    for (field, amount) in [
        ("CapacityUnits", read + write),
        ("ReadCapacityUnits", read),
        ("WriteCapacityUnits", write),
    ] {
        entry[field] = json!(entry[field].as_f64().expect("capacity") + amount);
    }
    if level == "INDEXES" {
        entry["Table"] = json!({"CapacityUnits":entry["CapacityUnits"],"ReadCapacityUnits":entry["ReadCapacityUnits"],"WriteCapacityUnits":entry["WriteCapacityUnits"]});
    }
}
fn canonical_sets(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (name, value) in map {
                if matches!(name.as_str(), "SS" | "NS" | "BS")
                    && let Some(values) = value.as_array_mut()
                {
                    values.sort_by_cached_key(Value::to_string);
                } else {
                    canonical_sets(value);
                }
            }
        }
        Value::Array(values) => values.iter_mut().for_each(canonical_sets),
        _ => {}
    }
}
