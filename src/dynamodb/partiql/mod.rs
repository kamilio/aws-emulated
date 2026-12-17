//! DynamoDB's PartiQL subset compiles into the existing typed item operations.
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use expressions::{Condition, Operand, Part};
use sha2::{Digest, Sha256};
mod parser;
use parser::Bindings;

#[derive(Clone)]
pub(super) struct Statement {
    operation: &'static str,
    args: Value,
    condition: Option<Condition>,
    order: Option<(String, bool)>,
}
fn predicates<'a>(condition: &'a Condition, out: &mut Vec<&'a Condition>) {
    if let Condition::And(a, b) = condition {
        predicates(a, out);
        predicates(b, out);
    } else {
        out.push(condition);
    }
}
fn equality(condition: &Condition) -> Option<(&str, &Value)> {
    if let Condition::Compare(Operand::Path(path), op, Operand::Literal(value)) = condition
        && op == "="
        && let [Part::Name(name)] = path.as_slice()
    {
        return Some((name, value));
    }
    if let Condition::Compare(Operand::Literal(value), op, Operand::Path(path)) = condition
        && op == "="
        && let [Part::Name(name)] = path.as_slice()
    {
        return Some((name, value));
    }
    None
}
fn schema(table: &Table) -> Vec<&str> {
    table.description["KeySchema"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["AttributeName"].as_str().unwrap())
        .collect()
}
fn key_args(statement: &Statement, table: &Table) -> Result<Value, Error> {
    if statement.args.get("IndexName").is_some() {
        return Err(invalid("Singleton operations cannot use secondary indexes"));
    }
    let mut parts = Vec::new();
    if let Some(condition) = &statement.condition {
        predicates(condition, &mut parts);
    }
    let mut key = Map::new();
    for name in schema(table) {
        let found = parts
            .iter()
            .filter_map(|v| equality(v))
            .filter(|(field, _)| *field == name)
            .map(|(_, value)| value.clone())
            .collect::<Vec<_>>();
        if found.len() != 1 {
            return Err(invalid(
                "Singleton PartiQL statements require equality on every primary key attribute",
            ));
        }
        key.insert(name.to_owned(), found[0].clone());
    }
    let value = Value::Object(key);
    super::key(table, &value, true)?;
    Ok(value)
}
fn joined(bindings: &mut Bindings, conditions: &[&Condition]) -> Result<Option<String>, Error> {
    if conditions.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        conditions
            .iter()
            .map(|c| bindings.condition(c).map(|v| format!("({v})")))
            .collect::<Result<Vec<_>, _>>()?
            .join(" AND "),
    ))
}
fn bindings(args: Value) -> Bindings {
    let mut bindings = Bindings { args };
    for field in ["ExpressionAttributeNames", "ExpressionAttributeValues"] {
        if bindings.args.get(field).is_none() {
            bindings.args[field] = json!({});
        }
    }
    bindings
}
fn write_args(statement: &Statement, table: &Table) -> Result<Value, Error> {
    if statement.order.is_some() {
        return Err(invalid("ORDER BY is only valid for SELECT"));
    }
    let mut b = bindings(statement.args.clone());
    b.args
        .as_object_mut()
        .unwrap()
        .remove("ConditionExpression");
    if statement.operation == "Put" {
        let first = schema(table)[0].to_owned();
        let name = b.name(&first);
        b.args["ConditionExpression"] = json!(format!("attribute_not_exists({name})"));
    } else {
        b.args["Key"] = key_args(statement, table)?;
        let mut parts = Vec::new();
        if let Some(c) = &statement.condition {
            predicates(c, &mut parts);
        }
        if statement.operation == "Delete" {
            let names = schema(table);
            parts.retain(|c| equality(c).is_none_or(|(name, _)| !names.contains(&name)));
        }
        if let Some(condition) = joined(&mut b, &parts)? {
            b.args["ConditionExpression"] = json!(condition);
        }
    }
    b.prune()?;
    Ok(b.args)
}
fn read(
    db: &Connection,
    table: &Table,
    statement: &Statement,
    input: &Value,
    ctx: &Context,
) -> Result<Value, Error> {
    if statement.args.get("ReturnValues").is_some() {
        return Err(invalid("SELECT cannot use RETURNING"));
    }
    let mut b = bindings(statement.args.clone());
    b.args
        .as_object_mut()
        .unwrap()
        .remove("ConditionExpression");
    let index = indexes::selected(table, &b.args)?;
    let keys = index
        .map(|(index, _)| &index["KeySchema"])
        .unwrap_or(&table.description["KeySchema"])
        .as_array()
        .unwrap();
    let hash = keys.iter().find(|v| v["KeyType"] == "HASH").unwrap()["AttributeName"]
        .as_str()
        .unwrap();
    let range = keys
        .iter()
        .find(|v| v["KeyType"] == "RANGE")
        .and_then(|v| v["AttributeName"].as_str());
    let mut parts = Vec::new();
    if let Some(c) = &statement.condition {
        predicates(c, &mut parts);
    }
    let hash_predicate = parts
        .iter()
        .position(|c| equality(c).is_some_and(|(name, _)| name == hash));
    let mut query = false;
    if let Some(position) = hash_predicate {
        let mut key_parts = vec![parts.remove(position)];
        if let Some(position)=parts.iter().position(|c|match c {
            Condition::Compare(Operand::Path(path),op,_)=>matches!(path.as_slice(),[Part::Name(name)] if Some(name.as_str())==range)&&op!="<>",
            Condition::Between(Operand::Path(path),_,_)=>matches!(path.as_slice(),[Part::Name(name)] if Some(name.as_str())==range),
            Condition::Function(name,args) if name=="begins_with"=>matches!(args.first(),Some(Operand::Path(path)) if matches!(path.as_slice(),[Part::Name(name)] if Some(name.as_str())==range)),
            _=>false,
        }) {key_parts.push(parts.remove(position));}
        b.args["KeyConditionExpression"] = json!(joined(&mut b, &key_parts)?.unwrap());
        query = true;
    } else if let Some(condition) = &statement.condition {
        b.args["FilterExpression"] = json!(b.condition(condition)?);
    }
    if let Some((name, forward)) = &statement.order {
        if !query || Some(name.as_str()) != range {
            return Err(invalid(
                "ORDER BY requires a partition equality and the sort key",
            ));
        }
        b.args["ScanIndexForward"] = json!(forward);
    }
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&json!([
            ctx.account,
            ctx.region,
            table.id,
            input["Statement"],
            input["Parameters"],
            input["ConsistentRead"]
        ]))?)
    );
    if let Some(token) = input.get("NextToken") {
        let bad = || invalid("Invalid NextToken for this statement");
        let data = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let cursor: Value = serde_json::from_slice(&data).map_err(|_| bad())?;
        if cursor["Request"] != fingerprint || !cursor["Key"].is_object() {
            return Err(bad());
        }
        b.args["ExclusiveStartKey"] = cursor["Key"].clone();
    }
    b.prune()?;
    let mut result = if query {
        query::handle(db, table, &b.args, statement.condition.as_ref())?
    } else {
        scan(db, table, &b.args)?
    };
    result.as_object_mut().unwrap().remove("Count");
    result.as_object_mut().unwrap().remove("ScannedCount");
    if let Some(key) = result.get("LastEvaluatedKey") {
        result["NextToken"] = json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(
            &json!({"Request":fingerprint,"Key":key})
        )?));
    }
    Ok(result)
}
fn execute(
    db: &Connection,
    ctx: &Context,
    statement: &Statement,
    input: &Value,
) -> Result<Value, Error> {
    let table = load(db, ctx, required(&statement.args, "TableName")?)?;
    table.available()?;
    if statement.operation == "Select" {
        return read(db, &table, statement, input, ctx);
    }
    if statement.operation == "Check" {
        return Err(invalid("EXISTS is only supported in ExecuteTransaction"));
    }
    if input.get("NextToken").is_some() || input.get("Limit").is_some() {
        return Err(invalid("NextToken and Limit require SELECT"));
    }
    let args = write_args(statement, &table)?;
    let result = if statement.operation == "Update" {
        // PartiQL UPDATE is conditional and must not create a missing item.
        let old = stored(db, &table, &super::key(&table, &args["Key"], true)?)?;
        condition(&args, old.as_ref())?;
        update::handle(db, &table, &args)
    } else {
        item_action(
            db,
            &table,
            if statement.operation == "Put" {
                "PutItem"
            } else {
                "DeleteItem"
            },
            &args,
        )
    };
    let mut result = result.map_err(|mut error| {
        if statement.operation == "Put" && error.code == "ConditionalCheckFailedException" {
            error.code = "DuplicateItemException".into();
            error.message = "An item with the specified primary key already exists".into();
        }
        error
    })?;
    let items = result
        .as_object_mut()
        .unwrap()
        .remove("Attributes")
        .map(|item| vec![item])
        .unwrap_or_default();
    result["Items"] = json!(items);
    Ok(result)
}
fn option(input: &Value) -> Result<&str, Error> {
    let value = match input.get("ReturnConsumedCapacity") {
        Some(v) => v
            .as_str()
            .ok_or_else(|| invalid("ReturnConsumedCapacity must be a string"))?,
        None => "NONE",
    };
    if !matches!(value, "NONE" | "TOTAL" | "INDEXES") {
        return Err(invalid("Invalid ReturnConsumedCapacity"));
    }
    Ok(value)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let capacity = option(input)?;
    if action == "ExecuteStatement" {
        return execute(db, ctx, &parser::compile(input)?, input);
    }
    let transaction = action == "ExecuteTransaction";
    let entries = input[if transaction {
        "TransactStatements"
    } else {
        "Statements"
    }]
    .as_array()
    .filter(|v| !v.is_empty() && v.len() <= if transaction { 100 } else { 25 })
    .ok_or_else(|| {
        invalid("PartiQL batches require 1 to 25 statements; transactions require 1 to 100")
    })?;
    let statements = entries.iter().map(parser::compile).collect::<Vec<_>>();
    let read = statements
        .iter()
        .filter_map(|v| v.as_ref().ok())
        .next()
        .is_some_and(|v| v.operation == "Select");
    if statements
        .iter()
        .filter_map(|v| v.as_ref().ok())
        .any(|v| (v.operation == "Select") != read)
    {
        return Err(invalid("Cannot mix read and write statements"));
    }
    if transaction {
        return transact(
            db,
            ctx,
            input,
            &statements.into_iter().collect::<Result<Vec<_>, _>>()?,
            read,
        );
    }
    let mut responses = Vec::new();
    let mut charges = Vec::new();
    for (entry, statement) in entries.iter().zip(&statements) {
        let statement = match statement {
            Ok(statement) => statement,
            Err(error) => {
                responses.push(json!({"Error":{"Code":"ValidationError","Message":error.message}}));
                continue;
            }
        };
        let name = &statement.args["TableName"];
        db.execute_batch("SAVEPOINT partiql_statement")?;
        let result = (|| {
            if read {
                let table = load(db, ctx, required(&statement.args, "TableName")?)?;
                table.available()?;
                key_args(statement, &table)?;
            }
            let mut statement = statement.clone();
            statement.args["ReturnConsumedCapacity"] = json!(capacity);
            execute(db, ctx, &statement, entry)
        })();
        let response = match result {
            Ok(result) => {
                db.execute_batch("RELEASE partiql_statement")?;
                if let Some(charge) = result.get("ConsumedCapacity") {
                    charges.push(charge.clone());
                }
                let mut response = json!({"TableName":name});
                if let Some(item) = result["Items"].as_array().and_then(|v| v.first()) {
                    response["Item"] = item.clone();
                }
                response
            }
            Err(error) => {
                db.execute_batch("ROLLBACK TO partiql_statement; RELEASE partiql_statement")?;
                let code = error.code.strip_suffix("Exception").unwrap_or(&error.code);
                let code = if code == "Validation" {
                    "ValidationError"
                } else {
                    code
                };
                let mut response =
                    json!({"TableName":name,"Error":{"Code":code,"Message":error.message}});
                if let Some(item) = error.details.get("Item") {
                    response["Error"]["Item"] = item.clone();
                }
                response
            }
        };
        responses.push(response);
    }
    let mut result = json!({"Responses":responses});
    if capacity != "NONE" {
        result["ConsumedCapacity"] = json!(charges);
    }
    Ok(result)
}
fn transact(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    statements: &[Statement],
    read: bool,
) -> Result<Value, Error> {
    let mut actions = Vec::new();
    for statement in statements {
        if statement.args.get("ReturnValues").is_some() || statement.order.is_some() {
            return Err(invalid(
                "RETURNING and ORDER BY are not supported in transactions",
            ));
        }
        let table = load(db, ctx, required(&statement.args, "TableName")?)?;
        table.available()?;
        let (operation, mut args) = if read {
            let key = key_args(statement, &table)?;
            (
                "Get",
                json!({"TableName":statement.args["TableName"],"Key":key}),
            )
        } else {
            (
                if statement.operation == "Check" {
                    "ConditionCheck"
                } else {
                    statement.operation
                },
                write_args(statement, &table)?,
            )
        };
        args.as_object_mut().unwrap().remove("ConsistentRead");
        actions.push(json!({operation:args}));
    }
    let mut request = json!({"TransactItems":actions,"ReturnConsumedCapacity":option(input)?});
    if let Some(token) = input.get("ClientRequestToken") {
        request["ClientRequestToken"] = token.clone();
    }
    let mut response = transactions::handle(
        db,
        ctx,
        if read {
            "TransactGetItems"
        } else {
            "TransactWriteItems"
        },
        &request,
        Some(&input["TransactStatements"]),
    )?;
    if read {
        for (result, statement) in response["Responses"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .zip(statements)
        {
            if let Some(item) = result.get("Item") {
                if statement
                    .condition
                    .as_ref()
                    .is_none_or(|c| c.evaluate(item))
                {
                    *result = json!({"Item":projection(&statement.args,item.clone())?});
                } else {
                    *result = json!({});
                }
            }
        }
    } else {
        response["Responses"] = json!([]);
    }
    Ok(response)
}
