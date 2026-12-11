//! Table, item and stream permissions use the same current IAM inputs as other services.
use super::*;
use crate::{iam_identity, iam_policy};
use std::collections::BTreeMap;

#[cfg(feature = "discovery")]
pub(crate) async fn resolve(store: &Store, ctx: &Context, services: Option<&crate::discovery::Discovery>) -> Result<Context, Error> {
    let mut ctx = ctx.clone();
    if let Some(snapshot) = iam_identity::resolve(store, &ctx, services, "dynamodb_iam_sources").await? {
        ctx.identity.as_mut().expect("caller")["_DynamoDbPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

fn caller(db: &Connection, ctx: &Context) -> Result<(Context, Value), Error> {
    let Some(id) = iam_identity::identity_id(ctx)? else {
        let mut ctx = ctx.clone();
        if ctx.identity.is_none() {
            ctx.identity = Some(json!({"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account}));
        }
        let snapshot = json!({"Entity":ctx.identity,"Policies":[],"Boundary":null});
        return Ok((ctx, snapshot));
    };
    let remote: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM dynamodb_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",
        params![ctx.account, ctx.partition(), id], |r| r.get(0))?;
    let snapshot = if remote {
        ctx.identity.as_ref().and_then(|v| v.get("_DynamoDbPolicySnapshot")).cloned()
            .ok_or_else(|| iam_identity::access_denied(ctx, "DynamoDB policy lookup", "*"))?
    } else { iam_identity::snapshot(db, ctx, id)? };
    if !snapshot["Entity"].is_object() {
        return Err(iam_identity::access_denied(ctx, "DynamoDB policy lookup", "*"));
    }
    Ok((ctx.clone(), snapshot))
}

pub(crate) fn check(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<(), Error> {
    let (ctx, snapshot) = caller(db, ctx)?;
    let ctx = &ctx;
    let authorize = |action: &str, name: &str, input: &Value, enclosing: Option<&str>| {
        request(db, ctx, &snapshot, action, name, input, enclosing, None)
    };
    match action {
        "BatchGetItem" | "BatchWriteItem" => {
            for name in input["RequestItems"].as_object().ok_or_else(|| invalid("RequestItems must be a map"))?.keys() {
                authorize(action, name, input, None)?;
            }
        }
        "TransactGetItems" | "TransactWriteItems" => {
            for item in input["TransactItems"].as_array().ok_or_else(|| invalid("TransactItems must be an array"))? {
                let item = item.as_object().filter(|v| v.len() == 1).ok_or_else(|| invalid("Expected one transaction action"))?;
                let (operation, args) = item.iter().next().expect("one action");
                let operation = match operation.as_str() {
                    "Get" if action == "TransactGetItems" => "GetItem",
                    "Put" if action == "TransactWriteItems" => "PutItem",
                    "Update" if action == "TransactWriteItems" => "UpdateItem",
                    "Delete" if action == "TransactWriteItems" => "DeleteItem",
                    "ConditionCheck" if action == "TransactWriteItems" => "ConditionCheckItem",
                    _ => return Err(invalid("Invalid transaction action")),
                };
                let mut args = args.as_object().cloned().map(Value::Object)
                    .ok_or_else(|| invalid("Transaction action must be an object"))?;
                if let Some(value) = input.get("ReturnConsumedCapacity") { args["ReturnConsumedCapacity"] = value.clone(); }
                authorize(operation, required(&args, "TableName")?, &args, Some(action))?;
            }
        }
        "ListTables" | "DescribeEndpoints" | "ListStreams" => authorize(action, "*", input, None)?,
        "GetRecords" => {
            // An iterator selects its stream; possessing one is not a grant to read it.
            let arn: Option<String> = db.query_row(
                "SELECT s.arn FROM dynamodb_stream_tokens t JOIN dynamodb_streams s ON s.id=t.stream WHERE t.token=?1 AND t.account=?2 AND t.region=?3",
                params![required(input,"ShardIterator")?,ctx.account,ctx.region], |r| r.get(0)).optional()?;
            authorize(action, arn.as_deref().unwrap_or("*"), input, None)?;
        }
        "DescribeStream" | "GetShardIterator" => authorize(action, required(input,"StreamArn")?, input, None)?,
        "GetLambdaSource" | "GetPipeSource" | "ReleasePipeSource" | "ReadLambdaSource" => {
            let arn = required(input, "SourceARN")?;
            if action == "ReadLambdaSource" { authorize("GetRecords", arn, input, None)?; }
            else {
                authorize("DescribeStream", arn, input, None)?;
                authorize("GetShardIterator", arn, input, None)?;
                if action == "GetLambdaSource" { authorize("GetRecords", arn, input, None)?; }
            }
        }
        "RestoreTableToPointInTime" => {
            authorize(action, input["SourceTableArn"].as_str().or_else(|| input["SourceTableName"].as_str()).unwrap_or("*"), input, None)?;
            authorize(action, required(input,"TargetTableName")?, input, None)?;
        }
        "TagResource" | "UntagResource" | "ListTagsOfResource" | "PutResourcePolicy" | "GetResourcePolicy" | "DeleteResourcePolicy" => authorize(action, required(input,"ResourceArn")?, input, None)?,
        _ => {
            let name = input["TableName"].as_str().unwrap_or("*");
            authorize(action, name, input, None)?;
            if action == "CreateTable" && input["Tags"].as_array().is_some_and(|v| !v.is_empty()) {
                authorize("TagResource", name, input, None)?;
            }
            if action == "CreateTable" && input.get("ResourcePolicy").is_some() {
                authorize("PutResourcePolicy", name, input, None)?;
            }
        }
    }
    Ok(())
}

pub(super) fn retains_access(db: &Connection, ctx: &Context, resource: &str, policy: &Value) -> Result<bool, Error> {
    let (ctx, snapshot) = caller(db, ctx)?;
    match request(db, &ctx, &snapshot, "PutResourcePolicy", resource, &json!({}), None, Some(policy)) {
        Ok(()) => Ok(true),
        Err(error) if error.code == "AccessDeniedException" => Ok(false),
        Err(error) => Err(error),
    }
}

fn request(db: &Connection, ctx: &Context, snapshot: &Value, action: &str, name: &str,
    input: &Value, enclosing: Option<&str>, replacement: Option<&Value>) -> Result<(), Error> {
    let resource = if name == "*" || name.starts_with("arn:") { name.to_owned() } else { arn(ctx, name) };
    let cross_account = resource != "*" && resource_account(ctx, &resource)? != ctx.account;
    if cross_account && !matches!(action, "GetItem" | "PutItem" | "UpdateItem" | "DeleteItem" | "ConditionCheckItem"
        | "BatchGetItem" | "BatchWriteItem" | "Query" | "Scan" | "DescribeTable" | "UpdateTable" | "DeleteTable"
        | "TagResource" | "UntagResource" | "ListTagsOfResource" | "DescribeStream" | "GetShardIterator" | "GetRecords") {
        return Err(iam_identity::access_denied(ctx, &format!("dynamodb:{action}"), &resource));
    }
    // The owning root can remove a policy even when it explicitly denies that principal.
    if action == "DeleteResourcePolicy" && !cross_account
        && ctx.identity.as_ref().and_then(|v|v["Arn"].as_str()).is_some_and(|arn|arn.ends_with(":root")) {
        return Ok(());
    }
    let saved = if action == "CreateTable" { Value::Null } else { policy::load(db, &resource)? };
    let policy = replacement.unwrap_or(&saved);
    let table_name = name.split("/stream/").next().expect("name");
    let table = match load(db, ctx, table_name) {
        Ok(table) => Some(table),
        Err(error) if error.code == "ResourceNotFoundException" => None,
        Err(error) => return Err(error),
    };
    let mut conditions = iam_policy::context(ctx, &snapshot["Entity"]);
    conditions.insert("aws:resourceaccount".into(), json!(resource.split(':').nth(4).unwrap_or(&ctx.account)));
    if let Some(table) = &table {
        for (key,value) in &table.tags { conditions.insert(format!("aws:resourcetag/{}", key.to_lowercase()), value.clone()); }
    }
    let tags = if matches!(action, "CreateTable" | "TagResource") { tags(&input["Tags"])? } else { Map::new() };
    let mut tag_keys = Vec::new();
    for (key,value) in tags {
        tag_keys.push(json!(key));
        conditions.insert(format!("aws:requesttag/{}", key.to_lowercase()), value);
    }
    if action == "UntagResource" && let Some(keys) = input["TagKeys"].as_array() { tag_keys.extend(keys.iter().cloned()); }
    if !tag_keys.is_empty() { conditions.insert("aws:tagkeys".into(), json!(tag_keys)); }
    if let Some(operation) = enclosing { conditions.insert("dynamodb:enclosingoperation".into(), json!(operation)); }
    data_context(&mut conditions, action, name, input, table.as_ref())?;
    let action = format!("dynamodb:{action}");
    let mut resources = vec![resource.clone()];
    if let Some(index) = input["IndexName"].as_str().filter(|_| matches!(action.as_str(), "dynamodb:Query" | "dynamodb:Scan")) {
        resources.push(format!("{resource}/index/{index}"));
    }
    for resource in resources {
        let allowed = |conditions: &BTreeMap<String, Value>| -> Result<bool, Error> {
            if cross_account && !iam_policy::grants(snapshot, ctx, &action, &resource, conditions, &Value::Null, false)? {
                return Ok(false);
            }
            iam_policy::grants(snapshot, ctx, &action, &resource, conditions, policy, cross_account)
        };
        if !allowed(&conditions)? {
            return Err(iam_identity::access_denied(ctx, &action, &resource));
        }
        if conditions.contains_key("dynamodb:returnvalues")
            && let Some(failure) = input.get("ReturnValuesOnConditionCheckFailure")
        {
            // Failure images can disclose the old item even when successful writes return NONE.
            let mut failure_context = conditions.clone();
            failure_context.insert("dynamodb:returnvalues".into(), failure.clone());
            if !allowed(&failure_context)? {
                return Err(iam_identity::access_denied(ctx, &action, &resource));
            }
        }
    }
    Ok(())
}

fn data_context(context: &mut BTreeMap<String,Value>, action: &str, name: &str, input: &Value, table: Option<&Table>) -> Result<(), Error> {
    if !matches!(action,"GetItem"|"PutItem"|"UpdateItem"|"DeleteItem"|"ConditionCheckItem"|"Query"|"Scan"|"BatchGetItem"|"BatchWriteItem") { return Ok(()); }
    let mut keys = Vec::new();
    let mut attributes = BTreeSet::new();
    let hash = table.and_then(|table| table.description["KeySchema"].as_array())
        .and_then(|schema| schema.iter().find(|v| v["KeyType"] == "HASH"))
        .and_then(|v| v["AttributeName"].as_str());
    let mut item = |value: &Value| {
        if let Some(fields) = value.as_object() {
            attributes.extend(fields.keys().cloned());
            if let Some(key) = hash.and_then(|hash| fields.get(hash)) {
                if let Some(value) = key.get("S").or_else(|| key.get("N")) { keys.push(value.clone()); }
                else if key.get("B").is_some() { keys.push(key.clone()); }
            }
        }
    };
    let selected = if action == "BatchGetItem" { &input["RequestItems"][name] } else { input };
    match action {
        "BatchGetItem" => {
            for key in selected["Keys"].as_array().ok_or_else(|| invalid("Keys must be an array"))? { item(key); }
        }
        "BatchWriteItem" => {
            for entry in input["RequestItems"][name].as_array().ok_or_else(|| invalid("Write requests must be an array"))? {
                item(&entry["PutRequest"]["Item"]); item(&entry["DeleteRequest"]["Key"]);
            }
        }
        "PutItem" => item(&input["Item"]),
        "GetItem" | "UpdateItem" | "DeleteItem" | "ConditionCheckItem" => item(&input["Key"]),
        _ => {}
    }
    if action == "Query" {
        let condition = query::condition(input)?;
        query::attributes(&condition, &mut attributes);
        // Reuse parsed expressions, so aliases and literal values keep their normal meaning.
        fn leading(condition: &expressions::Condition, hash: &str, keys: &mut Vec<Value>) {
            use expressions::{Condition,Operand,Part};
            match condition {
                Condition::And(a,b) => { leading(a,hash,keys); leading(b,hash,keys); }
                Condition::Compare(Operand::Path(path),op,Operand::Literal(value))
                    if op == "=" && path.as_slice() == [Part::Name(hash.into())] => {
                    keys.push(value.get("S").or_else(|| value.get("N")).unwrap_or(value).clone());
                }
                _ => {}
            }
        }
        if let Some(hash) = hash { leading(&condition, hash, &mut keys); }
    }
    if !keys.is_empty() {
        context.insert("dynamodb:leadingkeys".into(), json!(keys));
        context.insert("dynamodb:firstpartitionkeyvalues".into(), json!(keys));
    }
    if matches!(action, "GetItem" | "BatchGetItem" | "Query" | "Scan") {
        attributes.extend(projection_attributes(selected)?.unwrap_or_default());
    }
    let fields: &[&str] = match action {
        "PutItem" | "DeleteItem" | "ConditionCheckItem" => &["ConditionExpression", "Expected"],
        "UpdateItem" => &["ConditionExpression", "Expected", "AttributeUpdates"],
        "Query" => &["FilterExpression", "QueryFilter"],
        "Scan" => &["FilterExpression", "ScanFilter"],
        _ => &[],
    };
    for field in fields {
        if field.ends_with("Expression") {
            if let Some(condition) = expressions::parse(selected, field)? { query::attributes(&condition, &mut attributes); }
        } else if let Some(fields) = selected[field].as_object() { attributes.extend(fields.keys().cloned()); }
    }
    if action == "UpdateItem" && selected.get("UpdateExpression").is_some() { update::attributes(selected, &mut attributes)?; }
    if !attributes.is_empty() { context.insert("dynamodb:attributes".into(), json!(attributes)); }
    if matches!(action,"GetItem"|"BatchGetItem"|"Query"|"Scan") {
        let projected = projection_attributes(selected)?.is_some();
        let select = selected["Select"].as_str().filter(|_| matches!(action, "Query" | "Scan"))
            .unwrap_or(if projected { "SPECIFIC_ATTRIBUTES" }
            else if selected.get("IndexName").is_some() && matches!(action, "Query" | "Scan") { "ALL_PROJECTED_ATTRIBUTES" } else { "ALL_ATTRIBUTES" });
        context.insert("dynamodb:select".into(), json!(select));
    }
    if matches!(action,"PutItem"|"UpdateItem"|"DeleteItem"|"ConditionCheckItem") {
        context.insert("dynamodb:returnvalues".into(), json!(input["ReturnValues"].as_str()
            .or_else(|| input["ReturnValuesOnConditionCheckFailure"].as_str()).unwrap_or("NONE")));
    }
    context.insert("dynamodb:returnconsumedcapacity".into(), json!(input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE")));
    Ok(())
}
