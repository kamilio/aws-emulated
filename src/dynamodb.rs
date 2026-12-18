//! Persistent DynamoDB tables and typed items, selectable independently of other services.
pub(crate) mod authorization;
mod backups;
mod exports;
mod imports;
mod bulk;
pub use bulk::bulk_pending;
mod insights;
pub use imports::import_pending;
pub use exports::export_pending;
mod expressions;
mod indexes;
mod kinesis;
#[cfg(feature = "kinesis")]
pub use kinesis::deliver_pending as deliver_kinesis_pending;
mod legacy;
mod global;
mod replica_scaling;
mod pitr;
mod partiql;
mod policy;
mod query;
pub mod streams;
mod transactions;
mod ttl;
pub use ttl::expire;
mod update;
mod values;
mod vectors;
use crate::{Context, Error, Store};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "discovery")]
pub async fn handle_discovered(store: &Store, ctx: &Context, service: &str, action: &str,
    input: &Value, services: Option<&crate::discovery::Discovery>) -> Result<Value, Error> {
    if service == "AwsEmulatedDynamoDb" && action == "ScheduledWrite" {
        let group = format!("arn:{}:scheduler:{}:{}:schedule-group/", ctx.partition(), ctx.region, ctx.account);
        if ctx.identity.is_some() || input["Service"] != "scheduler"
            || !input["SourceArn"].as_str().and_then(|v| v.strip_prefix(&group))
                .is_some_and(|v| !v.is_empty() && !v.contains('/'))
        {
            return Err(invalid("Expected a Scheduler schedule group"));
        }
        let prefix = format!("arn:{}:scheduler:::aws-sdk:", ctx.partition());
        let write = input["TargetArn"].as_str().and_then(|v| v.strip_prefix(&prefix))
            .and_then(crate::service_role::dynamodb_action)
            .ok_or_else(|| invalid("Unsupported scheduled DynamoDB write"))?;
        let identity = crate::service_role::resolve(store, ctx, input, services).await?;
        let caller = Context { identity: Some(identity), ..ctx.clone() };
        let caller = authorization::resolve(store, &caller, services).await?;
        return handle(store, &caller, write, &input["Request"]);
    }
    let ctx = authorization::resolve(store, ctx, services).await?;
    match service {
        "dynamodb" => handle(store, &ctx, action, input),
        "dynamodbstreams" => streams::handle(store, &ctx, action, input),
        "AwsEmulatedDynamoDb" => crate::stream_source::handle(store, &ctx, "dynamodb", action, input),
        _ => Err(invalid("Invalid DynamoDB service")),
    }
}

/// Open the DynamoDB JSON endpoint without the standalone CLI or other services.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let result = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("DynamoDB HTTP method"));
                    }
                    let target = headers
                        .get("x-amz-target")
                        .and_then(|value| value.to_str().ok())
                        .ok_or_else(|| invalid("Missing DynamoDB action"))?;
                    let (prefix, action) = target
                        .split_once('.')
                        .ok_or_else(|| invalid("Invalid DynamoDB target"))?;
                    let input: Value = serde_json::from_slice(&body)
                        .map_err(|error| Error::new("SerializationException", error.to_string()))?;
                    let endpoint = headers
                        .get("host")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default();
                    let mut ctx = Context::from_request(&headers, &uri, endpoint);
                    ctx.resolve_credentials(&store, &headers, &uri)?;
                    match prefix {
                        "AwsEmulatedDynamoDb" => {
                            crate::stream_source::handle(&store, &ctx, "dynamodb", action, &input)
                        }
                        "DynamoDB_20120810" => handle(&store, &ctx, action, &input),
                        "DynamoDBStreams_20120810" => streams::handle(&store, &ctx, action, &input),
                        _ => Err(invalid("Invalid DynamoDB target")),
                    }
                })();
                respond(result)
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .layer(axum::extract::DefaultBodyLimit::max(20 * 1024 * 1024))
        .with_state(store))
}

/// Serialize a DynamoDB response with the checksum verified by AWS SDKs.
pub fn respond(result: Result<Value, Error>) -> axum::response::Response {
    use axum::{http::StatusCode, response::IntoResponse};
    let (status, value, code) = match result {
        Ok(value) => (StatusCode::OK, value, None),
        Err(error) => {
            let mut value = error.details;
            value.insert("__type".into(), json!(error.code));
            value.insert("message".into(), json!(error.message));
            (error.status, Value::Object(value), Some(error.code))
        }
    };
    let body = serde_json::to_vec(&value).expect("JSON value serialization");
    let checksum = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC).checksum(&body);
    let mut response = (
        status,
        [("content-type", "application/x-amz-json-1.0")],
        body,
    )
        .into_response();
    response.headers_mut().insert(
        "x-amz-crc32",
        checksum.to_string().parse().expect("checksum header"),
    );
    response.headers_mut().insert(
        "x-amzn-requestid",
        crate::request_metadata::id()
            .parse()
            .expect("request ID header"),
    );
    if let Some(code) = code {
        response
            .headers_mut()
            .insert("x-amzn-errortype", code.parse().expect("error code header"));
    }
    response
}

struct Table {
    id: i64,
    description: Value,
    tags: Map<String, Value>,
}

impl Table {
    fn available(&self) -> Result<(), Error> {
        if self.description["TableStatus"] == "CREATING" {
            return Err(Error::new("ResourceInUseException", "Table import is in progress"));
        }
        Ok(())
    }
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    expire(store)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = dispatch(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}

// Step Functions supplies its own transaction so task effects and workflow progress commit together.
pub(crate) fn dispatch(tx: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    legacy::validate_generation(input)?;
    authorization::check(tx, ctx, action, input)?;
    replica_scaling::tick(tx,ctx)?;
    let result = match action {
        // Published default provisioned quotas; these are totals, not unused capacity.
        // https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html
        "DescribeLimits" => json!({"AccountMaxReadCapacityUnits":80000,"AccountMaxWriteCapacityUnits":80000,"TableMaxReadCapacityUnits":40000,"TableMaxWriteCapacityUnits":40000}),
        "CreateTable" => create(tx, ctx, input)?,
        "CreateGlobalTable" | "UpdateGlobalTable" | "DescribeGlobalTable" | "ListGlobalTables" => global::legacy(tx,ctx,action,input)?,
        "DescribeGlobalTableSettings" | "UpdateGlobalTableSettings" => global::settings(tx,ctx,action,input)?,
        "PutResourcePolicy" | "GetResourcePolicy" | "DeleteResourcePolicy" => policy::handle(tx, ctx, action, input)?,
        "RestoreTableToPointInTime" => pitr::restore(tx, ctx, input)?,
        "UpdateContributorInsights" | "DescribeContributorInsights" | "ListContributorInsights" => insights::handle(tx,ctx,action,input)?,
        "StartBulkPutItems" | "DescribeBulkOperation" | "CancelBulkOperation" | "ListBulkOperations" => bulk::handle(tx,ctx,action,input)?,
        "ImportTable" | "DescribeImport" | "ListImports" => imports::handle(tx,ctx,action,input)?,
        "ExportTableToPointInTime" | "DescribeExport" | "ListExports" => exports::handle(tx, ctx, action, input)?,
        "CreateBackup" | "DescribeBackup" | "ListBackups" | "DeleteBackup" | "RestoreTableFromBackup" => backups::handle(tx, ctx, action, input)?,
        "TransactGetItems" | "TransactWriteItems" => transactions::handle(tx, ctx, action, input, None)?,
        "ExecuteStatement" | "BatchExecuteStatement" | "ExecuteTransaction" => partiql::handle(tx,ctx,action,input)?,
        "ListTables" => {
            let limit = limit(input, "Limit", 100, 100)?;
            let start = input["ExclusiveStartTableName"]
                .as_str()
                .unwrap_or_default();
            let mut statement = tx.prepare("SELECT name FROM dynamodb_tables WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?4")?;
            let mut names = statement
                .query_map(params![ctx.account, ctx.region, start, limit + 1], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut result = json!({});
            if names.len() > limit as usize {
                names.pop();
                result["LastEvaluatedTableName"] = json!(names.last());
            }
            result["TableNames"] = json!(names);
            result
        }
        "DescribeEndpoints" => {
            json!({"Endpoints":[{"Address":ctx.endpoint.trim_start_matches("http://").trim_start_matches("https://"),"CachePeriodInMinutes":1440}]})
        }
        "TagResource" | "UntagResource" | "ListTagsOfResource" => {
            let mut table = load(tx, ctx, required(input, "ResourceArn")?)?;
            match action {
                "TagResource" => {
                    table.tags.extend(tags(&input["Tags"])?);
                    validate_tags(&table.tags)?;
                }
                "UntagResource" => {
                    for key in input["TagKeys"]
                        .as_array()
                        .ok_or_else(|| invalid("TagKeys must be an array"))?
                    {
                        table.tags.remove(
                            key.as_str()
                                .ok_or_else(|| invalid("Tag key must be a string"))?,
                        );
                    }
                }
                _ => {}
            }
            tx.execute(
                "UPDATE dynamodb_tables SET tags=?1 WHERE id=?2",
                params![Value::Object(table.tags.clone()).to_string(), table.id],
            )?;
            if action == "ListTagsOfResource" {
                json!({"Tags":table.tags.iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()})
            } else {
                json!({})
            }
        }
        "BatchGetItem" | "BatchWriteItem" => batch(tx, ctx, action, input)?,
        _ => {
            let mut table = load(tx, ctx, required(input, "TableName")?)?;
            if action != "DescribeTable" { table.available()?; }
            match action {
                "DescribeTable" => json!({"Table":describe(tx,&table)?}),
                "DescribeTableReplicaAutoScaling" | "UpdateTableReplicaAutoScaling" => replica_scaling::handle(tx,&table,action,input)?,
                "DeleteTable" => {
                    if table.description["DeletionProtectionEnabled"] == true {
                        return Err(Error::new(
                            "ValidationException",
                            "Deletion protection is enabled",
                        ));
                    }
                    let mut description = describe(tx, &table)?;
                    streams::close(tx, &table)?;
                    insights::remove(tx,&table)?;
                    tx.execute("DELETE FROM dynamodb_tables WHERE id=?1", [table.id])?;
                    description["TableStatus"] = json!("DELETING");
                    json!({"TableDescription":description})
                }
                "UpdateTable" => {
                    reject_features(input)?;
                    for field in [
                        "KeySchema",
                        "GlobalSecondaryIndexes",
                        "LocalSecondaryIndexes",
                        "VectorIndexes",
                    ] {
                        if input.get(field).is_some() {
                            return Err(Error::unsupported(field));
                        }
                    }
                    let billing = input["BillingMode"]
                        .as_str()
                        .or_else(|| table.description["BillingModeSummary"]["BillingMode"].as_str())
                        .unwrap_or("PROVISIONED");
                    if billing == "PAY_PER_REQUEST" && input.get("ProvisionedThroughput").is_some()
                    {
                        return Err(invalid(
                            "On-demand tables do not accept provisioned throughput",
                        ));
                    }
                    let provisioned = input
                        .get("ProvisionedThroughput")
                        .unwrap_or(&table.description["ProvisionedThroughput"]);
                    let throughput = throughput(billing, provisioned)?;
                    let mut summary = table.description["BillingModeSummary"].clone();
                    if billing == "PAY_PER_REQUEST" && summary["BillingMode"] != billing {
                        summary["LastUpdateToPayPerRequestDateTime"] = json!(now());
                    }
                    summary["BillingMode"] = json!(billing);
                    table.description["BillingModeSummary"] = summary;
                    table.description["ProvisionedThroughput"] = throughput;
                    for field in ["DeletionProtectionEnabled", "TableClass"] {
                        if let Some(value) = input.get(field) {
                            if field == "DeletionProtectionEnabled" {
                                if !value.is_boolean() {
                                    return Err(invalid(
                                        "DeletionProtectionEnabled must be a boolean",
                                    ));
                                }
                                table.description[field] = value.clone();
                            } else {
                                table.description["TableClassSummary"] = table_class(value)?;
                            }
                        }
                    }
                    vectors::update(&mut table,input)?;
                    indexes::update(&mut table, input)?;
                    vectors::declare(&mut table.description,&json!({}))?;
                    insights::prune(tx,&table)?;
                    streams::configure(tx, ctx, &mut table, input)?;
                    global::update(tx,ctx,&mut table,input)?;
                    save(tx, &table)?;
                    json!({"TableDescription":describe(tx,&table)?})
                }
                "DescribeTimeToLive" | "UpdateTimeToLive" => {
                    ttl::handle(tx, &table, action, input)?
                }
                "DescribeContinuousBackups" | "UpdateContinuousBackups" => {
                    pitr::handle(tx, &table, action, input)?
                }
                "EnableKinesisStreamingDestination" | "DescribeKinesisStreamingDestination" | "UpdateKinesisStreamingDestination" | "DisableKinesisStreamingDestination" => kinesis::handle(tx, &table, action, input)?,
                "SearchVectors" => vectors::search(tx,&table,input)?,
                "Scan" => scan(tx, &table, input)?,
                "Query" => query::handle(tx, &table, input, None)?,
                "UpdateItem" => update::handle(tx, &table, input)?,
                "PutItem" | "GetItem" | "DeleteItem" => item_action(tx, &table, action, input)?,
                _ => return Err(Error::unsupported(action)),
            }
        }
    };
    pitr::finish(tx)?;
    Ok(result)
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn required<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    input[field]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("{field} is required")))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_secs_f64()
}
fn limit(input: &Value, field: &str, default: i64, maximum: i64) -> Result<i64, Error> {
    match input.get(field) {
        None => Ok(default),
        Some(value) => value
            .as_i64()
            .filter(|value| (1..=maximum).contains(value))
            .ok_or_else(|| invalid(format!("{field} must be between 1 and {maximum}"))),
    }
}
fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:dynamodb:{}:{}:table/{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Table, Error> {
    let (account, name) = if name.starts_with("arn:") {
        let short = name.rsplit('/').next().unwrap_or_default();
        let account = resource_account(ctx, name)?;
        if format!("arn:{}:dynamodb:{}:{account}:table/{short}", ctx.partition(), ctx.region) != name {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Table does not exist in this account and region",
            ));
        }
        (account, short)
    } else {
        (ctx.account.as_str(), name)
    };
    let row = db.query_row("SELECT id,description,tags FROM dynamodb_tables WHERE account=?1 AND region=?2 AND name=?3",params![account,ctx.region,name],|row|Ok((row.get::<_,i64>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?))).optional()?.ok_or_else(||Error::new("ResourceNotFoundException","Requested resource not found"))?;
    Ok(Table {
        id: row.0,
        description: serde_json::from_str(&row.1)?,
        tags: serde_json::from_str(&row.2)?,
    })
}
fn save(db: &Connection, table: &Table) -> Result<(), Error> {
    db.execute(
        "UPDATE dynamodb_tables SET description=?1 WHERE id=?2",
        params![table.description.to_string(), table.id],
    )?;
    Ok(())
}
fn describe(db: &Connection, table: &Table) -> Result<Value, Error> {
    let (count, size): (i64, i64) = db.query_row(
        "SELECT COUNT(*),COALESCE(SUM(size),0) FROM dynamodb_items WHERE table_id=?1",
        [table.id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let mut value = table.description.clone();
    global::describe(db,table,&mut value)?;
    vectors::describe(db,table,&mut value)?;
    value["ItemCount"] = json!(count);
    value["TableSizeBytes"] = json!(size);
    for collection in ["GlobalSecondaryIndexes", "LocalSecondaryIndexes"] {
        if let Some(indexes) = value[collection].as_array_mut() {
            for index in indexes {
                let mut count = 0;
                let mut size = 0;
                let mut statement =
                    db.prepare("SELECT item FROM dynamodb_items WHERE table_id=?1")?;
                for item in statement.query_map([table.id], |row| row.get::<_, String>(0))? {
                    let item: Value = serde_json::from_str(&item?)?;
                    if let Some(mut projected) = indexes::projected(table, index, &item) {
                        count += 1;
                        size += values::item(&mut projected)?;
                    }
                }
                index["ItemCount"] = json!(count);
                index["IndexSizeBytes"] = json!(size);
            }
        }
    }

    let on_demand = value["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST";
    value["WarmThroughput"] = json!({
        "ReadUnitsPerSecond": if on_demand { json!(12000) } else { value["ProvisionedThroughput"]["ReadCapacityUnits"].clone() },
        "WriteUnitsPerSecond": if on_demand { json!(4000) } else { value["ProvisionedThroughput"]["WriteCapacityUnits"].clone() },
        "Status": "ACTIVE"
    });
    Ok(value)
}
fn reject_features(input: &Value) -> Result<(), Error> {
    for field in ["SSESpecification", "OnDemandThroughput", "WarmThroughput", "MultiRegionConsistency", "GlobalTableWitnessUpdates"] {
        let Some(value) = input.get(field) else {
            continue;
        };
        if value.is_null() || value.as_array().is_some_and(Vec::is_empty) {
            continue;
        }
        if field == "SSESpecification" && value["Enabled"] == false {
            continue;
        }
        return Err(Error::unsupported(field));
    }
    Ok(())
}
fn throughput(billing: &str, input: &Value) -> Result<Value, Error> {
    match billing {
        "PAY_PER_REQUEST" => {
            Ok(json!({"ReadCapacityUnits":0,"WriteCapacityUnits":0,"NumberOfDecreasesToday":0}))
        }
        "PROVISIONED" => Ok(
            json!({"ReadCapacityUnits":limit(input,"ReadCapacityUnits",0,i64::MAX).and_then(|value|if value>0 {Ok(value)}else{Err(invalid("ReadCapacityUnits is required"))})?,"WriteCapacityUnits":limit(input,"WriteCapacityUnits",0,i64::MAX).and_then(|value|if value>0 {Ok(value)}else{Err(invalid("WriteCapacityUnits is required"))})?,"NumberOfDecreasesToday":0}),
        ),
        _ => Err(invalid("Invalid BillingMode")),
    }
}
fn table_class(value: &Value) -> Result<Value, Error> {
    if !matches!(
        value.as_str(),
        Some("STANDARD" | "STANDARD_INFREQUENT_ACCESS")
    ) {
        return Err(invalid("Invalid TableClass"));
    }
    Ok(json!({"TableClass":value,"LastUpdateDateTime":now()}))
}
fn tags(input: &Value) -> Result<Map<String, Value>, Error> {
    if input.is_null() {
        return Ok(Map::new());
    }
    let mut tags = Map::new();
    for tag in input
        .as_array()
        .ok_or_else(|| invalid("Tags must be an array"))?
    {
        let key = required(tag, "Key")?;
        let value = tag["Value"]
            .as_str()
            .ok_or_else(|| invalid("Tag Value must be a string"))?;
        tags.insert(key.into(), json!(value));
    }
    validate_tags(&tags)?;
    Ok(tags)
}
fn validate_tags(tags: &Map<String, Value>) -> Result<(), Error> {
    if tags.len() > 50
        || tags.iter().any(|(key, value)| {
            key.is_empty()
                || key.chars().count() > 128
                || key.to_ascii_lowercase().starts_with("aws:")
                || value
                    .as_str()
                    .is_none_or(|value| value.chars().count() > 256)
        })
    {
        return Err(invalid("Invalid table tags"));
    }
    Ok(())
}
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "TableName")?;
    if !(3..=255).contains(&name.len())
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(invalid("Invalid TableName"));
    }
    reject_features(input)?;
    let keys = &input["KeySchema"];
    indexes::schema(keys)?;
    let definitions = &input["AttributeDefinitions"];
    let billing = input["BillingMode"].as_str().unwrap_or("PROVISIONED");
    if billing == "PAY_PER_REQUEST" && input.get("ProvisionedThroughput").is_some() {
        return Err(invalid(
            "On-demand tables do not accept provisioned throughput",
        ));
    }
    let throughput = throughput(billing, &input["ProvisionedThroughput"])?;
    let tags = tags(&input["Tags"])?;
    let protected = input
        .get("DeletionProtectionEnabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut description = json!({"TableName":name,"TableArn":arn(ctx,name),"TableId":uuid::Uuid::new_v4().to_string(),"TableStatus":"ACTIVE","CreationDateTime":now(),"AttributeDefinitions":definitions,"KeySchema":keys,"ProvisionedThroughput":throughput,"BillingModeSummary":{"BillingMode":billing},"DeletionProtectionEnabled":protected,"TableClassSummary":table_class(input.get("TableClass").unwrap_or(&json!("STANDARD")))?});
    vectors::declare(&mut description,input)?;
    indexes::declare(&mut description, input, false)?;
    vectors::declare(&mut description,&json!({}))?;
    match load(db, ctx, name) {
        Ok(_) => return Err(Error::new("ResourceInUseException", "Table already exists")),
        Err(error) if error.code == "ResourceNotFoundException" => {}
        Err(error) => return Err(error),
    }
    db.execute(
        "INSERT INTO dynamodb_tables(account,region,name,description,tags) VALUES(?1,?2,?3,?4,?5)",
        params![
            ctx.account,
            ctx.region,
            name,
            description.to_string(),
            Value::Object(tags).to_string()
        ],
    )?;
    let mut table = load(db, ctx, name)?;
    streams::configure(db, ctx, &mut table, input)?;
    save(db, &table)?;
    if let Some(document) = input.get("ResourcePolicy") {
        policy::handle(db, ctx, "PutResourcePolicy", &json!({"ResourceArn":table.description["TableArn"],"Policy":document}))?;
    }
    Ok(json!({"TableDescription":describe(db,&table)?}))
}

pub(crate) fn resource_account<'a>(ctx: &Context, resource: &'a str) -> Result<&'a str, Error> {
    let prefix = format!("arn:{}:dynamodb:{}:", ctx.partition(), ctx.region);
    resource.strip_prefix(&prefix).and_then(|rest| rest.split_once(':'))
        .map(|(account, _)| account)
        .filter(|account| account.len() == 12 && account.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| Error::new("ResourceNotFoundException", "Resource does not exist in this partition and region"))
}

fn key(table: &Table, item: &Value, exact: bool) -> Result<String, Error> {
    let item = item
        .as_object()
        .ok_or_else(|| invalid("Key must be an attribute map"))?;
    let schema = table.description["KeySchema"]
        .as_array()
        .expect("validated key schema");
    if exact && item.len() != schema.len() {
        return Err(invalid("The provided key does not match the schema"));
    }
    let mut key = Map::new();
    for field in schema {
        let name = field["AttributeName"].as_str().expect("key name");
        let expected = table.description["AttributeDefinitions"]
            .as_array()
            .expect("definitions")
            .iter()
            .find(|definition| definition["AttributeName"] == name)
            .expect("key definition")["AttributeType"]
            .as_str()
            .expect("key type");
        let value = item
            .get(name)
            .ok_or_else(|| invalid(format!("Missing key attribute {name}")))?;
        let maximum = if field["KeyType"] == "HASH" {
            2048
        } else {
            1024
        };
        values::key_attribute(value, expected, maximum)?;
        key.insert(name.into(), value.clone());
    }
    Ok(Value::Object(key).to_string())
}
fn stored(db: &Connection, table: &Table, key: &str) -> Result<Option<Value>, Error> {
    let value: Option<String> = db
        .query_row(
            "SELECT item FROM dynamodb_items WHERE table_id=?1 AND key=?2",
            params![table.id, key],
            |row| row.get(0),
        )
        .optional()?;
    value
        .map(|value| serde_json::from_str(&value).map_err(Error::from))
        .transpose()
}
fn condition(input: &Value, existing: Option<&Value>) -> Result<(), Error> {
    let failure_values = match input.get("ReturnValuesOnConditionCheckFailure") {
        Some(value) => value
            .as_str()
            .ok_or_else(|| invalid("Invalid ReturnValuesOnConditionCheckFailure"))?,
        None => "NONE",
    };
    if !matches!(failure_values, "NONE" | "ALL_OLD") {
        return Err(invalid("Invalid ReturnValuesOnConditionCheckFailure"));
    }
    let condition = match expressions::parse(input, "ConditionExpression")? {
        Some(condition) => Some(condition),
        None => legacy::conditions(input, "Expected")?,
    };
    if let Some(condition) = condition
        && !condition.evaluate(existing.unwrap_or(&Value::Null))
    {
        let mut error = Error::new(
            "ConditionalCheckFailedException",
            "The conditional request failed",
        );
        if failure_values == "ALL_OLD"
            && let Some(existing) = existing
        {
            error.details.insert("Item".into(), existing.clone());
        }
        return Err(error);
    }
    Ok(())
}
fn projection_attributes(input: &Value) -> Result<Option<BTreeSet<String>>, Error> {
    Ok(expressions::projection_paths(input)?.map(|paths| {
        paths
            .into_iter()
            .map(|path| {
                let expressions::Part::Name(name) = path.into_iter().next().expect("nonempty path")
                else {
                    unreachable!("root attribute name")
                };
                name
            })
            .collect()
    }))
}
fn projection(input: &Value, item: Value) -> Result<Value, Error> {
    Ok(match expressions::projection_paths(input)? {
        Some(paths) => expressions::project(&item, &paths),
        None => item,
    })
}

fn item_action(
    db: &Connection,
    table: &Table,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    table.available()?;
    let mut value = input[if action == "PutItem" { "Item" } else { "Key" }].clone();
    let size = values::item(&mut value)?;
    let key = key(table, &value, action != "PutItem")?;
    let mut old = stored(db, table, &key)?;
    let old_size = old.as_mut().map(values::item).transpose()?.unwrap_or(0);
    let return_values = input["ReturnValues"].as_str().unwrap_or("NONE");
    if !matches!(return_values, "NONE" | "ALL_OLD") {
        return Err(invalid("Invalid ReturnValues"));
    }
    let capacity = input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE");
    if !matches!(capacity, "NONE" | "TOTAL" | "INDEXES") {
        return Err(invalid("Invalid ReturnConsumedCapacity"));
    }
    let mut result = json!({});
    if action == "GetItem" {
        projection(input, json!({}))?;
        if let Some(old) = &old {
            result["Item"] = projection(input, old.clone())?;
        }
    } else {
        condition(input, old.as_ref())?;
        if return_values == "ALL_OLD"
            && let Some(old) = &old
        {
            result["Attributes"] = old.clone();
        }
        if action == "PutItem" {
            indexes::validate_item(table, &value)?;
            streams::emit(db, table, &key, old.as_ref(), Some(&value), false)?;
            db.execute("INSERT INTO dynamodb_items(table_id,key,item,size) VALUES(?1,?2,?3,?4) ON CONFLICT(table_id,key) DO UPDATE SET item=excluded.item,size=excluded.size",params![table.id,key,value.to_string(),size as i64])?;
        } else {
            streams::emit(db, table, &key, old.as_ref(), None, false)?;
            db.execute(
                "DELETE FROM dynamodb_items WHERE table_id=?1 AND key=?2",
                params![table.id, key],
            )?;
        }
    }
    if action=="GetItem" {replica_scaling::observe(db,table,"","read",(old_size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5})?;insights::read(db,table,"",&value,(old_size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5})?;}
    else if action=="DeleteItem" && old.is_none(){insights::read(db,table,"",&value,3.0)?;}
    else {insights::write(db,table,old.as_ref(),if action=="PutItem"{Some(&value)}else{None},(size.max(old_size) as f64/1024.0).ceil().max(1.0))?;}
    if capacity != "NONE" {
        result["ConsumedCapacity"] = json!({"TableName":table.description["TableName"],"CapacityUnits":if action=="GetItem"{(old_size as f64/4096.0).ceil().max(1.0) * if input["ConsistentRead"]==true{1.0}else{0.5}}else{(size.max(old_size) as f64/1024.0).ceil().max(1.0)}});
    }
    Ok(result)
}
fn batch(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let requests = input["RequestItems"]
        .as_object()
        .filter(|requests| !requests.is_empty())
        .ok_or_else(|| invalid("RequestItems must be a nonempty map"))?;
    if action == "BatchGetItem"
        && requests
            .values()
            .any(|request| request.get("AttributesToGet").is_some())
        && requests
            .values()
            .any(|request| request.get("ProjectionExpression").is_some())
    {
        return Err(invalid(
            "Cannot combine expression and legacy projections in a batch",
        ));
    }
    let capacity = input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE");
    if !matches!(capacity, "NONE" | "TOTAL" | "INDEXES") {
        return Err(invalid("Invalid ReturnConsumedCapacity"));
    }
    let mut count = 0;
    let mut seen = BTreeSet::new();
    let mut responses = Map::new();
    let mut unprocessed = Map::new();
    let mut consumed = Vec::new();
    let mut response_size = 0;
    let mut lookup =
        db.prepare("SELECT item,size FROM dynamodb_items WHERE table_id=?1 AND key=?2")?;
    for (name, request) in requests {
        let table = load(db, ctx, name)?;
        table.available()?;
        let entries = if action == "BatchGetItem" {
            request["Keys"].as_array()
        } else {
            request.as_array()
        }
        .filter(|entries| !entries.is_empty())
        .ok_or_else(|| invalid("Batch entries must be a nonempty array"))?;
        let mut items = Vec::new();
        let mut pending = Vec::new();
        let mut units = 0.0;
        let paths = if action == "BatchGetItem" {
            expressions::validate_bindings(request, &["ProjectionExpression"])?;
            expressions::projection_paths(request)?
        } else {
            None
        };
        let hash = table.description["KeySchema"]
            .as_array()
            .expect("schema")
            .iter()
            .find(|field| field["KeyType"] == "HASH")
            .expect("HASH")["AttributeName"]
            .as_str()
            .expect("name");
        let mut partition_sizes = BTreeMap::new();
        for entry in entries {
            count += 1;
            if count > if action == "BatchGetItem" { 100 } else { 25 } {
                return Err(invalid("Batch item limit exceeded"));
            }
            let (operation, mut arguments) = if action == "BatchGetItem" {
                ("GetItem", json!({"Key":entry}))
            } else {
                let map = entry
                    .as_object()
                    .filter(|map| map.len() == 1)
                    .ok_or_else(|| invalid("Each batch entry requires one operation"))?;
                if let Some(value) = map.get("PutRequest") {
                    ("PutItem", value.clone())
                } else if let Some(value) = map.get("DeleteRequest") {
                    ("DeleteItem", value.clone())
                } else {
                    return Err(invalid("Invalid batch operation"));
                }
            };
            let field = if operation == "PutItem" {
                "Item"
            } else {
                "Key"
            };
            values::item(&mut arguments[field])?;
            let key = key(&table, &arguments[field], operation != "PutItem")?;
            if !seen.insert((table.id, key.clone())) {
                return Err(invalid("Duplicate item keys in batch"));
            }
            if action == "BatchGetItem" {
                let mut rows = lookup.query(params![table.id, key])?;
                let row = rows.next()?;
                let size: i64 = row.map(|r| r.get(1)).transpose()?.unwrap_or(0);
                let partition_size = partition_sizes
                    .entry(arguments["Key"][hash].to_string())
                    .or_insert(0);
                if response_size + size > 16 * 1024 * 1024 || *partition_size + size > 1024 * 1024 {
                    pending.push(entry.clone());
                    continue;
                }
                response_size += size;
                *partition_size += size;
                let charge = (size as f64 / 4096.0).ceil().max(1.0)
                    * if request["ConsistentRead"] == true {
                        1.0
                    } else {
                        0.5
                    };
                units += charge;
                if let Some(row) = row {
                    let item: Value = serde_json::from_str(
                        row.get_ref(0)?
                            .as_str()
                            .map_err(|_| Error::internal("Invalid stored item"))?,
                    )?;
                    items.push(match &paths {
                        Some(paths) => expressions::project(&item, paths),
                        None => item,
                    });
                }
                replica_scaling::observe(db, &table, "", "read", charge)?;
                insights::read(db, &table, "", &arguments["Key"], charge)?;
            } else {
                item_action(db, &table, operation, &arguments)?;
            }
        }
        if action == "BatchGetItem" {
            responses.insert(name.into(), Value::Array(items));
            if !pending.is_empty() {
                let mut request = request.clone();
                request["Keys"] = Value::Array(pending);
                unprocessed.insert(name.into(), request);
            }
            if capacity != "NONE" {
                let mut charge = json!({"TableName":table.description["TableName"],"CapacityUnits":units,"ReadCapacityUnits":units});
                if capacity == "INDEXES" {
                    charge["Table"] = json!({"CapacityUnits":units,"ReadCapacityUnits":units});
                }
                consumed.push(charge);
            }
        }
    }
    if action == "BatchGetItem" {
        let mut result = json!({});
        result["Responses"] = Value::Object(responses);
        result["UnprocessedKeys"] = Value::Object(unprocessed);
        if capacity != "NONE" {
            result["ConsumedCapacity"] = json!(consumed);
        }
        Ok(result)
    } else {
        Ok(json!({"UnprocessedItems":{}}))
    }
}

fn scan(db: &Connection, table: &Table, input: &Value) -> Result<Value, Error> {
    if input.get("IndexName").is_some() {
        return indexes::scan(db, table, input);
    }
    for field in ["IndexName", "Segment", "TotalSegments"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(field));
        }
    }
    let select = input["Select"].as_str().unwrap_or(
        if input.get("ProjectionExpression").is_some() || input.get("AttributesToGet").is_some() {
            "SPECIFIC_ATTRIBUTES"
        } else {
            "ALL_ATTRIBUTES"
        },
    );
    if !matches!(select, "ALL_ATTRIBUTES" | "SPECIFIC_ATTRIBUTES" | "COUNT")
        || (select != "SPECIFIC_ATTRIBUTES"
            && (input.get("ProjectionExpression").is_some()
                || input.get("AttributesToGet").is_some()))
    {
        return Err(invalid("Invalid Select and projection combination"));
    }
    projection(input, json!({}))?;
    let filter =
        expressions::parse(input, "FilterExpression")?.or(legacy::conditions(input, "ScanFilter")?);
    let limit = limit(input, "Limit", i64::MAX, i64::MAX)?;
    let start = if let Some(start) = input.get("ExclusiveStartKey") {
        let mut start = start.clone();
        values::item(&mut start)?;
        key(table, &start, true)?
    } else {
        String::new()
    };
    let mut statement = db.prepare(
        "SELECT key,item,size FROM dynamodb_items WHERE table_id=?1 AND key>?2 ORDER BY key",
    )?;
    let mut rows = statement.query(params![table.id, start])?;
    let mut items = Vec::new();
    let mut count = 0;
    let mut matched = 0;
    let mut size = 0;
    let mut last = None;
    let mut result = json!({});
    while let Some(row) = rows.next()? {
        let item_size: i64 = row.get(2)?;
        if count == limit || (count > 0 && size + item_size > 1048576) {
            result["LastEvaluatedKey"] = last.expect("evaluated item");
            break;
        }
        let item: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        size += item_size;
        count += 1;
        last = Some(serde_json::from_str::<Value>(&row.get::<_, String>(0)?)?);
        if filter.as_ref().is_none_or(|filter| filter.evaluate(&item)) {
            matched += 1;
            if select != "COUNT" {
                items.push(projection(input, item)?);
            }
        }
    }
    result["Count"] = json!(matched);
    result["ScannedCount"] = json!(count);
    if select != "COUNT" {
        result["Items"] = json!(items);
    }
    replica_scaling::observe(db,table,"","read",(size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5})?;
    match input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE") {
        "NONE" => {}
        "TOTAL" | "INDEXES" => {
            result["ConsumedCapacity"] = json!({"TableName":table.description["TableName"],"CapacityUnits":(size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5}})
        }
        _ => return Err(invalid("Invalid ReturnConsumedCapacity")),
    }
    Ok(result)
}
