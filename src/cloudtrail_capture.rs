//! Durable handoff of local API activity to the selected CloudTrail owner.
use crate::{Context, Error, Store, discovery::Discovery};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

/// Select the owner once. Removing discovery or changing compiled modules does not retarget history.
pub fn configure(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let db = store.lock()?;
    if owner(&db)?.is_some() {
        return Ok(());
    }
    let owner = if cfg!(feature = "cloudtrail") {
        "local"
    } else if services.is_some_and(|s| s.endpoint("cloudtrail").is_ok()) {
        "remote"
    } else {
        return Ok(());
    };
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudtrail_capture_owner(id INTEGER PRIMARY KEY CHECK(id=1),owner TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS cloudtrail_capture_pending(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL);")?;
    db.execute(
        "INSERT OR IGNORE INTO cloudtrail_capture_owner(id,owner) VALUES(1,?1)",
        [owner],
    )?;
    Ok(())
}

#[cfg(feature = "kms")]
pub(crate) fn enabled(store: &Store) -> Result<bool, Error> {
    configure(store, None)?;
    Ok(owner(&*store.lock()?)?.is_some())
}

/// Record the explicitly supplied audit parameters; response fields remain empty.
pub fn record(
    store: &Store,
    ctx: &Context,
    service: &str,
    action: &str,
    read_only: bool,
    resources: Value,
    parameters: Value,
    error: Option<&Error>,
) -> Result<(), Error> {
    capture(
        store,
        ctx,
        &event(
            ctx, service, action, read_only, resources, parameters, error,
        ),
    )
}

pub(crate) fn event(
    ctx: &Context,
    service: &str,
    action: &str,
    read_only: bool,
    resources: Value,
    parameters: Value,
    error: Option<&Error>,
) -> Value {
    let arn = ctx
        .identity
        .as_ref()
        .and_then(|v| v["Arn"].as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account));
    let user = if arn.ends_with(":root") {
        "root"
    } else {
        arn.rsplit('/').next().unwrap_or("root")
    };
    let identity = json!({"type":if arn.contains(":assumed-role/"){"AssumedRole"}else if arn.contains(":user/"){"IAMUser"}else{"Root"},"principalId":ctx.account,"arn":arn,"accountId":ctx.account,"accessKeyId":ctx.access_key,"userName":user});
    let data = !resources.is_null();
    let mut event = json!({"eventVersion":"1.11","eventTime":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"eventSource":format!("{service}.amazonaws.com"),"eventName":action,"awsRegion":ctx.region,"recipientAccountId":ctx.account,"eventType":"AwsApiCall","eventCategory":if data{"Data"}else{"Management"},"managementEvent":!data,"readOnly":read_only,"eventID":uuid::Uuid::new_v4().to_string(),"requestID":crate::request_metadata::id(),"userIdentity":identity,"requestParameters":parameters,"responseElements":Value::Null});
    crate::request_metadata::audit(&mut event);
    if data {
        event["resources"] = resources;
    }
    if let Some(error) = error {
        event["errorCode"] = json!(error.code);
    }
    event
}

pub(crate) fn capture(store: &Store, ctx: &Context, event: &Value) -> Result<(), Error> {
    configure(store, None)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    persist(&tx, ctx, event)?;
    tx.commit()?;
    Ok(())
}

/// Capture alongside a service write when both live in the same database.
pub(crate) fn persist(
    db: &rusqlite::Connection,
    ctx: &Context,
    event: &Value,
) -> Result<(), Error> {
    let owner = owner(db)?;
    let Some(owner) = owner else {
        return Ok(());
    };
    #[cfg(feature = "cloudtrail")]
    if owner == "local" {
        crate::cloudtrail::record_event(db, ctx, event)?;
        return Ok(());
    }
    let _ = owner;
    db.execute(
        "INSERT INTO cloudtrail_capture_pending(id,account,region,document) VALUES(?1,?2,?3,?4)",
        params![
            event["eventID"].as_str(),
            ctx.account,
            ctx.region,
            event.to_string()
        ],
    )?;
    Ok(())
}

#[cfg(feature = "s3")]
pub(crate) fn s3_event(
    ctx: &Context,
    action: &str,
    read_only: bool,
    bucket: &str,
    key: Option<&str>,
    user_agent: &str,
    error: Option<&Error>,
) -> Value {
    let arn = format!("arn:{}:s3:::{bucket}", ctx.partition());
    let mut resources = vec![json!({"type":"AWS::S3::Bucket","ARN":arn,"accountId":ctx.account})];
    if let Some(key) = key {
        resources.push(json!({"type":"AWS::S3::Object","ARN":format!("{arn}/{key}")}));
    }
    let suffix = if ctx.partition() == "aws-cn" {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let mut parameters = json!({"bucketName":bucket,"Host":format!("{bucket}.s3.{suffix}")});
    if let Some(key) = key {
        parameters["key"] = json!(key);
    }
    let mut record = event(
        ctx,
        "s3",
        action,
        read_only,
        json!(resources),
        parameters,
        error,
    );
    record["userAgent"] = json!(user_agent);
    record
}

pub fn management(
    store: &Store,
    ctx: &Context,
    service: &str,
    action: &str,
    error: Option<&Error>,
) -> Result<(), Error> {
    #[cfg(feature = "kms")]
    if service == "kms" {
        return Ok(());
    }
    if (service == "cloudtrail" && action == "LookupEvents")
        || service.starts_with("AwsEmulated")
        || !service.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
    {
        return Ok(());
    }
    // These are data-plane calls, not management history. Their own integrations
    // must supply resource identities before they can enter a trail's data selectors.
    if matches!(
        (service, action),
        (
            "sqs",
            "SendMessage"
                | "SendMessageBatch"
                | "ReceiveMessage"
                | "DeleteMessage"
                | "DeleteMessageBatch"
                | "ChangeMessageVisibility"
                | "ChangeMessageVisibilityBatch"
        ) | (
            "dynamodb",
            "PutItem"
                | "GetItem"
                | "UpdateItem"
                | "DeleteItem"
                | "Query"
                | "Scan"
                | "BatchGetItem"
                | "BatchWriteItem"
                | "TransactGetItems"
                | "TransactWriteItems"
                | "ExecuteStatement"
                | "BatchExecuteStatement"
                | "ExecuteTransaction"
        ) | ("dynamodbstreams", _)
            | (
                "kinesis",
                "PutRecord" | "PutRecords" | "GetRecords" | "GetShardIterator" | "SubscribeToShard"
            )
            | ("firehose", "PutRecord" | "PutRecordBatch")
            | (
                "servicediscovery",
                "DiscoverInstances" | "DiscoverInstancesRevision" | "GetServiceAttributes"
            )
            | ("logs", "PutLogEvents" | "GetLogEvents" | "FilterLogEvents")
    ) {
        return Ok(());
    }
    let source = match service {
        "elbv2" => "elasticloadbalancing",
        "states" => "states",
        "cloudwatch" => "monitoring",
        other => other,
    };
    let read = [
        "Get", "List", "Describe", "Lookup", "Check", "Validate", "BatchGet",
    ]
    .iter()
    .any(|prefix| action.starts_with(prefix));
    record(
        store,
        ctx,
        source,
        action,
        read,
        Value::Null,
        Value::Null,
        error,
    )
}

pub async fn deliver(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    let owner = owner(&*store.lock()?)?;
    let Some(owner) = owner else {
        return Ok(0);
    };
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT id,account,region,document FROM cloudtrail_capture_pending ORDER BY rowid LIMIT 100")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for (id, account, region, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let input = json!({"Events":[serde_json::from_str::<Value>(&raw)?]});
        let response = if owner == "local" {
            #[cfg(feature = "cloudtrail")]
            {
                crate::cloudtrail::ingest(store, &ctx, &input)?
            }
            #[cfg(not(feature = "cloudtrail"))]
            {
                return Ok(delivered);
            }
        } else {
            let Some(services) = services else {
                return Ok(delivered);
            };
            services
                .json(
                    &ctx,
                    "cloudtrail",
                    "AwsEmulatedCloudTrail.RecordEvents",
                    &input,
                )
                .await?
        };
        if response["Accepted"] != 1 {
            return Err(Error::internal("CloudTrail did not acknowledge the event"));
        }
        store
            .lock()?
            .execute("DELETE FROM cloudtrail_capture_pending WHERE id=?1", [id])?;
        delivered += 1;
    }
    Ok(delivered)
}

fn owner(db: &rusqlite::Connection) -> Result<Option<String>, Error> {
    if !db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cloudtrail_capture_owner')", [], |r| r.get::<_,bool>(0))? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT owner FROM cloudtrail_capture_owner WHERE id=1",
            [],
            |r| r.get(0),
        )
        .optional()?)
}
