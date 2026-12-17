//! Bulk puts use the ordinary item writer and checkpoint S3 reports in the same transaction.
use super::*;
#[cfg(feature = "s3")]
use std::io::{BufRead, Seek, SeekFrom, Write};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "StartBulkPutItems" => start(db, ctx, input),
        "ListBulkOperations" => list(db, ctx, input),
        _ => {
            let arn = required(input, "BulkOperationArn")?;
            let raw:Option<String>=db.query_row("SELECT description FROM dynamodb_bulk_operations WHERE arn=?1 AND account=?2 AND region=?3",params![arn,ctx.account,ctx.region],|r|r.get(0)).optional()?;
            let mut doc: Value = serde_json::from_str(&raw.ok_or_else(|| {
                Error::new("ResourceNotFoundException", "Bulk operation not found")
            })?)?;
            if action == "CancelBulkOperation" {
                if doc["BulkOperationStatus"] == "IN_PROGRESS" {
                    doc["BulkOperationStatus"] = json!("CANCELLING");
                    db.execute("UPDATE dynamodb_bulk_operations SET description=?2,status='CANCELLING',next_attempt=0 WHERE arn=?1",params![arn,doc.to_string()])?;
                }
                Ok(json!({"BulkOperationArn":arn,"BulkOperationStatus":doc["BulkOperationStatus"]}))
            } else {
                Ok(json!({"BulkOperationDescription":doc}))
            }
        }
    }
}
#[cfg(not(feature = "s3"))]
fn start(_: &Connection, _: &Context, _: &Value) -> Result<Value, Error> {
    Err(Error::unsupported("Bulk puts require native S3"))
}
#[cfg(feature = "s3")]
fn start(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut request = input.clone();
    let token = match input.get("ClientToken") {
        Some(v) => v
            .as_str()
            .filter(|s| !s.is_empty() && !s.contains(['$', '\\']))
            .ok_or_else(|| invalid("Invalid ClientToken"))?
            .to_owned(),
        None => uuid::Uuid::new_v4().to_string(),
    };
    request
        .as_object_mut()
        .ok_or_else(|| invalid("Expected object"))?
        .remove("ClientToken");
    if request.get("PerformanceTier").is_none() {
        request["PerformanceTier"] = json!("STANDARD");
    }
    for field in ["InputS3Configuration", "OutputS3Configuration"] {
        let config = request
            .get_mut(field)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| invalid(format!("{field} must be an object")))?;
        config.entry("S3KeyPrefix").or_insert(json!(""));
        config.entry("S3BucketOwner").or_insert(json!(ctx.account));
    }
    request["InputS3Configuration"]
        .as_object_mut()
        .unwrap()
        .entry("InputCompressionType")
        .or_insert(json!("NONE"));
    let prior:Option<(String,String)>=db.query_row("SELECT request,description FROM dynamodb_bulk_operations WHERE account=?1 AND region=?2 AND token=?3 AND created>?4 ORDER BY id DESC LIMIT 1",params![ctx.account,ctx.region,token,pitr::time()-28800.0],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((old, doc)) = prior {
        if serde_json::from_str::<Value>(&old)? != request {
            return Err(Error::new(
                "IdempotentParameterMismatchException",
                "ClientToken was used with different parameters",
            ));
        }
        return Ok(json!({"BulkOperationDescription":serde_json::from_str::<Value>(&doc)?}));
    }
    for field in ["InputS3Configuration", "OutputS3Configuration"] {
        let config = &request[field];
        let bucket = required(config, "S3Bucket")?;
        if !(3..=63).contains(&bucket.len()) || bucket.contains('/') {
            return Err(invalid("Invalid S3Bucket"));
        }
        if config["S3KeyPrefix"]
            .as_str()
            .is_none_or(|v| v.len() > 1024)
        {
            return Err(invalid("Invalid S3KeyPrefix"));
        }
        if config["S3BucketOwner"]
            .as_str()
            .is_none_or(|v| v.len() != 12 || !v.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(invalid("Invalid S3BucketOwner"));
        }
    }
    if request["InputS3Configuration"]["InputFormat"] == "ION" {
        return Err(Error::unsupported("DynamoDB ION bulk input"));
    }
    if request["InputS3Configuration"]["InputFormat"] != "DYNAMODB_JSON" {
        return Err(invalid("Invalid InputFormat"));
    }
    if !matches!(
        request["InputS3Configuration"]["InputCompressionType"].as_str(),
        Some("NONE" | "GZIP" | "ZSTD")
    ) {
        return Err(invalid("Invalid InputCompressionType"));
    }
    if !matches!(
        request["PerformanceTier"].as_str(),
        Some("STANDARD" | "ACCELERATED")
    ) {
        return Err(invalid("Invalid PerformanceTier"));
    }
    if request
        .get("MaxWriteRequestUnits")
        .is_some_and(|v| v.as_u64().is_none_or(|v| v < 1024 || v > i64::MAX as u64))
    {
        return Err(invalid("MaxWriteRequestUnits must be at least 1024"));
    }
    let output = &request["OutputS3Configuration"];
    let types = output["OutputType"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 2)
        .ok_or_else(|| invalid("OutputType requires ERROR and/or CONDITION_CHECK_FAILURE"))?;
    if types
        .iter()
        .any(|v| !matches!(v.as_str(), Some("ERROR" | "CONDITION_CHECK_FAILURE")))
        || types.len() == 2 && types[0] == types[1]
    {
        return Err(invalid("Invalid OutputType"));
    }
    match output["S3SseAlgorithm"].as_str() {
        None if output.get("S3SseKmsKeyId").is_none() => {}
        Some("AES256") if output.get("S3SseKmsKeyId").is_none() => {}
        Some("KMS") => return Err(Error::unsupported("Bulk output explicit KMS encryption")),
        _ => return Err(invalid("Invalid S3 output encryption configuration")),
    }
    let table = load(db, ctx, required(&request, "TableName")?)?;
    table.available()?;
    if table.description["GlobalSecondaryIndexes"]
        .as_array()
        .is_some_and(|v| v.iter().any(|i| i["IndexStatus"] != "ACTIVE"))
    {
        return Err(Error::new(
            "ResourceInUseException",
            "Table index update is in progress",
        ));
    }
    let table_arn = required(&table.description, "TableArn")?;
    if db.query_row("SELECT EXISTS(SELECT 1 FROM dynamodb_bulk_operations WHERE table_arn=?1 AND status IN ('IN_PROGRESS','CANCELLING'))",[table_arn],|r|r.get::<_,bool>(0))?{return Err(Error::new("ResourceInUseException","A bulk operation is already in progress on the table"));}
    let at = pitr::time();
    let arn = format!(
        "arn:{}:dynamodb:{}:{}:bulk-operation/{}-{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        (at * 1000.0) as i64,
        uuid::Uuid::new_v4().simple()
    );
    let mut doc = json!({"BulkOperationArn":arn,"BulkOperationStatus":"IN_PROGRESS","TableDetails":[{"TableName":table_arn,"TableId":table.description["TableId"]}],"ClientToken":token,"InputS3Configuration":request["InputS3Configuration"],"OutputS3Configuration":output,"StartTime":at,"ProcessedItemCount":0,"ProcessedInputBytes":0,"FailedItemCount":0,"PerformanceTier":request["PerformanceTier"],"BulkOperationUsage":[{"TableName":table_arn,"BulkPutBytes":0,"Table":{"BulkPutBytes":0}}]});
    if let Some(rate) = request.get("MaxWriteRequestUnits") {
        doc["MaxWriteRequestUnits"] = rate.clone();
    }
    db.execute("INSERT INTO dynamodb_bulk_operations(account,region,arn,table_arn,created,token,request,description) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,arn,table_arn,at,token,request.to_string(),doc.to_string()])?;
    Ok(json!({"BulkOperationDescription":doc}))
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let count = limit(input, "MaxResults", 10, 25)?;
    let scope = json!([ctx.account, ctx.region]);
    let before = if let Some(token) = input.get("NextToken") {
        let token = token
            .as_str()
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 1024
                    && s.len() % 16 == 0
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or_else(|| invalid("Invalid NextToken"))?;
        let mut bytes = (0..token.len())
            .step_by(2)
            .map(|i| {
                u8::from_str_radix(&token[i..i + 2], 16).map_err(|_| invalid("Invalid NextToken"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        while bytes.last() == Some(&0) {
            bytes.pop();
        }
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid NextToken"))?;
        if value["scope"] != scope {
            return Err(invalid("Invalid NextToken"));
        }
        value["before"]
            .as_i64()
            .filter(|v| *v > 0)
            .ok_or_else(|| invalid("Invalid NextToken"))?
    } else {
        i64::MAX
    };
    let mut stmt=db.prepare("SELECT id,description FROM dynamodb_bulk_operations WHERE account=?1 AND region=?2 AND id<?3 AND created>?4 ORDER BY id DESC LIMIT ?5")?;
    let mut rows = stmt
        .query_map(
            params![
                ctx.account,
                ctx.region,
                before,
                pitr::time() - 90.0 * 86400.0,
                count + 1
            ],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > count as usize;
    rows.truncate(count as usize);
    let last = rows.last().map(|v| v.0);
    let summaries = rows
        .into_iter()
        .map(|(_, raw)| {
            let doc: Value = serde_json::from_str(&raw)?;
            Ok(Value::Object(
                [
                    "BulkOperationArn",
                    "BulkOperationStatus",
                    "StartTime",
                    "EndTime",
                ]
                .into_iter()
                .filter_map(|key| doc.get(key).map(|v| (key.into(), v.clone())))
                .collect(),
            ))
        })
        .collect::<Result<Vec<_>, serde_json::Error>>()?;
    let mut result = json!({"BulkOperationsSummaryList":summaries});
    if more {
        let mut token = json!({"scope":scope,"before":last})
            .to_string()
            .bytes()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        token.extend(std::iter::repeat_n('0', (16 - token.len() % 16) % 16));
        result["NextToken"] = json!(token);
    }
    Ok(result)
}

/// Advance a bounded native bulk batch. The CLI calls this alongside imports.
pub fn bulk_pending(store: &Store) -> Result<(), Error> {
    #[cfg(feature = "s3")]
    {
        let started = std::time::Instant::now();
        let mut failure = None;
        'rounds: for _ in 0..32 {
            let ids = {
                let db = store.lock()?;
                let mut q=db.prepare("SELECT id FROM dynamodb_bulk_operations WHERE status IN ('IN_PROGRESS','CANCELLING') AND next_attempt<=?1 ORDER BY next_attempt,id LIMIT 64")?;
                q.query_map([pitr::time()], |r| r.get::<_, i64>(0))?
                    .collect::<Result<Vec<_>, _>>()?
            };
            if ids.is_empty() {
                break;
            }
            for id in ids {
                if let Err(error) = step(store, id) {
                    store.lock()?.execute(
                        "UPDATE dynamodb_bulk_operations SET next_attempt=?2 WHERE id=?1",
                        params![id, pitr::time() + 1.0],
                    )?;
                    failure = Some(error);
                }
                if started.elapsed() >= std::time::Duration::from_millis(100) {
                    break 'rounds;
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
    }
    #[cfg(not(feature = "s3"))]
    let _ = store;
    Ok(())
}
#[cfg(feature = "s3")]
fn checkpoint(db: &Connection, id: i64, doc: &Value, delay: f64) -> Result<(), Error> {
    db.execute(
        "UPDATE dynamodb_bulk_operations SET description=?2,status=?3,next_attempt=?4 WHERE id=?1",
        params![
            id,
            doc.to_string(),
            required(doc, "BulkOperationStatus")?,
            pitr::time() + delay
        ],
    )?;
    Ok(())
}
#[cfg(feature = "s3")]
fn output(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    path: &str,
    body: &[u8],
    gzip: bool,
) -> Result<(), Error> {
    let config = &doc["OutputS3Configuration"];
    if config["S3BucketOwner"] != ctx.account {
        return Err(Error::new(
            "S3AccessDenied",
            "Output S3BucketOwner does not match",
        ));
    }
    let operation = required(doc, "BulkOperationArn")?
        .rsplit('/')
        .next()
        .unwrap();
    let prefix = config["S3KeyPrefix"]
        .as_str()
        .unwrap_or("")
        .trim_end_matches('/');
    let key = format!(
        "{}{prefix_sep}AWSDynamoDB/BulkOperation/{}:{operation}/{path}",
        prefix,
        ctx.account,
        prefix_sep = if prefix.is_empty() { "" } else { "/" }
    );
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "content-type",
        axum::http::HeaderValue::from_static("application/json"),
    );
    if config["S3SseAlgorithm"] == "AES256" {
        headers.insert(
            "x-amz-server-side-encryption",
            axum::http::HeaderValue::from_static("AES256"),
        );
    }
    let compressed;
    let body = if gzip {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder
            .write_all(body)
            .map_err(|e| Error::internal(e.to_string()))?;
        compressed = encoder
            .finish()
            .map_err(|e| Error::internal(e.to_string()))?;
        &compressed
    } else {
        body
    };
    crate::s3::put_delivery_object_with_headers(
        db,
        ctx,
        required(config, "S3Bucket")?,
        &key,
        body,
        &headers,
        None,
    )
}
#[cfg(feature = "s3")]
fn finish(db: &Connection, ctx: &Context, id: i64, doc: &mut Value) -> Result<(), Error> {
    let mut manifest = Vec::new();
    let mut stmt=db.prepare("SELECT key,etag,records,status FROM dynamodb_bulk_objects WHERE operation=?1 ORDER BY position")?;
    for row in stmt.query_map([id], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
            r.get::<_, String>(3)?,
        ))
    })? {
        let (key, etag, records, status) = row?;
        let ranges = if records == 0 {
            json!([])
        } else {
            json!([[0, records - 1]])
        };
        let row = json!({"inputSourceArn":format!("arn:{}:s3:::{}/{}",ctx.partition(),required(&doc["InputS3Configuration"],"S3Bucket")?,key),"fileProcessingStatus":status,"processedRanges":ranges,"etag":etag.trim_matches('"')});
        manifest.extend_from_slice(row.to_string().as_bytes());
        manifest.push(b'\n');
    }
    match output(db, ctx, doc, "manifest-files.json", &manifest, false) {
        Ok(()) => {}
        Err(e) if e.status.is_server_error() && e.code != "NotImplemented" => return Err(e),
        Err(e) => {
            doc["BulkOperationStatus"] = json!("FAILED");
            doc["FailureCode"] = json!("S3AccessDenied");
            doc["FailureMessage"] = json!(format!("Manifest is not available. {}", e.message));
        }
    }
    doc["EndTime"] = json!(pitr::time());
    db.execute(
        "UPDATE dynamodb_bulk_objects SET body=NULL WHERE operation=?1",
        [id],
    )?;
    checkpoint(db, id, doc, 0.0)
}
#[cfg(feature = "s3")]
fn fail(doc: &mut Value, code: &str, message: &str) {
    doc["BulkOperationStatus"] = json!("FAILED");
    doc["FailureCode"] = json!(code);
    doc["FailureMessage"] = json!(message);
}

#[cfg(feature = "s3")]
#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Record {
    item: Value,
    condition_expression: Option<String>,
    expression_attribute_names: Option<Map<String, Value>>,
    expression_attribute_values: Option<Map<String, Value>>,
}
#[cfg(feature = "s3")]
fn record(bytes: &[u8]) -> Result<Value, Error> {
    let record: Record = serde_json::from_slice(bytes).map_err(|e| invalid(e.to_string()))?;
    let mut item = record.item;
    // Invalid typed values stop the object; key/size/index errors stop only this record.
    for value in item
        .as_object_mut()
        .ok_or_else(|| invalid("Item must be an attribute map"))?
        .values_mut()
    {
        values::attribute(value, 0)?;
    }
    let mut request = json!({"Item":item,"ReturnValuesOnConditionCheckFailure":"ALL_OLD"});
    if let Some(v) = record.condition_expression {
        request["ConditionExpression"] = json!(v);
    }
    if let Some(v) = record.expression_attribute_names {
        request["ExpressionAttributeNames"] = json!(v);
    }
    if let Some(mut v) = record.expression_attribute_values {
        for value in v.values_mut() {
            values::attribute(value, 0)?;
        }
        request["ExpressionAttributeValues"] = json!(v);
    }
    Ok(request)
}

#[cfg(feature = "s3")]
fn usage(
    doc: &mut Value,
    table: &Table,
    old: Option<&Value>,
    new: &Value,
    conditional: bool,
) -> Result<u64, Error> {
    let size = |value: Option<&Value>| -> Result<u64, Error> {
        value
            .map(|v| values::item(&mut v.clone()).map(|n| n as u64))
            .transpose()
            .map(|v| v.unwrap_or(0))
    };
    let bytes = if conditional {
        if old.is_some() { size(old)? } else { 1024 }
    } else {
        size(old)?.max(size(Some(new))?)
    };
    let usage = &mut doc["BulkOperationUsage"][0];
    let mut total = bytes;
    let mut units = bytes.div_ceil(1024).max(1);
    usage["Table"]["BulkPutBytes"] =
        json!(usage["Table"]["BulkPutBytes"].as_u64().unwrap() + bytes);
    if !conditional {
        for kind in ["LocalSecondaryIndexes", "GlobalSecondaryIndexes"] {
            if let Some(indexes) = table.description[kind].as_array() {
                for index in indexes {
                    let before = old.and_then(|v| indexes::projected(table, index, v));
                    let after = indexes::projected(table, index, new);
                    if before == after {
                        continue;
                    }
                    let bytes = size(before.as_ref())?.max(size(after.as_ref())?);
                    if bytes == 0 {
                        continue;
                    }
                    let name = required(index, "IndexName")?;
                    if usage.get(kind).is_none() {
                        usage[kind] = json!({});
                    }
                    let old = usage[kind][name]["BulkPutBytes"].as_u64().unwrap_or(0);
                    usage[kind][name] = json!({"BulkPutBytes":old+bytes});
                    total += bytes;
                    units += bytes.div_ceil(1024);
                }
            }
        }
    }
    usage["BulkPutBytes"] = json!(usage["BulkPutBytes"].as_u64().unwrap() + total);
    Ok(units)
}
#[cfg(feature = "s3")]
fn step(store: &Store, id: i64) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row:Option<(String,String,String,bool)>=tx.query_row("SELECT account,region,description,listed FROM dynamodb_bulk_operations WHERE id=?1 AND status IN ('IN_PROGRESS','CANCELLING') AND next_attempt<=?2",params![id,pitr::time()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((account, region, raw, listed)) = row else {
        return Ok(());
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let mut doc: Value = serde_json::from_str(&raw)?;
    if !listed {
        let source = &doc["InputS3Configuration"];
        let listing = (|| {
            if source["S3BucketOwner"] != ctx.account {
                return Err(Error::new(
                    "S3AccessDenied",
                    "Input S3BucketOwner does not match",
                ));
            }
            let objects = crate::s3::source_objects(
                &tx,
                &ctx,
                required(source, "S3Bucket")?,
                source["S3KeyPrefix"].as_str().unwrap_or(""),
                50001,
            )?;
            if objects.len() > 50000 {
                return Err(Error::new(
                    "S3ObjectsCountLimitExceeded",
                    "More than 50000 input objects",
                ));
            }
            if objects.is_empty() {
                return Err(invalid("No input objects match S3KeyPrefix"));
            }
            Ok(objects)
        })();
        match listing {
            Ok(objects) => {
                let mut total = 0i64;
                for (position, object) in objects.iter().enumerate() {
                    let size = object["Size"].as_i64().unwrap();
                    total += size;
                    tx.execute("INSERT INTO dynamodb_bulk_objects(operation,position,key,etag,size) VALUES(?1,?2,?3,?4,?5)",params![id,position as i64,required(object,"Key")?,required(object,"Etag")?,size])?;
                }
                doc["TotalInputBytes"] = json!(total);
                tx.execute(
                    "UPDATE dynamodb_bulk_operations SET listed=1 WHERE id=?1",
                    [id],
                )?;
            }
            Err(e) if e.status.is_server_error() && e.code != "NotImplemented" => return Err(e),
            Err(e) => {
                fail(&mut doc, &e.code, &e.message);
                finish(&tx, &ctx, id, &mut doc)?;
                tx.commit()?;
                return Ok(());
            }
        }
    }
    if doc["BulkOperationStatus"] == "CANCELLING" {
        fail(
            &mut doc,
            "RequestCancelled",
            "The bulk operation was cancelled",
        );
        doc["BulkOperationStatus"] = json!("CANCELLED");
        finish(&tx, &ctx, id, &mut doc)?;
        tx.commit()?;
        return Ok(());
    }
    let table = match load(&tx, &ctx, required(&doc["TableDetails"][0], "TableName")?) {
        Ok(t) if t.description["TableId"] == doc["TableDetails"][0]["TableId"] => t,
        Ok(_) => {
            fail(
                &mut doc,
                "DynamoDBResourceNotFoundException",
                "Destination table was replaced",
            );
            finish(&tx, &ctx, id, &mut doc)?;
            tx.commit()?;
            return Ok(());
        }
        Err(e) if e.status.is_server_error() && e.code != "NotImplemented" => return Err(e),
        Err(e) => {
            fail(&mut doc, "DynamoDBResourceNotFoundException", &e.message);
            finish(&tx, &ctx, id, &mut doc)?;
            tx.commit()?;
            return Ok(());
        }
    };
    let row:Option<(i64,i64,String,String,i64,bool,i64,i64)>=tx.query_row("SELECT rowid,position,key,etag,size,body IS NOT NULL,offset,records FROM dynamodb_bulk_objects WHERE operation=?1 AND (status='NOT_PROCESSED' OR body IS NOT NULL) ORDER BY position LIMIT 1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).optional()?;
    let Some((rowid, position, object_key, etag, size, prepared, offset, mut records)) = row else {
        doc["BulkOperationStatus"] = json!(if doc["FailedItemCount"].as_u64().unwrap() > 0 {
            "COMPLETED_WITH_ERRORS"
        } else {
            "COMPLETED"
        });
        finish(&tx, &ctx, id, &mut doc)?;
        tx.commit()?;
        return Ok(());
    };
    let source_arn = format!(
        "arn:{}:s3:::{}/{}",
        ctx.partition(),
        required(&doc["InputS3Configuration"], "S3Bucket")?,
        object_key
    );
    let mut errors = Vec::new();
    let mut conflicts = Vec::new();
    let mut stopped = false;
    if !prepared {
        let read = (|| {
            let current:Option<String>=tx.query_row("SELECT etag FROM s3_objects WHERE bucket=?1 AND key=?2 AND deleted=0 AND id=(SELECT max(id) FROM s3_objects WHERE bucket=?1 AND key=?2)",params![required(&doc["InputS3Configuration"],"S3Bucket")?,object_key],|r|r.get(0)).optional()?;
            if current.as_deref() != Some(&etag) {
                return Err(Error::new(
                    "ObjectModifiedInS3DuringImport",
                    "Input object changed since listing",
                ));
            }
            imports::source(
                &tx,
                &ctx,
                &json!({"S3BucketSource":doc["InputS3Configuration"],"InputCompressionType":doc["InputS3Configuration"]["InputCompressionType"]}),
                &object_key,
            )
        })();
        match read {
            Ok(body) => {
                tx.execute("UPDATE dynamodb_bulk_objects SET body=?2,status='PARTIALLY_PROCESSED' WHERE rowid=?1",params![rowid,body])?;
                doc["ProcessedInputBytes"] =
                    json!(doc["ProcessedInputBytes"].as_i64().unwrap() + size);
            }
            Err(e) if e.status.is_server_error() && e.code != "NotImplemented" => return Err(e),
            Err(e) => {
                errors.push(json!({"itemLocation":{"inputSourceArn":source_arn},"errorMessages":[e.message]}));
                doc["FailedItemCount"] = json!(doc["FailedItemCount"].as_u64().unwrap() + 1);
                stopped = true;
                tx.execute(
                    "UPDATE dynamodb_bulk_objects SET status='PARTIALLY_PROCESSED' WHERE rowid=?1",
                    [rowid],
                )?;
                fail(
                    &mut doc,
                    if e.code == "ObjectModifiedInS3DuringImport" {
                        &e.code
                    } else {
                        "ValidationException"
                    },
                    &e.message,
                );
            }
        }
    }
    let mut units = 0;
    if !stopped {
        let mut blob = tx.blob_open("main", "dynamodb_bulk_objects", "body", rowid, true)?;
        let length = blob.len() as u64;
        blob.seek(SeekFrom::Start(offset as u64))
            .map_err(|e| Error::internal(e.to_string()))?;
        let mut reader = std::io::BufReader::new(blob);
        let mut offset = offset as u64;
        for _ in 0..256 {
            let mut line = Vec::new();
            let n = reader
                .read_until(b'\n', &mut line)
                .map_err(|e| Error::internal(e.to_string()))?;
            offset += n as u64;
            if n == 0 {
                break;
            }
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            doc["ProcessedItemCount"] = json!(doc["ProcessedItemCount"].as_u64().unwrap() + 1);
            let request = match record(&line) {
                Ok(r) => r,
                Err(e) => {
                    errors.push(json!({"itemLocation":{"inputSourceArn":source_arn},"errorMessages":[e.message]}));
                    doc["FailedItemCount"] = json!(doc["FailedItemCount"].as_u64().unwrap() + 1);
                    stopped = true;
                    break;
                }
            };
            let old = key(&table, &request["Item"], false)
                .ok()
                .map(|key| stored(&tx, &table, &key))
                .transpose()?
                .flatten();
            let result = item_action(&tx, &table, "PutItem", &request);
            match result {
                Ok(_) => {
                    units += usage(&mut doc, &table, old.as_ref(), &request["Item"], false)?;
                }
                Err(e) if e.code == "ConditionalCheckFailedException" => {
                    units += usage(&mut doc, &table, old.as_ref(), &request["Item"], true)?;
                    let mut row = json!({"itemLocation":{"inputSourceArn":source_arn,"itemIndex":records},"errorMessages":[e.message],"newImage":request["Item"]});
                    if let Some(old) = old {
                        row["oldImage"] = old;
                    }
                    conflicts.push(row);
                }
                Err(e) if e.code == "ValidationException" => {
                    doc["FailedItemCount"] = json!(doc["FailedItemCount"].as_u64().unwrap() + 1);
                    errors.push(json!({"itemLocation":{"inputSourceArn":source_arn,"itemIndex":records},"errorMessages":[e.message]}));
                }
                Err(e) => return Err(e),
            }
            records += 1;
            if doc["MaxWriteRequestUnits"]
                .as_u64()
                .is_some_and(|rate| units >= rate)
            {
                break;
            }
        }
        drop(reader);
        let done = stopped || offset >= length;
        tx.execute("UPDATE dynamodb_bulk_objects SET offset=?2,records=?3,status=?4,body=CASE WHEN ?5 THEN NULL ELSE body END WHERE rowid=?1",params![rowid,offset as i64,records,if done&&!stopped{"FULLY_PROCESSED"}else{"PARTIALLY_PROCESSED"},done])?;
    }
    for (kind, path, rows) in [
        ("ERROR", "errors", errors),
        (
            "CONDITION_CHECK_FAILURE",
            "condition-check-failures",
            conflicts,
        ),
    ] {
        if rows.is_empty()
            || !doc["OutputS3Configuration"]["OutputType"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == kind)
        {
            continue;
        }
        let mut bytes = Vec::new();
        for row in rows {
            bytes.extend_from_slice(row.to_string().as_bytes());
            bytes.push(b'\n');
        }
        match output(
            &tx,
            &ctx,
            &doc,
            &format!("output/{path}/output-{position:05}-{offset:010}.json.gz"),
            &bytes,
            true,
        ) {
            Ok(()) => {}
            Err(e) if e.status.is_server_error() && e.code != "NotImplemented" => return Err(e),
            Err(e) => {
                fail(&mut doc, "S3AccessDenied", &e.message);
            }
        }
    }
    if doc["BulkOperationStatus"] == "FAILED" {
        finish(&tx, &ctx, id, &mut doc)?;
    } else {
        let delay = doc["MaxWriteRequestUnits"]
            .as_f64()
            .map(|rate| units as f64 / rate)
            .unwrap_or(0.0);
        checkpoint(&tx, id, &doc, delay)?;
    }
    pitr::finish(&tx)?;
    tx.commit()?;
    Ok(())
}
