//! Native S3 imports with durable per-object staging and bounded item checkpoints.
use super::*;
#[cfg(feature = "s3")]
use std::io::{BufRead, Read, Seek, SeekFrom};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "ImportTable" => create_import(db, ctx, input),
        "ListImports" => list(db, ctx, input),
        _ => {
            let raw:String=db.query_row("SELECT description FROM dynamodb_imports WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,required(input,"ImportArn")?],|r|r.get(0)).optional()?.ok_or_else(||Error::new("ImportNotFoundException","Import does not exist"))?;
            Ok(json!({"ImportTableDescription":serde_json::from_str::<Value>(&raw)?}))
        }
    }
}
#[cfg(not(feature = "s3"))]
fn create_import(_: &Connection, _: &Context, _: &Value) -> Result<Value, Error> {
    Err(Error::unsupported("DynamoDB import requires native S3"))
}
#[cfg(feature = "s3")]
fn create_import(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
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
    if request.get("InputCompressionType").is_none() {
        request["InputCompressionType"] = json!("NONE");
    }
    if !request["S3BucketSource"].is_object() {
        return Err(invalid("S3BucketSource must be an object"));
    }
    if request["S3BucketSource"].get("S3KeyPrefix").is_none() {
        request["S3BucketSource"]["S3KeyPrefix"] = json!("");
    }
    let at = pitr::time();
    let prior:Option<(String,String)>=db.query_row("SELECT request,description FROM dynamodb_imports WHERE account=?1 AND region=?2 AND token=?3 AND created>?4 ORDER BY id DESC LIMIT 1",params![ctx.account,ctx.region,token,at-8.0*3600.0],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((old, doc)) = prior {
        if serde_json::from_str::<Value>(&old)? != request {
            return Err(Error::new(
                "IdempotentParameterMismatchException",
                "ClientToken was used with different import parameters",
            ));
        }
        return Ok(json!({"ImportTableDescription":serde_json::from_str::<Value>(&doc)?}));
    }
    let format = required(&request, "InputFormat")?;
    if !matches!(format, "CSV" | "DYNAMODB_JSON" | "ION") {
        return Err(invalid("Invalid InputFormat"));
    }
    if format == "ION" {
        return Err(Error::unsupported("DynamoDB ION import"));
    }
    if !matches!(
        required(&request, "InputCompressionType")?,
        "NONE" | "GZIP" | "ZSTD"
    ) {
        return Err(invalid("Invalid InputCompressionType"));
    }
    let source = &request["S3BucketSource"];
    let bucket = required(source, "S3Bucket")?;
    if !(3..=63).contains(&bucket.len()) {
        return Err(invalid("Invalid S3Bucket"));
    }
    if source["S3KeyPrefix"]
        .as_str()
        .is_none_or(|p| p.len() > 1024)
    {
        return Err(invalid("Invalid S3KeyPrefix"));
    }
    if let Some(owner) = source.get("S3BucketOwner") {
        if !owner
            .as_str()
            .is_some_and(|v| v.len() == 12 && v.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(invalid("Invalid S3BucketOwner"));
        }
    }
    if let Some(options) = request.get("InputFormatOptions") {
        if format != "CSV"
            || options
                .as_object()
                .is_none_or(|m| m.len() != 1 || !m.contains_key("Csv"))
        {
            return Err(invalid("InputFormatOptions requires CSV options"));
        }
        let csv = &options["Csv"];
        if !csv.is_object() {
            return Err(invalid("Csv options must be an object"));
        }
        if let Some(delimiter) = csv.get("Delimiter") {
            if !delimiter
                .as_str()
                .is_some_and(|v| v.len() == 1 && b",;:|\t ".contains(&v.as_bytes()[0]))
            {
                return Err(invalid("Invalid CSV delimiter"));
            }
        }
        if let Some(headers) = csv.get("HeaderList") {
            validate_headers(
                headers
                    .as_array()
                    .ok_or_else(|| invalid("HeaderList must be an array"))?
                    .iter()
                    .map(|v| v.as_str().ok_or_else(|| invalid("Headers must be strings")))
                    .collect::<Result<Vec<_>, _>>()?,
            )?;
        }
    }
    let table_input = &request["TableCreationParameters"];
    for field in ["SSESpecification", "OnDemandThroughput", "VectorIndexes"] {
        if table_input.get(field).is_some() {
            return Err(Error::unsupported(&format!(
                "Import TableCreationParameters {field}"
            )));
        }
    }
    let result = super::create(db, ctx, table_input)?;
    let table_doc = &result["TableDescription"];
    let table_arn = required(table_doc, "TableArn")?;
    let arn = format!("{table_arn}/import/{}", uuid::Uuid::new_v4().simple());
    let mut doc = json!({"ImportArn":arn,"ImportStatus":"IN_PROGRESS","TableArn":table_arn,"TableId":table_doc["TableId"],"ClientToken":token,"S3BucketSource":source,"InputFormat":format,"InputCompressionType":request["InputCompressionType"],"TableCreationParameters":table_input,"StartTime":at,"ErrorCount":0,"ProcessedSizeBytes":0,"ProcessedItemCount":0,"ImportedItemCount":0});
    if let Some(options) = request.get("InputFormatOptions") {
        doc["InputFormatOptions"] = options.clone();
    }
    #[cfg(feature = "logs")]
    {
        doc["CloudWatchLogGroupArn"] = json!(format!(
            "arn:{}:logs:{}:{}:log-group:/aws-dynamodb/imports:*",
            ctx.partition(),
            ctx.region,
            ctx.account
        ));
    }
    let mut table = load(db, ctx, table_arn)?;
    table.description["TableStatus"] = json!("CREATING");
    save(db, &table)?;
    db.execute("INSERT INTO dynamodb_imports(account,region,arn,table_arn,created,token,request,description) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,arn,table_arn,at,token,request.to_string(),doc.to_string()])?;
    Ok(json!({"ImportTableDescription":doc}))
}
#[cfg(feature = "s3")]
fn validate_headers(headers: Vec<&str>) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    if headers.is_empty()
        || headers.len() > 10000
        || headers
            .iter()
            .any(|s| s.is_empty() || s.len() > 65535 || !seen.insert(*s))
    {
        return Err(invalid("CSV headers must be nonempty and unique"));
    }
    Ok(())
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let limit = limit(input, "PageSize", 25, 25)?;
    let filter = input
        .get("TableArn")
        .map(|_| required(input, "TableArn"))
        .transpose()?;
    let scope = json!([ctx.account, ctx.region, filter]);
    let (cursor, watermark) = if let Some(token) = input.get("NextToken") {
        let invalid_token = || invalid("Invalid NextToken");
        let token = token
            .as_str()
            .filter(|s| {
                (112..=1024).contains(&s.len())
                    && s.len() % 16 == 0
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or_else(invalid_token)?;
        let mut bytes = (0..token.len())
            .step_by(2)
            .map(|offset| {
                u8::from_str_radix(&token[offset..offset + 2], 16).map_err(|_| invalid_token())
            })
            .collect::<Result<Vec<_>, _>>()?;
        while bytes.last() == Some(&0) {
            bytes.pop();
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| invalid_token())?;
        if value["scope"] != scope {
            return Err(invalid_token());
        }
        let cursor = value["cursor"]
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(invalid_token)?;
        let watermark = value["watermark"]
            .as_i64()
            .filter(|v| *v >= cursor)
            .ok_or_else(invalid_token)?;
        (cursor, watermark)
    } else {
        (
            0,
            db.query_row(
                "SELECT coalesce(max(id),0) FROM dynamodb_imports",
                [],
                |r| r.get(0),
            )?,
        )
    };
    let mut stmt=db.prepare("SELECT id,description FROM dynamodb_imports WHERE account=?1 AND region=?2 AND id>?3 AND id<=?4 AND (?5 IS NULL OR table_arn=?5) AND created>?7 ORDER BY id LIMIT ?6")?;
    let mut rows = stmt
        .query_map(
            params![
                ctx.account,
                ctx.region,
                cursor,
                watermark,
                filter,
                limit + 1,
                pitr::time() - 90.0 * 86400.0
            ],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let last = rows.last().map(|r| r.0).unwrap_or(cursor);
    let summaries = rows
        .into_iter()
        .map(|(_, s)| {
            let d: Value = serde_json::from_str(&s)?;
            Ok(Value::Object(
                [
                    "ImportArn",
                    "ImportStatus",
                    "TableArn",
                    "S3BucketSource",
                    "InputFormat",
                    "StartTime",
                    "EndTime",
                ]
                .into_iter()
                .filter_map(|key| d.get(key).map(|v| (key.into(), v.clone())))
                .collect(),
            ))
        })
        .collect::<Result<Vec<Value>, serde_json::Error>>()?;
    let mut result = json!({"ImportSummaryList":summaries});
    if more {
        let raw = json!({"scope":scope,"cursor":last,"watermark":watermark}).to_string();
        let mut token = raw.bytes().map(|b| format!("{b:02x}")).collect::<String>();
        token.extend(std::iter::repeat_n('0', (16 - token.len() % 16) % 16));
        result["NextToken"] = json!(token);
    }
    Ok(result)
}

/// Advance native S3 imports in bounded, durable batches. Embedded users call
/// this periodically, just like export_pending and TTL expiry.
pub fn import_pending(store: &Store) -> Result<(), Error> {
    #[cfg(feature = "s3")]
    {
        let started = std::time::Instant::now();
        let mut ids = {
            let db = store.lock()?;
            let mut q=db.prepare("SELECT id FROM dynamodb_imports WHERE status='IN_PROGRESS' ORDER BY last_attempt,id")?;
            q.query_map([], |r| r.get::<_, i64>(0))?
                .collect::<Result<std::collections::VecDeque<_>, _>>()?
        };
        let mut failure = None;
        while let Some(id) = ids.pop_front() {
            match step(store, id) {
                Ok(true) => ids.push_back(id),
                Ok(false) => {}
                Err(error) => failure = Some(error),
            }
            store.lock()?.execute(
                "UPDATE dynamodb_imports SET last_attempt=?2 WHERE id=?1",
                params![id, pitr::time()],
            )?;
            if started.elapsed() >= std::time::Duration::from_millis(100) {
                break;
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
fn failure(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    code: &str,
    message: &str,
) -> Result<(), Error> {
    if code == "ItemValidationError" {
        doc["ErrorCount"] = json!(doc["ErrorCount"].as_u64().unwrap() + 1);
    }
    if doc.get("FailureCode").is_none() {
        doc["FailureCode"] = json!(code);
        doc["FailureMessage"] = json!(if code == "ItemValidationError" {
            "Some of the items failed validation checks and were not imported. Please check CloudWatch error logs for more details."
        } else {
            message
        });
    }
    #[cfg(feature = "logs")]
    if doc["ErrorCount"].as_u64().unwrap() <= 10000
        && !doc["FailureCode"]
            .as_str()
            .is_some_and(|s| s.starts_with("CloudWatchLogs"))
    {
        let group = "/aws-dynamodb/imports";
        let stream = format!(
            "{}/error",
            required(doc, "ImportArn")?.rsplit('/').next().unwrap()
        );
        let input = json!({"logGroupName":group,"logStreamName":stream,"logEvents":[{"timestamp":(pitr::time()*1000.0) as i64,"message":json!({"errorCode":code,"message":message,"importArn":doc["ImportArn"]}).to_string()}]});
        let result = (|| {
            match crate::logs::dispatch(db, ctx, "PutLogEvents", &input) {
                Ok(_) => return Ok(()),
                Err(e) if e.code == "ResourceNotFoundException" => {}
                Err(e) => return Err(e),
            }
            for (action, args) in [
                ("CreateLogGroup", json!({"logGroupName":group})),
                (
                    "CreateLogStream",
                    json!({"logGroupName":group,"logStreamName":stream}),
                ),
            ] {
                match crate::logs::dispatch(db, ctx, action, &args) {
                    Ok(_) => {}
                    Err(e) if e.code == "ResourceAlreadyExistsException" => {}
                    Err(e) => return Err(e),
                }
            }
            crate::logs::dispatch(db, ctx, "PutLogEvents", &input)?;
            Ok::<_, Error>(())
        })();
        if let Err(error) = result {
            if error.status.is_server_error() {
                return Err(error);
            }
            doc["FailureCode"] = json!(format!("CloudWatchLogs{}", error.code));
            doc["FailureMessage"] = json!(error.message);
        }
    }
    #[cfg(not(feature = "logs"))]
    let _ = (db, ctx);
    Ok(())
}
#[cfg(feature = "s3")]
fn checkpoint(db: &Connection, id: i64, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE dynamodb_imports SET description=?2,status=?3 WHERE id=?1",
        params![id, doc.to_string(), required(doc, "ImportStatus")?],
    )?;
    Ok(())
}
#[cfg(feature = "s3")]
fn finish(db: &Connection, ctx: &Context, id: i64, doc: &mut Value) -> Result<(), Error> {
    doc["ImportStatus"] = json!(if doc.get("FailureCode").is_some() {
        "FAILED"
    } else {
        "COMPLETED"
    });
    doc["EndTime"] = json!(pitr::time());
    let mut table = load(db, ctx, required(doc, "TableArn")?)?;
    if table.description["TableId"] != doc["TableId"] {
        return Err(Error::internal("Import destination identity changed"));
    }
    let count: i64 = db.query_row(
        "SELECT count(*) FROM dynamodb_items WHERE table_id=?1",
        [table.id],
        |r| r.get(0),
    )?;
    doc["ImportedItemCount"] = json!(count);
    table.description["TableStatus"] = json!("ACTIVE");
    save(db, &table)?;
    db.execute(
        "DELETE FROM dynamodb_import_objects WHERE import_id=?1",
        [id],
    )?;
    checkpoint(db, id, doc)
}
#[cfg(feature = "s3")]
pub(super) fn source(db: &Connection, ctx: &Context, doc: &Value, key: &str) -> Result<Vec<u8>, Error> {
    // This is an explicit local per-object limit; reject instead of truncating.
    const MAX: usize = 64 * 1024 * 1024;
    let bytes = crate::s3::source_object(
        db,
        ctx,
        required(&doc["S3BucketSource"], "S3Bucket")?,
        key,
        None,
        MAX,
    )?;
    let reader: Box<dyn Read> = match required(doc, "InputCompressionType")? {
        "GZIP" => Box::new(flate2::read::MultiGzDecoder::new(bytes.as_slice())),
        "ZSTD" => Box::new(
            zstd::stream::read::Decoder::new(bytes.as_slice())
                .map_err(|e| invalid(e.to_string()))?,
        ),
        _ => Box::new(bytes.as_slice()),
    };
    let mut data = Vec::new();
    reader
        .take(MAX as u64 + 1)
        .read_to_end(&mut data)
        .map_err(|e| invalid(format!("Invalid compressed input: {e}")))?;
    if data.len() > MAX {
        return Err(invalid(
            "Native import object exceeds 64 MiB decompressed limit",
        ));
    }
    Ok(data)
}
#[cfg(feature = "s3")]
fn stage(
    db: &Connection,
    id: i64,
    doc: &Value,
    rowid: i64,
    offset: u64,
    headers: Option<&str>,
) -> Result<bool, Error> {
    let mut blob = db.blob_open("main", "dynamodb_import_objects", "body", rowid, true)?;
    let size = blob.len() as u64;
    blob.seek(SeekFrom::Start(offset))
        .map_err(|e| Error::internal(e.to_string()))?;
    let mut insert =
        db.prepare("INSERT INTO dynamodb_import_items(import_id,item,error) VALUES(?1,?2,?3)")?;
    let mut row = |result: Result<Value, Error>| -> Result<(), Error> {
        let (item, error) = match result {
            Ok(v) => (Some(v.to_string()), None),
            Err(e) => (None, Some(e.message)),
        };
        insert.execute(params![id, item, error])?;
        Ok(())
    };
    let (position, headers) = if doc["InputFormat"] == "DYNAMODB_JSON" {
        let mut reader = std::io::BufReader::new(blob);
        let mut position = offset;
        for _ in 0..256 {
            let mut line = Vec::new();
            let bytes = reader
                .read_until(b'\n', &mut line)
                .map_err(|e| Error::internal(e.to_string()))?;
            position += bytes as u64;
            if bytes == 0 {
                break;
            }
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            row(serde_json::from_slice::<Value>(&line)
                .map_err(|e| invalid(e.to_string()))
                .and_then(|mut v| {
                    let object = v
                        .as_object_mut()
                        .ok_or_else(|| invalid("Expected DynamoDB JSON object"))?;
                    if object.len() != 1 {
                        return Err(invalid("Expected a single Item field"));
                    }
                    object
                        .remove("Item")
                        .ok_or_else(|| invalid("Missing Item field"))
                }))?;
        }
        (position, None)
    } else {
        let options = &doc["InputFormatOptions"]["Csv"];
        let explicit = options["HeaderList"].as_array();
        let has_headers = offset == 0 && explicit.is_none();
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(options["Delimiter"].as_str().unwrap_or(",").as_bytes()[0])
            .has_headers(has_headers)
            .flexible(true)
            .from_reader(blob);
        let headers: Vec<String> = if let Some(headers) = headers {
            serde_json::from_str(headers)?
        } else if let Some(headers) = explicit {
            headers
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect()
        } else {
            reader
                .headers()
                .map_err(|e| invalid(e.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect()
        };
        validate_headers(headers.iter().map(String::as_str).collect())?;
        for record in reader.records().take(256) {
            row(record
                .map_err(|e| invalid(e.to_string()))
                .and_then(|record| {
                    if record.len() != headers.len() {
                        return Err(invalid("CSV row width differs from headers"));
                    }
                    Ok(Value::Object(
                        headers
                            .iter()
                            .zip(record.iter())
                            .map(|(key, value)| (key.clone(), json!({"S":value})))
                            .collect(),
                    ))
                }))?;
        }
        (
            offset + reader.position().byte(),
            Some(serde_json::to_string(&headers)?),
        )
    };
    db.execute(
        "UPDATE dynamodb_imports SET object_offset=?2,object_headers=?3 WHERE id=?1",
        params![id, position as i64, headers],
    )?;
    Ok(position >= size)
}
#[cfg(feature = "s3")]
fn step(store: &Store, id: i64) -> Result<bool, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row:Option<(String,String,String,i64)>=tx.query_row("SELECT account,region,description,object_cursor FROM dynamodb_imports WHERE id=?1 AND status='IN_PROGRESS'",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((account, region, raw, mut cursor)) = row else {
        return Ok(false);
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let mut doc: Value = serde_json::from_str(&raw)?;
    let staged = {
        let mut q=tx.prepare("SELECT seq,item,error FROM dynamodb_import_items WHERE import_id=?1 ORDER BY seq LIMIT 256")?;
        q.query_map([id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    if !staged.is_empty() {
        let table = load(&tx, &ctx, required(&doc, "TableArn")?)?;
        if table.description["TableId"] != doc["TableId"] {
            return Err(Error::internal("Import destination identity changed"));
        }
        for (seq, item, error) in staged {
            doc["ProcessedItemCount"] = json!(doc["ProcessedItemCount"].as_u64().unwrap() + 1);
            let result = if let Some(error) = error {
                Err(invalid(error))
            } else {
                let mut item: Value = serde_json::from_str(&item.unwrap())?;
                (|| {
                    let size = values::item(&mut item)?;
                    let key = key(&table, &item, false)?;
                    indexes::validate_item(&table, &item)?;
                    tx.execute("INSERT INTO dynamodb_items(table_id,key,item,size) VALUES(?1,?2,?3,?4) ON CONFLICT(table_id,key) DO UPDATE SET item=excluded.item,size=excluded.size",params![table.id,key,item.to_string(),size as i64])?;
                    Ok::<_, Error>(())
                })()
            };
            match result {
                Ok(()) => {
                    doc["ImportedItemCount"] = json!(doc["ImportedItemCount"].as_u64().unwrap() + 1)
                }
                Err(error) if error.code == "ValidationException" => {
                    failure(&tx, &ctx, &mut doc, "ItemValidationError", &error.message)?
                }
                Err(error) => return Err(error),
            }
            tx.execute("DELETE FROM dynamodb_import_items WHERE seq=?1", [seq])?;
        }
        checkpoint(&tx, id, &doc)?;
        tx.commit()?;
        return Ok(true);
    }
    if cursor == -1 {
        let source = &doc["S3BucketSource"];
        let result = (|| {
            if source["S3BucketOwner"]
                .as_str()
                .is_some_and(|owner| owner != ctx.account)
            {
                return Err(invalid(
                    "S3BucketOwner differs from the native source account",
                ));
            }
            let objects = crate::s3::source_objects(
                &tx,
                &ctx,
                required(source, "S3Bucket")?,
                source["S3KeyPrefix"].as_str().unwrap_or(""),
                10001,
            )?;
            if objects.len() > 10000 {
                return Err(invalid(
                    "Native import supports at most 10000 source objects",
                ));
            }
            if objects.is_empty() {
                return Err(invalid("No source objects match S3KeyPrefix"));
            }
            Ok::<_, Error>(objects)
        })();
        match result {
            Ok(objects) => {
                let mut insert=tx.prepare("INSERT INTO dynamodb_import_objects(import_id,position,key,etag) VALUES(?1,?2,?3,?4)")?;
                for (position, object) in objects.iter().enumerate() {
                    insert.execute(params![
                        id,
                        position as i64,
                        required(object, "Key")?,
                        required(object, "Etag")?
                    ])?;
                }
                tx.execute(
                    "UPDATE dynamodb_imports SET object_cursor=0 WHERE id=?1",
                    [id],
                )?;
                cursor = 0;
            }
            Err(error) if error.status.is_server_error() => return Err(error),
            Err(error) => {
                failure(
                    &tx,
                    &ctx,
                    &mut doc,
                    &format!("S3{}", error.code),
                    &error.message,
                )?;
                finish(&tx, &ctx, id, &mut doc)?;
                if error.code == "NoSuchBucket" {
                    let table = load(&tx, &ctx, required(&doc, "TableArn")?)?;
                    tx.execute("DELETE FROM dynamodb_tables WHERE id=?1", [table.id])?;
                }
                tx.commit()?;
                return Ok(false);
            }
        }
    }
    let object: Option<(i64,String,String,bool,i64,Option<String>)> = tx
        .query_row(
            "SELECT o.rowid,o.key,o.etag,o.body IS NOT NULL,i.object_offset,i.object_headers FROM dynamodb_import_objects o JOIN dynamodb_imports i ON i.id=o.import_id WHERE o.import_id=?1 AND o.position=?2",
            params![id, cursor],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)),
        )
        .optional()?;
    let Some((rowid, object_key, etag, prepared, offset, headers)) = object else {
        finish(&tx, &ctx, id, &mut doc)?;
        tx.commit()?;
        return Ok(false);
    };
    tx.execute_batch("SAVEPOINT import_object")?;
    let read = (|| {
        if !prepared {
            let current:Option<String>=tx.query_row("SELECT etag FROM s3_objects WHERE bucket=?1 AND key=?2 AND deleted=0 AND id=(SELECT max(id) FROM s3_objects WHERE bucket=?1 AND key=?2)",params![required(&doc["S3BucketSource"],"S3Bucket")?,object_key],|r|r.get(0)).optional()?;
            if current.as_deref() != Some(etag.as_str()) {
                return Err(invalid("Source object changed after import listing"));
            }
            let bytes = source(&tx, &ctx, &doc, &object_key)?;
            tx.execute(
                "UPDATE dynamodb_import_objects SET body=?2 WHERE rowid=?1",
                params![rowid, bytes],
            )?;
            doc["ProcessedSizeBytes"] =
                json!(doc["ProcessedSizeBytes"].as_u64().unwrap() + bytes.len() as u64);
        }
        stage(&tx, id, &doc, rowid, offset as u64, headers.as_deref())
    })();
    let finished;
    match read {
        Ok(done) => {
            finished = done;
            tx.execute_batch("RELEASE import_object")?;
        }
        Err(error) if error.status.is_server_error() => return Err(error),
        Err(error) => {
            tx.execute_batch("ROLLBACK TO import_object; RELEASE import_object")?;
            finished = true;
            failure(
                &tx,
                &ctx,
                &mut doc,
                &format!("S3{}", error.code),
                &error.message,
            )?;
        }
    }
    if finished {
        tx.execute(
            "UPDATE dynamodb_import_objects SET body=NULL WHERE rowid=?1",
            [rowid],
        )?;
        tx.execute(
            "UPDATE dynamodb_imports SET object_cursor=object_cursor+1,object_offset=0,object_headers=NULL WHERE id=?1",
            [id],
        )?;
    }
    checkpoint(&tx, id, &doc)?;
    tx.commit()?;
    Ok(true)
}
