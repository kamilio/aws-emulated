//! Durable full PITR exports. Snapshot rows and each S3 checkpoint commit atomically.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
#[cfg(feature = "s3")]
use {
    md5::{Digest, Md5},
    std::io::Write,
};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "ExportTableToPointInTime" => create(db, ctx, input),
        "ListExports" => list(db, ctx, input),
        _ => {
            let document: String = db.query_row("SELECT description FROM dynamodb_exports WHERE account=?1 AND region=?2 AND arn=?3", params![ctx.account,ctx.region,required(input,"ExportArn")?], |r| r.get(0)).optional()?.ok_or_else(|| Error::new("ExportNotFoundException", "Export does not exist"))?;
            Ok(json!({"ExportDescription":serde_json::from_str::<Value>(&document)?}))
        }
    }
}

#[cfg(not(feature = "s3"))]
fn create(_: &Connection, _: &Context, _: &Value) -> Result<Value, Error> {
    Err(Error::unsupported(
        "DynamoDB export requires the S3 feature",
    ))
}

#[cfg(feature = "s3")]
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut request = input.clone();
    let token = match input.get("ClientToken") {
        Some(value) => value
            .as_str()
            .filter(|s| !s.is_empty() && !s.contains('$'))
            .ok_or_else(|| invalid("Invalid ClientToken"))?
            .to_owned(),
        None => uuid::Uuid::new_v4().to_string(),
    };
    request
        .as_object_mut()
        .ok_or_else(|| invalid("Expected object"))?
        .remove("ClientToken");
    for (field, default) in [
        ("ExportFormat", "DYNAMODB_JSON"),
        ("ExportType", "FULL_EXPORT"),
        ("S3Prefix", ""),
        ("S3SseAlgorithm", "AES256"),
    ] {
        if request.get(field).is_none() {
            request[field] = json!(default);
        }
    }
    let at = pitr::time();
    let prior: Option<(String,String)> = db.query_row("SELECT request,description FROM dynamodb_exports WHERE account=?1 AND region=?2 AND token=?3 AND created>?4 ORDER BY id DESC LIMIT 1",params![ctx.account,ctx.region,token,at-8.0*3600.0], |r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((old, description)) = prior {
        if serde_json::from_str::<Value>(&old)? != request {
            return Err(Error::new(
                "ExportConflictException",
                "ClientToken was already used with different export parameters",
            ));
        }
        return Ok(json!({"ExportDescription":serde_json::from_str::<Value>(&description)?}));
    }
    for (field, supported, allowed) in [
        (
            "ExportFormat",
            "DYNAMODB_JSON",
            &["DYNAMODB_JSON", "ION"][..],
        ),
        (
            "ExportType",
            "FULL_EXPORT",
            &["FULL_EXPORT", "INCREMENTAL_EXPORT"][..],
        ),
        ("S3SseAlgorithm", "AES256", &["AES256", "KMS"][..]),
    ] {
        let value = required(&request, field)?;
        if !allowed.contains(&value) {
            return Err(invalid(format!("Invalid {field}")));
        }
        if value != supported {
            return Err(Error::unsupported(&format!(
                "DynamoDB export {field}={value}"
            )));
        }
    }
    for field in ["IncrementalExportSpecification", "S3SseKmsKeyId"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!("DynamoDB export {field}")));
        }
    }
    let table_arn = required(input, "TableArn")?;
    if !table_arn.starts_with("arn:") || table_arn.len() > 1024 {
        return Err(invalid("Invalid TableArn"));
    }
    let table = load(db, ctx, table_arn).map_err(|error| {
        if error.code == "ResourceNotFoundException" {
            Error::new("TableNotFoundException", "Source table does not exist")
        } else {
            error
        }
    })?;
    let (earliest, latest) = pitr::window(db, &table)?;
    let export_time = input
        .get("ExportTime")
        .map(|v| {
            v.as_f64()
                .filter(|v| v.is_finite())
                .ok_or_else(|| invalid("ExportTime must be a timestamp"))
        })
        .transpose()?
        .unwrap_or(latest);
    if export_time < earliest || export_time > latest {
        return Err(Error::new(
            "InvalidExportTimeException",
            "ExportTime must be within the restorable time range",
        ));
    }
    let filter = input
        .get("FilterSpecification")
        .map(|spec| {
            let map = spec
                .as_object()
                .ok_or_else(|| invalid("FilterSpecification must be an object"))?;
            if map.keys().any(|key| {
                ![
                    "KeyConditionExpression",
                    "FilterExpression",
                    "ProjectionExpression",
                    "ExpressionAttributeNames",
                    "ExpressionAttributeValues",
                ]
                .contains(&key.as_str())
            }) {
                return Err(Error::unsupported("DynamoDB export filter field"));
            }
            expressions::validate_bindings(
                spec,
                &[
                    "KeyConditionExpression",
                    "FilterExpression",
                    "ProjectionExpression",
                ],
            )?;
            let key_condition = if spec.get("KeyConditionExpression").is_some() {
                let schema = table.description["KeySchema"].as_array().expect("schema");
                let hash = schema
                    .iter()
                    .find(|key| key["KeyType"] == "HASH")
                    .expect("hash")["AttributeName"]
                    .as_str()
                    .expect("name");
                let range = schema
                    .iter()
                    .find(|key| key["KeyType"] == "RANGE")
                    .and_then(|key| key["AttributeName"].as_str());
                Some(query::key_condition(&table, spec, hash, range)?.0)
            } else {
                None
            };
            let condition = expressions::parse(spec, "FilterExpression")?;
            if key_condition.is_some() {
                let mut attributes = BTreeSet::new();
                if let Some(condition) = &condition {
                    query::attributes(condition, &mut attributes);
                }
                if table.description["KeySchema"]
                    .as_array()
                    .expect("schema")
                    .iter()
                    .any(|key| attributes.contains(key["AttributeName"].as_str().expect("name")))
                {
                    return Err(invalid(
                        "Filters with key conditions cannot reference primary key attributes",
                    ));
                }
            }
            let projection = expressions::projection_paths(spec)?;
            Ok::<_, Error>((key_condition, condition, projection))
        })
        .transpose()?;
    let bucket = required(input, "S3Bucket")?;
    let prefix = request["S3Prefix"]
        .as_str()
        .ok_or_else(|| invalid("S3Prefix must be a string"))?;
    if bucket.len() > 255 || prefix.len() > 1024 {
        return Err(invalid("Invalid S3 destination length"));
    }
    if let Some(owner) = input.get("S3BucketOwner") {
        let owner = owner
            .as_str()
            .filter(|s| s.len() == 12 && s.bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(|| invalid("Invalid S3BucketOwner"))?;
        if owner != ctx.account {
            return Err(Error::unsupported("DynamoDB export to another account"));
        }
    }
    let config = crate::s3::destination_bucket(db, ctx, bucket)?;
    if config
        .get("encryption")
        .is_some_and(|v| v.to_string().contains("aws:kms"))
    {
        return Err(Error::unsupported(
            "DynamoDB export to a KMS-encrypted bucket",
        ));
    }
    let id = format!(
        "{:016}-{}",
        (at * 1000.0) as u64,
        uuid::Uuid::new_v4().simple()
    );
    if prefix.len()
        + usize::from(!prefix.is_empty())
        + "AWSDynamoDB/".len()
        + id.len()
        + "/manifest-summary.checksum".len()
        > 1024
    {
        return Err(invalid(
            "S3Prefix leaves no room for the export object names",
        ));
    }
    let arn = format!("{table_arn}/export/{id}");
    let mut description = json!({"ExportArn":arn,"ExportStatus":"IN_PROGRESS","StartTime":at,"TableArn":table_arn,"TableId":table.description["TableId"],"ExportTime":export_time,"ClientToken":token,"S3Bucket":bucket,"S3Prefix":prefix,"S3SseAlgorithm":"AES256","ExportFormat":"DYNAMODB_JSON","ExportType":"FULL_EXPORT"});
    if let Some(owner) = input.get("S3BucketOwner") {
        description["S3BucketOwner"] = owner.clone();
    }
    db.execute("INSERT INTO dynamodb_exports(account,region,arn,table_arn,created,token,request,description) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,arn,table_arn,at,token,request.to_string(),description.to_string()])?;
    let job = db.last_insert_rowid();
    if let Some((key_condition, condition, projection)) = filter {
        let mut statement = db.prepare(pitr::ITEMS_AT)?;
        let mut rows = statement.query(params![table.id, export_time])?;
        let mut insert =
            db.prepare("INSERT INTO dynamodb_export_items(export_id,item,size) VALUES(?1,?2,?3)")?;
        while let Some(row) = rows.next()? {
            let item: String = row.get(1)?;
            let item: Value = serde_json::from_str(&item)?;
            if key_condition.as_ref().is_some_and(|c| !c.evaluate(&item))
                || condition.as_ref().is_some_and(|c| !c.evaluate(&item))
            {
                continue;
            }
            let mut item = projection
                .as_ref()
                .map(|paths| expressions::project(&item, paths))
                .unwrap_or(item);
            let size = values::item(&mut item)?;
            insert.execute(params![job, item.to_string(), size as i64])?;
        }
        description["FilterSpecification"] = input["FilterSpecification"].clone();
    } else {
        db.execute(
        &format!(
            "INSERT INTO dynamodb_export_items(export_id,item,size) SELECT ?3,item,size FROM ({})",
            pitr::ITEMS_AT
        ),
        params![table.id, export_time, job],
    )?;
    }
    let (count, size): (i64, i64) = db.query_row(
        "SELECT count(*),coalesce(sum(size),0) FROM dynamodb_export_items WHERE export_id=?1",
        [job],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    description["ItemCount"] = json!(count);
    description["BilledSizeBytes"] = json!(size);
    db.execute(
        "UPDATE dynamodb_exports SET description=?2 WHERE id=?1",
        params![job, description.to_string()],
    )?;
    Ok(json!({"ExportDescription":description}))
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let limit = limit(input, "MaxResults", 25, 25)?;
    let filter = input
        .get("TableArn")
        .map(|_| required(input, "TableArn"))
        .transpose()?;
    let scope = json!([ctx.account, ctx.region, filter]);
    let (cursor, watermark) = if let Some(token) = input.get("NextToken") {
        let invalid_token = || invalid("Invalid NextToken");
        let bytes = STANDARD
            .decode(token.as_str().ok_or_else(invalid_token)?)
            .map_err(|_| invalid_token())?;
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
                "SELECT coalesce(max(id),0) FROM dynamodb_exports",
                [],
                |r| r.get(0),
            )?,
        )
    };
    let mut stmt=db.prepare("SELECT id,description FROM dynamodb_exports WHERE account=?1 AND region=?2 AND id>?3 AND id<=?4 AND (?5 IS NULL OR table_arn=?5) ORDER BY id LIMIT ?6")?;
    let mut rows = stmt
        .query_map(
            params![
                ctx.account,
                ctx.region,
                cursor,
                watermark,
                filter,
                limit + 1
            ],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let last = rows.last().map(|r| r.0).unwrap_or(cursor);
    let summaries=rows.into_iter().map(|(_,s)| {let d:Value=serde_json::from_str(&s)?; Ok(json!({"ExportArn":d["ExportArn"],"ExportStatus":d["ExportStatus"],"ExportType":d["ExportType"]}))}).collect::<Result<Vec<Value>,serde_json::Error>>()?;
    let mut result = json!({"ExportSummaries":summaries});
    if more {
        result["NextToken"] = json!(
            STANDARD.encode(json!({"scope":scope,"cursor":last,"watermark":watermark}).to_string())
        );
    }
    Ok(result)
}

/// Advance bounded chunks for up to 100ms, rotating fairly across pending exports.
/// Embedded users should call this periodically alongside `expire`.
pub fn export_pending(store: &Store) -> Result<(), Error> {
    #[cfg(feature = "s3")]
    {
        let started = std::time::Instant::now();
        let mut ids = {
            let db = store.lock()?;
            let mut stmt=db.prepare("SELECT id FROM dynamodb_exports WHERE status='IN_PROGRESS' ORDER BY last_attempt,id")?;
            stmt.query_map([], |r| r.get::<_, i64>(0))?
                .collect::<Result<std::collections::VecDeque<_>, _>>()?
        };
        let mut failure = None;
        while let Some(id) = ids.pop_front() {
            let result = step(store, id);
            store.lock()?.execute(
                "UPDATE dynamodb_exports SET last_attempt=?2 WHERE id=?1",
                params![id, pitr::time()],
            )?;
            match result {
                Ok(true) => ids.push_back(id),
                Ok(false) => {}
                Err(error) => {
                    failure = Some(error);
                }
            }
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
fn step(store: &Store, id: i64) -> Result<bool, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row:Option<(String,String,String,i64,i64)>=tx.query_row("SELECT account,region,description,cursor,part FROM dynamodb_exports WHERE id=?1 AND status='IN_PROGRESS'",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
    let Some((account, region, document, mut cursor, part)) = row else {
        return Ok(false);
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let mut manifest = String::new();
    let mut d: Value = serde_json::from_str(&document)?;
    let bucket = required(&d, "S3Bucket")?.to_owned();
    if let Err(error) = crate::s3::destination_bucket(&tx, &ctx, &bucket) {
        d["ExportStatus"] = json!("FAILED");
        d["FailureCode"] = json!(error.code);
        d["FailureMessage"] = json!(error.message);
        d["EndTime"] = json!(pitr::time());
        tx.execute(
            "UPDATE dynamodb_exports SET status='FAILED',description=?2 WHERE id=?1",
            params![id, d.to_string()],
        )?;
        tx.execute("DELETE FROM dynamodb_export_items WHERE export_id=?1", [id])?;
        tx.commit()?;
        return Ok(false);
    }
    let prefix = d["S3Prefix"].as_str().expect("stored prefix");
    let export_id = required(&d, "ExportArn")?
        .rsplit('/')
        .next()
        .expect("export id");
    let root = format!(
        "{}AWSDynamoDB/{export_id}/",
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        }
    );
    let put = |key: &str, bytes: &[u8], encoding: Option<&str>| {
        crate::s3::put_delivery_object(&tx, &ctx, &bucket, key, bytes, encoding, None, None)
    };
    if part == 0 {
        put(&format!("{root}_started"), b"", None)?;
    }
    let mut stmt=tx.prepare("SELECT seq,item FROM dynamodb_export_items WHERE export_id=?1 AND seq>?2 ORDER BY seq LIMIT 256")?;
    let mut rows = stmt.query(params![id, cursor])?;
    let mut data = Vec::new();
    let mut count = 0;
    while let Some(row) = rows.next()? {
        cursor = row.get(0)?;
        let item: String = row.get(1)?;
        data.extend_from_slice(b"{\"Item\":");
        data.extend_from_slice(item.as_bytes());
        data.extend_from_slice(b"}\n");
        count += 1;
        if data.len() >= 1024 * 1024 {
            break;
        }
    }
    drop(rows);
    drop(stmt);
    if count > 0 || part == 0 {
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(&data)
            .map_err(|e| Error::internal(e.to_string()))?;
        let compressed = gzip.finish().map_err(|e| Error::internal(e.to_string()))?;
        let key = format!("{root}data/{part:08}.json.gz");
        put(&key, &compressed, Some("gzip"))?;
        let digest = Md5::digest(&compressed);
        manifest.push_str(&json!({"itemCount":count,"md5Checksum":STANDARD.encode(digest),"etag":format!("{digest:x}"),"dataFileS3Key":key}).to_string());
        manifest.push('\n');
    }
    let more: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM dynamodb_export_items WHERE export_id=?1 AND seq>?2)",
        params![id, cursor],
        |r| r.get(0),
    )?;
    tx.execute(
        "UPDATE dynamodb_exports SET manifest=manifest || ?2 WHERE id=?1",
        params![id, manifest],
    )?;
    if !more {
        let manifest: String = tx.query_row(
            "SELECT manifest FROM dynamodb_exports WHERE id=?1",
            [id],
            |r| r.get(0),
        )?;
        let end = pitr::time();
        let iso = |n: f64| {
            chrono::DateTime::from_timestamp_micros((n * 1_000_000.0) as i64)
                .expect("valid timestamp")
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        };
        let files = format!("{root}manifest-files.json");
        let summary=json!({"version":"2020-06-30","exportArn":d["ExportArn"],"startTime":iso(d["StartTime"].as_f64().unwrap()),"endTime":iso(end),"tableArn":d["TableArn"],"tableId":d["TableId"],"exportTime":iso(d["ExportTime"].as_f64().unwrap()),"s3Bucket":bucket,"s3Prefix":d["S3Prefix"],"s3SseAlgorithm":"AES256","s3SseKmsKeyId":null,"manifestFilesS3Key":files,"billedSizeBytes":d["BilledSizeBytes"],"itemCount":d["ItemCount"],"outputFormat":"DYNAMODB_JSON"}).to_string();
        for (name, body) in [
            ("manifest-files", manifest.as_bytes()),
            ("manifest-summary", summary.as_bytes()),
        ] {
            put(&format!("{root}{name}.json"), body, None)?;
            put(
                &format!("{root}{name}.checksum"),
                STANDARD.encode(Md5::digest(body)).as_bytes(),
                None,
            )?;
        }
        d["ExportStatus"] = json!("COMPLETED");
        d["EndTime"] = json!(end);
        d["ExportManifest"] = json!(format!("{root}manifest-summary.json"));
        tx.execute("DELETE FROM dynamodb_export_items WHERE export_id=?1", [id])?;
    }
    tx.execute(
        "UPDATE dynamodb_exports SET cursor=?2,part=?3,description=?4,status=?5 WHERE id=?1",
        params![
            id,
            cursor,
            part + 1,
            d.to_string(),
            required(&d, "ExportStatus")?
        ],
    )?;
    tx.commit()?;
    Ok(more)
}
