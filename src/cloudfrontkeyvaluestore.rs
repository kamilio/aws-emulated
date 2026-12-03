//! Persistent CloudFront KeyValueStore data, with a separately callable management catalog.
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_kvs_meta(id INTEGER PRIMARY KEY CHECK(id=1),owner TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS cloudfront_kvs_stores(partition TEXT NOT NULL,account TEXT NOT NULL,id TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(partition,account,id),UNIQUE(partition,account,name));")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_kvs_functions(token TEXT PRIMARY KEY,partition TEXT NOT NULL,account TEXT NOT NULL,arn TEXT NOT NULL,function TEXT NOT NULL,identity TEXT NOT NULL,released INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS cloudfront_kvs_function_store ON cloudfront_kvs_functions(partition,account,arn,released);")?;
    db.execute(
        "INSERT OR IGNORE INTO cloudfront_kvs_meta(id,owner) VALUES(1,?1)",
        [version()],
    )?;
    Ok(())
}
fn version() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_micros() as f64 / 1_000_000.0
}
fn error(code: &str, message: &str, status: StatusCode) -> Error {
    let mut e = Error::new(code, message);
    e.status = status;
    e
}
fn invalid(message: &str) -> Error {
    Error::new("ValidationException", message)
}
fn control_invalid(message: &str) -> Error {
    Error::new("InvalidArgument", message)
}
fn string<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .ok_or_else(|| invalid(&format!("{key} must be a string")))
}
fn document(
    db: &Connection,
    ctx: &Context,
    field: &str,
    identity: &str,
    control: bool,
) -> Result<Value, Error> {
    let row: Option<String>=db.query_row(&format!("SELECT document FROM cloudfront_kvs_stores WHERE partition=?1 AND account=?2 AND {field}=?3"),params![ctx.partition(),ctx.account,identity],|r|r.get(0)).optional()?;
    serde_json::from_str(&row.ok_or_else(|| {
        error(
            if control {
                "EntityNotFound"
            } else {
                "ResourceNotFoundException"
            },
            "Key value store does not exist",
            StatusCode::NOT_FOUND,
        )
    })?)
    .map_err(Into::into)
}
fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE cloudfront_kvs_stores SET document=?1 WHERE partition=?2 AND account=?3 AND id=?4",
        params![
            doc.to_string(),
            ctx.partition(),
            ctx.account,
            string(doc, "Id")?
        ],
    )?;
    Ok(())
}
pub fn catalog(store: &Store) -> Result<String, Error> {
    Ok(store.lock()?.query_row(
        "SELECT owner FROM cloudfront_kvs_meta WHERE id=1",
        [],
        |r| r.get(0),
    )?)
}
fn summary(doc: &Value) -> Value {
    let time = chrono::DateTime::from_timestamp_micros(
        (doc["LastModified"].as_f64().unwrap_or_default() * 1_000_000.0) as i64,
    )
    .expect("stored timestamp");
    json!({"Name":doc["Name"],"Id":doc["Id"],"ARN":doc["ARN"],"Comment":doc["Comment"],"Status":"READY","LastModifiedTime":time.to_rfc3339()})
}
fn tags(input: &Value) -> Result<Value, Error> {
    let mut values = serde_json::Map::new();
    if !input.is_null() {
        let rows = input["Items"]
            .as_array()
            .ok_or_else(|| Error::new("InvalidTagging", "Tags.Items must be a list"))?;
        for row in rows {
            let key = row["Key"]
                .as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.chars().count() <= 128
                        && !s.to_ascii_lowercase().starts_with("aws:")
                })
                .ok_or_else(|| Error::new("InvalidTagging", "Invalid tag key"))?;
            let value = row["Value"]
                .as_str()
                .filter(|s| s.chars().count() <= 256)
                .ok_or_else(|| Error::new("InvalidTagging", "Invalid tag value"))?;
            if values.insert(key.into(), json!(value)).is_some() {
                return Err(Error::new("InvalidTagging", "Duplicate tag key"));
            }
        }
    }
    if values.len() > 50 {
        return Err(Error::new("InvalidTagging", "At most 50 tags are allowed"));
    }
    Ok(Value::Object(values))
}
fn control_etag(doc: &Value, input: &Value) -> Result<(), Error> {
    if input["IfMatch"].as_str() == doc["ControlETag"].as_str() {
        return Ok(());
    }
    if !input["IfMatch"]
        .as_str()
        .is_some_and(|s| s.len() == 36 && uuid::Uuid::parse_str(s).is_ok())
    {
        return Err(Error::new(
            "InvalidIfMatchVersion",
            "If-Match is missing or invalid",
        ));
    }
    Err(error(
        "PreconditionFailed",
        "If-Match does not match the current store",
        StatusCode::PRECONDITION_FAILED,
    ))
}
fn id<'a>(ctx: &Context, arn: &'a str, control: bool) -> Result<&'a str, Error> {
    arn.strip_prefix(&format!(
        "arn:{}:cloudfront::{}:key-value-store/",
        ctx.partition(),
        ctx.account
    ))
    .filter(|s| !s.is_empty())
    .ok_or_else(|| {
        error(
            if control {
                "NoSuchResource"
            } else {
                "ResourceNotFoundException"
            },
            "Key value store does not exist",
            StatusCode::NOT_FOUND,
        )
    })
}
/// All metadata and tags commit in the same database as keys. Owner fences catalog replacement.
pub fn control(
    store: &Store,
    ctx: &Context,
    owner: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let actual: String = tx.query_row(
        "SELECT owner FROM cloudfront_kvs_meta WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if owner != actual {
        return Err(error(
            "ServiceUnavailable",
            "The discovered endpoint owns a different key value store catalog",
            StatusCode::SERVICE_UNAVAILABLE,
        ));
    }
    let output = match action {
        "AcquireFunction" | "ReleaseFunction" => function_reference(&tx, ctx, action, input)?,
        "Create" => {
            let name = input["Name"]
                .as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.len() <= 64
                        && s.bytes()
                            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
                })
                .ok_or_else(|| control_invalid("Invalid store name"))?;
            let comment = input
                .get("Comment")
                .map(|v| v.as_str().ok_or_else(|| control_invalid("Invalid comment")))
                .transpose()?
                .unwrap_or("");
            if comment.encode_utf16().count() > 128 {
                return Err(control_invalid("Comment exceeds 128 characters"));
            }
            if input.get("ImportSource").is_some() {
                return Err(control_invalid("ImportSource is not supported"));
            }
            let tags = tags(&input["Tags"])?;
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_kvs_stores WHERE partition=?1 AND account=?2 AND name=?3)",params![ctx.partition(),ctx.account,name],|r|r.get::<_,bool>(0))? {return Err(error("EntityAlreadyExists","Key value store already exists",StatusCode::CONFLICT))}
            let count: i64 = tx.query_row(
                "SELECT count(*) FROM cloudfront_kvs_stores WHERE partition=?1 AND account=?2",
                params![ctx.partition(), ctx.account],
                |r| r.get(0),
            )?;
            if count >= 200 {
                return Err(Error::new(
                    "EntityLimitExceeded",
                    "At most 200 key value stores are allowed",
                ));
            }
            let identifier = version();
            let time = now();
            let doc = json!({"Name":name,"Id":identifier,"ARN":format!("arn:{}:cloudfront::{}:key-value-store/{identifier}",ctx.partition(),ctx.account),"Comment":comment,"Created":time,"LastModified":time,"ControlETag":version(),"DataETag":version(),"Tags":tags,"Items":{}});
            tx.execute("INSERT INTO cloudfront_kvs_stores(partition,account,id,name,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.partition(),ctx.account,identifier,name,doc.to_string()])?;
            json!({"Document":summary(&doc),"ETag":doc["ControlETag"]})
        }
        "List" => {
            let max = input
                .get("MaxItems")
                .map(|v| {
                    v.as_str()
                        .and_then(|s| s.parse::<i32>().ok())
                        .or_else(|| v.as_i64().and_then(|n| i32::try_from(n).ok()))
                })
                .unwrap_or(Some(100))
                .ok_or_else(|| control_invalid("MaxItems must be an integer"))?;
            let marker = input["Marker"].as_str().unwrap_or("");
            let status = input["Status"].as_str().unwrap_or("");
            let mut stmt=tx.prepare("SELECT document FROM cloudfront_kvs_stores WHERE partition=?1 AND account=?2 AND name>?3 ORDER BY name")?;
            let mut rows = Vec::new();
            for raw in stmt.query_map(params![ctx.partition(), ctx.account, marker], |r| {
                r.get::<_, String>(0)
            })? {
                if status.is_empty() || status == "READY" {
                    rows.push(summary(&serde_json::from_str::<Value>(&raw?)?));
                }
            }
            let more = max > 0 && rows.len() > max as usize;
            if more {
                rows.truncate(max as usize);
            }
            let next = if more {
                rows.last().unwrap()["Name"].as_str().unwrap_or("")
            } else {
                ""
            };
            json!({"Items":rows,"Quantity":rows.len(),"MaxItems":max,"NextMarker":next})
        }
        "Describe" | "Update" | "Delete" => {
            let name = input["Name"]
                .as_str()
                .ok_or_else(|| control_invalid("Name is required"))?;
            let mut doc = document(&tx, ctx, "name", name, true)?;
            if action == "Update" {
                control_etag(&doc, input)?;
            }
            if action == "Delete" {
                let referenced: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_kvs_functions WHERE partition=?1 AND account=?2 AND arn=?3 AND released=0)",params![ctx.partition(),ctx.account,doc["ARN"].as_str().unwrap()],|r|r.get(0))?;
                if referenced {
                    return Err(error(
                        "CannotDeleteEntityWhileInUse",
                        "Key value store is associated with a function",
                        StatusCode::CONFLICT,
                    ));
                }
                control_etag(&doc, input)?;
                tx.execute("DELETE FROM cloudfront_kvs_stores WHERE partition=?1 AND account=?2 AND name=?3",params![ctx.partition(),ctx.account,name])?;
                json!({})
            } else {
                if action == "Update" {
                    let comment = input["Comment"]
                        .as_str()
                        .filter(|s| s.encode_utf16().count() <= 128)
                        .ok_or_else(|| {
                            control_invalid(
                                "Comment is required and must not exceed 128 characters",
                            )
                        })?;
                    doc["Comment"] = json!(comment);
                    doc["ControlETag"] = json!(version());
                    doc["LastModified"] = json!(now());
                    save(&tx, ctx, &doc)?;
                }
                json!({"Document":summary(&doc),"ETag":doc["ControlETag"]})
            }
        }
        "Tags" | "Tag" | "Untag" => {
            let arn = input["Resource"]
                .as_str()
                .ok_or_else(|| control_invalid("Resource is required"))?;
            let mut doc = document(&tx, ctx, "id", id(ctx, arn, true)?, true).map_err(|e| {
                if e.code == "EntityNotFound" {
                    error(
                        "NoSuchResource",
                        "Key value store does not exist",
                        StatusCode::NOT_FOUND,
                    )
                } else {
                    e
                }
            })?;
            if action == "Tag" {
                doc["Tags"]
                    .as_object_mut()
                    .unwrap()
                    .extend(tags(&input["Tags"])?.as_object().unwrap().clone());
            }
            if action == "Untag" {
                for key in input["TagKeys"]["Items"]
                    .as_array()
                    .ok_or_else(|| control_invalid("TagKeys.Items must be a list"))?
                {
                    doc["Tags"].as_object_mut().unwrap().remove(
                        key.as_str()
                            .ok_or_else(|| control_invalid("Tag keys must be strings"))?,
                    );
                }
            }
            if doc["Tags"].as_object().unwrap().len() > 50 {
                return Err(Error::new("InvalidTagging", "At most 50 tags are allowed"));
            }
            if action != "Tags" {
                save(&tx, ctx, &doc)?;
            }
            json!({"Items":doc["Tags"].as_object().unwrap().iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()})
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(output)
}
// Release receipts fence delayed acquisitions, including release-before-acquire after cancellation.
fn function_reference(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let token = string(input, "Token")?;
    let identity = string(input, "Identity")?;
    if uuid::Uuid::parse_str(token).is_err() || uuid::Uuid::parse_str(identity).is_err() {
        return Err(control_invalid("Invalid function admission identity"));
    }
    let function = string(input, "Function")?;
    function
        .strip_prefix(&format!(
            "arn:{}:cloudfront::{}:function/",
            ctx.partition(),
            ctx.account
        ))
        .filter(|n| {
            !n.is_empty()
                && n.len() <= 64
                && n.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
        .ok_or_else(|| control_invalid("Function must belong to this account and partition"))?;
    let arn = string(input, "KeyValueStoreARN")?;
    let store_id = id(ctx, arn, true)?;
    let existing:Option<(String,String,String,String,String,bool)> = db.query_row("SELECT partition,account,arn,function,identity,released FROM cloudfront_kvs_functions WHERE token=?1",[token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    if let Some((partition, account, saved_arn, saved_function, saved_identity, released)) =
        existing
    {
        if partition != ctx.partition()
            || account != ctx.account
            || saved_arn != arn
            || saved_function != function
            || saved_identity != identity
        {
            return Err(control_invalid(
                "Function admission token belongs to a different resource",
            ));
        }
        if action == "AcquireFunction" && released {
            return Err(error(
                "OperationAborted",
                "Function admission was already released",
                StatusCode::CONFLICT,
            ));
        }
    }
    if action == "AcquireFunction" {
        document(db, ctx, "id", store_id, true)?;
        let count:i64=db.query_row("SELECT count(DISTINCT identity) FROM cloudfront_kvs_functions WHERE partition=?1 AND account=?2 AND arn=?3 AND released=0 AND identity!=?4",params![ctx.partition(),ctx.account,arn,identity],|r|r.get(0))?;
        if count >= 10 {
            return Err(Error::new(
                "TooManyFunctionsAssociatedToKeyValueStore",
                "A store can be associated with at most 10 functions",
            ));
        }
    }
    db.execute("INSERT INTO cloudfront_kvs_functions VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(token) DO UPDATE SET released=excluded.released",params![token,ctx.partition(),ctx.account,arn,function,identity,action=="ReleaseFunction"])?;
    Ok(json!({"Token":token,"Identity":identity,"Function":function,"KeyValueStoreARN":arn}))
}
fn size(doc: &Value) -> Value {
    let items = doc["Items"].as_object().unwrap();
    json!({"ItemCount":items.len(),"TotalSizeInBytes":items.iter().map(|(k,v)|k.len()+v.as_str().unwrap().len()).sum::<usize>()})
}
fn key(input: &Value) -> Result<&str, Error> {
    let key = string(input, "Key")?;
    if key.is_empty() || key.chars().count() > 1024 {
        return Err(invalid("Key must contain 1 to 1024 characters"));
    }
    Ok(key)
}
fn write_key(key: &str) -> Result<(), Error> {
    if key.len() > 512 {
        return Err(invalid("Key exceeds 512 UTF-8 bytes"));
    }
    Ok(())
}
/// Execute an AWS data-plane operation with atomic ETag checks and batched mutations.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let arn = string(input, "KvsARN")?;
    if arn.is_empty() || arn.chars().count() > 2048 {
        return Err(invalid("Invalid KvsARN length"));
    }
    // Model validation precedes resource lookup, as on the AWS wire API.
    let mut puts = Vec::new();
    let mut deletes = Vec::new();
    let mut max = 10;
    match action {
        "DescribeKeyValueStore" => {}
        "GetKey" => {
            key(input)?;
        }
        "ListKeys" => {
            max = input
                .get("MaxResults")
                .filter(|v| !v.is_null())
                .map(Value::as_u64)
                .unwrap_or(Some(10))
                .filter(|n| (1..=50).contains(n))
                .ok_or_else(|| invalid("MaxResults must be between 1 and 50"))?
                as usize;
            if input.get("NextToken").is_some_and(|v| !v.is_null()) {
                string(input, "NextToken")?;
            }
        }
        "PutKey" | "DeleteKey" | "UpdateKeys" => {
            match action {
                "PutKey" => puts.push((key(input)?, string(input, "Value")?)),
                "DeleteKey" => deletes.push(key(input)?),
                _ => {
                    if let Some(values) = input.get("Puts").filter(|v| !v.is_null()) {
                        for row in values
                            .as_array()
                            .ok_or_else(|| invalid("Puts must be a list"))?
                        {
                            puts.push((key(row)?, string(row, "Value")?));
                        }
                    }
                    if let Some(values) = input.get("Deletes").filter(|v| !v.is_null()) {
                        for row in values
                            .as_array()
                            .ok_or_else(|| invalid("Deletes must be a list"))?
                        {
                            deletes.push(key(row)?);
                        }
                    }
                    if puts.len() + deletes.len() > 50 {
                        return Err(invalid("At most 50 key updates are allowed"));
                    }
                }
            }
            string(input, "IfMatch")?;
        }
        _ => return Err(Error::unsupported(action)),
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut doc = document(&tx, ctx, "id", id(ctx, arn, false)?, false)?;
    let output = match action {
        "DescribeKeyValueStore" => {
            let mut out = size(&doc);
            out["KvsARN"] = json!(arn);
            out["Created"] = doc["Created"].clone();
            out["LastModified"] = doc["LastModified"].clone();
            out["Status"] = json!("READY");
            out["ETag"] = doc["DataETag"].clone();
            out
        }
        "GetKey" => {
            let key = key(input)?;
            let value = doc["Items"].get(key).ok_or_else(|| {
                error(
                    "ResourceNotFoundException",
                    "Key does not exist",
                    StatusCode::NOT_FOUND,
                )
            })?;
            let mut out = size(&doc);
            out["Key"] = json!(key);
            out["Value"] = value.clone();
            out
        }
        "ListKeys" => {
            let after = match input
                .get("NextToken")
                .filter(|v| !v.is_null() && v.as_str() != Some(""))
            {
                None => None,
                Some(value) => {
                    let token = value
                        .as_str()
                        .ok_or_else(|| invalid("NextToken must be a string"))?;
                    let bytes = URL_SAFE_NO_PAD
                        .decode(token)
                        .map_err(|_| invalid("Invalid NextToken"))?;
                    let page: Value =
                        serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid NextToken"))?;
                    if page["arn"] != arn || page["last"].as_str().is_none() {
                        return Err(invalid("Invalid NextToken"));
                    }
                    Some(page["last"].as_str().unwrap().to_owned())
                }
            };
            let mut rows = doc["Items"]
                .as_object()
                .unwrap()
                .iter()
                .filter(|(k, _)| {
                    after
                        .as_ref()
                        .is_none_or(|last| k.encode_utf16().cmp(last.encode_utf16()).is_gt())
                })
                .collect::<Vec<_>>();
            rows.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            let more = rows.len() > max;
            rows.truncate(max);
            let mut out = json!({"Items":rows.iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()});
            if more {
                out["NextToken"] = json!(
                    URL_SAFE_NO_PAD
                        .encode(json!({"arn":arn,"last":rows.last().unwrap().0}).to_string())
                )
            }
            out
        }
        "PutKey" | "DeleteKey" | "UpdateKeys" => {
            if string(input, "IfMatch")? != string(&doc, "DataETag")? {
                return Err(invalid(
                    "Pre-Condition failed during update of Key-Value-Store",
                ));
            }
            // The wire model validates every row; the final put for each key wins.
            let puts = puts
                .into_iter()
                .collect::<std::collections::BTreeMap<_, _>>();
            for (key, value) in &puts {
                write_key(key)?;
                if value.len() > 1024 {
                    return Err(invalid("Value exceeds 1024 UTF-8 bytes"));
                }
            }
            for key in &deletes {
                write_key(key)?;
            }
            let items = doc["Items"].as_object_mut().unwrap();
            for (key, value) in puts {
                items.insert(key.into(), json!(value));
            }
            for key in deletes {
                if items.remove(key).is_none() && action == "DeleteKey" {
                    return Err(error(
                        "ResourceNotFoundException",
                        "Key does not exist",
                        StatusCode::NOT_FOUND,
                    ));
                }
            }
            let mut out = size(&doc);
            if out["TotalSizeInBytes"].as_u64().unwrap() > 5 * 1024 * 1024 {
                return Err(error(
                    "ServiceQuotaExceededException",
                    "Store exceeds 5 MiB",
                    StatusCode::PAYMENT_REQUIRED,
                ));
            }
            doc["DataETag"] = json!(version());
            doc["LastModified"] = json!(now());
            save(&tx, ctx, &doc)?;
            out["ETag"] = doc["DataETag"].clone();
            out
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    // Keep the AWS header value in the library result; the HTTP adapter moves it into ETag.
    Ok(output)
}
fn decode(value: &str) -> Result<String, Error> {
    let bytes = value.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'%'
            && (i + 2 >= bytes.len() || !bytes[i + 1..i + 3].iter().all(u8::is_ascii_hexdigit))
        {
            return Err(invalid("Invalid percent encoding"));
        }
    }
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|s| s.into_owned())
        .map_err(|_| invalid("Path must be UTF-8"))
}
pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let target = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if target.starts_with("AwsEmulatedCloudFrontKeyValueStore.") {
        return true;
    }
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let query: Vec<_> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()).collect();
    if auth.starts_with("AWS ") || query.iter().any(|(k, _)| k == "AWSAccessKeyId") {
        return false;
    }
    // SigV4a omits the region, so the service is relative to aws4_request.
    let scope_service = |credential: &str| {
        credential
            .split(',')
            .next()
            .unwrap_or_default()
            .trim()
            .rsplit('/')
            .nth(1)
            .map(str::to_owned)
    };
    let service = auth
        .split("Credential=")
        .nth(1)
        .and_then(scope_service)
        .or_else(|| {
            query
                .iter()
                .find(|(k, _)| k == "X-Amz-Credential")
                .and_then(|(_, value)| scope_service(value))
        });
    uri.path().starts_with("/key-value-stores/")
        && service.is_none_or(|s| s == "cloudfront-keyvaluestore")
}
/// REST JSON data plane and the discovery-only management transport.
pub fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let result = (|| {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let target = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if target.starts_with("AwsEmulatedCloudFrontKeyValueStore.") {
            if *method != Method::POST {
                return Err(invalid("Internal operations require POST"));
            }
            return match target {
                "AwsEmulatedCloudFrontKeyValueStore.Catalog" => {
                    Ok(json!({"Owner":catalog(store)?}))
                }
                "AwsEmulatedCloudFrontKeyValueStore.Control" => {
                    let input: Value =
                        serde_json::from_slice(&body).map_err(|_| invalid("Malformed JSON"))?;
                    control(
                        store,
                        &ctx,
                        string(&input, "Owner")?,
                        string(&input, "Action")?,
                        &input["Input"],
                    )
                }
                _ => Err(Error::unsupported(target)),
            };
        }
        let segments = uri
            .path()
            .strip_prefix("/key-value-stores/")
            .ok_or_else(|| invalid("Invalid request path"))?
            .split('/')
            .map(decode)
            .collect::<Result<Vec<_>, _>>()?;
        let action = match (method, segments.as_slice()) {
            (&Method::GET, [_]) => "DescribeKeyValueStore",
            (&Method::GET, [_, keys]) if keys == "keys" => "ListKeys",
            (&Method::POST, [_, keys]) if keys == "keys" => "UpdateKeys",
            (&Method::GET, [_, keys, _]) if keys == "keys" => "GetKey",
            (&Method::PUT, [_, keys, _]) if keys == "keys" => "PutKey",
            (&Method::DELETE, [_, keys, _]) if keys == "keys" => "DeleteKey",
            _ => return Err(invalid("Invalid operation path or method")),
        };
        if action == "UpdateKeys" && body.len() > 3 * 1024 * 1024 {
            return Err(invalid("Request exceeds 3 MiB"));
        }
        let mut input = if !matches!(action, "PutKey" | "UpdateKeys")
            || body.iter().all(u8::is_ascii_whitespace)
        {
            json!({})
        } else {
            serde_json::from_slice::<Value>(&body).map_err(|_| invalid("Malformed JSON"))?
        };
        let map = input
            .as_object_mut()
            .ok_or_else(|| invalid("Request body must be an object"))?;
        for key in ["KvsARN", "Key", "IfMatch", "NextToken", "MaxResults"] {
            map.remove(key);
        }
        map.insert("KvsARN".into(), json!(segments[0]));
        if segments.len() == 3 {
            map.insert("Key".into(), json!(segments[2]));
        }
        if let Some(etag) = headers.get("if-match") {
            map.insert(
                "IfMatch".into(),
                json!(
                    etag.to_str()
                        .map_err(|_| invalid("Invalid If-Match header"))?
                ),
            );
        }
        for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        {
            if key == "MaxResults" {
                map.insert(
                    key.into_owned(),
                    json!(
                        value
                            .parse::<u64>()
                            .map_err(|_| invalid("Invalid MaxResults"))?
                    ),
                );
            } else if key == "NextToken" {
                map.insert(key.into_owned(), json!(value));
            }
        }
        handle(store, &ctx, action, &input)
    })();
    match result {
        Ok(mut value) => {
            let etag = value.as_object_mut().and_then(|v| v.remove("ETag"));
            // Internal control responses carry their ETag in JSON for the CloudFront adapter.
            if headers
                .get("x-amz-target")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.starts_with("AwsEmulatedCloudFrontKeyValueStore."))
            {
                if let Some(etag) = etag {
                    value["ETag"] = etag;
                }
                return axum::Json(value).into_response();
            }
            let mut response = axum::Json(value).into_response();
            if let Some(etag) = etag.and_then(|v| v.as_str().map(str::to_owned)) {
                response
                    .headers_mut()
                    .insert("etag", etag.parse().expect("generated ETag"));
            }
            response
        }
        Err(mut e) => {
            let internal = headers
                .get("x-amz-target")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.starts_with("AwsEmulatedCloudFrontKeyValueStore."));
            if !internal && e.code == "InternalError" {
                e.code = "InternalServerException".into();
            }
            e.json_response()
        }
    }
}
/// Embed the data plane without any CloudFront viewer listener.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::State;
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                http(&store, &ctx, &method, &uri, &headers, body)
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(128 * 1024 * 1024))
        .with_state(store))
}
