//! Persistent DEVELOPMENT/LIVE function management and owned KeyValueStore associations.
use super::*;
use crate::discovery::Discovery;
use base64::{Engine, engine::general_purpose::STANDARD};
mod stores;
pub use stores::reconcile;

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_functions(partition TEXT NOT NULL,account TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(partition,account,name));
        CREATE TABLE IF NOT EXISTS cloudfront_function_stores(token TEXT PRIMARY KEY,partition TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,stage TEXT NOT NULL,identity TEXT NOT NULL,arn TEXT NOT NULL,state TEXT NOT NULL,expires INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS cloudfront_function_store_resource ON cloudfront_function_stores(partition,account,name,stage);")?;
    Ok(())
}
fn missing() -> Error {
    error(
        "NoSuchFunctionExists",
        "The specified function does not exist",
        StatusCode::NOT_FOUND,
    )
}
fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Option<Value>, Error> {
    db.query_row(
        "SELECT document FROM cloudfront_functions WHERE partition=?1 AND account=?2 AND name=?3",
        params![ctx.partition(), ctx.account, name],
        |r| r.get::<_, String>(0),
    )
    .optional()?
    .map(|s| serde_json::from_str(&s).map_err(Into::into))
    .transpose()
}
fn name(value: &str) -> Result<&str, Error> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return Err(invalid("Invalid function name"));
    }
    Ok(value)
}
fn stage(value: &str) -> Result<&str, Error> {
    match value {
        "" | "DEVELOPMENT" => Ok("DEVELOPMENT"),
        "LIVE" => Ok("LIVE"),
        _ => Err(invalid("Stage must be DEVELOPMENT or LIVE")),
    }
}
fn version(input: &Value, doc: &Value) -> Result<(), Error> {
    if input["IfMatch"].as_str() != doc["ETag"].as_str() {
        return Err(Error::new(
            "InvalidIfMatchVersion",
            "The If-Match version is missing or not valid for the resource",
        ));
    }
    Ok(())
}
fn summary(doc: &Value) -> Value {
    let mut value = doc.clone();
    value.as_object_mut().unwrap().remove("Code");
    value.as_object_mut().unwrap().remove("ETag");
    value
}
fn output(doc: &Value) -> Output {
    Output::new("FunctionSummary", summary(doc)).version(text(doc, "ETag").into())
}
fn selected(doc: &Value) -> Option<&str> {
    items(&doc["FunctionConfig"]["KeyValueStoreAssociations"])
        .first()
        .and_then(|v| v["KeyValueStoreARN"].as_str())
}

pub(super) struct Request {
    action: &'static str,
    input: Value,
}
pub(super) fn request(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    root: &str,
    input: &Value,
    query: &Value,
) -> Result<Option<Request>, Error> {
    let path = uri.path().strip_prefix("/2020-05-31/").unwrap_or_default();
    let segments: Vec<_> = path.split('/').collect();
    let mut value = if input.is_object() {
        input.clone()
    } else {
        json!({})
    };
    let action = if segments[0] == "function" {
        let (action, expected) = match (method.as_str(), segments.as_slice()) {
            ("POST", ["function"]) => ("Create", "CreateFunctionRequest"),
            ("GET", ["function"]) => ("List", ""),
            ("GET", ["function", _]) => ("Code", ""),
            ("GET", ["function", _, "describe"]) => ("Describe", ""),
            ("PUT", ["function", _]) => ("Update", "UpdateFunctionRequest"),
            ("POST", ["function", _, "publish"]) => ("Publish", ""),
            ("DELETE", ["function", _]) => ("Delete", ""),
            _ => return Err(Error::unsupported(path)),
        };
        if !expected.is_empty() && root != expected {
            return Err(invalid(format!("Expected {expected}")));
        }
        if segments.len() > 1 {
            value["Name"] = json!(
                percent_encoding::percent_decode_str(segments[1])
                    .decode_utf8()
                    .map_err(|_| invalid("Name must be UTF-8"))?
            );
        }
        for key in ["Stage", "Marker", "MaxItems"] {
            value[key] = query[key].clone();
        }
        action
    } else if path == "tagging" && text(query, "Resource").contains(":function/") {
        value["Resource"] = query["Resource"].clone();
        match (method.as_str(), text(query, "Operation"), root) {
            ("GET", _, _) => "Tags",
            ("POST", "Tag", "Tags") => "Tag",
            ("POST", "Untag", "TagKeys") => "Untag",
            _ => return Err(invalid("Invalid tagging operation")),
        }
    } else {
        return Ok(None);
    };
    value["IfMatch"] = headers
        .get("if-match")
        .and_then(|v| v.to_str().ok())
        .map(|s| json!(s))
        .unwrap_or(Value::Null);
    Ok(Some(Request {
        action,
        input: value,
    }))
}
struct Write {
    name: String,
    identity: String,
    stage: &'static str,
    expected: Option<String>,
    document: Value,
    tags: Option<Value>,
}
fn prepare(store: &Store, ctx: &Context, request: &Request) -> Result<Option<Write>, Error> {
    if !matches!(request.action, "Create" | "Update" | "Publish") {
        return Ok(None);
    }
    let input = &request.input;
    let name = name(required(input, "Name")?)?;
    let existing = load(&*store.lock()?, ctx, name)?;
    if request.action == "Create" && existing.is_some() {
        return Err(error(
            "FunctionAlreadyExists",
            "A function with this name already exists",
            StatusCode::CONFLICT,
        ));
    }
    if request.action != "Create" {
        version(
            input,
            &existing.as_ref().ok_or_else(missing)?["DEVELOPMENT"],
        )?;
    }
    let identity = existing
        .as_ref()
        .map(|d| text(d, "Identity").to_owned())
        .unwrap_or_else(etag);
    let expected = existing
        .as_ref()
        .map(|d| text(&d["DEVELOPMENT"], "ETag").to_owned());
    let mut doc = if request.action == "Publish" {
        existing.as_ref().unwrap()["DEVELOPMENT"].clone()
    } else {
        let mut config = input["FunctionConfig"].clone();
        let comment = config["Comment"]
            .as_str()
            .ok_or_else(|| invalid("Comment is required"))?;
        if comment.chars().count() > 128 {
            return Err(invalid("Comment exceeds 128 characters"));
        }
        if !matches!(
            text(&config, "Runtime"),
            "cloudfront-js-1.0" | "cloudfront-js-2.0"
        ) {
            return Err(invalid(
                "Runtime must be cloudfront-js-1.0 or cloudfront-js-2.0",
            ));
        }
        control::quantity(&config)?;
        let associations = items(&config["KeyValueStoreAssociations"]);
        if associations.len() > 1 {
            return Err(invalid(
                "A function can reference at most one key value store",
            ));
        }
        if !associations.is_empty() {
            if text(&config, "Runtime") != "cloudfront-js-2.0" {
                return Err(invalid("Key value stores require cloudfront-js-2.0"));
            }
            required(&associations[0], "KeyValueStoreARN")?;
        } else {
            config
                .as_object_mut()
                .unwrap()
                .remove("KeyValueStoreAssociations");
        }
        let code = required(input, "FunctionCode")?;
        let bytes = STANDARD
            .decode(code.trim())
            .map_err(|_| invalid("FunctionCode must be base64"))?;
        if bytes.is_empty() || bytes.len() > 40960 {
            return Err(invalid("FunctionCode must contain 1 to 40960 bytes"));
        }
        json!({"Name":name,"Status":"UNPUBLISHED","FunctionConfig":config,"Code":code,
            "FunctionMetadata":{"FunctionARN":format!("arn:{}:cloudfront::{}:function/{name}",ctx.partition(),ctx.account),
                "CreatedTime":existing.as_ref().map(|v|v["DEVELOPMENT"]["FunctionMetadata"]["CreatedTime"].clone()).unwrap_or_else(||json!(now()))}})
    };
    let stage = if request.action == "Publish" {
        "LIVE"
    } else {
        "DEVELOPMENT"
    };
    doc["FunctionMetadata"]["Stage"] = json!(stage);
    doc["FunctionMetadata"]["LastModifiedTime"] = json!(now());
    doc["ETag"] = json!(etag());
    if stage == "LIVE" {
        doc["Status"] = json!("DEPLOYED");
    }
    let tags = if request.action == "Create" {
        Some(control::tags(&input["Tags"])?)
    } else {
        None
    };
    Ok(Some(Write {
        name: name.into(),
        identity,
        stage,
        expected,
        document: doc,
        tags,
    }))
}
impl Write {
    fn save(&self, db: &Connection, ctx: &Context, token: Option<&str>) -> Result<Output, Error> {
        let current = load(db, ctx, &self.name)?;
        let mut entry = match (&self.expected, current) {
            (None, None) => json!({"Identity":self.identity,"Tags":self.tags}),
            (None, Some(_)) => {
                return Err(error(
                    "FunctionAlreadyExists",
                    "A function with this name already exists",
                    StatusCode::CONFLICT,
                ));
            }
            (Some(expected), Some(doc)) => {
                if text(&doc, "Identity") != self.identity
                    || text(&doc["DEVELOPMENT"], "ETag") != expected
                {
                    return Err(Error::new(
                        "InvalidIfMatchVersion",
                        "The function changed during this request",
                    ));
                }
                doc
            }
            (Some(_), None) => return Err(missing()),
        };
        entry[self.stage] = self.document.clone();
        stores::bind(db, ctx, self, token)?;
        db.execute("INSERT INTO cloudfront_functions VALUES(?1,?2,?3,?4) ON CONFLICT(partition,account,name) DO UPDATE SET document=excluded.document",params![ctx.partition(),ctx.account,self.name,entry.to_string()])?;
        let mut out = output(&self.document);
        // The AWS UpdateFunction model spells this response header with two t's.
        if self.stage == "DEVELOPMENT"
            && self.expected.is_some()
            && let Some((header, _)) = &mut out.etag
        {
            *header = "ettag";
        }
        Ok(if self.expected.is_none() {
            out.created(format!("/2020-05-31/function/{}", self.name))
        } else {
            out
        })
    }
}
fn execute(
    store: &Store,
    ctx: &Context,
    request: &Request,
    write: Option<&Write>,
    token: Option<&str>,
) -> Result<Output, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let out = if let Some(write) = write {
        write.save(&tx, ctx, token)?
    } else {
        read_or_delete(&tx, ctx, request)?
    };
    tx.commit()?;
    Ok(out)
}
fn read_or_delete(db: &Connection, ctx: &Context, request: &Request) -> Result<Output, Error> {
    let input = &request.input;
    if request.action == "List" {
        let filter = text(input, "Stage");
        if !filter.is_empty() {
            stage(filter)?;
        }
        let max = if input["MaxItems"].is_null() {
            100
        } else {
            text(input, "MaxItems")
                .parse::<i32>()
                .map_err(|_| invalid("MaxItems must be an integer"))?
        };
        let marker = text(input, "Marker");
        let (marker_name, marker_stage) = match marker.split_once("::") {
            Some((name, value)) => (name, Some(stage(value)?)),
            None => (marker, None),
        };
        let mut rows = Vec::new();
        let mut statement=db.prepare("SELECT document FROM cloudfront_functions WHERE partition=?1 AND account=?2 AND name>=?3 ORDER BY name")?;
        for row in statement.query_map(params![ctx.partition(), ctx.account, marker_name], |r| {
            r.get::<_, String>(0)
        })? {
            let value: Value = serde_json::from_str(&row?)?;
            for stage in ["DEVELOPMENT", "LIVE"] {
                let after = text(&value[stage], "Name") > marker_name
                    || (text(&value[stage], "Name") == marker_name
                        && marker_stage.is_some_and(|last| stage > last));
                if after && (filter.is_empty() || filter == stage) && !value[stage].is_null() {
                    rows.push(summary(&value[stage]));
                }
            }
        }
        let more = max > 0 && rows.len() > max as usize;
        if more {
            rows.truncate(max as usize);
        }
        let next = if more {
            let last = rows.last().unwrap();
            // Include the stage when a page can split the two versions of one function.
            if filter.is_empty() {
                format!(
                    "{}::{}",
                    text(last, "Name"),
                    text(&last["FunctionMetadata"], "Stage")
                )
            } else {
                text(last, "Name").to_owned()
            }
        } else {
            String::new()
        };
        return Ok(Output::new(
            "FunctionList",
            json!({"MaxItems":max,"Quantity":rows.len(),"NextMarker":next,"Items":rows}),
        ));
    }
    let tagging = matches!(request.action, "Tags" | "Tag" | "Untag");
    let name = if tagging {
        text(input, "Resource")
            .strip_prefix(&format!(
                "arn:{}:cloudfront::{}:function/",
                ctx.partition(),
                ctx.account
            ))
            .ok_or_else(|| {
                error(
                    "NoSuchResource",
                    "Resource does not exist",
                    StatusCode::NOT_FOUND,
                )
            })?
    } else {
        name(required(input, "Name")?)?
    };
    let mut entry = load(db, ctx, name)?.ok_or_else(|| {
        if tagging {
            error(
                "NoSuchResource",
                "Resource does not exist",
                StatusCode::NOT_FOUND,
            )
        } else {
            missing()
        }
    })?;
    if tagging {
        match request.action {
            "Tags" => {
                return Ok(Output::new(
                    "Tags",
                    json!({"Items":entry["Tags"].as_object().unwrap().iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
                ));
            }
            "Tag" => entry["Tags"]
                .as_object_mut()
                .unwrap()
                .extend(control::tags(input)?.as_object().unwrap().clone()),
            "Untag" => {
                for key in items(input) {
                    entry["Tags"].as_object_mut().unwrap().remove(
                        key.as_str()
                            .ok_or_else(|| invalid("Tag keys must be strings"))?,
                    );
                }
            }
            _ => unreachable!(),
        }
        if entry["Tags"].as_object().unwrap().len() > 50 {
            return Err(Error::new("InvalidTagging", "At most 50 tags are allowed"));
        }
        db.execute("UPDATE cloudfront_functions SET document=?1 WHERE partition=?2 AND account=?3 AND name=?4",params![entry.to_string(),ctx.partition(),ctx.account,name])?;
        return Ok(Output::empty(StatusCode::NO_CONTENT));
    }
    if request.action == "Delete" {
        version(input, &entry["DEVELOPMENT"])?;
        stores::release(db, ctx, name, None)?;
        db.execute(
            "DELETE FROM cloudfront_functions WHERE partition=?1 AND account=?2 AND name=?3",
            params![ctx.partition(), ctx.account, name],
        )?;
        return Ok(Output::empty(StatusCode::NO_CONTENT));
    }
    let doc = &entry[stage(text(input, "Stage"))?];
    if doc.is_null() {
        return Err(missing());
    }
    if request.action == "Code" {
        let mut out = Output::empty(StatusCode::OK).version(text(doc, "ETag").into());
        out.body = Some(Bytes::from(
            STANDARD
                .decode(text(doc, "Code").trim())
                .map_err(|_| Error::internal("Invalid stored function code"))?,
        ));
        return Ok(out);
    }
    Ok(output(doc))
}
pub(super) fn local(store: &Store, ctx: &Context, request: Request) -> Result<Output, Error> {
    let result = (|| {
        let write = prepare(store, ctx, &request)?;
        let admission = write
            .as_ref()
            .map(|w| stores::prepare(store, ctx, w))
            .transpose()?
            .flatten();
        if let Some(a) = &admission {
            a.acquire_local()?;
        }
        execute(
            store,
            ctx,
            &request,
            write.as_ref(),
            admission.as_ref().map(|a| a.token()),
        )
    })();
    if !matches!(request.action, "Code" | "Describe" | "List" | "Tags")
        && let Err(error) = stores::reconcile_local(store)
    {
        tracing::warn!(%error,"Function store cleanup will retry");
    }
    result
}
pub(super) async fn dispatch(
    store: &Store,
    ctx: &Context,
    discovery: Option<&Discovery>,
    request: Request,
) -> Result<Output, Error> {
    let result = async {
        let write = prepare(store, ctx, &request)?;
        let admission = write
            .as_ref()
            .map(|w| stores::prepare(store, ctx, w))
            .transpose()?
            .flatten();
        if let Some(a) = &admission {
            a.acquire(discovery).await?;
        }
        execute(
            store,
            ctx,
            &request,
            write.as_ref(),
            admission.as_ref().map(|a| a.token()),
        )
    }
    .await;
    if !matches!(request.action, "Code" | "Describe" | "List" | "Tags")
        && let Err(error) = reconcile(store, discovery).await
    {
        tracing::warn!(%error,"Function store cleanup will retry");
    }
    result
}
