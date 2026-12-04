//! EventBridge V2 buses, subscribers and delivery, isolated from the original API.
pub mod wire;
mod subscribers;
mod shapes;
mod filters;
mod delivery;
pub mod sources;
mod webhooks;
pub use webhooks::ingest::{host_id as webhook_host_id, http as webhook_http};
pub use sources::accept_service_event;
pub use delivery::worker;
use crate::{Context, Error, Store, discovery::Discovery};
use axum::http::StatusCode;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS eventbridgev2_buses(
        account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,arn TEXT NOT NULL UNIQUE,
        document TEXT NOT NULL,tags TEXT NOT NULL,request TEXT NOT NULL,token TEXT,
        PRIMARY KEY(account,region,name));
        CREATE UNIQUE INDEX IF NOT EXISTS eventbridgev2_bus_tokens ON eventbridgev2_buses(account,region,token) WHERE token IS NOT NULL;")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS eventbridgev2_subscribers(
        account TEXT NOT NULL,region TEXT NOT NULL,bus TEXT NOT NULL,name TEXT NOT NULL,arn TEXT PRIMARY KEY,
        document TEXT NOT NULL,tags TEXT NOT NULL,request TEXT NOT NULL,token TEXT,owner TEXT NOT NULL,
        UNIQUE(account,region,bus,name));
        CREATE UNIQUE INDEX IF NOT EXISTS eventbridgev2_subscriber_tokens ON eventbridgev2_subscribers(account,region,token) WHERE token IS NOT NULL;
        CREATE TABLE IF NOT EXISTS eventbridgev2_sequences(bus TEXT PRIMARY KEY REFERENCES eventbridgev2_buses(arn) ON DELETE CASCADE,sequence INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS eventbridgev2_deliveries(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,
        bus TEXT NOT NULL,subscriber TEXT NOT NULL,kind TEXT NOT NULL,publish TEXT NOT NULL,document TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,available REAL NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS eventbridgev2_delivery_order ON eventbridgev2_deliveries(subscriber,id);")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS eventbridgev2_sources(
        account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,arn TEXT PRIMARY KEY,bus TEXT NOT NULL,
        document TEXT NOT NULL,tags TEXT NOT NULL,token TEXT NOT NULL,request TEXT NOT NULL,owner TEXT NOT NULL,revision INTEGER NOT NULL,
        UNIQUE(account,region,name),UNIQUE(account,region,token));
        CREATE TABLE IF NOT EXISTS eventbridgev2_source_changes(
        arn TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,revision INTEGER NOT NULL,document TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS eventbridgev2_rotations(arn TEXT NOT NULL,token TEXT NOT NULL,request TEXT NOT NULL,expires REAL NOT NULL,PRIMARY KEY(arn,token));
        CREATE TABLE IF NOT EXISTS eventbridgev2_webhook_domains(domain TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS eventbridgev2_webhooks(arn TEXT PRIMARY KEY,token TEXT NOT NULL,host TEXT NOT NULL UNIQUE,path TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS eventbridgev2_seen_webhooks(arn TEXT NOT NULL REFERENCES eventbridgev2_webhooks(arn) ON DELETE CASCADE,hash TEXT NOT NULL,expires REAL NOT NULL,PRIMARY KEY(arn,hash));
        CREATE TABLE IF NOT EXISTS eventbridgev2_seen_service_events(bus TEXT NOT NULL,id TEXT NOT NULL,expires REAL NOT NULL,PRIMARY KEY(bus,id));")?;
    // Preserve coverage when enabling TLS for sources created by earlier builds.
    let mut query = db.prepare("SELECT json_extract(document,'$.EventSourceDetails.WebhookDetails.WebhookUrl') FROM eventbridgev2_sources WHERE json_extract(document,'$.EventSourceDetails.WebhookDetails.WebhookUrl') IS NOT NULL")?;
    for row in query.query_map([], |r| r.get::<_,String>(0))? {
        webhooks::cover_domain(db, &row?)?;
    }
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidInputException", message)
}
fn error(code: &str, message: impl Into<String>, status: StatusCode) -> Error {
    let mut e = Error::new(code, message);
    e.status = status;
    e
}
fn missing(arn: &str) -> Error {
    error(
        "ResourceNotFoundException",
        format!("Event bus {arn} does not exist."),
        StatusCode::NOT_FOUND,
    )
}
fn text<'a>(input: &'a Value, field: &str) -> Result<Option<&'a str>, Error> {
    match input.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        _ => Err(invalid(format!("{field} must be a string."))),
    }
}
fn required<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    text(input, field)?
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{field} is required.")))
}
fn name(value: &str, field: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 256
        || !value.as_bytes()[0].is_ascii_alphanumeric()
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(invalid(format!(
            "{field} must be 1-256 characters, start with a letter or digit, and contain only letters, digits, '.', '-' and '_'."
        )));
    }
    Ok(())
}
fn structure<'a>(input: &'a Value, field: &str) -> Result<Option<&'a Value>, Error> {
    match input.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) if value.is_object() => Ok(Some(value)),
        _ => Err(invalid(format!("{field} must be a structure."))),
    }
}
// Java's upstream string constraints count UTF-16 code units, and its \s is ASCII.
fn tag_string(value: &str, max: usize, empty: bool) -> bool {
    (empty || !value.is_empty())
        && value.encode_utf16().count() <= max
        && !value.starts_with([' ', '\t', '\n', '\r', '\u{000b}', '\u{000c}'])
        && !value.ends_with([' ', '\t', '\n', '\r', '\u{000b}', '\u{000c}'])
}
fn tags(value: &Value) -> Result<Map<String, Value>, Error> {
    let map = value
        .as_object()
        .ok_or_else(|| invalid("Tags must be a map of tag keys to values."))?;
    for (key, value) in map {
        if !tag_string(key, 128, false) || !value.as_str().is_some_and(|v| tag_string(v, 256, true))
        {
            return Err(invalid(
                "Tag keys and values must meet their length limits and not start or end with whitespace.",
            ));
        }
    }
    Ok(map.clone())
}
fn reserved<'a>(keys: impl Iterator<Item = &'a String>) -> Result<(), Error> {
    if keys
        .into_iter()
        .any(|key| key.to_ascii_lowercase().starts_with("aws:"))
    {
        return Err(error(
            "AccessDeniedException",
            "Not authorized to set or remove tag keys with the reserved 'aws:' prefix",
            StatusCode::FORBIDDEN,
        ));
    }
    Ok(())
}
fn tag_limit(count: usize) -> Result<(), Error> {
    if count > 50 {
        return Err(Error::new(
            "LimitExceededException",
            "The maximum number of tags for this resource was exceeded.",
        ));
    }
    Ok(())
}
fn create_settings(input: &Value) -> Result<(Value, Map<String, Value>), Error> {
    let bus_name = required(input, "Name")?;
    name(bus_name, "Name")?;
    let mut document = json!({"Name":bus_name,"State":"ACTIVE"});
    if let Some(description) = text(input, "Description")? {
        if description.encode_utf16().count() > 512 || description.chars().any(|c| matches!(c,'\u{0000}'..='\u{001f}' | '\u{007f}'..='\u{009f}' | '\u{2028}' | '\u{2029}')) {
            return Err(invalid("Description must be at most 512 characters with no control characters or line separators."));
        }
        document["Description"] = json!(description);
    }
    if let Some(config) = structure(input, "EncryptionConfiguration")?
        && let Some(key) = text(config, "KmsKeyIdentifier")?
    {
        if key.len() > 2048
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-/:".contains(&b))
        {
            return Err(invalid(
                "EncryptionConfiguration.KmsKeyIdentifier is not a valid KMS key identifier.",
            ));
        }
        document["EncryptionConfiguration"] = json!({"KmsKeyIdentifier":key});
    }
    if let Some(config) = structure(input, "StorageConfiguration")?
        && let Some(days) = config.get("RetentionPeriodInDays").filter(|v| !v.is_null())
    {
        if !days.as_u64().is_some_and(|n| (1..=365).contains(&n)) {
            return Err(invalid(
                "StorageConfiguration.RetentionPeriodInDays must be between 1 and 365.",
            ));
        }
        document["StorageConfiguration"] = json!({"RetentionPeriodInDays":days});
    }
    let tags = match input.get("Tags").filter(|v| !v.is_null()) {
        Some(value) => tags(value)?,
        None => Map::new(),
    };
    if tags.len() > 200 {
        return Err(invalid("Tags may hold at most 200 tags."));
    }
    if let Some(token) = text(input, "ClientToken")?
        && (token.is_empty() || token.len() > 64 || !token.bytes().all(|b| (33..=126).contains(&b)))
    {
        return Err(invalid(
            "ClientToken must be 1-64 printable ASCII characters.",
        ));
    }
    reserved(tags.keys())?;
    Ok((document, tags))
}
async fn validate_key(
    store: &Store,
    ctx: &Context,
    key: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    if key.is_empty() {
        return Ok(());
    }
    let denied = || {
        error(
            "AccessDeniedException",
            "KMS_ACCESS_DENIED: The caller is not authorized to use the event bus's KMS key.",
            StatusCode::FORBIDDEN,
        )
    };
    let absent = || {
        error(
            "AccessDeniedException",
            "KMS_KEY_NOT_FOUND: The event bus's KMS key does not exist.",
            StatusCode::FORBIDDEN,
        )
    };
    if key.starts_with("arn:") {
        let parts: Vec<_> = key.splitn(6, ':').collect();
        if parts.len() == 6 && parts[2] == "kms" {
            if parts[3] == ctx.region && parts[4] != ctx.account {
                return Err(denied());
            }
            if parts[3] != ctx.region || parts[1] != ctx.partition() {
                return Err(absent());
            }
        }
    }
    #[cfg(feature = "kms")]
    let result = {
        let _ = services;
        crate::kms::handle(store, ctx, "DescribeKey", &json!({"KeyId":key}))
    };
    #[cfg(not(feature = "kms"))]
    let result = {
        let _ = store;
        services
            .ok_or_else(|| {
                Error::new(
                    "ServiceDisabled",
                    "KMS discovery is required to validate the event bus key",
                )
            })?
            .json(
                ctx,
                "kms",
                "TrentService.DescribeKey",
                &json!({"KeyId":key}),
            )
            .await
    };
    let result = result.map_err(|e| {
        if e.code == "NotFoundException" {
            absent()
        } else {
            e
        }
    })?;
    if result["KeyMetadata"]["KeyManager"] == "AWS" {
        return Err(denied());
    }
    if !result["KeyMetadata"]["Arn"].is_string() {
        return Err(Error::internal("KMS did not return key metadata"));
    }
    Ok(())
}
fn read(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let value: Option<String> = db
        .query_row(
            "SELECT document FROM eventbridgev2_buses WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&value.ok_or_else(|| missing(arn))?)?)
}
fn create_response(mut document: Value) -> Value {
    document
        .as_object_mut()
        .expect("bus document")
        .remove("LastModifiedTime");
    document
}
fn tag_arn<'a>(input: &'a Value, ctx: &Context) -> Result<&'a str, Error> {
    let arn = required(input, "ResourceArn")?;
    static PATTERN: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let pattern = PATTERN.get_or_init(|| regex::Regex::new(r"\Aarn:aws(-[a-z0-9]+)*:events:[a-z][a-z0-9]*(-[a-z0-9]+)*:[0-9]{12}:(event-busv2|subscriber|event-sourcev2/(aws\.service|aws\.partner|webhook))/[A-Za-z0-9][.\-_A-Za-z0-9]{0,255}/[a-z0-9]{25}\z").expect("resource ARN pattern"));
    if arn.len() > 1011 || !pattern.is_match(arn) {
        return Err(invalid("Invalid ResourceArn"));
    }
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts[1] != ctx.partition() || parts[3] != ctx.region {
        return Err(invalid(
            "The region or partition in ResourceArn does not match this endpoint",
        ));
    }
    Ok(arn)
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let prefix = text(input, "NamePrefix")?;
    if let Some(prefix) = prefix {
        name(prefix, "NamePrefix")?;
    }
    let account = text(input, "EventBusAccountId")?;
    if account.is_some_and(|v| v.len() != 12 || !v.bytes().all(|b| b.is_ascii_digit())) {
        return Err(invalid("EventBusAccountId must be 12 digits."));
    }
    let max = match input.get("MaxResults").filter(|v| !v.is_null()) {
        None => 100,
        Some(v) => v
            .as_u64()
            .filter(|n| (1..=100).contains(n))
            .ok_or_else(|| invalid("MaxResults must be between 1 and 100."))?
            as usize,
    };
    let binding = json!([ctx.account, ctx.region, prefix, account]);
    let mut last = String::new();
    if let Some(token) = text(input, "NextToken")? {
        let bad = || invalid("NextToken is not valid.");
        if token.is_empty() || token.len() > 4096 {
            return Err(bad());
        }
        let decoded: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?)
                .map_err(|_| bad())?;
        if decoded["scope"] != binding {
            return Err(bad());
        }
        last = decoded["last"].as_str().ok_or_else(bad)?.to_owned();
        name(&last, "NextToken")?;
    }
    let mut rows = Vec::new();
    if account.is_none_or(|v| v == ctx.account) {
        let mut statement = db.prepare("SELECT document FROM eventbridgev2_buses WHERE account=?1 AND region=?2 AND name>?3 AND substr(name,1,length(?4))=?4 ORDER BY name LIMIT ?5")?;
        for row in statement.query_map(
            params![
                ctx.account,
                ctx.region,
                last,
                prefix.unwrap_or_default(),
                (max + 1) as i64
            ],
            |r| r.get::<_, String>(0),
        )? {
            let mut document: Value = serde_json::from_str(&row?)?;
            let object = document.as_object_mut().expect("bus document");
            object.remove("EncryptionConfiguration");
            object.remove("StorageConfiguration");
            object.insert("EventBusAccountId".into(), json!(ctx.account));
            rows.push(document);
        }
    }
    let more = rows.len() > max;
    rows.truncate(max);
    let mut output = json!({"EventBuses":rows});
    if more {
        output["NextToken"] = json!(URL_SAFE_NO_PAD.encode(
            json!({"scope":binding,"last":output["EventBuses"][max-1]["Name"]}).to_string()
        ));
    }
    Ok(output)
}
/// Dispatch V2 operations; network dependency checks never hold the store lock.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    shapes::check(action, &crate::rpc_cbor::encode(input.clone(), "", &[])?)?;
    let empty = json!({});
    dispatch(store, ctx, action, if input.is_null() { &empty } else { input }, services).await
}
async fn dispatch(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a structure."));
    }
    if matches!(action,"CreateEventSource"|"DescribeEventSource"|"ListEventSources"|"UpdateEventSource"|"DeleteEventSource") {
        return sources::dispatch(store,ctx,action,input,services).await;
    }
    if action=="RevokeResource" && input["Arn"].as_str().is_some_and(|v|v.contains(":event-sourcev2/")) {
        return sources::dispatch(store,ctx,action,input,services).await;
    }
    if action == "RotateWebhookCredentials" { return webhooks::handle(store,ctx,action,input,services).await; }
    if action == "PutEvents" {return delivery::publish(store,ctx,input,services).await;}
    if action == "CreateEventBus" {
        let (mut document, tags) = create_settings(input)?;
        if let Some(key) = document["EncryptionConfiguration"]["KmsKeyIdentifier"].as_str() {
            validate_key(store, ctx, key, services).await?;
        }
        let token = text(input, "ClientToken")?;
        let mut request = input.clone();
        request.as_object_mut().unwrap().remove("ClientToken");
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if let Some(token) = token {
            let previous: Option<(String,String)> = tx.query_row("SELECT document,request FROM eventbridgev2_buses WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((saved, original)) = previous {
                let saved: Value = serde_json::from_str(&saved)?;
                if saved["Name"] != document["Name"] {
                    tag_limit(tags.len())?;
                }
                if serde_json::from_str::<Value>(&original)? != request {
                    return Err(error(
                        "IdempotentParameterMismatchException",
                        format!("ClientToken {token} was used with a different request."),
                        StatusCode::CONFLICT,
                    ));
                }
                return Ok(create_response(saved));
            }
        }
        let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM eventbridgev2_buses WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,document["Name"].as_str()],|r| r.get(0))?;
        if exists {
            return Err(error(
                "ResourceAlreadyExistsException",
                "Resource already exists",
                StatusCode::CONFLICT,
            ));
        }
        tag_limit(tags.len())?;
        document["EventBusArn"] = json!(format!(
            "arn:{}:events:{}:{}:event-busv2/{}/{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            document["Name"].as_str().unwrap(),
            &uuid::Uuid::new_v4().simple().to_string()[..25]
        ));
        let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        document["CreationTime"] = json!(now);
        document["LastModifiedTime"] = json!(now);
        tx.execute("INSERT INTO eventbridgev2_buses(account,region,name,arn,document,tags,request,token) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,document["Name"].as_str(),document["EventBusArn"].as_str(),document.to_string(),Value::Object(tags).to_string(),request.to_string(),token])?;
        tx.commit()?;
        return Ok(create_response(document));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = match action {
        "CreateSubscriber" | "DescribeSubscriber" | "UpdateSubscriber" | "DeleteSubscriber" | "ListSubscribers" | "RevokeResource" => subscribers::handle(&tx,ctx,action,input)?,
        "DescribeEventBus" => read(&tx, ctx, required(input, "EventBusArn")?)?,
        "DeleteEventBus" => {
            let arn = required(input, "EventBusArn")?;
            read(&tx, ctx, arn)?;
            let children:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM eventbridgev2_subscribers WHERE bus=?1 AND coalesce(json_extract(document,'$.Revoked'),0)=0)",[arn],|r|r.get(0))?;
            let sources = tx.query_row("SELECT EXISTS(SELECT 1 FROM eventbridgev2_sources WHERE bus=?1 AND coalesce(json_extract(document,'$.Revoked'),0)=0 AND json_extract(document,'$.State')!='CREATE_FAILED')",[arn],|r|r.get::<_,bool>(0))?;
            if sources { return Err(error("ResourceInUseException",format!("The event bus cannot be deleted because it has {} that are not revoked. Delete or revoke them and retry.",if children {"subscribers and event sources"} else {"one or more event sources"}),StatusCode::CONFLICT)); }
            if children {return Err(error("ResourceInUseException",format!("Event bus {} still has subscribers; delete them first.",read(&tx,ctx,arn)?["Name"].as_str().unwrap()),StatusCode::CONFLICT));}
            tx.execute("DELETE FROM eventbridgev2_deliveries WHERE bus=?1",[arn])?;
            tx.execute("DELETE FROM eventbridgev2_seen_service_events WHERE bus=?1",[arn])?;
            tx.execute(
                "DELETE FROM eventbridgev2_buses WHERE account=?1 AND region=?2 AND arn=?3",
                params![ctx.account, ctx.region, arn],
            )?;
            json!({})
        }
        "ListEventBuses" => list(&tx, ctx, input)?,
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let added = if action == "TagResource" {
                input["Tags"].as_object().unwrap().clone()
            } else {
                Map::new()
            };
            let removed: Vec<String> = if action == "UntagResource" {
                input["TagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("TagKeys must be a list."))?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(str::to_owned)
                            .ok_or_else(|| invalid("Invalid tag key."))
                    })
                    .collect::<Result<_, _>>()?
            } else {
                Vec::new()
            };
            let arn = tag_arn(input, ctx)?;
            reserved(added.keys().chain(removed.iter()))?;
            if arn.split(':').nth(4) != Some(ctx.account.as_str()) {
                return Err(error(
                    "AccessDeniedException",
                    "Access denied.",
                    StatusCode::FORBIDDEN,
                ));
            }
            let subscriber=arn.split(':').nth(5).is_some_and(|v|v.starts_with("subscriber/"));
            if subscriber {
                let document=subscribers::read(&tx,ctx,arn)?;
                if action!="ListTagsForResource" && document["Revoked"]==true {return Err(error("InvalidStateException","Resource is revoked and cannot be tagged or untagged",StatusCode::CONFLICT));}
            }
            let source=arn.contains(":event-sourcev2/");
            if source {
                let document=sources::read(&tx,ctx,arn)?;
                if action!="ListTagsForResource" && document["Revoked"]==true {return Err(error("InvalidStateException","Resource is revoked and cannot be tagged or untagged",StatusCode::CONFLICT));}
            }
            let table=if subscriber {"eventbridgev2_subscribers"} else if source {"eventbridgev2_sources"} else {"eventbridgev2_buses"};
            let existing:Option<String>=tx.query_row(&format!("SELECT tags FROM {table} WHERE account=?1 AND region=?2 AND arn=?3"),params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?;
            let mut stored: Map<String, Value> =
                serde_json::from_str(&existing.ok_or_else(|| missing(arn))?)?;
            if action == "ListTagsForResource" {
                json!({"Tags":stored})
            } else {
                if added.len() > 200 || removed.len() > 200 {
                    return Err(invalid("At most 200 tags may be changed in one request."));
                }
                stored.extend(added);
                for key in removed {
                    stored.remove(&key);
                }
                tag_limit(stored.len())?;
                tx.execute(&format!("UPDATE {table} SET tags=?4 WHERE account=?1 AND region=?2 AND arn=?3"),params![ctx.account,ctx.region,arn,Value::Object(stored).to_string()])?;
                json!({})
            }
        }
        _ => {
            return Err(Error::new(
                "UnsupportedOperation",
                format!("Operation {action} is not supported."),
            ));
        }
    };
    tx.commit()?;
    Ok(output)
}
