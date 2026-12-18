use super::*;
use std::sync::{Arc, Weak};
mod query;
pub(super) use query::Row;
use query::{Query, Results};
const RETENTION: i64 = 7 * 86400000;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    expire(db)?;
    match action {
        "StartQuery" => start(db, ctx, input, false),
        "GetQueryResults" => results(db, ctx, input),
        "StopQuery" => {
            let id = query_id(input)?;
            let status = status(db, ctx, id)?;
            if !matches!(status.as_str(), "Scheduled" | "Running") {
                return Err(invalid("The query you are trying to stop is not running"));
            }
            db.execute(
                "UPDATE logs_queries SET status='Cancelled' WHERE id=?1",
                [id],
            )?;
            db.execute("DELETE FROM logs_query_lookups WHERE query_id=?1", [id])?;
            Ok(json!({"success":true}))
        }
        "DescribeQueries" => describe(db, ctx, input),
        "ListLogGroupsForQuery" => query_groups(db, ctx, input),
        _ => Err(Error::unsupported(action)),
    }
}
fn expire(db: &Connection) -> Result<(), Error> {
    db.execute("DELETE FROM logs_index_entries WHERE rowid IN (SELECT rowid FROM logs_index_entries WHERE expires<?1 LIMIT 1024)",[now()])?;
    db.execute("DELETE FROM logs_queries WHERE expires<?1", [now()])?;
    Ok(())
}
fn query_id(input: &Value) -> Result<&str, Error> {
    let id = required(input, "queryId")?;
    if id.len() > 256 {
        return Err(invalid("Invalid queryId"));
    }
    Ok(id)
}
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "The specified query or log record does not exist",
    )
}
fn status(db: &Connection, ctx: &Context, id: &str) -> Result<String, Error> {
    db.query_row(
        "SELECT status FROM logs_queries WHERE id=?1 AND account=?2 AND region=?3",
        params![id, ctx.account, ctx.region],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(missing)
}
fn language(input: &Value) -> Result<Option<&str>, Error> {
    let language = optional(input, "queryLanguage")?;
    if language.is_some_and(|v| !matches!(v, "CWLI" | "SQL" | "PPL")) {
        return Err(invalid("Invalid queryLanguage"));
    }
    Ok(language)
}
pub(super) fn group_identifier(name: &str) -> &str {
    // Grafana removes the final '*' from a described ARN. Only the identifiers
    // selector tolerates that trailing colon; ':*:' is not a valid alias.
    if name.starts_with("arn:") {
        name.strip_suffix(':')
            .filter(|name| !name.ends_with(":*"))
            .unwrap_or(name)
    } else {
        name
    }
}
// Resolve the supported SOURCE form once, so execution and listing share a
// durable source snapshot instead of reselecting groups while a query runs.
pub(super) fn source_groups<'a>(db: &Connection, ctx: &Context, source: &'a str) -> Result<Option<(Vec<(String, String)>, &'a str)>, Error> {
    if !source.trim_start().split_whitespace().next().is_some_and(|word| word.eq_ignore_ascii_case("SOURCE")) { return Ok(None); }
    let syntax = regex::Regex::new(r#"(?is)^\s*SOURCE\s+logGroups\s*\(\s*namePrefix\s*:\s*\[([^\]]*)\]\s*\)\s*(?:\|\s*(.*))?$"#).expect("SOURCE grammar");
    let parts = syntax.captures(source).ok_or_else(|| Error::unsupported("SOURCE supports only logGroups(namePrefix: [...]) with local groups"))?;
    let mut prefixes = Vec::new();
    for item in parts[1].split(',') {
        let item = item.trim();
        let prefix = item.strip_prefix('\'').and_then(|value| value.strip_suffix('\''))
            .or_else(|| item.strip_prefix('"').and_then(|value| value.strip_suffix('"')))
            .ok_or_else(|| invalid("SOURCE namePrefix requires quoted log group prefixes"))?;
        if prefix.len()>512 || !prefix.bytes().all(|byte|byte.is_ascii_alphanumeric() || b".-_/#".contains(&byte)) {
            return Err(invalid("Invalid SOURCE log group prefix"));
        }
        prefixes.push(prefix.to_owned());
    }
    if prefixes.is_empty() || prefixes.len() > 5 { return Err(invalid("SOURCE supports one to five name prefixes")); }
    let mut stmt = db.prepare("SELECT id,name FROM logs_groups WHERE account=?1 AND region=?2 AND coalesce(json_extract(document,'$.logGroupClass'),'STANDARD')='STANDARD' AND EXISTS(SELECT 1 FROM json_each(?3) WHERE substr(name,1,length(value))=value) ORDER BY name LIMIT 10001")?;
    let names = stmt.query_map(params![ctx.account,ctx.region,json!(prefixes).to_string()],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)))?.collect::<Result<Vec<_>,_>>()?;
    if names.len()>10000 { return Err(invalid("SOURCE matched more than 10000 log groups")); }
    Ok(Some((names,parts.get(2).map_or("fields @timestamp, @message", |part|part.as_str()))))
}
pub(super) fn validate_managed_query(db: &Connection, ctx: &Context, source: &str) -> Result<(), Error> {
    let selected = source_groups(db, ctx, source)?;
    let query = selected.as_ref().map_or(source, |(_, body)| *body);
    Query::parse(query, 10000).map(|_| ()).map_err(|message| Error::new("ValidationException", message))
}
pub(super) fn start(db: &Connection, ctx: &Context, input: &Value, scheduled: bool) -> Result<Value, Error> {
    if language(input)?.is_some_and(|v| v != "CWLI") {
        return Err(Error::unsupported("SQL/PPL Logs Insights execution"));
    }
    let source =
        optional(input, "queryString")?.ok_or_else(|| invalid("queryString is required"))?;
    if source.chars().count() > 10000 {
        return Err(invalid("queryString must contain at most 10000 characters"));
    }
    let time = |field| {
        input[field]
            .as_i64()
            .filter(|v| *v >= 0)
            .and_then(|v| v.checked_mul(1000))
            .ok_or_else(|| invalid(format!("Invalid {field}")))
    };
    let start = time("startTime")?;
    let end = time("endTime")?;
    if end < start {
        return Err(invalid("endTime must not precede startTime"));
    }
    let limit = if input.get("limit").is_some_and(|value| !value.is_null()) {
        limit(input, 100000)?
    } else {
        10000
    };
    let selectors: Vec<_> = ["logGroupName", "logGroupNames", "logGroupIdentifiers"]
        .into_iter()
        .filter(|field| input.get(*field).is_some())
        .collect();
    let dynamic = source_groups(db,ctx,source)?;
    if (dynamic.is_some() && !selectors.is_empty()) || (dynamic.is_none() && selectors.len() != 1) {
        return Err(invalid(
            "Specify exactly one logGroupName, logGroupNames or logGroupIdentifiers",
        ));
    }
    let mut ids = Vec::new();
    let mut groups = Vec::new();
    if let Some((selected,_)) = &dynamic {
        // The selection SQL already deduplicates and returns persisted IDs.
        for (id,name) in selected {
            ids.push(id.clone());
            groups.push(json!(name));
        }
    } else {
        let selector = selectors.first().copied().unwrap_or("SOURCE");
        let names: Vec<_> = if selector == "logGroupName" {
            vec![required(input, selector)?]
        } else {
            input[selector]
                .as_array()
                .ok_or_else(|| invalid("Log group selectors must be arrays"))?
                .iter()
                .map(|v| {
                    v.as_str()
                        .ok_or_else(|| invalid("Invalid log group selector"))
                })
                .collect::<Result<_, _>>()?
        };
        if names.is_empty() || names.len() > 50 {
            return Err(invalid("Specify between 1 and 50 log groups"));
        }
        for name in names {
            if name.is_empty() || name.trim().is_empty() {
                return Err(invalid("Invalid log group selector"));
            }
            let name = if selector == "logGroupIdentifiers" {
                group_identifier(name)
            } else {
                name
            };
            let (id, document) = group(db, ctx, name)?;
            if !ids.contains(&id) {
                ids.push(id);
                groups.push(document["logGroupName"].clone());
            }
        }
    }
    let active: i64 = db.query_row("SELECT COUNT(*) FROM logs_queries WHERE account=?1 AND region=?2 AND status IN ('Scheduled','Running')", params![ctx.account,ctx.region], |r|r.get(0))?;
    if active >= 100 {
        return Err(Error::new(
            "LimitExceededException",
            "At most 100 queries may be active per account and region",
        ));
    }
    let maximum: i64 = db.query_row("SELECT COALESCE(MAX(id),0) FROM logs_events", [], |r| {
        r.get(0)
    })?;
    let mut request = json!({"queryString":source,"logGroupNames":groups,"groups":ids,"start":start,"end":end,"limit":limit,"maximum":maximum});
    if let Some((_,execution)) = dynamic { request["executionQuery"] = json!(execution); }
    // Capture only referenced lookup tables, before accepting the durable query.
    let mut snapshots = Vec::new();
    let mut snapshot_bytes = 0usize;
    let execution = request
        .get("executionQuery")
        .unwrap_or(&request["queryString"])
        .as_str()
        .expect("query string");
    if execution
        .split(|ch: char| ch.is_whitespace() || ch == '|')
        .any(|word| word.eq_ignore_ascii_case("lookup") || word.eq_ignore_ascii_case("cidrlookup") || word.eq_ignore_ascii_case("unmask"))
        && let Ok(query) = Query::parse(execution, limit)
    {
        if query.unmask {
            if scheduled && ctx.identity.is_none() {
                return Err(Error::unsupported("Scheduled unmask requires a Logs execution role"));
            }
            if db.query_row("SELECT EXISTS(SELECT 1 FROM logs_groups WHERE id IN (SELECT value FROM json_each(?1))
                AND coalesce(json_extract(document,'$.logGroupClass'),'STANDARD')!='STANDARD')",
                [request["groups"].to_string()], |r| r.get::<_,bool>(0))? {
                return Err(invalid("unmask requires Standard log groups"));
            }
            let mut checked = input.clone();
            checked["unmask"] = json!(true);
            authorization::check(db, ctx, "StartQuery", &checked)?;
            request["unmask"] = json!(true);
        }
        for table in query.tables() {
            let metadata = super::lookup::snapshot_metadata(db, ctx, table)?;
            snapshot_bytes = snapshot_bytes.saturating_add(metadata["sizeBytes"].as_u64().unwrap_or_default() as usize);
            if let Some(key) = metadata.get("kmsKeyId") {
                request["lookupKeys"][table] = key.clone();
            }
            if snapshot_bytes > 32 * 1024 * 1024 {
                return Err(invalid("Native query lookup snapshots exceed 32 MiB"));
            }
            snapshots.push(table.to_owned());
        }
    }
    let id = uuid::Uuid::new_v4().to_string();
    db.execute("INSERT INTO logs_queries(id,account,region,created,expires,status,request,statistics) VALUES(?1,?2,?3,?4,?5,'Scheduled',?6,?7)",
        params![id,ctx.account,ctx.region,now(),now()+RETENTION,request.to_string(),statistics(0,0,0).to_string()])?;
    for name in snapshots {
        db.execute("INSERT INTO logs_query_lookups(query_id,name,body) SELECT ?1,name,body FROM logs_lookup_tables WHERE account=?2 AND region=?3 AND name=?4", params![id, ctx.account, ctx.region, name])?;
    }
    Ok(json!({"queryId":id}))
}
fn statistics(matched: usize, scanned: u64, bytes: u64) -> Value {
    json!({"recordsMatched":matched,"recordsScanned":scanned,"bytesScanned":bytes})
}
fn page_scope(ctx: &Context, action: &str, input: &Value) -> Value {
    let mut filters = input.clone();
    for key in ["maxResults", "maxItems"] {
        filters.as_object_mut().expect("input").remove(key);
    }
    scope(ctx, action, &filters, "")
}
fn results(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = query_id(input)?;
    let status = status(db, ctx, id)?;
    let max = input
        .get("maxItems")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v <= 10000)
                .ok_or_else(|| invalid("Invalid maxItems"))
        })
        .transpose()?
        .unwrap_or(10000) as usize;
    let scope = page_scope(ctx, "GetQueryResults", input);
    let cursor = token(input, &scope)?;
    let start = match cursor {
        None => 0,
        Some(cursor) => cursor["position"]
            .as_u64()
            .filter(|v| *v <= 100000)
            .ok_or_else(|| invalid("Invalid nextToken"))?,
    };
    let stats: String = db.query_row(
        "SELECT statistics FROM logs_queries WHERE id=?1",
        [id],
        |r| r.get(0),
    )?;
    let mut response = json!({"status":status,"queryLanguage":"CWLI","statistics":serde_json::from_str::<Value>(&stats)?,"results":[]});
    if status == "Complete" {
        let mut statement = db.prepare("SELECT document FROM logs_query_results WHERE query_id=?1 AND position>=?2 ORDER BY position LIMIT ?3")?;
        let rows = statement.query_map(params![id, start as i64, (max + 1) as i64], |r| {
            r.get::<_, String>(0)
        })?;
        let mut values = Vec::new();
        for row in rows {
            values.push(serde_json::from_str::<Value>(&row?)?);
        }
        if values.len() > max {
            values.truncate(max);
            response["nextToken"] = json!(encode(&scope, json!({"position":start+max as u64})));
        }
        response["results"] = json!(values);
    } else if start != 0 {
        return Err(invalid("Query results are not available"));
    }
    Ok(response)
}
fn query_groups(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = query_id(input)?;
    let maximum = input.get("maxResults").map(|value| value.as_u64()
        .filter(|value| (50..=500).contains(value))
        .ok_or_else(|| invalid("maxResults must be between 50 and 500")))
        .transpose()?.unwrap_or(500) as usize;
    let request: String = db.query_row(
        "SELECT request FROM logs_queries WHERE id=?1 AND account=?2 AND region=?3",
        params![id,ctx.account,ctx.region], |row| row.get(0),
    ).optional()?.ok_or_else(missing)?;
    let request: Value = serde_json::from_str(&request)?;
    let groups = request["logGroupNames"].as_array()
        .ok_or_else(|| Error::internal("Invalid saved query groups"))?;
    let scope = page_scope(ctx,"ListLogGroupsForQuery",input);
    let cursor = token(input,&scope)?;
    let start = cursor.as_ref().map(|cursor| cursor["position"].as_u64()
        .filter(|position| *position <= groups.len() as u64)
        .ok_or_else(invalid_next_token)).transpose()?.unwrap_or(0) as usize;
    let end = (start+maximum).min(groups.len());
    let mut response = json!({"logGroupIdentifiers":groups[start..end]});
    if end < groups.len() {
        response["nextToken"] = json!(encode(&scope,json!({"position":end})));
    }
    Ok(response)
}
fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let language = language(input)?;
    let selected = optional(input, "logGroupName")?;
    if let Some(name) = selected {
        valid_group(name)?;
    }
    let status = optional(input, "status")?;
    if status.is_some_and(|v| {
        !matches!(
            v,
            "Scheduled" | "Running" | "Complete" | "Failed" | "Cancelled" | "Timeout" | "Unknown"
        )
    }) {
        return Err(invalid("Invalid status"));
    }
    let max = input
        .get("maxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=1000).contains(v))
                .ok_or_else(|| invalid("Invalid maxResults"))
        })
        .transpose()?
        .unwrap_or(1000) as usize;
    let scope = page_scope(ctx, "DescribeQueries", input);
    let cursor = token(input, &scope)?;
    let (created, id) = match &cursor {
        None => (i64::MAX, ""),
        Some(value) => (
            value["created"]
                .as_i64()
                .ok_or_else(|| invalid("Invalid nextToken"))?,
            required(value, "id")?,
        ),
    };
    let mut statement = db.prepare("SELECT id,created,status,request FROM logs_queries WHERE account=?1 AND region=?2 AND (created<?3 OR (created=?3 AND id<?4)) AND (?5 IS NULL OR status=?5) ORDER BY created DESC,id DESC")?;
    let rows = statement.query_map(params![ctx.account, ctx.region, created, id, status], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })?;
    let mut values = Vec::new();
    let mut last = Value::Null;
    let mut next = None;
    for row in rows {
        let (id, created, status, request) = row?;
        let request: Value = serde_json::from_str(&request)?;
        let groups = request["logGroupNames"]
            .as_array()
            .ok_or_else(|| Error::internal("Invalid saved query groups"))?;
        if language.is_some_and(|v| v != "CWLI")
            || selected.is_some_and(|v| !groups.iter().any(|group| group == v))
        {
            continue;
        }
        if values.len() == max {
            next = Some(encode(&scope, last));
            break;
        }
        let mut value = json!({"queryId":id,"queryString":request["queryString"],"status":status,"createTime":created/1000,"queryLanguage":"CWLI"});
        if groups.len() == 1 {
            value["logGroupName"] = groups[0].clone();
        }
        values.push(value);
        last = json!({"id":id,"created":created});
    }
    let mut response = json!({"queries":values});
    if let Some(next) = next {
        response["nextToken"] = json!(next);
    }
    Ok(response)
}
pub(super) fn select_record(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<(Row, encryption::Stored), Error> {
    let unmask = boolean(input, "unmask", false)?;
    let pointer = required(input, "logRecordPointer")?;
    let pointer: (String, i64) = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(pointer)
            .map_err(|_| invalid("Invalid logRecordPointer"))?,
    )
    .map_err(|_| invalid("Invalid logRecordPointer"))?;
    let records = if unmask { "logs_original_events" } else { "logs_transformed_events" };
    let selected = db.query_row(&format!("SELECT e.id,e.stream_id,e.timestamp,e.ingested,coalesce(t.message,e.message),g.name,s.name,g.account,coalesce(t.kms_key,e.kms_key),coalesce(t.ciphertext,e.ciphertext),coalesce(t.encryption_id,e.encryption_id),coalesce(t.message_bytes,e.message_bytes),coalesce(t.kms_remote,e.kms_remote),e.entity FROM logs_events e LEFT JOIN {records} t ON t.event_id=e.id JOIN logs_streams s ON s.id=e.stream_id JOIN logs_groups g ON g.id=s.group_id WHERE e.id=?1 AND e.stream_id=?2 AND g.account=?3 AND g.region=?4"),
        params![pointer.1,pointer.0,ctx.account,ctx.region], |r| Ok((read_row(r)?, encryption::Stored::read(r, 8)?))).optional()?.ok_or_else(missing)?;
    Ok(selected)
}

pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    let (mut row, stored) = select_record(db, ctx, input)?;
    row.message = encryption::decrypt(
        db,
        ctx,
        &arn(ctx, &row.group),
        &row.stream_id,
        row.timestamp,
        row.ingested,
        row.message,
        &stored,
        prepared,
    )?;
    Ok(json!({"logRecord":row.record()}))
}
fn read_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    Ok(Row {
        id: r.get(0)?,
        stream_id: r.get(1)?,
        timestamp: r.get(2)?,
        ingested: r.get(3)?,
        message: r.get(4)?,
        group: r.get(5)?,
        stream: r.get(6)?,
        account: r.get(7)?,
        entity: r.get::<_, Option<String>>(13)?
            .map(|raw| serde_json::from_str(&raw))
            .transpose()
            .map_err(|e| rusqlite::Error::FromSqlConversionFailure(13, rusqlite::types::Type::Text, Box::new(e)))?
            .unwrap_or_default(),
    })
}

/// Start one Insights worker per store, inside a Tokio runtime. The CLI and Logs router
/// start this automatically. Direct `handle`/`dispatch` users must keep this worker running.
/// Aborting it leaves unfinished work durable for the next worker; it does not own the store.
pub fn start_worker(store: &Arc<Store>) -> tokio::task::JoinHandle<()> {
    start_worker_bound(
        store,
        #[cfg(feature = "discovery")]
        None,
    )
}

#[cfg(feature = "discovery")]
pub fn start_worker_discovered(
    store: &Arc<Store>,
    services: Option<crate::discovery::Discovery>,
) -> tokio::task::JoinHandle<()> {
    start_worker_bound(store, services)
}

pub(super) fn start_worker_bound(
    store: &Arc<Store>,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) -> tokio::task::JoinHandle<()> {
    let store = Arc::downgrade(store);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut scheduled_tick = std::time::Instant::now();
        loop {
            interval.tick().await;
            if store.strong_count() == 0 {
                break;
            }
            if scheduled_tick.elapsed() >= std::time::Duration::from_secs(1) {
                scheduled_tick = std::time::Instant::now();
                if let Some(owner) = store.upgrade() {
                    if let Err(error) = super::scheduled::runtime::tick(
                        &owner,
                        #[cfg(feature = "discovery")]
                        services.as_ref(),
                    ).await {
                        tracing::warn!(%error,"Logs scheduled query progress will retry");
                    }
                }
            }
            if let Err(error) = tick(
                &store,
                #[cfg(feature = "discovery")]
                services.as_ref(),
            )
            .await
            {
                tracing::warn!(%error,"Logs Insights query will retry");
            }
        }
    })
}
async fn tick(
    store: &Weak<Store>,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let pending = {
        let Some(store) = store.upgrade() else {
            return Ok(());
        };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        expire(&tx)?;
        let pending: Option<(String,String)> = tx.query_row("SELECT id,request FROM logs_queries WHERE status IN ('Scheduled','Running') ORDER BY created,id LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, _)) = &pending {
            tx.execute(
                "UPDATE logs_queries SET status='Running',started=COALESCE(started,?2) WHERE id=?1",
                params![id, now()],
            )?;
        }
        tx.commit()?;
        pending
    };
    let Some((id, request)) = pending else {
        return Ok(());
    };
    let request: Value = serde_json::from_str(&request)?;
    let query = Query::parse(
        request.get("executionQuery").unwrap_or(&request["queryString"])
            .as_str()
            .ok_or_else(|| Error::internal("Invalid saved query string"))?,
        request["limit"].as_u64().unwrap_or(10000) as usize,
    );
    if let Err(reason) = &query {
        return finish(store, &id, "Failed", Default::default(), 0, 0, Some(reason));
    }
    let mut query = query.expect("checked parser result");
    // A query queued by an older binary never passed the unmask permission check.
    if query.unmask && request["unmask"] != true {
        return finish(store, &id, "Failed", Default::default(), 0, 0, Some("Unmask was not authorized at submission"));
    }
    let records = if query.unmask { "logs_original_events" } else { "logs_transformed_events" };
    #[cfg(feature = "discovery")]
    let mut remote_tables = Vec::new();
    let snapshots = {
        let Some(owner) = store.upgrade() else {
            return Ok(());
        };
        let db = owner.lock()?;
        let mut statement = db.prepare("SELECT l.name,l.body,q.account,q.region FROM logs_query_lookups l JOIN logs_queries q ON l.query_id=q.id WHERE l.query_id=?1 ORDER BY l.name")?;
        statement.query_and_then([&id], |row| {
            let name: String = row.get(0)?;
            let ctx = Context {
                account: row.get(2)?, region: row.get(3)?, identity: None,
                endpoint: String::new(), access_key: String::new(),
            };
            let key = request["lookupKeys"][&name].as_str();
            let body: Vec<u8> = row.get(1)?;
            #[cfg(feature = "discovery")]
            if let Some(key) = key && body.starts_with(b"LKT1") {
                remote_tables.push((ctx, name, key, body));
                return Ok(None);
            }
            let body = super::lookup::read_body(&db, &ctx, &name, key, body)?;
            Ok(Some((name, body)))
        })?.filter_map(Result::transpose).collect::<Result<Vec<_>, Error>>()
    };
    let binding = async {
        let tables = snapshots.map_err(|error| error.message)?;
        #[cfg(feature = "discovery")]
        let mut tables = tables;
        #[cfg(feature = "discovery")]
        for (ctx, name, key, raw) in remote_tables {
            let body = super::lookup::remote::read(services, &ctx, &name, key, raw)
                .await.map_err(|error| error.message)?;
            tables.push((name, body));
        }
        query.bind(tables)
    }.await;
    if let Err(reason) = binding {
        return finish(
            store,
            &id,
            "Failed",
            Default::default(),
            0,
            0,
            Some(&reason),
        );
    }
    let mut results = Results::default();
    let mut position = 0i64;
    let mut scanned = 0u64;
    let mut bytes = 0u64;
    loop {
        let batch = {
            let Some(owner) = store.upgrade() else {
                return Ok(());
            };
            let db = owner.lock()?;
            let state: Option<(String, i64)> = db
                .query_row(
                    "SELECT status,started FROM logs_queries WHERE id=?1",
                    [&id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((status, started)) = state else {
                return Ok(());
            };
            if status != "Running" {
                return Ok(());
            }
            if now() - started >= 3600000 {
                drop(db);
                drop(owner);
                return finish(store, &id, "Timeout", Default::default(), scanned, bytes, None);
            }
            // Walk a bounded primary-key range. Filtering before LIMIT lets SQLite repeatedly
            // sort every remaining matching event, holding the store lock during that work.
            // Unselected events advance the cursor without loading their message into Rust.
            let indexed = !query.indexes.is_empty();
            let source = if indexed {
                "WITH candidates AS (SELECT DISTINCT i.event_id FROM logs_index_entries i WHERE i.group_id IN (SELECT value FROM json_each(?1)) AND i.field=json_extract(?7,'$[0][0]') AND i.value IN (SELECT value FROM json_each(json_extract(?7,'$[0][1]'))) AND i.expires>?6 AND i.event_id>?2 AND i.event_id<=?3 AND NOT EXISTS (SELECT 1 FROM json_each(?7) clause WHERE NOT EXISTS (SELECT 1 FROM logs_index_entries other WHERE other.event_id=i.event_id AND other.field=json_extract(clause.value,'$[0]') AND other.value IN (SELECT value FROM json_each(json_extract(clause.value,'$[1]'))) AND other.expires>?6)) ORDER BY i.event_id LIMIT 256) "
            } else { "" };
            let selection = if indexed {"AND e.id IN (SELECT event_id FROM candidates)"} else {"AND ?7 IS NOT NULL"};
            let sql = format!("{source}SELECT e.id,e.stream_id,e.timestamp,e.ingested,CASE WHEN s.group_id IN (SELECT value FROM json_each(?1)) AND e.timestamp>=?4 AND e.timestamp<=?5 AND (json_extract(g.document,'$.retentionInDays') IS NULL OR e.timestamp>=?6-json_extract(g.document,'$.retentionInDays')*86400000) THEN coalesce(t.message,e.message) END,g.name,s.name,g.account,coalesce(t.kms_key,e.kms_key),coalesce(t.ciphertext,e.ciphertext),coalesce(t.encryption_id,e.encryption_id),coalesce(t.message_bytes,e.message_bytes),coalesce(t.kms_remote,e.kms_remote),e.entity,g.region FROM logs_events e LEFT JOIN {records} t ON t.event_id=e.id CROSS JOIN logs_streams s ON s.id=e.stream_id CROSS JOIN logs_groups g ON g.id=s.group_id WHERE e.id>?2 AND e.id<=?3 {selection} ORDER BY e.id LIMIT 256");
            let mut statement = db.prepare(&sql)?;
            let rows = statement.query_map(
                params![
                    request["groups"].to_string(),
                    position,
                    request["maximum"].as_i64(),
                    request["start"].as_i64(),
                    request["end"].as_i64(),
                    now(),
                    serde_json::to_string(&query.indexes)?
                ],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        if matches!(r.get_ref(4)?, rusqlite::types::ValueRef::Null) {
                            None
                        } else {
                            Some((
                                read_row(r)?,
                                encryption::Stored::read(r, 8)?,
                                r.get::<_, String>(14)?,
                            ))
                        },
                    ))
                },
            )?;
            let mut batch = Vec::new();
            let mut size = 0usize;
            for row in rows {
                let row = row?;
                size += row
                    .1
                    .as_ref()
                    .map_or(0, |(row, stored, _)| stored.size(&row.message));
                batch.push(row);
                if size >= 1024 * 1024 {
                    break;
                }
            }
            batch
        };
        if batch.is_empty() {
            break;
        }
        #[cfg(feature = "discovery")]
        let prepared = if let Some((row, _, region)) = batch
            .iter()
            .filter_map(|(_, row)| row.as_ref())
            .find(|(_, stored, _)| stored.remote)
        {
            let ctx = Context {
                account: row.account.clone(),
                region: region.clone(),
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let pending = batch
                .iter()
                .filter_map(|(_, row)| row.as_ref())
                .filter(|(_, stored, _)| stored.remote)
                .map(|(row, stored, _)| {
                    (
                        stored.clone(),
                        encryption::context(
                            &arn(&ctx, &row.group),
                            &row.stream_id,
                            stored.id.as_deref().unwrap_or(""),
                            row.timestamp,
                            row.ingested,
                        ),
                    )
                })
                .collect();
            super::discovered::decrypt(services, &ctx, pending).await
        } else {
            encryption::Decryption::default()
        };
        for (event_id, row) in batch {
            position = event_id;
            let Some((mut row, stored, region)) = row else {
                continue;
            };
            let message = {
                let Some(owner) = store.upgrade() else {
                    return Ok(());
                };
                let db = owner.lock()?;
                let ctx = Context {
                    account: row.account.clone(),
                    region,
                    endpoint: String::new(),
                    identity: None,
                    access_key: String::new(),
                };
                encryption::decrypt(
                    &db,
                    &ctx,
                    &arn(&ctx, &row.group),
                    &row.stream_id,
                    row.timestamp,
                    row.ingested,
                    row.message,
                    &stored,
                    #[cfg(feature = "discovery")]
                    Some(&prepared),
                    #[cfg(not(feature = "discovery"))]
                    None,
                )
            };
            row.message = match message {
                Ok(message) => message,
                Err(error) if error.status.is_server_error() || error.code == "ServiceDisabled" => {
                    return Err(error);
                }
                Err(error) => {
                    return finish(
                        store,
                        &id,
                        "Failed",
                        Default::default(),
                        scanned,
                        bytes,
                        Some(&error.message),
                    );
                }
            };
            scanned += 1;
            bytes += row.message.len() as u64;
            query.consider(row, &mut results);
        }
        tokio::task::yield_now().await;
    }
    finish(store, &id, "Complete", results.rows(&query), scanned, bytes, None)
}
fn finish(
    store: &Weak<Store>,
    id: &str,
    status: &str,
    output: (Vec<Vec<Value>>, usize),
    scanned: u64,
    bytes: u64,
    failure: Option<&str>,
) -> Result<(), Error> {
    let Some(store) = store.upgrade() else {
        return Ok(());
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let (rows, matched) = output;
    if tx.execute("UPDATE logs_queries SET status=?2,statistics=?3,error=?4,expires=CASE WHEN EXISTS(SELECT 1 FROM logs_scheduled_query_history WHERE id=?1) THEN ?5+23*86400000 ELSE ?5 END WHERE id=?1 AND status='Running'",
        params![id,status,statistics(matched,scanned,bytes).to_string(),failure,now()+RETENTION])?!=0 {
        let mut statement = tx.prepare("INSERT INTO logs_query_results(query_id,position,document) VALUES(?1,?2,?3)")?;
        for (position,row) in rows.into_iter().enumerate() { statement.execute(params![id,position as i64,serde_json::to_string(&row)?])?; }
    }
    tx.execute("DELETE FROM logs_query_lookups WHERE query_id=?1",[id])?;
    tx.commit()?;
    Ok(())
}
