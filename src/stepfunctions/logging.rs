use super::*;

fn invalid_log(message: &str) -> Error {
    Error::new("InvalidLoggingConfiguration", message)
}

pub(super) fn configure(ctx: &Context, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid_log("loggingConfiguration must be an object"));
    }
    let level = input.get("level").unwrap_or(&Value::Null);
    let level = if input.get("level").is_none() {
        "OFF"
    } else {
        level
            .as_str()
            .filter(|v| matches!(*v, "ALL" | "ERROR" | "FATAL" | "OFF"))
            .ok_or_else(|| invalid_log("level must be ALL, ERROR, FATAL or OFF"))?
    };
    let include = input
        .get("includeExecutionData")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid_log("includeExecutionData must be Boolean"))
        })
        .transpose()?
        .unwrap_or(false);
    let mut result = json!({"level":level,"includeExecutionData":include});
    if let Some(destinations) = input.get("destinations") {
        let values = destinations
            .as_array()
            .filter(|v| v.len() <= 1)
            .ok_or_else(|| invalid_log("At most one logging destination is allowed"))?;
        for value in values {
            group(ctx, &value["cloudWatchLogsLogGroup"]["logGroupArn"])?;
        }
        result["destinations"] = destinations.clone();
    }
    if level != "OFF" && result["destinations"].as_array().is_none_or(Vec::is_empty) {
        return Err(invalid_log("A logging destination is required"));
    }
    Ok(result)
}

fn group(ctx: &Context, value: &Value) -> Result<String, Error> {
    let arn = value
        .as_str()
        .filter(|v| v.chars().count() <= 256)
        .ok_or_else(|| invalid_log("Invalid log group ARN"))?;
    let prefix = format!(
        "arn:{}:logs:{}:{}:log-group:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn
        .strip_prefix(&prefix)
        .and_then(|v| v.strip_suffix(":*"))
        .filter(|v| {
            !v.is_empty()
                && !v.starts_with("aws/")
                && v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_/#".contains(&b))
        })
        .ok_or_else(|| invalid_log("The destination must be a local log group ARN ending in :*"))?;
    Ok(name.to_owned())
}

pub(super) fn start(
    db: &Connection,
    ctx: &Context,
    execution: &str,
    snapshot: &Value,
) -> Result<(), Error> {
    let automatic = snapshot["defaultLogging"] == true;
    let config = &snapshot["loggingConfiguration"];
    let level = if automatic {
        "ALL"
    } else {
        config["level"].as_str().unwrap_or("OFF")
    };
    if level == "OFF" {
        return Ok(());
    }
    let group = if automatic {
        let name = required(snapshot, "name")?;
        // Step Functions accepts names that CloudWatch log groups cannot use.
        // '#' is forbidden in machine names, so these byte escapes are unambiguous.
        let mut suffix = String::new();
        for byte in name.bytes() {
            if byte.is_ascii_alphanumeric() || b".-_".contains(&byte) {
                suffix.push(char::from(byte));
            } else {
                suffix.push_str(&format!("#{byte:02X}"));
            }
        }
        if suffix.len() > 448 {
            suffix.truncate(384);
            suffix.push_str(&format!("##{:x}", Sha256::digest(name)));
        }
        format!("/aws/vendedlogs/states/{suffix}")
    } else {
        group(
            ctx,
            &config["destinations"][0]["cloudWatchLogsLogGroup"]["logGroupArn"],
        )?
    };
    db.execute("INSERT INTO stepfunctions_execution_logs(execution,account,region,log_group,log_stream,level,include_data,automatic,remote)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![execution,ctx.account,ctx.region,group,
        execution.replace(':',"/"),level,!automatic && config["includeExecutionData"]==true,automatic,cfg!(feature="logs").then_some(false)])?;
    Ok(())
}

fn selected(level: &str, kind: &str) -> bool {
    let fatal = matches!(
        kind,
        "ExecutionFailed" | "ExecutionAborted" | "ExecutionTimedOut"
    );
    level == "ALL"
        || fatal
        || (level == "ERROR"
            && (kind == "FailStateEntered"
                || kind.ends_with("Failed")
                || kind.ends_with("TimedOut")
                || kind.ends_with("Aborted")))
}

pub(super) fn record(
    db: &Connection,
    execution: &str,
    kind: &str,
    details: &Value,
    timestamp: f64,
) -> Result<(), Error> {
    let config: Option<(String,bool,i64)> = db.query_row(
        "UPDATE stepfunctions_execution_logs SET sequence=sequence+1 WHERE execution=?1 RETURNING level,include_data,sequence",
        [execution],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((level, include, sequence)) = config else {
        return Ok(());
    };
    if !selected(&level, kind) {
        return Ok(());
    }
    let redrive_count: i64 = db.query_row("SELECT COALESCE(json_extract(document,'$.redriveCount'),0) FROM stepfunctions_executions WHERE arn=?1", [execution], |row| row.get(0))?;
    let timestamp = (timestamp * 1000.0).round() as i64;
    let mut message = json!({"id":sequence.to_string(),"previous_event_id":(sequence-1).to_string(),
        "event_timestamp":timestamp.to_string(),"type":kind,"execution_arn":execution,"redrive_count":redrive_count.to_string()});
    if details.is_object() {
        let mut details = details.clone();
        if !include {
            let fields = details.as_object_mut().expect("details");
            for name in [
                "input",
                "inputDetails",
                "output",
                "outputDetails",
                "parameters",
                "assignedVariables",
                "assignedVariablesDetails",
            ] {
                fields.remove(name);
            }
        }
        message["details"] = details;
    }
    truncate(&mut message);
    db.execute(
        "INSERT INTO stepfunctions_log_events(execution,timestamp,message) VALUES(?1,?2,?3)",
        params![execution, timestamp, message.to_string()],
    )?;
    Ok(())
}

fn truncate(message: &mut Value) {
    let mut fields = vec![("input", None), ("output", None), ("parameters", None)];
    if let Some(values) = message["details"]["assignedVariables"].as_object() {
        fields.extend(values.keys().map(|key| ("assignedVariables", Some(key.clone()))));
    }
    let payload_bytes: usize = fields.iter().filter_map(|(field, key)| {
        let value = &message["details"][field];
        key.as_ref().map_or(value, |key| &value[key]).as_str()
    }).map(|v| json!(v).to_string().len() - 2).sum();
    let overhead = message.to_string().len() - payload_bytes;
    let mut remaining = (256_usize * 1024).saturating_sub(overhead + 1024).min(248 * 1024);
    for (field, key) in fields {
        let Some(value) = message.get_mut("details").and_then(|details| details.get_mut(field)) else { continue; };
        let value = if let Some(key) = &key { &mut value[key] } else { value };
        let Some(text) = value.as_str() else { continue; };
        let mut end = 0;
        for (offset, c) in text.char_indices() {
            let bytes = match c {
                '"' | '\\' | '\n' | '\r' | '\t' | '\u{0008}' | '\u{000c}' => 2,
                c if c < '\u{0020}' => 6,
                c => c.len_utf8(),
            };
            if bytes > remaining { break; }
            remaining -= bytes;
            end = offset + c.len_utf8();
        }
        if end < text.len() {
            *value = json!(&text[..end]);
            if field != "parameters" { message["details"][format!("{field}Details")] = json!({"truncated":true}); }
        }
    }
}

#[cfg(any(feature = "logs", feature = "discovery"))]
struct Batch {
    execution: String,
    ctx: Context,
    group: String,
    stream: String,
    automatic: bool,
    remote: bool,
    attempts: i64,
    last: i64,
    events: Vec<Value>,
}

#[cfg(any(feature = "logs", feature = "discovery"))]
fn pending(store: &Store, discovery: bool) -> Result<Vec<Batch>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let rows = {
        let mut statement=tx.prepare("SELECT execution,account,region,log_group,log_stream,automatic,remote,attempts FROM stepfunctions_execution_logs l
            WHERE available<=?1 AND EXISTS(SELECT 1 FROM stepfunctions_log_events e WHERE e.execution=l.execution)
            AND ((?2 AND (remote IS NULL OR remote=0)) OR (?3 AND (remote IS NULL OR remote=1))) ORDER BY (SELECT min(e.id) FROM stepfunctions_log_events e WHERE e.execution=l.execution) LIMIT 32")?;
        statement
            .query_map(params![now(), cfg!(feature = "logs"), discovery], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, bool>(5)?,
                    r.get::<_, Option<bool>>(6)?,
                    r.get::<_, i64>(7)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut batches = Vec::new();
    for (execution, account, region, group, stream, automatic, remote, attempts) in rows {
        let remote = remote.unwrap_or(!cfg!(feature = "logs"));
        tx.execute("UPDATE stepfunctions_execution_logs SET remote=?2 WHERE execution=?1 AND remote IS NULL",params![execution,remote])?;
        let mut events = Vec::new();
        let mut last = 0;
        let mut bytes = 0;
        let mut bounds: Option<(i64, i64)> = None;
        let mut statement=tx.prepare("SELECT id,timestamp,message FROM stepfunctions_log_events WHERE execution=?1 ORDER BY id LIMIT 1000")?;
        let rows = statement.query_map([&execution], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (id, timestamp, message) = row?;
            if !events.is_empty()
                && (bytes + message.len() + 26 > 1048576
                    || bounds.is_some_and(|(min, max)| {
                        max.max(timestamp) - min.min(timestamp) > 86400000
                    }))
            {
                break;
            }
            bounds = Some(bounds.map_or((timestamp, timestamp), |(min, max)| {
                (min.min(timestamp), max.max(timestamp))
            }));
            bytes += message.len() + 26;
            last = id;
            events.push(json!({"timestamp":timestamp,"message":message}));
        }
        events.sort_by_key(|event| event["timestamp"].as_i64().expect("timestamp"));
        batches.push(Batch {
            execution,
            ctx: Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            },
            group,
            stream,
            automatic,
            remote,
            attempts,
            last,
            events,
        });
    }
    tx.commit()?;
    Ok(batches)
}

#[cfg(any(feature = "logs", feature = "discovery"))]
impl Batch {
    fn requests(&self) -> Vec<(&'static str, Value)> {
        let mut calls = Vec::new();
        if self.automatic {
            calls.push(("CreateLogGroup", json!({"logGroupName":self.group})));
        }
        calls.push((
            "CreateLogStream",
            json!({"logGroupName":self.group,"logStreamName":self.stream}),
        ));
        calls.push((
            "PutLogEvents",
            json!({"logGroupName":self.group,"logStreamName":self.stream,"logEvents":self.events}),
        ));
        calls
    }
    fn ack(&self, db: &Connection) -> Result<(), Error> {
        db.execute(
            "DELETE FROM stepfunctions_log_events WHERE execution=?1 AND id<=?2",
            params![self.execution, self.last],
        )?;
        db.execute("UPDATE stepfunctions_execution_logs SET attempts=0,available=0,last_error=NULL WHERE execution=?1",[&self.execution])?;
        Ok(())
    }
    fn failed(&self, store: &Store, error: &Error) -> Result<(), Error> {
        let delay = (1_i64 << self.attempts.min(6)).min(60) as f64;
        store.lock()?.execute("UPDATE stepfunctions_execution_logs SET attempts=attempts+1,available=?2,last_error=?3 WHERE execution=?1",params![self.execution,now()+delay,error.to_string()])?;
        Ok(())
    }
}

#[cfg(any(feature = "logs", feature = "discovery"))]
fn accepted(action: &str, result: Result<Value, Error>) -> Result<(), Error> {
    match result {
        Err(error)
            if action != "PutLogEvents" && error.code == "ResourceAlreadyExistsException" =>
        {
            Ok(())
        }
        Err(error) => Err(error),
        Ok(value) => {
            if value["rejectedLogEventsInfo"]["tooNewLogEventStartIndex"].is_number() {
                return Err(Error::new(
                    "InvalidParameterException",
                    "Workflow logs are ahead of the destination clock",
                ));
            }
            if value.get("rejectedLogEventsInfo").is_some() {
                tracing::warn!(
                    "Workflow logs outside destination retention/ingestion window were discarded"
                );
            }
            Ok(())
        }
    }
}

/// Deliver local workflow logs atomically with their source acknowledgement.
pub fn deliver(store: &Store) -> Result<usize, Error> {
    #[cfg(feature = "logs")]
    {
        let mut delivered = 0;
        for batch in pending(store, false)? {
            debug_assert!(!batch.remote);
            let result = (|| {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                for (action, input) in batch.requests() {
                    accepted(
                        action,
                        crate::logs::dispatch(&tx, &batch.ctx, action, &input),
                    )?;
                }
                batch.ack(&tx)?;
                tx.commit()?;
                Ok::<_, Error>(())
            })();
            if let Err(error) = result {
                batch.failed(store, &error)?;
            } else {
                delivered += batch.events.len();
            }
        }
        Ok(delivered)
    }
    #[cfg(not(feature = "logs"))]
    {
        let _ = store;
        Ok(0)
    }
}

/// Run one worker per store, separately from execution. Independent acknowledgements
/// are at least once; every replay retains the execution and event IDs.
#[cfg(feature = "discovery")]
pub async fn deliver_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    let mut delivered = 0;
    for batch in pending(store, services.is_some())? {
        let result = async {
            for (action, input) in batch.requests() {
                let response = if batch.remote {
                    services
                        .ok_or_else(|| {
                            Error::new(
                                "ServiceDisabled",
                                "Independent Logs discovery is unavailable",
                            )
                        })?
                        .json(
                            &batch.ctx,
                            "logs",
                            &format!("Logs_20140328.{action}"),
                            &input,
                        )
                        .await
                } else {
                    #[cfg(feature = "logs")]
                    {
                        crate::logs::handle_discovered(store, services, &batch.ctx, action, &input)
                            .await
                    }
                    #[cfg(not(feature = "logs"))]
                    {
                        Err(Error::new(
                            "ServiceDisabled",
                            "Local CloudWatch Logs is not enabled",
                        ))
                    }
                };
                accepted(action, response)?;
            }
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            batch.ack(&tx)?;
            tx.commit()?;
            Ok::<_, Error>(())
        }
        .await;
        if let Err(error) = result {
            batch.failed(store, &error)?;
        } else {
            delivered += batch.events.len();
        }
    }
    Ok(delivered)
}
