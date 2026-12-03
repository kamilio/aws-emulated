//! Durable execution records, independent of source acknowledgements and Logs availability.
use super::delivery::Batch;
use super::*;
use crate::discovery::Discovery;

pub(super) fn destination(ctx: &Context, config: &Value) -> Result<Option<(String, bool)>, Error> {
    let Some(log) = config.get("LogConfiguration") else {
        return Ok(Some((
            format!("/aws/vendedlogs/pipes/{}", required(config, "Name")?),
            true,
        )));
    };
    let Some(arn) = log["CloudwatchLogsLogDestination"]["LogGroupArn"].as_str() else {
        return Ok(None);
    };
    let prefix = format!(
        "arn:{}:logs:{}:{}:log-group:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn.strip_prefix(&prefix).ok_or_else(|| {
        invalid("Log group must belong to the pipe account, partition and region")
    })?;
    let name = name.strip_suffix(":*").unwrap_or(name);
    if name.is_empty()
        || name.len() > 512
        || name.starts_with("aws/")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_/#".contains(&b))
    {
        return Err(invalid("Invalid CloudWatch log group ARN"));
    }
    Ok(Some((name.to_owned(), false)))
}

pub(super) fn begin(store: &Store, batch: &mut Batch, payload: &Value) -> Result<(), Error> {
    batch.document["execution"] = json!(uuid::Uuid::new_v4().to_string());
    batch.document["partial"] = json!(false);
    record(
        store,
        batch,
        "ExecutionStarted",
        &json!({"payload":payload.to_string()}),
    )
}

pub(super) fn failure(error: &Error, service: &str) -> Value {
    let message: String = error.message.chars().take(4096).collect();
    json!({"error":{"httpStatusCode":error.status.as_u16(),"message":message,
        "details":error.code,"awsService":service,"requestId":null}})
}

pub(super) fn record(
    store: &Store,
    batch: &Batch,
    kind: &str,
    details: &Value,
) -> Result<(), Error> {
    let Some(execution) = batch.document["execution"].as_str() else {
        return Ok(());
    };
    let config = &batch.document["config"];
    let configured = config
        .get("LogConfiguration")
        .map_or("INFO", |v| v["Level"].as_str().unwrap_or("OFF"));
    let level = if kind.ends_with("Failed") || kind.ends_with("Timeout") {
        "ERROR"
    } else if kind.contains("Invocation")
        || kind.contains("Transformation")
        || kind.ends_with("Skipped")
    {
        "TRACE"
    } else {
        "INFO"
    };
    if configured == "OFF"
        || (configured == "ERROR" && level != "ERROR")
        || (configured == "INFO" && level == "TRACE")
    {
        return Ok(());
    }
    let Some((group, automatic)) = destination(&batch.ctx, config)? else {
        return Ok(());
    };
    let include = config["LogConfiguration"]["IncludeExecutionData"]
        .as_array()
        .is_some_and(|v| v.contains(&json!("ALL")));
    let timestamp = chrono::Utc::now().timestamp_millis();
    let mut message = json!({"executionId":execution,"timestamp":timestamp,"messageType":kind,
        "resourceArn":config["Arn"],"logLevel":level,"truncatedFields":null,"error":null});
    for (key, value) in details.as_object().into_iter().flatten() {
        if include || !matches!(key.as_str(), "payload" | "awsRequest" | "awsResponse") {
            message[key] = value.clone();
        }
    }
    truncate(&mut message);
    store.lock()?.execute("INSERT INTO pipe_log_events(account,region,log_group,log_stream,remote,automatic,event) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![batch.ctx.account,batch.ctx.region,group,
        format!("{}/{}",required(config,"Name")?,batch.pipe),batch.document["bindings"]["Logs"]!="local",automatic,
        json!({"timestamp":timestamp,"message":message.to_string()}).to_string()])?;
    Ok(())
}

fn truncate(message: &mut Value) {
    for key in ["payload", "awsRequest", "awsResponse"] {
        if message.to_string().len() <= 256 * 1024 {
            break;
        }
        let Some(value) = message[key].as_str().map(str::to_owned) else {
            continue;
        };
        if message["truncatedFields"].is_null() {
            message["truncatedFields"] = json!([]);
        }
        message["truncatedFields"]
            .as_array_mut()
            .unwrap()
            .push(json!(key));
        message[key] = json!("");
        let mut remaining = (256_usize * 1024).saturating_sub(message.to_string().len());
        let mut end = 0;
        for (offset, c) in value.char_indices() {
            let bytes = match c {
                '"' | '\\' | '\n' | '\r' | '\t' | '\u{0008}' | '\u{000c}' => 2,
                c if c < '\u{0020}' => 6,
                c => c.len_utf8(),
            };
            if bytes > remaining {
                break;
            }
            remaining -= bytes;
            end = offset + c.len_utf8();
        }
        message[key] = json!(&value[..end]);
    }
}

pub(super) fn invocation(
    store: &Store,
    batch: &Batch,
    slot: &str,
    request: &Value,
    response: Option<&Value>,
    request_id: Option<&str>,
    result: &Result<Value, Error>,
) -> Result<(), Error> {
    let mut details = match result {
        Ok(_) => json!({}),
        Err(error) => failure(
            error,
            service(&batch.ctx, required(&batch.document["config"], slot)?)?,
        ),
    };
    if result.is_err() {
        details["error"]["requestId"] = json!(request_id);
    }
    details["awsRequest"] = json!(request.to_string());
    if let Some(response) = response {
        details["awsResponse"] = json!(response.to_string());
    }
    record(
        store,
        batch,
        &format!(
            "{slot}Invocation{}",
            if result.is_ok() {
                "Succeeded"
            } else {
                "Failed"
            }
        ),
        &details,
    )
}

struct Delivery {
    ctx: Context,
    group: String,
    stream: String,
    remote: bool,
    automatic: bool,
    first: i64,
    last: i64,
    attempts: u32,
    events: Vec<Value>,
}

/// Deliver queued execution logs. Run one caller per store, separately from execution.
/// The Pipes worker does this automatically, including embedded routers.
/// Lost remote acknowledgements replay the same execution records.
pub async fn deliver(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    let batches = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT id,account,region,log_group,log_stream,remote,automatic,attempts FROM pipe_log_events e WHERE available<=?1 AND NOT EXISTS(
            SELECT 1 FROM pipe_log_events p WHERE p.account=e.account AND p.region=e.region AND p.log_group=e.log_group AND p.log_stream=e.log_stream AND p.id<e.id) ORDER BY id LIMIT 32")?;
        let heads = query
            .query_map([now()], |r| {
                Ok(Delivery {
                    first: r.get(0)?,
                    last: 0,
                    ctx: Context {
                        account: r.get(1)?,
                        region: r.get(2)?,
                        endpoint: String::new(),
                        identity: None,
                        access_key: String::new(),
                    },
                    group: r.get(3)?,
                    stream: r.get(4)?,
                    remote: r.get(5)?,
                    automatic: r.get(6)?,
                    attempts: r.get(7)?,
                    events: Vec::new(),
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut batches = Vec::new();
        for mut batch in heads {
            let mut q=db.prepare("SELECT id,remote,automatic,event FROM pipe_log_events WHERE account=?1 AND region=?2 AND log_group=?3 AND log_stream=?4 ORDER BY id LIMIT 256")?;
            let rows = q.query_map(
                params![
                    batch.ctx.account,
                    batch.ctx.region,
                    batch.group,
                    batch.stream
                ],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, bool>(1)?,
                        r.get::<_, bool>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                },
            )?;
            let mut size = 0;
            let mut bounds: Option<(i64, i64)> = None;
            for row in rows {
                let (id, remote, automatic, raw) = row?;
                if remote != batch.remote || automatic != batch.automatic {
                    break;
                }
                let event: Value = serde_json::from_str(&raw)?;
                let timestamp = event["timestamp"]
                    .as_i64()
                    .ok_or_else(|| Error::internal("Invalid pipe log timestamp"))?;
                let bytes = event["message"].as_str().unwrap().len() + 26;
                if !batch.events.is_empty()
                    && (size + bytes > 1048576
                        || bounds.is_some_and(|(min, max)| {
                            max.max(timestamp) - min.min(timestamp) > 86400000
                        }))
                {
                    break;
                }
                bounds = Some(bounds.map_or((timestamp, timestamp), |(min, max)| {
                    (min.min(timestamp), max.max(timestamp))
                }));
                size += bytes;
                batch.last = id;
                batch.events.push(event);
            }
            batch
                .events
                .sort_by_key(|v| v["timestamp"].as_i64().unwrap());
            batches.push(batch);
        }
        batches
    };
    let results=futures_util::future::join_all(batches.into_iter().map(|batch|async move {
        let result=async {
            let mut requests=Vec::new();
            if batch.automatic { requests.push(("CreateLogGroup",json!({"logGroupName":batch.group}))); }
            requests.push(("CreateLogStream",json!({"logGroupName":batch.group,"logStreamName":batch.stream})));
            requests.push(("PutLogEvents",json!({"logGroupName":batch.group,"logStreamName":batch.stream,"logEvents":batch.events})));
            for (action,input) in requests {
                let result=if batch.remote {
                    services.ok_or_else(||Error::new("ServiceDisabled","Independent Logs discovery is unavailable"))?
                        .json(&batch.ctx,"logs",&format!("Logs_20140328.{action}"),&input).await
                } else {
                    #[cfg(feature="logs")]
                    { crate::logs::handle_discovered(store,services,&batch.ctx,action,&input).await }
                    #[cfg(not(feature="logs"))]
                    { Err(Error::new("ServiceDisabled","Locally bound Logs module is disabled")) }
                };
                match result {
                    Err(error) if action!="PutLogEvents" && error.code=="ResourceAlreadyExistsException"=>{},
                    Err(error)=>return Err(error),
                    Ok(v) if v["rejectedLogEventsInfo"]["tooNewLogEventStartIndex"].is_number()=>return Err(Error::new("InvalidParameterException","Pipe logs are ahead of the destination clock")),
                    Ok(_)=>{},
                }
            }
            store.lock()?.execute("DELETE FROM pipe_log_events WHERE account=?1 AND region=?2 AND log_group=?3 AND log_stream=?4 AND id<=?5",params![batch.ctx.account,batch.ctx.region,batch.group,batch.stream,batch.last])?;
            Ok::<_,Error>(batch.events.len())
        }.await;
        match result {
            Ok(n)=>Ok(n),
            Err(error)=>{
                store.lock()?.execute("UPDATE pipe_log_events SET attempts=attempts+1,available=?2 WHERE id=?1",params![batch.first,now()+(1_u64<<batch.attempts.min(5))as f64])?;
                tracing::debug!(%error,group=%batch.group,"Pipe logs will retry");
                Ok::<_,Error>(0)
            }
        }
    })).await;
    results
        .into_iter()
        .try_fold(0, |sum, result| Ok(sum + result?))
}
