use super::*;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn enqueue(
    db: &Connection,
    ctx: &Context,
    name: &str,
    version: &str,
    executed_version: &str,
    payload: &[u8],
    chain_depth: u32,
) -> Result<(), Error> {
    if !exists(db, ctx, name, version)? || !exists(db, ctx, name, executed_version)? {
        return Err(not_found("Function not found"));
    }
    if chain_depth >= 16 && !recursion::allows(db, ctx, name)? {
        tracing::warn!(function=%name, chain_depth, "Dropping recursive Lambda destination invocation");
        return Ok(());
    }
    let dead_letter: Option<String> = db.query_row("SELECT json_extract(configuration,'$.DeadLetterConfig.TargetArn') FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,executed_version],|r|r.get(0))?;
    let time = now();
    db.execute("INSERT INTO lambda_events(id,account,region,name,version,payload,created,available,executed_version,chain_depth,dead_letter) VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?8,?9,?10)",params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,name,version,payload,time,executed_version,chain_depth,dead_letter])?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    function: &Value,
    version: &str,
    method: &Method,
    suffix: Option<&str>,
    query: &BTreeMap<String, String>,
    input: &Value,
) -> Result<Response, Error> {
    let name = function["FunctionName"].as_str().expect("function name");
    if suffix == Some("list") && *method == Method::GET {
        let mut statement=db.prepare("SELECT document FROM lambda_event_configs WHERE account=?1 AND region=?2 AND name=?3 ORDER BY version")?;
        let values = statement
            .query_map(params![ctx.account, ctx.region, name], |r| {
                r.get::<_, String>(0)
            })?
            .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
            .collect::<Result<Vec<_>, Error>>()?;
        return Ok(axum::Json(page(values, "FunctionEventInvokeConfigs", query)?).into_response());
    }
    if suffix.is_some() {
        return Err(Error::unsupported("Lambda event configuration path"));
    }
    let previous:Option<String>=db.query_row("SELECT document FROM lambda_event_configs WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,version],|r|r.get(0)).optional()?;
    match *method {
        Method::GET => Ok(axum::Json(serde_json::from_str::<Value>(
            &previous.ok_or_else(|| not_found("Event invocation configuration not found"))?,
        )?)
        .into_response()),
        Method::DELETE => {
            if previous.is_none() {
                return Err(not_found("Event invocation configuration not found"));
            }
            db.execute("DELETE FROM lambda_event_configs WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,version])?;
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        Method::PUT | Method::POST => {
            let mut config = if *method == Method::POST {
                serde_json::from_str::<Value>(
                    &previous
                        .ok_or_else(|| not_found("Event invocation configuration not found"))?,
                )?
            } else {
                json!({"DestinationConfig":{"OnSuccess":{},"OnFailure":{}}})
            };
            for (field, min, max) in [
                ("MaximumRetryAttempts", 0, 2),
                ("MaximumEventAgeInSeconds", 60, 21600),
            ] {
                if let Some(value) = input.get(field) {
                    if value.as_u64().is_none_or(|v| v < min || v > max) {
                        return Err(invalid(&format!("{field} must be between {min} and {max}")));
                    }
                    config[field] = value.clone();
                }
            }
            if let Some(destinations) = input.get("DestinationConfig") {
                let destinations = destinations
                    .as_object()
                    .ok_or_else(|| invalid("DestinationConfig must be an object"))?;
                for (kind, destination) in destinations {
                    if !matches!(kind.as_str(), "OnSuccess" | "OnFailure") {
                        return Err(invalid("Invalid destination type"));
                    }
                    let destination = destination
                        .as_object()
                        .ok_or_else(|| invalid("Destination must be an object"))?;
                    let Some(arn) = destination.get("Destination") else {
                        continue;
                    };
                    let arn = arn
                        .as_str()
                        .ok_or_else(|| invalid("Destination ARN must be a string"))?;
                    if !arn.is_empty() {
                        destinations::validate(db, ctx, arn)?;
                    }
                    config["DestinationConfig"][kind] = if arn.is_empty() {
                        json!({})
                    } else {
                        json!({"Destination":arn})
                    };
                }
            }
            config["FunctionArn"] = if version == "$LATEST" {
                json!(format!("{}:$LATEST", required(function, "FunctionArn")?))
            } else {
                function["FunctionArn"].clone()
            };
            config["LastModified"] = json!(now());
            db.execute("INSERT INTO lambda_event_configs(account,region,name,version,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name,version) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,name,version,config.to_string()])?;
            Ok(axum::Json(config).into_response())
        }
        _ => Err(Error::unsupported("Lambda event configuration method")),
    }
}

fn defaults() -> Value {
    json!({"MaximumRetryAttempts":2,"MaximumEventAgeInSeconds":21600,"DestinationConfig":{"OnSuccess":{},"OnFailure":{}}})
}
/// Release interrupted async work after acquiring the database's exclusive process lock.
pub fn recover_events(store: &Store) -> Result<(), Error> {
    store
        .lock()?
        .execute("UPDATE lambda_events SET claimed=0", [])?;
    Ok(())
}

/// One durably claimed event. Call `deliver` exactly once; interrupted claims are recovered on restart.
pub struct Event {
    id: String,
    ctx: Context,
    name: String,
    version: String,
    payload: Vec<u8>,
    created: f64,
    attempts: i64,
    failures: i64,
    terminal: Option<String>,
    response: Option<Vec<u8>>,
    settings: Value,
    executed_version: Option<String>,
    chain_depth: u32,
    dead_letter: Option<String>,
}

/// Claim at most one event per function version; unrelated functions may execute concurrently.
pub fn claim_event(store: &Store, endpoint: &str) -> Result<Option<Event>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let time = now();
    let event=tx.query_row("SELECT e.id,e.account,e.region,e.name,e.version,e.payload,e.created,e.attempts,e.failures,e.terminal,e.response,c.document,e.executed_version,e.chain_depth,e.dead_letter FROM lambda_events e LEFT JOIN lambda_event_configs c ON c.account=e.account AND c.region=e.region AND c.name=e.name AND c.version=e.version WHERE e.claimed=0 AND (e.available<=?1 OR e.created+COALESCE(json_extract(c.document,'$.MaximumEventAgeInSeconds'),21600)<=?1) AND NOT EXISTS(SELECT 1 FROM lambda_events active WHERE active.claimed=1 AND active.account=e.account AND active.region=e.region AND active.name=e.name AND active.version=e.version) ORDER BY e.available,e.created,e.id LIMIT 1",[time],|row|{
        Ok((Event { id:row.get(0)?,ctx:Context { account:row.get(1)?,region:row.get(2)?,endpoint:endpoint.into(),identity:None,access_key:String::new() },name:row.get(3)?,version:row.get(4)?,payload:row.get(5)?,created:row.get(6)?,attempts:row.get(7)?,failures:row.get(8)?,terminal:row.get(9)?,response:row.get(10)?,settings:Value::Null,executed_version:row.get(12)?,chain_depth:row.get(13)?,dead_letter:row.get(14)? },row.get::<_,Option<String>>(11)?))
    }).optional()?;
    let Some((mut event, settings)) = event else {
        return Ok(None);
    };
    event.settings = defaults();
    if let Some(settings) = settings {
        let settings: serde_json::Map<String, Value> = serde_json::from_str(&settings)?;
        event
            .settings
            .as_object_mut()
            .expect("event settings")
            .extend(settings);
    }
    tx.execute(
        "UPDATE lambda_events SET claimed=1 WHERE id=?1",
        [&event.id],
    )?;
    tx.commit()?;
    Ok(Some(event))
}

impl Event {
    pub async fn deliver(mut self, store: &Store, runtimes: &Runtimes) -> Result<(), Error> {
        let result = self.run(store, runtimes).await;
        if result.is_err() {
            let delay = (5.0 * 2f64.powi(self.attempts.min(6) as i32)).min(300.0);
            store.lock()?.execute(
                "UPDATE lambda_events SET claimed=0,available=?1 WHERE id=?2",
                params![
                    (now() + delay).min(
                        self.created
                            + self.settings["MaximumEventAgeInSeconds"]
                                .as_f64()
                                .expect("event age")
                    ),
                    self.id
                ],
            )?;
        }
        result
    }
    async fn run(&mut self, store: &Store, runtimes: &Runtimes) -> Result<(), Error> {
        if self.terminal.is_none() {
            let expires = self.created
                + self.settings["MaximumEventAgeInSeconds"]
                    .as_f64()
                    .expect("event age");
            if now() >= expires {
                self.terminal = Some("EventAgeExceeded".into());
                if self.response.is_none() {
                    self.response = Some(serde_json::to_vec(
                        &json!({"errorType":"EventAgeExceeded","errorMessage":"Asynchronous event expired before successful delivery"}),
                    )?);
                }
            } else {
                let loaded = {
                    let db = store.lock()?;
                    load(
                        &db,
                        &self.ctx,
                        &self.name,
                        self.executed_version.as_deref().unwrap_or(&self.version),
                        true,
                    )
                };
                let (mut config, code, _) = match loaded {
                    Ok(value) => value,
                    Err(error) if error.status == StatusCode::NOT_FOUND => {
                        store
                            .lock()?
                            .execute("DELETE FROM lambda_events WHERE id=?1", [&self.id])?;
                        return Ok(());
                    }
                    Err(error) => return Err(error),
                };
                config["FunctionArn"] = json!(function_arn(&self.ctx, &self.name, &self.version));
                self.executed_version = Some(required(&config, "Version")?.into());
                let output = runtimes
                    .invoke(
                        &self.ctx,
                        &config,
                        &code,
                        self.payload.clone().into(),
                        None,
                        false,
                        &self.id,
                        None,
                        || {
                            // Persist an attempt only after concurrency admission, before
                            // starting code. Throttled events have not executed an attempt.
                            store.lock()?.execute(
                                "UPDATE lambda_events SET attempts=?1,executed_version=?2 WHERE id=?3",
                                params![self.attempts + 1, self.executed_version, self.id],
                            )?;
                            self.attempts += 1;
                            Ok(())
                        },
                    )
                    .await;
                let output = match output {
                    Err(error)
                        if error.code == "TooManyRequestsException"
                            && concurrency::reservation(
                                &*store.lock()?,
                                &self.ctx,
                                &self.name,
                            )? == Some(0) =>
                    {
                        // A zero reservation discards accepted events immediately. Keep
                        // an earlier attempt's response, if present, for the destination.
                        if self.response.is_none() {
                            self.response = Some(serde_json::to_vec(
                                &json!({"errorType":error.code,"errorMessage":error.message}),
                            )?);
                            self.terminal = Some("ReservedConcurrencyExceeded".into());
                        } else {
                            self.terminal = Some("RetriesExhausted".into());
                        }
                        None
                    }
                    Err(error) => return Err(error),
                    Ok(output) => Some(output),
                };
                if let Some(output) = output {
                    self.response = Some(output.body.to_vec());
                    if output.failed
                        && self.failures
                            < self.settings["MaximumRetryAttempts"]
                                .as_i64()
                                .expect("retry count")
                        && now() < expires
                    {
                        self.failures += 1;
                        let available = (now() + 60.0 * self.failures as f64).min(expires);
                        store.lock()?.execute("UPDATE lambda_events SET claimed=0,failures=?1,available=?2,response=?3 WHERE id=?4",params![self.failures,available,self.response,self.id])?;
                        return Ok(());
                    }
                    self.terminal = Some(
                        if output.failed {
                            "RetriesExhausted"
                        } else {
                            "Success"
                        }
                        .into(),
                    );
                }
            }
            store.lock()?.execute(
                "UPDATE lambda_events SET terminal=?1,response=?2 WHERE id=?3",
                params![self.terminal, self.response, self.id],
            )?;
        }
        let success = self.terminal.as_deref() == Some("Success");
        let destination = self.settings["DestinationConfig"]
            [if success { "OnSuccess" } else { "OnFailure" }]["Destination"]
            .as_str();
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        // The function may have been deleted while its handler was executing.
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM lambda_events WHERE id=?1)",
            [&self.id],
            |r| r.get(0),
        )?;
        if !present {
            return Ok(());
        }
        let selected = destination.map(|arn| (arn, false)).or_else(|| {
            if success {
                None
            } else {
                self.dead_letter
                    .as_deref()
                    .filter(|arn| !arn.is_empty())
                    .map(|arn| (arn, true))
            }
        });
        if let Some((destination, dead_letter)) = selected {
            let reserved_zero = self.terminal.as_deref() == Some("ReservedConcurrencyExceeded");
            let condition = if reserved_zero {
                Some("RetriesExhausted")
            } else {
                self.terminal.as_deref()
            };
            let mut response_context = json!({"statusCode":if reserved_zero {429} else {200},"executedVersion":self.executed_version.as_deref().unwrap_or(&self.version)});
            if !success {
                response_context["functionError"] = json!("Unhandled");
            }
            let response = self.response.as_deref().unwrap_or(b"null");
            let record = json!({"version":"1.0","timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"requestContext":{"requestId":self.id,"functionArn":function_arn(&self.ctx,&self.name,&self.version),"condition":condition,"approximateInvokeCount":self.attempts},"requestPayload":serde_json::from_slice::<Value>(&self.payload)?,"responseContext":response_context,"responsePayload":serde_json::from_slice::<Value>(response).unwrap_or(json!(String::from_utf8_lossy(response)))});
            tx.execute_batch("SAVEPOINT lambda_destination")?;
            let depth = self.chain_depth.saturating_add(1);
            let result = if dead_letter {
                let message = record["responsePayload"]["errorMessage"]
                    .as_str()
                    .unwrap_or("Unhandled");
                let end = message.floor_char_boundary(message.len().min(1024));
                let attributes = json!({
                    "RequestID":{"DataType":"String","StringValue":self.id},
                    "ErrorCode":{"DataType":"Number","StringValue":if reserved_zero {"429"} else {"200"}},
                    "ErrorMessage":{"DataType":"String","StringValue":&message[..end]},
                });
                destinations::dead_letter(
                    &tx,
                    &self.ctx,
                    destination,
                    &self.payload,
                    &attributes,
                    depth,
                )
            } else {
                destinations::deliver(&tx, &self.ctx, destination, &record, depth)
            };
            if let Err(error) = result {
                tx.execute_batch("ROLLBACK TO lambda_destination")?;
                // Module removal must not acknowledge and lose accepted results.
                if error.code == "ServiceDisabled" {
                    return Err(error);
                }
                tracing::error!(event=%self.id,%destination,%error,"Lambda destination delivery failed");
            }
            tx.execute_batch("RELEASE lambda_destination")?;
        } else if !success {
            tracing::warn!(event=%self.id,function=%self.name,condition=?self.terminal,"Asynchronous Lambda invocation discarded after failure");
        }
        tx.execute("DELETE FROM lambda_events WHERE id=?1", [&self.id])?;
        tx.commit()?;
        Ok(())
    }
}
