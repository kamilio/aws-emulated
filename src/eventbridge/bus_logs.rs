//! EventBridge event processing steps and best-effort local log delivery.
//! https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-event-logs-schema.html
use super::*;
use crate::logs::vended;
use targets::Delivery;

pub(super) struct Trace<'a> {
    db: &'a Connection,
    ctx: &'a Context,
    bus: String,
    event: Value,
    pub request: String,
    invocation: Option<String>,
    full: bool,
    destinations: Vec<(u8, String)>,
}

fn level(value: &str) -> u8 {
    match value {
        "TRACE" | "TRACE_LOGS" => 3,
        "INFO" | "INFO_LOGS" => 2,
        "ERROR" | "ERROR_LOGS" => 1,
        _ => 0,
    }
}

impl<'a> Trace<'a> {
    fn load(
        db: &'a Connection,
        ctx: &'a Context,
        name: &str,
        event: &Value,
        request: Option<&str>,
    ) -> Option<Self> {
        let (setting,detail):(Option<String>,Option<String>)=db.prepare_cached(
            "SELECT json_extract(document,'$.LogConfig.Level'),json_extract(document,'$.LogConfig.IncludeDetail')
             FROM eventbridge_buses WHERE account=?1 AND region=?2 AND name=?3"
        ).ok()?.query_row(params![ctx.account,ctx.region,name],|row|Ok((row.get(0)?,row.get(1)?))).ok()?;
        let limit = level(setting.as_deref()?);
        if limit == 0 {
            return None;
        }
        let bindings = vended::bindings(
            db,
            &ctx.account,
            ctx.partition(),
            &arn(ctx, &format!("event-bus/{name}")),
        )
        .ok()?;
        let destinations = bindings
            .into_iter()
            .filter(|(region, _, _, _)| region == &ctx.region)
            .map(|(_, source, delivery, dest)| {
                let target=json!({"DestinationAccount":dest["arn"].as_str().and_then(|v|v.split(':').nth(4)), "Kind":dest["deliveryDestinationType"],"Arn":dest["deliveryDestinationConfiguration"]["destinationResourceArn"],
                    "S3":delivery["s3DeliveryConfiguration"],"EventBusName":name,"Format":"json","Fields":delivery["recordFields"]});
                (limit.min(level(&source)),target.to_string())
            })
            .collect::<Vec<_>>();
        if destinations.is_empty() {
            return None;
        }
        Some(Self {
            db,
            ctx,
            bus: name.into(),
            event: event.clone(),
            request: request
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            invocation: None,
            full: detail.as_deref() == Some("FULL"),
            destinations,
        })
    }

    pub(super) fn emit(&self, step: &str, details: Value, error: Option<&Error>) {
        let severity = match step {
            "EVENT_RECEIPT"
            | "RULE_MATCH_START"
            | "INVOCATION_ATTEMPT_START"
            | "INVOCATION_ATTEMPT_SUCCESS" => "TRACE",
            "EVENT_INGEST_SUCCESS"
            | "NO_STANDARD_RULES_MATCHED"
            | "RULE_MATCH"
            | "INVOCATION_START"
            | "INVOCATION_SUCCESS" => "INFO",
            _ => "ERROR",
        };
        let mut destinations = self
            .destinations
            .iter()
            .filter(|(limit, _)| *limit >= level(severity))
            .peekable();
        if destinations.peek().is_none() {
            return;
        }
        let mut record = json!({"resource_arn":arn(self.ctx,&format!("event-bus/{}",self.bus)),
            "event_bus_name":self.bus,"request_id":self.request,"event_id":self.event,
            "message_timestamp_ms":chrono::Utc::now().timestamp_millis(),"message_type":step,
            "log_level":severity,"details":details});
        if let Some(id) = &self.invocation {
            record["invocation_id"] = json!(id);
        }
        if let Some(error) = error {
            let service = record["details"]["target_arn"]
                .as_str()
                .and_then(|v| v.split(':').nth(2))
                .unwrap_or("events");
            record["error"] = json!({"http_status_code":error.status.as_u16(),"error_message":error.message,"aws_service":service});
        }
        // Keep the complete record under the log event limit. Never split JSON.
        let mut encoded = record.to_string();
        for key in [
            "target_input",
            "target_properties",
            "target_response_body",
            "event_detail",
        ] {
            if encoded.len() < 1024 * 1024 {
                break;
            }
            if record["details"]
                .as_object_mut()
                .unwrap()
                .remove(key)
                .is_some()
            {
                if record["dropped_fields"].is_null() {
                    record["dropped_fields"] = json!([]);
                }
                record["dropped_fields"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(key));
                encoded = record.to_string();
            }
        }
        if encoded.len() >= 1024 * 1024 {
            return;
        }
        for (_, destination) in destinations {
            if let Err(error)=self.db.execute("INSERT INTO eventbridge_log_records(account,region,destination,record) VALUES(?1,?2,?3,?4)",params![self.ctx.account,self.ctx.region,destination,encoded]){
                tracing::warn!(%error,"EventBridge log record was not queued");
            }
        }
    }
}

pub(super) fn ingest<'a>(
    db: &'a Connection,
    ctx: &'a Context,
    name: &str,
    event: &Value,
    request: Option<&str>,
) -> Option<Trace<'a>> {
    let trace = Trace::load(db, ctx, name, &event["id"], request)?;
    let mut details = json!({"caller_account_id":event["account"],"source":event["source"],
        "detail_type":event["detail-type"],"resources":event["resources"]});
    if let Some(time) = event["time"]
        .as_str()
        .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
    {
        details["source_time_ms"] = json!(time.timestamp_millis());
    }
    if trace.full {
        details["event_detail"] = json!(event["detail"].to_string());
    }
    if request.is_some() {
        trace.emit("EVENT_INGEST_SUCCESS", details.clone(), None);
    }
    trace.emit("EVENT_RECEIPT", details.clone(), None);
    trace.emit("RULE_MATCH_START", details, None);
    Some(trace)
}

pub(super) fn rejected(
    db: &Connection,
    ctx: &Context,
    name: &str,
    entry: &Value,
    request: &str,
    error: &Error,
) {
    if let Some(trace) = Trace::load(db, ctx, name, &Value::Null, Some(request)) {
        let mut details = json!({"caller_account_id":ctx.account,"source":entry["Source"],"detail_type":entry["DetailType"],
            "resources":entry.get("Resources").cloned().unwrap_or(json!([]))});
        if trace.full {
            details["event_detail"] = entry["Detail"].clone();
        }
        trace.emit("EVENT_INGEST_FAILURE", details, Some(error));
    }
}

fn invocation<'a>(db: &'a Connection, d: &'a Delivery) -> Option<(Trace<'a>, Value)> {
    let log = &d.target["_BusLog"];
    let request = log["request"].as_str()?;
    let mut trace = Trace::load(
        db,
        &d.ctx,
        d.rule["EventBusName"].as_str()?,
        &d.event["id"],
        Some(request),
    )?;
    trace.invocation = Some(log["invocation"].as_str()?.into());
    let mut details = json!({"rule_arn":d.rule["Arn"],"target_arn":d.target["Arn"]});
    if let Some(role) = d.target.get("RoleArn") {
        details["role_arn"] = role.clone();
    }
    Some((trace, details))
}

fn include_input(trace: &Trace, d: &Delivery, details: &mut Value) {
    if trace.full
        && let Ok(payload) = input::apply(&d.target, &d.event, &d.rule, d.created)
    {
        details["target_input"] = json!(payload);
        let properties: serde_json::Map<_, _> = d
            .target
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(name, _)| name.ends_with("Parameters"))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        if !properties.is_empty() {
            details["target_properties"] = json!(Value::Object(properties).to_string());
        }
    }
}
pub(super) fn started(db: &Connection, d: &Delivery) {
    if d.terminal.is_some() {
        return;
    }
    if let Some((trace, mut details)) = invocation(db, d) {
        details["attempt_count"] = json!(d.attempts + 1);
        include_input(&trace, d, &mut details);
        if d.attempts == 0 {
            trace.emit("INVOCATION_START", details.clone(), None);
        }
        trace.emit("INVOCATION_ATTEMPT_START", details, None);
    }
}

fn attempt(details: &mut Value, d: &Delivery, status: &str) {
    details["attempt_count"] = json!(d.attempts + 1);
    details["attempt_type"] = json!(if d.attempts == 0 { "FIRST" } else { "RETRY" });
    details["invocation_status"] = json!(status);
}

pub(super) fn completed(db: &Connection, d: &Delivery) {
    let Some((trace, mut details)) = invocation(db, d) else {
        return;
    };
    if d.terminal.is_some() {
        if d.target["DeadLetterConfig"]["Arn"].is_string() {
            details["total_attempts"] = json!(d.attempts + 1);
            details["final_invocation_status"] = json!("DLQ");
            include_input(&trace, d, &mut details);
            trace.emit("INVOCATION_DLQ", details, None);
        }
        return;
    }
    let mut result = details.clone();
    attempt(&mut result, d, "SUCCESS");
    trace.emit("INVOCATION_ATTEMPT_SUCCESS", result, None);
    details["total_attempts"] = json!(d.attempts + 1);
    details["final_invocation_status"] = json!("SUCCESS");
    details["ingestion_to_success_latency_ms"] =
        json!(((now() - d.created) * 1000.).max(0.) as i64);
    include_input(&trace, d, &mut details);
    trace.emit("INVOCATION_SUCCESS", details, None);
}

pub(super) fn failed(db: &Connection, d: &Delivery, error: &Error, terminal: bool) {
    let Some((trace, mut details)) = invocation(db, d) else {
        return;
    };
    let throttled = matches!(
        error.code.as_str(),
        "ThrottlingException" | "TooManyRequestsException" | "RequestThrottled"
    );
    let mut result = details.clone();
    attempt(
        &mut result,
        d,
        if throttled { "THROTTLED" } else { "FAILURE" },
    );
    if throttled && d.attempts == 0 {
        let mut start = details.clone();
        start["attempt_count"] = json!(1);
        include_input(&trace, d, &mut start);
        trace.emit("INVOCATION_THROTTLE_START", start, Some(error));
    }
    let step = if throttled {
        "INVOCATION_ATTEMPT_THROTTLE"
    } else if terminal {
        "INVOCATION_ATTEMPT_PERMANENT_FAILURE"
    } else {
        "INVOCATION_ATTEMPT_RETRYABLE_FAILURE"
    };
    trace.emit(step, result, Some(error));
    if terminal {
        details["total_attempts"] = json!(d.attempts + 1);
        details["final_invocation_status"] = json!("FAILURE");
        include_input(&trace, d, &mut details);
        trace.emit("INVOCATION_FAILURE", details, Some(error));
    }
}

// AWS bus logging is best effort. Isolate each destination from the other
// destinations and from event processing, including partial sink writes.
pub(super) fn drain(db: &Connection) -> Result<(), Error> {
    let rows=db.prepare("SELECT id,account,region,destination,record FROM eventbridge_log_records ORDER BY id LIMIT 100")?
        .query_map([],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?)))?
        .collect::<Result<Vec<_>,_>>()?;
    for (id, account, region, destination, message) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        db.execute_batch("SAVEPOINT eventbridge_log")?;
        let result = (|| {
            let mut target: Value = serde_json::from_str(&destination)?;
            let mut record: Value = serde_json::from_str(&message)?;
            target["Timestamp"] = record["message_timestamp_ms"].clone();
            let message = if let Some(fields) = target["Fields"].as_array() {
                let fields = fields
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<std::collections::BTreeSet<_>>();
                record
                    .as_object_mut()
                    .ok_or_else(|| invalid("Expected a log record"))?
                    .retain(|name, _| name == "dropped_fields" || fields.contains(name.as_str()));
                record.to_string()
            } else {
                message
            };
            match required(&target, "Kind")? {
                "CWL" => vended::cloudwatch(
                    db,
                    &ctx,
                    &target,
                    &format!("EventBridge/{}", required(&target, "EventBusName")?),
                    &message,
                ),
                "FH" => vended::firehose(db, &ctx, &target, &message),
                "S3" => vended::s3(db, &ctx, &target, &vended::gzip(&target, &message)?),
                _ => Err(Error::unsupported("EventBridge log delivery destination")),
            }
        })();
        if let Err(error) = result {
            db.execute_batch("ROLLBACK TO eventbridge_log")?;
            tracing::warn!(%error,id,"EventBridge dropped a log record");
        }
        db.execute_batch("RELEASE eventbridge_log")?;
        db.execute("DELETE FROM eventbridge_log_records WHERE id=?1", [id])?;
    }
    Ok(())
}
