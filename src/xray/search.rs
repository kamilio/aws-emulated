use super::*;
use sha2::{Digest, Sha256};

fn enabled(db: &Connection, ctx: &Context) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM xray_destinations WHERE account=?1 AND region=?2)",
        params![ctx.account, ctx.region],
        |r| r.get(0),
    )?)
}

pub(super) struct Ingestion<'a> {
    percentage: Option<f64>,
    documents: Vec<&'a str>,
}
impl<'a> Ingestion<'a> {
    pub(super) fn new(db: &Connection, ctx: &Context) -> Result<Self, Error> {
        let percentage = if enabled(db, ctx)? {
            let rules = indexing::handle(db, ctx, "GetIndexingRules", &json!({}))?;
            Some(number(
                &rules["IndexingRules"][0]["Rule"]["Probabilistic"],
                "ActualSamplingPercentage",
            )?)
        } else {
            None
        };
        Ok(Self {
            percentage,
            documents: vec![],
        })
    }
    pub(super) fn accept(&mut self, trace: &str, raw: &'a str) -> bool {
        let Some(percentage) = self.percentage else {
            return true;
        };
        self.documents.push(raw);
        // Every segment of a trace gets the same decision, including across restarts.
        let hash = Sha256::digest(trace.as_bytes());
        let bucket = u32::from_be_bytes(hash[..4].try_into().unwrap());
        (bucket as f64) * 100.0 < percentage * 4294967296.0
    }
    pub(super) fn flush(self, db: &Connection, ctx: &Context) -> Result<(), Error> {
        if self.documents.is_empty() {
            return Ok(());
        }
        #[cfg(not(feature = "logs"))]
        {
            let _ = (db, ctx);
            Err(Error::unsupported(
                "Transaction Search requires CloudWatch Logs",
            ))
        }
        #[cfg(feature = "logs")]
        {
            crate::logs::ensure_spans(db, ctx)?;
            let previous: i64 =
                db.query_row("SELECT coalesce(max(id),0) FROM logs_events", [], |r| {
                    r.get(0)
                })?;
            let time = (now() * 1000.0) as i64;
            // Each validated segment is at most 64 KiB. Leave space for Logs event overhead.
            for chunk in self.documents.chunks(15) {
                let events = chunk
                    .iter()
                    .map(|doc| json!({"timestamp":time,"message":doc}))
                    .collect::<Vec<_>>();
                crate::logs::dispatch(
                    db,
                    ctx,
                    "PutLogEvents",
                    &json!({"logGroupName":"aws/spans","logStreamName":"xray","logEvents":events}),
                )?;
            }
            // Both writes share the ingestion transaction. Keep only references so
            // log retention and stream deletion remove lookup entries automatically.
            db.execute("INSERT INTO xray_span_events(event,account,region,trace)
                SELECT e.id,?1,?2,json_extract(e.message,'$.trace_id')
                FROM logs_events e JOIN logs_streams s ON s.id=e.stream_id
                JOIN logs_groups g ON g.id=s.group_id
                WHERE e.id>?3 AND g.account=?1 AND g.region=?2 AND g.name='aws/spans' AND s.name='xray'",
                params![ctx.account,ctx.region,previous])?;
            Ok(())
        }
    }
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "UpdateTraceSegmentDestination" {
        if input["CloudWatchLogsConfiguration"]
            .get("SpansLogGroupKmsKeyId")
            .is_some()
        {
            return Err(Error::unsupported("Transaction Search custom log keys"));
        }
        match required(input, "Destination")? {
            "XRay" => {
                db.execute(
                    "DELETE FROM xray_destinations WHERE account=?1 AND region=?2",
                    params![ctx.account, ctx.region],
                )?;
            }
            "CloudWatchLogs" => {
                #[cfg(not(feature = "logs"))]
                return Err(Error::unsupported(
                    "Transaction Search requires CloudWatch Logs",
                ));
                #[cfg(feature = "logs")]
                {
                    crate::logs::ensure_spans(db, ctx)?;
                    db.execute(
                        "INSERT OR IGNORE INTO xray_destinations VALUES(?1,?2)",
                        params![ctx.account, ctx.region],
                    )?;
                }
            }
            _ => return Err(invalid("Unknown destination")),
        }
    }
    if matches!(
        action,
        "GetTraceSegmentDestination" | "UpdateTraceSegmentDestination"
    ) {
        return Ok(
            json!({"Destination":if enabled(db,ctx)? {"CloudWatchLogs"} else {"XRay"},"Status":"ACTIVE"}),
        );
    }
    #[cfg(not(feature = "logs"))]
    return Err(Error::unsupported(
        "Transaction Search requires CloudWatch Logs",
    ));
    #[cfg(feature = "logs")]
    retrieve(db, ctx, action, input)
}

#[cfg(feature = "logs")]
fn retrieve(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let missing = || {
        Error::new(
            "ResourceNotFoundException",
            "Trace retrieval does not exist",
        )
    };
    if action == "StartTraceRetrieval" {
        if !enabled(db, ctx)? {
            return Err(invalid("Enable the CloudWatchLogs destination first"));
        }
        traces::window(input)?;
        if traces::ids(input, 100)?.is_empty() {
            return Err(invalid("TraceIds cannot be empty"));
        }
        let id = uuid::Uuid::new_v4().to_string();
        db.execute(
            "DELETE FROM xray_retrievals WHERE created < ?1",
            [now() - 86400.0],
        )?;
        db.execute("INSERT INTO xray_retrievals VALUES(?1,?2,?3,?4,'SCHEDULED',?5,(SELECT coalesce(max(id),0) FROM logs_events))",params![id,ctx.account,ctx.region,now(),input.to_string()])?;
        return Ok(json!({"RetrievalToken":id}));
    }
    let id = required(input, "RetrievalToken")?;
    let (status,request,cutoff):(String,String,i64)=db.query_row("SELECT status,request,cutoff FROM xray_retrievals WHERE token=?1 AND account=?2 AND region=?3 AND created>=?4",params![id,ctx.account,ctx.region,now()-86400.0],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.ok_or_else(missing)?;
    if action == "CancelTraceRetrieval" {
        if status == "COMPLETE" {
            return Err(invalid("Retrieval already completed"));
        }
        db.execute(
            "UPDATE xray_retrievals SET status='CANCELLED' WHERE token=?1",
            [id],
        )?;
        return Ok(json!({}));
    }
    if status == "CANCELLED" {
        return Ok(json!({"RetrievalStatus":"CANCELLED"}));
    }
    if input.get("TraceFormat").is_some_and(|f| f != "XRAY") {
        return Err(Error::unsupported("Only XRAY span documents are supported"));
    }
    let request: Value = serde_json::from_str(&request)?;
    let (start, end) = traces::window(&request)?;
    let ids = traces::ids(&request, 100)?
        .into_iter()
        .collect::<BTreeSet<_>>();
    let scope = json!([ctx.account, ctx.region, id, action]);
    let after = cursor(input, &scope)?;
    let mut found = BTreeMap::<String, BTreeMap<String, Value>>::new();
    // The log is authoritative, including deletion, retention and segment replacements.
    crate::logs::dispatch(
        db,
        ctx,
        "DescribeLogStreams",
        &json!({"logGroupName":"aws/spans","limit":1}),
    )?;
    let mut query = db.prepare(
        "SELECT e.message FROM xray_span_events x
        JOIN logs_events e ON e.id=x.event
        WHERE x.account=?1 AND x.region=?2 AND x.event<=?3
        AND x.trace IN (SELECT value FROM json_each(?4)) ORDER BY x.event",
    )?;
    let rows = query.query_map(
        params![
            ctx.account,
            ctx.region,
            cutoff,
            serde_json::to_string(&ids)?
        ],
        |r| r.get::<_, String>(0),
    )?;
    for raw in rows {
        let node: Value = serde_json::from_str(&raw?)?;
        let time = number(&node, "start_time")?;
        if time > end || node["end_time"].as_f64().unwrap_or(time) < start {
            continue;
        }
        let trace = required(&node, "trace_id")?.to_owned();
        found
            .entry(trace)
            .or_default()
            .insert(required(&node, "id")?.to_owned(), node);
    }
    let mut result = json!({"RetrievalStatus":"COMPLETE"});
    if action == "GetRetrievedTracesGraph" {
        let services = graph::build(
            found
                .into_values()
                .map(|docs| Ok(traces::flatten(&docs.into_values().collect::<Vec<_>>()))),
        )?;
        let services = services.as_array().expect("service graph");
        let offset = after.as_ref().and_then(Value::as_u64).unwrap_or(0) as usize;
        result["Services"] = Value::Array(
            services
                .iter()
                .skip(offset)
                .take(1000)
                .map(|s| json!({"Service":s,"Links":[]}))
                .collect(),
        );
        if offset.saturating_add(1000) < services.len() {
            result["NextToken"] = token(&scope, &json!(offset + 1000));
        }
    } else {
        let mut rows = Vec::<Value>::new();
        for (trace, docs) in found {
            if after
                .as_ref()
                .and_then(Value::as_str)
                .is_some_and(|last| trace.as_str() <= last)
            {
                continue;
            }
            if rows.len() == 5 {
                result["NextToken"] = token(&scope, &rows[4]["Id"]);
                break;
            }
            if docs.len() > 100 {
                return Err(Error::unsupported("Retrieval of traces above 100 spans"));
            }
            let mut first = f64::INFINITY;
            let mut last = f64::NEG_INFINITY;
            let mut spans = Vec::new();
            for (id, doc) in docs {
                let time = number(&doc, "start_time")?;
                first = first.min(time);
                last = last.max(doc["end_time"].as_f64().unwrap_or(time));
                spans.push(json!({"Id":id,"Document":doc.to_string()}));
            }
            rows.push(json!({"Id":trace,"Duration":last-first,"Spans":spans}));
        }
        result["TraceFormat"] = json!("XRAY");
        result["Traces"] = Value::Array(rows);
    }
    if status == "SCHEDULED" {
        db.execute(
            "UPDATE xray_retrievals SET status='COMPLETE' WHERE token=?1",
            [id],
        )?;
    }
    Ok(result)
}
