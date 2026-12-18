//! Durable cron triggers share the ordinary Insights execution queue.
use super::super::*;
use super::invalid;
use chrono::{DateTime, Datelike, TimeZone, Utc};
use chrono_tz::Tz;

pub(super) fn next(document: &Value, after_ms: i64) -> Result<Option<i64>, Error> {
    let expression = required(document, "scheduleExpression")?;
    if document["scheduleType"] == "AWS_MANAGED" {
        let crate::aws_schedule::Schedule::Rate(seconds) =
            crate::aws_schedule::Schedule::parse(expression)?
        else {
            return Err(invalid(
                "Managed log alarm queries require a rate expression",
            ));
        };
        let interval = (seconds * 1000.0) as i64;
        let anchor = document["_logAlarmScheduleStart"]
            .as_i64()
            .unwrap_or(after_ms);
        let elapsed = after_ms.saturating_sub(anchor).max(0);
        let next = anchor.saturating_add((elapsed / interval + 1).saturating_mul(interval));
        return Ok((document["state"] != "DISABLED").then_some(next));
    }

    if expression.len() > 256 || !expression.starts_with("cron(") {
        return Err(invalid(
            "scheduleExpression must be an AWS six-field cron expression",
        ));
    }
    let crate::aws_schedule::Schedule::Cron(cron) =
        crate::aws_schedule::Schedule::parse(expression).map_err(|error| invalid(error.message))?
    else {
        unreachable!()
    };
    let zone: Tz = document["timezone"]
        .as_str()
        .unwrap_or("UTC")
        .parse()
        .map_err(|_| invalid("Invalid IANA timezone"))?;
    let boundary = |field: &str| -> Result<Option<i64>, Error> {
        document
            .get(field)
            .map(|value| {
                value
                    .as_i64()
                    .filter(|v| *v >= 0)
                    .ok_or_else(|| invalid(format!("Invalid {field}")))
            })
            .transpose()
    };
    let start = boundary("scheduleStartTime")?;
    let end = boundary("scheduleEndTime")?;
    if start.zip(end).is_some_and(|(start, end)| start >= end) {
        return Err(invalid("scheduleEndTime must follow scheduleStartTime"));
    }
    let clock = start.map_or(after_ms, |start| after_ms.max(start.saturating_sub(1)));
    let from = DateTime::<Utc>::from_timestamp_millis(clock)
        .ok_or_else(|| invalid("Schedule timestamp out of range"))?
        .with_timezone(&zone);
    let mut occurrence = match cron.find_next_occurrence(&from, false) {
        Ok(next) => next,
        Err(_) => return Ok(None),
    };
    while occurrence.year() <= 2199 {
        if cron.is_time_matching(&occurrence).unwrap_or(false)
            && zone
                .from_local_datetime(&occurrence.naive_local())
                .earliest()
                == Some(occurrence)
        {
            return Ok((document["state"] != "DISABLED"
                && end.is_none_or(|end| occurrence.timestamp_millis() <= end))
            .then_some(occurrence.timestamp_millis()));
        }
        occurrence = match cron.find_next_occurrence(&occurrence, false) {
            Ok(next) => next,
            Err(_) => return Ok(None),
        };
    }
    Ok(None)
}

async fn assume_role(
    store: &Store,
    ctx: &Context,
    config: &Value,
    role: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Context, Error> {
    let input = json!({"RoleArn":role, "Service":"logs", "SourceArn":config["scheduledQueryArn"]});
    #[cfg(feature = "discovery")]
    let identity = crate::service_role::resolve(store, ctx, &input, services).await?;
    #[cfg(not(feature = "discovery"))]
    let identity = crate::service_role::identity(&*store.lock()?, ctx, &input)?;
    let caller = Context { identity: Some(identity), ..ctx.clone() };
    #[cfg(feature = "discovery")]
    let caller = authorization::resolve(store, services, &caller).await?;
    Ok(caller)
}

pub(crate) async fn tick(
    store: &Store,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let clock = now();
    let roles = cfg!(feature = "sts");
    #[cfg(feature = "discovery")]
    let roles = roles || services.is_some();
    let due = {
        let db = store.lock()?;
        db.execute("DELETE FROM logs_scheduled_query_history WHERE triggered<?1", [clock - 30 * 86400000])?;
        let mut stmt=db.prepare("SELECT id,account,region,document,next_run FROM logs_scheduled_queries WHERE next_run<=?1 ORDER BY next_run,id LIMIT 16")?;
        stmt.query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region, raw, due) in due {
        let mut config: Value = serde_json::from_str(&raw)?;
        let ctx = context(account, region);
        // Skip missed cron slots after downtime; retain the accepted due time as the query window anchor.
        let following = next(&config, clock)?;
        let query_string = config["queryString"].as_str().unwrap_or_default();
        // Logs-only builds can run ordinary queries without STS. A schedule that
        // used an execution role must keep requiring it across module changes.
        let requires_role = roles || config["_requiresRole"] == true;
        let caller = if requires_role && config["state"] != "DISABLED" {
            assume_role(store, &ctx, &config, &config["executionRoleArn"],
                #[cfg(feature = "discovery")]
                services,
            ).await
        } else {
            Ok(ctx)
        };
        // Discovery runs outside SQLite. Discard a prepared role if the schedule changed meanwhile.
        let mut db = store.lock()?;
        let mut tx = db.transaction()?;
        if tx.execute(
            "UPDATE logs_scheduled_queries SET next_run=?2 WHERE id=?1 AND next_run=?3 AND document=?4",
            params![id, following, due, raw],
        )? == 0 {
            continue;
        }
        if config["state"] == "DISABLED" {
            tx.commit()?;
            continue;
        }
        let start = (due / 1000)
            .saturating_sub(config["startTimeOffset"].as_i64().unwrap_or(3600))
            .max(0);
        let end = (due / 1000)
            .saturating_sub(config["endTimeOffset"].as_i64().unwrap_or(0))
            .max(0);
        let query_string = if let Some(aggregation) = config["_logAlarmAggregation"].as_str() {
            super::managed::query(query_string, aggregation)?
        } else {
            query_string.to_owned()
        };
        let mut input = json!({"queryString":query_string,"queryLanguage":config["queryLanguage"],"startTime":start,"endTime":end});
        if let Some(groups) = config.get("logGroupIdentifiers") {
            input["logGroupIdentifiers"] = groups.clone();
        }
        let admitted = caller.and_then(|ctx| {
            if !requires_role {
                return insights::start(&tx, &ctx, &input, true);
            }
            if !input["logGroupIdentifiers"].is_array() {
                authorization::check(&tx, &ctx, "DescribeLogGroups", &json!({}))?;
            }
            authorization::check(&tx, &ctx, "StartQuery", &input)?;
            let admission = tx.savepoint()?;
            let result = insights::start(&admission, &ctx, &input, true)?;
            authorization::check(&admission, &ctx, "GetQueryResults", &result)?;
            admission.commit()?;
            Ok(result)
        });
        let (query, mut history, phase) = match admitted {
            Ok(result) => {
                let query = required(&result, "queryId")?.to_owned();
                (query, json!({"executionStatus":"Running"}), "query")
            }
            Err(error) => {
                let status = if matches!(
                    error.code.as_str(),
                    "InvalidParameterException"
                        | "MalformedQueryException"
                        | "InvalidParameterValue"
                        | "NotImplemented"
                ) {
                    "InvalidQuery"
                } else {
                    "Failed"
                };
                (
                    uuid::Uuid::new_v4().to_string(),
                    json!({"executionStatus":status,"errorMessage":error.message}),
                    "done",
                )
            }
        };
        history["queryId"] = json!(query);
        history["triggeredTimestamp"] = json!(due);
        tx.execute("UPDATE logs_scheduled_queries SET document=json_set(document,'$.lastTriggeredTime',?2,'$.lastExecutionStatus',?3,'$._requiresRole',json(?4)) WHERE id=?1",
            params![id,due,history["executionStatus"].as_str(),requires_role.to_string()])?;
        config["_requiresRole"] = json!(requires_role);
        let runtime = if phase == "done" {
            json!({"phase":"done"})
        } else {
            json!({"phase":phase,"config":config})
        };
        tx.execute("INSERT OR IGNORE INTO logs_scheduled_query_history(id,scheduled_query_id,triggered,document,runtime) VALUES(?1,?2,?3,?4,?5)",params![query,id,due,history.to_string(),runtime.to_string()])?;
        tx.execute(
            "UPDATE logs_queries SET expires=?2 WHERE id=?1",
            params![query, clock + 30 * 86400000],
        )?;
        tx.commit()?;
    }
    reconcile(store, roles,
        #[cfg(feature = "discovery")]
        services,
    ).await
}
fn context(account: String, region: String) -> Context {
    Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}

async fn reconcile(
    store: &Store,
    roles: bool,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let pending = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT h.id,s.account,s.region,CASE WHEN q.status='Complete' AND json_type(h.runtime,'$.config.destinationConfiguration')='object' THEN json_extract(h.runtime,'$.config') END FROM logs_scheduled_query_history h JOIN logs_scheduled_queries s ON s.id=h.scheduled_query_id LEFT JOIN logs_queries q ON q.id=h.id WHERE json_extract(h.runtime,'$.phase')='query' AND (q.status IS NULL OR q.status NOT IN ('Scheduled','Running')) AND coalesce(json_extract(h.runtime,'$.retryAfter'),0)<=?1 ORDER BY h.triggered,h.id LIMIT 16")?;
        stmt.query_map([now()], |r| Ok((r.get::<_,String>(0)?, r.get(1)?, r.get(2)?, r.get::<_,Option<String>>(3)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region, config) in pending {
        // Resolve each destination independently using the configuration saved at trigger time.
        // No SQLite guard is held while contacting standalone IAM or STS.
        let mut callers = std::collections::BTreeMap::new();
        if let Some(raw) = config {
            let config: Value = serde_json::from_str(&raw)?;
            let ctx = context(account, region);
            for field in ["s3Configuration", "lookupTableConfiguration"] {
                let Some(destination) = config["destinationConfiguration"].get(field) else { continue };
                let caller = if roles || config["_requiresRole"] == true {
                    assume_role(store, &ctx, &config, &destination["roleArn"],
                        #[cfg(feature = "discovery")]
                        services,
                    ).await
                } else {
                    Ok(ctx.clone())
                };
                let caller = async {
                    let ctx = caller?;
                    #[cfg(feature = "discovery")]
                    let key = if field == "lookupTableConfiguration" {
                        lookup::remote::prepare(store, services, &ctx, required(destination, "tableName")?, destination).await?
                    } else { None };
                    #[cfg(not(feature = "discovery"))]
                    let key = None;
                    Ok((ctx, key))
                }.await;
                callers.insert(field, caller);
            }
        }
        if let Err(error) = reconcile_one(store, &id, callers) {
            store.lock()?.execute("UPDATE logs_scheduled_query_history SET runtime=json_set(runtime,'$.retryAfter',?2) WHERE id=?1",params![id,now()+5000])?;
            tracing::warn!(%id,%error,"Scheduled query completion will retry");
        }
    }
    Ok(())
}
fn reconcile_one(store: &Store, id: &str, callers: std::collections::BTreeMap<&str, Result<(Context, Option<lookup::DataKey>), Error>>) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row:Option<(String,String,String,String,Option<String>,Option<String>)>=tx.query_row("SELECT h.document,h.runtime,s.account,s.region,q.status,q.error FROM logs_scheduled_query_history h JOIN logs_scheduled_queries s ON s.id=h.scheduled_query_id LEFT JOIN logs_queries q ON q.id=h.id WHERE h.id=?1 AND json_extract(h.runtime,'$.phase')='query'",[&id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    let Some((document, runtime, account, region, status, error)) = row else {
        return Ok(());
    };
    if status
        .as_deref()
        .is_some_and(|s| matches!(s, "Running" | "Scheduled"))
    {
        return Ok(());
    }
    let mut document: Value = serde_json::from_str(&document)?;
    let mut runtime: Value = serde_json::from_str(&runtime)?;
    let ctx = context(account, region);
    let status = match status.as_deref() {
        Some("Complete") => "Complete",
        Some("Timeout") => "Timeout",
        Some("Failed") if error.is_some() => "InvalidQuery",
        _ => "Failed",
    };
    document["executionStatus"] = json!(status);
    if let Some(error) = error {
        document["errorMessage"] = json!(error);
    }
    if status == "Complete" {
        let (statistics,groups,started):(String,i64,Option<i64>)=tx.query_row("SELECT statistics,json_array_length(json_extract(request,'$.groups')),started FROM logs_queries WHERE id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        let mut statistics: Value = serde_json::from_str(&statistics)?;
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM logs_query_results WHERE query_id=?1",
            [id],
            |r| r.get(0),
        )?;
        statistics["resultCount"] = json!(count);
        statistics["logGroupsScanned"] = json!(groups);
        let mut results = json!({"status":"Complete","queryLanguage":"CWLI"});
        results["statistics"] = statistics;
        if runtime["config"]["destinationConfiguration"].is_object() {
            let mut stmt = tx.prepare(
                "SELECT document FROM logs_query_results WHERE query_id=?1 ORDER BY position",
            )?;
            let mut rows = stmt.query([id])?;
            let mut output = Vec::new();
            while let Some(row) = rows.next()? {
                let raw: String = row.get(0)?;
                output.push(serde_json::from_str(&raw)?);
            }
            results["results"] = Value::Array(output);
            document["destinations"] =
                super::delivery::deliver(&tx, callers, &runtime["config"], id, &results)?;
        }
        super::delivery::completed(
            &tx,
            &ctx,
            &runtime["config"],
            id,
            &results,
            started.unwrap_or(document["triggeredTimestamp"].as_i64().unwrap_or(0)) / 1000,
        )?;
    }
    tx.execute("UPDATE logs_scheduled_queries SET document=json_set(document,'$.lastExecutionStatus',?2) WHERE id=(SELECT scheduled_query_id FROM logs_scheduled_query_history WHERE id=?1) AND json_extract(document,'$.lastTriggeredTime')=?3",params![id,status,document["triggeredTimestamp"].as_i64()])?;
    runtime = json!({"phase":"done"});
    tx.execute(
        "UPDATE logs_scheduled_query_history SET document=?2,runtime=?3 WHERE id=?1",
        params![id, document.to_string(), runtime.to_string()],
    )?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn stamp(value: &str) -> i64 {
        DateTime::parse_from_rfc3339(value)
            .unwrap()
            .timestamp_millis()
    }
    #[test]
    fn managed_rate_keeps_anchor_and_skips_missed_slots() {
        let mut doc = json!({"scheduleType":"AWS_MANAGED","state":"ENABLED","scheduleExpression":"rate(5 minutes)","_logAlarmScheduleStart":1000});
        assert_eq!(next(&doc, 1000).unwrap(), Some(301000));
        assert_eq!(next(&doc, 302000).unwrap(), Some(601000));
        assert_eq!(next(&doc, 1205000).unwrap(), Some(1501000));
        doc["state"] = json!("DISABLED");
        assert_eq!(next(&doc, 1205000).unwrap(), None);
    }
    #[test]
    fn timezone_dst_boundaries_and_disabled_validation() {
        let mut doc =
            json!({"scheduleExpression":"cron(30 2 * * ? *)","timezone":"America/New_York"});
        assert_eq!(
            next(&doc, stamp("2026-03-08T06:59:00Z")).unwrap(),
            Some(stamp("2026-03-09T06:30:00Z"))
        );
        doc["scheduleExpression"] = json!("cron(30 1 * * ? *)");
        assert_eq!(
            next(&doc, stamp("2026-11-01T05:31:00Z")).unwrap(),
            Some(stamp("2026-11-02T06:30:00Z"))
        );
        doc["scheduleStartTime"] = json!(stamp("2026-11-03T06:30:00Z"));
        assert_eq!(
            next(&doc, stamp("2026-11-01T05:31:00Z")).unwrap(),
            Some(stamp("2026-11-03T06:30:00Z"))
        );
        doc["scheduleEndTime"] = json!(stamp("2026-11-04T00:00:00Z"));
        assert_eq!(next(&doc, stamp("2026-11-03T06:31:00Z")).unwrap(), None);
        doc["state"] = json!("DISABLED");
        assert_eq!(next(&doc, stamp("2026-11-01T05:31:00Z")).unwrap(), None);
        doc["timezone"] = json!("not-a-zone");
        assert!(next(&doc, 0).is_err());
    }
}
