use super::*;

pub(super) fn emit(db: &Connection, doc: &Value) -> Result<(), Error> {
    let execution = required(doc, "executionArn")?;
    if express::is_execution(execution) {
        return Ok(());
    }
    let parts: Vec<_> = execution.split(':').collect();
    let mut detail = json!({});
    for field in [
        "executionArn",
        "stateMachineArn",
        "stateMachineVersionArn",
        "stateMachineAliasArn",
        "name",
        "status",
        "input",
        "inputDetails",
        "output",
        "outputDetails",
        "error",
        "cause",
        "redriveCount",
        "redriveDate",
        "redriveStatus",
        "redriveStatusReason",
    ] {
        detail[field] = doc[field].clone();
    }
    for field in ["startDate", "stopDate"] {
        detail[field] = doc[field]
            .as_f64()
            .map(|value| json!((value * 1000.0).round() as i64))
            .unwrap_or(Value::Null);
    }
    let bytes = |field: &str| {
        doc[field]
            .as_str()
            .map(|value| json!(value).to_string().len())
            .unwrap_or(0)
    };
    // AWS excludes input when both escaped payloads exceed 248 KiB, then considers output alone.
    if bytes("input") + bytes("output") > 248 * 1024 {
        detail["input"] = Value::Null;
        detail["inputDetails"] = json!({"included":false});
    }
    if bytes("output") > 248 * 1024 {
        detail["output"] = Value::Null;
        detail["outputDetails"] = json!({"included":false});
    }
    let clock = doc["stopDate"]
        .as_f64()
        .or_else(|| doc["startDate"].as_f64())
        .expect("execution time");
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":"Step Functions Execution Status Change",
        "source":"aws.states","account":parts[4],"region":parts[3],"time":executions::stamp(clock),"resources":[execution],"detail":detail});
    db.execute(
        "INSERT INTO stepfunctions_events(account,region,document) VALUES(?1,?2,?3)",
        params![parts[4], parts[3], event.to_string()],
    )?;
    Ok(())
}

/// Deliver persisted Standard workflow status changes to the default EventBridge bus.
#[cfg(feature = "eventbridge")]
pub fn deliver(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let rows = {
        let mut statement = tx.prepare(
            "SELECT e.id,e.account,e.region,e.document FROM stepfunctions_events e
             JOIN stepfunctions_executions x ON x.arn=json_extract(e.document,'$.detail.executionArn')
             WHERE x.event_remote IS NULL OR x.event_remote=0 ORDER BY e.id LIMIT 100",
        )?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let count = rows.len();
    for (id, account, region, document) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let event: Value = serde_json::from_str(&document)?;
        db_bind(&tx, required(&event["detail"], "executionArn")?, false)?;
        crate::eventbridge::route(&tx, &ctx, "default", &event, false, 0)?;
        tx.execute("DELETE FROM stepfunctions_events WHERE id=?1", [id])?;
    }
    tx.commit()?;
    Ok(count)
}
#[cfg(not(feature = "eventbridge"))]
pub fn deliver(_store: &Store) -> Result<usize, Error> {
    Ok(0)
}

#[cfg(any(feature = "eventbridge", feature = "discovery"))]
fn db_bind(db: &Connection, execution: &str, remote: bool) -> Result<(), Error> {
    db.execute(
        "UPDATE stepfunctions_executions SET event_remote=?2 WHERE arn=?1 AND event_remote IS NULL",
        params![execution, remote],
    )?;
    Ok(())
}

/// Deliver status changes to independent EventBridge. Run one worker per store.
/// Lost replies/acknowledgements can replay an event with its original ID.
#[cfg(feature = "discovery")]
pub async fn deliver_discovered(
    store: &Store,
    services: &crate::discovery::Discovery,
) -> Result<usize, Error> {
    let rows = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let rows = {
            let mut statement = tx.prepare(
                "SELECT e.id,e.account,e.region,e.document,e.attempts FROM stepfunctions_events e
                 JOIN stepfunctions_executions x ON x.arn=json_extract(e.document,'$.detail.executionArn')
                 WHERE (x.event_remote=1 OR (x.event_remote IS NULL AND ?1)) AND e.available<=?2
                 AND NOT EXISTS(SELECT 1 FROM stepfunctions_events earlier
                     WHERE json_extract(earlier.document,'$.detail.executionArn')=x.arn AND earlier.id<e.id)
                 ORDER BY e.id LIMIT 100")?;
            statement
                .query_map(params![!cfg!(feature = "eventbridge"), now()], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        for (_, _, _, document, _) in &rows {
            let event: Value = serde_json::from_str(document)?;
            db_bind(&tx, required(&event["detail"], "executionArn")?, true)?;
        }
        tx.commit()?;
        rows
    };
    let mut sent = 0;
    for (id, account, region, document, attempts) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let event: Value = serde_json::from_str(&document)?;
        // No source database lock is held during the remote request.
        let outcome = match services
            .json(
                &ctx,
                "events",
                "AwsEmulatedEvents.PutStepFunctionsEvent",
                &event,
            )
            .await
        {
            Ok(_) => store
                .lock()?
                .execute(
                    "DELETE FROM stepfunctions_events WHERE id=?1 AND document=?2",
                    params![id, document],
                )
                .map(|_| ())
                .map_err(Error::from),
            Err(error) => Err(error),
        };
        if let Err(error) = outcome {
            let delay = (1_i64 << attempts.min(6)).min(60) as f64;
            store.lock()?.execute("UPDATE stepfunctions_events SET attempts=attempts+1,available=?3,last_error=?4 WHERE id=?1 AND document=?2",
                params![id,document,now()+delay,error.to_string()])?;
        } else {
            sent += 1;
        }
    }
    Ok(sent)
}
