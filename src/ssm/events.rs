//! Durable Parameter Store change metadata; parameter values never enter this queue.
use super::*;

pub(super) fn detail(operation: &str, parameter: &Value) -> Value {
    let mut detail =
        json!({"operation":operation,"name":parameter["Name"],"type":parameter["Type"]});
    if let Some(description) = parameter.get("Description").filter(|v| !v.is_null()) {
        detail["description"] = description.clone();
    }
    detail
}
pub(super) fn changed(
    db: &Connection,
    ctx: &Context,
    operation: &str,
    parameter: &Value,
) -> Result<(), Error> {
    emit(
        db,
        ctx,
        required(parameter, "ARN")?,
        detail(operation, parameter),
    )
}
pub(super) fn emit(db: &Connection, ctx: &Context, arn: &str, detail: Value) -> Result<(), Error> {
    db.execute(
        "INSERT OR IGNORE INTO ssm_event_owners(account,region,owner) VALUES(?1,?2,?3)",
        params![
            ctx.account,
            ctx.region,
            if cfg!(feature = "eventbridge") {
                "local"
            } else {
                "remote"
            }
        ],
    )?;
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"source":"aws.ssm","detail-type":"Parameter Store Change",
        "account":ctx.account,"region":ctx.region,"time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"resources":[arn],"detail":detail});
    db.execute(
        "INSERT INTO ssm_events(account,region,document) VALUES(?1,?2,?3)",
        params![ctx.account, ctx.region, event.to_string()],
    )?;
    Ok(())
}

/// Drain locally owned changes in the same transaction as EventBridge admission.
/// Run periodically for embedded handlers, including after parameter deletion.
#[cfg(feature = "eventbridge")]
pub fn deliver(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let rows = {
        let mut q=tx.prepare("SELECT e.id,e.account,e.region,e.document FROM ssm_events e JOIN ssm_event_owners o USING(account,region) WHERE o.owner='local' ORDER BY e.id LIMIT 100")?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region, document) in &rows {
        let ctx = Context {
            account: account.clone(),
            region: region.clone(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        crate::eventbridge::route(
            &tx,
            &ctx,
            "default",
            &serde_json::from_str(document)?,
            false,
            0,
        )?;
        tx.execute("DELETE FROM ssm_events WHERE id=?1", [id])?;
    }
    tx.commit()?;
    Ok(rows.len())
}
#[cfg(not(feature = "eventbridge"))]
pub fn deliver(_store: &Store) -> Result<usize, Error> {
    Ok(0)
}

/// Drain independently owned changes. Run one worker per store. Retries preserve
/// event IDs and per-parameter order; a lost acknowledgement may replay an event.
#[cfg(feature = "discovery")]
pub async fn deliver_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    let mut delivered = deliver(store)?;
    let Some(services) = services else {
        return Ok(delivered);
    };
    let now = || chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
    let rows = {
        let db = store.lock()?;
        let mut q=db.prepare("SELECT e.id,e.account,e.region,e.document,e.attempts FROM ssm_events e JOIN ssm_event_owners o USING(account,region)
            WHERE o.owner='remote' AND e.available<=?1 AND NOT EXISTS(SELECT 1 FROM ssm_events earlier
                WHERE earlier.account=e.account AND earlier.region=e.region AND json_extract(earlier.document,'$.detail.name')=json_extract(e.document,'$.detail.name') AND earlier.id<e.id)
            ORDER BY e.id LIMIT 100")?;
        q.query_map([now()], |r| {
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
    for (id, account, region, document, attempts) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = match services
            .json(
                &ctx,
                "events",
                "AwsEmulatedEvents.PutSsmEvent",
                &serde_json::from_str(&document)?,
            )
            .await
        {
            Ok(_) => store
                .lock()?
                .execute(
                    "DELETE FROM ssm_events WHERE id=?1 AND document=?2",
                    params![id, document],
                )
                .map(|_| ())
                .map_err(Error::from),
            Err(e) => Err(e),
        };
        if let Err(error) = result {
            let delay = (1_i64 << attempts.min(6)).min(60) as f64;
            store.lock()?.execute(
                "UPDATE ssm_events SET attempts=attempts+1,available=?2,last_error=?3 WHERE id=?1",
                params![id, now() + delay, error.to_string()],
            )?;
        } else {
            delivered += 1;
        }
    }
    Ok(delivered)
}
