use super::*;
#[cfg(any(feature = "kinesis", feature = "firehose", feature = "lambda"))]
use base64::engine::general_purpose::STANDARD;

/// Admit subscription batches and acknowledge their queue entries in one transaction.
pub fn tick(store: &Store) -> Result<usize, Error> {
    let mut count = 0;
    for id in pending(store)? {
        count += deliver_one(
            store,
            id,
            #[cfg(all(feature = "kinesis", feature = "discovery"))]
            Ok(None),
        )?;
    }
    Ok(count)
}
fn pending(store: &Store) -> Result<Vec<i64>, Error> {
    let db = store.lock()?;
    db.execute(
        "DELETE FROM logs_subscription_pending WHERE created<?1",
        [now() - 86400000],
    )?;
    let ids = {
        let mut stmt=db.prepare("SELECT p.id FROM logs_subscription_pending p WHERE p.remote=0 AND p.available<=?1 AND NOT EXISTS(SELECT 1 FROM logs_subscription_pending older WHERE older.group_id=p.group_id AND older.name=p.name AND older.destination=p.destination AND older.partition_key=p.partition_key AND older.id<p.id) ORDER BY p.id LIMIT 100")?;
        stmt.query_map([now()], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    Ok(ids)
}
fn deliver_one(
    store: &Store,
    id: i64,
    #[cfg(all(feature = "kinesis", feature = "discovery"))] prepared: Result<
        Option<crate::kinesis::discovered::PreparedPut>,
        Error,
    >,
) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row=tx.query_row("SELECT p.group_id,p.name,p.destination,p.partition_key,p.payload,g.account,g.region,p.attempts,p.revision FROM logs_subscription_pending p JOIN logs_groups g ON g.id=p.group_id WHERE p.id=?1",[id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,Vec<u8>>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,i64>(7)?,r.get::<_,String>(8)?))).optional()?;
    let Some((group, name, destination, partition, payload, account, region, attempts, revision)) =
        row
    else {
        return Ok(0);
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let ctx = delivery_context(ctx, &destination);
    #[cfg(all(feature = "kinesis", feature = "discovery"))]
    let result = prepared.and_then(|prepared| {
        if let Some(prepared) = prepared {
            prepared.commit(&tx, &ctx).map(|_| ())
        } else {
            deliver(&tx, &ctx, &destination, &partition, &payload)
        }
    });
    #[cfg(not(all(feature = "kinesis", feature = "discovery")))]
    let result = deliver(&tx, &ctx, &destination, &partition, &payload);
    let result = result.and_then(|()| {
        tx.execute("DELETE FROM logs_subscription_pending WHERE id=?1", [id])?;
        Ok(())
    });
    match result {
        Ok(()) => {
            tx.commit()?;
            return Ok(1);
        }
        Err(error) => {
            drop(tx);
            let tx = db.transaction()?;
            failed(
                &tx,
                id,
                &group,
                &name,
                &destination,
                &revision,
                attempts,
                &error,
            )?;
            tx.commit()?;
        }
    }
    Ok(0)
}

fn deliver(
    _db: &Connection,
    ctx: &Context,
    arn: &str,
    _partition: &str,
    _payload: &[u8],
) -> Result<(), Error> {
    match target(ctx, arn)? {
        #[cfg(feature = "kinesis")]
        ("kinesis", _) => {
            crate::kinesis::put_record(
                _db,
                ctx,
                &json!({"StreamARN":arn,"PartitionKey":_partition,"Data":STANDARD.encode(_payload)}),
            )?;
            Ok(())
        }
        #[cfg(feature = "firehose")]
        ("firehose", name) => {
            crate::firehose::dispatch(
                _db,
                ctx,
                "PutRecord",
                &json!({"DeliveryStreamName":name,"Record":{"Data":STANDARD.encode(_payload)}}),
            )?;
            Ok(())
        }
        #[cfg(feature = "lambda")]
        ("lambda", _) => crate::lambda::enqueue_event(
            _db,
            ctx,
            arn,
            &serde_json::to_vec(&json!({"awslogs":{"data":STANDARD.encode(_payload)}}))?,
            0,
        ),
        (kind, _) => Err(Error::unsupported(&format!(
            "Logs subscription requires the {kind} module"
        ))),
    }
}

pub(super) fn failed(
    tx: &Connection,
    id: i64,
    group: &str,
    name: &str,
    destination: &str,
    revision: &str,
    attempts: i64,
    error: &Error,
) -> Result<(), Error> {
    let retryable = error.status.is_server_error()
        || error.status == axum::http::StatusCode::TOO_MANY_REQUESTS
        || matches!(
            error.code.as_str(),
            "ServiceDisabled"
                | "ResourceInUseException"
                | "ThrottlingException"
                | "TooManyRequestsException"
                | "ProvisionedThroughputExceededException"
                | "ServiceUnavailableException"
        );
    if !retryable {
        tx.execute("UPDATE logs_subscription_filters SET disabled_until=?3,last_error=?4 WHERE group_id=?1 AND name=?2 AND revision=?5",params![group,name,now()+600000,error.to_string(),revision])?;
        tx.execute("DELETE FROM logs_subscription_pending WHERE group_id=?1 AND name=?2 AND destination=?3 AND revision=?4",params![group,name,destination,revision])?;
    } else {
        let delay = 1000 * (1_i64 << attempts.min(6));
        tx.execute("UPDATE logs_subscription_pending SET available=?2,attempts=attempts+1,last_error=?3 WHERE id=?1",params![id,now()+delay,error.to_string()])?;
    }
    Ok(())
}

#[cfg(all(feature = "kinesis", feature = "discovery"))]
pub(super) async fn tick_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    let mut count = 0;
    for id in pending(store)? {
        let prepared=async {
            let selected={
                let db=store.lock()?;
                db.query_row("SELECT p.destination,p.partition_key,p.payload,g.account,g.region FROM logs_subscription_pending p JOIN logs_groups g ON g.id=p.group_id WHERE p.id=?1",[id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Vec<u8>>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?))).optional()?
            };
            let Some((arn,partition,payload,account,region))=selected else {return Ok(None);};
            let ctx=Context{account,region,endpoint:String::new(),identity:None,access_key:String::new()};
            let ctx=delivery_context(ctx,&arn);
            if target(&ctx,&arn)?.0!="kinesis" {return Ok(None);}
            crate::kinesis::discovered::prepare_put(store,&ctx,"PutRecord",&json!({"StreamARN":arn,"PartitionKey":partition,"Data":STANDARD.encode(payload)}),services).await
        }.await;
        count += deliver_one(store, id, prepared)?;
    }
    Ok(count)
}
