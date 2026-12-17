//! SNS fan-out to independently running SQS, Lambda and Firehose destinations.
use super::*;
use crate::discovery::Discovery;

/// Deliver one ordered batch without holding the SNS database during network I/O.
/// Run one worker per store. A lost acknowledgement can replay an accepted message.
pub async fn deliver(
    store: &Store,
    endpoint_url: &str,
    services: &Discovery,
) -> Result<usize, Error> {
    signing::initialize(store)?;
    let rows = {
        let db = store.lock()?;
        let mut statement=db.prepare("SELECT d.id,d.endpoint,d.document,d.attempts,s.document,d.chain_depth FROM sns_deliveries d JOIN sns_subscriptions s ON d.subscription=s.arn WHERE d.available<=?1 AND (d.group_id IS NULL OR NOT EXISTS(SELECT 1 FROM sns_deliveries older WHERE older.subscription=d.subscription AND older.group_id=d.group_id AND older.id<d.id)) ORDER BY d.id LIMIT 100")?;
        statement
            .query_map([now()], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, u32>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, u32>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    // A retained queue catalog remains authoritative even if its module is omitted.
    let local_queues: bool = store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='queues')",
        [], |r| r.get(0),
    )?;
    let mut count = 0;
    for (id, endpoint, document, attempts, subscription, chain_depth) in rows {
        let subscription: Value = serde_json::from_str(&subscription)?;
        let mut input: Value = serde_json::from_str(&document)?;
        sign_delivery(&*store.lock()?, endpoint_url, &mut input, &subscription)?;
        let protocol = required(&subscription, "Protocol")?;
        let local = protocol == "application" || (protocol == "lambda" && cfg!(feature = "lambda"))
            || (protocol == "firehose" && cfg!(feature = "firehose"));
        let result = if protocol == "sqs" && local_queues {
            match deliver_queue(store, services, id, &endpoint, &input, &subscription, attempts).await {
                Ok(delivered) => { count += delivered; continue; }
                Err(error) => Err(error),
            }
        } else if local {
            // Keep compiled destinations authoritative and commit their admission
            // with the source acknowledgement. Storage failures roll back both.
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            if !pending(&tx, id, attempts, &subscription)? { continue; }
            match super::send(&tx, &endpoint, &input, &subscription, chain_depth) {
                Ok(()) => {
                    tx.execute("DELETE FROM sns_deliveries WHERE id=?1", [id])?;
                    tx.commit()?;
                    count += 1;
                    continue;
                }
                Err(error) => {
                    tx.rollback()?;
                    Err(error)
                }
            }
        } else {
            send(services, &endpoint, &input, &subscription, chain_depth).await
        };
        match result {
            Ok(()) => {
                store
                    .lock()?
                    .execute("DELETE FROM sns_deliveries WHERE id=?1", [id])?;
                count += 1;
            }
            Err(error) => {
                if error.code == "ServiceDisabled" {
                    store.lock()?.execute(
                        "UPDATE sns_deliveries SET available=?2,last_error=?3 WHERE id=?1",
                        params![id, now() + 1000, error.to_string()],
                    )?;
                    continue;
                }
                if attempts >= 4
                    && let Some(policy) = subscription["Attributes"]["RedrivePolicy"].as_str()
                {
                    let policy = parse_json(policy)?;
                    if let Some(target) = policy["deadLetterTargetArn"].as_str() {
                        dead_letter(&mut input, target, id, &subscription)?;
                        if local_queues {
                            if let Ok(delivered) = deliver_queue(store, services, id, target, &input, &subscription, attempts).await {
                                count += delivered;
                                continue;
                            }
                        } else if services.send_queue(target, &input).await.is_ok() {
                            store.lock()?.execute("DELETE FROM sns_deliveries WHERE id=?1", [id])?;
                            count += 1;
                            continue;
                        }
                    }
                }
                let delay = (1_i64 << attempts.min(6)).min(60) * 1000;
                store.lock()?.execute(
                    "UPDATE sns_deliveries SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",
                    params![
                        id,
                        attempts.saturating_add(1),
                        now() + delay,
                        error.to_string()
                    ],
                )?;
            }
        }
    }
    Ok(count)
}

fn pending(db: &Connection, id: i64, attempts: u32, subscription: &Value) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sns_deliveries d JOIN sns_subscriptions s ON s.arn=d.subscription WHERE d.id=?1 AND d.attempts=?2 AND s.document=?3 AND d.available<=?4)",
        params![id, attempts, subscription.to_string(), now()], |r| r.get(0),
    )?)
}

async fn deliver_queue(
    store: &Store,
    services: &Discovery,
    id: i64,
    endpoint: &str,
    input: &Value,
    subscription: &Value,
    attempts: u32,
) -> Result<usize, Error> {
    #[cfg(feature = "sqs")]
    {
        let prepared = crate::sqs::prepare_delivery(store, endpoint, input, services).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        // Encryption can yield to another worker, unsubscription, or a policy change.
        // Only the still-current delivery may write and acknowledge the local message.
        if !pending(&tx, id, attempts, subscription)? { return Ok(0); }
        prepared.send(&tx, endpoint, input)?;
        tx.execute("DELETE FROM sns_deliveries WHERE id=?1", [id])?;
        tx.commit()?;
        Ok(1)
    }
    #[cfg(not(feature = "sqs"))]
    {
        let _ = (store, services, id, endpoint, input, subscription, attempts);
        Err(Error::new("ServiceDisabled", "The retained local SQS catalog requires the SQS module"))
    }
}

async fn send(
    services: &Discovery,
    endpoint: &str,
    input: &Value,
    subscription: &Value,
    chain_depth: u32,
) -> Result<(), Error> {
    if subscription["Protocol"] == "sqs" {
        services.send_queue(endpoint, input).await?;
        return Ok(());
    }
    let topic = required(subscription, "TopicArn")?;
    let parts: Vec<_> = topic.split(':').collect();
    let ctx = Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    match required(subscription, "Protocol")? {
        "lambda" => {
            validate_lambda_arn(endpoint, &ctx)?;
            services.json(&ctx, "lambda", "AwsEmulatedLambda.EnqueueServiceEvent",
                &json!({"FunctionArn":endpoint,"Payload":lambda_event(input, subscription)?,"ChainDepth":chain_depth})).await?;
        }
        "firehose" => {
            validate_firehose_arn(endpoint, &ctx)?;
            let name = endpoint
                .rsplit_once("deliverystream/")
                .expect("validated stream ARN")
                .1;
            let body = input["MessageBody"]
                .as_str()
                .ok_or_else(|| invalid("Invalid Firehose message body"))?;
            services
                .json(
                    &ctx,
                    "firehose",
                    "Firehose_20150804.PutRecord",
                    &json!({"DeliveryStreamName":name,"Record":{"Data":STANDARD.encode(body)}}),
                )
                .await?;
        }
        _ => {
            return Err(Error::new(
                "ServiceDisabled",
                "Unsupported remote SNS destination",
            ));
        }
    }
    Ok(())
}
