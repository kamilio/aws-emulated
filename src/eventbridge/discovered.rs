//! Durable EventBridge delivery across independent service databases.
use super::*;
use crate::discovery::Discovery;
use targets::Delivery;

fn local(service: &str, local_queues: bool) -> bool {
    match service {
        "events" => true,
        "sqs" => local_queues,
        "sns" => cfg!(feature = "sns"),
        "lambda" => cfg!(feature = "lambda"),
        "kinesis" => cfg!(feature = "kinesis"),
        "firehose" => cfg!(feature = "firehose"),
        "states" => cfg!(feature = "stepfunctions"),
        _ => false,
    }
}

async fn send(services: &Discovery, delivery: &Delivery, payload: &str) -> Result<(), Error> {
    let ctx = &delivery.ctx;
    let target = &delivery.target;
    let arn = required(target, "Arn")?;
    match targets::service(ctx, arn)? {
        "eventsv2" => {
            services.json(ctx,"eventsv2","AwsEmulatedEventsV2.PutServiceEvent",&json!({"SourceArn":target["_V2"]["SourceArn"],"RuleArn":target["_V2"]["RuleArn"],"EventBusArn":arn,"Event":delivery.event})).await?;
        }
        "sqs" => {
            let mut input = json!({"MessageBody":payload});
            if let Some(group) = target["SqsParameters"].get("MessageGroupId") {
                input["MessageGroupId"] = group.clone();
            }
            services.send_queue(arn, &input).await?;
        }
        "sns" => {
            services
                .json(
                    ctx,
                    "sns",
                    "AwsEmulatedSns.PublishServiceEvent",
                    &targets::sns_input(&delivery.rule, target, payload, delivery.chain_depth),
                )
                .await?;
        }
        "lambda" => {
            services
                .json(
                    ctx,
                    "lambda",
                    "AwsEmulatedLambda.EnqueueServiceEvent",
                    &json!({"FunctionArn":arn,"Payload":payload,"ChainDepth":delivery.chain_depth}),
                )
                .await?;
        }
        "states" => {
            services
                .json(
                    ctx,
                    "states",
                    "AwsEmulatedStates.StartServiceExecution",
                    &targets::states_input(&delivery.rule, target, payload),
                )
                .await?;
        }
        "kinesis" => {
            services.json(ctx, "kinesis", "Kinesis_20131202.PutRecord", &json!({"StreamARN":arn,"PartitionKey":targets::partition_key(target, &delivery.event)?,"Data":base64::engine::general_purpose::STANDARD.encode(payload)})).await?;
        }
        "firehose" => {
            let name = arn
                .rsplit_once("deliverystream/")
                .expect("validated Firehose ARN")
                .1;
            services.json(ctx, "firehose", "Firehose_20150804.PutRecord", &json!({"DeliveryStreamName":name,"Record":{"Data":base64::engine::general_purpose::STANDARD.encode(payload)}})).await?;
        }
        _ => return Err(invalid("Unsupported remote EventBridge target")),
    }
    Ok(())
}

/// Run one worker per store. Remote handoffs are at least once: an acknowledgement
/// lost after destination admission can replay the same immutable delivery.
pub async fn tick(store: &Store, services: &Discovery) -> Result<usize, Error> {
    let rows = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let clock = now();
        super::archives::tick(&tx, clock)?;
        super::schedule::tick(&tx, clock)?;
        #[cfg(feature="logs")]
        bus_logs::drain(&tx)?;
        let rows = targets::due(&tx, clock, false)?;
        tx.commit()?;
        rows
    };
    // Removing the SQS module must not redirect retained queues to another owner.
    let local_queues: bool = store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='queues')",
        [], |r| r.get(0),
    )?;
    let mut sent = 0;
    for mut delivery in rows {
        #[cfg(feature="logs")]
        bus_logs::started(&*store.lock()?,&delivery);
        let clock = now();
        let outcome = match delivery.payload(clock) {
            Err(error) => Err(error),
            Ok(payload) => {
                let kind=targets::service(&delivery.ctx,required(&delivery.target,"Arn")?)?;
                if if kind=="eventsv2" {delivery.target["_V2"]["Owner"]=="local"} else {local(kind, local_queues)} {
                    match send_local(store, services, &delivery, &payload).await {
                        Ok(count) => {
                            sent += count;
                            continue;
                        }
                        Err(error) => Err(error),
                    }
                } else if kind == "eventsv2" && !super::managed::accepts_delivery(&*store.lock()?, &delivery.ctx, &delivery.target)? {
                    Ok(())
                } else {
                    send(services, &delivery, &payload).await
                }
            }
        };
        let error = match outcome {
            Ok(()) => {
                let db = store.lock()?;
                if delivery.pending(&db)? {
                    delivery.acknowledge(&db)?;
                    sent += 1;
                }
                continue;
            }
            Err(error) => error,
        };
        let condition = {
            let db = store.lock()?;
            if !delivery.pending(&db)? { continue; }
            delivery.failed(&db, &error, now())?
        };
        let Some(condition) = condition else {
            continue;
        };
        let Some(arn) = delivery.target["DeadLetterConfig"]["Arn"].as_str() else {
            delivery.acknowledge(&*store.lock()?)?;
            sent += 1;
            continue;
        };
        let input = targets::dead_letter_input(
            &delivery.target,
            &delivery.rule,
            &delivery.event,
            &error,
            delivery.attempts,
            &condition,
        )?;
        if local_queues {
            match send_queue(store, services, &delivery, arn, &input).await {
                Ok(count) => sent += count,
                Err(error) => {
                    let db = store.lock()?;
                    if delivery.pending(&db)? {
                        delivery.defer_dead_letter(&db, &error, now())?;
                    }
                }
            }
        } else {
            let outcome = services.send_queue(arn, &input).await;
            let db = store.lock()?;
            if !delivery.pending(&db)? { continue; }
            match outcome {
                Ok(_) => {
                    delivery.acknowledge(&db)?;
                    sent += 1;
                }
                Err(error) => delivery.defer_dead_letter(&db, &error, now())?,
            }
        }
    }
    Ok(sent)
}

async fn send_local(
    store: &Store,
    services: &Discovery,
    delivery: &Delivery,
    payload: &str,
) -> Result<usize, Error> {
    let arn = required(&delivery.target, "Arn")?;
    if targets::service(&delivery.ctx, arn)? == "sqs" {
        let mut input = json!({"MessageBody":payload});
        if let Some(group) = delivery.target["SqsParameters"].get("MessageGroupId") {
            input["MessageGroupId"] = group.clone();
        }
        return send_queue(store, services, delivery, arn, &input).await;
    }
    #[cfg(feature = "kinesis")]
    let prepared = if targets::service(&delivery.ctx, required(&delivery.target, "Arn")?)?
        == "kinesis"
    {
        crate::kinesis::discovered::prepare_put(store,&delivery.ctx,"PutRecord",&json!({"StreamARN":delivery.target["Arn"],"PartitionKey":targets::partition_key(&delivery.target,&delivery.event)?,"Data":base64::engine::general_purpose::STANDARD.encode(payload)}),Some(services)).await?
    } else {
        None
    };
    #[cfg(not(feature = "kinesis"))]
    let _ = services;
    #[cfg(feature = "sns")]
    let context = if targets::service(&delivery.ctx, arn)? == "sns" {
        crate::sns::service_context(store, &delivery.ctx,
            &targets::sns_input(&delivery.rule, &delivery.target, payload, delivery.chain_depth), Some(services)).await?
    } else { delivery.ctx.clone() };
    #[cfg(not(feature = "sns"))]
    let context = delivery.ctx.clone();
    #[cfg(feature = "stepfunctions")]
    let states = if targets::service(&delivery.ctx, arn)? == "states" {
        Some(crate::stepfunctions::service::context(store, &delivery.ctx,
            &targets::states_input(&delivery.rule, &delivery.target, payload), Some(services)).await?)
    } else { None };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !delivery.pending(&tx)? { return Ok(0); }
    #[cfg(feature = "stepfunctions")]
    if let Some(caller) = states {
        crate::stepfunctions::request(&tx, &caller, "StartExecution", &json!({"stateMachineArn":arn,"input":payload}))?;
        delivery.acknowledge(&tx)?;
        tx.commit()?;
        return Ok(1);
    }
    #[cfg(feature = "kinesis")]
    if let Some(prepared) = prepared {
        prepared.commit(&tx, &delivery.ctx)?;
        delivery.acknowledge(&tx)?;
        tx.commit()?;
        return Ok(1);
    }
    targets::send(
        &tx,
        &context,
        &delivery.rule,
        &delivery.target,
        payload,
        &delivery.event,
        delivery.chain_depth,
    )?;
    delivery.acknowledge(&tx)?;
    tx.commit()?;
    Ok(1)
}

async fn send_queue(
    store: &Store,
    services: &Discovery,
    delivery: &Delivery,
    arn: &str,
    input: &Value,
) -> Result<usize, Error> {
    #[cfg(feature = "sqs")]
    {
        let prepared = crate::sqs::prepare_delivery(store, arn, input, services).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !delivery.pending(&tx)? { return Ok(0); }
        prepared.send(&tx, arn, input)?;
        delivery.acknowledge(&tx)?;
        tx.commit()?;
        Ok(1)
    }
    #[cfg(not(feature = "sqs"))]
    {
        let _ = (store, services, delivery, arn, input);
        Err(Error::new("ServiceDisabled", "The retained local SQS catalog requires the SQS module"))
    }
}
