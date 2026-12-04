use super::*;
use crate::discovery::Discovery;
use base64::engine::general_purpose::STANDARD;

fn local(kind: &str) -> bool {
    match kind {
        "kinesis" => cfg!(feature = "kinesis"),
        "firehose" => cfg!(feature = "firehose"),
        "lambda" => cfg!(feature = "lambda"),
        _ => false,
    }
}

fn binding(
    db: &Connection,
    group: &str,
    name: &str,
) -> Result<Option<(String, bool, String)>, Error> {
    Ok(db.query_row("SELECT json_extract(document,'$.destinationArn'),remote,revision FROM logs_subscription_filters WHERE group_id=?1 AND name=?2",params![group,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?)
}

/// Validate remote destinations without holding the Logs database lock.
pub async fn handle_discovered(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action != "PutSubscriptionFilter" {
        return super::super::handle(store, ctx, action, input);
    }
    let arn = required(input, "destinationArn")?;
    let name = required(input, "filterName")?;
    let group_name = required(input, "logGroupName")?;
    let (group_id, saved, resolved) = {
        let mut db = store.lock()?;
        let (group_id, _) = group(&db, ctx, group_name)?;
        let saved = binding(&db, &group_id, name)?;
        let resolved = destinations::resolve(&db, ctx, arn, group_name)?;
        let physical = resolved.as_ref().map(|v| v.1.as_str()).unwrap_or(arn);
        let target_ctx = if resolved.is_some() { delivery_context(ctx.clone(), physical) } else { ctx.clone() };
        let (kind, _) = target(&target_ctx, physical)?;

        let remote = resolved.as_ref().map(|v| v.2).unwrap_or_else(|| saved
            .as_ref()
            .filter(|v| v.0 == arn)
            .map(|v| v.1)
            .unwrap_or(!local(kind) && services.is_some()));
        if !remote {
            let tx = db.transaction()?;
            let result = handle_validated(&tx, ctx, action, input, Some(false))?;
            tx.commit()?;
            return Ok(result);
        }
        (group_id, saved, resolved)
    };
    let physical = resolved.as_ref().map(|v| v.1.as_str()).unwrap_or(arn);
    let target_ctx = if resolved.is_some() { delivery_context(ctx.clone(), physical) } else { ctx.clone() };
    let services = services
        .ok_or_else(|| Error::new("ServiceDisabled", "Subscription requires service discovery"))?;
    validate(services, &target_ctx, physical).await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let current = group(&tx, ctx, group_name)?.0;
    if current != group_id || binding(&tx, &current, name)? != saved
        || destinations::resolve(&tx, ctx, arn, group_name)? != resolved {
        return Err(Error::new(
            "OperationAbortedException",
            "Subscription changed during destination validation; retry the request",
        ));
    }
    let result = handle_validated(&tx, ctx, action, input, Some(true))?;
    tx.commit()?;
    Ok(result)
}

pub(super) async fn validate(services: &Discovery, target_ctx: &Context, physical: &str) -> Result<(), Error> {
    let (kind, destination) = target(target_ctx, physical)?;
    match kind {
        "kinesis" => {
            let response = services
                .json(
                    &target_ctx,
                    kind,
                    "Kinesis_20131202.DescribeStreamSummary",
                    &json!({"StreamARN":physical}),
                )
                .await?;
            if response["StreamDescriptionSummary"]["StreamStatus"] != "ACTIVE" {
                return Err(invalid("Create an active Kinesis destination first"));
            }
        }
        "firehose" => {
            let response = services
                .json(
                    &target_ctx,
                    kind,
                    "Firehose_20150804.DescribeDeliveryStream",
                    &json!({"DeliveryStreamName":destination}),
                )
                .await?;
            if response["DeliveryStreamDescription"]["DeliveryStreamType"] != "DirectPut" {
                return Err(invalid("Create a DirectPut Firehose destination first"));
            }
        }
        "lambda" => {
            services
                .json(
                    &target_ctx,
                    kind,
                    "AwsEmulatedLambda.ValidateLogSubscription",
                    &json!({"FunctionArn":physical}),
                )
                .await?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Remote admissions are at least once; immutable batches survive response loss.
pub async fn deliver_discovered(
    store: &Store,
    services: Option<&Discovery>,
) -> Result<usize, Error> {
    #[cfg(feature = "kinesis")]
    let mut count = delivery::tick_discovered(store, services).await?;
    #[cfg(not(feature = "kinesis"))]
    let mut count = delivery::tick(store)?;
    let Some(services) = services else {
        return Ok(count);
    };
    let batches = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT p.id,p.group_id,p.name,p.destination,p.partition_key,p.payload,g.account,g.region,p.attempts,p.revision FROM logs_subscription_pending p JOIN logs_groups g ON g.id=p.group_id WHERE p.remote=1 AND p.available<=?1 AND NOT EXISTS(SELECT 1 FROM logs_subscription_pending older WHERE older.group_id=p.group_id AND older.name=p.name AND older.destination=p.destination AND older.partition_key=p.partition_key AND older.id<p.id) ORDER BY p.id LIMIT 100")?;
        stmt.query_map([now()], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Vec<u8>>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, i64>(8)?,
                r.get::<_, String>(9)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (id, group, name, arn, partition, payload, account, region, attempts, revision) in batches {
        // A preceding terminal failure may have removed other selected partitions.
        if !store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM logs_subscription_pending WHERE id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let ctx = delivery_context(ctx, &arn);
        let result = deliver(services, &ctx, &arn, &partition, &payload).await;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        // Deleting/recreating a filter must not let an old response affect its replacement.
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM logs_subscription_pending WHERE id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            continue;
        }
        let result = result.and_then(|()| {
            tx.execute("DELETE FROM logs_subscription_pending WHERE id=?1", [id])?;
            Ok(())
        });
        match result {
            Ok(()) => {
                tx.commit()?;
                count += 1;
            }
            Err(error) => {
                drop(tx);
                let tx = db.transaction()?;
                delivery::failed(&tx, id, &group, &name, &arn, &revision, attempts, &error)?;
                tx.commit()?;
            }
        }
    }
    Ok(count)
}

async fn deliver(
    services: &Discovery,
    ctx: &Context,
    arn: &str,
    partition: &str,
    payload: &[u8],
) -> Result<(), Error> {
    let (kind, name) = target(ctx, arn)?;
    let data = STANDARD.encode(payload);
    match kind {
        "kinesis" => {
            services
                .json(
                    ctx,
                    kind,
                    "Kinesis_20131202.PutRecord",
                    &json!({"StreamARN":arn,"PartitionKey":partition,"Data":data}),
                )
                .await?;
        }
        "firehose" => {
            services
                .json(
                    ctx,
                    kind,
                    "Firehose_20150804.PutRecord",
                    &json!({"DeliveryStreamName":name,"Record":{"Data":data}}),
                )
                .await?;
        }
        "lambda" => {
            let envelope: Value = serde_json::from_reader(flate2::read::GzDecoder::new(payload))?;
            services.json(ctx, kind, "AwsEmulatedLambda.EnqueueLogSubscription", &json!({"FunctionArn":arn,"LogGroup":envelope["logGroup"],"LogStream":envelope["logStream"],"Data":data})).await?;
        }
        _ => unreachable!(),
    }
    Ok(())
}
