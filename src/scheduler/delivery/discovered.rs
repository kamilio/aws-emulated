use super::*;
use crate::discovery::Discovery;

// Network calls never hold the Scheduler database lock. Saved requests preserve
// context tokens across ambiguous replies; ECS additionally deduplicates its client token.
pub(super) async fn deliver(
    store: &Store,
    row: &PendingDelivery,
    services: Option<&Discovery>,
    assumed: &Result<Value, Error>,
) -> Result<Option<usize>, Error> {
    let (id, account, region, raw, scheduled, created, attempts, terminal) = row;
    let sources: Option<(String, String)> = store.lock()?.query_row(
        "SELECT target_source,dead_letter_source FROM scheduler_deliveries WHERE id=?1 AND attempts=?2 AND terminal IS ?3",
        params![id,attempts,terminal], |r|Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let Some((source, dead_letter_source)) = sources else {
        return Ok(Some(0));
    };
    if terminal.is_some() {
        if dead_letter_source == "local" {
            return Ok(None);
        }
        let mut terminal: Value = serde_json::from_str(terminal.as_ref().expect("terminal"))?;
        let document: Value = serde_json::from_str(raw)?;
        let arn = required(&document["Target"]["DeadLetterConfig"], "Arn")?;
        let result = async {
            let ctx = context(account.clone(), region.clone());
            authorization::check(&*store.lock()?, &ctx, &document, Some(assumed))?;
            let mut input = service_input(&ctx, &document, &dead_letter_input(&terminal))?;
            input["QueueArn"] = json!(arn);
            discovery(services)?.json(&ctx, "sqs", "AwsEmulatedSqs.SendServiceMessage", &input).await
        }.await;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let ctx = context(account.clone(), region.clone());
        let result = match result {
            Ok(_) => {
                let count = tx.execute(
                    "DELETE FROM scheduler_deliveries WHERE id=?1 AND attempts=?2 AND terminal IS ?3",
                    params![id, attempts, row.7],
                )?;
                if count > 0 { dead_letter_sent(&tx, &ctx, &document, &terminal)?; }
                Ok(Some(count))
            },
            Err(error) => {
                let truncated = truncate_dead_letter(&mut terminal, &error);
                let changed = tx.execute("UPDATE scheduler_deliveries SET available=?4,last_error=?5,terminal=?6 WHERE id=?1 AND attempts=?2 AND terminal IS ?3",
                    params![id,attempts,row.7,if truncated {now()} else {now()+1.0},error.to_string(),terminal.to_string()])?;
                if changed > 0 && !truncated { dead_letter_failed(&tx, &ctx, &document, &error)?; }
                Ok(Some(0))
            }
        };
        tx.commit()?;
        return result;
    }
    if source == "local" {
        return Ok(None);
    }
    let ctx = context(account.clone(), region.clone());
    let document: Value = serde_json::from_str(raw)?;
    let target = &document["Target"];
    let (execution, request) = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !tx.query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE id=?1 AND attempts=?2 AND terminal IS NULL)", params![id,attempts], |r|r.get::<_,bool>(0))? { return Ok(Some(0)); }
        let previous: Option<(String, String)> = tx
            .query_row(
                "SELECT execution,request FROM scheduler_remote_requests WHERE delivery=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (execution, request) = if let Some((execution, raw)) = previous {
            (execution, serde_json::from_str::<Value>(&raw)?)
        } else {
            let execution = uuid::Uuid::new_v4().simple().to_string()[..16].to_owned();
            let payload = payload(&ctx, &document, id, *scheduled, attempts + 1, &execution)?;
            let mut request = request(&ctx, target, &payload)?;
            if source == "ecs" && request.get("clientToken").is_none() {
                request["clientToken"] = json!(format!("{id}-{attempts}"));
            }
            tx.execute("INSERT INTO scheduler_remote_requests(delivery,execution,request) VALUES(?1,?2,?3)", params![id,execution,request.to_string()])?;
            (execution, request)
        };
        tx.commit()?;
        (execution, request)
    };
    let expired = now() - created
        >= target["RetryPolicy"]["MaximumEventAgeInSeconds"]
            .as_f64()
            .unwrap_or(86400.0);
    let result = if expired {
        Err(Error::new(
            "EventAgeExceeded",
            "Event exceeded MaximumEventAgeInSeconds",
        ))
    } else {
        async {
            authorization::check(&*store.lock()?, &ctx, &document, Some(assumed))?;
            send(discovery(services)?, &ctx, &source, &document, &request).await
        }.await
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !tx.query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE id=?1 AND attempts=?2 AND terminal IS NULL)", params![id,attempts], |r|r.get::<_,bool>(0))? { return Ok(Some(0)); }
    let mut count = 0;
    match result {
        Ok(()) => {
            attempt_metrics(&tx, &ctx, &document, None)?;
            count = tx.execute("DELETE FROM scheduler_deliveries WHERE id=?1", [id])?;
        }
        Err(error) if error.code == "ServiceDisabled" => {
            tx.execute(
                "UPDATE scheduler_deliveries SET available=?2,last_error=?3 WHERE id=?1",
                params![id, now() + 1.0, error.to_string()],
            )?;
        }
        Err(error) => {
            if !expired { attempt_metrics(&tx, &ctx, &document, Some(&error))?; }
            if expired
                || *attempts
                    >= target["RetryPolicy"]["MaximumRetryAttempts"]
                        .as_i64()
                        .unwrap_or(185)
            {
                metric(&tx, &ctx, &document, "InvocationDroppedCount")?;
                let terminal = json!({"Request":request,"Attributes":{"ERROR_CODE":error.code,"ERROR_MESSAGE":error.message,"EXECUTION_ID":execution,"EXHAUSTED_RETRY_CONDITION":if expired {"MaximumEventAgeInSeconds"} else {"MaximumRetryAttempts"},"IS_PAYLOAD_TRUNCATED":"false","RETRY_ATTEMPTS":attempts.to_string(),"SCHEDULED_TIME":stamp(*scheduled)?,"SCHEDULE_ARN":document["Arn"],"TARGET_ARN":target["Arn"]}});
                // Persist terminal state before any dead-letter call. A retry of
                // that call must never invoke the original target again.
                tx.execute("UPDATE scheduler_deliveries SET terminal=?2,available=?3,last_error=?4 WHERE id=?1",params![id,terminal.to_string(),now(),error.to_string()])?;
            } else {
                tx.execute("UPDATE scheduler_deliveries SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",params![id,attempts+1,now()+(1i64<<(*attempts).min(6)).min(60) as f64,error.to_string()])?;
                // An explicit rejection permits a new attempt and fresh context
                // tokens. An ambiguous transport/server failure replays exactly.
                if error.code != "InternalError" && !error.status.is_server_error() {
                    tx.execute(
                        "DELETE FROM scheduler_remote_requests WHERE delivery=?1",
                        [id],
                    )?;
                }
            }
        }
    }
    tx.commit()?;
    Ok(Some(count))
}

fn discovery(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Scheduler requires service discovery for this destination",
        )
    })
}

async fn send(
    services: &Discovery,
    ctx: &Context,
    source: &str,
    document: &Value,
    request: &Value,
) -> Result<(), Error> {
    let target = &document["Target"];
    match source {
        "dynamodb" => {
            let mut input = authorization::request(ctx, document)?;
            input["TargetArn"] = target["Arn"].clone();
            input["Request"] = request.clone();
            services.json(ctx, "dynamodb", "AwsEmulatedDynamoDb.ScheduledWrite", &input).await?;
        }
        "sqs" => {
            let mut input = service_input(ctx, document, request)?;
            input["QueueArn"] = json!(queue::arn(ctx, required(request, "QueueUrl")?)?);
            services.json(ctx, "sqs", "AwsEmulatedSqs.SendServiceMessage", &input).await?;
        }
        "sns" => {
            services.json(ctx, "sns", "AwsEmulatedSns.PublishServiceEvent",
                &service_input(ctx, document, request)?).await?;
        }
        "lambda" if universal(ctx, required(target, "Arn")?).is_some() => {
            services.lambda_scaling(ctx, required(request, "FunctionName")?,
                required(request, "Qualifier")?, request).await?;
        }
        "lambda" => {
            services.json(ctx, "lambda", "AwsEmulatedLambda.EnqueueServiceEvent",
                &json!({"FunctionArn":target["Arn"],"Payload":request["Payload"],"ChainDepth":0})).await?;
        }
        "kinesis" => {
            let method = format!("Kinesis_20131202.{}", streams::action(request));
            let result = services.json(ctx, "kinesis", &method, request).await?;
            if result["FailedRecordCount"].as_u64().is_some_and(|n| n > 0) {
                let failure = result["Records"].as_array()
                    .and_then(|records| records.iter().find(|r| r.get("ErrorCode").is_some()))
                    .ok_or_else(|| Error::internal("Missing PutRecords failure details"))?;
                return Err(Error::new(required(failure, "ErrorCode")?, required(failure, "ErrorMessage")?));
            }
        }
        "states" => { services.json(ctx, "states", "AwsEmulatedStates.StartServiceExecution", &service_input(ctx, document, request)?).await?; }
        "events" => {
            let response = services.json(ctx, "events", "AWSEvents.PutEvents", request).await?;
            events::check(&response)?;
        }
        "ecs" => {
            let response = services.json(ctx, "ecs", "AmazonEC2ContainerServiceV20141113.RunTask", request).await?;
            if response["failures"].as_array().is_some_and(|v| !v.is_empty()) {
                return Err(Error::new("TaskAdmissionFailed", response["failures"].to_string()));
            }
            if !response["tasks"].as_array().is_some_and(|v| v.len() as u64 == request["count"].as_u64().unwrap_or(1)) {
                return Err(Error::internal("ECS did not return the requested tasks"));
            }
        }
        _ => return Err(Error::new("ServiceDisabled", "Unknown independent Scheduler target")),
    }
    Ok(())
}
