use super::*;

fn target<'a>(ctx: &Context, arn: &'a str) -> Result<(Context, &'a str, &'a str), Error> {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if arn.len() > 1600
        || parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[3].is_empty()
        || parts[5].is_empty()
        || !parts[3]
            .bytes()
            .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
        || parts[4].len() != 12
        || !parts[4].bytes().all(|v| v.is_ascii_digit())
    {
        return Err(invalid(
            "Destination must be a valid regional ARN in this partition",
        ));
    }
    let target = Context {
        account: parts[4].into(),
        region: parts[3].into(),
        ..ctx.clone()
    };
    if target.partition() != ctx.partition() {
        return Err(invalid(
            "Destination region belongs to a different partition",
        ));
    }
    Ok((target, parts[2], parts[5]))
}

pub(super) fn validate(db: &Connection, ctx: &Context, arn: &str) -> Result<(), Error> {
    let (ctx, service, resource) = target(ctx, arn)?;
    if matches!(service, "sqs" | "sns") && resource.ends_with(".fifo") {
        return Err(invalid(
            "Lambda destinations cannot be FIFO queues or topics",
        ));
    }
    let found: bool = match service {
        #[cfg(feature = "sqs")]
        "sqs" => db.query_row(
            "SELECT EXISTS(SELECT 1 FROM queues WHERE account=?1 AND region=?2 AND name=?3)",
            params![ctx.account, ctx.region, resource],
            |r| r.get(0),
        )?,
        #[cfg(feature = "sns")]
        "sns" => db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sns_topics WHERE arn=?1)",
            [arn],
            |r| r.get(0),
        )?,
        #[cfg(feature = "eventbridge")]
        "events" => {
            let name = resource
                .strip_prefix("event-bus/")
                .ok_or_else(|| invalid("Invalid event bus ARN"))?;
            name == "default" || db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_buses WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get(0))?
        }
        "lambda" => {
            let (name, qualifier) = resolve(&ctx, arn, None)?;
            let version =
                aliases::version(db, &ctx, &name, &qualifier, false).map_err(|error| {
                    if error.code == "ResourceNotFoundException" {
                        invalid("Destination does not exist")
                    } else {
                        error
                    }
                })?;
            exists(db, &ctx, &name, &version)?
        }
        _ if matches!(service, "sqs" | "sns" | "events") => {
            return Err(Error::unsupported(&format!(
                "Lambda destination requires the {service} service"
            )));
        }
        _ => {
            return Err(Error::unsupported(
                "Lambda destination type; supported destinations are SQS, SNS, EventBridge and Lambda",
            ));
        }
    };
    if !found {
        return Err(invalid("Destination does not exist"));
    }
    Ok(())
}

pub(super) fn deliver(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    record: &Value,
    chain_depth: u32,
) -> Result<(), Error> {
    let (ctx, service, _) = target(ctx, arn)?;
    let body = record.to_string();
    match service {
        #[cfg(feature = "sqs")]
        "sqs" => {
            crate::sqs::send_to_arn(db, arn, &json!({"MessageBody":body}))?;
        }
        #[cfg(feature = "sns")]
        "sns" => {
            crate::sns::publish(
                db,
                &ctx,
                &json!({"TopicArn":arn,"Message":body,"Subject":"Lambda"}),
                chain_depth,
            )?;
        }
        #[cfg(feature = "eventbridge")]
        "events" => {
            let kind = if record["requestContext"]["condition"] == "Success" {
                "Success"
            } else {
                "Failure"
            };
            let response = crate::eventbridge::put_events(
                db,
                &ctx,
                &json!({"Entries":[{"EventBusName":arn,"Source":"lambda","DetailType":format!("Lambda Function Invocation Result - {kind}"),"Detail":body,"Resources":[record["requestContext"]["functionArn"],arn]}]}),
                chain_depth,
            )?;
            if response["FailedEntryCount"] != 0 {
                return Err(Error::new(
                    required(&response["Entries"][0], "ErrorCode")?,
                    required(&response["Entries"][0], "ErrorMessage")?,
                ));
            }
        }
        "lambda" => super::enqueue_event(db, &ctx, arn, body.as_bytes(), chain_depth)?,
        _ => {
            return Err(Error::new(
                "ServiceDisabled",
                format!("Lambda destination service {service} is disabled"),
            ));
        }
    }
    Ok(())
}

pub(super) fn dead_letter(
    _db: &Connection,
    ctx: &Context,
    arn: &str,
    _payload: &[u8],
    _attributes: &Value,
    _chain_depth: u32,
) -> Result<(), Error> {
    let (_ctx, service, _) = target(ctx, arn)?;
    match service {
        #[cfg(feature = "sqs")]
        "sqs" => {
            crate::sqs::send_to_arn(
                _db,
                arn,
                &json!({"MessageBody":String::from_utf8_lossy(_payload),"MessageAttributes":_attributes}),
            )?;
            Ok(())
        }
        #[cfg(feature = "sns")]
        "sns" => {
            let mut input = json!({"TopicArn":arn,"Message":String::from_utf8_lossy(_payload),"Subject":"Lambda"});
            for (index, (name, value)) in _attributes
                .as_object()
                .expect("dead-letter attributes")
                .iter()
                .enumerate()
            {
                let prefix = format!("MessageAttributes.entry.{}", index + 1);
                input[format!("{prefix}.Name")] = json!(name);
                input[format!("{prefix}.Value.DataType")] = value["DataType"].clone();
                input[format!("{prefix}.Value.StringValue")] = value["StringValue"].clone();
            }
            crate::sns::publish(_db, &_ctx, &input, _chain_depth)?;
            Ok(())
        }
        _ => Err(Error::new(
            "ServiceDisabled",
            format!("Lambda dead-letter service {service} is disabled"),
        )),
    }
}
