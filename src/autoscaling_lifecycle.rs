//! Enqueue local lifecycle notifications in the same transaction as the instance transition.
use crate::{Context, Error};
use rusqlite::Connection;
use serde_json::Value;

pub fn notify(
    db: &Connection,
    ctx: &Context,
    target: Option<&str>,
    event: &Value,
) -> Result<(), Error> {
    let detail = event["detail"]
        .as_object()
        .ok_or_else(|| Error::new("ValidationError", "Missing lifecycle detail"))?;
    if event["source"] != "aws.autoscaling"
        || event["account"] != ctx.account
        || event["region"] != ctx.region
        || detail.is_empty()
    {
        return Err(Error::new(
            "ValidationError",
            "Invalid Auto Scaling lifecycle event",
        ));
    }
    let Some(arn) = target else {
        #[cfg(feature = "eventbridge")]
        {
            crate::eventbridge::default_bus(db, ctx)?;
            crate::eventbridge::route(db, ctx, "default", event, false, 0)?;
        }
        return Ok(());
    };
    let fields: Vec<_> = arn.split(':').collect();
    if fields.len() != 6
        || fields[0] != "arn"
        || fields[1] != ctx.partition()
        || fields[3] != ctx.region
        || fields[4] != ctx.account
        || fields[5].is_empty()
        || arn.ends_with(".fifo")
    {
        return Err(Error::new(
            "ValidationError",
            "Expected a local standard SQS queue or SNS topic ARN",
        ));
    }
    match fields[2] {
        #[cfg(feature = "sqs")]
        "sqs" => {
            crate::sqs::send_to_arn(
                db,
                arn,
                &serde_json::json!({"MessageBody":event["detail"].to_string()}),
            )?;
        }
        #[cfg(feature = "sns")]
        "sns" => {
            let message = detail
                .iter()
                .map(|(key, value)| format!("{key}: {}", value.as_str().unwrap_or_default()))
                .collect::<Vec<_>>()
                .join("\n");
            crate::sns::publish(
                db,
                ctx,
                &serde_json::json!({"TopicArn":arn,"Message":message}),
                0,
            )?;
        }
        _ => {
            return Err(Error::unsupported(
                "Auto Scaling lifecycle notification destination",
            ));
        }
    }
    Ok(())
}

/// Publish a scaling notification into the local SNS delivery queue in the caller's transaction.
pub fn notification(
    db: &Connection,
    ctx: &Context,
    topic: &str,
    document: &Value,
) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:sns:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !topic.strip_prefix(&prefix).is_some_and(|name| {
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    }) || document["AccountId"] != ctx.account
        || !document["Event"]
            .as_str()
            .is_some_and(|event| event.starts_with("autoscaling:"))
    {
        return Err(Error::new(
            "ValidationError",
            "Invalid local Auto Scaling notification",
        ));
    }
    #[cfg(feature = "sns")]
    {
        crate::sns::publish(
            db,
            ctx,
            &serde_json::json!({"TopicArn":topic,"Message":document.to_string(),"Subject":"Auto Scaling notification"}),
            0,
        )?;
        Ok(())
    }
    #[cfg(not(feature = "sns"))]
    {
        let _ = db;
        Err(Error::unsupported(
            "Auto Scaling SNS notifications require the local SNS module",
        ))
    }
}
