//! Emit only outcomes known to local capture. Acceptance does not imply delivery.
use super::*;

pub(super) fn emit(
    db: &Connection,
    ctx: &Context,
    record: &Value,
    destinations: &[Value],
) -> Result<(), Error> {
    let mut tags = json!({"ses:configuration-set":[record["ConfigurationSetName"]]});
    if let Some(ip) = record.get("OutgoingIp") {
        tags["ses:outgoing-ip"] = json!([ip]);
    }
    for tag in record["Tags"].as_array().into_iter().flatten() {
        let values = &mut tags[required(tag, "Name")?];
        if values.is_null() {
            *values = json!([]);
        }
        values.as_array_mut().unwrap().push(tag["Value"].clone());
    }
    let mut addresses = record["AcceptedRecipients"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut bounced = Vec::new();
    for row in record["SuppressedRecipients"]
        .as_array()
        .into_iter()
        .flatten()
    {
        addresses.push(row["EmailAddress"].clone());
        bounced
            .push(json!({"emailAddress":row["EmailAddress"],"action":"failed","status":"5.1.1"}));
    }
    let mail = json!({"timestamp":record["Timestamp"],"messageId":record["Id"],"sendingAccountId":ctx.account,
        "source":record["Source"],"destination":addresses,"tags":tags});
    for kind in ["Send", "Bounce"] {
        if kind == "Bounce" && bounced.is_empty() {
            continue;
        }
        let event_type = kind.to_ascii_uppercase();
        let mut matching = destinations
            .iter()
            .filter(|dest| {
                dest["Enabled"] == true
                    && dest["MatchingEventTypes"]
                        .as_array()
                        .is_some_and(|types| types.iter().any(|t| t == &event_type))
            })
            .peekable();
        if matching.peek().is_none() {
            continue;
        }
        let mut detail = json!({"eventType":kind,"mail":mail});
        if kind == "Send" {
            detail["send"] = json!({});
        } else {
            detail["bounce"] = json!({"bounceType":"Permanent","bounceSubType":"OnAccountSuppressionList",
            "timestamp":record["Timestamp"],"feedbackId":uuid::Uuid::new_v4().to_string(),"bouncedRecipients":bounced});
        }
        for dest in matching {
            // A failed destination must not roll back mail capture or other destinations.
            db.execute_batch("SAVEPOINT ses_destination")?;
            if let Err(error) = publish(db, ctx, dest, &detail, kind) {
                db.execute_batch("ROLLBACK TO ses_destination")?;
                tracing::warn!(%error, destination=?dest["Name"],"SES event publication failed");
            }
            db.execute_batch("RELEASE ses_destination")?;
        }
    }
    Ok(())
}

fn publish(
    db: &Connection,
    ctx: &Context,
    dest: &Value,
    detail: &Value,
    kind: &str,
) -> Result<(), Error> {
    #[cfg(feature = "eventbridge")]
    if let Some(bus) = dest["EventBridgeDestination"]["EventBusArn"].as_str() {
        if bus
            != format!(
                "arn:{}:events:{}:{}:event-bus/default",
                ctx.partition(),
                ctx.region,
                ctx.account
            )
        {
            return Err(invalid("SES requires the local default event bus"));
        }
        let event = json!({"source":"aws.ses","version":"0","id":uuid::Uuid::new_v4().to_string(),
            "time":detail["mail"]["timestamp"],"account":ctx.account,"region":ctx.region,"resources":[],
            "detail-type":if kind=="Send"{"Email Sent"}else{"Email Bounced"},"detail":detail});
        crate::eventbridge::default_bus(db, ctx)?;
        crate::eventbridge::route(db, ctx, "default", &event, false, 0)?;
        return Ok(());
    }
    #[cfg(feature = "firehose")]
    if let Some(arn) = dest["KinesisFirehoseDestination"]["DeliveryStreamArn"].as_str() {
        let prefix = format!(
            "arn:{}:firehose:{}:{}:deliverystream/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let stream = arn
            .strip_prefix(&prefix)
            .ok_or_else(|| invalid("Expected a local Firehose delivery stream"))?;
        let data = STANDARD.encode(format!("{detail}\n"));
        crate::firehose::dispatch(
            db,
            ctx,
            "PutRecord",
            &json!({"DeliveryStreamName":stream,"Record":{"Data":data}}),
        )?;
        return Ok(());
    }
    #[cfg(feature = "cloudwatch")]
    if let Some(configs) = dest["CloudWatchDestination"]["DimensionConfigurations"].as_array() {
        let dimensions=configs.iter().map(|config|{
            let name=config["DimensionName"].as_str().unwrap();
            let value=if config["DimensionValueSource"]=="MESSAGE_TAG" {
                detail["mail"]["tags"][name][0].as_str()
            }else{None};
            json!({"Name":name,"Value":value.unwrap_or(config["DefaultDimensionValue"].as_str().unwrap())})
        }).collect::<Vec<_>>();
        crate::cloudwatch::put(
            db,
            ctx,
            &json!({"Namespace":"AWS/SES","MetricData":[{"MetricName":kind,"Dimensions":dimensions,"Unit":"Count","Value":1}]}),
        )?;
        return Ok(());
    }
    Err(Error::unsupported("SES destination delivery unavailable"))
}
