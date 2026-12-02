//! Scoped queue operations for independently running Lambda consumers.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "SourceARN")?;
    let prefix = format!(
        "arn:{}:sqs:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn
        .strip_prefix(&prefix)
        .filter(|s| !s.is_empty() && !s.contains(':'))
        .ok_or_else(|| {
            Error::new(
                "InvalidParameterValue",
                "SQS source must belong to the function account and region",
            )
        })?;
    if action == "ReceiveLambdaMessages" {
        let budget = integer(input, "Bytes", 6 * 1024 * 1024, 0, 6 * 1024 * 1024)? as usize;
        let mut size = 0;
        let mut full = false;
        let mut receive = input.clone();
        receive["QueueUrl"] = json!(format!("/{}/{name}", ctx.account));
        receive["MessageSystemAttributeNames"] = json!(["All"]);
        receive["MessageAttributeNames"] = json!(["All"]);
        let mut result = receive_matching(store, ctx, &receive, |message| {
            let length = serde_json::to_vec(&crate::sqs_event::record(message, arn, &ctx.region))
                .expect("event JSON")
                .len()
                + 1;
            if size + length > budget {
                full = true;
                return false;
            }
            size += length;
            true
        })?;
        result["Full"] = json!(full);
        return Ok(result);
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "GetLambdaSource" => {
            let queue = queue_by_name(&tx, ctx, name)?;
            json!({"SourceARN":arn,"Attributes":queue.attributes})
        }
        "ReadLambdaMessages" => {
            json!({"Messages":live_lambda_receipts(&tx, arn, messages(input)?)?})
        }
        "SettleLambdaMessages" => {
            let records = messages(input)?;
            let retained = array_strings(input, "Retained")?
                .into_iter()
                .collect::<HashSet<_>>();
            if retained.iter().any(|id| {
                !records
                    .iter()
                    .any(|m| m["MessageId"].as_str() == Some(id.as_str()))
            }) {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "Retained IDs must belong to this receipt batch",
                ));
            }
            let visibility = input
                .get("VisibilityTimeout")
                .map(|_| integer(input, "VisibilityTimeout", 30, 0, 43200))
                .transpose()?;
            let request = input
                .get("RequestId")
                .map(|_| required(input, "RequestId"))
                .transpose()?;
            let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_vec(input)?));
            if let Some(request) = request {
                let saved: Option<(String, String, String)> = tx
                    .query_row(
                        "SELECT account,region,fingerprint FROM sqs_lambda_settlements WHERE id=?1",
                        [request],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                if let Some((account, region, old)) = saved {
                    if account != ctx.account || region != ctx.region || old != fingerprint {
                        return Err(Error::new(
                            "InvalidParameterValue",
                            "Settlement request ID was reused with different input",
                        ));
                    }
                    return Ok(json!({}));
                }
            }
            settle_lambda_batch(&tx, arn, records, &retained, visibility)?;
            if let Some(request) = request {
                tx.execute("INSERT INTO sqs_lambda_settlements(id,account,region,fingerprint,applied) VALUES(?1,?2,?3,?4,?5)",params![request,ctx.account,ctx.region,fingerprint,now()])?;
                // No SQS message survives the maximum fourteen-day retention period.
                tx.execute(
                    "DELETE FROM sqs_lambda_settlements WHERE applied<?1",
                    [now() - 1_209_600_000],
                )?;
            }
            json!({})
        }
        _ => return Err(Error::unsupported("SQS Lambda source operation")),
    };
    tx.commit()?;
    Ok(result)
}

fn messages(input: &Value) -> Result<&[Value], Error> {
    let messages = input["Messages"]
        .as_array()
        .filter(|v| v.len() <= 10000)
        .ok_or_else(|| {
            Error::new(
                "InvalidParameterValue",
                "Messages must contain at most 10000 receipts",
            )
        })?;
    for message in messages {
        required(message, "MessageId")?;
        required(message, "ReceiptHandle")?;
    }
    Ok(messages)
}
