use super::*;

/// Commit scaling effects and replay receipts together, retaining a shared batch
/// baseline when competing policies or lost acknowledgements are retried.
pub fn execute(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let batch = required(input, "BatchId")?;
    uuid::Uuid::parse_str(batch).map_err(|_| invalid("Invalid BatchId"))?;
    let actions = input["Actions"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 100)
        .ok_or_else(|| invalid("Actions must contain 1 to 100 entries"))?;
    let prefix = format!(
        "arn:{}:autoscaling:{}:{}:scalingPolicy:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let mut ids = std::collections::BTreeSet::new();
    for action in actions {
        let id = required(action, "Id")?;
        uuid::Uuid::parse_str(id).map_err(|_| invalid("Invalid action Id"))?;
        let arn = required(action, "PolicyARN")?;
        if !ids.insert(id)
            || !arn.starts_with(&prefix)
            || !(arn.contains(":resource/ecs/service/") || arn.contains(":resource/kafka/arn:"))
            || !arn.contains("/policyName/")
            || !action["Event"]["Alarm"].is_object()
            || action["Event"]["Alarm"]["AlarmName"]
                .as_str()
                .is_none_or(str::is_empty)
            || action["Event"]["EventId"]
                .as_str()
                .and_then(|v| uuid::Uuid::parse_str(v).ok())
                .is_none()
        {
            return Err(invalid("Invalid scoped alarm action"));
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let local: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms')",
        [],
        |r| r.get(0),
    )?;
    let mut results = Vec::new();
    for action in actions {
        let id = required(action, "Id")?;
        let arn = required(action, "PolicyARN")?;
        let raw = action.to_string();
        let previous: Option<(String,String)> = tx.query_row("SELECT batch,document FROM application_scaling_alarm_receipts WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((saved_batch, saved)) = previous {
            if saved_batch != batch || saved != raw {
                return Err(invalid(
                    "Action Id was already accepted with different data",
                ));
            }
            results.push(json!({"Id":id}));
            continue;
        }
        tx.execute_batch("SAVEPOINT alarm_action")?;
        let result = (|| {
            // Legacy step policies with no local CloudWatch catalog can acquire their
            // destination on the first independent notification. Local history stays local.
            if !local {
                tx.execute("UPDATE application_scaling_policies SET remote_cloudwatch=1 WHERE account=?1 AND region=?2 AND arn=?3 AND remote_cloudwatch=0",params![ctx.account,ctx.region,arn])?;
            }
            policies::execute_policy(&tx, ctx, arn, &action["Event"], batch, true)
        })();
        match result {
            Ok(()) => {
                tx.execute("INSERT INTO application_scaling_alarm_receipts(account,region,id,batch,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,batch,raw])?;
                tx.execute_batch("RELEASE alarm_action")?;
                results.push(json!({"Id":id}));
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO alarm_action; RELEASE alarm_action")?;
                results.push(json!({"Id":id,"Error":{"Code":error.code,"Message":error.message}}));
            }
        }
    }
    tx.commit()?;
    Ok(json!({"Results":results}))
}

#[cfg(feature = "discovery")]
async fn call(
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    action: &str,
    arn: &str,
) -> Result<Value, Error> {
    services
        .ok_or_else(|| Error::unsupported("Policy alarms require discovered CloudWatch"))?
        .json(
            ctx,
            "cloudwatch",
            &format!("AwsEmulatedCloudWatch.{action}"),
            &json!({"PolicyARN":arn}),
        )
        .await
}

#[cfg(feature = "discovery")]
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let mut response = handle_bound(store, ctx, action, input, services.is_some())?;
    if matches!(action, "PutScalingPolicy" | "DescribeScalingPolicies") {
        let policies: Vec<&mut Value> = if action == "PutScalingPolicy" {
            vec![&mut response]
        } else {
            response["ScalingPolicies"]
                .as_array_mut()
                .expect("policies")
                .iter_mut()
                .collect()
        };
        for policy in policies {
            let arn = required(policy, "PolicyARN")?;
            let remote = store.lock()?.query_row("SELECT remote_cloudwatch FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false);
            if remote {
                let found = call(services, ctx, "GetAutoScalingPolicyAlarms", arn).await?;
                if !found["Alarms"].is_array() {
                    return Err(Error::internal("Invalid CloudWatch policy alarm response"));
                }
                policy["Alarms"] = found["Alarms"].clone();
            }
        }
    }
    Ok(response)
}

/// Retry policy cleanup independently of scheduled capacity changes.
#[cfg(feature = "discovery")]
pub async fn cleanup(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    if services.is_none() {
        return Ok(());
    }
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT account,region,policy FROM application_scaling_alarm_cleanup ORDER BY account,region,policy LIMIT 100")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, arn) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        call(services, &ctx, "DeleteAutoScalingPolicyActions", &arn).await?;
        store.lock()?.execute("DELETE FROM application_scaling_alarm_cleanup WHERE account=?1 AND region=?2 AND policy=?3",params![ctx.account,ctx.region,arn])?;
    }
    Ok(())
}
