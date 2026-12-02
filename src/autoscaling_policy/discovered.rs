use super::*;
use crate::Store;

/// Commit alarm effects and their retry receipts together. A batch shares the
/// same capacity baseline, including when only failed actions are retried.
pub fn execute(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let batch = input["BatchId"]
        .as_str()
        .ok_or_else(|| invalid("BatchId is required"))?;
    uuid::Uuid::parse_str(batch).map_err(|_| invalid("Invalid BatchId"))?;
    let actions = input["Actions"]
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= 100)
        .ok_or_else(|| invalid("Actions must contain 1 to 100 entries"))?;
    let prefix = format!(
        "arn:{}:autoscaling:{}:{}:scalingPolicy:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let mut ids = std::collections::BTreeSet::new();
    for action in actions {
        let id = action["Id"]
            .as_str()
            .ok_or_else(|| invalid("Action Id is required"))?;
        uuid::Uuid::parse_str(id).map_err(|_| invalid("Invalid action Id"))?;
        let arn = action["PolicyARN"].as_str().unwrap_or_default();
        if !ids.insert(id)
            || !arn.starts_with(&prefix)
            || !arn.contains(":autoScalingGroupName/")
            || !arn.contains(":policyName/")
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
    let mut results = Vec::new();
    for action in actions {
        let id = action["Id"].as_str().expect("validated Id");
        let document = action.to_string();
        let previous: Option<(String,String)> = tx.query_row(
            "SELECT batch,document FROM autoscaling_alarm_receipts WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account,ctx.region,id], |r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((saved_batch, saved)) = previous {
            if saved_batch != batch || saved != document {
                return Err(invalid(
                    "Action Id was already accepted with different data",
                ));
            }
            results.push(json!({"Id":id}));
            continue;
        }
        tx.execute_batch("SAVEPOINT alarm_action")?;
        match super::execute(
            &tx,
            ctx,
            action["PolicyARN"].as_str().expect("ARN"),
            true,
            None,
            Some(&action["Event"]),
            Some(batch),
        ) {
            Ok(()) => {
                // Policies created before discovery was configured acquire a remote
                // alarm binding on their first accepted independent notification.
                let local: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms')",
                    [],
                    |r| r.get(0),
                )?;
                if !local {
                    tx.execute("UPDATE autoscaling_policies SET remote_cloudwatch=1 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,action["PolicyARN"].as_str().expect("ARN")])?;
                }
                tx.execute("INSERT INTO autoscaling_alarm_receipts(account,region,id,batch,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,batch,document])?;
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
