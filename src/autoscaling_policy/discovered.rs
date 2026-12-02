use super::*;
use crate::Store;

/// Commit alarm effects and their retry receipts together. A batch shares the
/// same capacity baseline, including when only failed actions are retried.
pub fn execute(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    commit(store, ctx, input, None, None)
}

#[cfg(feature = "discovery")]
pub async fn execute_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let before = {
        let db = store.lock()?;
        snapshot(&db, ctx, input)?
    };
    if before.is_empty() {
        return execute(store, ctx, input);
    }
    let policies = before.keys().cloned().collect::<Vec<_>>();
    let response = services
        .ok_or_else(|| Error::unsupported("Target tracking requires discovered CloudWatch"))?
        .json(
            ctx,
            "cloudwatch",
            "AwsEmulatedCloudWatch.GetAutoScalingTrackingAlarms",
            &json!({"PolicyARNs":policies}),
        )
        .await?;
    let alarms = response
        .get("Policies")
        .filter(|v| v.is_object() && policies.iter().all(|arn| v[arn].is_object()))
        .ok_or_else(|| Error::internal("Invalid CloudWatch tracking alarm response"))?;
    commit(store, ctx, input, Some(&before), Some(alarms))
}

// Managed actions already in flight must not execute a replacement policy,
// including a change to simple/step scaling with the same public ARN.
fn obsolete(db: &Connection, ctx: &Context, action: &Value) -> Result<bool, Error> {
    let Some(revision) = action["Event"].get("TrackingRevision") else {
        return Ok(false);
    };
    let revision = revision
        .as_str()
        .ok_or_else(|| invalid("Invalid tracking revision"))?;
    let current:Option<String>=db.query_row("SELECT cloudwatch_revision FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,action["PolicyARN"].as_str().unwrap_or_default()],|r|r.get(0)).optional()?;
    if current.as_deref()!=Some(revision) && db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND policy=?3 AND token=?4)",params![ctx.account,ctx.region,action["PolicyARN"].as_str().unwrap_or_default(),revision],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("ResourceContention","The tracking policy revision is still pending"));
    }
    Ok(current.as_deref() != Some(revision))
}

// Read every tracking policy in the affected group: safe scale-in requires all
// enabled policies to agree. Recheck after the network wait, under the commit lock.
fn snapshot(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<std::collections::BTreeMap<String, String>, Error> {
    let mut result = std::collections::BTreeMap::new();
    for action in input["Actions"]
        .as_array()
        .filter(|a| a.len() <= 100)
        .into_iter()
        .flatten()
    {
        if db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_alarm_receipts WHERE account=?1 AND region=?2 AND id=?3)",params![ctx.account,ctx.region,action["Id"].as_str().unwrap_or_default()],|r|r.get::<_,bool>(0))? { continue; }
        if obsolete(db, ctx, action)? {
            continue;
        }
        let group: Option<String>=db.query_row("SELECT group_name FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3 AND remote_cloudwatch=1 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling'",params![ctx.account,ctx.region,action["PolicyARN"].as_str().unwrap_or_default()],|r|r.get(0)).optional()?;
        let Some(group) = group else {
            continue;
        };
        if db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND group_name=?3)",params![ctx.account,ctx.region,group],|r|r.get::<_,bool>(0))? {
            return Err(Error::new("ResourceContention","A target tracking policy update is pending"));
        }
        let mut stmt=db.prepare("SELECT arn,document FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling'")?;
        for row in stmt.query_map(params![ctx.account, ctx.region, group], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (arn, document) = row?;
            result.insert(arn, document);
        }
    }
    Ok(result)
}

fn commit(
    store: &Store,
    ctx: &Context,
    input: &Value,
    expected: Option<&std::collections::BTreeMap<String, String>>,
    alarms: Option<&Value>,
) -> Result<Value, Error> {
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
    if let Some(expected) = expected {
        if &snapshot(&tx, ctx, input)? != expected {
            return Err(Error::new(
                "ResourceContention",
                "Tracking policies changed during alarm lookup",
            ));
        }
    }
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
        let result = if obsolete(&tx, ctx, action)? {
            Ok(())
        } else {
            super::execute_tracking(
                &tx,
                ctx,
                action["PolicyARN"].as_str().expect("ARN"),
                true,
                None,
                Some(&action["Event"]),
                Some(batch),
                alarms,
            )
        };
        match result {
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
