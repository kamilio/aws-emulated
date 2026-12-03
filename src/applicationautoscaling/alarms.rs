use super::*;

/// Commit scaling effects and replay receipts together, retaining a shared batch
/// baseline when competing policies or lost acknowledgements are retried.
pub fn execute(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    commit(store, ctx, input, None, None)
}

fn commit(
    store: &Store,
    ctx: &Context,
    input: &Value,
    expected: Option<&std::collections::BTreeMap<String, String>>,
    alarms: Option<&Value>,
) -> Result<Value, Error> {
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
    if let Some(expected) = expected {
        if &snapshot(&tx,ctx,input)? != expected {
            return Err(Error::new("ResourceContention","Tracking policies changed during alarm lookup"));
        }
    }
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
            if obsolete(&tx,ctx,action)? { return Ok(()); }
            // Legacy step policies with no local CloudWatch catalog can acquire their
            // destination on the first independent notification. Local history stays local.
            if !local {
                tx.execute("UPDATE application_scaling_policies SET remote_cloudwatch=1 WHERE account=?1 AND region=?2 AND arn=?3 AND remote_cloudwatch=0",params![ctx.account,ctx.region,arn])?;
            }
            policies::execute_policy(&tx, ctx, arn, &action["Event"], batch, true, alarms)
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
    let _admission = if action == "RegisterScalableTarget" { Some(store.application_scaling_roles.lock().await) } else { None };
    let observation=if action=="RegisterScalableTarget" {capacity::registration(store,services,ctx,input).await?} else {None};
    let role = if action == "RegisterScalableTarget" { role::prepare(store, ctx, input, observation.as_ref(), services).await? } else { None };
    let mut response = handle_bound(store, ctx, action, input, services.is_some(), observation.as_ref(), role.as_ref())?;
    if action=="RegisterScalableTarget" && observation.is_some() {
        capacity::deliver(store,services.expect("remote capacity discovery"),ctx,required(input,"ResourceId")?).await?;
    }
    if let Some(token) = response["_AlarmUpdate"].as_str() {
        return update(store,services,ctx,token).await;
    }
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

// Managed actions already in flight must not execute an updated policy revision.
fn obsolete(db: &Connection, ctx: &Context, action: &Value) -> Result<bool, Error> {
    let Some(revision) = action["Event"].get("TrackingRevision") else {
        return Ok(false);
    };
    let revision = revision
        .as_str()
        .ok_or_else(|| invalid("Invalid tracking revision"))?;
    let current:Option<String>=db.query_row("SELECT cloudwatch_revision FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,action["PolicyARN"].as_str().unwrap_or_default()],|r|r.get(0)).optional()?;
    if current.as_deref()!=Some(revision) && db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND policy=?3 AND token=?4)",params![ctx.account,ctx.region,action["PolicyARN"].as_str().unwrap_or_default(),revision],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("ResourceContention","The tracking policy revision is still pending"));
    }
    Ok(current.as_deref() != Some(revision))
}

// Read every tracking policy in the affected resource: safe scale-in requires all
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
        if db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_alarm_receipts WHERE account=?1 AND region=?2 AND id=?3)",params![ctx.account,ctx.region,action["Id"].as_str().unwrap_or_default()],|r|r.get::<_,bool>(0))? { continue; }
        if obsolete(db, ctx, action)? {
            continue;
        }
        let resource: Option<String>=db.query_row("SELECT resource FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3 AND remote_cloudwatch=1 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling'",params![ctx.account,ctx.region,action["PolicyARN"].as_str().unwrap_or_default()],|r|r.get(0)).optional()?;
        let Some(resource) = resource else {
            continue;
        };
        if db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND resource=?3)",params![ctx.account,ctx.region,resource],|r|r.get::<_,bool>(0))? {
            return Err(Error::new("ResourceContention","A target tracking policy update is pending"));
        }
        let mut stmt=db.prepare("SELECT arn,document FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling'")?;
        for row in stmt.query_map(params![ctx.account, ctx.region, resource], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (arn, document) = row?;
            result.insert(arn, document);
        }
    }
    Ok(result)
}


#[cfg(feature = "discovery")]
async fn update(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    token: &str,
) -> Result<Value, Error> {
    let raw: Option<String> = store.lock()?.query_row("SELECT document FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|r.get(0)).optional()?;
    let raw =
        raw.ok_or_else(|| Error::new("ResourceContention", "Policy update is no longer pending"))?;
    let policy: Value = serde_json::from_str(&raw)?;
    let arn = required(&policy, "PolicyARN")?;
    let input = json!({"PolicyARN":arn,"UpdateId":token,"Alarms":policies::tracking::definitions(&policy)?});
    let response = services
        .ok_or_else(|| Error::unsupported("Policy alarms require discovered CloudWatch"))?
        .json(
            ctx,
            "cloudwatch",
            "AwsEmulatedCloudWatch.PutAutoScalingPolicyAlarms",
            &input,
        )
        .await?;
    if !response["Alarms"].is_array() && response.get("Error").is_none() {
        return Err(Error::internal("Invalid CloudWatch policy update response"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let pending: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3)",params![ctx.account,ctx.region,token],|r|r.get(0))?;
    if let Some(error) = response.get("Error") {
        let code = required(error, "Code")?;
        let error = Error::new(
            if code == "InvalidParameterValue" {
                "ValidationException"
            } else {
                code
            },
            required(error, "Message")?,
        );
        if pending {
            tx.execute(
                "DELETE FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3",
                params![ctx.account, ctx.region, token],
            )?;
            tx.commit()?;
        }
        return Err(error);
    }
    if !pending {
        // Another retry can have finalized this exact update while the RPC ran.
        let current: Option<String> = tx.query_row("SELECT document FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?;
        if current.as_deref() == Some(&raw) {
            return Ok(json!({"PolicyARN":arn,"Alarms":response["Alarms"]}));
        }
        return Err(Error::new(
            "ResourceContention",
            "Policy changed during alarm update",
        ));
    }
    tx.execute("INSERT INTO application_scaling_policies(account,region,resource,name,arn,document,remote_cloudwatch,cloudwatch_revision) VALUES(?1,?2,?3,?4,?5,?6,1,?7) ON CONFLICT(account,region,resource,name) DO UPDATE SET document=excluded.document,remote_cloudwatch=1,cloudwatch_revision=excluded.cloudwatch_revision",params![ctx.account,ctx.region,required(&policy,"ResourceId")?,required(&policy,"PolicyName")?,arn,raw,token])?;
    tx.execute(
        "DELETE FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3",
        params![ctx.account, ctx.region, token],
    )?;
    tx.commit()?;
    Ok(json!({"PolicyARN":arn,"Alarms":response["Alarms"]}))
}

#[cfg(feature = "discovery")]
pub async fn updates(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    if services.is_none() {
        return Ok(());
    }
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,token FROM application_scaling_alarm_updates ORDER BY account,region,resource LIMIT 100")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, token) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        update(store, services, &ctx, &token).await?;
    }
    Ok(())
}
