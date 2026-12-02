use super::*;

fn scoped(ctx: &Context, arn: &str) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:autoscaling:{}:{}:scalingPolicy:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !arn.starts_with(&prefix)
        || super::scaling_policy::resource(arn).is_none()
    {
        return Err(invalid("Invalid scoped Auto Scaling policy ARN"));
    }
    Ok(())
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "GetAutoScalingTrackingAlarms" {
        let policies = input["PolicyARNs"]
            .as_array()
            .filter(|a| a.len() <= 5000)
            .ok_or_else(|| invalid("Invalid tracking policy list"))?;
        let mut result = json!({});
        for policy in policies {
            let arn = policy
                .as_str()
                .ok_or_else(|| invalid("Invalid tracking policy ARN"))?;
            scoped(ctx, arn)?;
            let mut stmt=tx.prepare("SELECT m.direction,a.document FROM cloudwatch_remote_tracking_alarms m JOIN cloudwatch_alarms a ON a.account=m.account AND a.region=m.region AND a.name=m.name WHERE m.account=?1 AND m.region=?2 AND m.policy=?3")?;
            result[arn] = json!({});
            for row in stmt.query_map(params![ctx.account, ctx.region, arn], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })? {
                let (direction, raw) = row?;
                result[arn][direction] = serde_json::from_str(&raw)?;
            }
        }
        return Ok(json!({"Policies":result}));
    }
    if action != "PutAutoScalingPolicyAlarms" {
        return Err(Error::unsupported("CloudWatch tracking operation"));
    }
    let arn = required(input, "PolicyARN")?;
    scoped(ctx, arn)?;
    let token = required(input, "UpdateId")?;
    uuid::Uuid::parse_str(token).map_err(|_| invalid("Invalid policy update ID"))?;
    let raw = input.to_string();
    let saved: Option<(String,String)>=tx.query_row("SELECT document,result FROM cloudwatch_tracking_updates WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((document, result)) = saved {
        if document != raw {
            return Err(invalid(
                "Policy update ID was already used with different data",
            ));
        }
        return Ok(serde_json::from_str(&result)?);
    }
    tx.execute_batch("SAVEPOINT tracking_alarms")?;
    let result = match put(&tx, ctx, arn, input) {
        Ok(alarms) => json!({"Alarms":alarms}),
        Err(error)
            if matches!(
                error.code.as_str(),
                "ValidationError"
                    | "InvalidParameterValue"
                    | "NotImplemented"
                    | "ResourceContention"
            ) =>
        {
            tx.execute_batch("ROLLBACK TO tracking_alarms")?;
            json!({"Error":{"Code":error.code,"Message":error.message}})
        }
        Err(error) => return Err(error),
    };
    tx.execute_batch("RELEASE tracking_alarms")?;
    tx.execute("INSERT INTO cloudwatch_tracking_updates(account,region,token,document,result) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,token,raw,result.to_string()])?;
    tx.commit()?;
    Ok(result)
}

fn put(db: &Connection, ctx: &Context, arn: &str, input: &Value) -> Result<Value, Error> {
    if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_deleted_scaling_policies WHERE account=?1 AND region=?2 AND policy=?3)",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("ResourceContention","The scaling policy was deleted"));
    }
    let column = if super::scaling_policy::resource(arn).expect("scoped ARN").0 { "remote_applicationautoscaling" } else { "remote_autoscaling" };
    let desired = input["Alarms"]
        .as_array()
        .filter(|a| a.len() <= 2)
        .ok_or_else(|| invalid("Invalid managed alarms"))?;
    let mut directions = HashSet::new();
    let mut alarm_names = HashSet::new();
    for entry in desired {
        let direction = required(entry, "Direction")?;
        let alarm = &entry["Alarm"];
        if !["High", "Low"].contains(&direction)
            || !directions.insert(direction)
            || alarm["AlarmActions"] != json!([arn])
            || alarm.get("OKActions").is_some()
            || alarm.get("InsufficientDataActions").is_some()
        {
            return Err(invalid("Invalid managed alarm ownership"));
        }
        let name = required(alarm, "AlarmName")?;
        if !alarm_names.insert(name) {
            return Err(invalid("Managed alarm names must be distinct"));
        }
        let collision:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_alarms a WHERE a.account=?1 AND a.region=?2 AND a.name=?3 AND NOT EXISTS(SELECT 1 FROM cloudwatch_remote_tracking_alarms m WHERE m.account=a.account AND m.region=a.region AND m.name=a.name AND m.policy=?4))",params![ctx.account,ctx.region,name,arn],|r|r.get(0))?;
        if collision {
            return Err(invalid(
                "A user alarm already uses the target tracking alarm name",
            ));
        }
    }
    let owned = {
        let mut stmt=db.prepare("SELECT name FROM cloudwatch_remote_tracking_alarms WHERE account=?1 AND region=?2 AND policy=?3")?;
        stmt.query_map(params![ctx.account, ctx.region, arn], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for name in owned {
        if !desired
            .iter()
            .any(|entry| entry["Alarm"]["AlarmName"] == name)
        {
            super::handle(db, ctx, "DeleteAlarms", &json!({"AlarmNames":[name]}))?;
        }
    }
    let mut result = Vec::new();
    for entry in desired {
        let alarm = &entry["Alarm"];
        let name = required(alarm, "AlarmName")?;
        put_bound(db, ctx, alarm, true)?;
        // Explicit remote ownership survives adding local Auto Scaling later.
        db.execute(&format!("UPDATE cloudwatch_alarms SET {column}=1 WHERE account=?1 AND region=?2 AND name=?3"),params![ctx.account,ctx.region,name])?;
        db.execute("INSERT INTO cloudwatch_remote_tracking_alarms(account,region,name,policy,direction,revision) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,name) DO UPDATE SET policy=excluded.policy,direction=excluded.direction,revision=excluded.revision",params![ctx.account,ctx.region,name,arn,required(entry,"Direction")?,required(input,"UpdateId")?])?;
        result.push(json!({"AlarmName":name,"AlarmARN":load(db,ctx,name)?["AlarmArn"]}));
    }
    db.execute(&format!("DELETE FROM cloudwatch_alarm_actions WHERE {column}=1 AND account=?1 AND region=?2 AND target=?3"),params![ctx.account,ctx.region,arn])?;
    Ok(json!(result))
}

pub(super) fn remove(db: &Connection, ctx: &Context, arn: &str) -> Result<(), Error> {
    db.execute("INSERT OR IGNORE INTO cloudwatch_deleted_scaling_policies(account,region,policy) VALUES(?1,?2,?3)",params![ctx.account,ctx.region,arn])?;
    let names = {
        let mut stmt=db.prepare("SELECT name FROM cloudwatch_remote_tracking_alarms WHERE account=?1 AND region=?2 AND policy=?3")?;
        stmt.query_map(params![ctx.account, ctx.region, arn], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for name in names {
        super::handle(db, ctx, "DeleteAlarms", &json!({"AlarmNames":[name]}))?;
    }
    Ok(())
}
