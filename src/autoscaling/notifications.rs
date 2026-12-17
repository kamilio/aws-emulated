//! Local SNS notifications with an atomic scaling-activity outbox. Publishing
//! creates SNS's durable downstream deliveries; no VM or container is involved.
use super::*;
const TYPES: [&str; 5] = [
    "autoscaling:EC2_INSTANCE_LAUNCH",
    "autoscaling:EC2_INSTANCE_LAUNCH_ERROR",
    "autoscaling:EC2_INSTANCE_TERMINATE",
    "autoscaling:EC2_INSTANCE_TERMINATE_ERROR",
    "autoscaling:TEST_NOTIFICATION",
];
fn topic(ctx: &Context, value: &str) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:sns:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if value.len() > 255
        || !value.strip_prefix(&prefix).is_some_and(|name| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        })
    {
        return Err(invalid(
            "TopicARN must identify a standard SNS topic in this account and region",
        ));
    }
    Ok(())
}
fn enqueue(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    topic: &str,
    event: &str,
    activity: &Value,
) -> Result<(), Error> {
    let id = required(activity, "ActivityId")?;
    let description = text(activity, "Description");
    let mut document = json!({"Service":"AWS Auto Scaling","Time":activity.get("EndTime").or_else(||activity.get("StartTime")).cloned().unwrap_or_else(||json!(chrono::Utc::now().to_rfc3339())),"RequestId":id,"ActivityId":id,"Event":event,"AccountId":ctx.account,"AutoScalingGroupName":group["AutoScalingGroupName"],"AutoScalingGroupARN":group["AutoScalingGroupARN"],"Description":description,"Cause":activity["Cause"],"Details":activity["Details"],"StartTime":activity["StartTime"],"EndTime":activity["EndTime"],"StatusCode":activity["StatusCode"],"StatusMessage":activity["StatusMessage"]});
    if let Some(instance) = description
        .split_whitespace()
        .find(|part| part.starts_with("i-"))
    {
        document["EC2InstanceId"] = json!(instance);
    }
    db.execute("INSERT OR IGNORE INTO autoscaling_notification_outbox(id,account,region,topic,document) VALUES(?1,?2,?3,?4,?5)",params![format!("{id}:{event}:{topic}"),ctx.account,ctx.region,topic,document.to_string()])?;
    Ok(())
}
pub(super) fn activity(
    db: &Connection,
    ctx: &Context,
    name: &str,
    activity: &Value,
) -> Result<(), Error> {
    let status = text(activity, "StatusCode");
    if !matches!(status, "Successful" | "Failed" | "Cancelled") {
        return Ok(());
    }
    let description = text(activity, "Description");
    let kind = if description.starts_with("Launching ") {
        "LAUNCH"
    } else if description.starts_with("Terminating ") {
        "TERMINATE"
    } else {
        return Ok(());
    };
    let old:Option<String>=db.query_row("SELECT json_extract(document,'$.StatusCode') FROM autoscaling_activities WHERE id=?1 AND account=?2 AND region=?3",params![required(activity,"ActivityId")?,ctx.account,ctx.region],|r|r.get(0)).optional()?;
    if old.as_deref() == Some(status) {
        return Ok(());
    }
    let event = format!(
        "autoscaling:EC2_INSTANCE_{kind}{}",
        if status == "Successful" { "" } else { "_ERROR" }
    );
    let (group, _) = load(db, ctx, name)?;
    let mut statement=db.prepare("SELECT topic,types FROM autoscaling_notifications WHERE account=?1 AND region=?2 AND group_name=?3 ORDER BY topic")?;
    for row in statement.query_map(params![ctx.account, ctx.region, name], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (topic, types) = row?;
        let types: Vec<String> = serde_json::from_str(&types)?;
        if types.contains(&event) {
            enqueue(db, ctx, &group, &topic, &event, activity)?;
        }
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeAutoScalingNotificationTypes" {
        return Ok(json!({"AutoScalingNotificationTypes":TYPES}));
    }
    if action == "DescribeNotificationConfigurations" {
        boolean(input, "IncludeManagedResources", false)?;
        let names = members(input, "AutoScalingGroupNames");
        if names.len() > 50
            || names
                .iter()
                .any(|v| !v.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 255))
        {
            return Err(invalid("Invalid AutoScalingGroupNames"));
        }
        let mut statement=db.prepare("SELECT group_name,topic,types FROM autoscaling_notifications WHERE account=?1 AND region=?2 ORDER BY group_name,topic")?;
        let mut rows = vec![];
        for row in statement.query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })? {
            let (name, topic, types) = row?;
            if !names.is_empty() && !names.iter().any(|v| v == &name) {
                continue;
            }
            for notification in serde_json::from_str::<Vec<String>>(&types)? {
                rows.push(json!({"AutoScalingGroupName":name,"TopicARN":topic,"NotificationType":notification}));
            }
        }
        return paginate(ctx, action, input, "NotificationConfigurations", rows);
    }
    let name = required(input, "AutoScalingGroupName")?;
    let (group, internal) = load(db, ctx, name)?;
    if internal["deleting"] == true {
        return Err(invalid("Auto Scaling group is being deleted"));
    }
    let target = required(input, "TopicARN")?;
    topic(ctx, target)?;
    if action == "DeleteNotificationConfiguration" {
        db.execute("DELETE FROM autoscaling_notifications WHERE account=?1 AND region=?2 AND group_name=?3 AND topic=?4",params![ctx.account,ctx.region,name,target])?;
        return Ok(json!({}));
    }
    let types = members(input, "NotificationTypes");
    if types.is_empty()
        || types.len() > TYPES.len()
        || types
            .iter()
            .any(|v| !v.as_str().is_some_and(|v| TYPES.contains(&v)))
    {
        return Err(invalid("Invalid NotificationTypes"));
    }
    let types = types
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect::<BTreeSet<_>>();
    db.execute("INSERT INTO autoscaling_notifications(account,region,group_name,topic,types) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,group_name,topic) DO UPDATE SET types=excluded.types",params![ctx.account,ctx.region,name,target,serde_json::to_string(&types)?])?;
    enqueue(
        db,
        ctx,
        &group,
        target,
        "autoscaling:TEST_NOTIFICATION",
        &json!({"ActivityId":uuid::Uuid::new_v4().to_string(),"Description":"Auto Scaling notification configuration test","Cause":"PutNotificationConfiguration","StartTime":chrono::Utc::now().to_rfc3339(),"StatusCode":"Successful","Details":"{}"}),
    )?;
    Ok(json!({}))
}
pub(super) fn deliver(app: &App) -> Result<(), Error> {
    let clock = chrono::Utc::now().timestamp_millis();
    let ready = {
        let db = app.store.lock()?;
        let mut statement=db.prepare("SELECT id FROM autoscaling_notification_outbox WHERE available<=?1 ORDER BY available,id LIMIT 20")?;
        statement
            .query_map([clock], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for id in ready {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let row:Option<(String,String,String,String,i64)>=tx.query_row("SELECT account,region,topic,document,attempts FROM autoscaling_notification_outbox WHERE id=?1 AND available<=?2",params![id,clock],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
        let Some((account, region, topic, raw, attempts)) = row else {
            continue;
        };
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let document: Value = serde_json::from_str(&raw)?;
        tx.execute_batch("SAVEPOINT scaling_notification")?;
        match aws_mock::autoscaling_lifecycle::notification(&tx, &ctx, &topic, &document) {
            Ok(()) => {
                tx.execute(
                    "DELETE FROM autoscaling_notification_outbox WHERE id=?1",
                    [&id],
                )?;
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO scaling_notification")?;
                let attempts = attempts.saturating_add(1);
                let delay = (1i64 << attempts.min(6)).min(60) * 1000;
                tx.execute("UPDATE autoscaling_notification_outbox SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",params![id,attempts,clock+delay,format!("{}: {}",error.code,error.message)])?;
            }
        }
        tx.execute_batch("RELEASE scaling_notification")?;
        tx.commit()?;
    }
    Ok(())
}
