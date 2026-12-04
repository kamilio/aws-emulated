use super::*;

pub(super) fn group<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let prefix = format!(
        "arn:{}:logs:{}:{}:log-group:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    arn.strip_prefix(&prefix)
        .map(|name| name.strip_suffix(":*").unwrap_or(name))
        .filter(|name| {
            (1..=512).contains(&name.len())
                && !name.starts_with("aws/")
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_/#".contains(&b))
        })
        .ok_or_else(|| {
            Error::new(
                "InvalidCloudWatchLogsLogGroupArnException",
                "The log group must belong to the trail account, partition and home region",
            )
        })
}

pub(super) fn role(ctx: &Context, arn: &str) -> Result<(), Error> {
    let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if !arn.strip_prefix(&prefix).is_some_and(|name| {
        !name.is_empty()
            && !name.ends_with('/')
            && name
                .bytes()
                .all(|b| b.is_ascii_graphic() && b != b'*' && b != b':')
    }) {
        return Err(Error::new(
            "InvalidCloudWatchLogsRoleArnException",
            "The role must belong to the trail account and partition",
        ));
    }
    Ok(())
}

// Bind once, including for trails saved before Logs delivery was implemented.
// Disabling or changing the destination does not silently move its owner.
pub(super) fn bind(db: &Connection, id: &str, trail: &Value) -> Result<(), Error> {
    if trail["CloudWatchLogsLogGroupArn"].is_string() {
        let local = cfg!(feature = "logs")
            && db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='logs_groups')",
                [],
                |r| r.get::<_, bool>(0),
            )?;
        db.execute(
            "UPDATE cloudtrail_trails SET logs_owner=?2 WHERE id=?1 AND logs_owner IS NULL",
            params![id, if local { "local" } else { "remote" }],
        )?;
    }
    Ok(())
}

pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    id: &str,
    trail: &Value,
    event: &Value,
    timestamp: i64,
) -> Result<(), Error> {
    let Some(arn) = trail["CloudWatchLogsLogGroupArn"].as_str() else {
        return Ok(());
    };
    bind(db, id, trail)?;
    let owner: String = db.query_row(
        "SELECT logs_owner FROM cloudtrail_trails WHERE id=?1",
        [id],
        |r| r.get(0),
    )?;
    db.execute("INSERT INTO cloudtrail_log_deliveries(trail,account,region,group_arn,owner,stream,timestamp,message) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![id,ctx.account,ctx.region,arn,owner,format!("{}_CloudTrail_{}", ctx.account, event["awsRegion"].as_str().expect("event region")),timestamp,event.to_string()])?;
    Ok(())
}

struct Delivery {
    id: i64,
    trail: String,
    ctx: Context,
    arn: String,
    owner: String,
    stream: String,
    event: Value,
    attempts: u32,
}

/// Deliver audit events independently of S3. Run one worker per store.
/// Lost destination acknowledgements can replay the same event IDs.
pub async fn deliver(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement = db.prepare("SELECT id,trail,account,region,group_arn,owner,stream,timestamp,message,attempts FROM cloudtrail_log_deliveries WHERE retry_at<=?1 ORDER BY retry_at,id LIMIT 100")?;
        statement
            .query_map([now()], |r| {
                Ok(Delivery {
                    id: r.get(0)?,
                    trail: r.get(1)?,
                    ctx: context(&r.get::<_, String>(2)?, &r.get::<_, String>(3)?),
                    arn: r.get(4)?,
                    owner: r.get(5)?,
                    stream: r.get(6)?,
                    event: json!({"timestamp":r.get::<_,i64>(7)?,"message":r.get::<_,String>(8)?}),
                    attempts: r.get(9)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    for row in rows {
        let result: Result<(), Error> = async {
            let group = group(&row.ctx, &row.arn)?;
            // Explicit groups are never created by CloudTrail. Recreate only streams.
            // Stream preparation uses the internal transport so auditing the delivery
            // infrastructure cannot recursively create more delivery work.
            for (action, input) in [
                ("CreateLogStream", json!({"logGroupName":group,"logStreamName":row.stream})),
                ("PutLogEvents", json!({"logGroupName":group,"logStreamName":row.stream,"logEvents":[row.event]})),
            ] {
                let response = if row.owner == "local" {
                    #[cfg(feature = "logs")]
                    { crate::logs::handle_discovered(store, services, &row.ctx, action, &input).await }
                    #[cfg(not(feature = "logs"))]
                    { Err(Error::new("ServiceDisabled", "The trail requires its saved local Logs owner")) }
                } else {
                    services.ok_or_else(|| Error::new("ServiceDisabled", "Logs discovery is unavailable"))?
                        .json(&row.ctx, "logs", &format!("{}.{action}", if action == "CreateLogStream" { "AwsEmulatedLogs" } else { "Logs_20140328" }), &input).await
                };
                match response {
                    Err(error) if action == "CreateLogStream" && error.code == "ResourceAlreadyExistsException" => {},
                    Err(error) => return Err(error),
                    Ok(value) if value.get("rejectedLogEventsInfo").is_some() => {
                        // Do not report a successful delivery for an event Logs rejected.
                        // Keep the immutable event for retry; S3 delivery is independent.
                        return Err(Error::new("InvalidParameterException", format!("CloudWatch Logs rejected the audit event: {}", value["rejectedLogEventsInfo"])));
                    }
                    Ok(_) => {},
                }
            }
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            if tx.execute("DELETE FROM cloudtrail_log_deliveries WHERE id=?1", [row.id])? > 0 {
                tx.execute("UPDATE cloudtrail_trails SET status=json_set(status,'$.LatestCloudWatchLogsDeliveryTime',?2,'$.LatestCloudWatchLogsDeliveryError','') WHERE id=?1", params![row.trail,now()])?;
            }
            tx.commit()?;
            Ok(())
        }.await;
        match result {
            Ok(()) => count += 1,
            Err(error) => {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                if tx.execute("UPDATE cloudtrail_log_deliveries SET attempts=attempts+1,retry_at=?2 WHERE id=?1", params![row.id,now()+(1_u64<<row.attempts.min(6)).min(60) as f64])? > 0 {
                    tx.execute("UPDATE cloudtrail_trails SET status=json_set(status,'$.LatestCloudWatchLogsDeliveryError',?2) WHERE id=?1", params![row.trail,format!("{}: {}",error.code,error.message)])?;
                }
                tx.commit()?;
            }
        }
    }
    Ok(count)
}
