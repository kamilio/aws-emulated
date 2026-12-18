use super::*;
use crate::aws_schedule::Schedule;
use chrono::{DateTime, SecondsFormat, Utc};

pub(super) fn update(
    db: &Connection,
    ctx: &Context,
    rule: &Value,
    previous: Option<&Value>,
) -> Result<(), Error> {
    let bus = required(rule, "EventBusName")?;
    let name = required(rule, "Name")?;
    if rule.get("ScheduleExpression").is_none() || rule["State"] == "DISABLED" {
        db.execute("DELETE FROM eventbridge_schedules WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4", params![ctx.account, ctx.region, bus, name])?;
    } else if !previous.is_some_and(|v| {
        v["ScheduleExpression"] == rule["ScheduleExpression"] && v["State"] != "DISABLED"
    }) {
        let due = Schedule::parse(required(rule, "ScheduleExpression")?)?.next(now());
        db.execute("INSERT INTO eventbridge_schedules(account,region,bus,rule,due) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,bus,rule) DO UPDATE SET due=excluded.due",params![ctx.account,ctx.region,bus,name,due])?;
    }
    Ok(())
}

pub(super) fn tick(db: &Connection, clock: f64) -> Result<(), Error> {
    #[cfg(feature = "acm")]
    crate::acm::expiry::tick(db, clock as i64)?;
    let rows = {
        let mut stmt = db.prepare("SELECT s.account,s.region,s.bus,r.document,s.due FROM eventbridge_schedules s JOIN eventbridge_rules r ON r.account=s.account AND r.region=s.region AND r.bus=s.bus AND r.name=s.rule WHERE s.due<=?1 ORDER BY s.due,s.account,s.region,s.rule LIMIT 100")?;
        stmt.query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, f64>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, bus, document, due) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let rule: Value = serde_json::from_str(&document)?;
        let schedule = Schedule::parse(required(&rule, "ScheduleExpression")?)?;
        let stamp = DateTime::<Utc>::from_timestamp_millis((due * 1000.0) as i64)
            .ok_or_else(|| invalid("Invalid schedule checkpoint"))?;
        let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":"Scheduled Event","source":"aws.events","account":ctx.account,"region":ctx.region,"time":stamp.to_rfc3339_opts(SecondsFormat::Secs,true),"resources":[rule["Arn"]],"detail":{}});
        targets::enqueue(db, &ctx, &bus, &rule, &event, false, 0, #[cfg(feature="logs")] None)?;
        // Coalesce downtime into one overdue firing, retaining rate alignment.
        let next = match schedule {
            Schedule::Rate(interval) => Some(
                due + ((clock - due) / interval)
                    .floor()
                    .mul_add(interval, interval),
            ),
            Schedule::Cron(_) => schedule.next(clock),
        };
        db.execute("UPDATE eventbridge_schedules SET due=?5 WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4", params![ctx.account,ctx.region,bus,required(&rule,"Name")?,next])?;
    }
    Ok(())
}
