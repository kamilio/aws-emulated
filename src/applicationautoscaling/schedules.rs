use super::*;
use crate::aws_schedule::Schedule;
use chrono::{DateTime, Datelike, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;

fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.chars().count() > 256
        || value.starts_with(' ')
        || value.ends_with(' ')
        || value.chars().any(|c| c.is_control() || ":/|".contains(c))
    {
        return Err(invalid("Invalid ScheduledActionName"));
    }
    Ok(())
}
fn timezone(document: &Value) -> Result<Tz, Error> {
    document.get("Timezone").map_or(Ok(chrono_tz::UTC), |v| {
        v.as_str()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| invalid("Invalid IANA Timezone"))
    })
}
fn at(expression: &str, zone: Tz) -> Result<Option<f64>, Error> {
    if !expression.starts_with("at(") {
        return Ok(None);
    }
    let value = expression
        .strip_prefix("at(")
        .and_then(|v| v.strip_suffix(')'))
        .filter(|v| v.len() == 19)
        .ok_or_else(|| invalid("Invalid at schedule"))?;
    let date = NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S")
        .map_err(|_| invalid("Invalid at schedule"))?;
    if !(1970..=2199).contains(&date.year()) {
        return Err(invalid("Invalid schedule year"));
    }
    let date = zone
        .from_local_datetime(&date)
        .single()
        .ok_or_else(|| invalid("The scheduled local time is ambiguous or does not exist"))?;
    Ok(Some(date.timestamp() as f64))
}
fn next_cron(schedule: &Schedule, zone: Tz, from: f64, inclusive: bool) -> Option<f64> {
    let Schedule::Cron(cron) = schedule else {
        return None;
    };
    let from = DateTime::<Utc>::from_timestamp_millis((from * 1000.0) as i64)?.with_timezone(&zone);
    let mut next = cron.find_next_occurrence(&from, inclusive).ok()?;
    // Croner shifts missing fixed times to the end of a DST gap. Only run
    // actual matches, so a missing local clock time skips that occurrence.
    while next.year() <= 2199 {
        if cron.is_time_matching(&next).ok()? {
            return Some(next.timestamp() as f64);
        }
        next = cron.find_next_occurrence(&next, false).ok()?;
    }
    None
}
fn timestamp(document: &Value, field: &str) -> Result<Option<f64>, Error> {
    document
        .get(field)
        .map(|v| {
            v.as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0 && *v < 7258118400.0)
                .ok_or_else(|| invalid(format!("Invalid {field}")))
        })
        .transpose()
}
fn first(document: &Value, clock: f64) -> Result<Option<f64>, Error> {
    let zone = timezone(document)?;
    let expression = required(document, "Schedule")?;
    let start = timestamp(document, "StartTime")?;
    let end = timestamp(document, "EndTime")?;
    if start.zip(end).is_some_and(|(a, b)| a > b) {
        return Err(invalid("EndTime must be after StartTime"));
    }
    let next = if let Some(at) = at(expression, zone)? {
        if start.is_some() || end.is_some() {
            return Err(invalid(
                "StartTime and EndTime apply only to recurring schedules",
            ));
        }
        if at <= clock {
            return Err(invalid("The at schedule must be in the future"));
        }
        Some(at)
    } else {
        let schedule = Schedule::parse(expression)?;
        let from = start.unwrap_or(clock).max(clock);
        match schedule {
            Schedule::Rate(interval) => Some(match start {
                Some(start) if start >= clock => start,
                Some(start) => start + ((clock - start) / interval).ceil() * interval,
                None => clock + interval,
            }),
            Schedule::Cron(_) => match start {
                Some(start) if start >= clock => Some(start),
                _ => next_cron(&schedule, zone, from, false),
            },
        }
    };
    Ok(next.filter(|v| end.is_none_or(|end| *v <= end)))
}
fn following(document: &Value, due: f64, clock: f64) -> Result<Option<f64>, Error> {
    let expression = required(document, "Schedule")?;
    if expression.starts_with("at(") {
        return Ok(None);
    }
    let schedule = Schedule::parse(expression)?;
    let next = match schedule {
        Schedule::Rate(interval) => {
            Some(due + (((clock - due) / interval).floor() + 1.0) * interval)
        }
        Schedule::Cron(_) => next_cron(&schedule, timezone(document)?, clock, false),
    };
    Ok(next.filter(|v| document["EndTime"].as_f64().is_none_or(|end| *v <= end)))
}

fn latest(document: &Value, due: f64, clock: f64) -> Result<f64, Error> {
    let expression = required(document, "Schedule")?;
    if expression.starts_with("at(") {
        return Ok(due);
    }
    match Schedule::parse(expression)? {
        Schedule::Rate(interval) => Ok(due + ((clock - due) / interval).floor() * interval),
        Schedule::Cron(cron) => {
            let from = DateTime::<Utc>::from_timestamp_millis((clock * 1000.0) as i64)
                .ok_or_else(|| invalid("Invalid schedule clock"))?
                .with_timezone(&timezone(document)?);
            let mut previous = cron.find_previous_occurrence(&from, true).ok();
            while let Some(date) = previous {
                let stamp = date.timestamp() as f64;
                if stamp < due {
                    break;
                }
                if cron.is_time_matching(&date).unwrap_or(false) {
                    return Ok(stamp);
                }
                previous = cron.find_previous_occurrence(&date, false).ok();
            }
            // An explicit StartTime fires even when it is not a cron match.
            Ok(due)
        }
    }
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    scope(input, action != "DescribeScheduledActions")?;
    if input["ServiceNamespace"] == "kafka" {
        return Err(invalid(
            "MSK supports target tracking, not scheduled scaling",
        ));
    }
    if action == "DescribeScheduledActions" {
        let resource = input
            .get("ResourceId")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid ResourceId")))
            .transpose()?;
        if let Some(resource) = resource {
            parts(resource)?;
        }
        if input.get("ScalableDimension").is_some() && resource.is_none() {
            return Err(invalid("ResourceId is required with ScalableDimension"));
        }
        let mut names = Vec::new();
        if let Some(values) = input.get("ScheduledActionNames") {
            for value in values
                .as_array()
                .filter(|v| v.len() <= 50)
                .ok_or_else(|| invalid("ScheduledActionNames must contain at most 50 names"))?
            {
                let value = value
                    .as_str()
                    .ok_or_else(|| invalid("Invalid ScheduledActionName"))?;
                name(value)?;
                names.push(value);
            }
        }
        let mut stmt = db.prepare("SELECT resource,name,document FROM application_scaling_schedules WHERE account=?1 AND region=?2 ORDER BY resource,name")?;
        let mut values = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })? {
            let (id, name, document) = row?;
            if resource.is_none_or(|v| v == id)
                && (names.is_empty() || names.contains(&name.as_str()))
            {
                values.push(serde_json::from_str(&document)?);
            }
        }
        return page(ctx, action, input, "ScheduledActions", values);
    }
    let resource = required(input, "ResourceId")?;
    parts(resource)?;
    let action_name = required(input, "ScheduledActionName")?;
    name(action_name)?;
    load(db, ctx, resource)?;
    let previous: Option<(String,Option<f64>)> = db.query_row("SELECT document,due FROM application_scaling_schedules WHERE account=?1 AND region=?2 AND resource=?3 AND name=?4",params![ctx.account,ctx.region,resource,action_name],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    if action == "DeleteScheduledAction" {
        if previous.is_none() {
            return Err(Error::new(
                "ObjectNotFoundException",
                "Scheduled action does not exist",
            ));
        }
        db.execute("DELETE FROM application_scaling_schedules WHERE account=?1 AND region=?2 AND resource=?3 AND name=?4",params![ctx.account,ctx.region,resource,action_name])?;
        return Ok(json!({}));
    }
    let mut document: Value = match &previous {
        Some((document, _)) => serde_json::from_str(document)?,
        None => {
            json!({"ServiceNamespace":"ecs","ResourceId":resource,"ScalableDimension":DIMENSION,"ScheduledActionName":action_name,"CreationTime":now(),"ScheduledActionARN":format!("arn:{}:autoscaling:{}:{}:scheduledAction:{}:resource/ecs/service/{}/scheduledActionName/{action_name}",ctx.partition(),ctx.region,ctx.account,uuid::Uuid::new_v4(),resource.strip_prefix("service/").expect("resource"))})
        }
    };
    let original = document.clone();
    for field in ["StartTime", "EndTime"] {
        document.as_object_mut().expect("document").remove(field);
    }
    for field in [
        "Schedule",
        "Timezone",
        "StartTime",
        "EndTime",
        "ScalableTargetAction",
    ] {
        if let Some(value) = input.get(field) {
            document[field] = value.clone();
        }
    }
    let change = document["ScalableTargetAction"]
        .as_object()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("ScalableTargetAction must specify MinCapacity or MaxCapacity"))?;
    if change
        .keys()
        .any(|k| !["MinCapacity", "MaxCapacity"].contains(&k.as_str()))
    {
        return Err(invalid("Invalid ScalableTargetAction"));
    }
    for field in change.keys() {
        capacity(&document["ScalableTargetAction"], field)?;
    }
    if document["ScalableTargetAction"]["MinCapacity"]
        .as_u64()
        .zip(document["ScalableTargetAction"]["MaxCapacity"].as_u64())
        .is_some_and(|(min, max)| min > max)
    {
        return Err(invalid("MinCapacity cannot exceed MaxCapacity"));
    }
    // Capacity-only updates preserve the next firing (including a completed one-shot).
    let timing_changed = previous.is_none()
        || ["Schedule", "Timezone", "StartTime", "EndTime"]
            .iter()
            .any(|k| original[k] != document[k]);
    timezone(&document)?;
    let due = if timing_changed {
        first(&document, now())?
    } else {
        previous.expect("previous").1
    };
    db.execute("INSERT INTO application_scaling_schedules(account,region,resource,name,document,due) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,resource,name) DO UPDATE SET document=excluded.document,due=excluded.due",params![ctx.account,ctx.region,resource,action_name,document.to_string(),due])?;
    Ok(json!({}))
}

/// Execute due schedules atomically with ECS desired-count updates and checkpoints.
pub fn tick(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let clock = now();
    let rows = {
        let mut stmt = tx.prepare("SELECT account,region,resource,name,document,due FROM application_scaling_schedules WHERE due<=?1 ORDER BY due,account,region,resource,name")?;
        stmt.query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, f64>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut pending = Vec::with_capacity(rows.len());
    for row in rows {
        let document: Value = serde_json::from_str(&row.4)?;
        pending.push((latest(&document, row.5, clock)?, row, document));
    }
    // Coalesced recurrences still execute chronologically across different actions.
    pending.sort_by(|a, b| a.0.total_cmp(&b.0));
    for (_, (account, region, resource, name, _, due), document) in pending.into_iter().take(100) {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        tx.execute_batch("SAVEPOINT scheduled_capacity")?;
        let result = (|| -> Result<(), Error> {
            let mut target = load(&tx, &ctx, &resource)?;
            if target["SuspendedState"]["ScheduledScalingSuspended"] != true
                && document["EndTime"].as_f64().is_none_or(|end| clock <= end)
            {
                for field in ["MinCapacity", "MaxCapacity"] {
                    if let Some(value) = document["ScalableTargetAction"].get(field) {
                        target[field] = value.clone();
                    }
                }
                let min = capacity(&target, "MinCapacity")?;
                let max = capacity(&target, "MaxCapacity")?;
                let current = if min > max {
                    Err(invalid("Scheduled MinCapacity exceeds MaxCapacity"))
                } else {
                    service(&tx, &ctx, &resource)
                };
                let cause = format!("Scheduled action {name}");
                match current {
                    Err(error) if error.status.is_server_error() => return Err(error),
                    Err(error) => activity(
                        &tx,
                        &ctx,
                        &resource,
                        json!({"Description":cause,"Cause":cause,"StatusCode":"Failed","StatusMessage":error.to_string()}),
                    ).map(|_| ())?,
                    Ok(current) => {
                        let desired = current["desiredCount"].as_u64().expect("capacity");
                        let bounded = desired.clamp(min, max);
                        if desired != bounded {
                            scale(&tx, &ctx, &resource, bounded, &cause)?;
                        }
                        tx.execute("UPDATE application_scaling_targets SET document=?4 WHERE account=?1 AND region=?2 AND resource=?3",params![ctx.account,ctx.region,resource,target.to_string()])?;
                    }
                }
            }
            let next = following(&document, due, clock)?;
            tx.execute("UPDATE application_scaling_schedules SET due=?5 WHERE account=?1 AND region=?2 AND resource=?3 AND name=?4",params![ctx.account,ctx.region,resource,name,next])?;
            Ok(())
        })();
        match result {
            Ok(()) => tx.execute_batch("RELEASE scheduled_capacity")?,
            Err(error) => {
                tx.execute_batch("ROLLBACK TO scheduled_capacity; RELEASE scheduled_capacity")?;
                tracing::warn!(%error,%resource,%name,"Scheduled capacity change will retry");
            }
        }
    }
    predictive::tick(&tx)?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn time(value: &str) -> f64 {
        DateTime::parse_from_rfc3339(value).unwrap().timestamp() as f64
    }
    #[test]
    fn overdue_cron_uses_latest_real_occurrence() {
        for (expression, due, clock, expected) in [
            (
                "cron(30 2 * * ? *)",
                "2026-03-07T07:30:00Z",
                "2026-03-08T08:00:00Z",
                "2026-03-07T07:30:00Z",
            ),
            (
                "cron(30 1 * * ? *)",
                "2026-10-31T05:30:00Z",
                "2026-11-01T07:00:00Z",
                "2026-11-01T05:30:00Z",
            ),
            (
                "cron(0 9 * * ? *)",
                "2026-01-01T14:00:00Z",
                "2026-01-03T15:00:00Z",
                "2026-01-03T14:00:00Z",
            ),
        ] {
            let document = json!({"Schedule":expression,"Timezone":"America/New_York"});
            assert_eq!(
                latest(&document, time(due), time(clock)).unwrap(),
                time(expected),
                "{expression}"
            );
        }
    }
    #[test]
    fn timezones_dst_and_schedule_windows() {
        for (expression, zone, from, expected) in [
            (
                "cron(30 2 * * ? *)",
                "America/New_York",
                "2026-03-08T06:00:00Z",
                "2026-03-09T06:30:00Z",
            ),
            (
                "cron(30 1 * * ? *)",
                "America/New_York",
                "2026-11-01T04:00:00Z",
                "2026-11-01T05:30:00Z",
            ),
            (
                "cron(30 1 * * ? *)",
                "America/New_York",
                "2026-11-01T05:30:00Z",
                "2026-11-02T06:30:00Z",
            ),
            (
                "cron(0 9 * * ? *)",
                "Asia/Kathmandu",
                "2026-01-01T00:00:00Z",
                "2026-01-01T03:15:00Z",
            ),
            (
                "at(2026-07-01T09:00:00)",
                "America/New_York",
                "2026-01-01T00:00:00Z",
                "2026-07-01T13:00:00Z",
            ),
        ] {
            let document = json!({"Schedule":expression,"Timezone":zone});
            assert_eq!(
                first(&document, time(from)).unwrap(),
                Some(time(expected)),
                "{expression} from {from}"
            );
        }
        let clock = time("2026-01-01T00:00:00Z");
        let document =
            json!({"Schedule":"cron(0 1 * * ? *)","StartTime":clock+300.0,"EndTime":clock+7200.0});
        assert_eq!(first(&document, clock).unwrap(), Some(clock + 300.0));
        assert_eq!(
            following(&document, clock + 3600.0, clock + 3600.0).unwrap(),
            None
        );
        let document = json!({"Schedule":"rate(1 hour)","StartTime":clock+300.0});
        assert_eq!(first(&document, clock).unwrap(), Some(clock + 300.0));
        assert_eq!(
            following(&document, clock + 300.0, clock + 7500.0).unwrap(),
            Some(clock + 11100.0)
        );
        for expression in ["at(2026-03-08T02:30:00)", "at(2026-11-01T01:30:00)"] {
            assert!(
                first(
                    &json!({"Schedule":expression,"Timezone":"America/New_York"}),
                    clock
                )
                .is_err()
            );
        }
    }
}
