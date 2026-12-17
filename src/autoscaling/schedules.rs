use super::*;
use chrono::{DateTime, Datelike, SecondsFormat, Utc};
use chrono_tz::Tz;
use croner::{
    Cron,
    parser::{CronParser, Seconds, Year},
};

fn stamp(value: &str) -> Result<i64, Error> {
    DateTime::parse_from_rfc3339(value)
        .map(|v| v.timestamp())
        .map_err(|_| invalid("Invalid scheduled action timestamp"))
}
fn date(value: i64) -> String {
    DateTime::<Utc>::from_timestamp(value, 0)
        .expect("schedule timestamp")
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}
fn cron(document: &Value) -> Result<Option<(Cron, Tz)>, Error> {
    let zone = document["TimeZone"]
        .as_str()
        .unwrap_or("UTC")
        .parse::<Tz>()
        .map_err(|_| invalid("Invalid IANA TimeZone"))?;
    let Some(expression) = document["Recurrence"].as_str() else {
        return Ok(None);
    };
    let fields = expression.split_whitespace().collect::<Vec<_>>();
    if expression.len() > 255 || fields.len() != 5 {
        return Err(invalid("Recurrence requires five crontab fields"));
    }
    for (index, field) in fields.iter().enumerate() {
        let atom = match index {
            3 => r"(?:\d+|JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)",
            4 => r"(?:\d+|SUN|MON|TUE|WED|THU|FRI|SAT)",
            _ => r"\d+",
        };
        let term = format!(r"(?:\*|{atom}(?:-{atom})?)(?:/\d+)?");
        if !regex::Regex::new(&format!(r"^(?:{term})(?:,{term})*$"))
            .expect("cron grammar")
            .is_match(&field.to_ascii_uppercase())
        {
            return Err(invalid("Invalid Recurrence"));
        }
    }
    let cron = CronParser::builder()
        .seconds(Seconds::Disallowed)
        .year(Year::Disallowed)
        .build()
        .parse(expression)
        .map_err(|_| invalid("Invalid Recurrence"))?;
    Ok(Some((cron, zone)))
}
fn next(schedule: &(Cron, Tz), clock: i64) -> Option<i64> {
    let (cron, zone) = schedule;
    let from = DateTime::<Utc>::from_timestamp(clock, 0)?.with_timezone(zone);
    let mut value = cron.find_next_occurrence(&from, false).ok()?;
    while value.year() <= 2199 {
        // Missing local times during a DST jump do not run at the end of the gap.
        if cron.is_time_matching(&value).ok()? {
            return Some(value.timestamp());
        }
        value = cron.find_next_occurrence(&value, false).ok()?;
    }
    None
}
fn remove(db: &Connection, ctx: &Context, group: &str, name: &str) -> Result<(), Error> {
    db.execute("DELETE FROM autoscaling_schedules WHERE account=?1 AND region=?2 AND group_name=?3 AND name=?4", params![ctx.account, ctx.region, group, name])?;
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if matches!(
        action,
        "BatchPutScheduledUpdateGroupAction" | "BatchDeleteScheduledAction"
    ) {
        return batch(db, ctx, action, input);
    }
    if action == "DescribeScheduledActions" {
        let names = strings(input, "ScheduledActionNames");
        if names.len() > 50 {
            return Err(invalid("At most 50 scheduled action names are allowed"));
        }
        let start = input["StartTime"].as_str().map(stamp).transpose()?;
        let end = input["EndTime"].as_str().map(stamp).transpose()?;
        if start.zip(end).is_some_and(|(a, b)| a > b) {
            return Err(invalid("EndTime precedes StartTime"));
        }
        let mut stmt = db.prepare("SELECT group_name,name,document,due FROM autoscaling_schedules WHERE account=?1 AND region=?2 ORDER BY due,group_name,name")?;
        let mut rows = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
            ))
        })? {
            let (group, name, raw, due) = row?;
            let doc: Value = serde_json::from_str(&raw)?;
            if input["AutoScalingGroupName"]
                .as_str()
                .is_none_or(|v| v == group)
                && (names.is_empty() || names.contains(&name))
                && start.is_none_or(|v| due.is_some_and(|d| d >= v))
                && end.is_none_or(|v| due.is_some_and(|d| d <= v))
            {
                rows.push(doc);
            }
        }
        return paginate(ctx, action, input, "ScheduledUpdateGroupActions", rows);
    }
    let group = required(input, "AutoScalingGroupName")?;
    let name = required(input, "ScheduledActionName")?;
    if name.chars().count() > 255 || name.chars().any(char::is_control) {
        return Err(invalid("Invalid ScheduledActionName"));
    }
    let (_, internal) = load(db, ctx, group)?;
    if internal["deleting"] == true {
        return Err(Error::new(
            "ResourceContention",
            "Group deletion is in progress",
        ));
    }
    let previous: Option<String> = db.query_row("SELECT document FROM autoscaling_schedules WHERE account=?1 AND region=?2 AND group_name=?3 AND name=?4",params![ctx.account,ctx.region,group,name],|r|r.get(0)).optional()?;
    if action == "DeleteScheduledAction" {
        if previous.is_none() {
            return Err(invalid("Scheduled action not found"));
        }
        remove(db, ctx, group, name)?;
        return Ok(json!({}));
    }
    let arn = match previous {
        Some(raw) => serde_json::from_str::<Value>(&raw)?["ScheduledActionARN"].clone(),
        None => {
            let count: i64 = db.query_row("SELECT count(*) FROM autoscaling_schedules WHERE account=?1 AND region=?2 AND group_name=?3",params![ctx.account,ctx.region,group],|r|r.get(0))?;
            if count >= 125 {
                return Err(Error::new(
                    "LimitExceeded",
                    "At most 125 schedules per group",
                ));
            }
            json!(format!(
                "arn:{}:autoscaling:{}:{}:scheduledAction:{}:autoScalingGroupName/{group}:scheduledActionName/{name}",
                ctx.partition(),
                ctx.region,
                ctx.account,
                uuid::Uuid::new_v4()
            ))
        }
    };
    let mut doc =
        json!({"AutoScalingGroupName":group,"ScheduledActionName":name,"ScheduledActionARN":arn});
    for field in ["MinSize", "MaxSize", "DesiredCapacity"] {
        if input.get(field).is_some() {
            doc[field] = json!(integer(input, field, 0, 0)?);
        }
    }
    if ["MinSize", "MaxSize", "DesiredCapacity"]
        .iter()
        .all(|f| doc.get(*f).is_none())
    {
        return Err(invalid("Specify MinSize, MaxSize or DesiredCapacity"));
    }
    if doc["MinSize"]
        .as_i64()
        .zip(doc["MaxSize"].as_i64())
        .is_some_and(|(a, b)| a > b)
        || doc["DesiredCapacity"].as_i64().is_some_and(|v| {
            doc["MinSize"].as_i64().is_some_and(|m| v < m)
                || doc["MaxSize"].as_i64().is_some_and(|m| v > m)
        })
    {
        return Err(invalid("Invalid scheduled capacity bounds"));
    }
    for field in ["Recurrence", "TimeZone"] {
        if let Some(value) = input.get(field) {
            doc[field] = value.clone();
        }
    }
    let schedule = cron(&doc)?;
    let clock = Utc::now().timestamp();
    let start = input["StartTime"].as_str().map(stamp).transpose()?;
    let legacy = input["Time"].as_str().map(stamp).transpose()?;
    if start.zip(legacy).is_some_and(|(a, b)| a != b) {
        return Err(invalid("Time and StartTime disagree"));
    }
    let start = start.or(legacy);
    let end = input["EndTime"].as_str().map(stamp).transpose()?;
    if start.is_some_and(|v| v < clock) {
        return Err(invalid("StartTime is in the past"));
    }
    if start.zip(end).is_some_and(|(a, b)| a >= b) {
        return Err(invalid("EndTime must follow StartTime"));
    }
    if let Some(start) = start {
        let duplicate: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM autoscaling_schedules WHERE account=?1 AND region=?2 AND group_name=?3 AND name<>?4 AND due=?5)",
            params![ctx.account, ctx.region, group, name, start], |r| r.get(0),
        )?;
        if duplicate {
            return Err(Error::new(
                "AlreadyExists",
                "A scheduled action with this start time already exists",
            ));
        }
    }
    let due = start.or_else(|| schedule.as_ref().and_then(|s| next(s, clock)));
    if let Some(due) = due {
        doc["StartTime"] = json!(date(due));
        doc["Time"] = json!(date(due));
    }
    if let Some(end) = end {
        doc["EndTime"] = json!(date(end));
    }
    db.execute("INSERT INTO autoscaling_schedules(account,region,group_name,name,document,due) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,group_name,name) DO UPDATE SET document=excluded.document,due=excluded.due",params![ctx.account,ctx.region,group,name,doc.to_string(),due])?;
    Ok(json!({}))
}

fn batch(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let deleting = action == "BatchDeleteScheduledAction";
    let mut entries = if deleting {
        strings(input, "ScheduledActionNames")
            .into_iter()
            .map(|name| json!({"ScheduledActionName":name}))
            .collect::<Vec<_>>()
    } else {
        members(input, "ScheduledUpdateGroupActions")
    };
    if entries.is_empty() || entries.len() > 50 {
        return Err(invalid("A batch must contain 1 to 50 scheduled actions"));
    }
    let group = required(input, "AutoScalingGroupName")?;
    let (_, internal) = load(db, ctx, group)?;
    if internal["deleting"] == true {
        return Err(Error::new(
            "ResourceContention",
            "Group deletion is in progress",
        ));
    }
    let single = if deleting {
        "DeleteScheduledAction"
    } else {
        "PutScheduledUpdateGroupAction"
    };
    let mut failed = Vec::new();
    for entry in &mut entries {
        let fields = entry
            .as_object_mut()
            .ok_or_else(|| invalid("Expected a scheduled action object"))?;
        fields.insert("AutoScalingGroupName".into(), json!(group));
        if let Err(error) = handle(db, ctx, single, entry) {
            failed.push(json!({"ScheduledActionName":entry["ScheduledActionName"],"ErrorCode":error.code,"ErrorMessage":error.message}));
        }
    }
    Ok(
        json!({if deleting {"FailedScheduledActions"} else {"FailedScheduledUpdateGroupActions"}:failed}),
    )
}

pub(super) fn tick(db: &Connection, endpoint: &str, clock: i64) -> Result<(), Error> {
    let rows = {
        let mut stmt = db.prepare("SELECT account,region,group_name,name,document,due FROM autoscaling_schedules WHERE due<=?1 OR unixepoch(json_extract(document,'$.EndTime'))<?1")?;
        stmt.query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<i64>>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut pending = Vec::new();
    for (account, region, group, name, raw, due) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        };
        let doc: Value = serde_json::from_str(&raw)?;
        let end = doc["EndTime"].as_str().map(stamp).transpose()?;
        let Some(due) = due.filter(|v| *v <= clock && end.is_none_or(|e| *v <= e)) else {
            remove(db, &ctx, &group, &name)?;
            continue;
        };
        let schedule = cron(&doc)?;
        let mut latest = due;
        if let Some((cron, zone)) = &schedule {
            let from = DateTime::<Utc>::from_timestamp(end.unwrap_or(clock).min(clock), 0)
                .expect("clock")
                .with_timezone(zone);
            let mut previous = cron.find_previous_occurrence(&from, true).ok();
            while let Some(value) = previous {
                if value.timestamp() < due {
                    break;
                }
                if cron.is_time_matching(&value).unwrap_or(false) {
                    latest = value.timestamp();
                    break;
                }
                previous = cron.find_previous_occurrence(&value, false).ok();
            }
        }
        let following = schedule
            .as_ref()
            .and_then(|s| next(s, clock))
            .filter(|v| end.is_none_or(|e| *v <= e));
        pending.push((latest, ctx, group, name, doc, following));
    }
    pending.sort_by(|a, b| {
        (a.0, &a.1.account, &a.1.region, &a.2, &a.3).cmp(&(
            b.0,
            &b.1.account,
            &b.1.region,
            &b.2,
            &b.3,
        ))
    });
    for (at, ctx, name, action, mut doc, following) in pending {
        let (mut group, mut internal) = load(db, &ctx, &name)?;
        if internal["deleting"] == true {
            remove(db, &ctx, &name, &action)?;
            continue;
        }
        let suspended = group["SuspendedProcesses"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| v["ProcessName"] == "ScheduledActions");
        if !suspended {
            let min = doc["MinSize"]
                .as_i64()
                .unwrap_or(group["MinSize"].as_i64().expect("min"));
            let max = doc["MaxSize"]
                .as_i64()
                .unwrap_or(group["MaxSize"].as_i64().expect("max"))
                .max(min);
            let desired = doc["DesiredCapacity"]
                .as_i64()
                .unwrap_or(group["DesiredCapacity"].as_i64().expect("desired"))
                .clamp(min, max);
            group["MinSize"] = json!(min);
            group["MaxSize"] = json!(max);
            if group["DesiredCapacity"] != desired {
                internal
                    .as_object_mut()
                    .expect("internal")
                    .remove("stepLaunches");
                internal
                    .as_object_mut()
                    .expect("internal")
                    .remove("stepDecision");
            }
            group["DesiredCapacity"] = json!(desired);
            internal["nextAttempt"] = json!(0);
            save(db, &ctx, &group, &internal)?;
        }
        let id = uuid::Uuid::new_v4().to_string();
        let activity = json!({"ActivityId":id,"AutoScalingGroupName":name,"Description":format!("Scheduled action {action}"),"Cause":format!("Scheduled action {action} at {}",date(at)),"StartTime":date(at),"EndTime":date(clock),"StatusCode":if suspended{"Cancelled"}else{"Successful"},"StatusMessage":if suspended{"ScheduledActions is suspended"}else{"Scheduled capacity applied"},"Progress":100,"Details":"{}"});
        db.execute("INSERT INTO autoscaling_activities(id,account,region,group_name,document) VALUES(?1,?2,?3,?4,?5)",params![id,ctx.account,ctx.region,name,activity.to_string()])?;
        if let Some(next) = following {
            doc["StartTime"] = json!(date(next));
            doc["Time"] = json!(date(next));
            db.execute("UPDATE autoscaling_schedules SET document=?5,due=?6 WHERE account=?1 AND region=?2 AND group_name=?3 AND name=?4",params![ctx.account,ctx.region,name,action,doc.to_string(),next])?;
        } else {
            remove(db, &ctx, &name, &action)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_cron_handles_dst_gaps_and_standard_day_or_semantics() {
        let schedule = cron(&json!({"Recurrence":"30 2 * * *","TimeZone":"America/New_York"}))
            .unwrap()
            .unwrap();
        assert_eq!(
            date(next(&schedule, stamp("2026-03-08T00:00:00Z").unwrap()).unwrap()),
            "2026-03-09T06:30:00Z"
        );
        let schedule = cron(&json!({"Recurrence":"0 9 1 * MON","TimeZone":"Asia/Tokyo"}))
            .unwrap()
            .unwrap();
        assert_eq!(
            date(next(&schedule, stamp("2026-11-02T01:00:00Z").unwrap()).unwrap()),
            "2026-11-09T00:00:00Z"
        );
        assert!(cron(&json!({"Recurrence":"0 0 L * *"})).is_err());
    }
}
