use super::*;
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use croner::parser::{CronParser, Seconds, Year};

fn duration(value: &str) -> Result<i64, Error> {
    let fail = || invalid("Duration must be ISO 8601 between PT1M and P15D");
    let mut rest = value.strip_prefix('P').ok_or_else(fail)?;
    let mut seconds = 0i64;
    let mut time = false;
    let mut order = 0;
    while !rest.is_empty() {
        if let Some(next) = rest.strip_prefix('T') {
            if time || next.is_empty() {
                return Err(fail());
            }
            time = true;
            rest = next;
            continue;
        }
        let end = rest.find(|c: char| !c.is_ascii_digit()).ok_or_else(fail)?;
        let amount: i64 = rest[..end].parse().map_err(|_| fail())?;
        let (rank, scale) = match (time, rest.as_bytes()[end]) {
            (false, b'D') => (1, 86400),
            (true, b'H') => (2, 3600),
            (true, b'M') => (3, 60),
            (true, b'S') => (4, 1),
            _ => return Err(fail()),
        };
        if rank <= order {
            return Err(fail());
        }
        order = rank;
        seconds = amount
            .checked_mul(scale)
            .and_then(|v| seconds.checked_add(v))
            .ok_or_else(fail)?;
        rest = &rest[end + 1..];
    }
    if !(60..=15 * 86400).contains(&seconds) {
        return Err(fail());
    }
    Ok(seconds)
}

fn status(rule: &Value, at: f64) -> Result<&'static str, Error> {
    let schedule = &rule["Rule"]["Schedule"];
    let expression = text(schedule, "Expression", 256)?;
    let length = duration(&text(schedule, "Duration", 50)?)? as f64;
    let timezone = if schedule.get("Timezone").is_some() {
        text(schedule, "Timezone", 50)?
    } else {
        "UTC".to_owned()
    };
    let zone: Tz = timezone
        .parse()
        .map_err(|_| invalid("Invalid IANA Timezone"))?;
    let from = DateTime::<Utc>::from_timestamp(at as i64, 0)
        .ok_or_else(|| invalid("Invalid timestamp"))?
        .with_timezone(&zone);
    let (previous, recurring) = if let Some(local) = expression
        .strip_prefix("at(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let naive = NaiveDateTime::parse_from_str(&format!("{local}:00"), "%Y-%m-%dT%H:%M:%S")
            .map_err(|_| invalid("at() requires yyyy-MM-ddThh:mm"))?;
        let date = zone
            .from_local_datetime(&naive)
            .earliest()
            .ok_or_else(|| invalid("at() falls in a nonexistent local time"))?;
        (Some(date.timestamp() as f64), false)
    } else if let Some(cron) = expression
        .strip_prefix("cron(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let cron = CronParser::builder()
            .seconds(Seconds::Disallowed)
            .year(Year::Disallowed)
            .build()
            .parse(cron)
            .map_err(|_| invalid("Invalid five-field cron expression"))?;
        let mut previous = cron.find_previous_occurrence(&from, true).ok();
        while let Some(date) = previous {
            if cron.is_time_matching(&date).unwrap_or(false) {
                break;
            }
            previous = cron.find_previous_occurrence(&date, false).ok();
        }
        (previous.map(|d| d.timestamp() as f64), true)
    } else {
        return Err(invalid("Expression must be at() or cron()"));
    };
    let start = rule["StartDate"].as_f64().unwrap_or(f64::NEG_INFINITY);
    let end = rule["ExpireDate"].as_f64().unwrap_or(f64::INFINITY);
    if at >= end {
        return Ok("EXPIRED");
    }
    if at < start {
        return Ok("SCHEDULED");
    }
    if let Some(previous) = previous {
        if at >= previous && at < previous + length {
            return Ok("ACTIVE");
        }
        if !recurring && at >= previous + length {
            return Ok("EXPIRED");
        }
    }
    Ok("SCHEDULED")
}
fn rules(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare(
        "SELECT document FROM cloudwatch_mute_rules WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|s| serde_json::from_str(&s).map_err(Into::into))
        .collect()
}
fn targets(rule: &Value) -> impl Iterator<Item = &str> {
    rule["MuteTargets"]["AlarmNames"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}
pub(super) fn muted(db: &Connection, ctx: &Context, name: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_muted_alarms WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get(0))?)
}

// Persist the union of active targets, so overlapping rules and process restarts
// only release an alarm when its final mute ends.
pub(in crate::cloudwatch) fn reconcile(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let mut active = HashSet::new();
    for rule in rules(db, ctx)? {
        if status(&rule, now())? == "ACTIVE" {
            for name in targets(&rule) {
                active.insert(name.to_owned());
            }
        }
    }
    if !active.is_empty() {
        let mut stmt =
            db.prepare("SELECT name FROM cloudwatch_alarms WHERE account=?1 AND region=?2")?;
        let existing = stmt
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<HashSet<_>, _>>()?;
        active.retain(|name| existing.contains(name));
    }
    let previous = {
        let mut s =
            db.prepare("SELECT name FROM cloudwatch_muted_alarms WHERE account=?1 AND region=?2")?;
        s.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<HashSet<_>, _>>()?
    };
    for name in active.difference(&previous) {
        db.execute(
            "INSERT INTO cloudwatch_muted_alarms VALUES(?1,?2,?3)",
            params![ctx.account, ctx.region, name],
        )?;
    }
    for name in previous.difference(&active) {
        db.execute(
            "DELETE FROM cloudwatch_muted_alarms WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
        )?;
        {
            let alarm = load(db, ctx, name)?;
            if alarm["StateValue"] == "ALARM" {
                if alarm.get("ActionsSuppressedBy").is_none() {
                    enqueue(db, ctx, &alarm, &alarm["StateValue"], false)?;
                } else if alarm["ActionsEnabled"] == true {
                    db.execute("UPDATE cloudwatch_alarm_suppression SET pending_old=COALESCE(pending_old,'ALARM') WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name])?;
                }
            }
        }
    }
    Ok(())
}
pub(in crate::cloudwatch) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    reconcile(db, ctx)?;
    match action {
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let arn = required(input, "ResourceARN")?;
            let mut rule = rules(db, ctx)?
                .into_iter()
                .find(|r| r["AlarmMuteRuleArn"] == arn)
                .ok_or_else(|| missing("ResourceNotFound"))?;
            let mut tags: BTreeMap<String, String> = serde_json::from_value(rule["Tags"].clone())?;
            if action == "ListTagsForResource" {
                return Ok(
                    json!({"Tags":tags.into_iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
                );
            }
            if action == "TagResource" {
                tags.extend(super::super::dashboards::tags(input.get("Tags"))?);
                if tags.len() > 50 {
                    return Err(invalid("At most 50 tags are allowed"));
                }
            } else {
                for key in input["TagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("TagKeys required"))?
                {
                    tags.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            rule["Tags"] = json!(tags);
            db.execute("UPDATE cloudwatch_mute_rules SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,required(&rule,"Name")?,rule.to_string()])?;
            Ok(json!({}))
        }
        "PutAlarmMuteRule" => {
            let name = text(input, "Name", 255)?;
            let mut rule = input.clone();
            status(&rule, now())?;
            let tags = super::super::dashboards::tags(input.get("Tags"))?;
            rule["Tags"] = json!(tags);
            if input.get("Tags").is_none() {
                if let Some(previous) = rules(db, ctx)?.into_iter().find(|r| r["Name"] == name) {
                    rule["Tags"] = previous["Tags"].clone();
                }
            }
            if let Some(description) = input.get("Description") {
                if description
                    .as_str()
                    .is_none_or(|s| s.chars().count() > 1024)
                {
                    return Err(invalid("Invalid Description"));
                }
            }
            for key in ["StartDate", "ExpireDate"] {
                if input.get(key).is_some_and(|v| v.as_f64().is_none()) {
                    return Err(invalid(format!("Invalid {key}")));
                }
            }
            if input["StartDate"]
                .as_f64()
                .zip(input["ExpireDate"].as_f64())
                .is_some_and(|(a, b)| a >= b)
            {
                return Err(invalid("ExpireDate must follow StartDate"));
            }
            if let Some(target) = input.get("MuteTargets") {
                let names = target["AlarmNames"]
                    .as_array()
                    .filter(|a| a.len() <= 100)
                    .ok_or_else(|| invalid("MuteTargets requires up to 100 AlarmNames"))?;
                for name in names {
                    load(
                        db,
                        ctx,
                        name.as_str().ok_or_else(|| invalid("Invalid AlarmName"))?,
                    )?;
                }
            }
            rule["AlarmMuteRuleArn"] = json!(format!(
                "arn:{}:cloudwatch:{}:{}:alarm-mute-rule:{name}",
                ctx.partition(),
                ctx.region,
                ctx.account
            ));
            rule["LastUpdatedTimestamp"] = json!(now());
            rule["MuteType"] = json!(if rule["Rule"]["Schedule"]["Expression"]
                .as_str()
                .unwrap()
                .starts_with("at(")
            {
                "ONE_TIME"
            } else {
                "RECURRING"
            });
            db.execute("INSERT INTO cloudwatch_mute_rules VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,name,rule.to_string()])?;
            reconcile(db, ctx)?;
            Ok(json!({}))
        }
        "DeleteAlarmMuteRule" => {
            let name = text(input, "AlarmMuteRuleName", 255)?;
            db.execute(
                "DELETE FROM cloudwatch_mute_rules WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            reconcile(db, ctx)?;
            Ok(json!({}))
        }
        "GetAlarmMuteRule" => {
            let name = text(input, "AlarmMuteRuleName", 255)?;
            let mut rule = rules(db, ctx)?
                .into_iter()
                .find(|r| r["Name"] == name)
                .ok_or_else(|| missing("ResourceNotFound"))?;
            rule["Status"] = json!(status(&rule, now())?);
            rule.as_object_mut().unwrap().remove("Tags");
            Ok(rule)
        }
        "ListAlarmMuteRules" => {
            let maximum = input
                .get("MaxRecords")
                .map(|v| {
                    v.as_u64()
                        .filter(|n| (1..=100).contains(n))
                        .ok_or_else(|| invalid("Invalid MaxRecords"))
                })
                .transpose()?
                .unwrap_or(100) as usize;
            let fingerprint = format!(
                "mute:{}:{}:{}:{}",
                ctx.account, ctx.region, input["AlarmName"], input["Statuses"]
            );
            let offset = cursor(input, &fingerprint)?.map(|(o, _)| o).unwrap_or(0);
            if let Some(statuses) = input.get("Statuses") {
                if statuses.as_array().is_none_or(|a| {
                    a.iter()
                        .any(|v| !matches!(v.as_str(), Some("ACTIVE" | "SCHEDULED" | "EXPIRED")))
                }) {
                    return Err(invalid("Invalid Statuses"));
                }
            }
            let mut items = Vec::new();
            for mut rule in rules(db, ctx)? {
                let state = status(&rule, now())?;
                if input["AlarmName"]
                    .as_str()
                    .is_some_and(|name| !targets(&rule).any(|n| n == name))
                    || input["Statuses"]
                        .as_array()
                        .is_some_and(|a| !a.contains(&json!(state)))
                {
                    continue;
                }
                rule["Status"] = json!(state);
                rule.as_object_mut().unwrap().retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "AlarmMuteRuleArn"
                            | "ExpireDate"
                            | "Status"
                            | "MuteType"
                            | "LastUpdatedTimestamp"
                    )
                });
                items.push(rule);
            }
            let mut result = json!({"AlarmMuteRuleSummaries":items.iter().skip(offset).take(maximum).collect::<Vec<_>>()});
            if offset + maximum < items.len() {
                result["NextToken"] = token(&fingerprint, offset + maximum, 0);
            }
            Ok(result)
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn tick(db: &Connection) -> Result<(), Error> {
    let mut stmt=db.prepare("SELECT account,region FROM cloudwatch_mute_rules UNION SELECT account,region FROM cloudwatch_muted_alarms")?;
    let scopes = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, region) in scopes {
        reconcile(
            db,
            &Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            },
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn rule(expression: &str, duration: &str, timezone: &str) -> Value {
        json!({"Rule":{"Schedule":{"Expression":expression,"Duration":duration,"Timezone":timezone}}})
    }
    fn epoch(s: &str) -> f64 {
        DateTime::parse_from_rfc3339(s).unwrap().timestamp() as f64
    }
    #[test]
    fn schedule_boundaries_and_timezone() {
        let mut r = rule("at(2026-12-17T09:00)", "PT2H", "America/New_York");
        assert_eq!(
            status(&r, epoch("2026-12-17T13:59:59Z")).unwrap(),
            "SCHEDULED"
        );
        assert_eq!(status(&r, epoch("2026-12-17T14:00:00Z")).unwrap(), "ACTIVE");
        assert_eq!(
            status(&r, epoch("2026-12-17T16:00:00Z")).unwrap(),
            "EXPIRED"
        );
        r["StartDate"] = json!(epoch("2026-12-17T15:00:00Z"));
        assert_eq!(
            status(&r, epoch("2026-12-17T14:30:00Z")).unwrap(),
            "SCHEDULED"
        );
        assert_eq!(status(&r, epoch("2026-12-17T15:00:00Z")).unwrap(), "ACTIVE");
        r["ExpireDate"] = json!(epoch("2026-12-17T15:30:00Z"));
        assert_eq!(
            status(&r, epoch("2026-12-17T15:30:00Z")).unwrap(),
            "EXPIRED"
        );
        let r = rule("cron(0 9 * * THU)", "PT1H", "America/New_York");
        assert_eq!(status(&r, epoch("2026-12-17T14:30:00Z")).unwrap(), "ACTIVE");
        assert_eq!(
            status(&r, epoch("2026-12-17T15:00:00Z")).unwrap(),
            "SCHEDULED"
        );
        assert_eq!(status(&r, epoch("2026-07-16T13:30:00Z")).unwrap(), "ACTIVE");
        for value in [
            "P",
            "PT",
            "PT59S",
            "P16D",
            "PT1M1H",
            "P99999999999999999999D",
            "PT1HT",
        ] {
            assert!(duration(value).is_err(), "{value}");
        }
        assert_eq!(duration("P2DT12H").unwrap(), 216000);
        assert_eq!(duration("P15D").unwrap(), 1296000);
    }
}
