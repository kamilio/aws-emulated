use super::*;
use chrono::{DateTime, Datelike, SecondsFormat, Utc};
use croner::{
    Cron,
    parser::{CronParser, Seconds, Year},
};

pub(super) enum Schedule {
    Rate(f64),
    Cron(Box<Cron>),
}
impl Schedule {
    pub(super) fn parse(expression: &str) -> Result<Self, Error> {
        let bad = || invalid("Invalid ScheduleExpression");
        if expression.len() > 256 {
            return Err(bad());
        }
        if let Some(body) = expression
            .strip_prefix("rate(")
            .and_then(|v| v.strip_suffix(')'))
        {
            let fields: Vec<_> = body.split_whitespace().collect();
            if fields.len() != 2 || !fields[0].bytes().all(|b| b.is_ascii_digit()) {
                return Err(bad());
            }
            let count: u64 = fields[0].parse().map_err(|_| bad())?;
            let unit = match fields[1] {
                "minute" | "minutes" => 60,
                "hour" | "hours" => 3600,
                "day" | "days" => 86400,
                _ => return Err(bad()),
            };
            let seconds = count
                .checked_mul(unit)
                .filter(|v| *v > 0 && *v <= i64::MAX as u64 / 1000)
                .ok_or_else(bad)?;
            if (count == 1) == fields[1].ends_with('s') {
                return Err(bad());
            }
            return Ok(Self::Rate(seconds as f64));
        }
        let body = expression
            .strip_prefix("cron(")
            .and_then(|v| v.strip_suffix(')'))
            .ok_or_else(bad)?;
        let mut fields: Vec<String> = body
            .split_whitespace()
            .map(|v| v.to_ascii_uppercase())
            .collect();
        if fields.len() != 6 || (fields[2] == "?") == (fields[4] == "?") {
            return Err(bad());
        }
        // Limit Croner's broader syntax to AWS's six fields and supported modifiers.
        let atoms = [
            r"\d+",
            r"\d+",
            r"\d+",
            r"(?:\d+|JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)",
            r"(?:\d+|SUN|MON|TUE|WED|THU|FRI|SAT)",
            r"\d+",
        ];
        for (i, field) in fields.iter().enumerate() {
            let atom = atoms[i];
            let normal = format!(r"(?:\*|{atom}(?:-{atom})?)(?:/\d+)?");
            let syntax = match i {
                2 => format!(r"^(?:\?|L|LW|\d+W|{normal}(?:,{normal})*)$"),
                4 => format!(r"^(?:\?|L|{atom}(?:L|#[1-5])|{normal}(?:,{normal})*)$"),
                _ => format!(r"^{normal}(?:,{normal})*$"),
            };
            if !regex::Regex::new(&syntax)
                .expect("cron field syntax")
                .is_match(field)
            {
                return Err(bad());
            }
        }
        // AWS allows hour ranges that cross midnight, including stepped ranges.
        let mut hours = Vec::new();
        for part in fields[1].split(',') {
            let (range, step) = part.split_once('/').unwrap_or((part, "1"));
            let step: usize = step.parse().ok().filter(|v| *v > 0).ok_or_else(bad)?;
            if let Some((start, end)) = range.split_once('-') {
                let start: u16 = start.parse().map_err(|_| bad())?;
                let end: u16 = end.parse().map_err(|_| bad())?;
                if start > 23 || end > 23 {
                    return Err(bad());
                }
                if start > end {
                    hours.extend(
                        (start..=end + 24)
                            .step_by(step)
                            .map(|v| (v % 24).to_string()),
                    );
                    continue;
                }
            }
            hours.push(part.to_owned());
        }
        fields[1] = hours.join(",");
        // Quartz's bare weekday L means Saturday. Croner requires that explicitly.
        if fields[4] == "L" {
            fields[4] = "7".into();
        }
        let mut years = Vec::new();
        for part in fields[5].split(',') {
            let (range, step) = part
                .split_once('/')
                .map_or((part, None), |(a, b)| (a, Some(b)));
            for value in range.split('-').filter(|v| *v != "*") {
                if !value
                    .parse::<u16>()
                    .is_ok_and(|v| (1970..=2199).contains(&v))
                {
                    return Err(bad());
                }
            }
            let range = if range == "*" {
                "1970-2199".into()
            } else if step.is_some() && !range.contains('-') {
                format!("{range}-2199")
            } else {
                range.to_owned()
            };
            years.push(if let Some(step) = step {
                format!("{range}/{step}")
            } else {
                range
            });
        }
        fields[5] = years.join(",");
        let cron = CronParser::builder()
            .seconds(Seconds::Required)
            .year(Year::Required)
            .alternative_weekdays(true)
            .sloppy_ranges(true)
            .build()
            .parse(&format!("0 {}", fields.join(" ")))
            .map_err(|_| bad())?;
        Ok(Self::Cron(Box::new(cron)))
    }
    fn next(&self, clock: f64) -> Option<f64> {
        match self {
            Self::Rate(seconds) => Some(clock + seconds),
            Self::Cron(cron) => {
                let from = DateTime::<Utc>::from_timestamp_millis((clock * 1000.0) as i64)?;
                let next = cron.find_next_occurrence(&from, false).ok()?;
                (next.year() <= 2199).then(|| next.timestamp() as f64)
            }
        }
    }
}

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
        targets::enqueue(db, &ctx, &bus, &rule, &event, false)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    fn next(expression: &str, from: &str) -> String {
        let from = DateTime::parse_from_rfc3339(from).unwrap().timestamp() as f64;
        let next = Schedule::parse(expression).unwrap().next(from).unwrap();
        DateTime::<Utc>::from_timestamp(next as i64, 0)
            .unwrap()
            .to_rfc3339_opts(SecondsFormat::Secs, true)
    }
    #[test]
    fn calendar_and_aws_weekdays() {
        for (expression, from, expected) in [
            (
                "cron(0/15 20-2 ? * MON-FRI *)",
                "2026-01-05T23:59:00Z",
                "2026-01-06T00:00:00Z",
            ),
            (
                "cron(0 20-2/2 ? * * *)",
                "2026-01-05T23:59:00Z",
                "2026-01-06T00:00:00Z",
            ),
            (
                "cron(0 0 ? * 1 *)",
                "2026-01-05T00:00:00Z",
                "2026-01-11T00:00:00Z",
            ),
            (
                "cron(0 0 ? * 7 *)",
                "2026-01-05T00:00:00Z",
                "2026-01-10T00:00:00Z",
            ),
            (
                "cron(0 0 ? * L *)",
                "2026-01-05T00:00:00Z",
                "2026-01-10T00:00:00Z",
            ),
            (
                "cron(0 0 L * ? *)",
                "2028-02-01T00:00:00Z",
                "2028-02-29T00:00:00Z",
            ),
            (
                "cron(0 0 1W * ? *)",
                "2026-07-31T00:00:00Z",
                "2026-08-03T00:00:00Z",
            ),
            (
                "cron(0 0 ? * FRIL *)",
                "2026-01-01T00:00:00Z",
                "2026-01-30T00:00:00Z",
            ),
            (
                "cron(0 0 ? * MON#2 *)",
                "2026-01-01T00:00:00Z",
                "2026-01-12T00:00:00Z",
            ),
            (
                "cron(0 0 1 JAN ? 2028/2)",
                "2029-01-01T00:00:00Z",
                "2030-01-01T00:00:00Z",
            ),
            (
                "rate(2 hours)",
                "2026-01-01T00:00:00Z",
                "2026-01-01T02:00:00Z",
            ),
        ] {
            assert_eq!(next(expression, from), expected, "{expression}");
        }
        assert!(
            Schedule::parse("cron(0 0 1 JAN ? 2020)")
                .unwrap()
                .next(1790000000.0)
                .is_none()
        );
    }
    #[test]
    fn rejects_invalid_or_non_aws_schedules() {
        for expression in [
            "rate(0 minutes)",
            "rate(1 minutes)",
            "rate(2 hour)",
            "rate(1 second)",
            "rate(-1 minutes)",
            "rate(1.5 hours)",
            "cron(* * * * *)",
            "cron(* * * * * *)",
            "cron(* * ? * ? *)",
            "cron(L 0 * * ? *)",
            "cron(0 0 ? * 0 *)",
            "cron(0 0 ? * MON#1,TUE#2 *)",
            "cron(0 0 ? * +MON *)",
            "cron(0 0 1 * ? 2200)",
            "cron(0 0 1 * ? 1969)",
            "cron(0 0 1 * ? 2026,)",
            "cron(0 0 ? * MON#6 *)",
            "cron(0/0 * * * ? *)",
            "cron(0 24-2 * * ? *)",
        ] {
            assert!(Schedule::parse(expression).is_err(), "{expression}");
        }
    }
}
