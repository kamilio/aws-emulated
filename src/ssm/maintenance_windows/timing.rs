use super::*;
use crate::aws_schedule::Schedule;
use chrono::{DateTime, Datelike, Days, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use chrono_tz::Tz;
use croner::parser::{CronParser, Seconds, Year};

fn date(window: &Value, key: &str) -> Result<Option<f64>, Error> {
    window
        .get(key)
        .map(|v| {
            DateTime::parse_from_rfc3339(v.as_str().unwrap_or(""))
                .map(|v| v.timestamp_millis() as f64 / 1000.0)
                .map_err(|_| invalid(format!("Invalid {key}")))
        })
        .transpose()
}

pub(crate) fn next(window: &Value, after: f64) -> Result<Option<f64>, Error> {
    let zone: Tz = window["ScheduleTimezone"]
        .as_str()
        .unwrap_or("UTC")
        .parse()
        .map_err(|_| invalid("Invalid ScheduleTimezone"))?;
    let start = date(window, "StartDate")?;
    let end = date(window, "EndDate")?;
    if start.zip(end).is_some_and(|(a, b)| a >= b) {
        return Err(invalid("EndDate must be after StartDate"));
    }
    let expression = required(window, "Schedule")?;
    let offset = window["ScheduleOffset"].as_u64().unwrap_or(0);
    if offset > 0 && !expression.starts_with("cron(") {
        return Err(invalid("ScheduleOffset requires a cron schedule"));
    }
    let lower = after.max(start.map_or(after, |v| v - 0.001));
    let candidate = if let Some(body) = expression.strip_prefix("at(") {
        let body = body
            .strip_suffix(')')
            .ok_or_else(|| invalid("Invalid Schedule"))?;
        let value = NaiveDateTime::parse_from_str(body, "%Y-%m-%dT%H:%M:%S")
            .map_err(|_| invalid("Invalid Schedule"))?;
        let value = zone
            .from_local_datetime(&value)
            .earliest()
            .ok_or_else(|| invalid("Scheduled time does not exist"))?
            .timestamp() as f64;
        (value > lower).then_some(value)
    } else {
        let fields: Vec<_> = expression
            .strip_prefix("cron(")
            .and_then(|v| v.strip_suffix(')'))
            .unwrap_or("")
            .split_whitespace()
            .collect();
        let schedule = if fields.len() == 7 {
            let Schedule::Cron(cron) = Schedule::parse(&format!("cron({})", fields[1..].join(" ")))
                .map_err(|_| invalid("Invalid Schedule"))?
            else {
                unreachable!()
            };
            if !regex::Regex::new(
                r"^(?:\*|\d+(?:-\d+)?)(?:/\d+)?(?:,(?:\*|\d+(?:-\d+)?)(?:/\d+)?)*$",
            )
            .expect("seconds syntax")
            .is_match(fields[0])
            {
                return Err(invalid("Invalid schedule seconds"));
            }
            let (_, rest) = cron.pattern.as_str().split_once(' ').expect("cron seconds");
            let cron = CronParser::builder()
                .seconds(Seconds::Required)
                .year(Year::Required)
                .alternative_weekdays(true)
                .sloppy_ranges(true)
                .build()
                .parse(&format!("{} {rest}", fields[0]))
                .map_err(|_| invalid("Invalid Schedule"))?;
            Schedule::Cron(Box::new(cron))
        } else {
            Schedule::parse(expression).map_err(|_| invalid("Invalid Schedule"))?
        };
        match schedule {
            Schedule::Rate(seconds) => {
                let anchor = start
                    .unwrap_or_else(|| window["CreatedDate"].as_f64().unwrap_or(after))
                    .floor();
                let count = ((lower - anchor) / seconds).floor() + 1.0;
                Some(anchor + count.max(0.0) * seconds)
            }
            Schedule::Cron(cron) => {
                // Search before the lower bound so an offset can move a prior
                // cron occurrence into the requested interval.
                let from = DateTime::<Utc>::from_timestamp_millis(
                    ((lower - offset as f64 * 90000.0) * 1000.0) as i64,
                )
                .ok_or_else(|| invalid("Invalid schedule date"))?
                .with_timezone(&zone);
                let mut cursor = from;
                loop {
                    let Ok(value) = cron.find_next_occurrence(&cursor, false) else {
                        break None;
                    };
                    if value.year() > 2199 {
                        break None;
                    }
                    cursor = value;
                    if !cron.is_time_matching(&value).unwrap_or(false) {
                        continue;
                    }
                    let Some(shifted) = value.checked_add_days(Days::new(offset)) else {
                        continue;
                    };
                    let value = shifted.timestamp() as f64;
                    if value > lower {
                        break Some(value);
                    }
                }
            }
        }
    };
    Ok(candidate.filter(|v| window["Enabled"] != false && end.is_none_or(|end| *v <= end)))
}

fn formatted(value: f64) -> String {
    DateTime::<Utc>::from_timestamp(value as i64, 0)
        .expect("schedule timestamp")
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

pub(super) fn annotate(window: &mut Value) -> Result<(), Error> {
    if let Some(value) = next(window, timestamp())? {
        window["NextExecutionTime"] = json!(formatted(value));
    }
    Ok(())
}

pub(super) fn describe(ctx: &Context, input: &Value, windows: &[Value]) -> Result<Value, Error> {
    let mut lower = timestamp();
    let mut upper = lower + 365.0 * 86400.0;
    if let Some(filters) = input.get("Filters") {
        for filter in filters
            .as_array()
            .ok_or_else(|| invalid("Invalid Filters"))?
        {
            let key = required(filter, "Key")?;
            if !["ScheduledBefore", "ScheduledAfter"].contains(&key) {
                return Err(invalid("Invalid schedule filter"));
            }
            let values = filter["Values"]
                .as_array()
                .filter(|v| v.len() == 1)
                .ok_or_else(|| invalid("Invalid filter Values"))?;
            let value = DateTime::parse_from_rfc3339(values[0].as_str().unwrap_or(""))
                .map_err(|_| invalid("Invalid schedule filter date"))?
                .timestamp() as f64;
            if key == "ScheduledAfter" {
                lower = lower.max(value);
            } else {
                upper = value;
            }
        }
    }
    let limit = match input.get("MaxResults") {
        Some(v) => v
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("Invalid MaxResults"))?
            .min(100),
        None => 100,
    };
    let binding = json!([
        ctx.account,
        ctx.region,
        input["WindowId"],
        input["ResourceType"],
        input["Targets"],
        input["Filters"]
    ]);
    let mut last = "";
    let cursor: Value;
    if let Some(token) = input.get("NextToken") {
        let bad = || Error::new("InvalidNextToken", "Invalid schedule cursor");
        let bytes = STANDARD
            .decode(token.as_str().ok_or_else(bad)?)
            .map_err(|_| bad())?;
        cursor = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        if cursor["Query"] != binding {
            return Err(bad());
        }
        lower = cursor["Time"]
            .as_f64()
            .filter(|t| *t > 0.0 && *t < 253402300800.0)
            .ok_or_else(bad)?;
        last = cursor["WindowId"].as_str().ok_or_else(bad)?;
    }
    // Page by time and window ID so simultaneous schedules survive page boundaries.
    let mut queue = BTreeSet::new();
    for (index, window) in windows.iter().enumerate() {
        let after = if !last.is_empty() && required(window, "WindowId")? > last {
            lower - 0.001
        } else {
            lower
        };
        if let Some(t) = next(window, after)?.filter(|t| *t < upper) {
            queue.insert(((t * 1000.0).round() as i64, index));
        }
    }
    let mut values = Vec::new();
    let mut result = json!({});
    while let Some((time, index)) = queue.pop_first() {
        let window = &windows[index];
        let time = time as f64 / 1000.0;
        values.push(json!({"WindowId":window["WindowId"],"Name":window["Name"],"ExecutionTime":formatted(time)}));
        if let Some(t) = next(window, time)?.filter(|t| *t < upper) {
            queue.insert(((t * 1000.0).round() as i64, index));
        }
        if values.len() as u64 == limit {
            if !queue.is_empty() {
                result["NextToken"] = json!(STANDARD.encode(serde_json::to_vec(
                    &json!({"Time":time,"WindowId":window["WindowId"],"Query":binding})
                )?));
            }
            break;
        }
    }
    result["ScheduledWindowExecutions"] = Value::Array(values);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn seconds(s: &str) -> f64 {
        DateTime::parse_from_rfc3339(s).unwrap().timestamp() as f64
    }
    #[test]
    fn schedules_and_bounds() {
        let after = seconds("2030-01-01T00:00:00Z");
        let mut window = json!({"Schedule":"rate(1 hour)","CreatedDate":after});
        assert_eq!(next(&window, after + 3601.0).unwrap(), Some(after + 7200.0));
        window["Schedule"] = json!("cron(30 0 0 ? * * *)");
        assert_eq!(next(&window, after).unwrap(), Some(after + 30.0));
        window["Schedule"] = json!("at(2030-01-02T00:00:00)");
        assert_eq!(next(&window, after).unwrap(), Some(after + 86400.0));
        assert_eq!(next(&window, after + 86400.0).unwrap(), None);
        window["Schedule"] = json!("cron(0 0 ? * * *)");
        window["ScheduleOffset"] = json!(2);
        assert_eq!(next(&window, after).unwrap(), Some(after + 86400.0));
        window["EndDate"] = json!("2030-01-01T12:00:00Z");
        assert_eq!(next(&window, after).unwrap(), None);
    }
    #[test]
    fn timezone_and_dst() {
        let window =
            json!({"Schedule":"cron(30 2 ? * * *)", "ScheduleTimezone":"America/New_York"});
        assert_eq!(
            next(&window, seconds("2030-03-10T00:00:00Z")).unwrap(),
            Some(seconds("2030-03-11T06:30:00Z"))
        );
        let window = json!({"Schedule":"rate(1 day)", "ScheduleOffset":1});
        assert!(next(&window, 0.0).is_err());
    }
}
