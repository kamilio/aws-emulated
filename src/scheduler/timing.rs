use super::*;
use crate::aws_schedule::Schedule;
use chrono::{DateTime, Datelike, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;

fn zone(document: &Value) -> Result<Tz, Error> {
    required(document, "ScheduleExpressionTimezone")?
        .parse()
        .map_err(|_| invalid("Invalid IANA ScheduleExpressionTimezone"))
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
    let stamp = zone
        .from_local_datetime(&date)
        .earliest()
        .ok_or_else(|| invalid("Scheduled local time does not exist"))?;
    Ok(Some(stamp.timestamp() as f64))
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
fn cron_next(schedule: &Schedule, zone: Tz, clock: f64, inclusive: bool) -> Option<f64> {
    let Schedule::Cron(cron) = schedule else {
        return None;
    };
    let from =
        DateTime::<Utc>::from_timestamp_millis((clock * 1000.0) as i64)?.with_timezone(&zone);
    let mut next = cron.find_next_occurrence(&from, inclusive).ok()?;
    while next.year() <= 2199 {
        // Skip missing wall-clock times rather than shifting into the end of a DST gap.
        // During the autumn overlap, run only the earlier occurrence of a local time.
        if cron.is_time_matching(&next).ok()?
            && zone.from_local_datetime(&next.naive_local()).earliest() == Some(next)
        {
            return Some(next.timestamp() as f64);
        }
        next = cron.find_next_occurrence(&next, false).ok()?;
    }
    None
}
pub(super) fn first(document: &Value, clock: f64) -> Result<Option<f64>, Error> {
    let expression = required(document, "ScheduleExpression")?;
    if expression.len() > 256 {
        return Err(invalid("ScheduleExpression exceeds 256 bytes"));
    }
    let zone = zone(document)?;
    let start = timestamp(document, "StartDate")?;
    let end = timestamp(document, "EndDate")?;
    if start.zip(end).is_some_and(|(a, b)| a >= b) {
        return Err(invalid("EndDate must follow StartDate"));
    }
    let due = if let Some(at) = at(expression, zone)? {
        (at >= clock).then_some(at)
    } else {
        let from = start.unwrap_or(clock).max(clock);
        let next = match Schedule::parse(expression)? {
            Schedule::Rate(interval) => {
                let anchor = start.unwrap_or(clock);
                Some(anchor + ((from - anchor) / interval).ceil() * interval)
            }
            schedule => cron_next(&schedule, zone, from, true),
        };
        next.filter(|next| end.is_none_or(|end| *next <= end))
    };
    Ok(due.filter(|_| document["State"] != "DISABLED"))
}
pub(super) fn next(document: &Value, due: f64, clock: f64) -> Result<Option<f64>, Error> {
    let expression = required(document, "ScheduleExpression")?;
    if expression.starts_with("at(") {
        return Ok(None);
    }
    let next = match Schedule::parse(expression)? {
        Schedule::Rate(interval) => Some(
            due + ((clock - due) / interval)
                .floor()
                .mul_add(interval, interval),
        ),
        schedule => cron_next(&schedule, zone(document)?, clock, false),
    };
    let end = timestamp(document, "EndDate")?;
    Ok(next.filter(|next| end.is_none_or(|end| *next <= end)))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn stamp(value: &str) -> f64 {
        DateTime::parse_from_rfc3339(value).unwrap().timestamp() as f64
    }
    fn schedule(expression: &str, zone: &str) -> Value {
        json!({"ScheduleExpression":expression,"ScheduleExpressionTimezone":zone,"State":"ENABLED"})
    }
    #[test]
    fn dst_windows_and_fixed_rate_alignment() {
        let doc = schedule("cron(30 2 * * ? *)", "America/New_York");
        assert_eq!(
            first(&doc, stamp("2026-03-08T00:00:00Z")).unwrap(),
            Some(stamp("2026-03-09T06:30:00Z"))
        );
        let doc = schedule("cron(30 1 * * ? *)", "America/New_York");
        let due = first(&doc, stamp("2026-11-01T00:00:00Z")).unwrap().unwrap();
        assert_eq!(due, stamp("2026-11-01T05:30:00Z"));
        assert_eq!(
            next(&doc, due, due).unwrap(),
            Some(stamp("2026-11-02T06:30:00Z"))
        );
        let mut doc = schedule("rate(1 day)", "America/New_York");
        doc["StartDate"] = json!(stamp("2026-03-07T15:00:00Z"));
        assert_eq!(
            first(&doc, stamp("2026-03-08T00:00:00Z")).unwrap(),
            Some(stamp("2026-03-08T15:00:00Z"))
        );
        assert_eq!(next(&doc, 100.0, 172905.0).unwrap(), Some(259300.0));
        doc["EndDate"] = json!(stamp("2026-03-08T14:00:00Z"));
        assert_eq!(first(&doc, stamp("2026-03-08T00:00:00Z")).unwrap(), None);
        let mut doc = schedule("at(2026-12-01T12:00:00)", "Asia/Kolkata");
        doc["StartDate"] = json!(stamp("2027-01-01T00:00:00Z"));
        assert_eq!(
            first(&doc, stamp("2026-11-01T00:00:00Z")).unwrap(),
            Some(stamp("2026-12-01T06:30:00Z"))
        );
        doc["State"] = json!("DISABLED");
        assert_eq!(first(&doc, 0.0).unwrap(), None);
    }
}
