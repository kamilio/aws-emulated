use super::super::{Error, invalid};
use chrono::{DateTime, Datelike, Duration, Timelike, Utc};

fn minute(value: &str) -> Option<u32> {
    let bytes = value.as_bytes();
    if bytes.len() != 5
        || bytes[2] != b':'
        || ![bytes[0], bytes[1], bytes[3], bytes[4]]
            .iter()
            .all(u8::is_ascii_digit)
    {
        return None;
    }
    let hour = value[..2].parse::<u32>().ok()?;
    let minute = value[3..].parse::<u32>().ok()?;
    (hour < 24 && minute < 60).then_some(hour * 60 + minute)
}

fn weekly_minute(value: &str) -> Option<u32> {
    let (day, time) = value.split_once(':')?;
    let day = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
        .iter()
        .position(|candidate| *candidate == day)?;
    Some(day as u32 * 1440 + minute(time)?)
}

fn maintenance(window: &str) -> Result<(u32, u32), Error> {
    let (start, end) = window
        .split_once('-')
        .and_then(|(start, end)| Some((weekly_minute(start)?, weekly_minute(end)?)))
        .ok_or_else(|| invalid("PreferredMaintenanceWindow must use ddd:hh24:mi-ddd:hh24:mi"))?;
    let duration = (end + 10080 - start) % 10080;
    if duration < 30 {
        return Err(invalid(
            "PreferredMaintenanceWindow must be at least 30 minutes",
        ));
    }
    Ok((start, duration))
}

fn backup_window(backup: &str) -> Result<(u32, u32), Error> {
    let (start, end) = backup
        .split_once('-')
        .and_then(|(start, end)| Some((minute(start)?, minute(end)?)))
        .ok_or_else(|| invalid("PreferredBackupWindow must use hh24:mi-hh24:mi"))?;
    let duration = (end + 1440 - start) % 1440;
    if duration < 30 {
        return Err(invalid("PreferredBackupWindow must be at least 30 minutes"));
    }
    Ok((start, duration))
}

pub(in crate::rds) fn active_backup(
    backup: &str,
    now: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, Error> {
    let (start, duration) = backup_window(backup)?;
    let elapsed = (now.hour() * 60 + now.minute() + 1440 - start) % 1440;
    Ok((elapsed < duration).then(|| {
        now.with_second(0).unwrap().with_nanosecond(0).unwrap() - Duration::minutes(elapsed.into())
    }))
}

pub(in crate::rds) fn validate(backup: &str, window: &str) -> Result<(), Error> {
    let (start, duration) = backup_window(backup)?;
    let (maintenance_start, maintenance_duration) = maintenance(window)?;
    let maintenance_start = maintenance_start % 1440;
    if maintenance_duration >= 1440
        || (maintenance_start + 1440 - start) % 1440 < duration
        || (start + 1440 - maintenance_start) % 1440 < maintenance_duration
    {
        return Err(invalid(
            "PreferredBackupWindow must not overlap PreferredMaintenanceWindow",
        ));
    }
    Ok(())
}

pub(in crate::rds) fn defaults(
    backup: Option<&str>,
    window: Option<&str>,
) -> Result<(String, String), Error> {
    let mut backup_value = backup.unwrap_or("00:00-00:30").to_owned();
    let mut window_value = window.unwrap_or("sun:01:00-sun:01:30").to_owned();
    if validate(&backup_value, &window_value).is_err() {
        // Start the omitted half-hour window when the supplied window ends.
        if backup.is_none() {
            let (start, duration) = maintenance(&window_value)?;
            let start = (start + duration) % 1440;
            let end = (start + 30) % 1440;
            backup_value = format!(
                "{:02}:{:02}-{:02}:{:02}",
                start / 60,
                start % 60,
                end / 60,
                end % 60
            );
        } else if window.is_none() {
            let (start, duration) = backup_window(&backup_value)?;
            let start = (start + duration) % 1440;
            let end = (start + 30) % 1440;
            window_value = format!(
                "sun:{:02}:{:02}-{}:{:02}:{:02}",
                start / 60,
                start % 60,
                if end < start { "mon" } else { "sun" },
                end / 60,
                end % 60
            );
        }
    }
    validate(&backup_value, &window_value)?;
    Ok((backup_value, window_value))
}

pub(in crate::rds) fn next(window: &str, now: DateTime<Utc>) -> Result<DateTime<Utc>, Error> {
    let (start, _) = maintenance(window)?;
    let elapsed = now.weekday().num_days_from_monday() as i64 * 86400
        + now.num_seconds_from_midnight() as i64;
    let mut next =
        now - Duration::seconds(elapsed) - Duration::nanoseconds(now.nanosecond() as i64)
            + Duration::minutes(start as i64);
    if next <= now {
        next += Duration::weeks(1);
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_window_uses_the_same_start_across_midnight() {
        let start = "2026-12-31T23:45:00Z".parse::<DateTime<Utc>>().unwrap();
        for (seconds, expected) in [
            (-1, None),
            (0, Some(start)),
            (1799, Some(start)),
            (1800, None),
        ] {
            assert_eq!(
                active_backup("23:45-00:15", start + Duration::seconds(seconds)).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn promotion_backup_windows_handle_midnight_and_week_boundaries() {
        for (backup, maintenance, valid) in [
            ("00:30-01:00", "sun:01:00-sun:01:30", true),
            ("01:30-02:00", "sun:01:00-sun:01:30", true),
            ("23:45-00:15", "sun:23:30-mon:00:00", false),
            ("00:00-00:30", "sun:23:45-mon:00:15", false),
            ("00:15-00:45", "sun:23:45-mon:00:15", true),
            ("23:15-23:45", "sun:23:45-mon:00:15", true),
            ("00:00-00:30", "mon:12:00-wed:12:00", false),
        ] {
            assert_eq!(
                validate(backup, maintenance).is_ok(),
                valid,
                "{backup} versus {maintenance}"
            );
        }
    }

    #[test]
    fn omitted_windows_move_only_if_the_default_overlaps() {
        assert_eq!(
            defaults(None, Some("sun:23:45-mon:00:15")).unwrap().0,
            "00:15-00:45"
        );
        assert_eq!(
            defaults(Some("00:45-01:15"), None).unwrap().1,
            "sun:01:15-sun:01:45"
        );
        assert!(defaults(None, Some("sat:12:00-sun:12:00")).is_err());
    }

    #[test]
    fn next_window_rolls_over_at_the_start_in_utc() {
        let start = "2026-12-21T01:30:00Z".parse::<DateTime<Utc>>().unwrap();
        let window = "mon:01:30-mon:02:00";
        assert_eq!(
            next(window, start - Duration::milliseconds(1)).unwrap(),
            start
        );
        assert_eq!(next(window, start).unwrap(), start + Duration::weeks(1));
    }
}
