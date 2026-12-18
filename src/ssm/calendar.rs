use super::{Connection, Context, Error, Value, documents, invalid, json, names, required};
use chrono::{DateTime, Days, Utc};
use icalendar::{Calendar, Component, DatePerhapsTime};
use std::{cmp::Reverse, collections::BinaryHeap};

fn unsupported() -> Error {
    Error::new(
        "UnsupportedCalendarException",
        "Unsupported Change Calendar content or recurrence",
    )
}

pub(super) fn state(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let at = match input.get("AtTime") {
        None => Utc::now(),
        Some(_) => required(input, "AtTime")?
            .parse::<DateTime<Utc>>()
            .map_err(|_| invalid("Invalid AtTime"))?,
    };
    let prefix = format!(
        "arn:{}:ssm:{}:{}:document/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let mut calendars = Vec::new();
    let mut streams = Vec::new();
    let mut boundaries = BinaryHeap::new();
    for name in names(input, "CalendarNames", usize::MAX)? {
        let name = if name.starts_with("arn:") {
            name.strip_prefix(&prefix)
                .ok_or_else(|| Error::new("InvalidDocument", "Unknown calendar ARN"))?
        } else {
            &name
        };
        let doc = documents::handle(db, ctx, "GetDocument", &json!({"Name":name}))?;
        if doc["DocumentType"] != "ChangeCalendar" {
            return Err(Error::new(
                "InvalidDocumentType",
                "Expected a ChangeCalendar document",
            ));
        }
        let mut calendar = required(&doc, "Content")?
            .parse::<Calendar>()
            .map_err(|_| unsupported())?;
        if calendar.get_timezone().is_none() {
            calendar.timezone("UTC");
        }
        let default_open = match calendar.property_value("X-CALENDAR-TYPE") {
            Some("DEFAULT_OPEN") => true,
            Some("DEFAULT_CLOSED") => false,
            _ => return Err(unsupported()),
        };
        let index = calendars.len();
        calendars.push((default_open, 0usize));
        for event in calendar.calendar_events() {
            if event.property_value("STATUS") == Some("CANCELLED") {
                continue;
            }
            if event.get_recurrence_id().is_some() {
                return Err(unsupported());
            }
            let rules = event.get_recurrence().map_err(|_| unsupported())?.limit();
            let start = rules.get_dt_start().to_utc();
            let (days, duration) = match (event.get_start(), event.get_end()) {
                (Some(DatePerhapsTime::Date(a)), end) => {
                    let days = match end {
                        Some(DatePerhapsTime::Date(b)) if b > a => (b - a).num_days() as u64,
                        None if event.property_value("DTEND").is_none()
                            && event.property_value("DURATION").is_none() =>
                        {
                            1
                        }
                        _ => return Err(unsupported()),
                    };
                    (Days::new(days), chrono::Duration::zero())
                }
                (Some(DatePerhapsTime::DateTime(_)), Some(DatePerhapsTime::DateTime(end))) => {
                    let end = end
                        .try_into_utc()
                        .filter(|end| *end > start)
                        .ok_or_else(unsupported)?;
                    (Days::new(0), end - start)
                }
                _ => return Err(unsupported()),
            };
            let mut occurrences = rules.into_iter().map(move |time| {
                let end = time
                    .checked_add_days(days)?
                    .to_utc()
                    .checked_add_signed(duration)?;
                Some((time.to_utc(), end))
            });
            if let Some(first) = occurrences.next() {
                let (start, end) = first.ok_or_else(unsupported)?;
                boundaries.push(Reverse((start, index, Some((streams.len(), end)))));
                streams.push(occurrences);
            }
        }
    }
    // Keep only the next start for each rule and ends of active occurrences.
    // Evaluate state only between distinct timestamps, including the query instant.
    let open = |calendars: &[(bool, usize)]| {
        calendars
            .iter()
            .all(|&(default, count)| default == (count == 0))
    };
    let mut current = None;
    let mut next = None;
    let mut budget = 200_000usize;
    while let Some(Reverse((time, index, entry))) = boundaries.pop() {
        if time > at {
            current.get_or_insert_with(|| open(&calendars));
        }
        budget = budget.checked_sub(1).ok_or_else(unsupported)?;
        if let Some((stream, end)) = entry {
            calendars[index].1 += 1;
            boundaries.push(Reverse((end, index, None)));
            if let Some(item) = streams[stream].next() {
                let (start, end) = item.ok_or_else(unsupported)?;
                boundaries.push(Reverse((start, index, Some((stream, end)))));
            }
        } else {
            calendars[index].1 -= 1;
        }
        if time > at
            && boundaries
                .peek()
                .is_none_or(|Reverse((t, _, _))| *t != time)
            && current != Some(open(&calendars))
        {
            next = Some(time);
            break;
        }
    }
    let mut result = json!({"AtTime":at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi,true),"State":if current.unwrap_or_else(||open(&calendars)) {"OPEN"}else{"CLOSED"}});
    if let Some(time) = next {
        result["NextTransitionTime"] =
            json!(time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true));
    }
    Ok(result)
}
