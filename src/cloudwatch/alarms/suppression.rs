use super::*;

const PERIODS: [&str; 2] = [
    "ActionsSuppressorWaitPeriod",
    "ActionsSuppressorExtensionPeriod",
];

pub(super) fn validate(
    ctx: &Context,
    input: &Value,
    alarms: &BTreeMap<String, Value>,
    alarm: &mut Value,
) -> Result<(), Error> {
    let suppressor = input.get("ActionsSuppressor").filter(|v| !v.is_null());
    if suppressor.is_some() {
        let value = text(input, "ActionsSuppressor", 1600)?;
        if !alarms.contains_key(&composite::reference(ctx, &value)) {
            return Err(Error::new(
                "ValidationError",
                "The actions suppressor alarm does not exist in this account and region",
            ));
        }
        alarm["ActionsSuppressor"] = json!(value);
    }
    for field in PERIODS {
        if let Some(value) = input.get(field).filter(|v| !v.is_null()) {
            let seconds = value
                .as_u64()
                .filter(|v| *v <= i32::MAX as u64)
                .ok_or_else(|| {
                    Error::new(
                        "ValidationError",
                        format!("{field} must be an integer between 0 and 2147483647"),
                    )
                })?;
            alarm[field] = json!(seconds);
        } else if suppressor.is_some() {
            return Err(Error::new(
                "ValidationError",
                format!("{field} is required when ActionsSuppressor is specified"),
            ));
        }
    }
    Ok(())
}

pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    alarm: &Value,
    existing: Option<&Value>,
) -> Result<(), Error> {
    let named = |a: &Value| {
        a["ActionsSuppressor"]
            .as_str()
            .map(|s| composite::reference(ctx, s))
    };
    let previous = existing.and_then(named);
    let next = named(alarm);
    if next.is_some() {
        db.execute("INSERT OR IGNORE INTO cloudwatch_alarm_suppression(account,region,name) VALUES(?1,?2,?3)",params![ctx.account,ctx.region,required(alarm,"AlarmName")?])?;
    }
    if previous != next {
        // Replacing the suppressor discards running periods, not a still-owed action.
        db.execute("UPDATE cloudwatch_alarm_suppression SET phase=NULL,started=NULL,transitioned=NULL WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,required(alarm,"AlarmName")?])?;
    }
    Ok(())
}

pub(super) fn transition(
    db: &Connection,
    ctx: &Context,
    alarm: &Value,
    old: &Value,
) -> Result<(), Error> {
    let field = match alarm["StateValue"].as_str().expect("state") {
        "ALARM" => "AlarmActions",
        "OK" => "OKActions",
        _ => "InsufficientDataActions",
    };
    let pending = (alarm["ActionsEnabled"] == true
        && alarm[field].as_array().is_some_and(|a| !a.is_empty()))
    .then(|| old.as_str().expect("state"));
    db.execute("INSERT INTO cloudwatch_alarm_suppression(account,region,name,transitioned,pending_old) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name) DO UPDATE SET transitioned=excluded.transitioned,pending_old=excluded.pending_old",params![ctx.account,ctx.region,required(alarm,"AlarmName")?,alarm["StateTransitionedTimestamp"].as_f64().expect("transition timestamp"),pending])?;
    Ok(())
}

// AWS's documented examples 3 and 6 restart the wait on a transition to OK as
// well as ALARM. A transition supersedes an extension period; a live suppressor
// supersedes both periods. The start instant survives restart and reconfiguration.
fn phase(
    current: Option<&str>,
    started: Option<f64>,
    transitioned: Option<f64>,
    suppressor: Option<&Value>,
    wait: f64,
    extension: f64,
    at: f64,
) -> (Option<&'static str>, Option<f64>) {
    if suppressor.is_some_and(|a| a["StateValue"] == "ALARM") {
        return (Some("Alarm"), None);
    }
    let (next, start, duration) = if let Some(time) = transitioned {
        ("WaitPeriod", time, wait)
    } else if current == Some("Alarm") {
        (
            "ExtensionPeriod",
            suppressor
                .and_then(|a| a["StateTransitionedTimestamp"].as_f64())
                .unwrap_or(at),
            extension,
        )
    } else if let Some(start) = started {
        match current {
            Some("WaitPeriod") => ("WaitPeriod", start, wait),
            Some("ExtensionPeriod") => ("ExtensionPeriod", start, extension),
            _ => return (None, None),
        }
    } else {
        return (None, None);
    };
    if at >= start + duration {
        (None, None)
    } else {
        (Some(next), Some(start))
    }
}

pub(super) fn settle(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let alarms = composite::all(db, ctx)?;
    let rows = {
        let mut stmt=db.prepare("SELECT name,phase,started,transitioned,pending_old FROM cloudwatch_alarm_suppression WHERE account=?1 AND region=?2 ORDER BY name")?;
        stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<f64>>(2)?,
                r.get::<_, Option<f64>>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let at = now();
    for (name, previous, started, transitioned, mut pending) in rows {
        let original_pending = pending.clone();
        let Some(saved) = alarms.get(&name) else {
            continue;
        };
        let mut alarm = saved.clone();
        let suppressor = alarm["ActionsSuppressor"].as_str().map(str::to_owned);
        let (next, next_started) = if let Some(suppressor) = &suppressor {
            phase(
                previous.as_deref(),
                started,
                transitioned,
                alarms.get(&composite::reference(ctx, suppressor)),
                alarm[PERIODS[0]].as_f64().unwrap_or(0.0),
                alarm[PERIODS[1]].as_f64().unwrap_or(0.0),
                at,
            )
        } else {
            (None, None)
        };
        if let Some(next) = next {
            let label = match next {
                "WaitPeriod" => "wait period of alarm",
                "ExtensionPeriod" => "extension period of alarm",
                _ => "alarm",
            };
            alarm["ActionsSuppressedBy"] = json!(next);
            alarm["ActionsSuppressedReason"] = json!(format!(
                "Actions suppressed by {label} {}",
                composite::reference(ctx, suppressor.as_deref().expect("suppressor"))
            ));
        } else {
            alarm
                .as_object_mut()
                .expect("alarm")
                .remove("ActionsSuppressedBy");
            alarm
                .as_object_mut()
                .expect("alarm")
                .remove("ActionsSuppressedReason");
        }
        if &alarm != saved {
            save(db, ctx, &alarm)?;
        }
        if alarm["ActionsEnabled"] != true {
            pending = None;
        }
        if let Some(old) = &pending {
            if let Some(next) = next {
                if transitioned.is_some() {
                    history(
                        db,
                        ctx,
                        &name,
                        "Action",
                        &format!("Alarm actions suppressed by {next}"),
                        json!({"version":"1.0","actionState":"Suppressed","suppressedBy":next,"stateValue":alarm["StateValue"]}),
                    )?;
                }
            } else {
                // Admission to the ordinary durable outbox and consuming the held
                // transition share the caller's transaction. Delivery retries retain
                // the exact admitted payload and existing destination binding.
                enqueue(db, ctx, &alarm, &json!(old), false)?;
                pending = None;
            }
        }
        if suppressor.is_none() {
            db.execute("DELETE FROM cloudwatch_alarm_suppression WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name])?;
        } else if previous.as_deref() != next
            || started != next_started
            || transitioned.is_some()
            || pending != original_pending
        {
            db.execute("UPDATE cloudwatch_alarm_suppression SET phase=?4,started=?5,transitioned=NULL,pending_old=?6 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,next,next_started,pending])?;
        }
    }
    Ok(())
}

pub(super) fn tick(db: &Connection) -> Result<(), Error> {
    let scopes = {
        let mut stmt =
            db.prepare("SELECT DISTINCT account,region FROM cloudwatch_alarm_suppression")?;
        stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region) in scopes {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        settle(db, &ctx)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aws_documented_suppression_phases_and_boundaries() {
        let healthy = json!({"StateValue":"OK","StateTransitionedTimestamp":6.0});
        let unhealthy = json!({"StateValue":"ALARM","StateTransitionedTimestamp":3.0});
        let decide = |p, start, changed, suppressor, at| {
            phase(p, start, changed, Some(suppressor), 2.0, 3.0, at)
        };
        // Example 1: wait expires while the suppressor remains OK.
        assert_eq!(
            decide(None, None, Some(2.0), &healthy, 2.0),
            (Some("WaitPeriod"), Some(2.0))
        );
        assert_eq!(
            decide(Some("WaitPeriod"), Some(2.0), None, &healthy, 4.0),
            (None, None)
        );
        // Example 2: a suppressor in ALARM discards the wait.
        assert_eq!(
            decide(Some("WaitPeriod"), Some(2.0), None, &unhealthy, 3.0),
            (Some("Alarm"), None)
        );
        // Example 3: returning to OK restarts the wait, including its deadline.
        assert_eq!(
            decide(Some("WaitPeriod"), Some(2.0), Some(3.0), &healthy, 3.0),
            (Some("WaitPeriod"), Some(3.0))
        );
        assert_eq!(
            decide(Some("WaitPeriod"), Some(3.0), None, &healthy, 4.0),
            (Some("WaitPeriod"), Some(3.0))
        );
        assert_eq!(
            decide(Some("WaitPeriod"), Some(3.0), None, &healthy, 5.0),
            (None, None)
        );
        // Example 4: a state change while the suppressor is already ALARM stays muted.
        assert_eq!(
            decide(Some("Alarm"), None, Some(4.0), &unhealthy, 4.0),
            (Some("Alarm"), None)
        );
        // Example 5: extension starts at the suppressor's transition, even after downtime.
        assert_eq!(
            decide(Some("Alarm"), None, None, &healthy, 7.0),
            (Some("ExtensionPeriod"), Some(6.0))
        );
        assert_eq!(
            decide(Some("Alarm"), None, None, &healthy, 9.0),
            (None, None)
        );
        // Example 6: a new composite state replaces the extension with a wait.
        assert_eq!(
            decide(Some("ExtensionPeriod"), Some(6.0), Some(7.0), &healthy, 7.0),
            (Some("WaitPeriod"), Some(7.0))
        );
        assert_eq!(
            decide(Some("WaitPeriod"), Some(7.0), None, &healthy, 9.0),
            (None, None)
        );
        assert_eq!(
            phase(None, None, Some(1.0), Some(&healthy), 0.0, 0.0, 1.0),
            (None, None)
        );
        assert_eq!(
            phase(Some("Alarm"), None, None, Some(&healthy), 0.0, 0.0, 6.0),
            (None, None)
        );
    }
}
