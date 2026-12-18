use super::*;
use chrono::{DateTime, Duration, Utc};

fn setting(value: &str) -> Result<&str, Error> {
    match value {
        "default" | "disabled" => Ok(value),
        _ => Err(invalid("Maintenance options must be default or disabled")),
    }
}

pub(in crate::ec2) fn launch(input: &Value) -> Result<Value, Error> {
    if input.as_object().is_some_and(|fields| {
        fields
            .keys()
            .any(|k| k.starts_with("MaintenanceOptions.") && k != "MaintenanceOptions.AutoRecovery")
    }) {
        return Err(Error::unsupported("EC2 launch maintenance option"));
    }
    let recovery = setting(
        input["MaintenanceOptions.AutoRecovery"]
            .as_str()
            .unwrap_or("default"),
    )?;
    Ok(json!({"autoRecovery":recovery,"rebootMigration":"default"}))
}

pub(super) fn defaults(instance: &mut Value) {
    for key in ["autoRecovery", "rebootMigration"] {
        if instance["maintenanceOptions"][key].is_null() {
            instance["maintenanceOptions"][key] = json!("default");
        }
    }
}

pub(super) fn modify(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "InstanceId")?;
    let mut instance = load(db, ctx, "instance", id)?;
    if !matches!(
        text(&instance["instanceState"], "name"),
        "running" | "stopped"
    ) {
        return Err(Error::new(
            "IncorrectInstanceState",
            "Instance must be running or stopped",
        ));
    }
    if input.get("AutoRecovery").is_none() && input.get("RebootMigration").is_none() {
        return Err(Error::new(
            "MissingParameter",
            "Specify AutoRecovery or RebootMigration",
        ));
    }
    defaults(&mut instance);
    for (field, key) in [
        ("AutoRecovery", "autoRecovery"),
        ("RebootMigration", "rebootMigration"),
    ] {
        if let Some(value) = input[field].as_str() {
            instance["maintenanceOptions"][key] = json!(setting(value)?);
        }
    }
    save(db, ctx, "instance", id, &instance)?;
    let mut result = instance["maintenanceOptions"].take();
    result["instanceId"] = json!(id);
    Ok(result)
}

fn timestamp(input: &Value, key: &str) -> Result<DateTime<Utc>, Error> {
    text(input, key)
        .parse()
        .map_err(|_| invalid(&format!("Invalid or missing {key}")))
}

pub(super) fn reschedule(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "InstanceId")?;
    let event_id = required(input, "InstanceEventId")?;
    let start = timestamp(input, "NotBefore")?;
    load(db, ctx, "instance", id)?;
    let mut attrs = attributes(db, ctx, id)?;
    let event = attrs["eventsSet"]
        .as_array_mut()
        .and_then(|items| items.iter_mut().find(|v| v["instanceEventId"] == event_id))
        .ok_or_else(|| {
            Error::new(
                "InvalidInstanceEventId.NotFound",
                "Instance event not found",
            )
        })?;
    let now = Utc::now();
    let original = timestamp(event, "notBefore")?;
    if original <= now + Duration::minutes(5)
        || text(event, "description").starts_with("[Completed]")
    {
        return Err(invalid(
            "Event is complete, started or within five minutes of starting",
        ));
    }
    if start < now + Duration::hours(1) || start > timestamp(event, "notBeforeDeadline")? {
        return Err(invalid(
            "Choose a start at least one hour away and no later than the event deadline",
        ));
    }
    if event.get("notAfter").is_some() {
        let duration = timestamp(event, "notAfter")? - original;
        let end = start
            .checked_add_signed(duration)
            .ok_or_else(|| invalid("Invalid event duration"))?;
        event["notAfter"] = json!(end.to_rfc3339());
    }
    event["notBefore"] = json!(start.to_rfc3339());
    let response = json!({"event":event});
    save_attributes(db, ctx, id, &attrs)?;
    Ok(response)
}

pub(super) fn status(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let all = input["IncludeAllInstances"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false);
    if input.get("MaxResults").is_some() && !values(input, "InstanceId").is_empty() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "MaxResults cannot be used with instance IDs",
        ));
    }
    let mut selection = input.clone();
    let mut filters = Vec::new();
    for (key, value) in input.as_object().unwrap() {
        if !key.starts_with("Filter.") || !key.ends_with(".Name") {
            continue;
        }
        let field = match value.as_str().unwrap_or_default() {
            "event.instance-event-id" => "instanceEventId",
            "event.code" => "code",
            "event.description" => "description",
            "event.not-before" => "notBefore",
            "event.not-after" => "notAfter",
            "event.not-before-deadline" => "notBeforeDeadline",
            "availability-zone" => "availabilityZone",
            "availability-zone-id" => "availabilityZoneId",
            "instance-state-code" => "stateCode",
            "instance-status.status" | "system-status.status" => "status",
            "instance-status.reachability" | "system-status.reachability" => "reachability",
            _ => continue,
        };
        let prefix = key.trim_end_matches("Name");
        let patterns = values(input, &format!("{prefix}Value"))
            .iter()
            .map(|s| glob::Pattern::new(s).map_err(|_| invalid("Invalid event filter")))
            .collect::<Result<Vec<_>, _>>()?;
        filters.push((field, patterns));
        selection
            .as_object_mut()
            .unwrap()
            .retain(|key, _| !key.starts_with(prefix));
    }
    let mut rows = Vec::new();
    let mut stmt = db.prepare_cached(
        "SELECT id,json_extract(attributes,'$.eventsSet') FROM ec2_resources
         WHERE account=?1 AND region=?2 AND kind='instance' AND json_type(attributes,'$.eventsSet')='array'")?;
    let mut scheduled = stmt
        .query_map(params![ctx.account, ctx.region], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<HashMap<_, _>, _>>()?;
    for i in selected(db, ctx, "instance", "InstanceId", &selection)? {
        let running = i["instanceState"]["name"] == "running";
        if !running && !all {
            continue;
        }
        let id = required(&i, "instanceId")?;
        let events: Vec<Value> = scheduled
            .remove(id)
            .map(|raw| serde_json::from_str(&raw))
            .transpose()?
            .unwrap_or_default();
        let zone = text(&i["placement"], "availabilityZone");
        let zone_id = zone_id(zone);
        let status = if running { "ok" } else { "not-applicable" };
        if !filters.iter().all(|(key, patterns)| {
            let matches = |s: &str| patterns.iter().any(|p| p.matches(s));
            match *key {
                "availabilityZone" => matches(zone),
                "availabilityZoneId" => matches(&zone_id),
                "stateCode" => matches(&i["instanceState"]["code"].to_string()),
                "status" => matches(status),
                "reachability" => running && matches("passed"),
                _ => events.iter().any(|event| {
                    event[*key].as_str().is_some_and(|v| {
                        matches(v)
                            || (key.starts_with("not")
                                && v.parse::<DateTime<Utc>>().is_ok_and(|date| {
                                    matches(
                                        &date.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                                    )
                                }))
                    })
                }),
            }
        }) {
            continue;
        }
        let mut check = json!({"status":status,"details":[]});
        if running {
            check["details"] = json!([{"name":"reachability","status":"passed"}]);
        }
        let mut row = json!({"instanceId":id,"availabilityZone":zone,"availabilityZoneId":zone_id,"instanceState":i["instanceState"],"instanceStatus":check,"systemStatus":check});
        if !events.is_empty() {
            row["eventsSet"] = json!(events);
        }
        rows.push(row);
    }
    super::super::endpoints::page(rows, input, "instanceStatusSet")
}
