use super::*;
mod notifications;

const KIND: &str = "instance-event-window";
const DAYS: [&str; 7] = [
    "sunday",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
];

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "RegisterInstanceEventNotificationAttributes"
            | "DeregisterInstanceEventNotificationAttributes"
            | "DescribeInstanceEventNotificationAttributes"
            | "CreateInstanceEventWindow"
            | "ModifyInstanceEventWindow"
            | "DeleteInstanceEventWindow"
            | "DescribeInstanceEventWindows"
            | "AssociateInstanceEventWindow"
            | "DisassociateInstanceEventWindow"
    )
}

fn schedule(input: &Value, row: &mut Value, creating: bool) -> Result<(), Error> {
    let ranges = indexed(input, "TimeRange");
    let cron = input["CronExpression"].as_str();
    if (!ranges.is_empty() && cron.is_some()) || (creating && ranges.is_empty() && cron.is_none()) {
        return Err(invalid("Specify either TimeRanges or CronExpression"));
    }
    if let Some(cron) = cron {
        let fields: Vec<_> = cron.split_whitespace().collect();
        if fields.len() != 5 || fields[0] != "*" || fields[2] != "*" || fields[3] != "*" {
            return Err(invalid("Only cron hours and weekdays may be specified"));
        }
        let mut hours = [false; 24];
        for range in fields[1].split(',') {
            let (start, end) = range
                .split_once('-')
                .ok_or_else(|| invalid("Cron hours must be ranges"))?;
            let start = start
                .parse::<usize>()
                .map_err(|_| invalid("Invalid cron hour"))?;
            let end = end
                .parse::<usize>()
                .map_err(|_| invalid("Invalid cron hour"))?;
            if start > 21 || end > 23 || end < start + 2 {
                return Err(invalid("Each cron hour range must span at least two hours"));
            }
            hours[start..=end].fill(true);
        }
        let day_number = |value: &str| -> Result<usize, Error> {
            if let Some(index) = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"]
                .iter()
                .position(|day| *day == value)
            {
                return Ok(index);
            }
            value
                .parse::<usize>()
                .ok()
                .filter(|day| *day < 7)
                .ok_or_else(|| invalid("Invalid cron weekday"))
        };
        let mut days = [false; 7];
        if fields[4] == "*" {
            days.fill(true);
        } else {
            for range in fields[4].split(',') {
                if let Some((start, end)) = range.split_once('-') {
                    let start = day_number(start)?;
                    let end = day_number(end)?;
                    if start > end {
                        return Err(invalid("Invalid cron weekday range"));
                    }
                    days[start..=end].fill(true);
                } else {
                    days[day_number(range)?] = true;
                }
            }
        }
        if hours.iter().filter(|h| **h).count() * days.iter().filter(|d| **d).count() < 4 {
            return Err(invalid("Event window must total at least four hours"));
        }
        row.as_object_mut().unwrap().remove("timeRangeSet");
        row["cronExpression"] = json!(cron);
    }
    if !ranges.is_empty() {
        let mut occupied = [false; 168];
        let mut result = vec![];
        for range in ranges {
            let day = |key| -> Result<usize, Error> {
                DAYS.iter()
                    .position(|day| *day == text(&range, key))
                    .ok_or_else(|| invalid("Invalid weekday"))
            };
            let hour = |key| -> Result<usize, Error> {
                required(&range, key)?
                    .parse::<usize>()
                    .ok()
                    .filter(|hour| *hour < 24)
                    .ok_or_else(|| invalid("Hours must be between 0 and 23"))
            };
            let start_hour = hour("StartHour")?;
            let end_hour = hour("EndHour")?;
            let start = day("StartWeekDay")? * 24 + start_hour;
            let end = day("EndWeekDay")? * 24 + end_hour;
            let duration = (end + 168 - start) % 168;
            if duration < 2 {
                return Err(invalid("Time ranges must span at least two hours"));
            }
            for offset in 0..duration {
                occupied[(start + offset) % 168] = true;
            }
            result.push(json!({"startWeekDay":range["StartWeekDay"],"startHour":start_hour,"endWeekDay":range["EndWeekDay"],"endHour":end_hour}));
        }
        if occupied.iter().filter(|hour| **hour).count() < 4 {
            return Err(invalid("Event window must total at least four hours"));
        }
        row.as_object_mut().unwrap().remove("cronExpression");
        row["timeRangeSet"] = json!(result);
    }
    Ok(())
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action.ends_with("InstanceEventNotificationAttributes") {
        return notifications::control(db, ctx, action, input);
    }
    if action == "DescribeInstanceEventWindows" {
        return describe(db, ctx, input);
    }
    let creating = action == "CreateInstanceEventWindow";
    let id = if creating {
        new_id("iew")
    } else {
        required(input, "InstanceEventWindowId")?.to_owned()
    };
    let mut row = if creating {
        if list(db, ctx, KIND)?.len() >= 200 {
            return Err(Error::new(
                "InstanceEventWindowLimitExceeded",
                "At most 200 event windows are allowed per Region",
            ));
        }
        json!({"instanceEventWindowId":id,"state":"active","tagSet":tags(input,KIND)?,"associationTarget":{"instanceIdSet":[],"dedicatedHostIdSet":[],"tagSet":[]}})
    } else {
        load(db, ctx, KIND, &id)?
    };
    match action {
        "CreateInstanceEventWindow" | "ModifyInstanceEventWindow" => {
            if let Some(name) = input.get("Name") {
                row["name"] = name.clone();
            }
            schedule(input, &mut row, creating)?;
        }
        "DeleteInstanceEventWindow" => {
            if row["associationTarget"]
                .as_object()
                .unwrap()
                .values()
                .any(|v| v.as_array().is_some_and(|v| !v.is_empty()))
                && !boolean(input["ForceDelete"].as_str().unwrap_or("false"))?
            {
                return Err(Error::new(
                    "IncorrectState",
                    "Disassociate targets or specify ForceDelete",
                ));
            }
            remove(db, ctx, KIND, &id)?;
            return Ok(
                json!({"instanceEventWindowState":{"instanceEventWindowId":id,"state":"deleted"}}),
            );
        }
        "AssociateInstanceEventWindow" | "DisassociateInstanceEventWindow" => {
            let instances = values(input, "AssociationTarget.InstanceId")
                .into_iter()
                .map(Value::String)
                .collect::<Vec<_>>();
            let hosts = values(input, "AssociationTarget.DedicatedHostId")
                .into_iter()
                .map(Value::String)
                .collect::<Vec<_>>();
            let target_tags = indexed(input, "AssociationTarget.InstanceTag").iter().map(|tag| Ok(json!({"key":required(tag,"Key")?,"value":tag["Value"].as_str().unwrap_or_default()}))).collect::<Result<Vec<_>,Error>>()?;
            let targets = [
                ("instanceIdSet", instances),
                ("dedicatedHostIdSet", hosts),
                ("tagSet", target_tags),
            ];
            if targets.iter().filter(|(_, v)| !v.is_empty()).count() != 1 {
                return Err(invalid("Specify exactly one association target type"));
            }
            let (key, targets) = targets.into_iter().find(|(_, v)| !v.is_empty()).unwrap();
            let associate = action == "AssociateInstanceEventWindow";
            if associate {
                if row["associationTarget"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .any(|(k, v)| k != key && v.as_array().is_some_and(|v| !v.is_empty()))
                {
                    return Err(invalid("An event window can have only one target type"));
                }
                for target in &targets {
                    if key == "instanceIdSet" {
                        let instance = load(db, ctx, "instance", target.as_str().unwrap())?;
                        if instance["placement"]["hostId"]
                            .as_str()
                            .is_some_and(|v| !v.is_empty())
                        {
                            return Err(invalid(
                                "Use the Dedicated Host ID for an instance on a Dedicated Host",
                            ));
                        }
                    } else if key == "dedicatedHostIdSet" {
                        let host = load(db, ctx, "host", target.as_str().unwrap())?;
                        if host["state"] != "available" {
                            return Err(Error::new("IncorrectState", "Host must be available"));
                        }
                    }
                }
                for other in list(db, ctx, KIND)? {
                    if other["instanceEventWindowId"] != id
                        && other["associationTarget"][key]
                            .as_array()
                            .is_some_and(|v| targets.iter().any(|t| v.contains(t)))
                    {
                        return Err(invalid(
                            "Target is already associated with another event window",
                        ));
                    }
                }
            }
            let current = row["associationTarget"][key].as_array_mut().unwrap();
            for target in targets {
                if associate {
                    if !current.contains(&target) {
                        current.push(target);
                    }
                } else {
                    current.retain(|v| *v != target);
                }
            }
        }
        _ => return Err(Error::unsupported(action)),
    }
    save(db, ctx, KIND, &id, &row)?;
    Ok(json!({"instanceEventWindow":row}))
}

fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let ids = values(input, "InstanceEventWindowId");
    if let Some(max) = input["MaxResults"].as_str() {
        if !ids.is_empty()
            || !max
                .parse::<usize>()
                .ok()
                .is_some_and(|v| (20..=500).contains(&v))
        {
            return Err(invalid(
                "MaxResults must be between 20 and 500 and cannot accompany IDs",
            ));
        }
    }
    let mut rows = if ids.is_empty() {
        list(db, ctx, KIND)?
    } else {
        ids.iter()
            .map(|id| load(db, ctx, KIND, id))
            .collect::<Result<Vec<_>, _>>()?
    };
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        if !matches!(
            name,
            "event-window-name"
                | "instance-id"
                | "dedicated-host-id"
                | "instance-tag"
                | "instance-tag-key"
                | "instance-tag-value"
                | "tag-key"
                | "tag-value"
        ) && !name.starts_with("tag:")
        {
            return Err(invalid("Unknown event window filter"));
        }
        let patterns = values(&filter, "Value")
            .iter()
            .map(|value| glob::Pattern::new(value).map_err(|_| invalid("Invalid filter pattern")))
            .collect::<Result<Vec<_>, _>>()?;
        rows.retain(|row| {
            let candidates: Vec<String> = match name {
                "event-window-name" => vec![text(row, "name").to_owned()],
                "instance-id" | "dedicated-host-id" => {
                    row["associationTarget"][if name == "instance-id" {
                        "instanceIdSet"
                    } else {
                        "dedicatedHostIdSet"
                    }]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
                }
                _ => {
                    let tags = if name.starts_with("instance-tag") {
                        &row["associationTarget"]["tagSet"]
                    } else {
                        &row["tagSet"]
                    };
                    tags.as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|tag| match name {
                            "instance-tag" => {
                                Some(format!("{}={}", text(tag, "key"), text(tag, "value")))
                            }
                            "tag-key" | "instance-tag-key" => Some(text(tag, "key").to_owned()),
                            "tag-value" | "instance-tag-value" => {
                                Some(text(tag, "value").to_owned())
                            }
                            _ => (name.strip_prefix("tag:") == Some(text(tag, "key")))
                                .then(|| text(tag, "value").to_owned()),
                        })
                        .collect()
                }
            };
            candidates
                .iter()
                .any(|value| patterns.iter().any(|pattern| pattern.matches(value)))
        });
    }
    endpoints::page(rows, input, "instanceEventWindowSet")
}
