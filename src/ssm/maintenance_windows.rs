use super::*;
pub(crate) mod history;
#[cfg(feature = "lambda")]
mod lambda;
mod runtime;
mod targets;
mod tasks;
mod timing;
pub use runtime::Worker;
pub(crate) use timing::next;

const WINDOW_FIELDS: &[&str] = &[
    "Name",
    "Description",
    "StartDate",
    "EndDate",
    "Schedule",
    "ScheduleTimezone",
    "ScheduleOffset",
    "Duration",
    "Cutoff",
    "AllowUnassociatedTargets",
    "Enabled",
];
const TARGET_FIELDS: &[&str] = &["Targets", "OwnerInformation", "Name", "Description"];

fn missing() -> Error {
    Error::new(
        "DoesNotExistException",
        "Maintenance window, target or task does not exist",
    )
}
pub(super) fn timestamp() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let row: Option<String> = db.query_row("SELECT document FROM ssm_maintenance_windows WHERE account=?1 AND region=?2 AND window_id=?3", params![ctx.account,ctx.region,id], |r| r.get(0)).optional()?;
    row.map(|s| serde_json::from_str(&s).map_err(Error::from))
        .transpose()?
        .ok_or_else(missing)
}
fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO ssm_maintenance_windows VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,window_id) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,required(doc,"WindowId")?,doc.to_string()])?;
    Ok(())
}
fn project(doc: &Value, fields: &[&str]) -> Value {
    Value::Object(
        doc.as_object()
            .expect("document")
            .iter()
            .filter(|(k, _)| fields.contains(&k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    )
}
fn validate(action: &str, input: &Value) -> Result<(), Error> {
    for (key, min, max) in [
        ("Name", 3, 128),
        ("Description", 1, 128),
        ("OwnerInformation", 1, 128),
        ("Schedule", 1, 256),
        ("ClientToken", 1, 64),
    ] {
        if let Some(v) = input.get(key) {
            let s = v
                .as_str()
                .filter(|s| (min..=max).contains(&s.chars().count()))
                .ok_or_else(|| invalid(format!("Invalid {key}")))?;
            if key == "Name"
                && !s
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
            {
                return Err(invalid("Invalid Name"));
            }
        }
    }
    for (key, min, max) in [
        ("Duration", 1, 24),
        ("Cutoff", 0, 23),
        ("ScheduleOffset", 1, 6),
    ] {
        if let Some(v) = input.get(key) {
            if !v.as_u64().is_some_and(|n| (min..=max).contains(&n)) {
                return Err(invalid(format!("Invalid {key}")));
            }
        }
    }
    for key in ["AllowUnassociatedTargets", "Enabled", "Replace", "Safe"] {
        if input.get(key).is_some_and(|v| !v.is_boolean()) {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    for key in ["StartDate", "EndDate", "ScheduleTimezone"] {
        if input.get(key).is_some_and(|v| !v.is_string()) {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    if let Some(v) = input.get("WindowId") {
        let s = v.as_str().unwrap_or("");
        if s.len() != 20
            || !s.starts_with("mw-")
            || !s[3..]
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid("Invalid WindowId"));
        }
    }
    for key in ["WindowTargetId", "WindowTaskId"] {
        if let Some(v) = input.get(key) {
            if v.as_str()
                .is_none_or(|s| s.len() != 36 || uuid::Uuid::parse_str(s).is_err())
            {
                return Err(invalid(format!("Invalid {key}")));
            }
        }
    }
    if matches!(
        action,
        "RegisterTargetWithMaintenanceWindow"
            | "DescribeMaintenanceWindowsForTarget"
            | "DescribeMaintenanceWindowSchedule"
    ) && let Some(v) = input.get("ResourceType")
    {
        if v != "INSTANCE" && v != "RESOURCE_GROUP" {
            return Err(invalid("Invalid ResourceType"));
        }
    }
    if let Some(v) = input.get("Targets") {
        let entries = v
            .as_array()
            .filter(|a| a.len() <= 5)
            .ok_or_else(|| invalid("Invalid Targets"))?;
        for entry in entries {
            let key = required(entry, "Key")?;
            if key.len() > 163 {
                return Err(invalid("Invalid target key"));
            }
            let values = entry["Values"]
                .as_array()
                .filter(|a| a.len() <= 50)
                .ok_or_else(|| invalid("Invalid target Values"))?;
            if values.iter().any(|v| !v.is_string()) {
                return Err(invalid("Invalid target value"));
            }
        }
    }
    Ok(())
}
fn merge(doc: &mut Value, input: &Value, fields: &[&str], replace: bool) {
    for &key in fields {
        if let Some(value) = input.get(key) {
            doc[key] = value.clone();
        } else if replace {
            doc.as_object_mut().expect("document").remove(key);
        }
    }
}
fn required_window(input: &Value) -> Result<(), Error> {
    for key in [
        "Name",
        "Schedule",
        "Duration",
        "Cutoff",
        "AllowUnassociatedTargets",
    ] {
        if input.get(key).is_none() {
            return Err(invalid(format!("Missing {key}")));
        }
    }
    Ok(())
}
fn filters(input: &Value, targets: bool) -> Result<Vec<Value>, Error> {
    let Some(v) = input.get("Filters") else {
        return Ok(vec![]);
    };
    let filters = v
        .as_array()
        .filter(|v| v.len() <= 5)
        .ok_or_else(|| invalid("Invalid Filters"))?;
    for f in filters {
        let key = required(f, "Key")?;
        if !(if targets {
            &["Type", "WindowTargetId", "OwnerInformation"][..]
        } else {
            &["Name", "Enabled"][..]
        })
        .contains(&key)
        {
            return Err(invalid("Unsupported filter key"));
        }
        let values = f["Values"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Invalid filter Values"))?;
        if values.iter().any(|v| !v.is_string()) {
            return Err(invalid("Invalid filter value"));
        }
    }
    Ok(filters.clone())
}
fn matches(doc: &Value, filters: &[Value]) -> bool {
    filters.iter().all(|f| {
        let key = f["Key"].as_str().expect("key");
        let actual = if key == "Type" {
            &doc["ResourceType"]
        } else {
            &doc[key]
        };
        f["Values"].as_array().expect("values").iter().any(|v| {
            if key == "Enabled" {
                v.as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case(&actual.to_string()))
            } else {
                actual == v
            }
        })
    })
}
fn paginate(
    ctx: &Context,
    action: &str,
    input: &Value,
    values: Vec<Value>,
    key: &str,
) -> Result<Value, Error> {
    let maximum = if action == "DescribeMaintenanceWindowsForTarget" {
        u64::MAX
    } else {
        100
    };
    if action != "DescribeMaintenanceWindowsForTarget"
        && input
            .get("MaxResults")
            .is_some_and(|v| v.as_u64().is_none_or(|n| n < 10))
    {
        return Err(invalid("MaxResults must be between 10 and 100"));
    }
    let mut paging = input.clone();
    if paging.get("MaxResults").is_none() {
        paging["MaxResults"] = json!(100);
    }
    let mut result = super::page(ctx, action, &paging, values, maximum)?;
    result[key] = result
        .as_object_mut()
        .expect("page")
        .remove("Parameters")
        .expect("values");
    Ok(result)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    validate(action, input)?;
    let token = if matches!(
        action,
        "CreateMaintenanceWindow"
            | "RegisterTargetWithMaintenanceWindow"
            | "RegisterTaskWithMaintenanceWindow"
    ) {
        input.get("ClientToken").and_then(Value::as_str)
    } else {
        None
    };
    if let Some(token) = token {
        let old: Option<(String,String)> = db.query_row("SELECT request,response FROM ssm_maintenance_window_tokens WHERE account=?1 AND region=?2 AND action=?3 AND token=?4", params![ctx.account,ctx.region,action,token], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((request, response)) = old {
            if serde_json::from_str::<Value>(&request)? != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken was used with different parameters",
                ));
            }
            return Ok(serde_json::from_str(&response)?);
        }
    }
    let result = execute(db, ctx, action, input)?;
    if let Some(token) = token {
        db.execute(
            "INSERT INTO ssm_maintenance_window_tokens VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                ctx.account,
                ctx.region,
                action,
                token,
                input.to_string(),
                result.to_string()
            ],
        )?;
    }
    Ok(result)
}
fn execute(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if action == "CreateMaintenanceWindow" {
        required_window(input)?;
        let id = format!("mw-{}", &uuid::Uuid::new_v4().simple().to_string()[..17]);
        let mut doc = json!({"WindowId":id,"Enabled":true,"CreatedDate":timestamp(),"ModifiedDate":timestamp(),"_Targets":[],"Tags":[]});
        merge(&mut doc, input, WINDOW_FIELDS, false);
        if let Some(tags) = input.get("Tags") {
            doc["Tags"] = tag_values(parse_tags(tags)?);
        }
        if doc["Cutoff"].as_u64() >= doc["Duration"].as_u64() {
            return Err(invalid("Cutoff must be less than Duration"));
        }
        next(&doc, timestamp())?;
        save(db, ctx, &doc)?;
        return Ok(json!({"WindowId":id}));
    }
    let schedule = action == "DescribeMaintenanceWindowSchedule";
    if matches!(
        action,
        "DescribeMaintenanceWindows" | "DescribeMaintenanceWindowsForTarget"
    ) || (schedule && input.get("WindowId").is_none())
    {
        let by_target = action != "DescribeMaintenanceWindows";
        let filters = if schedule {
            vec![]
        } else {
            filters(input, false)?
        };
        if by_target && (input.get("Targets").is_none() || input.get("ResourceType").is_none()) {
            return Err(invalid("Targets and ResourceType are required"));
        }
        let mut statement=db.prepare("SELECT document FROM ssm_maintenance_windows WHERE account=?1 AND region=?2 ORDER BY window_id")?;
        let rows = statement
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut values = vec![];
        for row in rows {
            let mut doc: Value = serde_json::from_str(&row)?;
            if !matches(&doc, &filters) {
                continue;
            }
            if by_target {
                let found =
                    doc["_Targets"]
                        .as_array()
                        .expect("targets")
                        .iter()
                        .any(|t| {
                            t["ResourceType"] == input["ResourceType"]
                                && input["Targets"].as_array().expect("validated").iter().all(
                                    |query| {
                                        t["Targets"].as_array().expect("targets").iter().any(
                                            |stored| {
                                                stored["Key"] == query["Key"]
                                                    && query["Values"]
                                                        .as_array()
                                                        .expect("values")
                                                        .iter()
                                                        .any(|v| {
                                                            stored["Values"]
                                                                .as_array()
                                                                .expect("values")
                                                                .contains(v)
                                                        })
                                            },
                                        )
                                    },
                                )
                        });
                if found {
                    values.push(if schedule {
                        doc
                    } else {
                        project(&doc, &["WindowId", "Name"])
                    });
                }
            } else {
                timing::annotate(&mut doc)?;
                doc.as_object_mut()
                    .expect("document")
                    .retain(|k, _| !k.starts_with('_'));
                for key in [
                    "Tags",
                    "CreatedDate",
                    "ModifiedDate",
                    "AllowUnassociatedTargets",
                ] {
                    doc.as_object_mut().expect("document").remove(key);
                }
                values.push(doc);
            }
        }
        if schedule {
            return timing::describe(ctx, input, &values);
        }
        return paginate(ctx, action, input, values, "WindowIdentities");
    }
    let id = required(
        input,
        if action.ends_with("Resource") {
            "ResourceId"
        } else {
            "WindowId"
        },
    )?;
    if action == "DeleteMaintenanceWindow" {
        db.execute(
            "DELETE FROM ssm_maintenance_windows WHERE account=?1 AND region=?2 AND window_id=?3",
            params![ctx.account, ctx.region, id],
        )?;
        return Ok(json!({"WindowId":id}));
    }
    let mut doc = load(db, ctx, id)?;
    if tasks::is_action(action) {
        return tasks::handle(db, ctx, action, input, &mut doc);
    }
    match action {
        "DescribeMaintenanceWindowSchedule" => timing::describe(ctx, input, &[doc]),
        "GetMaintenanceWindow" => {
            timing::annotate(&mut doc)?;
            doc.as_object_mut()
                .expect("document")
                .retain(|k, _| !k.starts_with('_'));
            doc.as_object_mut().expect("document").remove("Tags");
            Ok(doc)
        }
        "UpdateMaintenanceWindow" => {
            let replace = input["Replace"] == true;
            if replace {
                required_window(input)?;
            }
            let enabled = doc["Enabled"].clone();
            merge(&mut doc, input, WINDOW_FIELDS, replace);
            if doc.get("Enabled").is_none() {
                doc["Enabled"] = enabled;
            }
            if doc["Cutoff"].as_u64() >= doc["Duration"].as_u64() {
                return Err(invalid("Cutoff must be less than Duration"));
            }
            next(&doc, timestamp())?;
            doc["ModifiedDate"] = json!(timestamp());
            if replace
                || [
                    "Schedule",
                    "ScheduleOffset",
                    "ScheduleTimezone",
                    "Enabled",
                    "StartDate",
                    "EndDate",
                ]
                .iter()
                .any(|key| input.get(key).is_some())
            {
                doc.as_object_mut().expect("document").remove("_Due");
            }
            save(db, ctx, &doc)?;
            let mut result = project(&doc, WINDOW_FIELDS);
            result["WindowId"] = json!(id);
            Ok(result)
        }
        "DescribeMaintenanceWindowTargets" => {
            let filters = filters(input, true)?;
            let values = doc["_Targets"]
                .as_array()
                .expect("targets")
                .iter()
                .filter(|t| matches(t, &filters))
                .cloned()
                .collect();
            paginate(ctx, action, input, values, "Targets")
        }
        "RegisterTargetWithMaintenanceWindow" => {
            required(input, "ResourceType")?;
            if input.get("Targets").is_none() {
                return Err(invalid("Missing Targets"));
            }
            let target_id = uuid::Uuid::new_v4().to_string();
            let mut target = project(input, TARGET_FIELDS);
            target["WindowId"] = json!(id);
            target["WindowTargetId"] = json!(target_id);
            target["ResourceType"] = input["ResourceType"].clone();
            doc["_Targets"]
                .as_array_mut()
                .expect("targets")
                .push(target);
            save(db, ctx, &doc)?;
            Ok(json!({"WindowTargetId":target_id}))
        }
        "DeregisterTargetFromMaintenanceWindow" | "UpdateMaintenanceWindowTarget" => {
            let target_id = required(input, "WindowTargetId")?;
            if action == "DeregisterTargetFromMaintenanceWindow"
                && input["Safe"] == true
                && tasks::references(&doc, target_id)
            {
                return Err(Error::new(
                    "TargetInUseException",
                    "Target is referenced by a maintenance window task",
                ));
            }
            let targets = doc["_Targets"].as_array_mut().expect("targets");
            let index = targets
                .iter()
                .position(|t| t["WindowTargetId"] == target_id)
                .ok_or_else(missing)?;
            let result = if action == "DeregisterTargetFromMaintenanceWindow" {
                targets.remove(index);
                json!({"WindowId":id,"WindowTargetId":target_id})
            } else {
                if input["Replace"] == true && input.get("Targets").is_none() {
                    return Err(invalid("Missing Targets"));
                }
                merge(
                    &mut targets[index],
                    input,
                    TARGET_FIELDS,
                    input["Replace"] == true,
                );
                let mut result = targets[index].clone();
                result
                    .as_object_mut()
                    .expect("target")
                    .remove("ResourceType");
                result
            };
            save(db, ctx, &doc)?;
            Ok(result)
        }
        "AddTagsToResource" | "RemoveTagsFromResource" | "ListTagsForResource" => {
            let mut tags = parse_tags(&doc["Tags"])?;
            if action == "AddTagsToResource" {
                tags.extend(parse_tags(&input["Tags"])?);
            }
            if action == "RemoveTagsFromResource" {
                for key in names(input, "TagKeys", 50)? {
                    tags.remove(&key);
                }
            }
            if tags.len() > 50 {
                return Err(Error::new(
                    "TooManyTagsError",
                    "At most fifty tags are allowed",
                ));
            }
            doc["Tags"] = tag_values(tags);
            save(db, ctx, &doc)?;
            Ok(if action == "ListTagsForResource" {
                json!({"TagList":doc["Tags"]})
            } else {
                json!({})
            })
        }
        _ => Err(Error::unsupported(action)),
    }
}
