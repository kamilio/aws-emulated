use super::*;

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let clock = now();
    let default = json!({"Arn":arn(ctx,"schedule-group","default"),"Name":"default","State":"ACTIVE","CreationDate":clock,"LastModificationDate":clock});
    db.execute("INSERT OR IGNORE INTO scheduler_groups(account,region,name,document,tags) VALUES(?1,?2,'default',?3,'{}')",params![ctx.account,ctx.region,default.to_string()])?;
    let mut request = input.clone();
    request
        .as_object_mut()
        .expect("object")
        .remove("ClientToken");
    let token = input
        .get("ClientToken")
        .map(|v| {
            v.as_str()
                .filter(|v| {
                    !v.is_empty()
                        && v.len() <= 64
                        && v.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
                })
                .ok_or_else(|| invalid("Invalid ClientToken"))
        })
        .transpose()?;
    if let Some(token) = token {
        let cached: Option<(String,String)> = db.query_row("SELECT request,response FROM scheduler_tokens WHERE account=?1 AND region=?2 AND action=?3 AND token=?4 AND expires>?5",params![ctx.account,ctx.region,action,token,clock],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((previous, response)) = cached {
            if previous != serde_json::to_string(&request)? {
                return Err(conflict(
                    "ClientToken was already used for a different request",
                ));
            }
            return Ok(serde_json::from_str(&response)?);
        }
    }
    let result = match action {
        "CreateScheduleGroup" => {
            let name = required(input, "Name")?;
            super::name(name)?;
            match group(db, ctx, name) {
                Ok(_) => return Err(conflict("Schedule group already exists")),
                Err(e) if e.code == "ResourceNotFoundException" => {}
                Err(e) => return Err(e),
            }
            let document = json!({"Arn":arn(ctx,"schedule-group",name),"Name":name,"State":"ACTIVE","CreationDate":clock,"LastModificationDate":clock});
            let tags = input
                .get("Tags")
                .map(super::tags)
                .transpose()?
                .unwrap_or_default();
            db.execute("INSERT INTO scheduler_groups(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,name,document.to_string(),serde_json::to_string(&tags)?])?;
            json!({"ScheduleGroupArn":document["Arn"]})
        }
        "GetScheduleGroup" => group(db, ctx, required(input, "Name")?)?,
        "DeleteScheduleGroup" => {
            let name = required(input, "Name")?;
            if name == "default" {
                return Err(invalid("The default schedule group cannot be deleted"));
            }
            group(db, ctx, name)?;
            db.execute(
                "DELETE FROM scheduler_groups WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            json!({})
        }
        "CreateSchedule" | "UpdateSchedule" => {
            let name = required(input, "Name")?;
            super::name(name)?;
            let group_name = input
                .get("GroupName")
                .map(|_| required(input, "GroupName"))
                .transpose()?
                .unwrap_or("default");
            super::name(group_name)?;
            group(db, ctx, group_name)?;
            let previous = match schedule(db, ctx, group_name, name) {
                Ok(value) => Some(value),
                Err(e) if e.code == "ResourceNotFoundException" => None,
                Err(e) => return Err(e),
            };
            if action == "CreateSchedule" && previous.is_some() {
                return Err(conflict("Schedule already exists"));
            }
            if action == "UpdateSchedule" && previous.is_none() {
                return Err(missing());
            }
            let mut document = json!({"Arn":arn(ctx,"schedule",&format!("{group_name}/{name}")),"Name":name,"GroupName":group_name,"CreationDate":previous.as_ref().map(|v|v["CreationDate"].clone()).unwrap_or(json!(clock)),"LastModificationDate":clock,"State":"ENABLED","ScheduleExpressionTimezone":"UTC","ActionAfterCompletion":"NONE"});
            for field in [
                "ScheduleExpression",
                "StartDate",
                "EndDate",
                "Description",
                "ScheduleExpressionTimezone",
                "State",
                "Target",
                "FlexibleTimeWindow",
                "ActionAfterCompletion",
            ] {
                if let Some(value) = input.get(field) {
                    document[field] = value.clone();
                }
            }
            if input.get("KmsKeyArn").is_some_and(|v| v != "") {
                return Err(Error::unsupported("Scheduler customer-managed encryption"));
            }
            if !matches!(required(&document, "State")?, "ENABLED" | "DISABLED")
                || !matches!(
                    required(&document, "ActionAfterCompletion")?,
                    "NONE" | "DELETE"
                )
            {
                return Err(invalid("Invalid State or ActionAfterCompletion"));
            }
            if document
                .get("Description")
                .is_some_and(|v| !v.as_str().is_some_and(|v| v.chars().count() <= 512))
            {
                return Err(invalid("Description exceeds 512 characters"));
            }
            let window = &document["FlexibleTimeWindow"];
            match required(window, "Mode")? {
                "OFF" if window.get("MaximumWindowInMinutes").is_none() => {}
                "FLEXIBLE"
                    if window["MaximumWindowInMinutes"]
                        .as_u64()
                        .is_some_and(|v| (1..=1440).contains(&v)) => {}
                _ => return Err(invalid("Invalid FlexibleTimeWindow")),
            }
            delivery::validate_target(ctx, &document["Target"])?;
            let initial = timing::first(&document, clock)?;
            let unchanged = previous.as_ref().is_some_and(|old| {
                [
                    "ScheduleExpression",
                    "ScheduleExpressionTimezone",
                    "StartDate",
                    "EndDate",
                    "State",
                ]
                .into_iter()
                .all(|key| old[key] == document[key])
            });
            let due: Option<f64> = if unchanged {
                db.query_row(
                    "SELECT due FROM scheduler_schedules WHERE arn=?1",
                    [required(&document, "Arn")?],
                    |r| r.get(0),
                )?
            } else {
                initial
            };
            let (target_source, dead_letter_source) =
                delivery::sources(db, ctx, &document, previous.as_ref())?;
            db.execute("INSERT INTO scheduler_schedules(arn,account,region,group_name,name,document,due,target_source,dead_letter_source) VALUES(?1,?2,?3,?4,?5,?6,?7,?9,?10) ON CONFLICT(arn) DO UPDATE SET document=excluded.document,due=excluded.due,target_source=excluded.target_source,dead_letter_source=excluded.dead_letter_source,completed=CASE WHEN ?8 THEN scheduler_schedules.completed ELSE 0 END",params![required(&document,"Arn")?,ctx.account,ctx.region,group_name,name,document.to_string(),due,unchanged,target_source,dead_letter_source])?;
            json!({"ScheduleArn":document["Arn"]})
        }
        "GetSchedule" | "DeleteSchedule" => {
            let name = required(input, "Name")?;
            let group = input
                .get("GroupName")
                .map(|_| required(input, "GroupName"))
                .transpose()?
                .unwrap_or("default");
            let document = schedule(db, ctx, group, name)?;
            if action == "GetSchedule" {
                document
            } else {
                db.execute(
                    "DELETE FROM scheduler_schedules WHERE arn=?1",
                    [required(&document, "Arn")?],
                )?;
                json!({})
            }
        }
        "ListScheduleGroups" | "ListSchedules" => {
            let groups = action == "ListScheduleGroups";
            let prefix = input
                .get("NamePrefix")
                .map(|_| required(input, "NamePrefix"))
                .transpose()?
                .unwrap_or("");
            if !prefix.is_empty() {
                super::name(prefix)?;
            }
            if input
                .get("State")
                .is_some_and(|v| v != "ENABLED" && v != "DISABLED")
            {
                return Err(invalid("Invalid State"));
            }
            let sql = if groups {
                "SELECT document FROM scheduler_groups WHERE account=?1 AND region=?2 ORDER BY name"
            } else {
                "SELECT document FROM scheduler_schedules WHERE account=?1 AND region=?2 ORDER BY group_name,name"
            };
            let mut statement = db.prepare(sql)?;
            let records = statement
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            let mut values = Vec::new();
            for record in records {
                let mut value: Value = serde_json::from_str(&record)?;
                if !value["Name"]
                    .as_str()
                    .unwrap_or_default()
                    .starts_with(prefix)
                    || (!groups
                        && (input
                            .get("GroupName")
                            .is_some_and(|v| *v != value["GroupName"])
                            || input.get("State").is_some_and(|v| *v != value["State"])))
                {
                    continue;
                }
                if !groups {
                    value.as_object_mut().expect("schedule").retain(|key, _| {
                        [
                            "Arn",
                            "Name",
                            "GroupName",
                            "State",
                            "CreationDate",
                            "LastModificationDate",
                            "Target",
                        ]
                        .contains(&key.as_str())
                    });
                    value["Target"] = json!({"Arn":value["Target"]["Arn"]});
                }
                values.push(value);
            }
            page(
                ctx,
                action,
                input,
                if groups {
                    "ScheduleGroups"
                } else {
                    "Schedules"
                },
                values,
            )?
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let resource = required(input, "ResourceArn")?;
            let prefix = arn(ctx, "schedule-group", "");
            let name = resource
                .strip_prefix(&prefix)
                .filter(|v| !v.is_empty())
                .ok_or_else(missing)?;
            group(db, ctx, name)?;
            let raw: String = db.query_row(
                "SELECT tags FROM scheduler_groups WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
                |r| r.get(0),
            )?;
            let mut tags: BTreeMap<String, String> = serde_json::from_str(&raw)?;
            if action == "TagResource" {
                tags.extend(super::tags(&input["Tags"])?);
            }
            if action == "UntagResource" {
                for key in input["TagKeys"]
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 200)
                    .ok_or_else(|| invalid("TagKeys is required"))?
                {
                    tags.remove(key.as_str().ok_or_else(|| invalid("Invalid TagKeys"))?);
                }
            }
            if tags.len() > 200 {
                return Err(invalid("At most 200 tags are allowed"));
            }
            if action == "ListTagsForResource" {
                json!({"Tags":tags.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()})
            } else {
                db.execute("UPDATE scheduler_groups SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,serde_json::to_string(&tags)?])?;
                json!({})
            }
        }
        _ => return Err(Error::unsupported(action)),
    };
    if let Some(token) = token {
        db.execute("DELETE FROM scheduler_tokens WHERE expires<=?1", [clock])?;
        db.execute("INSERT INTO scheduler_tokens(account,region,action,token,request,response,expires) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,action,token) DO UPDATE SET request=excluded.request,response=excluded.response,expires=excluded.expires",params![ctx.account,ctx.region,action,token,request.to_string(),result.to_string(),clock+86400.0])?;
    }
    Ok(result)
}
