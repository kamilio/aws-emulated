use super::*;

pub(super) fn alarm_type(alarm: &Value) -> &'static str {
    if alarm.get("AlarmRule").is_some() {
        "CompositeAlarm"
    } else if alarm.get("ScheduledQueryConfiguration").is_some()
        || alarm["Trigger"].get("ScheduledQueryConfiguration").is_some() {
        "LogAlarm"
    } else {
        "MetricAlarm"
    }
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationError", message)
}
pub(super) fn reference(ctx: &Context, value: &str) -> String {
    value
        .strip_prefix(&format!(
            "arn:{}:cloudwatch:{}:{}:alarm:",
            ctx.partition(),
            ctx.region,
            ctx.account
        ))
        .unwrap_or(value)
        .to_owned()
}
pub(super) fn all(db: &Connection, ctx: &Context) -> Result<BTreeMap<String, Value>, Error> {
    let mut stmt = db.prepare(
        "SELECT name,document FROM cloudwatch_alarms WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    stmt.query_map(params![ctx.account, ctx.region], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?
    .map(|r| {
        let (name, value) = r?;
        Ok((name, serde_json::from_str(&value)?))
    })
    .collect()
}
fn references(ctx: &Context, alarm: &Value) -> Result<Vec<String>, Error> {
    alarm
        .get("AlarmRule")
        .and_then(Value::as_str)
        .map(rule::parse)
        .transpose()
        .map(|r| {
            r.map(|r| r.references.iter().map(|s| reference(ctx, s)).collect())
                .unwrap_or_default()
        })
}
pub(super) fn related(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Option<HashSet<String>>, Error> {
    let field = if input.get("ChildrenOfAlarmName").is_some() {
        "ChildrenOfAlarmName"
    } else if input.get("ParentsOfAlarmName").is_some() {
        "ParentsOfAlarmName"
    } else {
        return Ok(None);
    };
    if input
        .as_object()
        .expect("input")
        .keys()
        .any(|k| ![field, "MaxRecords", "NextToken"].contains(&k.as_str()))
    {
        return Err(invalid(format!(
            "{field} cannot be combined with other filters"
        )));
    }
    let name = text(input, field, 255)?;
    let alarms = all(db, ctx)?;
    let mut result = HashSet::new();
    if field == "ChildrenOfAlarmName" {
        if let Some(alarm) = alarms.get(&name) {
            result.extend(references(ctx, alarm)?);
        }
    } else {
        for (parent, alarm) in &alarms {
            if references(ctx, alarm)?.contains(&name) {
                result.insert(parent.clone());
            }
        }
    }
    result.remove(&name);
    Ok(Some(result))
}
pub(super) fn notification_children(
    db: &Connection,
    ctx: &Context,
    alarm: &Value,
) -> Result<Value, Error> {
    let mut children = Vec::new();
    let mut seen = HashSet::new();
    for name in references(ctx, alarm)? {
        if !seen.insert(name.clone()) {
            continue;
        }
        match load(db,ctx,&name) {
            Ok(child) => children.push(json!({"Arn":child["AlarmArn"],"State":{"Value":child["StateValue"],"Timestamp":iso(child["StateTransitionedTimestamp"].as_f64().unwrap_or(0.0))}})),
            Err(e) if e.code == "ResourceNotFound" => {},
            Err(e) => return Err(e),
        }
    }
    Ok(json!(children))
}
pub(super) fn validate_delete(
    db: &Connection,
    ctx: &Context,
    names: &[String],
) -> Result<(), Error> {
    let alarms = all(db, ctx)?;
    let requested: HashSet<_> = names.iter().collect();
    if alarms
        .iter()
        .filter(|(n, a)| requested.contains(n) && alarm_type(a) == "CompositeAlarm")
        .count()
        > 1
    {
        return Err(invalid(
            "Only one composite alarm can be deleted in a single request",
        ));
    }
    let mut referenced = HashSet::new();
    for alarm in alarms.values() {
        referenced.extend(references(ctx, alarm)?);
        if let Some(suppressor) = alarm["ActionsSuppressor"].as_str() {
            referenced.insert(reference(ctx,suppressor));
        }
    }
    let blocked: Vec<_> = names
        .iter()
        .filter(|n| alarms.contains_key(*n) && referenced.contains(*n))
        .collect();
    if !blocked.is_empty() {
        return Err(invalid(format!(
            "Alarms referenced by composite alarms cannot be deleted: {blocked:?}"
        )));
    }
    Ok(())
}
pub(in crate::cloudwatch) fn put(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    let name = text(input, "AlarmName", 255)?;
    let rule_text = input["AlarmRule"]
        .as_str()
        .ok_or_else(|| invalid("AlarmRule is required"))?;
    let parsed = rule::parse(rule_text)?;
    for field in ["ActionConfiguration"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!("CloudWatch composite {field}")));
        }
    }
    let alarms = all(db, ctx)?;
    let existing = alarms.get(&name);
    if existing.is_some_and(|a| alarm_type(a) != "CompositeAlarm") {
        return Err(invalid(
            "An alarm of a different type already has this name",
        ));
    }
    let children: HashSet<_> = parsed
        .references
        .iter()
        .map(|s| reference(ctx, s))
        .collect();
    if children.len() > 100 {
        return Err(Error::new(
            "LimitExceeded",
            "A composite alarm can reference at most 100 alarms",
        ));
    }
    let mut parents = BTreeMap::<String, usize>::new();
    for (parent, alarm) in &alarms {
        if parent != &name {
            for child in references(ctx, alarm)?.into_iter().collect::<HashSet<_>>() {
                *parents.entry(child).or_default() += 1;
            }
        }
    }
    for child in &children {
        if !alarms.contains_key(child) {
            return Err(invalid(format!(
                "AlarmRule references a missing alarm: {child}"
            )));
        }
        if parents.get(child).copied().unwrap_or(0) >= 150 {
            return Err(Error::new(
                "LimitExceeded",
                "An alarm can have at most 150 composite parents",
            ));
        }
    }
    let enabled = input
        .get("ActionsEnabled")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("ActionsEnabled must be a boolean"))
        })
        .transpose()?
        .unwrap_or(true);
    let mut alarm = json!({"AlarmName":name,"AlarmArn":format!("arn:{}:cloudwatch:{}:{}:alarm:{name}",ctx.partition(),ctx.region,ctx.account),"AlarmRule":rule_text,"ActionsEnabled":enabled,"AlarmConfigurationUpdatedTimestamp":now()});
    suppression::validate(ctx,input,&alarms,&mut alarm)?;
    if let Some(description) = input.get("AlarmDescription") {
        if !description
            .as_str()
            .is_some_and(|s| s.chars().count() <= 1024)
        {
            return Err(invalid("AlarmDescription must be at most 1024 characters"));
        }
        alarm["AlarmDescription"] = description.clone();
    }
    let prefix = format!(
        "arn:{}:sns:{}:",
        ctx.partition(),
        ctx.region
    );
    for field in ["AlarmActions", "OKActions", "InsufficientDataActions"] {
        let actions = input.get(field).cloned().unwrap_or(json!([]));
        for action in actions
            .as_array()
            .filter(|v| v.len() <= 5)
            .ok_or_else(|| invalid("At most 5 actions are allowed per state"))?
        {
            if !action
                .as_str()
                .and_then(|a|a.strip_prefix(&prefix)).and_then(|v|v.split_once(':'))
                .is_some_and(|(account,name)|account.len()==12 && account.bytes().all(|b|b.is_ascii_digit()) && !name.is_empty() && !name.contains(':'))
            {
                return Err(Error::unsupported(
                    "Composite alarms support SNS actions in their region",
                ));
            }
        }
        alarm[field] = actions;
    }
    let tags = super::super::dashboards::tags(input.get("Tags"))?;
    if let Some(existing) = existing {
        for field in [
            "StateValue",
            "StateReason",
            "StateReasonData",
            "StateUpdatedTimestamp",
            "StateTransitionedTimestamp",
            "ActionsSuppressedBy",
            "ActionsSuppressedReason",
        ] {
            if let Some(value) = existing.get(field) {
                alarm[field] = value.clone();
            }
        }
    } else {
        alarm["StateValue"] = json!("INSUFFICIENT_DATA");
        alarm["StateReason"] = json!("Unchecked: Initial alarm creation");
        alarm["StateUpdatedTimestamp"] = json!(now());
        alarm["StateTransitionedTimestamp"] = alarm["StateUpdatedTimestamp"].clone();
    }
    db.execute("INSERT INTO cloudwatch_alarms(account,region,name,document,tags,remote_sns) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,name,alarm.to_string(),serde_json::to_string(&tags)?,discovery && !cfg!(feature="sns")])?;
    if existing.is_none() { mute::reconcile(db,ctx)?; }
    suppression::configure(db,ctx,&alarm,existing)?;
    history(
        db,
        ctx,
        &name,
        "ConfigurationUpdate",
        if existing.is_some() {
            "Alarm updated"
        } else {
            "Alarm created"
        },
        json!({"version":"1.0","type":if existing.is_some(){"Update"}else{"Create"},"updatedAlarm":alarm}),
    )?;
    propagate(db, ctx, HashSet::new(), Some((&name, existing.is_none())))?;
    Ok(json!({}))
}

// Iterative graph traversal keeps long dependency chains off the request thread's stack.
// Strongly connected components identify every cycle, including short-circuited branches.
fn order(graph: &[Vec<usize>]) -> (Vec<usize>, HashSet<usize>) {
    let mut seen = HashSet::new();
    let mut finished = Vec::new();
    let mut reverse = vec![Vec::new(); graph.len()];
    for (parent, children) in graph.iter().enumerate() {
        for &child in children {
            reverse[child].push(parent);
        }
    }
    for root in 0..graph.len() {
        if !seen.insert(root) {
            continue;
        }
        let mut stack = vec![(root, 0)];
        while let Some((node, next)) = stack.last_mut() {
            if let Some(&child) = graph[*node].get(*next) {
                *next += 1;
                if seen.insert(child) {
                    stack.push((child, 0));
                }
            } else {
                finished.push(*node);
                stack.pop();
            }
        }
    }
    seen.clear();
    let mut cycles = HashSet::new();
    for &root in finished.iter().rev() {
        if !seen.insert(root) {
            continue;
        }
        let mut component = Vec::new();
        let mut pending = vec![root];
        while let Some(node) = pending.pop() {
            component.push(node);
            for &parent in &reverse[node] {
                if seen.insert(parent) {
                    pending.push(parent);
                }
            }
        }
        if component.len() > 1 || graph[root].contains(&root) {
            cycles.extend(component);
        }
    }
    (finished, cycles)
}

pub(super) fn propagate(
    db: &Connection,
    ctx: &Context,
    mut changed: HashSet<String>,
    updated: Option<(&str, bool)>,
) -> Result<(), Error> {
    let mut alarms = all(db, ctx)?;
    let rules = alarms
        .iter()
        .filter_map(|(name, a)| {
            a["AlarmRule"]
                .as_str()
                .map(|r| Ok((name.clone(), rule::parse(r)?)))
        })
        .collect::<Result<BTreeMap<_, _>, Error>>()?;
    if rules.is_empty() {
        return suppression::settle(db,ctx);
    }
    let names: Vec<_> = rules.keys().cloned().collect();
    let indices: BTreeMap<_, _> = names
        .iter()
        .enumerate()
        .map(|(i, n)| (n.clone(), i))
        .collect();
    let graph: Vec<Vec<usize>> = names
        .iter()
        .map(|n| {
            rules[n]
                .references
                .iter()
                .filter_map(|r| indices.get(&reference(ctx, r)).copied())
                .collect()
        })
        .collect();
    let (ordered, cycles) = order(&graph);
    let mut stmt = db.prepare("SELECT name,MAX(id) FROM cloudwatch_alarm_history WHERE account=?1 AND region=?2 AND (kind='StateUpdate' OR (kind='ConfigurationUpdate' AND json_extract(data,'$.type')='Create')) GROUP BY name")?;
    let mut sequences = stmt
        .query_map(params![ctx.account, ctx.region], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        })?
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let manual = changed.clone();
    for index in ordered {
        let name = &names[index];
        if cycles.contains(&index) || manual.contains(name) {
            continue;
        }
        let rule = &rules[name];
        let update = updated.filter(|(n, _)| *n == name);
        let changed_children: Vec<_> = rule
            .references
            .iter()
            .map(|r| reference(ctx, r))
            .filter(|r| changed.contains(r))
            .collect();
        if update.is_none() && changed_children.is_empty() {
            continue;
        }
        let states = |r: &str| {
            alarms
                .get(&reference(ctx, r))
                .and_then(|a| a["StateValue"].as_str())
                .map(str::to_owned)
        };
        let result = rule.expression.evaluate(&states);
        let state = if result { "ALARM" } else { "OK" };
        if alarms[name]["StateValue"] == state {
            continue;
        }
        let reason = if let Some((_, created)) = update {
            format!(
                "{} {} {state}",
                required(&alarms[name], "AlarmArn")?,
                if created {
                    "was created and its alarm rule evaluates to"
                } else {
                    "was updated and its new alarm rule evaluates to"
                }
            )
        } else {
            let child = changed_children
                .iter()
                .filter_map(|n| alarms.get(n).map(|a| (n, a)))
                .max_by_key(|(n, _)| sequences.get(*n).copied().unwrap_or(0));
            let Some((_, child)) = child else {
                continue;
            };
            let date = chrono::DateTime::from_timestamp(
                child["StateTransitionedTimestamp"].as_f64().unwrap_or(0.0) as i64,
                0,
            )
            .expect("timestamp");
            format!(
                "{} transitioned to {} at {}",
                required(child, "AlarmArn")?,
                required(child, "StateValue")?,
                date.format("%A %-d %B, %Y %H:%M:%S UTC")
            )
        };
        let mut agreeing = HashSet::new();
        rule.expression.agreeing(&states, result, &mut agreeing);
        let mut selected: HashSet<String> = HashSet::new();
        // Preserve rule order when two children have no history (legacy state).
        let mut children: Vec<_> = rule
            .references
            .iter()
            .filter(|r| agreeing.contains(*r))
            .map(|r| reference(ctx, r))
            .filter(|n| selected.insert(n.clone()))
            .filter(|n| {
                update.is_some()
                    || sequences.get(n).copied().unwrap_or(0)
                        > sequences.get(name).copied().unwrap_or(0)
            })
            .filter_map(|n| alarms.get(&n).map(|a| (n, a)))
            .collect();
        children.sort_by_key(|(n, _)| std::cmp::Reverse(sequences.get(n).copied().unwrap_or(0)));
        let mut entries = Vec::new();
        for (_, child) in children {
            let date = chrono::DateTime::from_timestamp_millis(
                (child["StateTransitionedTimestamp"].as_f64().unwrap_or(0.0) * 1000.0) as i64,
            )
            .expect("timestamp");
            entries.push(json!({"arn":child["AlarmArn"],"state":{"value":child["StateValue"],"timestamp":date.format("%Y-%m-%dT%H:%M:%S%.3f%z").to_string()}}));
            if json!({"triggeringAlarms":entries})
                .to_string()
                .chars()
                .count()
                > 4000
            {
                entries.pop();
                break;
            }
        }
        let alarm = alarms.get_mut(name).expect("alarm");
        transition_inner(
            db,
            ctx,
            alarm,
            state,
            &reason,
            Some(json!({"triggeringAlarms":entries}).to_string()),
        )?;
        sequences.insert(name.clone(),db.query_row("SELECT MAX(id) FROM cloudwatch_alarm_history WHERE account=?1 AND region=?2 AND name=?3 AND kind='StateUpdate'",params![ctx.account,ctx.region,name],|r|r.get(0))?);
        changed.insert(name.clone());
    }
    suppression::settle(db,ctx)
}
