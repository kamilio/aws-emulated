//! Persisted archives and bounded replay into the normal target delivery outbox.
use super::*;

fn archive(db: &Connection, ctx: &Context, name: &str) -> Result<(i64, Value), Error> {
    let row:Option<(i64,String)>=db.query_row("SELECT id,document FROM eventbridge_archives WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (id, doc) = row.ok_or_else(missing)?;
    Ok((id, serde_json::from_str(&doc)?))
}
fn replay(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM eventbridge_replays WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(missing)?)?)
}
fn save_replay(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE eventbridge_replays SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![
            ctx.account,
            ctx.region,
            required(doc, "ReplayName")?,
            doc.to_string()
        ],
    )?;
    Ok(())
}
fn expired(db: &Connection, clock: f64) -> Result<(), Error> {
    db.execute(
        "DELETE FROM eventbridge_archived_events WHERE expires<=?1",
        [clock],
    )?;
    db.execute(
        "DELETE FROM eventbridge_replays WHERE json_extract(document,'$.ReplayEndTime')<?1",
        [clock - 90.0 * 86400.0],
    )?;
    Ok(())
}
fn describe_archive(db: &Connection, id: i64, mut doc: Value) -> Result<Value, Error> {
    let (count, bytes): (i64, i64) = db.query_row(
        "SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM eventbridge_archived_events WHERE archive=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    doc["EventCount"] = json!(count);
    doc["SizeBytes"] = json!(bytes);
    Ok(doc)
}
fn configured(input: &Value, doc: &mut Value) -> Result<(), Error> {
    if input.get("KmsKeyIdentifier").is_some() {
        return Err(Error::unsupported(
            "EventBridge archive customer-managed encryption",
        ));
    }
    description(input, doc)?;
    if let Some(pattern) = input.get("EventPattern") {
        let raw = pattern
            .as_str()
            .filter(|v| v.len() <= 4096)
            .ok_or_else(|| invalid("EventPattern must be at most 4096 bytes"))?;
        super::pattern::parse(raw)?;
        doc["EventPattern"] = pattern.clone();
    }
    if let Some(days) = input.get("RetentionDays") {
        let days = days
            .as_u64()
            .filter(|v| *v <= i32::MAX as u64)
            .ok_or_else(|| invalid("RetentionDays must be a nonnegative integer"))?;
        doc["RetentionDays"] = json!(days);
    }
    Ok(())
}
fn response(doc: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .filter_map(|key| doc.get(*key).map(|v| ((*key).into(), v.clone())))
            .collect(),
    )
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    expired(db, now())?;
    match action {
        "CreateArchive" | "UpdateArchive" => {
            let n = required(input, "ArchiveName")?;
            name(n, 48)?;
            let creating = action == "CreateArchive";
            let (id, mut doc) = if creating {
                if archive(db, ctx, n).is_ok() {
                    return Err(Error::new(
                        "ResourceAlreadyExistsException",
                        "Archive already exists",
                    ));
                }
                let source = required(input, "EventSourceArn")?;
                if !source.starts_with(&arn(ctx, "event-bus/")) {
                    return Err(missing());
                }
                let selected = bus_name(ctx, Some(&json!(source)))?;
                bus(db, ctx, &selected)?;
                (
                    0,
                    json!({"ArchiveName":n,"ArchiveArn":arn(ctx,&format!("archive/{n}")),"EventSourceArn":source,"State":"ENABLED","CreationTime":now(),"RetentionDays":0}),
                )
            } else {
                archive(db, ctx, n)?
            };
            configured(input, &mut doc)?;
            if creating {
                let selected = bus_name(ctx, doc.get("EventSourceArn"))?;
                db.execute("INSERT INTO eventbridge_archives(account,region,name,bus,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,n,selected,doc.to_string()])?;
            } else {
                db.execute(
                    "UPDATE eventbridge_archives SET document=?2 WHERE id=?1",
                    params![id, doc.to_string()],
                )?;
                if input.get("RetentionDays").is_some() {
                    let days = doc["RetentionDays"].as_i64().unwrap_or(0);
                    db.execute("UPDATE eventbridge_archived_events SET expires=CASE WHEN ?2=0 THEN NULL ELSE received+?2*86400 END WHERE archive=?1",params![id,days])?;
                    expired(db, now())?;
                }
            }
            Ok(response(&doc, &["ArchiveArn", "State", "CreationTime"]))
        }
        "DescribeArchive" => {
            let (id, doc) = archive(db, ctx, required(input, "ArchiveName")?)?;
            describe_archive(db, id, doc)
        }
        "DeleteArchive" => {
            let (id, _) = archive(db, ctx, required(input, "ArchiveName")?)?;
            let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_replays WHERE archive=?1 AND json_extract(document,'$.State') IN ('STARTING','RUNNING'))",[id],|r|r.get(0))?;
            if active {
                return Err(Error::new(
                    "ConcurrentModificationException",
                    "Cancel active replays before deleting the archive",
                ));
            }
            db.execute("DELETE FROM eventbridge_archives WHERE id=?1", [id])?;
            Ok(json!({}))
        }
        "ListArchives" | "ListReplays" => list(db, ctx, action, input),
        "StartReplay" => start(db, ctx, input),
        "DescribeReplay" => replay(db, ctx, required(input, "ReplayName")?),
        "CancelReplay" => {
            let mut doc = replay(db, ctx, required(input, "ReplayName")?)?;
            if !matches!(doc["State"].as_str(), Some("STARTING" | "RUNNING")) {
                return Err(Error::new(
                    "IllegalStatusException",
                    "Only starting or running replays can be cancelled",
                ));
            }
            doc["State"] = json!("CANCELLED");
            doc["ReplayEndTime"] = json!(now());
            save_replay(db, ctx, &doc)?;
            Ok(response(&doc, &["ReplayArn", "State"]))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn list(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let archives = action == "ListArchives";
    if ["NamePrefix", "EventSourceArn", "State"]
        .iter()
        .filter(|key| input.get(**key).is_some())
        .count()
        > 1
    {
        return Err(invalid(
            "Archive and replay list filters are mutually exclusive",
        ));
    }
    for key in ["NamePrefix", "EventSourceArn", "State"] {
        if input.get(key).is_some() {
            required(input, key)?;
        }
    }
    if let Some(prefix) = input["NamePrefix"].as_str() {
        name(prefix, if archives { 48 } else { 64 })?;
    }
    if let Some(state) = input["State"].as_str() {
        let states: &[&str] = if archives {
            &[
                "ENABLED",
                "DISABLED",
                "CREATING",
                "UPDATING",
                "CREATE_FAILED",
                "UPDATE_FAILED",
            ]
        } else {
            &[
                "STARTING",
                "RUNNING",
                "CANCELLING",
                "COMPLETED",
                "CANCELLED",
                "FAILED",
            ]
        };
        if !states.contains(&state) {
            return Err(invalid("Invalid State"));
        }
    }
    let table = if archives {
        "eventbridge_archives"
    } else {
        "eventbridge_replays"
    };
    let mut stmt = db.prepare(&format!(
        "SELECT document FROM {table} WHERE account=?1 AND region=?2 ORDER BY name"
    ))?;
    let docs = stmt
        .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut values = Vec::new();
    for raw in docs {
        let mut doc: Value = serde_json::from_str(&raw)?;
        let key = if archives {
            "ArchiveName"
        } else {
            "ReplayName"
        };
        if input["NamePrefix"]
            .as_str()
            .is_some_and(|p| !doc[key].as_str().unwrap_or("").starts_with(p))
            || ["State", "EventSourceArn"]
                .iter()
                .any(|key| input.get(*key).is_some_and(|v| v != &doc[*key]))
        {
            continue;
        }
        if archives {
            let (id, _) = archive(db, ctx, required(&doc, key)?)?;
            doc = describe_archive(db, id, doc)?;
        }
        values.push(response(
            &doc,
            if archives {
                &[
                    "ArchiveName",
                    "EventSourceArn",
                    "State",
                    "StateReason",
                    "RetentionDays",
                    "SizeBytes",
                    "EventCount",
                    "CreationTime",
                ]
            } else {
                &[
                    "ReplayName",
                    "EventSourceArn",
                    "State",
                    "StateReason",
                    "EventStartTime",
                    "EventEndTime",
                    "EventLastReplayedTime",
                    "ReplayStartTime",
                    "ReplayEndTime",
                ]
            },
        ));
    }
    page(
        ctx,
        action,
        input,
        values,
        if archives { "Archives" } else { "Replays" },
    )
}

fn start(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let n = required(input, "ReplayName")?;
    name(n, 64)?;
    if replay(db, ctx, n).is_ok() {
        return Err(Error::new(
            "ResourceAlreadyExistsException",
            "Replay already exists",
        ));
    }
    let source = required(input, "EventSourceArn")?;
    let archive_name = source
        .strip_prefix(&arn(ctx, "archive/"))
        .ok_or_else(missing)?;
    let (id, archive) = archive(db, ctx, archive_name)?;
    let destination = &input["Destination"];
    if required(destination, "Arn")? != required(&archive, "EventSourceArn")? {
        return Err(invalid(
            "Replay destination must be the archive's source event bus",
        ));
    }
    let selected = bus_name(ctx, destination.get("Arn"))?;
    bus(db, ctx, &selected)?;
    if let Some(filters) = destination.get("FilterArns") {
        let filters = filters
            .as_array()
            .ok_or_else(|| invalid("FilterArns must be an array"))?;
        for value in filters {
            let value = value
                .as_str()
                .ok_or_else(|| invalid("FilterArns must contain rule ARNs"))?;
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus=?3 AND json_extract(document,'$.Arn')=?4)",params![ctx.account,ctx.region,selected,value],|r|r.get(0))?;
            if !exists {
                return Err(missing());
            }
        }
    }
    let time = |key| {
        input[key]
            .as_f64()
            .filter(|v| v.is_finite() && *v >= 0.0)
            .ok_or_else(|| invalid(format!("Invalid {key}")))
    };
    let start = time("EventStartTime")?;
    let end = time("EventEndTime")?;
    if start > end || end > now() {
        return Err(invalid(
            "Replay times must be ordered and not in the future",
        ));
    }
    let active:i64=db.query_row("SELECT COUNT(*) FROM eventbridge_replays WHERE account=?1 AND region=?2 AND json_extract(document,'$.State') IN ('STARTING','RUNNING')",params![ctx.account,ctx.region],|r|r.get(0))?;
    if active >= 10 {
        return Err(Error::new(
            "LimitExceededException",
            "At most ten concurrent replays",
        ));
    }
    let cutoff: i64 = db.query_row(
        "SELECT COALESCE(MAX(sequence),0) FROM eventbridge_archived_events",
        [],
        |r| r.get(0),
    )?;
    let mut doc = json!({"ReplayName":n,"ReplayArn":arn(ctx,&format!("replay/{n}")),"EventSourceArn":source,"Destination":destination,"EventStartTime":start,"EventEndTime":end,"State":"STARTING","ReplayStartTime":now()});
    description(input, &mut doc)?;
    db.execute("INSERT INTO eventbridge_replays(account,region,name,archive,document,cutoff,cursor_time) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,n,id,doc.to_string(),cutoff,start])?;
    Ok(response(&doc, &["ReplayArn", "State", "ReplayStartTime"]))
}

pub(super) fn capture(
    db: &Connection,
    ctx: &Context,
    bus: &str,
    event: &Value,
) -> Result<(), Error> {
    if event.get("replay-name").is_some() {
        return Ok(());
    }
    let mut stmt = db.prepare(
        "SELECT a.id,a.document FROM eventbridge_archives a JOIN eventbridge_buses b ON b.account=a.account AND b.region=a.region AND b.name=a.bus WHERE a.account=?1 AND a.region=?2 AND a.bus=?3",
    )?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region, bus], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        return Ok(());
    }
    let clock = now();
    let time = chrono::DateTime::parse_from_rfc3339(required(event, "time")?)
        .map_err(|_| invalid("Invalid archived event time"))?
        .timestamp_millis() as f64
        / 1000.0;
    let raw = event.to_string();
    for (id, doc) in rows {
        let doc: Value = serde_json::from_str(&doc)?;
        if doc["State"] != "ENABLED" {
            continue;
        }
        if let Some(filter) = doc["EventPattern"].as_str() {
            if !pattern::matches(&pattern::parse(filter)?, event) {
                continue;
            }
        }
        let days = doc["RetentionDays"].as_u64().unwrap_or(0);
        let expires = if days == 0 {
            None
        } else {
            Some(clock + days as f64 * 86400.0)
        };
        db.execute("INSERT OR IGNORE INTO eventbridge_archived_events(archive,event_id,event_time,received,expires,bytes,event) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![id,required(event,"id")?,time,clock,expires,raw.len() as i64,raw])?;
    }
    Ok(())
}

pub(super) fn tick(db: &Connection, clock: f64) -> Result<(), Error> {
    expired(db, clock)?;
    let mut stmt=db.prepare("SELECT account,region,name,archive,document,cutoff,cursor_time,cursor_sequence FROM eventbridge_replays WHERE json_extract(document,'$.State') IN ('STARTING','RUNNING') ORDER BY account,region,name")?;
    let replays = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, f64>(6)?,
                r.get::<_, i64>(7)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, region, name, archive, raw, cutoff, cursor_time, cursor_sequence) in replays {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        db.execute_batch("SAVEPOINT eventbridge_replay")?;
        let result = (|| {
            let mut doc: Value = serde_json::from_str(&raw)?;
            let selected = bus_name(&ctx, doc["Destination"].get("Arn"))?;
            bus(db, &ctx, &selected)?;
            let mut events=db.prepare("SELECT sequence,event_time,event FROM eventbridge_archived_events WHERE archive=?1 AND sequence<=?2 AND event_time<=?3 AND (event_time,sequence)>(?4,?5) ORDER BY event_time,sequence LIMIT 100")?;
            let rows = events
                .query_map(
                    params![
                        archive,
                        cutoff,
                        doc["EventEndTime"].as_f64(),
                        cursor_time,
                        cursor_sequence
                    ],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, f64>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    },
                )?
                .collect::<Result<Vec<_>, _>>()?;
            doc["State"] = json!("RUNNING");
            for (_, _, event) in &rows {
                let mut event: Value = serde_json::from_str(event)?;
                event["replay-name"] = json!(name);
                targets::route_selected(
                    db,
                    &ctx,
                    &selected,
                    &event,
                    false,
                    0,
                    doc["Destination"]["FilterArns"]
                        .as_array()
                        .filter(|v| !v.is_empty()),
                    None,
                )?;
            }
            if let Some((sequence, time, _)) = rows.last() {
                db.execute("UPDATE eventbridge_replays SET cursor_time=?4,cursor_sequence=?5 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,time,sequence])?;
                doc["EventLastReplayedTime"] = json!(time);
            }
            if rows.len() < 100 {
                doc["State"] = json!("COMPLETED");
                doc["ReplayEndTime"] = json!(clock);
            }
            save_replay(db, &ctx, &doc)
        })();
        match result {
            Ok(()) => db.execute_batch("RELEASE eventbridge_replay")?,
            Err(error) => {
                db.execute_batch("ROLLBACK TO eventbridge_replay; RELEASE eventbridge_replay")?;
                let mut doc: Value = serde_json::from_str(&raw)?;
                doc["State"] = json!("FAILED");
                doc["StateReason"] = json!(error.to_string().chars().take(512).collect::<String>());
                doc["ReplayEndTime"] = json!(clock);
                save_replay(db, &ctx, &doc)?;
            }
        }
    }
    Ok(())
}
