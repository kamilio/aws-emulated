use super::*;
const MAX_BYTES: usize = 1_048_576;

pub(super) fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("entity").is_some() {
        return Err(Error::unsupported("Logs entity associations"));
    }
    let (group_id, group) = group(db, ctx, required(input, "logGroupName")?)?;
    let (id, mut metadata) = stream(db, &group_id, required(input, "logStreamName")?)?;
    let events = input["logEvents"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 10000)
        .ok_or_else(|| invalid("Supply 1 to 10000 log events"))?;
    let now = now();
    let retained = group["retentionInDays"]
        .as_i64()
        .map(|days| now - days * 86400000);
    let mut rejected = json!({});
    let mut accepted = Vec::new();
    let mut size = 0;
    let mut previous = None;
    let mut window_first = None;
    let mut window_last = None;
    for (index, event) in events.iter().enumerate() {
        let time = event["timestamp"]
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(|| invalid("Invalid event timestamp"))?;
        let message = required(event, "message")?;
        size += message.len() + 26;
        if size > MAX_BYTES {
            return Err(invalid("Log event batch exceeds 1048576 bytes"));
        }
        if previous.is_some_and(|previous| time < previous) {
            return Err(invalid("Log events must be in chronological order"));
        }
        previous = Some(time);
        if (now - 14 * 86400000..=now + 7200000).contains(&time) {
            window_first.get_or_insert(time);
            window_last = Some(time);
        }
        if time > now + 7200000 {
            if rejected.get("tooNewLogEventStartIndex").is_none() {
                rejected["tooNewLogEventStartIndex"] = json!(index);
            }
        } else if time < now - 14 * 86400000 {
            rejected["tooOldLogEventEndIndex"] = json!(index + 1);
        } else if retained.is_some_and(|threshold| time < threshold) {
            rejected["expiredLogEventEndIndex"] = json!(index + 1);
        } else {
            accepted.push((time, message));
        }
    }
    if let (Some(first), Some(last)) = (window_first, window_last)
        && last - first > 86400000
    {
        return Err(invalid("Valid log events cannot span more than 24 hours"));
    }
    let mut subscription_events = Vec::with_capacity(accepted.len());
    let mut insert = db.prepare(
        "INSERT INTO logs_events(stream_id,timestamp,ingested,message,kms_key,ciphertext,encryption_id,message_bytes) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
    )?;
    for (time, message) in &accepted {
        let stored = encryption::encrypt(db, ctx, &group, &id, *time, now, message)?;
        insert.execute(params![
            id,
            time,
            now,
            if stored.key.is_some() { "" } else { message },
            stored.key,
            stored.ciphertext,
            stored.id,
            stored.bytes
        ])?;
        subscription_events.push(
            json!({"id":db.last_insert_rowid().to_string(),"timestamp":time,"message":message}),
        );
    }
    super::subscriptions::ingest(
        db,
        ctx,
        &group_id,
        required(&group, "logGroupName")?,
        required(input, "logStreamName")?,
        &subscription_events,
    )?;
    if let (Some(first), Some(last)) = (accepted.first(), accepted.last()) {
        metadata["firstEventTimestamp"] = json!(
            metadata["firstEventTimestamp"]
                .as_i64()
                .map_or(first.0, |t| t.min(first.0))
        );
        metadata["lastEventTimestamp"] = json!(
            metadata["lastEventTimestamp"]
                .as_i64()
                .map_or(last.0, |t| t.max(last.0))
        );
        metadata["lastIngestionTime"] = json!(now);
    }
    super::metrics::ingest(db, ctx, &group_id, &accepted)?;
    let sequence = uuid::Uuid::new_v4().simple().to_string();
    metadata["uploadSequenceToken"] = json!(sequence);
    db.execute(
        "UPDATE logs_streams SET document=?2 WHERE id=?1",
        params![id, metadata.to_string()],
    )?;
    let mut result = json!({"nextSequenceToken":sequence});
    if !rejected.as_object().expect("rejections").is_empty() {
        result["rejectedLogEventsInfo"] = rejected;
    }
    Ok(result)
}

pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let filter = action == "FilterLogEvents";
    let (group_id, group) = selected_group(db, ctx, input)?;
    if boolean(input, "unmask", false)? {
        return Err(Error::unsupported("Unmasked log events"));
    }
    let pattern = if filter {
        Some(super::filter::Pattern::parse(
            optional(input, "filterPattern")?.unwrap_or(""),
        )?)
    } else {
        None
    };
    let limit = limit(input, 10000)?;
    let start = timestamp(input, "startTime", 0)?;
    let end = timestamp(input, "endTime", i64::MAX)?;
    if start > end {
        return Err(invalid("startTime must not exceed endTime"));
    }
    let stream_id = if filter {
        None
    } else {
        Some(stream(db, &group_id, required(input, "logStreamName")?)?.0)
    };
    let id = stream_id.as_deref().unwrap_or(&group_id);
    let scope = scope(ctx, action, input, id);
    let cursor = token(input, &scope)?;
    let from_head = boolean(input, "startFromHead", filter)?;
    let forward = if let Some(cursor) = &cursor {
        match required(cursor, "direction")? {
            "f" => true,
            "b" => false,
            _ => return Err(invalid("Invalid nextToken direction")),
        }
    } else {
        from_head
    };
    if !filter && cursor.is_some() && forward && !from_head {
        return Err(invalid("A forward token requires startFromHead=true"));
    }
    if filter && cursor.is_none() && !forward && start < 1704067200000 {
        return Err(invalid(
            "Descending filtering requires startTime on or after 2024-01-01",
        ));
    }
    let mut sql="SELECT e.id,e.timestamp,e.ingested,e.message,s.name,e.kms_key,e.ciphertext,e.encryption_id,e.message_bytes,s.id FROM logs_events e JOIN logs_streams s ON s.id=e.stream_id WHERE s.group_id=? AND e.timestamp>=? AND e.timestamp".to_owned();
    sql.push_str(if filter { "<=?" } else { "<?" });
    let mut args: Vec<rusqlite::types::Value> = vec![group_id.into(), start.into(), end.into()];
    if let Some(id) = &stream_id {
        sql.push_str(" AND s.id=?");
        args.push(id.clone().into());
    }
    if filter {
        let prefix = optional(input, "logStreamNamePrefix")?;
        let names = input
            .get("logStreamNames")
            .map(|v| {
                v.as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 100)
                    .ok_or_else(|| invalid("Invalid logStreamNames"))
            })
            .transpose()?;
        if names.is_some() && prefix.is_some() {
            return Err(invalid("Specify stream names or a prefix, not both"));
        }
        if let Some(names) = names {
            sql.push_str(" AND s.name IN (");
            sql.push_str(&vec!["?"; names.len()].join(","));
            sql.push(')');
            for name in names {
                let name = name
                    .as_str()
                    .ok_or_else(|| invalid("Invalid stream name"))?;
                valid_stream(name)?;
                args.push(name.to_owned().into());
            }
        }
        if let Some(prefix) = prefix {
            sql.push_str(" AND substr(s.name,1,length(?))=?");
            args.push(prefix.to_owned().into());
            args.push(prefix.to_owned().into());
        }
    }
    let position = cursor.as_ref().map(position).transpose()?;
    if let Some(position) = position {
        let inclusive = cursor
            .as_ref()
            .and_then(|v| v["inclusive"].as_bool())
            .ok_or_else(|| invalid("Invalid nextToken boundary"))?;
        sql.push_str(" AND (e.timestamp,e.ingested,e.id)");
        sql.push_str(match (forward, inclusive) {
            (true, true) => ">=",
            (true, false) => ">",
            (false, true) => "<=",
            (false, false) => "<",
        });
        sql.push_str("(?,?,?)");
        args.extend(position.into_iter().map(Into::into));
    }
    sql.push_str(if forward {
        " ORDER BY e.timestamp,e.ingested,e.id LIMIT ?"
    } else {
        " ORDER BY e.timestamp DESC,e.ingested DESC,e.id DESC LIMIT ?"
    });
    args.push((if filter { 10001 } else { (limit + 1) as i64 }).into());
    let mut statement = db.prepare(&sql)?;
    let rows = statement.query_map(rusqlite::params_from_iter(args), |r| {
        Ok((
            (
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ),
            encryption::Stored::read(r, 5)?,
            r.get::<_, String>(9)?,
        ))
    })?;
    let mut accepted = Vec::new();
    let mut size = 0;
    let mut more = false;
    let mut scanned_bytes = 0;
    let mut last_scanned = None;
    for (scanned, row) in rows.enumerate() {
        let (mut row, stored, stream) = row?;
        let bytes = stored.size(&row.3);
        if accepted.len() == limit
            || size + bytes + 26 > MAX_BYTES
            || (filter && (scanned == 10000 || scanned_bytes + bytes + 26 > MAX_BYTES))
        {
            more = true;
            break;
        }
        row.3 = encryption::decrypt(
            db,
            ctx,
            required(&group, "logGroupArn")?,
            &stream,
            row.1,
            row.2,
            row.3,
            &stored,
        )?;
        scanned_bytes += bytes + 26;
        last_scanned = Some([row.1, row.2, row.0]);
        if pattern
            .as_ref()
            .is_none_or(|pattern| pattern.matches(&row.3))
        {
            size += bytes + 26;
            accepted.push(row);
        }
    }
    if !filter && !forward {
        accepted.reverse();
    }
    let key = |row: &(i64, i64, i64, String, String)| [row.1, row.2, row.0];
    let make = |direction: &str, position: [i64; 3], inclusive: bool| {
        encode(
            &scope,
            json!({"direction":direction,"position":position,"inclusive":inclusive}),
        )
    };
    let mut result = json!({"events":accepted.iter().map(|row| {
        let mut value=json!({"timestamp":row.1,"ingestionTime":row.2,"message":row.3});
        if filter {value["logStreamName"]=json!(row.4);value["eventId"]=json!(row.0.to_string());}value
    }).collect::<Vec<_>>()});
    if filter {
        result["searchedLogStreams"] = json!([]);
        if more {
            result["nextToken"] = json!(make(
                if forward { "f" } else { "b" },
                last_scanned.expect("nonempty scan"),
                false
            ));
        }
    } else if let (Some(first), Some(last)) = (accepted.first(), accepted.last()) {
        result["nextForwardToken"] = json!(make("f", key(last), false));
        result["nextBackwardToken"] = json!(make("b", key(first), false));
    } else if let Some(position) = position {
        let reverse_inclusive = !cursor.as_ref().expect("cursor")["inclusive"]
            .as_bool()
            .expect("validated boundary");
        result[if forward {
            "nextForwardToken"
        } else {
            "nextBackwardToken"
        }] = input["nextToken"].clone();
        result[if forward {
            "nextBackwardToken"
        } else {
            "nextForwardToken"
        }] = json!(make(
            if forward { "b" } else { "f" },
            position,
            reverse_inclusive
        ));
    } else {
        result["nextForwardToken"] = json!(make("f", [0, 0, 0], false));
        result["nextBackwardToken"] = json!(make("b", [i64::MAX, i64::MAX, i64::MAX], false));
    }
    Ok(result)
}
fn timestamp(input: &Value, key: &str, default: i64) -> Result<i64, Error> {
    input
        .get(key)
        .map(|value| {
            value
                .as_i64()
                .filter(|v| *v >= 0)
                .ok_or_else(|| invalid(format!("Invalid {key}")))
        })
        .transpose()
        .map(|value| value.unwrap_or(default))
}
fn position(cursor: &Value) -> Result<[i64; 3], Error> {
    let values = cursor["position"]
        .as_array()
        .filter(|v| v.len() == 3)
        .ok_or_else(|| invalid("Invalid nextToken position"))?;
    let mut result = [0; 3];
    for (index, value) in values.iter().enumerate() {
        result[index] = value
            .as_i64()
            .ok_or_else(|| invalid("Invalid nextToken position"))?;
    }
    Ok(result)
}
