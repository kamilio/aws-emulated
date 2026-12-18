use super::*;
const MAX_BYTES: usize = 1_048_576;

pub(super) struct Put<'a> {
    pub group_id: String,
    pub group: Value,
    pub stream: String,
    pub now: i64,
    pub accepted: Vec<(i64, &'a str)>,
    policies: Vec<String>,
    masked: Vec<Option<String>>,
    pub binding: (bool, String),
    pub transformer: Option<String>,
    pub transformed: Vec<Option<String>>,
    rejected: Value,
    objects: Vec<(String,String)>,
}

impl Put<'_> {
    // Encrypt normal records first, then originals only for records with findings.
    pub fn records(&self) -> impl Iterator<Item = (i64, &str)> {
        self.accepted.iter().enumerate().map(|(i, &(time, raw))|
            (time, self.masked.get(i).and_then(Option::as_deref).unwrap_or(raw)))
            .chain(self.accepted.iter().zip(&self.masked).filter_map(|(&event, masked)| masked.as_ref().map(|_| event)))
    }
}

pub(super) fn prepare_put<'a>(
    db: &Connection,
    ctx: &Context,
    input: &'a Value,
    historical: bool,
) -> Result<Put<'a>, Error> {
    let (group_id, group) = group(db, ctx, required(input, "logGroupName")?)?;
    let (id, _) = stream(db, &group_id, required(input, "logStreamName")?)?;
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
    let oldest = if historical { 0 } else { now - 14 * 86400000 };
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
        if (oldest..=now + 7200000).contains(&time) {
            window_first.get_or_insert(time);
            window_last = Some(time);
        }
        if time > now + 7200000 {
            if rejected.get("tooNewLogEventStartIndex").is_none() {
                rejected["tooNewLogEventStartIndex"] = json!(index);
            }
        } else if time < oldest {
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
    let policies = masking::policies(db,ctx,&group_id)?;
    let mut patterns = Vec::new();
    for policy in &policies {
        patterns.extend(masking::compile(policy)?);
    }
    let masked = if patterns.is_empty() { Vec::new() } else {
        accepted.iter().map(|(_, message)| masking::mask(&patterns, message)).collect()
    };
    let transformer=transformers::load(db,&group_id)?;
    let pipeline=transformer.as_deref().map(serde_json::from_str::<Value>).transpose()?.as_ref().map(transformers::Pipeline::new).transpose()?;
    let transformed=if let Some(pipeline)=pipeline {
        let metadata=json!({"@logGroupName":group["logGroupName"],"@logStreamName":input["logStreamName"],"@aws.account":ctx.account,"@aws.region":ctx.region});
        accepted.iter().enumerate().map(|(i,(_,message))| {
            let message = masked.get(i).and_then(Option::as_deref).unwrap_or(message);
            pipeline.apply(message,&metadata).ok().map(|value| masking::mask(&patterns,&value).unwrap_or(value))
        }).collect()
    }else{Vec::new()};
    let binding = encryption::binding(db, &group_id)?;
    Ok(Put {
        group_id,
        group,
        stream: id,
        now,
        accepted,
        policies,
        masked,
        binding,
        transformer,
        transformed,
        rejected,
        objects: Vec::new(),
    })
}

pub(super) fn put(db: &Connection, ctx: &Context, input: &Value, objects: Vec<(String,String)>, historical: bool) -> Result<Value, Error> {
    let mut pending = prepare_put(db, ctx, input, historical)?;
    if !objects.is_empty() && pending.group["kmsKeyId"].is_string() {
        return Err(Error::unsupported("Encrypted large log objects"));
    }
    if !objects.is_empty() && !pending.policies.is_empty() {
        return Err(Error::unsupported("Data protection for large log objects"));
    }
    pending.objects = objects;
    if pending.binding.0 && pending.group["kmsKeyId"].is_string() {
        return Err(encryption::unavailable());
    }
    let stored = pending
        .records()
        .map(|(time, message)| {
            encryption::encrypt(
                db,
                ctx,
                &pending.group,
                &pending.stream,
                time,
                pending.now,
                message,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let transformed=pending.accepted.iter().zip(&pending.transformed).map(|((time,_),message)|message.as_deref().map(|message|encryption::encrypt(db,ctx,&pending.group,&pending.stream,*time,pending.now,message)).transpose()).collect::<Result<Vec<_>,_>>()?;
    commit_put(db, ctx, input, pending, stored, transformed)
}

fn entity_fields(entity: &Value, group: &Value) -> Result<String, &'static str> {
    if !entity.is_object() {
        return Err("InvalidEntity");
    }
    if group["logGroupClass"].as_str().is_some_and(|class| class != "STANDARD") {
        return Err("UnsupportedLogGroupType");
    }
    let keys = entity["keyAttributes"].as_object().ok_or("MissingRequiredFields")?;
    let required: &[&str] = match keys.get("Type").and_then(Value::as_str) {
        Some("Service") => &["Name", "Environment"],
        Some("Resource" | "AWS::Resource") => &["ResourceType", "Identifier"],
        Some("AWS::Service" | "RemoteService") => &["Name"],
        Some(_) => return Err("InvalidTypeValue"),
        None => return Err("MissingRequiredFields"),
    };
    if keys.keys().any(|k| k != "Type" && !required.contains(&k.as_str())) {
        return Err("InvalidKeyAttributes");
    }
    if required.iter().any(|k| !keys.contains_key(*k)) {
        return Err("MissingRequiredFields");
    }
    let mut fields = json!({});
    for (name, limit, error) in [
        ("KeyAttributes", 32, "InvalidKeyAttributes"),
        ("Attributes", 256, "InvalidAttributes"),
    ] {
        let values = if name == "KeyAttributes" {
            keys
        } else if let Some(attributes) = entity.get("attributes") {
            attributes.as_object().filter(|a| a.len() <= 10).ok_or(error)?
        } else {
            continue;
        };
        for (key, value) in values {
            if !(1..=limit).contains(&key.chars().count())
                || !value.as_str().is_some_and(|v| (1..=512).contains(&v.chars().count()))
            {
                return Err(error);
            }
            fields[format!("@entity.{name}.{key}")] = value.clone();
        }
    }
    Ok(fields.to_string())
}

pub(super) fn commit_put(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    pending: Put<'_>,
    stored: Vec<encryption::Stored>,
    transformed_stored: Vec<Option<encryption::Stored>>,
) -> Result<Value, Error> {
    let (current_id, current) = group(db, ctx, required(input, "logGroupName")?)?;
    let (id, mut metadata) = stream(db, &current_id, required(input, "logStreamName")?)?;
    if current_id != pending.group_id
        || id != pending.stream
        || encryption::binding(db, &current_id)? != pending.binding
        || current["retentionInDays"] != pending.group["retentionInDays"]
        || current["kmsKeyId"] != pending.group["kmsKeyId"]
        || (pending.binding.0 && masking::policies(db,ctx,&current_id)? != pending.policies)
        || (pending.binding.0 && transformers::load(db,&current_id)? != pending.transformer)
    {
        return Err(encryption::changed());
    }
    let findings = pending.masked.iter().flatten().count();
    if stored.len() != pending.accepted.len() + findings || transformed_stored.len() != pending.transformed.len() {
        return Err(Error::internal("Invalid encrypted Logs batch"));
    }
    let Put {
        group_id,
        group,
        now,
        accepted,
        rejected,
        transformed,
        ..
    } = pending;
    let mut stored = stored;
    let mut originals = stored.split_off(accepted.len()).into_iter();
    let mut accepted = accepted;
    let mut raw = Vec::with_capacity(findings);
    for ((_, message), masked) in accepted.iter_mut().zip(&pending.masked) {
        if let Some(value) = masked {
            raw.push(std::mem::replace(message, value.as_str()));
        }
    }
    let mut raw = raw.into_iter();
    let index_fields = super::indexes::active(db, ctx, &group_id, &group)?;
    let mut index_statistics = std::collections::BTreeMap::new();
    let index_stream = required(input, "logStreamName")?;
    let mut subscription_events = Vec::with_capacity(accepted.len());
    let mut transformed_events = Vec::with_capacity(transformed.len());
    let mut transformed_stored = transformed_stored.into_iter();
    let entity = input.get("entity").map(|e| entity_fields(e, &group)).transpose();
    let mut insert = db.prepare(
        "INSERT INTO logs_events(stream_id,timestamp,ingested,message,kms_key,ciphertext,encryption_id,message_bytes,kms_remote,entity) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
    )?;
    for (index, ((time, message), stored)) in accepted.iter().zip(stored).enumerate() {
        let transformed_message=transformed.get(index).and_then(Option::as_deref);
        let transformed_stored=transformed_stored.next().flatten();
        insert.execute(params![
            id,
            time,
            now,
            if stored.key.is_some() { "" } else { message },
            stored.key,
            stored.ciphertext,
            stored.id,
            stored.bytes,
            stored.remote,
            entity.as_ref().ok().and_then(|v| v.as_deref())
        ])?;
        let event_id=db.last_insert_rowid();
        if pending.masked.get(index).is_some_and(Option::is_some) {
            let unmasked = raw.next().expect("original event");
            let original = originals.next().expect("validated original count");
            db.execute("INSERT INTO logs_original_events(event_id,message,kms_key,ciphertext,encryption_id,message_bytes,kms_remote) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![event_id,if original.key.is_some(){""}else{unmasked},original.key,original.ciphertext,original.id,original.bytes,original.remote])?;
        }
        for (pointer, content) in &pending.objects {
            db.execute("INSERT INTO logs_objects(pointer,event_id,content) VALUES(?1,?2,?3)",
                params![pointer,event_id,content.as_bytes()])?;
        }
        super::indexes::ingest(db,ctx,&group_id,&index_fields,event_id,*time,now,transformed_message.unwrap_or(message),index_stream,group["logGroupName"].as_str().unwrap_or(""),&mut index_statistics)?;
        subscription_events.push(json!({"id":event_id.to_string(),"timestamp":time,"message":message}));
        if !transformed.is_empty() {transformed_events.push(json!({"id":event_id.to_string(),"timestamp":time,"message":transformed_message.unwrap_or(message)}));}
        if let (Some(message),Some(stored))=(transformed_message,transformed_stored){
            db.execute("INSERT INTO logs_transformed_events(event_id,message,kms_key,ciphertext,encryption_id,message_bytes,kms_remote) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![event_id,if stored.key.is_some(){""}else{message},stored.key,stored.ciphertext,stored.id,stored.bytes,stored.remote])?;
        }
    }
    super::anomalies::ingest(db,ctx,&group_id,&group,&accepted)?;
    super::sources::ingest(db,&group_id,&accepted,&transformed)?;
    super::indexes::statistics(db,&group_id,now,index_statistics)?;
    super::subscriptions::ingest(
        db,
        ctx,
        &group_id,
        required(&group, "logGroupName")?,
        required(input, "logStreamName")?,
        &subscription_events,
        &transformed_events,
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
    let transformed_metrics=accepted.iter().zip(&transformed).map(|((time,message),transformed)|(*time,transformed.as_deref().unwrap_or(message))).collect::<Vec<_>>();
    if findings > 0 {
        let datum = json!({"Namespace":"AWS/Logs","MetricName":"LogEventsWithFindings","Value":findings,
            "Unit":"None","Dimensions":[],"Timestamp":now as f64 / 1000.0});
        let remote = cfg!(all(feature = "discovery", not(feature = "cloudwatch")))
            .then(|| uuid::Uuid::new_v4().to_string());
        db.execute("INSERT INTO logs_metric_pending(account,region,document,remote_sample) VALUES(?1,?2,?3,?4)",
            params![ctx.account,ctx.region,datum.to_string(),remote])?;
    }
    super::metrics::ingest(db, ctx, &group_id, &accepted, &transformed_metrics)?;
    super::emf::ingest(db, ctx, &accepted)?;
    #[cfg(feature = "cloudwatch")]
    crate::cloudwatch::contributors::ingest::ingest(
        db,
        ctx,
        required(&group, "logGroupName")?,
        &accepted,
        &transformed_metrics,
    )?;
    let sequence = uuid::Uuid::new_v4().simple().to_string();
    metadata["uploadSequenceToken"] = json!(sequence);
    db.execute(
        "UPDATE logs_streams SET document=?2 WHERE id=?1",
        params![id, metadata.to_string()],
    )?;
    let mut result = json!({"nextSequenceToken":sequence});
    if let Err(error) = entity {
        result["rejectedEntityInfo"] = json!({"errorType": error});
    }
    if !rejected.as_object().expect("rejections").is_empty() {
        result["rejectedLogEventsInfo"] = rejected;
    }
    Ok(result)
}

type Event = ((i64, i64, i64, String, String), encryption::Stored, String);
pub(super) struct Read {
    group: Value,
    filter: bool,
    pattern: Option<filter::Pattern>,
    limit: usize,
    scope: Value,
    cursor: Option<Value>,
    position: Option<[i64; 3]>,
    forward: bool,
    next_token: Value,
    rows: Vec<Event>,
}
impl Read {
    #[cfg(feature = "discovery")]
    pub fn pending(&self) -> Vec<(encryption::Stored, Value)> {
        let mut bytes = 0;
        self.rows
            .iter()
            .take(if self.filter { 10000 } else { self.limit })
            .take_while(|(row, stored, _)| {
                bytes += stored.size(&row.3) + 26;
                bytes <= MAX_BYTES
            })
            .filter(|(_, stored, _)| stored.remote)
            .map(|(row, stored, stream)| {
                (
                    stored.clone(),
                    encryption::context(
                        self.group["logGroupArn"].as_str().expect("group ARN"),
                        stream,
                        stored.id.as_deref().unwrap_or(""),
                        row.1,
                        row.2,
                    ),
                )
            })
            .collect()
    }
}

pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    let selected = prepare_read(db, ctx, action, input)?;
    selected.render(db, ctx, prepared)
}

pub(super) fn prepare_read(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Read, Error> {
    let transformed = action == "GetLogGroupFields";
    let filter = action == "FilterLogEvents" || transformed;
    let (group_id, group) = selected_group(db, ctx, input)?;
    let unmask = boolean(input, "unmask", false)?;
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
    let mut sql="SELECT e.id,e.timestamp,e.ingested,e.message,s.name,e.kms_key,e.ciphertext,e.encryption_id,e.message_bytes,e.kms_remote,s.id FROM logs_events e JOIN logs_streams s ON s.id=e.stream_id WHERE s.group_id=? AND e.timestamp>=? AND e.timestamp".to_owned();
    if transformed || unmask {
        let records = if unmask { "logs_original_events" } else { "logs_transformed_events" };
        sql=format!("SELECT e.id,e.timestamp,e.ingested,coalesce(t.message,e.message),s.name,coalesce(t.kms_key,e.kms_key),coalesce(t.ciphertext,e.ciphertext),coalesce(t.encryption_id,e.encryption_id),coalesce(t.message_bytes,e.message_bytes),coalesce(t.kms_remote,e.kms_remote),s.id FROM logs_events e LEFT JOIN {records} t ON t.event_id=e.id JOIN logs_streams s ON s.id=e.stream_id WHERE s.group_id=? AND e.timestamp>=? AND e.timestamp");
    }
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
            r.get::<_, String>(10)?,
        ))
    })?;
    let mut selected = Vec::new();
    let mut size = 0;
    for row in rows {
        let row = row?;
        size += row.1.size(&row.0.3) + 26;
        selected.push(row);
        if size > MAX_BYTES {
            break;
        }
    }
    Ok(Read {
        group,
        filter,
        pattern,
        limit,
        scope,
        cursor,
        position,
        forward,
        next_token: input["nextToken"].clone(),
        rows: selected,
    })
}

impl Read {
    fn render(
        self,
        db: &Connection,
        ctx: &Context,
        prepared: Option<&encryption::Decryption>,
    ) -> Result<Value, Error> {
        let Read {
            group,
            filter,
            pattern,
            limit,
            scope,
            cursor,
            position,
            forward,
            next_token,
            rows,
        } = self;
        let mut accepted = Vec::new();
        let mut size = 0;
        let mut more = false;
        let mut scanned_bytes = 0;
        let mut last_scanned = None;
        for (scanned, (mut row, stored, stream)) in rows.into_iter().enumerate() {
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
                prepared,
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
            }] = next_token;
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
