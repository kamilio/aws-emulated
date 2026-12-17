use super::*;
pub(super) mod accounts;
mod delivery;
pub use delivery::tick;
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub use discovered::{deliver_discovered, handle_discovered};

pub(super) fn target<'a>(ctx: &Context, arn: &'a str) -> Result<(&'a str, &'a str), Error> {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[3] != ctx.region
        || parts[4] != ctx.account
    {
        return Err(invalid(
            "Subscription destinations must belong to this account and region",
        ));
    }
    let prefix = match parts[2] {
        "kinesis" => "stream/",
        "firehose" => "deliverystream/",
        "lambda" => "function:",
        _ => return Err(Error::unsupported("Logs subscription destination type")),
    };
    let name = parts[5]
        .strip_prefix(prefix)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Invalid destination ARN"))?;
    Ok((parts[2], name))
}
// Queue destinations are internal, validated physical ARNs. Keep the source account in
// the compressed envelope while writing under the receiving stream's account/region.
pub(super) fn delivery_context(mut ctx: Context, arn: &str) -> Context {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() == 6 {
        ctx.account = parts[4].into();
        ctx.region = parts[3].into();
    }
    ctx
}
fn validate_destination(_db: &Connection, ctx: &Context, arn: &str) -> Result<(), Error> {
    match target(ctx, arn)? {
        #[cfg(feature = "kinesis")]
        ("kinesis", name) => {
            let exists:bool=_db.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_streams WHERE account=?1 AND region=?2 AND name=?3 AND json_extract(document,'$.StreamStatus')='ACTIVE')",params![ctx.account,ctx.region,name],|r|r.get(0))?;
            if !exists {
                return Err(invalid("Create an active Kinesis destination first"));
            }
            Ok(())
        }
        #[cfg(feature = "firehose")]
        ("firehose", name) => {
            let exists:bool=_db.query_row("SELECT EXISTS(SELECT 1 FROM firehose_streams WHERE account=?1 AND region=?2 AND name=?3 AND json_extract(document,'$.DeliveryStreamType')='DirectPut')",params![ctx.account,ctx.region,name],|r|r.get(0))?;
            if !exists {
                return Err(invalid("Create a DirectPut Firehose destination first"));
            }
            Ok(())
        }
        #[cfg(feature = "lambda")]
        ("lambda", _) => crate::lambda::validate_event_target(_db, ctx, arn),
        (kind, _) => Err(Error::unsupported(&format!(
            "Logs subscription requires the {kind} module"
        ))),
    }
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    handle_validated(db, ctx, action, input, None)
}

fn handle_validated(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    remote: Option<bool>,
) -> Result<Value, Error> {
    authorization::check(db, ctx, action, input)?;
    let (group_id, _) = group(db, ctx, required(input, "logGroupName")?)?;
    if action == "DescribeSubscriptionFilters" {
        let prefix = optional(input, "filterNamePrefix")?.unwrap_or("");
        let mut stmt = db.prepare(
            "SELECT name,document FROM logs_subscription_filters WHERE group_id=?1 AND name NOT LIKE ':account:%' ORDER BY name",
        )?;
        let mut values = Vec::new();
        for row in stmt.query_map([&group_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (name, raw) = row?;
            if name.starts_with(prefix) {
                values.push((name, serde_json::from_str(&raw)?));
            }
        }
        return page(
            ctx,
            action,
            input,
            &group_id,
            values,
            "subscriptionFilters",
            false,
        );
    }
    let name = required(input, "filterName")?;
    if name.chars().count() > 512 || name.contains([':', '*']) {
        return Err(invalid("Invalid filterName"));
    }
    if action == "DeleteSubscriptionFilter" {
        if db.execute(
            "DELETE FROM logs_subscription_filters WHERE group_id=?1 AND name=?2",
            params![group_id, name],
        )? == 0
        {
            return Err(not_found());
        }
        return Ok(json!({}));
    }
    let pattern =
        optional(input, "filterPattern")?.ok_or_else(|| invalid("filterPattern is required"))?;
    filter::Pattern::parse(pattern)?;
    if boolean(input, "applyOnTransformedLogs", false)? {
        transformers::require(db,&group_id)?;
    }
    for key in ["emitSystemFields", "fieldSelectionCriteria"] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!("Subscription {key}")));
        }
    }
    let arn = required(input, "destinationArn")?;
    let resolved = destinations::resolve(db, ctx, arn, required(input, "logGroupName")?)?;
    let physical = resolved.as_ref().map(|v| v.1.as_str()).unwrap_or(arn);
    let target_ctx = if resolved.is_some() { delivery_context(ctx.clone(), physical) } else { ctx.clone() };
    let (kind, _) = target(&target_ctx, physical)?;
    let distribution = optional(input, "distribution")?.unwrap_or("ByLogStream");
    if !["ByLogStream", "Random"].contains(&distribution) {
        return Err(invalid("Invalid distribution"));
    }
    if kind != "kinesis" && distribution != "ByLogStream" {
        return Err(invalid(
            "Random distribution requires a Kinesis destination",
        ));
    }
    let role = optional(input, "roleArn")?;
    let role_prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if role.is_some_and(|v| !v.starts_with(&role_prefix) || v.len() <= role_prefix.len())
        || (resolved.is_none() && kind != "lambda" && role.is_none())
    {
        return Err(invalid(
            "A local account roleArn is required for stream destinations",
        ));
    }
    let remote = match remote {
        Some(remote) => remote,
        None => {
            let saved: bool = db
                .query_row(
                    "SELECT remote FROM logs_subscription_filters WHERE group_id=?1 AND name=?2",
                    params![group_id, name],
                    |r| r.get(0),
                )
                .optional()?
                .unwrap_or(false);
            if saved || resolved.as_ref().is_some_and(|v| v.2) {
                return Err(Error::new(
                    "ServiceDisabled",
                    "Subscription requires service discovery",
                ));
            }
            false
        }
    };
    if !remote {
        validate_destination(db, &target_ctx, physical)?;
    }
    let old: Option<String> = db
        .query_row(
            "SELECT document FROM logs_subscription_filters WHERE group_id=?1 AND name=?2",
            params![group_id, name],
            |r| r.get(0),
        )
        .optional()?;
    if old.is_none()
        && db.query_row(
            "SELECT count(*) FROM logs_subscription_filters WHERE group_id=?1 AND name NOT LIKE ':account:%'",
            [&group_id],
            |r| r.get::<_, i64>(0),
        )? >= 5
    {
        return Err(Error::new(
            "LimitExceededException",
            "At most five subscription filters per log group",
        ));
    }
    if pattern.contains('%') {
        let count:i64=db.query_row("SELECT (SELECT count(*) FROM logs_subscription_filters WHERE group_id=?1 AND name<>?2 AND name NOT LIKE ':account:%' AND instr(json_extract(document,'$.filterPattern'),'%')>0)+(SELECT count(*) FROM logs_metric_filters WHERE group_id=?1 AND instr(json_extract(document,'$.filterPattern'),'%')>0)",params![group_id,name],|r|r.get(0))?;
        if count >= 5 {
            return Err(Error::new(
                "LimitExceededException",
                "At most five regex filters per log group",
            ));
        }
    }
    let creation = old
        .as_ref()
        .map(|v| serde_json::from_str::<Value>(v))
        .transpose()?
        .and_then(|v| v["creationTime"].as_i64())
        .unwrap_or_else(now);
    let mut doc = json!({"filterName":name,"logGroupName":required(input,"logGroupName")?,"filterPattern":pattern,"destinationArn":arn,"distribution":distribution,"creationTime":creation});
    if let Some(role) = role {
        doc["roleArn"] = json!(role);
    }
    if input.get("applyOnTransformedLogs").is_some() {
        doc["applyOnTransformedLogs"] = input["applyOnTransformedLogs"].clone();
    }
    db.execute("INSERT INTO logs_subscription_filters(group_id,name,document,remote,revision,destination_id) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(group_id,name) DO UPDATE SET document=excluded.document,remote=excluded.remote,revision=excluded.revision,destination_id=excluded.destination_id,disabled_until=0,last_error=NULL",params![group_id,name,doc.to_string(),remote,uuid::Uuid::new_v4().to_string(),resolved.as_ref().map(|v| &v.0)])?;
    Ok(json!({}))
}

pub(super) fn ingest(
    db: &Connection,
    ctx: &Context,
    group_id: &str,
    group_name: &str,
    stream: &str,
    events: &[Value],
    transformed: &[Value],
) -> Result<(), Error> {
    if events.is_empty() {
        return Ok(());
    }
    let account_filter = accounts::materialize(db, ctx, group_id, group_name)?;
    let mut stmt=db.prepare("SELECT document,remote,destination_id,name FROM logs_subscription_filters WHERE group_id=?1 AND disabled_until<=?2 AND (name NOT LIKE ':account:%' OR name=?3) ORDER BY name")?;
    let configs = stmt
        .query_map(params![group_id, now(), account_filter], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, String>(3)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (raw, _remote, destination_id, key) in configs {
        let config: Value = serde_json::from_str(&raw)?;
        let physical: Option<String> = if let Some(id) = &destination_id {
            let target = db.query_row("SELECT json_extract(document,'$.targetArn') FROM logs_destinations WHERE id=?1", [id], |r|r.get::<_,String>(0)).optional()?;
            if target.is_none() { continue; }
            target
        } else { None };

        #[cfg(feature = "lambda")]
        if destination_id.is_none() && !_remote
            && crate::lambda::own_subscription_logs(
                db,
                ctx,
                required(&config, "destinationArn")?,
                group_name,
                stream,
            )?
        {
            continue;
        }

        let pattern = filter::Pattern::parse(
            optional(&config, "filterPattern")?.ok_or_else(|| invalid("Missing filterPattern"))?,
        )?;
        let selected=if config["applyOnTransformedLogs"]==true&&!transformed.is_empty(){transformed}else{events};
        let matched = selected
            .iter()
            .filter(|v| pattern.matches(v["message"].as_str().expect("log message")))
            .cloned()
            .collect::<Vec<_>>();
        if matched.is_empty() {
            continue;
        }
        let name = required(&config, "filterName")?;
        let partition = if config["distribution"] == "Random" {
            uuid::Uuid::new_v4().to_string()
        } else {
            // Log stream names can exceed Kinesis's partition-key limit.
            use sha2::{Digest, Sha256};
            format!("{:x}", Sha256::digest(format!("{group_id}\0{stream}")))
        };
        let envelope = json!({"owner":ctx.account,"logGroup":group_name,"logStream":stream,"subscriptionFilters":[name],"messageType":"DATA_MESSAGE","logEvents":[]});
        queue(
            db,
            group_id,
            &key,
            physical.as_deref().unwrap_or(required(&config, "destinationArn")?),
            &partition,
            &envelope,
            &matched,
        )?;
    }
    Ok(())
}
// Bound compressed envelopes for Kinesis/Firehose and base64-wrapped async Lambda calls.
fn queue(
    db: &Connection,
    group: &str,
    name: &str,
    destination: &str,
    partition: &str,
    envelope: &Value,
    events: &[Value],
) -> Result<(), Error> {
    use std::io::Write;
    let mut message = envelope.clone();
    message["logEvents"] = json!(events);
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(&serde_json::to_vec(&message)?)
        .map_err(|_| Error::internal("Log subscription compression failed"))?;
    let bytes = encoder
        .finish()
        .map_err(|_| Error::internal("Log subscription compression failed"))?;
    if bytes.len() > 750 * 1024 && events.len() > 1 {
        let middle = events.len() / 2;
        queue(
            db,
            group,
            name,
            destination,
            partition,
            envelope,
            &events[..middle],
        )?;
        return queue(
            db,
            group,
            name,
            destination,
            partition,
            envelope,
            &events[middle..],
        );
    }
    db.execute("INSERT INTO logs_subscription_pending(group_id,name,destination,partition_key,payload,created,available,remote,revision,destination_id) SELECT ?1,?2,?3,?4,?5,?6,?6,remote,revision,destination_id FROM logs_subscription_filters WHERE group_id=?1 AND name=?2",params![group,name,destination,partition,bytes,now()])?;
    Ok(())
}
