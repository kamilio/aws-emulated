//! Scoped stream reads for independent Lambda consumers.
use crate::{Context, Error, Store};
use base64::Engine;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

/// Plaintext exists only for this read, paired with the exact authenticated bytes.
#[derive(Default)]
pub(crate) struct Decryption {
    #[cfg(feature = "kinesis")]
    pub(crate) records:
        std::collections::HashMap<i64, (String, Value, Vec<u8>, Result<Vec<u8>, Error>)>,
}

fn invalid(message: &str) -> Error {
    Error::new("InvalidParameterValueException", message)
}
fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    input[name]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Missing stream source field"))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

pub(crate) enum Source {
    Kinesis(i64),
    DynamoDb(i64),
}
impl Source {
    pub(crate) fn load(db: &Connection, ctx: &Context, arn: &str) -> Result<(Self, Value), Error> {
        let dynamodb = arn.split(':').nth(2) == Some("dynamodb");
        let service = if dynamodb { "dynamodb" } else { "kinesis" };
        if (dynamodb && !cfg!(feature = "dynamodb")) || (!dynamodb && !cfg!(feature = "kinesis")) {
            return Err(Error::unsupported("Source service is disabled"));
        }
        let account = ctx.account.as_str();
        #[cfg(feature = "dynamodb")]
        let account = if dynamodb { crate::dynamodb::resource_account(ctx, arn)? } else { account };
        let prefix = format!(
            "arn:{}:{service}:{}:{}:",
            ctx.partition(),
            ctx.region,
            account
        );
        let resource = arn.strip_prefix(&prefix).ok_or_else(|| {
            invalid("Stream source must belong to the function account and region")
        })?;
        let row: Option<(i64, String)> = if dynamodb {
            if !resource.starts_with("table/") || !resource.contains("/stream/") {
                return Err(invalid("DynamoDB source must be a stream ARN"));
            }
            db.query_row("SELECT id,document FROM dynamodb_streams WHERE account=?1 AND region=?2 AND arn=?3",params![account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?
        } else {
            let name = resource
                .strip_prefix("stream/")
                .ok_or_else(|| invalid("Invalid Kinesis stream ARN"))?;
            if let Some((name, _)) = name.split_once("/consumer/") {
                db.query_row("SELECT s.id,s.document FROM kinesis_streams s JOIN kinesis_consumers c ON c.stream=s.id WHERE s.account=?1 AND s.region=?2 AND s.name=?3 AND c.arn=?4 AND json_extract(c.document,'$.ConsumerStatus')='ACTIVE'",params![ctx.account,ctx.region,name,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?
            } else {
                db.query_row("SELECT id,document FROM kinesis_streams WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?
            }
        };
        let (id, doc) =
            row.ok_or_else(|| invalid("Source stream or registered consumer does not exist"))?;
        Ok((
            if dynamodb {
                Self::DynamoDb(id)
            } else {
                Self::Kinesis(id)
            },
            serde_json::from_str(&doc)?,
        ))
    }
    pub(crate) fn id(&self) -> i64 {
        match self {
            Self::Kinesis(id) | Self::DynamoDb(id) => *id,
        }
    }
    pub(crate) fn record_prepared(
        &self,
        db: &Connection,
        row: &rusqlite::Row<'_>,
        shard: &str,
        ctx: &Context,
        arn: &str,
        role: &Value,
        prepared: Option<&Decryption>,
    ) -> Result<Value, Error> {
        match self {
            Self::DynamoDb(_) => {
                let mut event: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
                event["eventSourceARN"] = json!(arn);
                if let Some(identity) = event.get_mut("userIdentity") {
                    *identity =
                        json!({"type":identity["Type"],"principalId":identity["PrincipalId"]});
                }
                Ok(event)
            }
            Self::Kinesis(_) => {
                let seq = row.get::<_, i64>(0)?;
                let arrival = row.get::<_, f64>(1)?;
                let key = row.get::<_, String>(2)?;
                let data = row.get::<_, Vec<u8>>(3)?;
                #[cfg(feature = "kinesis")]
                let data = crate::kinesis::encryption::decrypt_prepared(
                    db,
                    ctx,
                    arn.split("/consumer/").next().expect("source"),
                    shard,
                    seq,
                    &key,
                    data,
                    row.get::<_, Option<String>>(4)?.as_deref(),
                    prepared,
                )?;
                #[cfg(not(feature = "kinesis"))]
                let _ = (db, prepared);
                Ok(
                    json!({"kinesis":{"kinesisSchemaVersion":"1.0","partitionKey":key,"sequenceNumber":format!("{seq:056}"),"data":base64::engine::general_purpose::STANDARD.encode(data),"approximateArrivalTimestamp":arrival},"eventSource":"aws:kinesis","eventVersion":"1.0","eventID":format!("{shard}:{seq:056}"),"eventName":"aws:kinesis:record","invokeIdentityArn":role,"awsRegion":ctx.region,"eventSourceARN":arn.split("/consumer/").next().expect("source")}),
                )
            }
        }
    }
}

/// Private, scoped source reads; no Lambda tables or payload copies are required.
pub fn handle(
    store: &Store,
    ctx: &Context,
    service: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    handle_prepared(store, ctx, service, action, input, None)
}
pub(crate) fn handle_prepared(
    store: &Store,
    ctx: &Context,
    service: &str,
    action: &str,
    input: &Value,
    prepared: Option<&Decryption>,
) -> Result<Value, Error> {
    let arn = required(input, "SourceARN")?;
    if arn.split(':').nth(2) != Some(service) || !matches!(service, "kinesis" | "dynamodb") {
        return Err(invalid("Invalid stream source service"));
    }
    if !matches!(
        action,
        "GetLambdaSource" | "ReadLambdaSource" | "GetPipeSource" | "ReleasePipeSource"
    ) {
        return Err(Error::unsupported("Stream source operation"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    #[cfg(feature = "dynamodb")]
    if service == "dynamodb" {
        crate::dynamodb::authorization::check(&tx, ctx, action, input)?;
    }
    let pin = matches!(action, "GetPipeSource" | "ReleasePipeSource");
    if pin
        && ((service == "kinesis" && !cfg!(feature = "kinesis"))
            || (service == "dynamodb" && !cfg!(feature = "dynamodb")))
    {
        return Err(Error::unsupported("Source service is disabled"));
    }
    let reader = if pin {
        let reader = required(input, "Reader")?;
        uuid::Uuid::parse_str(reader).map_err(|_| invalid("Invalid pipe reader"))?;
        let prefix = format!(
            "arn:{}:{service}:{}:{}:",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        if !arn.starts_with(&prefix) {
            return Err(invalid("Invalid pipe source scope"));
        }
        Some(reader)
    } else {
        None
    };
    let request = json!([
        input["StartingPosition"],
        input["StartingPositionTimestamp"]
    ])
    .to_string();
    let previous: Option<(String, String, String, String, Option<String>)> = if let Some(reader) =
        reader
    {
        tx.query_row(
            "SELECT account,region,arn,request,snapshot FROM stream_source_pins WHERE reader=?1",
            [reader],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?
    } else {
        None
    };
    if let Some((account, region, source, _, _)) = &previous {
        if account != &ctx.account || region != &ctx.region || source != arn {
            return Err(invalid("Pipe reader belongs to a different source scope"));
        }
    }
    if action == "ReleasePipeSource" {
        // Keep a tombstone so a delayed initialization cannot resurrect a deleted pipe's pin.
        tx.execute("INSERT INTO stream_source_pins(reader,account,region,arn,request,snapshot) VALUES(?1,?2,?3,?4,'',NULL) ON CONFLICT(reader) DO UPDATE SET snapshot=NULL",params![reader,ctx.account,ctx.region,arn])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if let Some((_, _, _, old, snapshot)) = &previous {
        if snapshot.is_none() {
            return Err(invalid("Pipe source reader was released"));
        }
        if old != &request {
            return Err(invalid("Pipe starting position cannot be changed"));
        }
    }
    #[cfg(feature = "dynamodb")]
    if service == "dynamodb" {
        crate::dynamodb::streams::prune(&tx)?;
    }
    let (source, description) = Source::load(&tx, ctx, arn)?;
    let table = match &source {
        Source::Kinesis(_) => "kinesis_source_identities",
        Source::DynamoDb(_) => "dynamodb_source_identities",
    };
    if matches!(action, "GetLambdaSource" | "GetPipeSource") {
        tx.execute(
            &format!("INSERT OR IGNORE INTO {table}(stream,identity) VALUES(?1,?2)"),
            params![source.id(), uuid::Uuid::new_v4().to_string()],
        )?;
    }
    let identity: Option<String> = tx
        .query_row(
            &format!("SELECT identity FROM {table} WHERE stream=?1"),
            [source.id()],
            |r| r.get(0),
        )
        .optional()?;
    let identity = identity
        .ok_or_else(|| invalid("Source stream was replaced; recreate the event-source mapping"))?;
    if input.get("Source").is_some_and(|v| v != &identity) {
        return Err(invalid(
            "Source stream was replaced; recreate the event-source mapping",
        ));
    }
    if let Some((_, _, _, _, Some(snapshot))) = previous {
        let snapshot: Value = serde_json::from_str(&snapshot)?;
        if snapshot["Source"] != identity {
            return Err(invalid("Source stream was replaced; recreate the pipe"));
        }
        tx.commit()?;
        return Ok(snapshot);
    }
    let shards = match &source {
        Source::Kinesis(id) => {
            let mut stmt = tx.prepare("SELECT document,closed IS NOT NULL FROM kinesis_shards WHERE stream=?1 ORDER BY shard")?;
            stmt.query_map([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .map(|(doc, closed)| Ok((serde_json::from_str::<Value>(&doc)?, closed)))
                .collect::<Result<Vec<_>, Error>>()?
        }
        Source::DynamoDb(_) => vec![(
            description["Shards"][0].clone(),
            description["StreamStatus"] == "DISABLED",
        )],
    };
    let result = if matches!(action, "GetLambdaSource" | "GetPipeSource") {
        let position = input["StartingPosition"].as_str().unwrap_or("TRIM_HORIZON");
        if !matches!(position, "TRIM_HORIZON" | "LATEST" | "AT_TIMESTAMP")
            || (service == "dynamodb" && position == "AT_TIMESTAMP")
        {
            return Err(invalid("Invalid StartingPosition"));
        }
        let timestamp = if position == "AT_TIMESTAMP" {
            Some(
                input["StartingPositionTimestamp"]
                    .as_f64()
                    .filter(|v| v.is_finite() && *v >= 0.0 && *v <= now())
                    .ok_or_else(|| invalid("Invalid StartingPositionTimestamp"))?,
            )
        } else {
            None
        };
        let shards = shards.into_iter().map(|(doc,closed)| {
            let shard = required(&doc,"ShardId")?;
            let checkpoint = match (&source, position) {
                (Source::Kinesis(id),"LATEST") => tx.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2",params![id,shard],|r|r.get::<_,i64>(0))?,
                (Source::Kinesis(id),"AT_TIMESTAMP") => tx.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2 AND arrival<?3",params![id,shard,timestamp],|r|r.get::<_,i64>(0))?,
                (Source::DynamoDb(id),"LATEST") => tx.query_row("SELECT last_seq FROM dynamodb_streams WHERE id=?1",[id],|r|r.get::<_,i64>(0))?,
                _ => 0,
            };
            Ok(json!({"Document":doc,"Closed":closed,"Checkpoint":checkpoint}))
        }).collect::<Result<Vec<_>,Error>>()?;
        json!({"Source":identity,"StreamId":source.id(),"Description":description,"Shards":shards})
    } else {
        if input["Source"] != identity {
            return Err(invalid("Source identity is required"));
        }
        let shard = required(input, "ShardId")?;
        let (_, closed) = shards
            .iter()
            .find(|(doc, _)| doc["ShardId"] == shard)
            .ok_or_else(|| invalid("Source shard does not exist"))?;
        let after = input["After"]
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(|| invalid("Invalid source checkpoint"))?;
        let end = input
            .get("End")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_i64()
                    .filter(|v| *v >= after)
                    .ok_or_else(|| invalid("Invalid source batch end"))
            })
            .transpose()?;
        let limit = input["Limit"]
            .as_i64()
            .filter(|v| (1..=10000).contains(v))
            .ok_or_else(|| invalid("Invalid source batch size"))?;
        let through = input["FilterThrough"]
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(|| invalid("Invalid filter checkpoint"))?;
        let admitted = input.get("Admitted").cloned().unwrap_or(json!([]));
        if admitted
            .as_array()
            .is_none_or(|v| v.len() > 10000 || v.iter().any(|s| s.as_i64().is_none_or(|s| s < 0)))
        {
            return Err(invalid("Invalid admitted sequences"));
        }
        #[cfg(feature = "kinesis")]
        if service == "kinesis" && arn.contains("/consumer/") {
            let reader = required(input, "Reader")?;
            uuid::Uuid::parse_str(reader).map_err(|_| invalid("Invalid Lambda reader"))?;
            crate::kinesis::claim_subscription(
                &tx,
                arn,
                source.id(),
                shard,
                &format!("lambda:{reader}"),
            )?;
        }
        let cutoff = if service == "kinesis" {
            now() - description["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0
        } else {
            now() - 86400.0
        };
        let sql = match &source {
            Source::Kinesis(_) => {
                "SELECT seq,arrival,partition_key,data,kms_key FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq IN (SELECT value FROM json_each(?5)) AND seq>?3 AND seq<=?8 AND (?4 IS NULL OR seq<=?4) AND arrival>=?7 UNION ALL SELECT seq,arrival,partition_key,data,kms_key FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>max(?3,?8) AND (?4 IS NULL OR seq<=?4) AND arrival>=?7 ORDER BY seq LIMIT ?6"
            }
            Source::DynamoDb(_) => {
                "SELECT seq,created,document FROM dynamodb_stream_records WHERE stream=?1 AND ?2 IS NOT NULL AND seq IN (SELECT value FROM json_each(?5)) AND seq>?3 AND seq<=?8 AND (?4 IS NULL OR seq<=?4) AND created>=?7 UNION ALL SELECT seq,created,document FROM dynamodb_stream_records WHERE stream=?1 AND ?2 IS NOT NULL AND seq>max(?3,?8) AND (?4 IS NULL OR seq<=?4) AND created>=?7 ORDER BY seq LIMIT ?6"
            }
        };
        let live_sql = match &source {
            Source::Kinesis(_) => {
                "SELECT seq FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>?3 AND arrival>=?4 AND seq IN (SELECT value FROM json_each(?5)) ORDER BY seq"
            }
            Source::DynamoDb(_) => {
                "SELECT seq FROM dynamodb_stream_records WHERE stream=?1 AND ?2 IS NOT NULL AND seq>?3 AND created>=?4 AND seq IN (SELECT value FROM json_each(?5)) ORDER BY seq"
            }
        };
        let mut live = tx.prepare(live_sql)?;
        let admitted = live
            .query_map(
                params![source.id(), shard, after, cutoff, admitted.to_string()],
                |r| r.get::<_, i64>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let mut stmt = tx.prepare(sql)?;
        let mut rows = stmt.query(params![
            source.id(),
            shard,
            after,
            end,
            serde_json::to_string(&admitted)?,
            limit + 1,
            cutoff,
            through
        ])?;
        let mut records = Vec::new();
        let mut size = 0;
        let mut next = Value::Null;
        while let Some(row) = rows.next()? {
            let seq = row.get::<_, i64>(0)?;
            let arrival = row.get::<_, f64>(1)?;
            if records.len() >= limit as usize || size >= 6 * 1024 * 1024 {
                next = json!({"Sequence":seq,"Arrival":arrival});
                break;
            }
            let record =
                source.record_prepared(&tx, row, shard, ctx, arn, &Value::Null, prepared)?;
            size += serde_json::to_vec(&record)?.len() + 1;
            records.push(json!({"Sequence":seq,"Arrival":arrival,"Record":record}));
        }
        json!({"Source":identity,"ShardId":shard,"Closed":closed,"Records":records,"Next":next,"Admitted":admitted})
    };
    if let Some(reader) = reader {
        tx.execute("INSERT INTO stream_source_pins(reader,account,region,arn,request,snapshot) VALUES(?1,?2,?3,?4,?5,?6)",params![reader,ctx.account,ctx.region,arn,request,result.to_string()])?;
    }
    tx.commit()?;
    Ok(result)
}

#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    service: &str,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    #[cfg(feature = "kinesis")]
    if service == "kinesis" && action == "ReadLambdaSource" {
        let metadata = handle(
            store,
            ctx,
            service,
            "GetLambdaSource",
            &json!({"SourceARN":input["SourceARN"],"Source":input["Source"]}),
        )?;
        let after = input["After"]
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(|| invalid("Invalid source checkpoint"))?;
        let end = input
            .get("End")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_i64()
                    .filter(|v| *v >= after)
                    .ok_or_else(|| invalid("Invalid source end"))
            })
            .transpose()?;
        let through = input["FilterThrough"]
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(|| invalid("Invalid filter checkpoint"))?;
        let admitted: Vec<i64> = serde_json::from_value(input["Admitted"].clone())
            .map_err(|_| invalid("Invalid admitted records"))?;
        if admitted.len() > 10000 || admitted.iter().any(|v| *v < 0) {
            return Err(invalid("Invalid admitted records"));
        }
        let limit = input["Limit"]
            .as_u64()
            .filter(|v| (1..=10000).contains(v))
            .ok_or_else(|| invalid("Invalid source batch size"))?;
        let prepared = crate::kinesis::discovered::prepare_decryption(
            store,
            ctx,
            metadata["StreamId"]
                .as_i64()
                .ok_or_else(|| Error::internal("Invalid source identity"))?,
            Some(required(input, "ShardId")?),
            after,
            end,
            through,
            &admitted,
            limit,
            6 * 1024 * 1024,
            services,
        )
        .await?;
        return handle_prepared(store, ctx, service, action, input, Some(&prepared));
    }
    #[cfg(not(feature = "kinesis"))]
    let _ = services;
    handle(store, ctx, service, action, input)
}
