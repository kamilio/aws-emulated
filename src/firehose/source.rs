use super::*;

#[cfg(feature = "kinesis")]
pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    delivery: i64,
    config: &Value,
    started: f64,
) -> Result<Value, Error> {
    let arn = required(config, "KinesisStreamARN")?;
    let name = arn
        .strip_prefix(&format!(
            "arn:{}:kinesis:{}:{}:stream/",
            ctx.partition(),
            ctx.region,
            ctx.account
        ))
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Kinesis source must belong to this account and region"))?;
    let role = required(config, "RoleARN")?;
    if !role.starts_with(&format!(
        "arn:{}:iam::{}:role/",
        ctx.partition(),
        ctx.account
    )) || role.ends_with('/')
    {
        return Err(invalid("Source role must belong to this account"));
    }
    let source:Option<i64>=db.query_row("SELECT id FROM kinesis_streams WHERE account=?1 AND region=?2 AND name=?3 AND json_extract(document,'$.StreamStatus')='ACTIVE'",params![ctx.account,ctx.region,name],|r|r.get(0)).optional()?;
    let source = source.ok_or_else(|| invalid("Create an active Kinesis source stream first"))?;
    let after: i64 = db.query_row(
        "SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1",
        [source],
        |r| r.get(0),
    )?;
    db.execute(
        "INSERT INTO firehose_kinesis_sources(delivery,source,after_seq) VALUES(?1,?2,?3)",
        params![delivery, source, after],
    )?;
    Ok(
        json!({"KinesisStreamSourceDescription":{"KinesisStreamARN":arn,"RoleARN":role,"DeliveryStartTimestamp":started}}),
    )
}
#[cfg(not(feature = "kinesis"))]
pub(super) fn configure(
    _db: &Connection,
    _ctx: &Context,
    _delivery: i64,
    _config: &Value,
    _started: f64,
) -> Result<Value, Error> {
    Err(Error::unsupported(
        "Firehose source ingestion requires the Kinesis module",
    ))
}

pub(super) fn poll(db: &mut Connection) -> Result<(), Error> {
    let ids = {
        let mut stmt = db.prepare(
            "SELECT delivery FROM firehose_kinesis_sources WHERE next_poll<=?1 ORDER BY delivery",
        )?;
        stmt.query_map([now()], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for id in ids {
        let tx = db.transaction()?;
        match ingest(&tx, id) {
            Ok(()) => {
                tx.execute("UPDATE firehose_kinesis_sources SET next_poll=?2,last_error=NULL WHERE delivery=?1",params![id,now()+1.0])?;
                tx.commit()?;
            }
            Err(error) => {
                drop(tx);
                db.execute("UPDATE firehose_kinesis_sources SET next_poll=?2,last_error=?3 WHERE delivery=?1",params![id,now()+1.0,error.to_string()])?;
            }
        }
    }
    Ok(())
}

#[cfg(feature = "kinesis")]
fn ingest(db: &Connection, id: i64) -> Result<(), Error> {
    let (source,after,account,region):(i64,i64,String,String)=db.query_row("SELECT s.source,s.after_seq,f.account,f.region FROM firehose_kinesis_sources s JOIN firehose_streams f ON f.id=s.delivery WHERE s.delivery=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    // Source IDs survive neither deletion nor recreation; never bind by name here.
    let retention:Option<f64>=db.query_row("SELECT json_extract(document,'$.RetentionPeriodHours') FROM kinesis_streams WHERE id=?1 AND account=?2 AND region=?3",params![source,account,region],|r|r.get(0)).optional()?;
    let retention = retention.ok_or_else(|| {
        Error::new(
            "ResourceNotFoundException",
            "Kinesis source was deleted or replaced",
        )
    })?;
    let mut stmt=db.prepare("SELECT seq,data,arrival,shard,partition_key,kms_key FROM kinesis_records WHERE stream=?1 AND seq>?2 AND arrival>=?3 ORDER BY seq LIMIT 1000")?;
    let mut rows = stmt.query(params![source, after, now() - retention * 3600.0])?;
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let arn: String = db.query_row(
        "SELECT json_extract(document,'$.StreamARN') FROM kinesis_streams WHERE id=?1",
        [source],
        |r| r.get(0),
    )?;
    let mut size = 0;
    let mut position = after;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let data = crate::kinesis::decrypt_record(
            db,
            &ctx,
            &arn,
            &row.get::<_, String>(3)?,
            seq,
            &row.get::<_, String>(4)?,
            row.get(1)?,
            row.get::<_, Option<String>>(5)?.as_deref(),
        )?;
        let arrival: f64 = row.get(2)?;
        if size > 0 && size + data.len() > 10 * 1024 * 1024 {
            break;
        }
        size += data.len();
        for record in aggregate::records(data) {
            db.execute(
                "INSERT INTO firehose_records(stream,data,arrived) VALUES(?1,?2,?3)",
                params![id, record, arrival],
            )?;
        }
        position = seq;
    }
    if position != after {
        db.execute(
            "UPDATE firehose_kinesis_sources SET after_seq=?2 WHERE delivery=?1",
            params![id, position],
        )?;
    }
    Ok(())
}
#[cfg(not(feature = "kinesis"))]
fn ingest(_db: &Connection, _id: i64) -> Result<(), Error> {
    Err(Error::unsupported(
        "Firehose source ingestion requires the Kinesis module",
    ))
}

#[cfg(feature = "kinesis")]
mod aggregate {
    use md5::{Digest, Md5};
    use prost::Message;
    #[derive(Message)]
    struct Aggregate {
        #[prost(string, repeated, tag = "1")]
        partition_keys: Vec<String>,
        #[prost(string, repeated, tag = "2")]
        hash_keys: Vec<String>,
        #[prost(message, repeated, tag = "3")]
        records: Vec<Record>,
    }
    #[derive(Message)]
    struct Record {
        #[prost(uint64, optional, tag = "1")]
        partition_key: Option<u64>,
        #[prost(uint64, optional, tag = "2")]
        hash_key: Option<u64>,
        #[prost(bytes = "vec", optional, tag = "3")]
        data: Option<Vec<u8>>,
    }
    pub(super) fn records(data: Vec<u8>) -> Vec<Vec<u8>> {
        if data.len() < 20 || !data.starts_with(b"\xf3\x89\x9a\xc2") {
            return vec![data];
        }
        let message = &data[4..data.len() - 16];
        if Md5::digest(message).as_slice() != &data[data.len() - 16..] {
            return vec![data];
        }
        let Ok(aggregate) = Aggregate::decode(message) else {
            return vec![data];
        };
        if aggregate.records.is_empty() {
            return vec![data];
        }
        let records = aggregate
            .records
            .into_iter()
            .map(|r| {
                if r.partition_key
                    .is_none_or(|v| v >= aggregate.partition_keys.len() as u64)
                    || r.hash_key
                        .is_some_and(|v| v >= aggregate.hash_keys.len() as u64)
                {
                    return None;
                }
                r.data
            })
            .collect::<Option<Vec<_>>>();
        records.unwrap_or_else(|| vec![data])
    }
}
