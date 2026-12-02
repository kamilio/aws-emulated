use super::*;

#[cfg(feature = "kinesis")]
pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    delivery: i64,
    config: &Value,
    started: f64,
) -> Result<Value, Error> {
    let name = validate(ctx, config)?;
    let arn = required(config, "KinesisStreamARN")?;
    let role = required(config, "RoleARN")?;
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
            "SELECT delivery FROM firehose_kinesis_sources WHERE next_poll<=?1 AND remote_source IS NULL ORDER BY delivery",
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
    ingest_prepared(db, id, None)
}
#[cfg(feature = "kinesis")]
fn ingest_prepared(
    db: &Connection,
    id: i64,
    prepared: Option<&crate::stream_source::Decryption>,
) -> Result<(), Error> {
    let (source,after,account,region):(i64,i64,String,String)=db.query_row("SELECT s.source,s.after_seq,f.account,f.region FROM firehose_kinesis_sources s JOIN firehose_streams f ON f.id=s.delivery WHERE s.delivery=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let records = crate::kinesis::source_records_prepared(db, &ctx, source, after, prepared)?;
    let position = append(db, id, records, after)?;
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

#[cfg(any(feature = "kinesis", feature = "discovery"))]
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

#[cfg(any(feature = "kinesis", feature = "discovery"))]
pub(super) fn validate<'a>(ctx: &Context, config: &'a Value) -> Result<&'a str, Error> {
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
    Ok(name)
}

#[cfg(any(feature = "kinesis", feature = "discovery"))]
fn append(
    db: &Connection,
    id: i64,
    records: Vec<(i64, Vec<u8>, f64)>,
    after: i64,
) -> Result<i64, Error> {
    let mut position = after;
    for (seq, data, arrival) in records {
        for record in aggregate::records(data) {
            db.execute(
                "INSERT INTO firehose_records(stream,data,arrived) VALUES(?1,?2,?3)",
                params![id, record, arrival],
            )?;
        }
        position = seq;
    }
    Ok(position)
}

#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub(super) use discovered::{poll as poll_discovered, prepare};

#[cfg(all(feature = "kinesis", feature = "discovery"))]
pub(super) async fn poll_local_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT s.delivery,s.source,s.after_seq,f.account,f.region FROM firehose_kinesis_sources s JOIN firehose_streams f ON f.id=s.delivery WHERE s.remote_source IS NULL AND s.next_poll<=?1 ORDER BY s.delivery")?;
        stmt.query_map([now()], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (id, source, after, account, region) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let prepared = crate::kinesis::discovered::prepare_decryption(
            store,
            &ctx,
            source,
            None,
            after,
            None,
            after,
            &[],
            1000,
            10 * 1024 * 1024,
            services,
        )
        .await;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let current:Option<(i64,i64)>=tx.query_row("SELECT source,after_seq FROM firehose_kinesis_sources WHERE delivery=?1 AND remote_source IS NULL",[id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if current != Some((source, after)) {
            continue;
        }
        let result = prepared.and_then(|p| ingest_prepared(&tx, id, Some(&p)));
        match result {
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
