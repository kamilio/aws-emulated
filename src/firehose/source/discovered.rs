use super::*;
use crate::discovery::Discovery;

pub(in crate::firehose) async fn prepare(
    ctx: &Context,
    config: &Value,
    services: &Discovery,
) -> Result<(String, i64, f64), Error> {
    validate(ctx, config)?;
    let result = services
        .json(
            ctx,
            "kinesis",
            "AwsEmulatedKinesis.GetSource",
            &json!({"StreamARN":config["KinesisStreamARN"]}),
        )
        .await
        .map_err(|error| {
            if error.status.is_client_error() && error.code != "ServiceDisabled" {
                invalid("Create an active Kinesis source stream first")
            } else {
                error
            }
        })?;
    let identity = required(&result, "Source")?.to_owned();
    let after = required(&result, "AfterSequenceNumber")?
        .parse::<i64>()
        .ok()
        .filter(|v| *v >= 0)
        .ok_or_else(|| Error::internal("Invalid Kinesis source checkpoint"))?;
    let started = result["DeliveryStartTimestamp"]
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .ok_or_else(|| Error::internal("Invalid Kinesis source start timestamp"))?;
    Ok((identity, after, started))
}

pub(in crate::firehose) async fn poll(store: &Store, services: &Discovery) -> Result<(), Error> {
    let ids = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT delivery FROM firehose_kinesis_sources WHERE remote_source IS NOT NULL AND next_poll<=?1 ORDER BY delivery")?;
        stmt.query_map([now()], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for id in ids {
        let saved = {
            let db = store.lock()?;
            db.query_row("SELECT s.remote_source,s.after_seq,f.account,f.region,json_extract(f.document,'$.Source.KinesisStreamSourceDescription.KinesisStreamARN') FROM firehose_kinesis_sources s JOIN firehose_streams f ON f.id=s.delivery WHERE s.delivery=?1 AND s.remote_source IS NOT NULL", [id],
                |r| Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?))).optional()?
        };
        let Some((identity, after, account, region, arn)) = saved else {
            continue;
        };
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = ingest(store, services, &ctx, id, &identity, after, &arn).await;
        if let Err(error) = result {
            // A failed concurrent read must not overwrite a newer checkpoint.
            store.lock()?.execute("UPDATE firehose_kinesis_sources SET next_poll=?4,last_error=?5 WHERE delivery=?1 AND remote_source=?2 AND after_seq=?3", params![id,identity,after,now()+1.0,error.to_string()])?;
        }
    }
    Ok(())
}

async fn ingest(
    store: &Store,
    services: &Discovery,
    ctx: &Context,
    id: i64,
    identity: &str,
    after: i64,
    arn: &str,
) -> Result<(), Error> {
    let result = services
        .json(
            ctx,
            "kinesis",
            "AwsEmulatedKinesis.ReadSource",
            &json!({"StreamARN":arn,"Source":identity,"AfterSequenceNumber":after.to_string()}),
        )
        .await?;
    if result["Source"] != identity {
        return Err(Error::internal("Kinesis source identity mismatch"));
    }
    let values = result["Records"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid Kinesis source records"))?;
    let mut records = Vec::new();
    let mut position = after;
    for value in values {
        let seq = required(value, "SequenceNumber")?
            .parse::<i64>()
            .ok()
            .filter(|v| *v > position)
            .ok_or_else(|| Error::internal("Invalid Kinesis source sequence"))?;
        let data = STANDARD
            .decode(
                value["Data"]
                    .as_str()
                    .ok_or_else(|| Error::internal("Invalid Kinesis source data"))?,
            )
            .map_err(|_| Error::internal("Invalid Kinesis source data"))?;
        let arrival = value["ApproximateArrivalTimestamp"]
            .as_f64()
            .filter(|v| v.is_finite() && *v >= 0.0)
            .ok_or_else(|| Error::internal("Invalid Kinesis source timestamp"))?;
        records.push((seq, data, arrival));
        position = seq;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let current: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM firehose_kinesis_sources WHERE delivery=?1 AND remote_source=?2 AND after_seq=?3)", params![id,identity,after], |r| r.get(0))?;
    if !current {
        return Ok(());
    }
    let position = append(&tx, id, records, after)?;
    tx.execute("UPDATE firehose_kinesis_sources SET after_seq=?2,next_poll=?3,last_error=NULL WHERE delivery=?1", params![id,position,now()+1.0])?;
    tx.commit()?;
    Ok(())
}
