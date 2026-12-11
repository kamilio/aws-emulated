//! Source-specific shard storage and Lambda event envelopes.
use super::*;
#[cfg(feature = "discovery")]
pub(super) mod discovered;
use crate::stream_source::Source as Local;

pub(super) enum Source {
    Local(Local),
    Remote(Value),
}

impl Source {
    pub(super) fn load(
        db: &Connection,
        ctx: &Context,
        arn: &str,
        observed: Option<&Value>,
    ) -> Result<(Self, Value), Error> {
        if let Some(observed) = observed {
            if observed["StreamId"].as_i64().is_none()
                || observed["Source"].as_str().is_none()
                || observed["Shards"].as_array().is_none()
                || !observed["Description"].is_object()
            {
                return Err(Error::internal("Invalid stream source observation"));
            }
            return Ok((
                Self::Remote(observed.clone()),
                observed["Description"].clone(),
            ));
        }
        #[cfg(feature = "dynamodb")]
        if arn.contains(":dynamodb:") {
            crate::dynamodb::authorization::check(db, ctx, "GetLambdaSource", &json!({"SourceARN":arn}))?;
        }
        let (source, description) = Local::load(db, ctx, arn)?;
        Ok((Self::Local(source), description))
    }
    pub(super) fn id(&self) -> i64 {
        match self {
            Self::Local(source) => source.id(),
            Self::Remote(value) => value["StreamId"].as_i64().expect("source ID"),
        }
    }
    pub(super) fn remote(&self) -> Option<&str> {
        match self {
            Self::Remote(value) => value["Source"].as_str(),
            _ => None,
        }
    }
    pub(super) fn initialize(
        &self,
        db: &Connection,
        mapping: &str,
        doc: &Value,
        description: &Value,
    ) -> Result<(), Error> {
        db.execute(
            "INSERT INTO lambda_stream_sources(mapping,stream,remote_source) VALUES(?1,?2,?3)",
            params![mapping, self.id(), self.remote()],
        )?;
        if let Self::Remote(value) = self {
            for entry in value["Shards"].as_array().expect("shards") {
                db.execute("INSERT INTO lambda_stream_shards(mapping,shard,checkpoint,done) VALUES(?1,?2,?3,?4)",params![mapping,required(&entry["Document"],"ShardId")?,entry["Checkpoint"].as_i64().ok_or_else(||Error::internal("Invalid stream checkpoint"))?,entry["Closed"]==true && doc["StartingPosition"]=="LATEST"])?;
            }
            return Ok(());
        }
        let shards = match self {
            Self::Local(Local::Kinesis(id)) => {
                let mut stmt = db.prepare(
                    "SELECT shard,closed IS NOT NULL FROM kinesis_shards WHERE stream=?1",
                )?;
                stmt.query_map([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?
            }
            Self::Remote(_) => unreachable!(),
            Self::Local(Local::DynamoDb(_)) => vec![(
                required(&description["Shards"][0], "ShardId")?.to_owned(),
                description["StreamStatus"] == "DISABLED",
            )],
        };
        for (shard, closed) in shards {
            let checkpoint=match (self,required(doc,"StartingPosition")?) {
                (Self::Local(Local::Kinesis(id)),"LATEST")=>db.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2",params![id,shard],|r|r.get::<_,i64>(0))?,
                (Self::Local(Local::Kinesis(id)),"AT_TIMESTAMP")=>db.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2 AND arrival<?3",params![id,shard,doc["StartingPositionTimestamp"].as_f64()],|r|r.get::<_,i64>(0))?,
                (Self::Local(Local::DynamoDb(id)),"LATEST")=>db.query_row("SELECT last_seq FROM dynamodb_streams WHERE id=?1",[id],|r|r.get::<_,i64>(0))?,
                _=>0,
            };
            db.execute("INSERT INTO lambda_stream_shards(mapping,shard,checkpoint,done) VALUES(?1,?2,?3,?4)",params![mapping,shard,checkpoint,closed&&doc["StartingPosition"]=="LATEST"])?;
        }
        Ok(())
    }
    pub(super) fn refresh(
        &self,
        db: &Connection,
        mapping: &str,
        description: &Value,
    ) -> Result<(), Error> {
        match self {
            Self::Remote(value) => {
                for entry in value["Shards"].as_array().expect("shards") {
                    db.execute(
                        "INSERT OR IGNORE INTO lambda_stream_shards(mapping,shard) VALUES(?1,?2)",
                        params![mapping, required(&entry["Document"], "ShardId")?],
                    )?;
                }
            }
            Self::Local(Local::Kinesis(id)) => {
                let cutoff =
                    now() - description["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0;
                db.execute(
                    "DELETE FROM kinesis_records WHERE stream=?1 AND arrival<?2",
                    params![id, cutoff],
                )?;
                db.execute("INSERT OR IGNORE INTO lambda_stream_shards(mapping,shard) SELECT ?1,shard FROM kinesis_shards WHERE stream=?2",params![mapping,id])?;
            }
            Self::Local(Local::DynamoDb(_)) => {
                #[cfg(feature = "dynamodb")]
                crate::dynamodb::streams::prune(db)?;
            }
        }
        Ok(())
    }
    fn shards_sql(&self) -> &'static str {
        match self {
            Self::Remote(_) => unreachable!("remote source uses observed records"),
            Self::Local(Local::Kinesis(_)) => {
                "SELECT p.shard,p.checkpoint,p.window_started,p.batch_end,s.document,s.closed IS NOT NULL FROM lambda_stream_shards p JOIN kinesis_shards s ON s.stream=?2 AND s.shard=p.shard WHERE p.mapping=?1 AND p.done=0 AND p.next_poll<=?3 ORDER BY p.next_poll,p.shard"
            }
            Self::Local(Local::DynamoDb(_)) => {
                "SELECT p.shard,p.checkpoint,p.window_started,p.batch_end,json_extract(s.document,'$.Shards[0]'),s.closed IS NOT NULL FROM lambda_stream_shards p JOIN dynamodb_streams s ON s.id=?2 AND json_extract(s.document,'$.Shards[0].ShardId')=p.shard WHERE p.mapping=?1 AND p.done=0 AND p.next_poll<=?3 ORDER BY p.next_poll,p.shard"
            }
        }
    }
    fn positions_sql(&self) -> &'static str {
        match self {
            Self::Remote(_) => unreachable!("remote source uses observed records"),
            Self::Local(Local::Kinesis(_)) => {
                "SELECT r.seq,r.arrival FROM kinesis_records r WHERE r.stream=?1 AND r.shard=?2 AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
            Self::Local(Local::DynamoDb(_)) => {
                "SELECT r.seq,r.created FROM dynamodb_stream_records r WHERE r.stream=?1 AND ?2 IS NOT NULL AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
        }
    }
    fn records_sql(&self) -> &'static str {
        match self {
            Self::Remote(_) => unreachable!("remote source uses observed records"),
            Self::Local(Local::Kinesis(_)) => {
                "SELECT r.seq,r.arrival,r.partition_key,r.data,r.kms_key FROM kinesis_records r WHERE r.stream=?1 AND r.shard=?2 AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
            Self::Local(Local::DynamoDb(_)) => {
                "SELECT r.seq,r.created,r.document FROM dynamodb_stream_records r WHERE r.stream=?1 AND ?2 IS NOT NULL AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
        }
    }
}

pub(super) type Shard = (String, i64, Option<f64>, Option<i64>, String, bool);
impl Source {
    pub(super) fn shards(&self, db: &Connection, mapping: &str) -> Result<Vec<Shard>, Error> {
        if let Self::Remote(value) = self {
            let mut stmt = db.prepare("SELECT shard,checkpoint,window_started,batch_end FROM lambda_stream_shards WHERE mapping=?1 AND done=0 AND next_poll<=?2 ORDER BY next_poll,shard")?;
            let rows = stmt
                .query_map(params![mapping, now()], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, Option<f64>>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            return rows
                .into_iter()
                .filter_map(|(shard, checkpoint, window, end)| {
                    value["Shards"]
                        .as_array()
                        .expect("shards")
                        .iter()
                        .find(|v| v["Document"]["ShardId"] == shard)
                        .map(|v| {
                            Ok((
                                shard,
                                checkpoint,
                                window,
                                end,
                                v["Document"].to_string(),
                                v["Closed"] == true,
                            ))
                        })
                })
                .collect();
        }
        let mut stmt = db.prepare(self.shards_sql())?;
        Ok(stmt
            .query_map(params![mapping, self.id(), now()], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?)
    }
    pub(super) fn positions(
        &self,
        db: &Connection,
        shard: &str,
        after: i64,
        end: Option<i64>,
        limit: i64,
        mapping: Option<&str>,
    ) -> Result<Vec<(i64, f64)>, Error> {
        if let Self::Remote(value) = self {
            let excluded = excluded(db, mapping, shard, &value["Batch"]["Records"])?;
            let mut positions = Vec::new();
            for entry in value["Batch"]["Records"]
                .as_array()
                .ok_or_else(|| Error::internal("Missing remote stream records"))?
            {
                let seq = entry["Sequence"]
                    .as_i64()
                    .ok_or_else(|| Error::internal("Invalid stream sequence"))?;
                if seq > after && end.is_none_or(|end| seq <= end) && !excluded.contains(&seq) {
                    positions.push((
                        seq,
                        entry["Arrival"]
                            .as_f64()
                            .ok_or_else(|| Error::internal("Invalid arrival"))?,
                    ));
                    if positions.len() >= limit as usize {
                        break;
                    }
                }
            }
            // The worker only asks beyond this bounded batch to test for remaining data.
            if positions.is_empty()
                && end.is_none()
                && let Some(seq) = value["Batch"]["Next"]["Sequence"]
                    .as_i64()
                    .filter(|seq| *seq > after)
            {
                positions.push((
                    seq,
                    value["Batch"]["Next"]["Arrival"]
                        .as_f64()
                        .ok_or_else(|| Error::internal("Invalid next arrival"))?,
                ));
            }
            return Ok(positions);
        }
        let mut stmt = db.prepare(self.positions_sql())?;
        Ok(stmt
            .query_map(params![self.id(), shard, after, end, limit, mapping], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?)
    }
    pub(super) fn records(
        &self,
        db: &Connection,
        job: &Mapping,
        shard: &str,
        after: i64,
        end: Option<i64>,
        limit: i64,
        mapping: Option<&str>,
        role: &Value,
        prepared: Option<&crate::stream_source::Decryption>,
    ) -> Result<Vec<(i64, f64, Value)>, Error> {
        if let Self::Remote(value) = self {
            let excluded = excluded(db, mapping, shard, &value["Batch"]["Records"])?;
            let mut records = Vec::new();
            for entry in value["Batch"]["Records"]
                .as_array()
                .ok_or_else(|| Error::internal("Missing remote stream records"))?
            {
                let seq = entry["Sequence"]
                    .as_i64()
                    .ok_or_else(|| Error::internal("Invalid stream sequence"))?;
                if seq > after && end.is_none_or(|end| seq <= end) && !excluded.contains(&seq) {
                    let mut record = entry["Record"].clone();
                    if record.get("kinesis").is_some() {
                        record["invokeIdentityArn"] = role.clone();
                    }
                    records.push((
                        seq,
                        entry["Arrival"]
                            .as_f64()
                            .ok_or_else(|| Error::internal("Invalid arrival"))?,
                        record,
                    ));
                    if records.len() >= limit as usize {
                        break;
                    }
                }
            }
            return Ok(records);
        }
        let Self::Local(source) = self else {
            unreachable!()
        };
        let mut stmt = db.prepare(self.records_sql())?;
        let mut rows = stmt.query(params![self.id(), shard, after, end, limit, mapping])?;
        let mut records = Vec::new();
        let mut size = 0;
        while let Some(row) = rows.next()? {
            let record = source.record_prepared(
                db,
                row,
                shard,
                &job.ctx,
                required(&job.document, "EventSourceArn")?,
                role,
                prepared,
            )?;
            size += serde_json::to_vec(&record)?.len() + 1;
            records.push((row.get(0)?, row.get(1)?, record));
            if size >= 6 * 1024 * 1024 {
                break;
            }
        }
        Ok(records)
    }
}
fn excluded(
    db: &Connection,
    mapping: Option<&str>,
    shard: &str,
    records: &Value,
) -> Result<HashSet<i64>, Error> {
    let Some(mapping) = mapping else {
        return Ok(HashSet::new());
    };
    let sequences = records
        .as_array()
        .ok_or_else(|| Error::internal("Invalid source records"))?
        .iter()
        .map(|v| v["Sequence"].clone())
        .collect::<Vec<_>>();
    let mut stmt=db.prepare("SELECT seq FROM lambda_stream_filtered WHERE mapping=?1 AND shard=?2 AND seq IN (SELECT value FROM json_each(?3))")?;
    Ok(stmt
        .query_map(
            params![mapping, shard, serde_json::to_string(&sequences)?],
            |r| r.get(0),
        )?
        .collect::<Result<HashSet<_>, _>>()?)
}
