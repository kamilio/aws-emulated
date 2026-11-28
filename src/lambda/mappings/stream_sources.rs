//! Source-specific shard storage and Lambda event envelopes.
use super::*;

pub(super) enum Source {
    Kinesis(i64),
    DynamoDb(i64),
}
impl Source {
    pub(super) fn load(db: &Connection, ctx: &Context, arn: &str) -> Result<(Self, Value), Error> {
        let dynamodb = arn.split(':').nth(2) == Some("dynamodb");
        let service = if dynamodb { "dynamodb" } else { "kinesis" };
        if (dynamodb && !cfg!(feature = "dynamodb")) || (!dynamodb && !cfg!(feature = "kinesis")) {
            return Err(Error::unsupported("Source service is disabled"));
        }
        let prefix = format!(
            "arn:{}:{service}:{}:{}:",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let resource = arn.strip_prefix(&prefix).ok_or_else(|| {
            invalid("Stream source must belong to the function account and region")
        })?;
        let row: Option<(i64, String)> = if dynamodb {
            if !resource.starts_with("table/") || !resource.contains("/stream/") {
                return Err(invalid("DynamoDB source must be a stream ARN"));
            }
            db.query_row("SELECT id,document FROM dynamodb_streams WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?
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
    pub(super) fn id(&self) -> i64 {
        match self {
            Self::Kinesis(id) | Self::DynamoDb(id) => *id,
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
            "INSERT INTO lambda_stream_sources(mapping,stream) VALUES(?1,?2)",
            params![mapping, self.id()],
        )?;
        let shards = match self {
            Self::Kinesis(id) => {
                let mut stmt = db.prepare(
                    "SELECT shard,closed IS NOT NULL FROM kinesis_shards WHERE stream=?1",
                )?;
                stmt.query_map([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?
            }
            Self::DynamoDb(_) => vec![(
                required(&description["Shards"][0], "ShardId")?.to_owned(),
                description["StreamStatus"] == "DISABLED",
            )],
        };
        for (shard, closed) in shards {
            let checkpoint=match (self,required(doc,"StartingPosition")?) {
                (Self::Kinesis(id),"LATEST")=>db.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2",params![id,shard],|r|r.get::<_,i64>(0))?,
                (Self::Kinesis(id),"AT_TIMESTAMP")=>db.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2 AND arrival<?3",params![id,shard,doc["StartingPositionTimestamp"].as_f64()],|r|r.get::<_,i64>(0))?,
                (Self::DynamoDb(id),"LATEST")=>db.query_row("SELECT last_seq FROM dynamodb_streams WHERE id=?1",[id],|r|r.get::<_,i64>(0))?,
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
            Self::Kinesis(id) => {
                let cutoff =
                    now() - description["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0;
                db.execute(
                    "DELETE FROM kinesis_records WHERE stream=?1 AND arrival<?2",
                    params![id, cutoff],
                )?;
                db.execute("INSERT OR IGNORE INTO lambda_stream_shards(mapping,shard) SELECT ?1,shard FROM kinesis_shards WHERE stream=?2",params![mapping,id])?;
            }
            Self::DynamoDb(_) => {
                #[cfg(feature = "dynamodb")]
                crate::dynamodb::streams::prune(db)?;
            }
        }
        Ok(())
    }
    pub(super) fn shards_sql(&self) -> &'static str {
        match self {
            Self::Kinesis(_) => {
                "SELECT p.shard,p.checkpoint,p.window_started,p.batch_end,s.document,s.closed IS NOT NULL FROM lambda_stream_shards p JOIN kinesis_shards s ON s.stream=?2 AND s.shard=p.shard WHERE p.mapping=?1 AND p.done=0 AND p.next_poll<=?3 ORDER BY p.next_poll,p.shard"
            }
            Self::DynamoDb(_) => {
                "SELECT p.shard,p.checkpoint,p.window_started,p.batch_end,json_extract(s.document,'$.Shards[0]'),s.closed IS NOT NULL FROM lambda_stream_shards p JOIN dynamodb_streams s ON s.id=?2 AND json_extract(s.document,'$.Shards[0].ShardId')=p.shard WHERE p.mapping=?1 AND p.done=0 AND p.next_poll<=?3 ORDER BY p.next_poll,p.shard"
            }
        }
    }
    pub(super) fn positions_sql(&self) -> &'static str {
        match self {
            Self::Kinesis(_) => {
                "SELECT r.seq,r.arrival FROM kinesis_records r WHERE r.stream=?1 AND r.shard=?2 AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
            Self::DynamoDb(_) => {
                "SELECT r.seq,r.created FROM dynamodb_stream_records r WHERE r.stream=?1 AND ?2 IS NOT NULL AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
        }
    }
    pub(super) fn records_sql(&self) -> &'static str {
        match self {
            Self::Kinesis(_) => {
                "SELECT r.seq,r.arrival,r.partition_key,r.data,r.kms_key FROM kinesis_records r WHERE r.stream=?1 AND r.shard=?2 AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
            Self::DynamoDb(_) => {
                "SELECT r.seq,r.created,r.document FROM dynamodb_stream_records r WHERE r.stream=?1 AND ?2 IS NOT NULL AND r.seq>?3 AND (?4 IS NULL OR r.seq<=?4) AND (?6 IS NULL OR NOT EXISTS(SELECT 1 FROM lambda_stream_filtered f WHERE f.mapping=?6 AND f.shard=?2 AND f.seq=r.seq)) ORDER BY r.seq LIMIT ?5"
            }
        }
    }
    pub(super) fn record(
        &self,
        db: &Connection,
        row: &rusqlite::Row<'_>,
        shard: &str,
        job: &Mapping,
        role: &Value,
    ) -> Result<Value, Error> {
        match self {
            Self::DynamoDb(_) => {
                let mut event: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
                event["eventSourceARN"] = job.document["EventSourceArn"].clone();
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
                let data = crate::kinesis::decrypt_record(
                    db,
                    &job.ctx,
                    required(&job.document, "EventSourceArn")?
                        .split("/consumer/")
                        .next()
                        .expect("source"),
                    shard,
                    seq,
                    &key,
                    data,
                    row.get::<_, Option<String>>(4)?.as_deref(),
                )?;
                #[cfg(not(feature = "kinesis"))]
                let _ = db;
                Ok(
                    json!({"kinesis":{"kinesisSchemaVersion":"1.0","partitionKey":key,"sequenceNumber":format!("{seq:056}"),"data":base64::engine::general_purpose::STANDARD.encode(data),"approximateArrivalTimestamp":arrival},"eventSource":"aws:kinesis","eventVersion":"1.0","eventID":format!("{shard}:{seq:056}"),"eventName":"aws:kinesis:record","invokeIdentityArn":role,"awsRegion":job.ctx.region,"eventSourceARN":required(&job.document,"EventSourceArn")?.split("/consumer/").next().expect("source")}),
                )
            }
        }
    }
}
