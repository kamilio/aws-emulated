use super::*;
use axum::{
    body::Body,
    response::{IntoResponse, Response},
};
use std::{convert::Infallible, sync::Arc, time::Duration};

struct Subscription {
    #[cfg(feature = "discovery")]
    services: Option<crate::discovery::Discovery>,
    store: Arc<Store>,
    ctx: Context,
    consumer: String,
    shard: String,
    token: String,
    after: i64,
    binary: bool,
    initial: bool,
    ended: bool,
    next: tokio::time::Instant,
    deadline: tokio::time::Instant,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Ok(db) = self.store.lock()
            && let Err(error) = db.execute(
                "DELETE FROM kinesis_subscriptions WHERE consumer=?1 AND shard=?2 AND token=?3",
                params![self.consumer, self.shard, self.token],
            )
        {
            tracing::warn!(%error,"Cannot release Kinesis subscription");
        }
    }
}

pub(super) fn subscribe(
    store: Arc<Store>,
    ctx: &Context,
    input: &Value,
    binary: bool,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) -> Result<Response, Error> {
    if store
        .kinesis_shutting_down
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        return Err(Error::new(
            "ResourceInUseException",
            "Kinesis is shutting down",
        ));
    }
    for field in ["DryRun", "StreamId"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!("Kinesis {field}")));
        }
    }
    let consumer_arn = required(input, "ConsumerARN")?.to_owned();
    let shard = required(input, "ShardId")?.to_owned();
    let position = input["StartingPosition"]
        .as_object()
        .ok_or_else(|| invalid("StartingPosition is required"))?;
    let mut iterator =
        json!({"ShardId":shard,"ShardIteratorType":required(&input["StartingPosition"],"Type")?});
    for (from, to) in [
        ("SequenceNumber", "StartingSequenceNumber"),
        ("Timestamp", "Timestamp"),
    ] {
        if let Some(value) = position.get(from) {
            iterator[to] = value.clone();
        }
    }
    let token = uuid::Uuid::new_v4().to_string();
    let after = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let consumer = consumers::load_consumer(&tx, ctx, &json!({"ConsumerARN":consumer_arn}))?;
        let after = records::starting_position(&tx, &consumer.stream, &iterator)?;
        claim_subscription(&tx, &consumer.arn, consumer.stream.id, &shard, &token)?;
        tx.commit()?;
        after
    };
    let subscription = Subscription {
        #[cfg(feature = "discovery")]
        services,
        store,
        ctx: ctx.clone(),
        consumer: consumer_arn,
        shard,
        token,
        after,
        binary,
        initial: true,
        ended: false,
        next: tokio::time::Instant::now(),
        deadline: tokio::time::Instant::now() + Duration::from_secs(300),
    };
    let stream = futures_util::stream::unfold(subscription, |mut state| async move {
        if state.ended || tokio::time::Instant::now() >= state.deadline {
            return None;
        }
        let result = if state.initial {
            state.initial = false;
            frame("initial-response", false, json!({}), state.binary)
        } else {
            tokio::time::sleep_until(state.next.min(state.deadline)).await;
            if tokio::time::Instant::now() >= state.deadline {
                return None;
            }
            state.next = tokio::time::Instant::now() + Duration::from_secs(1);
            state
                .read()
                .await
                .and_then(|event| frame("SubscribeToShardEvent", false, event, state.binary))
        };
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(error) => {
                state.ended = true;
                frame(
                    &error.code,
                    true,
                    json!({"message":error.message}),
                    state.binary,
                )
                .unwrap_or_default()
            }
        };
        Some((Ok::<_, Infallible>(bytes), state))
    });
    Ok((
        [
            ("content-type", "application/vnd.amazon.eventstream"),
            ("x-amzn-requestid", &uuid::Uuid::new_v4().to_string()),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

impl Subscription {
    async fn read(&mut self) -> Result<Value, Error> {
        #[cfg(feature = "discovery")]
        let prepared = {
            let id = {
                let db = self.store.lock()?;
                consumers::load_consumer(&db, &self.ctx, &json!({"ConsumerARN":self.consumer}))?
                    .stream
                    .id
            };
            discovered::prepare_decryption(
                &self.store,
                &self.ctx,
                id,
                Some(&self.shard),
                self.after,
                None,
                self.after,
                &[],
                10000,
                1024 * 1024,
                self.services.as_ref(),
            )
            .await?
        };
        #[cfg(feature = "discovery")]
        let prepared = Some(&prepared);
        #[cfg(not(feature = "discovery"))]
        let prepared = None;
        self.read_prepared(prepared)
    }
    fn read_prepared(&mut self, prepared: Option<&encryption::Decryption>) -> Result<Value, Error> {
        if self
            .store
            .kinesis_shutting_down
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(Error::new(
                "ResourceInUseException",
                "Kinesis is shutting down",
            ));
        }
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let consumer =
            consumers::load_consumer(&tx, &self.ctx, &json!({"ConsumerARN":self.consumer}))?;
        let token: Option<String> = tx
            .query_row(
                "SELECT token FROM kinesis_subscriptions WHERE consumer=?1 AND shard=?2",
                params![self.consumer, self.shard],
                |r| r.get(0),
            )
            .optional()?;
        if token.as_deref() != Some(&self.token) {
            return Err(Error::new(
                "ResourceInUseException",
                "Another subscription has taken over this shard",
            ));
        }
        let (mut event, after) = records::read_prepared(
            &tx,
            &self.ctx,
            &consumer.stream,
            &self.shard,
            self.after,
            10000,
            1024 * 1024,
            prepared,
        )?;
        metrics::read(&tx,&self.ctx,&consumer.stream,&self.shard,&event,false)?;
        tx.commit()?;
        self.after = after;
        self.ended = event.get("ChildShards").is_some();
        if !self.ended {
            event["ContinuationSequenceNumber"] = json!(records::sequence(after.max(0)));
        }
        Ok(event)
    }
}

fn frame(kind: &str, exception: bool, value: Value, binary: bool) -> Result<Vec<u8>, Error> {
    let mut headers = Vec::new();
    for (name, value) in [
        (
            ":message-type",
            if exception { "exception" } else { "event" },
        ),
        (
            if exception {
                ":exception-type"
            } else {
                ":event-type"
            },
            kind,
        ),
        (
            ":content-type",
            if binary {
                "application/cbor"
            } else {
                "application/json"
            },
        ),
    ] {
        headers.push(name.len() as u8);
        headers.extend_from_slice(name.as_bytes());
        headers.push(7);
        headers.extend_from_slice(&(value.len() as u16).to_be_bytes());
        headers.extend_from_slice(value.as_bytes());
    }
    let payload = if binary {
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&cbor::encode(value, "", true)?, &mut bytes)
            .map_err(|_| Error::internal("Cannot encode Kinesis event"))?;
        bytes
    } else {
        serde_json::to_vec(&value)?
    };
    let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
    let mut bytes = Vec::with_capacity(16 + headers.len() + payload.len());
    bytes.extend_from_slice(&((16 + headers.len() + payload.len()) as u32).to_be_bytes());
    bytes.extend_from_slice(&(headers.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&crc.checksum(&bytes).to_be_bytes());
    bytes.extend(headers);
    bytes.extend(payload);
    bytes.extend_from_slice(&crc.checksum(&bytes).to_be_bytes());
    Ok(bytes)
}
