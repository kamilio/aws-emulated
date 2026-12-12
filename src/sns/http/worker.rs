use super::*;
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};

struct Job {
    id: i64,
    lease: String,
    subscription: Value,
    input: Value,
    policy: Value,
    attempts: u32,
    terminal: bool,
}

pub fn client() -> Result<reqwest::Client, Error> {
    let mut builder = reqwest::Client::builder()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15));
    if let Some(path) = std::env::var_os("AWS_CA_BUNDLE") {
        let bytes = std::fs::read(path)
            .map_err(|error| Error::internal(format!("Cannot read AWS_CA_BUNDLE: {error}")))?;
        for certificate in reqwest::Certificate::from_pem_bundle(&bytes)
            .map_err(|error| Error::internal(error.to_string()))?
        {
            builder = builder.add_root_certificate(certificate);
        }
    }
    builder
        .build()
        .map_err(|error| Error::internal(error.to_string()))
}

pub fn recover(store: &Store) -> Result<(), Error> {
    let db = store.lock()?;
    db.execute("UPDATE sns_http_deliveries SET lease=NULL,available=MIN(available,?1) WHERE lease IS NOT NULL",[now()])?;
    Ok(())
}

fn claim(store: &Store, endpoint: &str, limit: usize) -> Result<Vec<Job>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("DELETE FROM sns_http_confirmations WHERE expires<?1 AND NOT EXISTS(SELECT 1 FROM sns_subscriptions s WHERE s.arn=sns_http_confirmations.subscription)",[now()])?;
    // Confirmation delivery ends with its two-day token lifetime, including after a restart.
    tx.execute("DELETE FROM sns_http_deliveries WHERE json_extract(document,'$.HttpType') IN ('SubscriptionConfirmation','UnsubscribeConfirmation') AND subscription IN (SELECT subscription FROM sns_http_confirmations WHERE expires<=?1)",[now()])?;
    let rows = {
        let mut stmt=tx.prepare("SELECT d.id,d.document,d.attempts,d.terminal,COALESCE(s.document,c.snapshot),t.document FROM sns_http_deliveries d JOIN sns_http_confirmations c ON c.subscription=d.subscription JOIN sns_topics t ON t.arn=c.topic LEFT JOIN sns_subscriptions s ON s.arn=d.subscription WHERE d.available<=?1 ORDER BY d.id LIMIT ?2")?;
        stmt.query_map(params![now(), limit as i64], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, u32>(2)?,
                row.get::<_, bool>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut jobs = Vec::new();
    for (id, document, attempts, terminal, subscription, topic) in rows {
        let mut input: Value = serde_json::from_str(&document)?;
        let subscription: Value = serde_json::from_str(&subscription)?;
        let topic: Value = serde_json::from_str(&topic)?;
        let policy = if is_http(&subscription) { effective(&topic, &subscription)? } else { Value::Null };
        if !terminal && let Some(rate) = policy["throttlePolicy"]["maxReceivesPerSecond"].as_u64() {
            let arn = required(&subscription, "SubscriptionArn")?;
            let next: i64 = tx.query_row(
                "SELECT next_delivery FROM sns_http_confirmations WHERE subscription=?1",
                [arn],
                |row| row.get(0),
            )?;
            if next > now() {
                tx.execute(
                    "UPDATE sns_http_deliveries SET available=?2 WHERE id=?1",
                    params![id, next],
                )?;
                continue;
            }
            tx.execute(
                "UPDATE sns_http_confirmations SET next_delivery=?2 WHERE subscription=?1",
                params![arn, now() + 1000_u64.div_ceil(rate) as i64],
            )?;
        }
        if let Some(version) = input
            .as_object_mut()
            .expect("delivery")
            .remove("SignatureVersion")
        {
            let mut envelope: Value = serde_json::from_str(required(&input, "MessageBody")?)?;
            if envelope["Type"] == "Notification" {
                envelope["UnsubscribeURL"] = json!(confirmation::link(
                    endpoint,
                    "Unsubscribe",
                    &[(
                        "SubscriptionArn",
                        required(&subscription, "SubscriptionArn")?
                    )]
                ));
            }
            signing::sign(
                &tx,
                endpoint,
                version
                    .as_str()
                    .ok_or_else(|| invalid("Invalid signature version"))?,
                required(&subscription, "Protocol")?,
                &mut envelope,
            )?;
            input["MessageBody"] = json!(envelope.to_string());
        }
        let lease = uuid::Uuid::new_v4().to_string();
        tx.execute(
            "UPDATE sns_http_deliveries SET lease=?2,available=?3,document=?4 WHERE id=?1",
            params![id, lease, now() + 60_000, input.to_string()],
        )?;
        jobs.push(Job {
            id,
            lease,
            subscription,
            input,
            policy,
            attempts,
            terminal,
        });
    }
    tx.commit()?;
    Ok(jobs)
}

async fn send(client: &reqwest::Client, job: &Job) -> Result<(), (bool, String)> {
    let input = &job.input;
    let mut request = client
        .post(job.subscription["Endpoint"].as_str().expect("endpoint"))
        .header(
            "content-type",
            job.policy["requestPolicy"]["headerContentType"]
                .as_str()
                .expect("content type"),
        )
        .header(
            "x-amz-sns-message-type",
            input["HttpType"].as_str().expect("type"),
        )
        .header(
            "x-amz-sns-message-id",
            input["HttpMessageId"].as_str().expect("message ID"),
        )
        .header(
            "x-amz-sns-topic-arn",
            job.subscription["TopicArn"].as_str().expect("topic"),
        )
        .header(
            "x-amz-sns-subscription-arn",
            if input["HttpType"] == "SubscriptionConfirmation" {
                "PendingConfirmation"
            } else {
                job.subscription["SubscriptionArn"]
                    .as_str()
                    .expect("subscription")
            },
        )
        .body(input["MessageBody"].as_str().expect("body").to_owned());
    if input["Raw"] == true {
        request = request.header("x-amz-sns-rawdelivery", "true");
    }
    match request.send().await {
        Ok(response) if response.status().is_success() => Ok(()),
        Ok(response) => Err((
            response.status().is_server_error() || response.status().as_u16() == 429,
            format!("HTTP {}", response.status().as_u16()),
        )),
        Err(error) => Err((
            true,
            format!("HTTP transport failed: {}", error.without_url()),
        )),
    }
}

fn finish(store: &Store, job: &Job, result: Result<(), (bool, String)>) -> Result<Option<(String, Value)>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let owned: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sns_http_deliveries WHERE id=?1 AND lease=?2)",
        params![job.id, job.lease],
        |row| row.get(0),
    )?;
    if !owned {
        return Ok(None);
    }
    let mut dead_letter = None;
    match result {
        Ok(()) => {
            tx.execute("DELETE FROM sns_http_deliveries WHERE id=?1", [job.id])?;
        }
        Err((retryable, message)) => {
            let retry = &job.policy["healthyRetryPolicy"];
            if !job.terminal
                && retryable
                && u64::from(job.attempts) < retry["numRetries"].as_u64().expect("retries")
            {
                let delay =
                    rand::random::<f64>() * policy::delay(retry, u64::from(job.attempts)) * 1000.0;
                tx.execute("UPDATE sns_http_deliveries SET lease=NULL,attempts=attempts+1,available=?2,last_error=?3 WHERE id=?1",params![job.id,now()+delay as i64,message])?;
            } else {
                let target = job.subscription["Attributes"]["RedrivePolicy"]
                    .as_str()
                    .map(parse_json)
                    .transpose()?
                    .and_then(|v| v["deadLetterTargetArn"].as_str().map(str::to_owned));
                if let Some(target) = target.filter(|_| job.input["HttpType"] == "Notification") {
                    let mut input = json!({"MessageBody":job.input["MessageBody"]});
                    if target.ends_with(".fifo") {
                        let identity = format!("sns-http-{:x}", Sha256::digest(format!(
                            "{}\0{}", required(&job.input, "HttpMessageId")?,
                            required(&job.subscription, "SubscriptionArn")?
                        )));
                        input["MessageGroupId"] = json!(identity);
                        input["MessageDeduplicationId"] = json!(identity);
                    }
                    // Persist exhaustion before any queue/KMS I/O. Recovery must
                    // retry the dead letter, never the failed webhook.
                    tx.execute("UPDATE sns_http_deliveries SET terminal=1,last_error=?3 WHERE id=?1 AND lease=?2",params![job.id,job.lease,message])?;
                    dead_letter = Some((target, input));
                } else {
                    tx.execute("DELETE FROM sns_http_deliveries WHERE id=?1", [job.id])?;
                }
            }
        }
    }
    tx.commit()?;
    Ok(dead_letter)
}

// A subscription change or expired lease cannot commit stale prepared work.
fn current(db: &Connection, job: &Job) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sns_http_deliveries d JOIN sns_http_confirmations c ON c.subscription=d.subscription LEFT JOIN sns_subscriptions s ON s.arn=d.subscription WHERE d.id=?1 AND d.lease=?2 AND COALESCE(s.document,c.snapshot)=?3 AND (json_extract(d.document,'$.HttpType')='Notification' OR c.expires>?4))",
        params![job.id, job.lease, job.subscription.to_string(), now()], |r| r.get(0),
    )?)
}

async fn deliver_queue(
    store: &Store, job: &Job, target: &str, input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<bool, Error> {
    if !current(&*store.lock()?, job)? { return Ok(false); }
    #[cfg(feature = "discovery")]
    if let Some(services) = services {
        let local: bool = store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='queues')",
            [], |r| r.get(0),
        )?;
        if !local {
            services.send_queue(target, input).await?;
            let db = store.lock()?;
            if !current(&db, job)? { return Ok(false); }
            db.execute("DELETE FROM sns_http_deliveries WHERE id=?1 AND lease=?2", params![job.id, job.lease])?;
            return Ok(true);
        }
        // Retained local catalogs remain authoritative even if SQS is omitted.
        #[cfg(feature = "sqs")]
        {
            let prepared = crate::sqs::prepare_delivery(store, target, input, services).await?;
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            if !current(&tx, job)? { return Ok(false); }
            prepared.send(&tx, target, input)?;
            tx.execute("DELETE FROM sns_http_deliveries WHERE id=?1", [job.id])?;
            tx.commit()?;
            return Ok(true);
        }
    }
    #[cfg(feature = "sqs")]
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !current(&tx, job)? { return Ok(false); }
        crate::sqs::send_to_arn(&tx, target, input)?;
        tx.execute("DELETE FROM sns_http_deliveries WHERE id=?1", [job.id])?;
        tx.commit()?;
        Ok(true)
    }
    #[cfg(not(feature = "sqs"))]
    {
        let _ = (target, input);
        Err(Error::new("ServiceDisabled", "SNS queue delivery requires local SQS or an independent queue without a retained local catalog"))
    }
}

/// Run HTTP notifications and endpoint confirmations with local queues.
pub async fn run(store: Weak<Store>, endpoint: String, client: reqwest::Client) {
    run_inner(store, endpoint, client, #[cfg(feature = "discovery")] None).await;
}

/// Run HTTP notifications and endpoint confirmations with local or independent SQS/KMS owners.
#[cfg(feature = "discovery")]
pub async fn run_discovered(store: Weak<Store>, endpoint: String, client: reqwest::Client, services: Option<crate::discovery::Discovery>) {
    run_inner(store, endpoint, client, services).await;
}

// Run up to sixteen deliveries concurrently, without holding the state lock over I/O.
async fn run_inner(store: Weak<Store>, endpoint: String, client: reqwest::Client,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) {
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    let mut pending = FuturesUnordered::new();
    loop {
        tokio::select! {
            _=interval.tick()=>{
                let Some(store)=store.upgrade() else {break};
                if pending.len()>=16 {continue;}
                match claim(&store,&endpoint,16-pending.len()) {
                    Ok(jobs)=>for job in jobs {
                        let store=Arc::clone(&store); let client=client.clone();
                        #[cfg(feature = "discovery")]
                        let services = services.clone();
                        pending.push(async move {
                            let queue = if job.subscription["Protocol"] == "sqs" {
                                Some((required(&job.subscription,"Endpoint")?.to_owned(), job.input.clone()))
                            } else {
                                let result=if job.terminal {Err((false,"HTTP delivery exhausted; awaiting dead letter queue".into()))} else {send(&client,&job).await};
                                finish(&store, &job, result)?
                            };
                            if let Some((target, input)) = queue {
                                let delivered = deliver_queue(&store, &job, &target, &input,
                                    #[cfg(feature = "discovery")] services.as_ref(),
                                ).await;
                                if !matches!(delivered, Ok(true)) {
                                    let message = match delivered {
                                        Err(error) => error.to_string(),
                                        _ => "Subscription changed while preparing queue delivery".into(),
                                    };
                                    store.lock()?.execute("UPDATE sns_http_deliveries SET lease=NULL,available=?3,last_error=?4 WHERE id=?1 AND lease=?2",
                                        params![job.id, job.lease, now()+1000, message])?;
                                }
                            }
                            Ok::<(), Error>(())
                        });
                    },
                    Err(error)=>tracing::warn!(%error,"Cannot claim SNS HTTP deliveries"),
                }
            }
            Some(result)=pending.next(), if !pending.is_empty()=>{
                if let Err(error)=result {tracing::warn!(%error,"Cannot finish SNS HTTP delivery");}
            }
        }
    }
}
