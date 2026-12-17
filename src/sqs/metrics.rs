//! One durable backlog sample per minute, delivered through the service outbox.
use super::*;

// Only API entry points record access. Internal catalog reads and metric
// polling must not keep an otherwise idle queue awake.
pub(super) fn access(db: &Connection, ctx: &Context, input: &Value) -> Result<(), Error> {
    let parsed;
    let path;
    let (account, name) = if let Some(value) = input["QueueUrl"].as_str() {
        path = if value.starts_with('/') {
            value.to_owned()
        } else {
            let Ok(url) = url::Url::parse(value) else {
                return Ok(());
            };
            url.path().to_owned()
        };
        let parts: Vec<_> = path.trim_matches('/').split('/').collect();
        if parts.len() != 2 {
            return Ok(());
        }
        (parts[0], parts[1])
    } else if let Some(name) = input["QueueName"].as_str() {
        (
            input["QueueOwnerAWSAccountId"]
                .as_str()
                .unwrap_or(&ctx.account),
            name,
        )
    } else if let Some(arn) = input["SourceArn"].as_str() {
        parsed = arn.split(':').collect::<Vec<_>>();
        if parsed.len() != 6 || parsed[2] != "sqs" || parsed[3] != ctx.region {
            return Ok(());
        }
        (parsed[4], parsed[5])
    } else {
        return Ok(());
    };
    let time = now();
    // Queue APIs are hot paths. Persist at most once per queue per minute.
    db.execute("UPDATE queues SET last_active=?1 WHERE account=?2 AND region=?3 AND name=?4 AND COALESCE(last_active,0)/60000<?1/60000",params![time,account,ctx.region,name])?;
    Ok(())
}

pub fn publish(store: &Store) -> Result<usize, Error> {
    publish_with_remote(store, None)
}

#[cfg(feature = "discovery")]
pub fn publish_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    publish_with_remote(
        store,
        services.map(|services| services.endpoint("cloudwatch").is_ok()),
    )
}

fn publish_with_remote(store: &Store, remote: Option<bool>) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let count = sample(&tx, now(), remote)?;
    tx.commit()?;
    Ok(count)
}

fn sample(db: &Connection, time: i64, remote: Option<bool>) -> Result<usize, Error> {
    let owned_locally = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_metrics' AND type='table')", [], |r| r.get::<_, bool>(0))?;
    let local = cfg!(feature = "cloudwatch") && owned_locally;
    if !local && remote.is_none() {
        return Ok(0);
    }
    let slot = time / 60_000;
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqs_metric_clock WHERE id=1 AND slot>=?1)",
        [slot],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(0);
    }
    // Age tracks unprocessed work, including visibility and delivery delays.
    // Standard poison messages stop contributing after their third receive.
    let mut statement = db.prepare("SELECT q.id,q.account,q.region,q.name,COALESCE(SUM(m.expires>?1 AND m.available<=?1),0),COALESCE(SUM(m.expires>?1 AND m.available>?1 AND m.receipt IS NOT NULL),0),COALESCE(SUM(m.expires>?1 AND m.available>?1 AND m.receipt IS NULL),0),MIN(CASE WHEN m.expires>?1 AND (json_extract(q.attributes,'$.FifoQueue')='true' OR m.queue_receives<3) THEN COALESCE(m.age_started,m.sent) END),MAX(COALESCE(q.last_active,q.modified*1000),COALESCE(MAX(MIN(m.expires,?1)),0)) FROM queues q LEFT JOIN messages m ON m.queue=q.id GROUP BY q.id")?;
    let queues = statement
        .query_map([time], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, i64>(8)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut count = 0;
    for (id, account, region, name, visible, inflight, delayed, oldest, active) in &queues {
        if time.saturating_sub(*active) > 6 * 3600_000 {
            continue;
        }
        db.execute(
            "UPDATE queues SET last_active=?1 WHERE id=?2 AND COALESCE(last_active,0)<?1",
            params![active, id],
        )?;
        let owner: Option<bool> = db.query_row("SELECT remote FROM service_metric_owners WHERE account=?1 AND region=?2 AND namespace='AWS/SQS'", params![account,region], |r| r.get(0)).optional()?;
        let enabled = match owner {
            Some(true) => remote.is_some(),
            Some(false) => local,
            None => {
                if owned_locally {
                    local
                } else {
                    remote == Some(true)
                }
            }
        };
        if !enabled {
            continue;
        }
        count += 1;
        let ctx = Context {
            account: account.clone(),
            region: region.clone(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut data: Vec<_> = [
            ("ApproximateNumberOfMessagesVisible", visible),
            ("ApproximateNumberOfMessagesNotVisible", inflight),
            ("ApproximateNumberOfMessagesDelayed", delayed),
        ]
        .into_iter()
        .map(|(metric, value)| {
            json!({"MetricName":metric,"Value":value,"Unit":"Count",
            "Timestamp":time as f64 / 1000.0,"Dimensions":[{"Name":"QueueName","Value":name}]})
        })
        .collect();
        if let Some(oldest) = oldest {
            data.push(json!({"MetricName":"ApproximateAgeOfOldestMessage","Value":time.saturating_sub(*oldest).max(0)/1000,
                "Unit":"Seconds","Timestamp":time as f64/1000.0,"Dimensions":[{"Name":"QueueName","Value":name}]}));
        }
        crate::service_metrics::enqueue(
            db,
            &ctx,
            &json!({"Namespace":"AWS/SQS","MetricData":data}),
        )?;
    }
    // Empty stores and unavailable routes leave the slot free for immediate
    // activation. Idle queues checkpoint the scan instead of rescanning each poll.
    if queues.is_empty()
        || (count == 0
            && queues
                .iter()
                .any(|q| time.saturating_sub(q.8) <= 6 * 3600_000))
    {
        return Ok(0);
    }
    db.execute("INSERT INTO sqs_metric_clock(id,slot) VALUES(1,?1) ON CONFLICT(id) DO UPDATE SET slot=excluded.slot", [slot])?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    struct Fixture {
        root: PathBuf,
        store: Store,
        ctx: Context,
    }
    impl Fixture {
        fn new() -> Self {
            let root = std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("sqs-metrics-{}", uuid::Uuid::new_v4()));
            let store = Store::open(&root.join("state.sqlite")).unwrap();
            let ctx = Context::from_request(
                &axum::http::HeaderMap::new(),
                &"/".parse().unwrap(),
                "http://localhost:4566",
            );
            Self { root, store, ctx }
        }
        async fn call(&self, action: &str, input: Value) -> Value {
            handle(
                &self.store,
                &tokio::sync::Notify::new(),
                &self.ctx,
                action,
                input,
            )
            .await
            .unwrap()
        }
        fn sample(&self, time: i64) -> usize {
            let mut db = self.store.lock().unwrap();
            let tx = db.transaction().unwrap();
            let count = sample(&tx, time, Some(true)).unwrap();
            tx.commit().unwrap();
            count
        }
        fn batches(&self) -> Vec<Value> {
            let db = self.store.lock().unwrap();
            let mut statement = db
                .prepare("SELECT document FROM service_metric_pending ORDER BY rowid")
                .unwrap();
            statement
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .map(|r| serde_json::from_str(&r.unwrap()).unwrap())
                .collect()
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
    fn counts(batch: &Value) -> Vec<i64> {
        assert_eq!(batch["Namespace"], "AWS/SQS");
        batch["MetricData"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["MetricName"] != "ApproximateAgeOfOldestMessage")
            .map(|m| {
                assert_eq!(m["Unit"], "Count");
                assert_eq!(
                    m["Dimensions"],
                    json!([{"Name":"QueueName","Value":"work"}])
                );
                m["Value"].as_i64().unwrap()
            })
            .collect()
    }

    #[tokio::test]
    async fn queue_operations_drive_counts_without_duplicate_samples() {
        let f = Fixture::new();
        let url = f.call("CreateQueue", json!({"QueueName":"work"})).await["QueueUrl"].clone();
        for delay in [0, 0, 600] {
            f.call(
                "SendMessage",
                json!({"QueueUrl":url,"MessageBody":"work","DelaySeconds":delay}),
            )
            .await;
        }
        let received = f
            .call(
                "ReceiveMessage",
                json!({"QueueUrl":url,"VisibilityTimeout":3600}),
            )
            .await;
        let receipt = received["Messages"][0]["ReceiptHandle"].clone();
        let clock = now();
        let next = (clock / 60_000 + 1) * 60_000;
        assert_eq!(f.sample(clock), 1);
        assert_eq!(f.sample(clock), 0);
        assert_eq!(counts(&f.batches()[0]), vec![1, 1, 1]);
        f.call(
            "DeleteMessage",
            json!({"QueueUrl":url,"ReceiptHandle":receipt}),
        )
        .await;
        assert_eq!(f.sample(next), 1);
        assert_eq!(counts(&f.batches()[1]), vec![1, 0, 1]);
        f.call("PurgeQueue", json!({"QueueUrl":url})).await;
        assert_eq!(f.sample(next + 60_000), 1);
        assert_eq!(counts(&f.batches()[2]), vec![0, 0, 0]);
        f.call("DeleteQueue", json!({"QueueUrl":url})).await;
        assert_eq!(f.sample(next + 120_000), 0);
        assert_eq!(f.batches().len(), 3);
        #[cfg(feature = "cloudwatch")]
        {
            assert_eq!(
                crate::service_metrics::deliver(
                    &f.store,
                    #[cfg(feature = "discovery")]
                    None
                )
                .await
                .unwrap(),
                3
            );
            assert_eq!(
                crate::service_metrics::deliver(
                    &f.store,
                    #[cfg(feature = "discovery")]
                    None
                )
                .await
                .unwrap(),
                0
            );
            let result = crate::cloudwatch::handle(
                &f.store,
                &f.ctx,
                "GetMetricStatistics",
                &json!({
                    "Namespace":"AWS/SQS","MetricName":"ApproximateNumberOfMessagesVisible",
                    "Dimensions":[{"Name":"QueueName","Value":"work"}],"Unit":"Count",
                    "StartTime":clock as f64/1000.0-60.0,"EndTime":(next+120_000) as f64/1000.0,
                    "Period":60,"Statistics":["Average","Sum","SampleCount"],
                }),
            )
            .unwrap();
            let points = result["Datapoints"].as_array().unwrap();
            assert_eq!(points.len(), 3);
            for point in points {
                assert_eq!(point["SampleCount"], 1.0);
                assert_eq!(point["Average"], point["Sum"]);
            }
            assert_eq!(
                points
                    .iter()
                    .map(|p| p["Sum"].as_f64().unwrap())
                    .sum::<f64>(),
                2.0
            );
        }
    }

    #[tokio::test]
    async fn expired_and_revisible_messages_follow_the_sampling_clock() {
        let f = Fixture::new();
        let url = f
            .call(
                "CreateQueue",
                json!({"QueueName":"work","Attributes":{"MessageRetentionPeriod":"60"}}),
            )
            .await["QueueUrl"]
            .clone();
        f.call(
            "SendMessage",
            json!({"QueueUrl":url,"MessageBody":"expires"}),
        )
        .await;
        let received = f
            .call(
                "ReceiveMessage",
                json!({"QueueUrl":url,"VisibilityTimeout":3600}),
            )
            .await;
        f.call("ChangeMessageVisibility",json!({"QueueUrl":url,"ReceiptHandle":received["Messages"][0]["ReceiptHandle"],"VisibilityTimeout":0})).await;
        let clock = now();
        assert_eq!(f.sample(clock), 1);
        assert_eq!(counts(&f.batches()[0]), vec![1, 0, 0]);
        assert_eq!(f.sample(clock + 120_000), 1);
        assert_eq!(counts(&f.batches()[1]), vec![0, 0, 0]);
    }

    #[cfg(feature = "cloudwatch")]
    #[tokio::test]
    async fn sampling_checkpoint_and_outbox_rollback_together() {
        let f = Fixture::new();
        f.call("CreateQueue", json!({"QueueName":"work"})).await;
        f.store.lock().unwrap().execute_batch("CREATE TRIGGER fail_metric BEFORE INSERT ON service_metric_pending BEGIN SELECT RAISE(ABORT,'metric fault'); END").unwrap();
        assert!(publish(&f.store).is_err());
        assert_eq!(
            f.store
                .lock()
                .unwrap()
                .query_row("SELECT count(*) FROM sqs_metric_clock", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert!(f.batches().is_empty());
        f.store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_metric")
            .unwrap();
        assert_eq!(publish(&f.store).unwrap(), 1);
        assert_eq!(publish(&f.store).unwrap(), 0);
    }
    #[tokio::test]
    async fn empty_store_does_not_consume_slot_and_restart_does_not_repeat_sample() {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sqs-metric-restart-{}", uuid::Uuid::new_v4()));
        let ctx = Context::from_request(
            &axum::http::HeaderMap::new(),
            &"/".parse().unwrap(),
            "http://localhost:4566",
        );
        let clock = now();
        {
            let store = Store::open(&root.join("state.sqlite")).unwrap();
            let mut db = store.lock().unwrap();
            let tx = db.transaction().unwrap();
            assert_eq!(sample(&tx, clock, Some(true)).unwrap(), 0);
            assert_eq!(
                tx.query_row("SELECT count(*) FROM sqs_metric_clock", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            tx.commit().unwrap();
            drop(db);
            handle(
                &store,
                &tokio::sync::Notify::new(),
                &ctx,
                "CreateQueue",
                json!({"QueueName":"work"}),
            )
            .await
            .unwrap();
            let mut db = store.lock().unwrap();
            let tx = db.transaction().unwrap();
            assert_eq!(sample(&tx, clock, Some(true)).unwrap(), 1);
            tx.commit().unwrap();
        }
        {
            let store = Store::open(&root.join("state.sqlite")).unwrap();
            let mut db = store.lock().unwrap();
            let tx = db.transaction().unwrap();
            assert_eq!(sample(&tx, clock, Some(true)).unwrap(), 0);
            assert_eq!(
                tx.query_row("SELECT count(*) FROM service_metric_pending", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                1
            );
            tx.commit().unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(not(feature = "cloudwatch"))]
    #[tokio::test]
    async fn standalone_without_cloudwatch_route_does_not_accumulate_metrics() {
        let f = Fixture::new();
        f.call("CreateQueue", json!({"QueueName":"work"})).await;
        assert_eq!(publish(&f.store).unwrap(), 0);
        assert_eq!(publish_with_remote(&f.store, Some(false)).unwrap(), 0);
        assert!(f.batches().is_empty());
        assert_eq!(publish_with_remote(&f.store, Some(true)).unwrap(), 1);
        assert_eq!(f.batches().len(), 1);
        // A configured destination outage retains the owner and samples next minute.
        let clock = now() + 60_000;
        let mut db = f.store.lock().unwrap();
        let tx = db.transaction().unwrap();
        assert_eq!(sample(&tx, clock, Some(false)).unwrap(), 1);
        assert_eq!(sample(&tx, clock + 60_000, None).unwrap(), 0);
        tx.commit().unwrap();
    }
    fn age(batch: &Value) -> Option<f64> {
        batch["MetricData"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["MetricName"] == "ApproximateAgeOfOldestMessage")
            .map(|m| {
                assert_eq!(m["Unit"], "Seconds");
                m["Value"].as_f64().unwrap()
            })
    }

    #[tokio::test]
    async fn age_survives_visibility_and_delay_and_stops_after_deletion() {
        let f = Fixture::new();
        let url = f.call("CreateQueue", json!({"QueueName":"work"})).await["QueueUrl"].clone();
        f.call(
            "SendMessage",
            json!({"QueueUrl":url,"MessageBody":"older","DelaySeconds":600}),
        )
        .await;
        f.call(
            "SendMessage",
            json!({"QueueUrl":url,"MessageBody":"younger"}),
        )
        .await;
        let clock = now();
        f.store
            .lock()
            .unwrap()
            .execute(
                "UPDATE messages SET sent=?1 WHERE sequence=(SELECT MIN(sequence) FROM messages)",
                [clock - 120_000],
            )
            .unwrap();
        assert_eq!(f.sample(clock), 1);
        assert_eq!(age(&f.batches()[0]), Some(120.0));
        f.call(
            "ReceiveMessage",
            json!({"QueueUrl":url,"VisibilityTimeout":3600}),
        )
        .await;
        assert_eq!(f.sample(clock + 60_000), 1);
        assert_eq!(age(&f.batches()[1]), Some(180.0));
        f.call("PurgeQueue", json!({"QueueUrl":url})).await;
        assert_eq!(f.sample(clock + 120_000), 1);
        assert_eq!(age(&f.batches()[2]), None);
    }

    #[tokio::test]
    async fn idle_queue_stops_publishing_after_six_hours() {
        let f = Fixture::new();
        f.call("CreateQueue", json!({"QueueName":"work"})).await;
        let clock = now();
        assert_eq!(f.sample(clock), 1);
        assert_eq!(f.sample(clock + 6 * 3600_000 + 60_000), 0);
        assert_eq!(f.batches().len(), 1);
    }
    #[tokio::test]
    async fn standard_poison_is_excluded_but_fifo_keeps_oldest_unprocessed_age() {
        for fifo in [false, true] {
            let f = Fixture::new();
            let name = if fifo { "work.fifo" } else { "work" };
            let url=f.call("CreateQueue",json!({"QueueName":name,"Attributes":if fifo {json!({"FifoQueue":"true","ContentBasedDeduplication":"true"})} else {json!({})}})).await["QueueUrl"].clone();
            let mut send = json!({"QueueUrl":url,"MessageBody":"poison"});
            if fifo {
                send["MessageGroupId"] = json!("tenant");
            }
            let id = f.call("SendMessage", send).await["MessageId"].clone();
            let clock = now();
            f.store
                .lock()
                .unwrap()
                .execute(
                    "UPDATE messages SET sent=?1 WHERE id=?2",
                    params![clock - 300_000, id.as_str().unwrap()],
                )
                .unwrap();
            for _ in 0..3 {
                f.call(
                    "ReceiveMessage",
                    json!({"QueueUrl":url,"VisibilityTimeout":0}),
                )
                .await;
            }
            assert_eq!(f.sample(clock), 1);
            assert_eq!(age(&f.batches()[0]), if fifo { Some(300.0) } else { None });
            let mut send = json!({"QueueUrl":url,"MessageBody":"next"});
            if fifo {
                send["MessageGroupId"] = json!("another-tenant");
            }
            let next = f.call("SendMessage", send).await["MessageId"].clone();
            f.store
                .lock()
                .unwrap()
                .execute(
                    "UPDATE messages SET sent=?1 WHERE id=?2",
                    params![clock - 20_000, next.as_str().unwrap()],
                )
                .unwrap();
            assert_eq!(f.sample(clock + 60_000), 1);
            assert_eq!(age(&f.batches()[1]), Some(if fifo { 360.0 } else { 80.0 }));
        }
    }

    #[tokio::test]
    async fn in_flight_and_delayed_work_continue_aging_until_expiry() {
        for delayed in [false, true] {
            let f = Fixture::new();
            let url = f.call("CreateQueue", json!({"QueueName":"work"})).await["QueueUrl"].clone();
            f.call(
                "SendMessage",
                json!({"QueueUrl":url,"MessageBody":"work","DelaySeconds":if delayed {600}else{0}}),
            )
            .await;
            if !delayed {
                f.call(
                    "ReceiveMessage",
                    json!({"QueueUrl":url,"VisibilityTimeout":3600}),
                )
                .await;
            }
            let clock = now();
            f.store
                .lock()
                .unwrap()
                .execute(
                    "UPDATE messages SET sent=?1,expires=?2",
                    params![clock - 90_000, clock + 30_000],
                )
                .unwrap();
            assert_eq!(f.sample(clock), 1);
            assert_eq!(age(&f.batches()[0]), Some(90.0));
            assert_eq!(f.sample(clock + 60_000), 1);
            assert_eq!(age(&f.batches()[1]), None);
        }
    }

    #[tokio::test]
    async fn dead_letter_transfer_resets_age_without_resetting_standard_retention() {
        for fifo in [false, true] {
            let f = Fixture::new();
            let suffix = if fifo { ".fifo" } else { "" };
            let mut attributes = if fifo {
                json!({"FifoQueue":"true","ContentBasedDeduplication":"true"})
            } else {
                json!({})
            };
            attributes["MessageRetentionPeriod"] = json!("1209600");
            let dlq = f
                .call(
                    "CreateQueue",
                    json!({"QueueName":format!("dead{suffix}"),"Attributes":attributes}),
                )
                .await["QueueUrl"]
                .clone();
            let arn = f
                .call(
                    "GetQueueAttributes",
                    json!({"QueueUrl":dlq,"AttributeNames":["QueueArn"]}),
                )
                .await["Attributes"]["QueueArn"]
                .clone();
            attributes["RedrivePolicy"] =
                json!(json!({"deadLetterTargetArn":arn,"maxReceiveCount":1}).to_string());
            let source = f
                .call(
                    "CreateQueue",
                    json!({"QueueName":format!("source{suffix}"),"Attributes":attributes}),
                )
                .await["QueueUrl"]
                .clone();
            let mut send = json!({"QueueUrl":source,"MessageBody":"old work"});
            if fifo {
                send["MessageGroupId"] = json!("work");
            }
            let id = f.call("SendMessage", send).await["MessageId"].clone();
            let original = now() - 86400_000;
            f.store
                .lock()
                .unwrap()
                .execute(
                    "UPDATE messages SET sent=?1,expires=?2 WHERE id=?3",
                    params![original, original + 1209600_000, id.as_str().unwrap()],
                )
                .unwrap();
            f.call(
                "ReceiveMessage",
                json!({"QueueUrl":source,"VisibilityTimeout":0}),
            )
            .await;
            assert!(
                f.call(
                    "ReceiveMessage",
                    json!({"QueueUrl":source,"VisibilityTimeout":0})
                )
                .await
                .get("Messages")
                .is_none()
            );
            let (sent, age_started, expires): (i64, i64, i64) = f
                .store
                .lock()
                .unwrap()
                .query_row(
                    "SELECT sent,age_started,expires FROM messages WHERE id=?1",
                    [id.as_str().unwrap()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            assert_eq!(sent, original);
            assert!(age_started >= original + 86400_000);
            assert_eq!(
                expires,
                if fifo { age_started } else { original } + 1209600_000
            );
            let clock = age_started + 120_000;
            assert_eq!(f.sample(clock), 2);
            let batches = f.batches();
            let dead = batches
                .iter()
                .find(|b| b["MetricData"][0]["Dimensions"][0]["Value"] == format!("dead{suffix}"))
                .unwrap();
            assert_eq!(age(dead), Some(120.0));
            let source = batches
                .iter()
                .find(|b| b["MetricData"][0]["Dimensions"][0]["Value"] == format!("source{suffix}"))
                .unwrap();
            assert_eq!(age(source), None);
        }
    }

    #[tokio::test]
    async fn reads_reactivate_idle_queues_and_expiry_preserves_last_active_time() {
        let f = Fixture::new();
        let url = f.call("CreateQueue", json!({"QueueName":"work"})).await["QueueUrl"].clone();
        let clock = now();
        f.store
            .lock()
            .unwrap()
            .execute("UPDATE queues SET last_active=?1", [clock - 7 * 3600_000])
            .unwrap();
        assert_eq!(f.sample(clock), 0);
        f.call(
            "GetQueueAttributes",
            json!({"QueueUrl":url,"AttributeNames":["All"]}),
        )
        .await;
        assert_eq!(f.sample(now() + 60_000), 1);
        let f = Fixture::new();
        let url = f.call("CreateQueue", json!({"QueueName":"work"})).await["QueueUrl"].clone();
        f.call(
            "SendMessage",
            json!({"QueueUrl":url,"MessageBody":"expired"}),
        )
        .await;
        let clock = now();
        f.store
            .lock()
            .unwrap()
            .execute("UPDATE queues SET last_active=?1", [clock - 7 * 3600_000])
            .unwrap();
        f.store
            .lock()
            .unwrap()
            .execute(
                "UPDATE messages SET sent=?1,expires=?2",
                params![clock - 6 * 3600_000, clock - 5 * 3600_000],
            )
            .unwrap();
        assert_eq!(f.sample(clock), 1);
        assert_eq!(age(&f.batches()[0]), None);
        assert_eq!(f.sample(clock + 2 * 3600_000), 0);
    }
    #[tokio::test]
    async fn repeated_api_reads_write_activity_once_per_minute_and_internal_reads_never_wake() {
        let f = Fixture::new();
        let url = f.call("CreateQueue", json!({"QueueName":"work"})).await["QueueUrl"].clone();
        {
            let db = f.store.lock().unwrap();
            db.execute("UPDATE queues SET last_active=?1", [now() - 7 * 3600_000])
                .unwrap();
            db.execute_batch("CREATE TEMP TABLE activity_writes(minute INTEGER); CREATE TEMP TRIGGER count_activity AFTER UPDATE OF last_active ON queues BEGIN INSERT INTO activity_writes VALUES(NEW.last_active/60000); END;").unwrap();
            for _ in 0..10 {
                queue_by_name(&db, &f.ctx, "work").unwrap();
            }
        }
        assert_eq!(f.sample(now()), 0);
        for _ in 0..20 {
            f.call(
                "GetQueueAttributes",
                json!({"QueueUrl":url,"AttributeNames":["All"]}),
            )
            .await;
        }
        assert_eq!(f.sample(now() + 60_000), 1);
        let db = f.store.lock().unwrap();
        let (writes, minutes): (i64, i64) = db
            .query_row(
                "SELECT COUNT(*),COUNT(DISTINCT minute) FROM activity_writes",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(writes > 0);
        assert_eq!(writes, minutes);
    }
    #[tokio::test]
    async fn legacy_database_migrates_and_age_origin_survives_reopening() {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sqs-age-migration-{}", uuid::Uuid::new_v4()));
        let ctx = Context::from_request(
            &axum::http::HeaderMap::new(),
            &"/".parse().unwrap(),
            "http://localhost:4566",
        );
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let notify = tokio::sync::Notify::new();
        let url = handle(
            &store,
            &notify,
            &ctx,
            "CreateQueue",
            json!({"QueueName":"work"}),
        )
        .await
        .unwrap()["QueueUrl"]
            .clone();
        handle(
            &store,
            &notify,
            &ctx,
            "SendMessage",
            json!({"QueueUrl":url,"MessageBody":"work"}),
        )
        .await
        .unwrap();
        store.lock().unwrap().execute_batch("ALTER TABLE queues DROP COLUMN last_active; ALTER TABLE messages DROP COLUMN age_started;").unwrap();
        drop(store);
        let reopened = Store::open(&root.join("state.sqlite")).unwrap();
        let clock = now();
        {
            let db = reopened.lock().unwrap();
            let (active, modified): (i64, i64) = db
                .query_row("SELECT last_active,modified FROM queues", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .unwrap();
            assert_eq!(active, modified * 1000);
            let origin: Option<i64> = db
                .query_row("SELECT age_started FROM messages", [], |r| r.get(0))
                .unwrap();
            assert_eq!(origin, None);
            db.execute(
                "UPDATE messages SET sent=?1,age_started=?2",
                params![clock - 3600_000, clock - 30_000],
            )
            .unwrap();
        }
        drop(reopened);
        let reopened = Store::open(&root.join("state.sqlite")).unwrap();
        let mut db = reopened.lock().unwrap();
        let tx = db.transaction().unwrap();
        assert_eq!(sample(&tx, clock, Some(true)).unwrap(), 1);
        tx.commit().unwrap();
        let document: String = db
            .query_row("SELECT document FROM service_metric_pending", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(age(&serde_json::from_str(&document).unwrap()), Some(30.0));
        drop(db);
        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(feature = "cloudwatch")]
    #[tokio::test]
    async fn age_is_delivered_as_seconds_to_cloudwatch_statistics() {
        let f = Fixture::new();
        let url = f.call("CreateQueue", json!({"QueueName":"work"})).await["QueueUrl"].clone();
        f.call("SendMessage", json!({"QueueUrl":url,"MessageBody":"work"}))
            .await;
        let clock = now();
        f.store
            .lock()
            .unwrap()
            .execute("UPDATE messages SET sent=?1", [clock - 120_000])
            .unwrap();
        assert_eq!(f.sample(clock), 1);
        assert_eq!(
            crate::service_metrics::deliver(
                &f.store,
                #[cfg(feature = "discovery")]
                None
            )
            .await
            .unwrap(),
            1
        );
        let result = crate::cloudwatch::handle(
            &f.store,
            &f.ctx,
            "GetMetricStatistics",
            &json!({
                "Namespace":"AWS/SQS","MetricName":"ApproximateAgeOfOldestMessage",
                "Dimensions":[{"Name":"QueueName","Value":"work"}],"Unit":"Seconds",
                "StartTime":clock as f64/1000.0-60.0,"EndTime":clock as f64/1000.0+60.0,
                "Period":60,"Statistics":["Average","Maximum","SampleCount"]
            }),
        )
        .unwrap();
        let points = result["Datapoints"].as_array().unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0]["Average"], 120.0);
        assert_eq!(points[0]["Maximum"], 120.0);
        assert_eq!(points[0]["SampleCount"], 1.0);
    }
}
