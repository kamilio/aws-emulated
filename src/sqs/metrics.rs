//! One durable backlog sample per minute, delivered through the service outbox.
use super::*;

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
    let mut statement = db.prepare("SELECT q.account,q.region,q.name,COALESCE(SUM(m.available<=?1),0),COALESCE(SUM(m.available>?1 AND m.receipt IS NOT NULL),0),COALESCE(SUM(m.available>?1 AND m.receipt IS NULL),0) FROM queues q LEFT JOIN messages m ON m.queue=q.id AND m.expires>?1 GROUP BY q.id")?;
    let queues = statement
        .query_map([time], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut count = 0;
    for (account, region, name, visible, inflight, delayed) in &queues {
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
        let data: Vec<_> = [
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
        crate::service_metrics::enqueue(
            db,
            &ctx,
            &json!({"Namespace":"AWS/SQS","MetricData":data}),
        )?;
    }
    if count == 0 {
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
}
