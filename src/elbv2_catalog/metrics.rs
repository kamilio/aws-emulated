//! Load balancer reservation metrics and durable per-target ALB request counts.
use crate::{Context, Error, Store};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

/// Count a selected target, including failed backend connections. The divisor is
/// the healthy target count at routing time, or the active count during fail-open.
pub fn record(
    store: &Store,
    ctx: &Context,
    load_balancer: &str,
    target_group: &str,
    targets: usize,
) -> Result<(), Error> {
    record_bound(store, ctx, load_balancer, target_group, targets, false)
}

/// Record traffic with discovery enabled, preserving each load balancer's owner.
pub fn record_bound(
    store: &Store,
    ctx: &Context,
    load_balancer: &str,
    target_group: &str,
    targets: usize,
    discovery: bool,
) -> Result<(), Error> {
    if targets == 0 {
        return Ok(());
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let raw:String=tx.query_row("SELECT internal FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='loadbalancer' AND arn=?3",params![ctx.account,ctx.region,load_balancer],|r|r.get(0))?;
    let internal: Value = serde_json::from_str(&raw)?;
    let owner = internal["metricsOwner"]
        .as_str()
        .or(default_owner(&tx, discovery)?);
    if !enabled(owner) {
        return Ok(());
    }
    if internal.get("metricsOwner").is_none() {
        tx.execute("UPDATE elbv2_resources SET internal=json_set(internal,'$.metricsOwner',?4) WHERE account=?1 AND region=?2 AND kind='loadbalancer' AND arn=?3",params![ctx.account,ctx.region,load_balancer,owner])?;
    }
    // Take the minute after acquiring the store lock so an already completed
    // bucket cannot receive a request that waited across the minute boundary.
    let slot = chrono::Utc::now().timestamp().div_euclid(60) * 60;
    tx.execute(
        "INSERT INTO elbv2_request_counts(account,region,load_balancer,target_group,slot,value)
         VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,load_balancer,target_group,slot)
         DO UPDATE SET value=value+excluded.value",
        params![
            ctx.account,
            ctx.region,
            load_balancer,
            target_group,
            slot,
            1.0 / targets as f64
        ],
    )?;
    tx.commit()?;
    Ok(())
}

#[doc(hidden)]
pub fn default_owner(db: &Connection, discovery: bool) -> Result<Option<&'static str>, Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_metrics')",
        [],
        |r| r.get(0),
    )?;
    Ok(if local {
        Some("local")
    } else if discovery {
        Some("remote")
    } else {
        None
    })
}
fn enabled(owner: Option<&str>) -> bool {
    owner == Some("remote") || (cfg!(feature = "cloudwatch") && owner == Some("local"))
}

// ReservedLCUs is a per-minute billing sample, independent of request traffic.
// Claim each observed minute atomically with publication, including across restarts.
#[cfg(feature = "cloudwatch")]
fn reserved_capacity(db: &Connection, slot: i64) -> Result<(), Error> {
    let mut stmt = db.prepare(
        "UPDATE elbv2_resources SET internal=json_set(internal,'$.reservationSlot',?1)
         WHERE kind='loadbalancer' AND json_extract(internal,'$.capacity.units')>0
           AND COALESCE(json_extract(internal,'$.metricsOwner'),'local')='local'
           AND COALESCE(json_extract(internal,'$.reservationSlot'),0)<?1
         RETURNING account,region,arn,json_extract(document,'$.Type'),json_extract(internal,'$.capacity.units')"
    )?;
    let mut rows = stmt.query([slot])?;
    while let Some(row) = rows.next()? {
        let ctx = Context {
            account: row.get(0)?,
            region: row.get(1)?,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let arn: String = row.get(2)?;
        let name = arn
            .split_once(":loadbalancer/")
            .ok_or_else(|| Error::internal("Invalid load balancer ARN"))?
            .1;
        let namespace = if row.get::<_, String>(3)? == "network" {
            "AWS/NetworkELB"
        } else {
            "AWS/ApplicationELB"
        };
        let units: i64 = row.get(4)?;
        crate::cloudwatch::put(
            db,
            &ctx,
            &json!({
                "Namespace":namespace, "MetricData":[{
                    "MetricName":"ReservedLCUs", "Dimensions":[{"Name":"LoadBalancer","Value":name}],
                    "Unit":"Count","Timestamp":slot,"StorageResolution":60,"Value":units as f64 / 60.0
                }]
            }),
        )?;
    }
    Ok(())
}

/// Publication and removal of pending counts commit together, so retries and
/// process crashes cannot duplicate samples. Active attachments record idle zeroes.
pub fn publish(store: &Store) -> Result<(), Error> {
    collect(store, false)
}

fn collect(store: &Store, discovery: bool) -> Result<(), Error> {
    let now = chrono::Utc::now().timestamp();
    let slot = now.div_euclid(60) * 60;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some(owner) = default_owner(&tx, discovery)? {
        tx.execute("UPDATE elbv2_resources SET internal=json_set(internal,'$.metricsOwner',?1) WHERE kind='loadbalancer' AND json_extract(document,'$.Type')='application' AND json_extract(internal,'$.metricsOwner') IS NULL",[owner])?;
        #[cfg(feature = "cloudwatch")]
        if owner == "local" {
            reserved_capacity(&tx, slot)?;
        }
    }
    // Stage this minute while the collector is running, including idle zeroes.
    // Never fill downtime: only an observed current minute gets a new bucket.
    tx.execute(
        "INSERT OR IGNORE INTO elbv2_request_counts(account,region,load_balancer,target_group,slot,value)
         SELECT DISTINCT r.account,r.region,b.arn,t.arn,?1,0
         FROM elbv2_resources r
         JOIN elbv2_resources l ON l.account=r.account AND l.region=r.region AND l.kind='listener' AND l.arn=json_extract(r.internal,'$.listener')
         JOIN elbv2_resources b ON b.account=l.account AND b.region=l.region AND b.kind='loadbalancer' AND b.arn=json_extract(l.document,'$.LoadBalancerArn')
         JOIN elbv2_resources t ON t.account=r.account AND t.region=r.region AND t.kind='targetgroup' AND (t.arn=json_extract(r.document,'$.Actions[0].TargetGroupArn') OR EXISTS (SELECT 1 FROM json_each(r.document,'$.Actions[0].ForwardConfig.TargetGroups') g WHERE json_extract(g.value,'$.TargetGroupArn')=t.arn))
         WHERE r.kind='rule' AND json_extract(r.document,'$.Actions[0].Type')='forward' AND json_extract(b.document,'$.Type')='application' AND json_extract(t.document,'$.TargetType')!='lambda'
         AND (json_extract(b.internal,'$.metricsOwner')='remote' OR (?2 AND json_extract(b.internal,'$.metricsOwner')='local'))",
        params![slot,cfg!(feature="cloudwatch")],
    )?;
    // CloudWatch's ingestion window is two weeks; older counts cannot be replayed.
    tx.execute(
        "DELETE FROM elbv2_request_counts WHERE slot<=?1",
        [now - 14 * 86400],
    )?;
    tx.execute(
        "DELETE FROM elbv2_metric_pending WHERE slot<=?1",
        [now - 14 * 86400],
    )?;
    let rows = {
        let mut stmt = tx.prepare("SELECT c.account,c.region,c.load_balancer,c.target_group,c.slot,c.value,json_extract(b.internal,'$.metricsOwner') FROM elbv2_request_counts c JOIN elbv2_resources b ON b.account=c.account AND b.region=c.region AND b.kind='loadbalancer' AND b.arn=c.load_balancer WHERE c.slot<?1 AND (json_extract(b.internal,'$.metricsOwner')='remote' OR (?2 AND json_extract(b.internal,'$.metricsOwner')='local')) ORDER BY c.slot LIMIT 256")?;
        stmt.query_map(params![slot, cfg!(feature = "cloudwatch")], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, f64>(5)?,
                row.get::<_, String>(6)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, lb, tg, timestamp, value, owner) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let load_balancer = lb
            .split_once(":loadbalancer/")
            .ok_or_else(|| Error::internal("Invalid load balancer ARN"))?
            .1;
        let target_group = tg.rsplit(':').next().expect("target group ARN");
        let dimensions = json!({"Name":"TargetGroup","Value":target_group});
        let data = [
            json!([dimensions, {"Name":"LoadBalancer","Value":load_balancer}]),
            json!([dimensions]),
        ].map(|dimensions| json!({"MetricName":"RequestCountPerTarget","Dimensions":dimensions,"Unit":"Count","Timestamp":timestamp,"StorageResolution":60,"Value":value}));
        let input = json!({"Namespace":"AWS/ApplicationELB","MetricData":data});
        if owner == "remote" {
            tx.execute("INSERT INTO elbv2_metric_pending(id,account,region,load_balancer,target_group,slot,document) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,lb,tg,timestamp,input.to_string()])?;
        } else {
            #[cfg(feature = "cloudwatch")]
            crate::cloudwatch::put(&tx, &ctx, &input)?;
        }
        tx.execute("DELETE FROM elbv2_request_counts WHERE account=?1 AND region=?2 AND load_balancer=?3 AND target_group=?4 AND slot=?5", params![ctx.account,ctx.region,lb,tg,timestamp])?;
    }
    tx.commit()?;
    Ok(())
}

/// Deliver completed, immutable minute batches separately from listener health checks.
#[cfg(feature = "discovery")]
pub async fn publish_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    collect(store, services.is_some())?;
    let Some(services) = services else {
        return Ok(0);
    };
    let now = chrono::Utc::now().timestamp();
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT id,account,region,document,attempts FROM elbv2_metric_pending WHERE available<=?1 ORDER BY slot,id LIMIT 256")?;
        stmt.query_map([now], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, u32>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    for (id, account, region, raw, attempts) in rows {
        if !store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM elbv2_metric_pending WHERE id=?1)",
            [&id],
            |r| r.get::<_, bool>(0),
        )? {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let metrics: Value = serde_json::from_str(&raw)?;
        let result = services
            .json(
                &ctx,
                "cloudwatch",
                "AwsEmulatedCloudWatch.PublishMetricBatch",
                &json!({"Id":id,"Metrics":metrics}),
            )
            .await;
        match result {
            Ok(_) => {
                store
                    .lock()?
                    .execute("DELETE FROM elbv2_metric_pending WHERE id=?1", [id])?;
                count += 1;
            }
            Err(error) => {
                store.lock()?.execute(
                    "UPDATE elbv2_metric_pending SET attempts=?2,available=?3 WHERE id=?1",
                    params![
                        id,
                        attempts.saturating_add(1),
                        chrono::Utc::now().timestamp() + (1_i64 << attempts.min(6)).min(60)
                    ],
                )?;
                return Err(error);
            }
        }
    }
    Ok(count)
}
