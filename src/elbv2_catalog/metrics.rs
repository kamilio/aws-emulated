//! Durable counts of routed ALB requests, published after each complete minute.
use crate::{Context, Error, Store};
use rusqlite::params;
use serde_json::json;

/// Count a selected target, including failed backend connections. The divisor is
/// the healthy target count at routing time, or the active count during fail-open.
pub fn record(
    store: &Store,
    ctx: &Context,
    load_balancer: &str,
    target_group: &str,
    targets: usize,
) -> Result<(), Error> {
    if targets == 0 {
        return Ok(());
    }
    let slot = chrono::Utc::now().timestamp().div_euclid(60) * 60;
    store.lock()?.execute(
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
    Ok(())
}

/// Publication and removal of pending counts commit together, so retries and
/// process crashes cannot duplicate samples. Active attachments record idle zeroes.
pub fn publish(store: &Store) -> Result<(), Error> {
    let now = chrono::Utc::now().timestamp();
    let slot = now.div_euclid(60) * 60;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // Stage this minute while the collector is running, including idle zeroes.
    // Never fill downtime: only an observed current minute gets a new bucket.
    tx.execute(
        "INSERT OR IGNORE INTO elbv2_request_counts(account,region,load_balancer,target_group,slot,value)
         SELECT DISTINCT r.account,r.region,b.arn,t.arn,?1,0
         FROM elbv2_resources r
         JOIN elbv2_resources l ON l.account=r.account AND l.region=r.region AND l.kind='listener' AND l.arn=json_extract(r.internal,'$.listener')
         JOIN elbv2_resources b ON b.account=l.account AND b.region=l.region AND b.kind='loadbalancer' AND b.arn=json_extract(l.document,'$.LoadBalancerArn')
         JOIN elbv2_resources t ON t.account=r.account AND t.region=r.region AND t.kind='targetgroup' AND (t.arn=json_extract(r.document,'$.Actions[0].TargetGroupArn') OR EXISTS (SELECT 1 FROM json_each(r.document,'$.Actions[0].ForwardConfig.TargetGroups') g WHERE json_extract(g.value,'$.TargetGroupArn')=t.arn))
         WHERE r.kind='rule' AND json_extract(r.document,'$.Actions[0].Type')='forward' AND json_extract(b.document,'$.Type')='application' AND json_extract(t.document,'$.TargetType')!='lambda'",
        [slot],
    )?;
    // CloudWatch's ingestion window is two weeks; older counts cannot be replayed.
    tx.execute(
        "DELETE FROM elbv2_request_counts WHERE slot<=?1",
        [now - 14 * 86400],
    )?;
    let rows = {
        let mut stmt = tx.prepare("SELECT account,region,load_balancer,target_group,slot,value FROM elbv2_request_counts WHERE slot<?1 ORDER BY slot LIMIT 256")?;
        stmt.query_map([slot], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, f64>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, lb, tg, timestamp, value) in rows {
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
        crate::cloudwatch::put(
            &tx,
            &ctx,
            &json!({"Namespace":"AWS/ApplicationELB","MetricData":data}),
        )?;
        tx.execute("DELETE FROM elbv2_request_counts WHERE account=?1 AND region=?2 AND load_balancer=?3 AND target_group=?4 AND slot=?5", params![ctx.account,ctx.region,lb,tg,timestamp])?;
    }
    tx.commit()?;
    Ok(())
}
