use super::*;

fn sample_id<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    let id = required(input, field)?;
    uuid::Uuid::parse_str(id).map_err(|_| invalid(format!("Invalid {field}")))?;
    Ok(id)
}

/// Private service handoff: sample insertion, replacement and retry receipt commit together.
pub fn publish(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = sample_id(input, "SampleId")?;
    let datum = &input["Datum"];
    let namespace = text(datum, "Namespace", 255)?;
    let name = text(datum, "MetricName", 255)?;
    let dims = dimensions(datum)?;
    let unit = unit(datum)?.unwrap_or("None");
    let value = number(&datum["Value"], "Value")?;
    // These events were validated on ingestion. Outages must not invalidate saved timestamps.
    let timestamp = datum["Timestamp"]
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 0.0 && *v <= i64::MAX as f64 / 1000.0)
        .ok_or_else(|| invalid("Invalid Timestamp"))?;
    let remove = if datum.get("RemoveRemoteSample").is_some() {
        let remove = sample_id(datum, "RemoveRemoteSample")?;
        if remove == id {
            return Err(invalid("A sample cannot replace itself"));
        }
        Some(remove)
    } else {
        None
    };
    let document = datum.to_string();
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let previous: Option<Option<String>> = tx
        .query_row(
            "SELECT document FROM cloudwatch_log_samples WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(saved) = previous {
        if saved.as_ref().is_some_and(|saved| saved != &document) {
            return Err(invalid("SampleId was already used with different data"));
        }
        // A tombstone also acknowledges a late original write without resurrecting it.
        return Ok(json!({}));
    }
    let mut touched = std::collections::BTreeSet::new();
    if let Some(remove) = remove {
        let old: Option<(i64,i64,i64,String)> = tx.query_row("SELECT s.id,CAST(s.timestamp/60 AS INTEGER)*60,s.metric,s.unit FROM cloudwatch_log_samples r JOIN cloudwatch_samples s ON s.id=r.sample WHERE r.account=?1 AND r.region=?2 AND r.id=?3",params![ctx.account,ctx.region,remove],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        if let Some((sample, minute, metric, unit)) = old {
            tx.execute("DELETE FROM cloudwatch_samples WHERE id=?1", [sample])?;
            touched.insert((minute, metric, unit));
        }
        tx.execute("INSERT INTO cloudwatch_log_samples(account,region,id) VALUES(?1,?2,?3) ON CONFLICT(account,region,id) DO UPDATE SET sample=NULL",params![ctx.account,ctx.region,remove])?;
    }
    let metric: i64 = tx.query_row("INSERT INTO cloudwatch_metrics(account,region,namespace,name,dimensions,updated) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,namespace,name,dimensions) DO UPDATE SET updated=excluded.updated RETURNING id",params![ctx.account,ctx.region,namespace,name,dims.to_string(),now()],|r|r.get(0))?;
    tx.execute("INSERT INTO cloudwatch_samples(metric,timestamp,unit,resolution,sample_count,sum,minimum,maximum) VALUES(?1,?2,?3,60,1,?4,?4,?4)",params![metric,timestamp,unit,value])?;
    let sample = tx.last_insert_rowid();
    tx.execute("INSERT INTO cloudwatch_log_samples(account,region,id,sample,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,sample,document])?;
    touched.insert((
        (timestamp / 60.0).floor() as i64 * 60,
        metric,
        unit.to_owned(),
    ));
    enqueue_streams(&tx, ctx, &touched)?;
    tx.commit()?;
    Ok(json!({}))
}
