//! Exact native reports over append-only contribution facts.
use super::super::*;

pub(in crate::cloudwatch) const METRICS: [&str; 7] = [
    "UniqueContributors",
    "MaxContributorValue",
    "SampleCount",
    "Sum",
    "Minimum",
    "Maximum",
    "Average",
];
pub(in crate::cloudwatch) fn series(
    db: &Connection,
    ctx: &Context,
    name: &str,
    start: f64,
    end: f64,
    period: i64,
    watermark: i64,
    origin: i64,
) -> Result<Vec<Value>, Error> {
    let (id, _) = super::load(db, ctx, name)?;
    let mut stmt=db.prepare("WITH contributors AS (SELECT CAST((timestamp-?6)/?4 AS INTEGER)*?4+?6 bucket,keys,COUNT(*) count,SUM(value) sum,MIN(value) minimum,MAX(value) maximum FROM cloudwatch_contributor_events WHERE rule_id=?1 AND timestamp>=?2 AND timestamp<?3 AND id<=?5 GROUP BY bucket,keys) SELECT bucket,COUNT(*),MAX(sum),SUM(count),SUM(sum),MIN(minimum),MAX(maximum) FROM contributors GROUP BY bucket ORDER BY bucket LIMIT 1000001")?;
    let mut rows = stmt.query(params![id, start, end, period, watermark, origin])?;
    let mut values = Vec::new();
    while let Some(row) = rows.next()? {
        if values.len() == 1_000_000 {
            return Err(invalid(
                "Native contributor report exceeds one million datapoints",
            ));
        }
        let count: f64 = row.get(3)?;
        let sum: f64 = row.get(4)?;
        let maximum: f64 = row.get(2)?;
        if !sum.is_finite() || !maximum.is_finite() {
            return Err(invalid("Contributor aggregate is not finite"));
        }
        values.push(json!({"Timestamp":row.get::<_,i64>(0)?,"UniqueContributors":row.get::<_,i64>(1)?,"MaxContributorValue":maximum,"SampleCount":count,"Sum":sum,"Minimum":row.get::<_,f64>(5)?,"Maximum":row.get::<_,f64>(6)?,"Average":sum/count}));
    }
    Ok(values)
}
pub(in crate::cloudwatch) fn sample(
    db: &Connection,
    ctx: &Context,
    name: &str,
) -> Result<i64, Error> {
    let (id, _) = super::load(db, ctx, name)?;
    Ok(db.query_row(
        "SELECT COALESCE(MAX(id),0) FROM cloudwatch_contributor_events WHERE rule_id=?1",
        [id],
        |r| r.get(0),
    )?)
}
pub(super) fn get(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "RuleName")?;
    super::valid_name(name)?;
    let (id, document) = super::load(db, ctx, name)?;
    let (start, end) = window(input)?;
    let period = input["Period"]
        .as_i64()
        .filter(|p| *p > 0)
        .ok_or_else(|| invalid("Period must be positive"))?;
    let maximum = input
        .get("MaxContributorCount")
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=100).contains(v))
                .ok_or_else(|| invalid("MaxContributorCount must be 1 to 100"))
        })
        .transpose()?
        .unwrap_or(10);
    if document["Schema"]=="DynamoDBContributorInsightsRule/1" && maximum>25{return Err(invalid("DynamoDB Contributor Insights supports at most 25 contributors"));}
    let order = input["OrderBy"].as_str().unwrap_or("Sum");
    if !matches!(order, "Sum" | "Maximum") {
        return Err(invalid("OrderBy must be Sum or Maximum"));
    }
    let metrics = input
        .get("Metrics")
        .map(|v| {
            v.as_array()
                .ok_or_else(|| invalid("Metrics must be an array"))
        })
        .transpose()?;
    if metrics.is_some_and(|metrics| {
        metrics
            .iter()
            .any(|v| !v.as_str().is_some_and(|metric| METRICS.contains(&metric)))
    }) {
        return Err(invalid("Invalid Contributor Insights metric"));
    }
    let definition: Value = serde_json::from_str(required(&document, "Definition")?)?;
    let (aggregate,unique):(f64,i64)=db.query_row("SELECT COALESCE(SUM(value),0),COUNT(DISTINCT keys) FROM cloudwatch_contributor_events WHERE rule_id=?1 AND timestamp>=?2 AND timestamp<?3",params![id,start,end],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if !aggregate.is_finite() {
        return Err(invalid("Contributor aggregate is not finite"));
    }
    // Maximum orders peak contributor bucket totals. AWS does not document a tie-breaker.
    let mut statement=db.prepare(&format!("WITH buckets AS (SELECT keys,CAST(timestamp/?4 AS INTEGER) bucket,SUM(value) value FROM cloudwatch_contributor_events WHERE rule_id=?1 AND timestamp>=?2 AND timestamp<?3 GROUP BY keys,bucket) SELECT keys,SUM(value) total,MAX(value) peak FROM buckets GROUP BY keys ORDER BY {} DESC,keys LIMIT ?5",if order=="Maximum"{"peak"}else{"total"}))?;
    let selected = statement
        .query_map(params![id, start, end, period, maximum as i64], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let keys: Vec<_> = selected.iter().map(|(key, _)| key).collect();
    let mut points = BTreeMap::<String, Vec<Value>>::new();
    let mut stmt=db.prepare("SELECT keys,CAST(timestamp/?4 AS INTEGER)*?4 bucket,SUM(value) FROM cloudwatch_contributor_events WHERE rule_id=?1 AND timestamp>=?2 AND timestamp<?3 AND keys IN (SELECT value FROM json_each(?5)) GROUP BY keys,bucket ORDER BY keys,bucket LIMIT 1000001")?;
    let mut rows = stmt.query(params![id, start, end, period, json!(keys).to_string()])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > 1_000_000 {
            return Err(invalid(
                "Native contributor report exceeds one million datapoints",
            ));
        }
        let value: f64 = row.get(2)?;
        if !value.is_finite() {
            return Err(invalid("Contributor aggregate is not finite"));
        }
        points
            .entry(row.get(0)?)
            .or_default()
            .push(json!({"Timestamp":row.get::<_,i64>(1)?,"ApproximateValue":value}));
    }
    let contributors=selected.into_iter().map(|(key,value)|Ok(json!({"Keys":serde_json::from_str::<Value>(&key)?,"ApproximateAggregateValue":value,"Datapoints":points.remove(&key).unwrap_or_default()}))).collect::<Result<Vec<_>,Error>>()?;
    let mut result = json!({"KeyLabels":definition["Contribution"]["Keys"],"AggregationStatistic":definition["AggregateOn"].as_str().unwrap_or("Count").to_ascii_uppercase(),"AggregateValue":aggregate,"ApproximateUniqueCount":unique,"Contributors":contributors});
    if let Some(metrics) = metrics {
        let points = series(db, ctx, name, start, end, period, i64::MAX, 0)?
            .into_iter()
            .map(|mut point| {
                point
                    .as_object_mut()
                    .unwrap()
                    .retain(|key, _| key == "Timestamp" || metrics.iter().any(|v| v == key));
                point
            })
            .collect::<Vec<_>>();
        result["MetricDatapoints"] = json!(points);
    }
    Ok(result)
}
