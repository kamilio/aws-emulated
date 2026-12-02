use super::{Connection, Context, Error, Value, json, now, params};
use crate::Store;
use std::collections::BTreeSet;

fn matches(filters: &Value, namespace: &str, name: &str) -> bool {
    filters.as_array().is_some_and(|filters| {
        filters.iter().any(|filter| {
            filter["Namespace"] == namespace
                && filter["MetricNames"]
                    .as_array()
                    .is_none_or(|names| names.is_empty() || names.iter().any(|v| v == name))
        })
    })
}

/// Called in the transaction that writes the samples. Each record captures its destination
/// and configuration, so subsequent stream updates cannot redirect already accepted data.
pub(crate) fn enqueue(
    db: &Connection,
    ctx: &Context,
    touched: &BTreeSet<(i64, i64, String)>,
) -> Result<(), Error> {
    if touched.is_empty() {
        return Ok(());
    }
    let streams = db.prepare("SELECT document,remote_firehose FROM cloudwatch_metric_streams WHERE account=?1 AND region=?2 AND json_extract(document,'$.State')='running'")?
        .query_map(params![ctx.account,ctx.region], |r| Ok((r.get::<_,String>(0)?,r.get::<_,bool>(1)?)))?
        .map(|row| { let (document,remote) = row?; Ok((serde_json::from_str::<Value>(&document)?,remote)) })
        .collect::<Result<Vec<_>,Error>>()?;
    if streams.is_empty() {
        return Ok(());
    }
    for (minute, metric, unit) in touched {
        let (namespace, name, dimensions): (String,String,String) = db.query_row(
            "SELECT namespace,name,dimensions FROM cloudwatch_metrics WHERE id=?1 AND account=?2 AND region=?3",
            params![metric,ctx.account,ctx.region], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        let selected: Vec<_> = streams
            .iter()
            .filter(|(stream, _)| {
                (stream["IncludeFilters"]
                    .as_array()
                    .is_none_or(Vec::is_empty)
                    || matches(&stream["IncludeFilters"], &namespace, &name))
                    && !matches(&stream["ExcludeFilters"], &namespace, &name)
            })
            .collect();
        if selected.is_empty() {
            continue;
        }
        let dimensions: Value = serde_json::from_str(&dimensions)?;
        let dimensions: serde_json::Map<String, Value> = dimensions
            .as_array()
            .expect("stored dimensions")
            .iter()
            .map(|v| {
                (
                    v["Name"].as_str().expect("dimension name").to_owned(),
                    v["Value"].clone(),
                )
            })
            .collect();
        let mut statement=db.prepare("SELECT unit,MIN(minimum),MAX(maximum),SUM(sum),SUM(sample_count) FROM cloudwatch_samples WHERE metric=?1 AND timestamp>=?2 AND timestamp<?3 AND unit=?4 GROUP BY unit")?;
        let aggregates=statement.query_map(params![metric,minute,minute+60,unit], |r| Ok((r.get::<_,String>(0)?,
            json!({"min":r.get::<_,f64>(1)?,"max":r.get::<_,f64>(2)?,"sum":r.get::<_,f64>(3)?,"count":r.get::<_,f64>(4)?}))))?
            .collect::<Result<Vec<_>,_>>()?;
        for (unit, basic) in aggregates {
            let requested: Vec<Vec<_>> = selected
                .iter()
                .map(|(stream, _)| {
                    stream["StatisticsConfigurations"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|config| {
                            config["IncludeMetrics"].as_array().is_some_and(|metrics| {
                                metrics
                                    .iter()
                                    .any(|v| v["Namespace"] == namespace && v["MetricName"] == name)
                            })
                        })
                        .flat_map(|config| {
                            config["AdditionalStatistics"]
                                .as_array()
                                .into_iter()
                                .flatten()
                        })
                        .filter_map(Value::as_str)
                        .collect()
                })
                .collect();
            let needs_distribution = requested.iter().flatten().any(|name| {
                !matches!(
                    super::statistics::Statistic::parse(name),
                    Some(super::statistics::Statistic::Basic(_))
                )
            });
            let distribution = if needs_distribution {
                let mut statement=db.prepare("SELECT minimum,maximum,sum,sample_count FROM cloudwatch_samples WHERE metric=?1 AND timestamp>=?2 AND timestamp<?3 AND unit=?4 ORDER BY minimum")?;
                let rows = statement
                    .query_map(params![metric, minute, minute + 60, unit], |r| {
                        Ok((
                            r.get::<_, f64>(0)?,
                            r.get::<_, f64>(1)?,
                            r.get::<_, f64>(2)?,
                            r.get::<_, f64>(3)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                rows.into_iter()
                    .map(|(min, max, sum, count)| {
                        (min == max
                            && (sum - min * count).abs() <= sum.abs().max(1.0) * f64::EPSILON * 4.0)
                            .then_some((min, count))
                    })
                    .collect::<Option<Vec<_>>>()
            } else {
                None
            };
            for ((stream, remote), requested) in selected.iter().zip(requested) {
                let mut values = basic.clone();
                for name in requested {
                    if let Some(value) = super::statistics::Statistic::parse(name)
                        .and_then(|stat| stat.value(&basic, distribution.as_deref()))
                    {
                        values[name] = json!(value);
                    }
                }
                let record = json!({"metric_stream_name":stream["Name"],"account_id":ctx.account,"region":ctx.region,
                    "namespace":namespace,"metric_name":name,"dimensions":dimensions,"timestamp":minute*1000,"value":values,"unit":unit});
                let payload = if stream["OutputFormat"] == "json" {
                    let mut bytes = serde_json::to_vec(&record)?;
                    bytes.push(b'\n');
                    bytes
                } else {
                    super::otel::encode(&record, stream)
                };
                db.execute("INSERT INTO cloudwatch_stream_records(account,region,name,target,payload,available,remote_firehose) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![ctx.account,ctx.region,stream["Name"].as_str(),stream["FirehoseArn"].as_str(),payload,now(),remote])?;
            }
        }
    }
    Ok(())
}

/// Delivery and acknowledgement share a transaction with Firehose's durable input buffer.
/// Locally bound streams retain their outbox until Firehose is enabled in the same store.
pub fn deliver(store: &Store) -> Result<(), Error> {
    #[cfg(not(feature = "firehose"))]
    {
        let _ = store;
        Ok(())
    }
    #[cfg(feature = "firehose")]
    {
        let mut db = store.lock()?;
        // Seek into each running stream before loading payloads. A stopped stream's
        // backlog must not be scanned on every tick; cap candidates per active stream.
        let rows = {
            let mut statement=db.prepare("SELECT r.id,r.account,r.region,r.target,r.payload,r.attempts FROM cloudwatch_stream_records r WHERE r.id IN (
                SELECT candidate.id FROM cloudwatch_metric_streams s JOIN cloudwatch_stream_records candidate ON candidate.id IN (
                    SELECT id FROM cloudwatch_stream_records WHERE account=s.account AND region=s.region AND name=s.name AND remote_firehose=0 AND available<=?1 ORDER BY available,id LIMIT 100
                ) WHERE json_extract(s.document,'$.State')='running' ORDER BY candidate.available,candidate.id LIMIT 100
            ) ORDER BY r.available,r.id")?;
            statement
                .query_map([now()], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Vec<u8>>(4)?,
                        r.get::<_, u32>(5)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        for (id, account, region, target, payload, attempts) in rows {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let tx = db.transaction()?;
            let result = crate::firehose::put_to_arn(&tx, &ctx, &target, &payload).and_then(|()| {
                tx.execute("DELETE FROM cloudwatch_stream_records WHERE id=?1", [id])?;
                Ok(())
            });
            match result {
                Ok(()) => tx.commit()?,
                Err(error) => {
                    tx.rollback()?;
                    db.execute("UPDATE cloudwatch_stream_records SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",
                        params![id,attempts.saturating_add(1),now()+((1_u64<<attempts.min(6)).min(60)) as f64,error.to_string()])?;
                }
            }
        }
        Ok(())
    }
}
