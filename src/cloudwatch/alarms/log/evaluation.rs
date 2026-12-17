//! Evaluate retained native scheduled-query results without rescanning unchanged executions.
use super::super::*;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

struct Plan {
    groups: Vec<String>,
    descending: Option<bool>,
}
fn plan(expression: &str) -> Result<Plan, Error> {
    let mut stages = expression.split('|');
    let aggregate = stages.next().unwrap_or("").trim();
    let close = aggregate
        .find(')')
        .ok_or_else(|| invalid("Invalid log alarm aggregation"))?;
    let (function, field) = aggregate[..close]
        .split_once('(')
        .ok_or_else(|| invalid("Invalid log alarm aggregation"))?;
    let function = function.trim().to_ascii_lowercase();
    let field = field.trim();
    let valid = |field: &str| {
        !field.is_empty()
            && field.split('.').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'@')
            })
    };
    if !matches!(function.as_str(), "count" | "avg" | "sum" | "min" | "max")
        || !(valid(field) || (function == "count" && field == "*"))
    {
        return Err(invalid(
            "Supported log alarm aggregation: count, avg, sum, min, max",
        ));
    }
    let tail = aggregate[close + 1..].trim();
    let groups = if tail.is_empty() {
        Vec::new()
    } else {
        let (by, fields) = tail
            .split_once(char::is_whitespace)
            .ok_or_else(|| invalid("Invalid aggregation by clause"))?;
        if !by.eq_ignore_ascii_case("by") {
            return Err(invalid("Invalid aggregation by clause"));
        }
        let groups: Vec<_> = fields.split(',').map(|v| v.trim().to_owned()).collect();
        if groups.len() > 5
            || groups.iter().any(|field| !valid(field))
            || groups.iter().collect::<HashSet<_>>().len() != groups.len()
        {
            return Err(invalid(
                "Aggregation requires one to five distinct grouping fields",
            ));
        }
        groups
    };
    let descending = stages
        .next()
        .map(|stage| {
            let words: Vec<_> = stage.split_whitespace().collect();
            match words.as_slice() {
                [sort, direction]
                    if sort.eq_ignore_ascii_case("sort")
                        && direction.eq_ignore_ascii_case("asc") =>
                {
                    Ok(false)
                }
                [sort, direction]
                    if sort.eq_ignore_ascii_case("sort")
                        && direction.eq_ignore_ascii_case("desc") =>
                {
                    Ok(true)
                }
                _ => Err(invalid("Aggregation supports only sort asc or sort desc")),
            }
        })
        .transpose()?;
    if stages.next().is_some() {
        return Err(invalid("Invalid aggregation stages"));
    }
    Ok(Plan { groups, descending })
}
pub(super) fn validate(expression: &str) -> Result<(), Error> {
    plan(expression).map(|_| ())
}

fn values(db: &Connection, id: &str, expression: &str, plan: &Plan) -> Result<Value, Error> {
    let runtime: String = db.query_row(
        "SELECT runtime FROM logs_scheduled_query_history WHERE id=?1",
        [id],
        |r| r.get(0),
    )?;
    let runtime: Value = serde_json::from_str(&runtime)?;
    if runtime["logAlarmValues"]["expression"] == expression {
        return Ok(runtime["logAlarmValues"].clone());
    }
    let mut values = Vec::new();
    let mut statement =
        db.prepare("SELECT document FROM logs_query_results WHERE query_id=?1 ORDER BY position")?;
    let mut rows = statement.query([id])?;
    while let Some(row) = rows.next()? {
        let raw: String = row.get(0)?;
        let fields: Value = serde_json::from_str(&raw)?;
        let field = |name: &str| {
            fields
                .as_array()
                .into_iter()
                .flatten()
                .find(|field| field["field"] == name)
                .and_then(|field| field["value"].as_str())
        };
        let value = field("alarmValue")
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite());
        if value.is_some() || !plan.groups.is_empty() {
            values.push((
                plan.groups
                    .iter()
                    .map(|name| field(name).map(str::to_owned))
                    .collect::<Vec<_>>(),
                value,
            ));
        }
    }
    values.sort_by(|a, b| {
        let key = || a.0.cmp(&b.0);
        match plan.descending {
            Some(descending) => match (a.1, b.1) {
                (Some(a), Some(b)) => {
                    let order = a.total_cmp(&b);
                    (if descending { order.reverse() } else { order }).then_with(key)
                }
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => key(),
            },
            None => key(),
        }
    });
    let partial = values.len() > 500;
    values.truncate(500);
    let values: Vec<_> = values
        .into_iter()
        .map(|(key, value)| json!({"key":key,"value":value}))
        .collect();
    let cached = json!({"expression":expression,"values":values,"partial":partial});
    db.execute("UPDATE logs_scheduled_query_history SET runtime=json_set(runtime,'$.logAlarmValues',json(?2)) WHERE id=?1",params![id,cached.to_string()])?;
    Ok(cached)
}
fn decide(
    points: &[Option<f64>],
    m: usize,
    threshold: f64,
    operator: &str,
    missing: &str,
) -> Option<&'static str> {
    let breach = points
        .iter()
        .flatten()
        .filter(|v| match operator {
            "GreaterThanThreshold" => **v > threshold,
            "GreaterThanOrEqualToThreshold" => **v >= threshold,
            "LessThanThreshold" => **v < threshold,
            _ => **v <= threshold,
        })
        .count();
    let absent = points.iter().filter(|v| v.is_none()).count();
    let good = points.len() - absent - breach;
    if breach >= m {
        return Some("ALARM");
    }
    if good > points.len() - m {
        return Some("OK");
    }
    match missing {
        "breaching" => Some(if breach + absent >= m { "ALARM" } else { "OK" }),
        "notBreaching" => Some("OK"),
        "ignore" if absent == points.len() => None,
        "ignore" => Some("OK"),
        _ => Some("INSUFFICIENT_DATA"),
    }
}

pub(in crate::cloudwatch::alarms) fn evaluate(
    db: &Connection,
    ctx: &Context,
    alarm: &mut Value,
) -> Result<(), Error> {
    let config = alarm["ScheduledQueryConfiguration"].clone();
    let expression = required(&config, "AggregationExpression")?;
    let plan = plan(expression)?;
    alarm["Local"]["LogAlarmGrouped"] = json!(!plan.groups.is_empty());
    let query_arn = required(&config, "QueryARN")?;
    let query_id = query_arn.rsplit(':').next().unwrap_or("");
    let since = alarm["Local"]["LogAlarmSince"].as_f64().unwrap_or(0.0);
    let n = alarm["QueryResultsToEvaluate"]
        .as_u64()
        .expect("validated N") as usize;
    let m = alarm["QueryResultsToAlarm"].as_u64().expect("validated M") as usize;
    let histories = {
        let mut statement=db.prepare("SELECT h.id,h.triggered,h.document FROM logs_scheduled_query_history h JOIN logs_scheduled_queries s ON s.id=h.scheduled_query_id WHERE s.id=?1 AND s.account=?2 AND s.region=?3 AND h.triggered>=?4 AND json_extract(h.document,'$.executionStatus')!='Running' ORDER BY h.triggered DESC,h.id DESC LIMIT ?5")?;
        statement
            .query_map(
                params![
                    query_id,
                    ctx.account,
                    ctx.region,
                    (since * 1000.0) as i64,
                    n as i64
                ],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                },
            )?
            .collect::<Result<Vec<_>, _>>()?
    };
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(
            json!([
                histories
                    .iter()
                    .map(|(id, t, doc)| json!([id, t, doc]))
                    .collect::<Vec<_>>(),
                expression,
                alarm["Threshold"],
                alarm["ComparisonOperator"],
                n,
                m,
                alarm["TreatMissingData"],
                alarm["WarmUpConfiguration"],
                since
            ])
            .to_string()
            .as_bytes()
        )
    );
    let duration = alarm["WarmUpConfiguration"]["WarmUpPeriodDurationInMinutes"]
        .as_f64()
        .unwrap_or(0.0)
        * 60.0;
    let warm_end = alarm["Local"]["LogAlarmCreated"].as_f64().unwrap_or(since) + duration;
    let warming = duration > 0.0 && alarm["Local"]["LogAlarmWarmUpEnded"] != true;
    if alarm["Local"]["LogAlarmEvaluationFingerprint"] == fingerprint
        && !(warming && now() >= warm_end)
    {
        return Ok(());
    }
    alarm["Local"]["LogAlarmEvaluationFingerprint"] = json!(fingerprint);
    let mut executions = Vec::new();
    let mut failures = 0;
    let mut invalid_query = false;
    let mut partial = false;
    for (id, t, raw) in &histories {
        let history: Value = serde_json::from_str(raw)?;
        let status = history["executionStatus"].as_str().unwrap_or("Failed");
        let output = if status == "Complete" {
            values(db, id, expression, &plan)?
        } else {
            failures += 1;
            invalid_query |= status == "InvalidQuery";
            json!({"values":[]})
        };
        partial |= output["partial"] == true;
        executions.push(json!({"queryResultId":id,"timestamp":iso(*t as f64/1000.0),"status":status,"values":output["values"]}));
    }
    let full = histories.len() == n
        && failures == 0
        && executions.iter().all(|run| {
            run["values"]
                .as_array()
                .is_some_and(|v| v.iter().any(|point| point["value"].as_f64().is_some()))
        });
    if warming
        && now() < warm_end
        && (alarm["WarmUpConfiguration"]["OnlyStartEvaluatingAfterWarmUpPeriodEnds"] == true
            || !full)
    {
        alarm.as_object_mut().unwrap().remove("EvaluationState");
        alarm["Local"]["LogAlarmContributors"] = json!({});
        alarm["StateValue"] = json!("INSUFFICIENT_DATA");
        alarm["StateReason"] = json!("Log alarm warm-up period is in progress");
        return save(db, ctx, alarm);
    }
    alarm["Local"]["LogAlarmWarmUpEnded"] = json!(true);
    alarm.as_object_mut().unwrap().remove("EvaluationState");
    if failures > 0 {
        alarm["Local"]["LogAlarmContributors"] = json!({});
        alarm["EvaluationState"] = json!(if invalid_query || failures == histories.len() {
            "EVALUATION_ERROR"
        } else {
            "EVALUATION_FAILURE"
        });
        return transition(
            db,
            ctx,
            alarm,
            "INSUFFICIENT_DATA",
            "Scheduled query execution failed",
            Some(
                json!({"failedExecutions":failures,"totalExecutions":histories.len()}).to_string(),
            ),
        );
    }
    if histories.len() < n {
        alarm["Local"]["LogAlarmContributors"] = json!({});
        return transition(
            db,
            ctx,
            alarm,
            "INSUFFICIENT_DATA",
            "Waiting for enough completed query executions",
            None,
        );
    }
    if partial {
        alarm["EvaluationState"] = json!("PARTIAL_DATA");
    }
    let threshold = alarm["Threshold"].as_f64().expect("threshold");
    let operator = required(alarm, "ComparisonOperator")?.to_owned();
    let missing = alarm["TreatMissingData"]
        .as_str()
        .unwrap_or("missing")
        .to_owned();
    let reason_data = json!({"version":"1.0","queryDate":iso(now()),"threshold":threshold,"queryResultsToEvaluate":n,"queryResultsToAlarm":m,"results":executions.iter().map(|run|{let mut item=json!({"queryResultId":run["queryResultId"],"status":run["status"],"timestamp":run["timestamp"]});if plan.groups.is_empty(){item["value"]=run["values"][0]["value"].clone();}item}).collect::<Vec<_>>()});
    if plan.groups.is_empty() {
        let points: Vec<_> = executions
            .iter()
            .map(|run| run["values"][0]["value"].as_f64())
            .collect();
        let state = decide(&points, m, threshold, &operator, &missing);
        if let Some(state) = state {
            return transition(
                db,
                ctx,
                alarm,
                state,
                &format!("Evaluated {m}-of-{n} query results against threshold {threshold}"),
                Some(reason_json(reason_data)),
            );
        }
        return save(db, ctx, alarm);
    }
    let previous = alarm["Local"]["LogAlarmContributors"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    let mut contributors = serde_json::Map::new();
    let mut alarm_count = 0;
    let series: Vec<HashMap<String, Option<f64>>> = executions
        .iter()
        .map(|run| {
            run["values"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| (v["key"].to_string(), v["value"].as_f64()))
                .collect()
        })
        .collect();
    for value in executions[0]["values"].as_array().expect("values") {
        let key = &value["key"];
        let id = format!("{:x}", Sha256::digest(key.to_string().as_bytes()))[..16].to_owned();
        let serialized = key.to_string();
        let points: Vec<_> = series
            .iter()
            .map(|run| run.get(&serialized).copied().flatten())
            .collect();
        let old = previous.get(&id);
        let state = decide(&points, m, threshold, &operator, &missing).unwrap_or_else(|| {
            old.and_then(|v| v["state"].as_str())
                .unwrap_or("INSUFFICIENT_DATA")
        });
        if state == "ALARM" {
            alarm_count += 1;
            if alarm_count > 100 {
                partial = true;
                continue;
            }
        }
        let attributes: serde_json::Map<String, Value> = plan
            .groups
            .iter()
            .enumerate()
            .map(|(i, name)| (name.clone(), json!(key[i].as_str().unwrap_or(""))))
            .collect();
        let changed = old.is_none_or(|v| v["state"] != state);
        let item = json!({"ContributorId":id,"ContributorAttributes":attributes,"StateReason":format!("Evaluated {m}-of-{n} query results against threshold {threshold}"),"StateTransitionedTimestamp":if changed{json!(now())}else{old.unwrap()["StateTransitionedTimestamp"].clone()},"state":state});
        if changed {
            contributor_transition(
                db,
                ctx,
                alarm,
                &item,
                old.map(|v| v["state"].clone())
                    .unwrap_or(json!("INSUFFICIENT_DATA")),
            )?;
        }
        contributors.insert(id, item);
    }
    for (id, old) in previous {
        if !contributors.contains_key(&id) && old["state"] == "ALARM" {
            let mut disappeared = old;
            disappeared["state"] = json!("OK");
            disappeared["StateReason"] =
                json!("Contributor disappeared from the latest query results");
            disappeared["StateTransitionedTimestamp"] = json!(now());
            contributor_transition(db, ctx, alarm, &disappeared, json!("ALARM"))?;
        }
    }
    let active = contributors
        .values()
        .filter(|v| v["state"] == "ALARM")
        .count();
    let state = if active > 0 {
        "ALARM"
    } else if contributors
        .values()
        .any(|v| v["state"] == "INSUFFICIENT_DATA")
    {
        "INSUFFICIENT_DATA"
    } else {
        "OK"
    };
    alarm["Local"]["LogAlarmContributors"] = Value::Object(contributors);
    if partial {
        alarm["EvaluationState"] = json!("PARTIAL_DATA");
    }
    transition(
        db,
        ctx,
        alarm,
        state,
        &format!("{active} contributors evaluated to ALARM"),
        Some(reason_json(reason_data)),
    )
}
fn reason_json(mut value: Value) -> String {
    let mut omitted = 0;
    loop {
        let encoded = value.to_string();
        if encoded.len() <= 4000 {
            return encoded;
        }
        if let Some(results) = value["results"].as_array_mut() {
            if results.pop().is_some() {
                omitted += 1;
                value["omittedResults"] = json!(omitted);
                continue;
            }
        }
        return json!({"version":"1.0","summary":"Evaluation details exceed the response limit"})
            .to_string();
    }
}
fn contributor_transition(
    db: &Connection,
    ctx: &Context,
    alarm: &Value,
    item: &Value,
    old: Value,
) -> Result<(), Error> {
    let mut notification = alarm.clone();
    notification["StateValue"] = item["state"].clone();
    notification["StateReason"] = item["StateReason"].clone();
    notification["StateTransitionedTimestamp"] = item["StateTransitionedTimestamp"].clone();
    notification["AlarmContributorId"] = item["ContributorId"].clone();
    notification["AlarmContributorAttributes"] = item["ContributorAttributes"].clone();
    history(
        db,
        ctx,
        required(alarm, "AlarmName")?,
        "AlarmContributorStateUpdate",
        required(item, "StateReason")?,
        json!({"contributorId":item["ContributorId"],"contributorAttributes":item["ContributorAttributes"],"oldState":{"stateValue":old},"newState":{"stateValue":item["state"]}}),
    )?;
    enqueue(db, ctx, &notification, &old, false)
}
pub(in crate::cloudwatch::alarms) fn contributors(
    _db: &Connection,
    _ctx: &Context,
    alarm: &Value,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("NextToken").is_some() {
        return Err(invalid("Invalid NextToken"));
    }
    let values = alarm["Local"]["LogAlarmContributors"]
        .as_object()
        .into_iter()
        .flat_map(|v| v.values())
        .filter(|v| v["state"] == "ALARM")
        .map(|value| {
            let mut value = value.clone();
            value.as_object_mut().unwrap().remove("state");
            value
        })
        .collect::<Vec<_>>();
    Ok(json!({"AlarmContributors":values}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reason_data_stays_valid_at_maximum_execution_window() {
        let value = json!({"version":"1.0","results":(0..100).map(|i|json!({"queryResultId":format!("execution-{i:036}"),"timestamp":"2026-12-17T00:00:00.000Z","status":"Complete","value":123.0})).collect::<Vec<_>>()});
        let encoded = reason_json(value);
        assert!(encoded.len() <= 4000);
        let decoded: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(
            decoded["results"].as_array().unwrap().len()
                + decoded["omittedResults"].as_u64().unwrap() as usize,
            100
        );
    }
    #[test]
    fn missing_data_policies_and_definite_m_of_n_results() {
        assert_eq!(
            decide(
                &[Some(9.0), Some(9.0), None],
                2,
                5.0,
                "GreaterThanThreshold",
                "missing"
            ),
            Some("ALARM")
        );
        assert_eq!(
            decide(
                &[Some(1.0), Some(1.0), None],
                2,
                5.0,
                "GreaterThanThreshold",
                "missing"
            ),
            Some("OK")
        );
        assert_eq!(
            decide(
                &[Some(9.0), None, None],
                2,
                5.0,
                "GreaterThanThreshold",
                "missing"
            ),
            Some("INSUFFICIENT_DATA")
        );
        assert_eq!(
            decide(
                &[Some(9.0), None, None],
                2,
                5.0,
                "GreaterThanThreshold",
                "breaching"
            ),
            Some("ALARM")
        );
        assert_eq!(
            decide(
                &[Some(9.0), None, None],
                2,
                5.0,
                "GreaterThanThreshold",
                "notBreaching"
            ),
            Some("OK")
        );
        assert_eq!(
            decide(
                &[None, None, None],
                2,
                5.0,
                "GreaterThanThreshold",
                "ignore"
            ),
            None
        );
    }
}
