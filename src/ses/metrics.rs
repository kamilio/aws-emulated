//! VDM queries over locally captured sends; acceptance does not prove delivery.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

fn bad(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn timestamp(value: &Value) -> Result<f64, Error> {
    value
        .as_f64()
        .or_else(|| {
            value.as_str().and_then(|s| {
                chrono::DateTime::parse_from_rfc3339(s)
                    .ok()
                    .map(|t| t.timestamp_micros() as f64 / 1_000_000.0)
            })
        })
        .filter(|t| t.is_finite() && *t >= 0.0 && *t < 253402300800.0)
        .ok_or_else(|| bad("Invalid metric timestamp"))
}
fn interval(input: &Value) -> Result<(f64, f64), Error> {
    if input["Namespace"] != "VDM" {
        return Err(bad("Namespace must be VDM"));
    }
    let start = timestamp(&input["StartDate"])?;
    let end = timestamp(&input["EndDate"])?;
    if start >= end {
        return Err(bad("StartDate must precede EndDate"));
    }
    Ok((start, end))
}
fn metric(value: &Value) -> Result<&str, Error> {
    match value.as_str() {
        Some(
            s @ ("SEND" | "COMPLAINT" | "PERMANENT_BOUNCE" | "TRANSIENT_BOUNCE" | "OPEN" | "CLICK"
            | "DELIVERY" | "DELIVERY_OPEN" | "DELIVERY_CLICK" | "DELIVERY_COMPLAINT"),
        ) => Ok(s),
        _ => Err(bad("Invalid metric name")),
    }
}
fn dimensions(input: &Value, export: bool) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let Some(value) = input.get("Dimensions") else {
        return if export {
            Err(bad("Dimensions is required"))
        } else {
            Ok(BTreeMap::new())
        };
    };
    let map = value
        .as_object()
        .filter(|m| (1..=3).contains(&m.len()))
        .ok_or_else(|| bad("Dimensions must contain 1 to 3 entries"))?;
    let mut result = BTreeMap::new();
    for (key, value) in map {
        if !matches!(
            key.as_str(),
            "EMAIL_IDENTITY" | "CONFIGURATION_SET" | "ISP" | "TENANT_NAME"
        ) {
            return Err(bad("Invalid metric dimension"));
        }
        let values = if export {
            value
                .as_array()
                .filter(|v| (1..=10).contains(&v.len()))
                .ok_or_else(|| bad("Export dimension requires 1 to 10 values"))?
                .iter()
                .collect::<Vec<_>>()
        } else {
            vec![value]
        };
        let values = values
            .into_iter()
            .map(|v| {
                v.as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| bad("Invalid dimension value"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        result.insert(key.clone(), values);
    }
    Ok(result)
}
fn captures(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT json_remove(document,'$.RawData','$.Body') FROM ses_messages WHERE account=?1 AND region=?2 AND json_extract(document,'$.VdmEnabled') IS NOT 0 ORDER BY rowid")?;
    stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}
fn buckets(
    messages: &[Value],
    start: f64,
    end: f64,
    dimensions: &BTreeMap<String, Vec<String>>,
    wildcard: bool,
) -> Result<BTreeMap<(i64, Vec<String>), u64>, Error> {
    let mut result = BTreeMap::new();
    for message in messages {
        let time = timestamp(&message["Timestamp"])?;
        if time < start || time >= end {
            continue;
        }
        let recipients = message["AcceptedRecipients"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .chain(
                message["SuppressedRecipients"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|entry| entry["EmailAddress"].as_str()),
            )
            .collect::<Vec<_>>();
        if recipients.len() != 1
            || recipients[0]
                .rsplit_once('@')
                .is_some_and(|(_, d)| d.eq_ignore_ascii_case("simulator.amazonses.com"))
        {
            continue;
        }
        let sender = mailbox(message["Source"].as_str().unwrap_or_default())?;
        let domain = sender.rsplit_once('@').map(|(_, d)| d).unwrap_or_default();
        let mut matched = Vec::new();
        let mut matches = true;
        for (key, requested) in dimensions {
            let actual = match key.as_str() {
                "EMAIL_IDENTITY" => Some(sender.as_str()),
                "CONFIGURATION_SET" => message["ConfigurationSetName"].as_str(),
                "TENANT_NAME" => message["TenantName"].as_str(),
                // A recipient domain does not establish its internet service provider.
                _ => None,
            };
            let found = actual.and_then(|actual| {
                requested
                    .iter()
                    .find(|v| {
                        v.as_str() == actual
                            || (key == "EMAIL_IDENTITY" && v.eq_ignore_ascii_case(domain))
                            || (wildcard && v.as_str() == "*")
                    })
                    .map(|v| {
                        if v == "*" {
                            actual.to_owned()
                        } else {
                            v.clone()
                        }
                    })
            });
            if let Some(value) = found {
                matched.push(value);
            } else {
                matches = false;
                break;
            }
        }
        if matches {
            *result
                .entry(((time / 86400.0).floor() as i64 * 86400, matched))
                .or_insert(0) += 1;
        }
    }
    Ok(result)
}

pub(super) fn batch(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let queries = input["Queries"]
        .as_array()
        .filter(|v| (1..=10).contains(&v.len()))
        .ok_or_else(|| bad("Queries must contain 1 to 10 queries"))?;
    let mut ids = BTreeSet::new();
    let messages = captures(db, ctx)?;
    let mut results = Vec::new();
    for query in queries {
        let id = query["Id"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 255)
            .ok_or_else(|| bad("Invalid query Id"))?;
        if !ids.insert(id) {
            return Err(bad("Query Id values must be unique"));
        }
        let (start, end) = interval(query)?;
        let name = metric(&query["Metric"])?;
        let dims = dimensions(query, false)?;
        let data = buckets(&messages, start, end, &dims, false)?;
        let times = data.keys().map(|(time, _)| *time).collect::<Vec<_>>();
        let values = data
            .values()
            .map(|count| if name == "SEND" { *count } else { 0 })
            .collect::<Vec<_>>();
        results.push(json!({"Id":id,"Timestamps":times,"Values":values}));
    }
    Ok(json!({"Results":results,"Errors":[]}))
}

pub(super) fn validate(source: &Value) -> Result<(), Error> {
    interval(source)?;
    dimensions(source, true)?;
    let metrics = source["Metrics"]
        .as_array()
        .filter(|v| (1..=10).contains(&v.len()))
        .ok_or_else(|| bad("Metrics must contain 1 to 10 entries"))?;
    for item in metrics {
        metric(&item["Name"])?;
        if !matches!(item["Aggregation"].as_str(), Some("VOLUME" | "RATE")) {
            return Err(bad("Aggregation must be VOLUME or RATE"));
        }
    }
    Ok(())
}

pub(super) fn export(db: &Connection, ctx: &Context, source: &Value) -> Result<Vec<Value>, Error> {
    validate(source)?;
    let (start, end) = interval(source)?;
    let dims = dimensions(source, true)?;
    let metrics = source["Metrics"].as_array().unwrap();
    let data = buckets(&captures(db, ctx)?, start, end, &dims, true)?;
    let mut rows = Vec::new();
    for ((time, values), count) in data {
        for item in metrics {
            let value = if item["Name"] != "SEND" {
                0.0
            } else if item["Aggregation"] == "RATE" {
                1.0
            } else {
                count as f64
            };
            let mut row = json!({"Timestamp":time,"Namespace":"VDM","Metric":item["Name"],"Aggregation":item["Aggregation"],"Value":value});
            for (key, value) in dims.keys().zip(&values) {
                row[key] = json!(value);
            }
            rows.push(row);
        }
    }
    Ok(rows)
}
