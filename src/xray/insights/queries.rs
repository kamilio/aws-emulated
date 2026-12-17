use super::*;
use sha2::{Digest, Sha256};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetInsight" {
        let mut insight = load(db, ctx, insight_id(input)?)?;
        insight
            .as_object_mut()
            .expect("insight object")
            .retain(|key, _| !key.starts_with('_') && key != "LastUpdateTime");
        return Ok(json!({"Insight":insight}));
    }
    let maximum = if action == "GetInsightEvents" {
        50
    } else {
        100
    };
    let limit = match input.get("MaxResults") {
        Some(value) => value
            .as_u64()
            .filter(|n| (1..=maximum).contains(n))
            .ok_or_else(|| invalid(format!("MaxResults must be between 1 and {maximum}")))?,
        None => maximum,
    } as usize;
    if let Some(value) = input.get("NextToken") {
        if !value
            .as_str()
            .is_some_and(|s| !s.is_empty() && s.len() <= 2000)
        {
            return Err(invalid("Invalid NextToken"));
        }
    }
    let mut request = input.clone();
    request
        .as_object_mut()
        .expect("request object")
        .remove("NextToken");
    request
        .as_object_mut()
        .expect("request object")
        .remove("MaxResults");
    let digest = Sha256::digest(
        json!([ctx.account, ctx.region, action, request])
            .to_string()
            .as_bytes(),
    );
    let scope = json!(URL_SAFE_NO_PAD.encode(digest));
    let after = cursor(input, &scope)?;
    let (key, mut values) = if action == "GetInsightEvents" {
        let insight = load(db, ctx, insight_id(input)?)?;
        let events = insight["_Events"].as_array().cloned().unwrap_or_default();
        (
            "InsightEvents",
            events.into_iter().rev().collect::<Vec<_>>(),
        )
    } else {
        let start = number(input, "StartTime")?;
        let end = number(input, "EndTime")?;
        if start > end || start < now() - 30.0 * 86400.0 {
            return Err(invalid(
                "Invalid insight time range: StartTime must precede EndTime and be within 30 days",
            ));
        }
        for (key, max) in [("GroupName", 32), ("GroupARN", 400)] {
            if let Some(value) = input.get(key) {
                if !value
                    .as_str()
                    .is_some_and(|s| !s.is_empty() && s.chars().count() <= max)
                {
                    return Err(invalid(format!("Invalid {key}")));
                }
            }
        }
        let group = groups::load(db, ctx, input)?;
        let states = input
            .get("States")
            .map(|_| list(input, "States", 1))
            .transpose()?;
        if states.is_some_and(|states| {
            states
                .iter()
                .any(|state| state != "ACTIVE" && state != "CLOSED")
        }) {
            return Err(invalid("States must contain ACTIVE or CLOSED"));
        }
        let mut statement = db.prepare(
            "SELECT document FROM xray_insights WHERE account=?1 AND region=?2 ORDER BY id",
        )?;
        let rows = statement
            .query_map(params![ctx.account, ctx.region], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut summaries = Vec::new();
        for raw in rows {
            let mut insight: Value = serde_json::from_str(&raw)?;
            if insight["GroupARN"] != group["GroupARN"]
                || insight["StartTime"].as_f64().is_none_or(|time| time > end)
                || insight["EndTime"].as_f64().is_some_and(|time| time < start)
                || states
                    .is_some_and(|states| !states.is_empty() && !states.contains(&insight["State"]))
            {
                continue;
            }
            insight
                .as_object_mut()
                .expect("insight object")
                .retain(|key, _| !key.starts_with('_'));
            summaries.push(insight);
        }
        summaries.sort_by(|a, b| {
            b["StartTime"]
                .as_f64()
                .partial_cmp(&a["StartTime"].as_f64())
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a["InsightId"].as_str().cmp(&b["InsightId"].as_str()))
        });
        ("InsightSummaries", summaries)
    };
    let offset = after
        .map(|value| {
            value
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| invalid("Invalid NextToken"))
        })
        .transpose()?
        .unwrap_or(0);
    if offset > values.len() {
        return Err(invalid("Invalid NextToken"));
    }
    let more = values.len() - offset > limit;
    let page = values.drain(offset..).take(limit).collect::<Vec<_>>();
    let mut result = json!({key:page});
    if more {
        result["NextToken"] = token(&scope, &json!(offset + limit));
    }
    Ok(result)
}

fn insight_id(input: &Value) -> Result<&str, Error> {
    let id = required(input, "InsightId")?;
    let bytes = id.as_bytes();
    if bytes.len() != 36
        || !bytes.iter().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                *byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
        || !(b'1'..=b'5').contains(&bytes[14])
        || !b"89abAB".contains(&bytes[19])
    {
        return Err(invalid("Invalid InsightId"));
    }
    Ok(id)
}
