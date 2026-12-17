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
    let offset = after
        .as_ref()
        .map(|value| {
            value
                .as_i64()
                .filter(|n| *n >= 0)
                .ok_or_else(|| invalid("Invalid NextToken"))
        })
        .transpose()?
        .unwrap_or(0);
    let limit = limit as i64;
    let mut values = Vec::new();
    let key = if action == "GetInsightEvents" {
        let id = insight_id(input)?;
        load(db, ctx, id)?;
        let mut stmt=db.prepare("SELECT document FROM xray_insight_events WHERE account=?1 AND region=?2 AND insight=?3 ORDER BY rowid DESC LIMIT ?4 OFFSET ?5")?;
        for row in stmt.query_map(
            params![ctx.account, ctx.region, id, limit + 1, offset],
            |r| r.get::<_, String>(0),
        )? {
            values.push(serde_json::from_str::<Value>(&row?)?);
        }
        "InsightEvents"
    } else {
        let (start, end) = traces::window(input)?;
        if start < now() - 30.0 * 86400.0 {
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
        let state = states.and_then(|v| v.first()).and_then(Value::as_str);
        let mut stmt = db.prepare(
            "SELECT document FROM xray_insights WHERE account=?1 AND region=?2
        AND json_extract(document,'$.GroupARN')=?3 AND json_extract(document,'$.StartTime')<=?4
        AND coalesce(json_extract(document,'$.EndTime'),?5)>=?5
        AND (?6 IS NULL OR json_extract(document,'$.State')=?6)
        ORDER BY json_extract(document,'$.StartTime') DESC,id LIMIT ?7 OFFSET ?8",
        )?;
        for row in stmt.query_map(
            params![
                ctx.account,
                ctx.region,
                required(&group, "GroupARN")?,
                end,
                start,
                state,
                limit + 1,
                offset
            ],
            |r| r.get::<_, String>(0),
        )? {
            values.push(serde_json::from_str::<Value>(&row?)?);
        }
        "InsightSummaries"
    };
    let more = values.len() > limit as usize;
    values.truncate(limit as usize);
    let mut result = json!({key:values});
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
