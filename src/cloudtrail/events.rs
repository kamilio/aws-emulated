use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::io::Write;

pub(crate) fn record(db: &Connection, ctx: &Context, event: &Value) -> Result<(), Error> {
    let id = required(event, "eventID")?;
    if uuid::Uuid::parse_str(id).is_err()
        || event["recipientAccountId"] != ctx.account
        || event["awsRegion"] != ctx.region
        || !matches!(event["eventCategory"].as_str(), Some("Management" | "Data"))
        || !event["readOnly"].is_boolean()
    {
        return Err(invalid("Invalid event identity or scope"));
    }
    required(event, "eventSource")?;
    required(event, "eventName")?;
    let time = chrono::DateTime::parse_from_rfc3339(required(event, "eventTime")?)
        .map_err(|_| invalid("Invalid event time"))?
        .timestamp_millis() as f64
        / 1000.;
    if event.to_string().len() > 256 * 1024 {
        return Err(invalid("Event exceeds 256 KiB"));
    }
    if db.execute(
        "INSERT OR IGNORE INTO cloudtrail_receipts(account,region,id,created) VALUES(?1,?2,?3,?4)",
        params![ctx.account, ctx.region, id, now()],
    )? == 0
    {
        return Ok(());
    }
    // Lake retains its own selection, independently of 90-day management history.
    let mut stores = db.prepare_cached(
        "SELECT arn,region,document FROM cloudtrail_stores WHERE account=?1 AND deleted IS NULL"
    )?;
    let mut rows = stores.query([&ctx.account])?;
    while let Some(row) = rows.next()? {
        let arn: String = row.get(0)?;
        let home: String = row.get(1)?;
        if context(&ctx.account, &home).partition() != ctx.partition() {
            continue;
        }
        let store: Value = serde_json::from_str(&row.get::<_,String>(2)?)?;
        let cutoff = now() - store["RetentionPeriod"].as_f64().ok_or_else(|| invalid("Missing retention"))? * 86400.;
        db.execute("DELETE FROM cloudtrail_store_events WHERE arn=?1 AND time<?2",params![arn,cutoff])?;
        if time < cutoff || store["Status"] != "ENABLED"
            || (home != ctx.region && store["MultiRegionEnabled"] != true)
            || !selectors::matches(&store, &store, event)
        {
            continue;
        }
        db.execute("INSERT OR IGNORE INTO cloudtrail_store_events(arn,id,region,time,document) VALUES(?1,?2,?3,?4,?5)",
            params![arn,id,ctx.region,time,event.to_string()])?;
    }
    let cutoff = now() - 90. * 86400.;
    db.execute("DELETE FROM cloudtrail_events WHERE time<?1", [cutoff])?;
    db.execute("DELETE FROM cloudtrail_receipts WHERE created<?1", [cutoff])?;
    if event["eventCategory"] == "Management" && time >= cutoff {
        db.execute(
            "INSERT INTO cloudtrail_events(id,account,region,time,document) VALUES(?1,?2,?3,?4,?5)",
            params![id, ctx.account, ctx.region, time, event.to_string()],
        )?;
        db.execute("DELETE FROM cloudtrail_events WHERE account=?1 AND region=?2 AND sequence<(SELECT sequence FROM cloudtrail_events WHERE account=?1 AND region=?2 ORDER BY sequence DESC LIMIT 1 OFFSET 9999)",params![ctx.account,ctx.region])?;
    }
    let mut stmt=db.prepare("SELECT id,document,selectors,s3_owner FROM cloudtrail_trails WHERE account=?1 AND json_extract(status,'$.IsLogging')=1")?;
    let rows = stmt
        .query_map([&ctx.account], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (trail_id, raw, selected, owner) in rows {
        let trail: Value = serde_json::from_str(&raw)?;
        let home = trail["HomeRegion"].as_str().expect("home");
        if context(&ctx.account, home).partition() != ctx.partition()
            || (home != ctx.region && trail["IsMultiRegionTrail"] != true)
        {
            continue;
        }
        if matches!(
            event["eventSource"].as_str(),
            Some(
                "iam.amazonaws.com"
                    | "sts.amazonaws.com"
                    | "cloudfront.amazonaws.com"
                    | "route53.amazonaws.com"
            )
        ) && trail["IncludeGlobalServiceEvents"] == false
        {
            continue;
        }
        if !selectors::matches(&serde_json::from_str(&selected)?, &trail, event) {
            continue;
        }
        logging::record(
            db,
            &context(&ctx.account, home),
            &trail_id,
            &trail,
            event,
            (time * 1000.).round() as i64,
        )?;
        let at = chrono::Utc::now();
        let batch = uuid::Uuid::new_v4().to_string();
        let prefix = trail["S3KeyPrefix"]
            .as_str()
            .unwrap_or_default()
            .trim_end_matches('/');
        let key = format!(
            "{}AWSLogs/{}/CloudTrail/{}/{}/{}_CloudTrail_{}_{}_{}.json.gz",
            if prefix.is_empty() {
                String::new()
            } else {
                format!("{prefix}/")
            },
            ctx.account,
            ctx.region,
            at.format("%Y/%m/%d"),
            ctx.account,
            ctx.region,
            at.format("%Y%m%dT%H%MZ"),
            batch
        );
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(json!({"Records":[event]}).to_string().as_bytes())
            .map_err(|e| Error::internal(e.to_string()))?;
        let body = gzip.finish().map_err(|e| Error::internal(e.to_string()))?;
        db.execute("INSERT INTO cloudtrail_deliveries(id,trail,account,region,event_region,destination,owner,key,body) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![batch,trail_id,ctx.account,home,ctx.region,trail.to_string(),owner,key,body])?;
    }
    Ok(())
}

pub(super) fn lookup(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let max = input
        .get("MaxResults")
        .filter(|v| !v.is_null())
        .map_or(Ok(50), |v| {
            let n = v.as_f64().ok_or_else(|| {
                Error::new("SerializationException", "MaxResults must be a number")
            })?;
            if n.trunc() < 1. {
                return Err(Error::new(
                    "InvalidMaxResultsException",
                    "MaxResults must be positive",
                ));
            }
            Ok(n.min(50.) as usize)
        })?;
    let start = input
        .get("StartTime")
        .filter(|v| !v.is_null())
        .map(timestamp)
        .transpose()?;
    let end = input
        .get("EndTime")
        .filter(|v| !v.is_null())
        .map(timestamp)
        .transpose()?;
    if start.zip(end).is_some_and(|(a, b)| a > b) {
        return Err(Error::new(
            "InvalidTimeRangeException",
            "StartTime must not exceed EndTime",
        ));
    }
    let category = input.get("EventCategory").filter(|v| !v.is_null());
    if category.is_some_and(|v| !v.is_string()) {
        return Err(Error::new(
            "SerializationException",
            "EventCategory must be a string",
        ));
    }
    if category.is_some_and(|v| v != "insight") {
        return Err(Error::new(
            "InvalidEventCategoryException",
            "Invalid event category",
        ));
    }
    let attributes = input
        .get("LookupAttributes")
        .filter(|v| !v.is_null())
        .map(|v| {
            let values = v.as_array().ok_or_else(|| {
                Error::new("SerializationException", "LookupAttributes must be a list")
            })?;
            (values.len() <= 1).then_some(values).ok_or_else(|| {
                Error::new(
                    "InvalidLookupAttributesException",
                    "At most one lookup attribute is allowed",
                )
            })
        })
        .transpose()?;
    let attribute = attributes.and_then(|v| v.first());
    if let Some(a) = attribute {
        if !a.is_object() {
            return Err(Error::new(
                "SerializationException",
                "Lookup attribute must be an object",
            ));
        }
        if !matches!(
            a["AttributeKey"].as_str(),
            Some(
                "EventId"
                    | "EventName"
                    | "ReadOnly"
                    | "Username"
                    | "ResourceType"
                    | "ResourceName"
                    | "EventSource"
                    | "AccessKeyId"
            )
        ) || a["AttributeValue"].as_str().is_none_or(str::is_empty)
            || (a["AttributeKey"] == "ReadOnly"
                && !matches!(a["AttributeValue"].as_str(), Some("true" | "false")))
        {
            return Err(Error::new(
                "InvalidLookupAttributesException",
                "Invalid lookup attribute",
            ));
        }
    }
    let scope = json!([ctx.account, ctx.region, attribute, start, end, category]);
    let token_error = || {
        Error::new(
            "InvalidNextTokenException",
            "Token does not match this lookup",
        )
    };
    let mut before = i64::MAX;
    if let Some(token) = input.get("NextToken").filter(|v| !v.is_null()) {
        let data = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(token_error)?)
            .map_err(|_| token_error())?;
        let token: Value = serde_json::from_slice(&data).map_err(|_| token_error())?;
        if token["scope"] != scope {
            return Err(token_error());
        }
        before = token["before"]
            .as_i64()
            .filter(|n| *n > 0)
            .ok_or_else(token_error)?;
    }
    let mut out = Vec::new();
    let mut next = None;
    let mut more = false;
    if category.is_none() {
        let cutoff = (now() - 90. * 86400.).max(start.unwrap_or(f64::MIN));
        let mut stmt=db.prepare("SELECT sequence,time,document FROM cloudtrail_events WHERE account=?1 AND region=?2 AND sequence<?3 AND time>=?4 AND time<=?5 ORDER BY sequence DESC")?;
        for row in stmt.query_map(
            params![
                ctx.account,
                ctx.region,
                before,
                cutoff,
                end.unwrap_or(f64::MAX)
            ],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, f64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )? {
            let (seq, time, raw) = row?;
            let e: Value = serde_json::from_str(&raw)?;
            if let Some(a) = attribute {
                let field = match a["AttributeKey"].as_str().unwrap_or_default() {
                    "EventId" => &e["eventID"],
                    "EventName" => &e["eventName"],
                    "ReadOnly" => &e["readOnly"],
                    "Username" => &e["userIdentity"]["userName"],
                    "EventSource" => &e["eventSource"],
                    "AccessKeyId" => &e["userIdentity"]["accessKeyId"],
                    _ => &Value::Null,
                };
                let value = match field {
                    Value::String(s) => s.clone(),
                    Value::Bool(b) => b.to_string(),
                    _ => continue,
                };
                if a["AttributeValue"] != value {
                    continue;
                }
            }
            if out.len() == max {
                more = true;
                break;
            }
            next = Some(seq);
            out.push(json!({"EventId":e["eventID"],"EventName":e["eventName"],"ReadOnly":e["readOnly"].as_bool().unwrap_or(false).to_string(),"AccessKeyId":e["userIdentity"]["accessKeyId"].as_str().unwrap_or_default(),"EventTime":time,"EventSource":e["eventSource"],"Username":e["userIdentity"]["userName"].as_str().unwrap_or_default(),"Resources":[],"CloudTrailEvent":raw}));
        }
    }
    let mut result = json!({"Events":out});
    if more && let Some(before) = next {
        result["NextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"before":before}).to_string()));
    }
    Ok(result)
}

fn timestamp(value: &Value) -> Result<f64, Error> {
    let invalid = || {
        Error::new(
            "SerializationException",
            "Expected an epoch timestamp within the supported range",
        )
    };
    let millis = value.as_f64().ok_or_else(invalid)? * 1000.;
    if !millis.is_finite() || millis < i64::MIN as f64 || millis >= -(i64::MIN as f64) {
        return Err(invalid());
    }
    Ok((millis + 0.5).floor() / 1000.)
}
