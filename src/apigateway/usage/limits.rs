use super::*;
use chrono::{Datelike, Duration, NaiveDate, Utc};

fn denied(code: &str, status: StatusCode, message: &str) -> Error {
    let mut e = Error::new(code, message);
    e.status = status;
    e
}
fn forbidden() -> Error {
    denied("ForbiddenException", StatusCode::FORBIDDEN, "Forbidden")
}
fn period(day: NaiveDate, quota: &Value) -> NaiveDate {
    match quota["period"].as_str() {
        Some("WEEK") => day - Duration::days(day.weekday().num_days_from_sunday() as i64),
        Some("MONTH") => day.with_day(1).expect("first day"),
        _ => day,
    }
}
fn remaining(
    db: &Connection,
    ctx: &Context,
    plan: &Value,
    key: &str,
    day: NaiveDate,
) -> Result<i64, Error> {
    let quota = &plan["quota"];
    if quota.is_null() {
        return Ok(0);
    }
    let pid = required(plan, "id")?;
    let start = period(day, quota);
    let (used,credit):(i64,i64)=db.query_row("SELECT coalesce(sum(used),0),coalesce(sum(credit),0) FROM rest_gateway_usage WHERE plan=?1 AND key=?2 AND day>=?3 AND day<=?4 AND account=?5 AND region=?6",params![pid,key,start.to_string(),day.to_string(),ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let created: String = db.query_row(
        "SELECT created_day FROM rest_gateway_usage_resources WHERE id=?1 AND account=?2 AND region=?3",
        params![pid,ctx.account,ctx.region],
        |r| r.get(0),
    )?;
    let created = NaiveDate::parse_from_str(&created, "%Y-%m-%d")
        .map_err(|_| Error::internal("Invalid plan creation date"))?;
    let offset = if period(created, quota) == start {
        quota["offset"].as_i64().unwrap_or(0)
    } else {
        0
    };
    Ok(quota["limit"]
        .as_i64()
        .unwrap_or(0)
        .saturating_sub(offset)
        .saturating_add(credit)
        .saturating_sub(used))
}
pub(in crate::apigateway) fn admit(
    store: &Store,
    request: &super::super::runtime::Request<'_>,
    defined: &Value,
    source: &str,
) -> Result<Option<Value>, Error> {
    if defined["apiKeyRequired"] != true {
        return Ok(None);
    }
    let secret = if source == "AUTHORIZER" {
        request
            .authorization
            .as_ref()
            .and_then(|v| v["usageIdentifierKey"].as_str())
            .ok_or_else(forbidden)?
    } else {
        if request.headers.get_all("x-api-key").iter().count() != 1 {
            return Err(forbidden());
        }
        request
            .headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(forbidden)?
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let raw:Option<String>=tx.query_row("SELECT document FROM rest_gateway_usage_resources WHERE account=?1 AND region=?2 AND kind='apikeys' AND json_extract(document,'$.value')=?3",params![request.ctx.account,request.ctx.region,secret],|r|r.get(0)).optional()?;
    let key: Value = serde_json::from_str(&raw.ok_or_else(forbidden)?)?;
    if key["enabled"] != true {
        return Err(forbidden());
    }
    let kid = required(&key, "id")?;
    let stage = required(request.stage, "stageName")?;
    let mut selected = None;
    for plan in all(&tx, &request.ctx, "usageplans")? {
        if plan["apiStages"]
            .as_array()
            .expect("stages")
            .iter()
            .any(|s| s["apiId"] == request.aid && s["stage"] == stage)
            && linked(&tx, &request.ctx, required(&plan, "id")?)?
                .iter()
                .any(|id| id == kid)
        {
            selected = Some(plan);
            break;
        }
    }
    if let Some(plan) = selected {
        let pid = required(&plan, "id")?;
        let now = Utc::now();
        let millis = now.timestamp_millis();
        let mut buckets = Vec::new();
        if let Some(settings) = plan.get("throttle") {
            buckets.push((String::new(), settings));
        }
        let api_stage = plan["apiStages"]
            .as_array()
            .expect("stages")
            .iter()
            .find(|s| s["apiId"] == request.aid && s["stage"] == stage)
            .expect("selected stage");
        // Prefer the actual verb, then the ANY method resource that received it.
        let path = required(request.node, "path")?;
        let actual = format!("{path}/{}", request.method);
        let any = format!("{path}/ANY");
        if let Some((route, settings)) = api_stage["throttle"]
            .get(&actual)
            .map(|v| (&actual, v))
            .or_else(|| api_stage["throttle"].get(&any).map(|v| (&any, v)))
        {
            buckets.push((format!("{}/{stage}/{route}", request.aid), settings));
        }
        let mut updates = Vec::new();
        for (scope, settings) in buckets {
            let burst = settings["burstLimit"].as_f64().unwrap_or(0.0);
            let rate = settings["rateLimit"].as_f64().unwrap_or(0.0);
            let saved:Option<(f64,i64)>=tx.query_row("SELECT tokens,updated FROM rest_gateway_throttle WHERE plan=?1 AND key=?2 AND scope=?3 AND account=?4 AND region=?5",params![pid,kid,scope,request.ctx.account,request.ctx.region],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let tokens = saved
                .map(|(tokens, at)| {
                    (tokens + millis.saturating_sub(at).max(0) as f64 * rate / 1000.0).min(burst)
                })
                .unwrap_or(burst);
            if tokens < 1.0 {
                return Err(denied(
                    "TooManyRequestsException",
                    StatusCode::TOO_MANY_REQUESTS,
                    "Too Many Requests",
                ));
            }
            updates.push((scope, tokens - 1.0));
        }
        if plan.get("quota").is_some()
            && remaining(&tx, &request.ctx, &plan, kid, now.date_naive())? <= 0
        {
            return Err(denied(
                "LimitExceededException",
                StatusCode::TOO_MANY_REQUESTS,
                "Limit Exceeded",
            ));
        }
        for (scope, tokens) in updates {
            tx.execute("INSERT INTO rest_gateway_throttle(plan,key,scope,tokens,updated,account,region) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,plan,key,scope) DO UPDATE SET tokens=excluded.tokens,updated=excluded.updated",params![pid,kid,scope,tokens,millis,request.ctx.account,request.ctx.region])?;
        }
        if plan.get("quota").is_some() {
            tx.execute("INSERT INTO rest_gateway_usage(plan,key,day,used,credit,account,region) VALUES(?1,?2,?3,1,0,?4,?5) ON CONFLICT(account,region,plan,key,day) DO UPDATE SET used=used+1",params![pid,kid,now.date_naive().to_string(),request.ctx.account,request.ctx.region])?;
        }
    } else if !key["stageKeys"]
        .as_array()
        .expect("stageKeys")
        .contains(&json!(format!("{}/{stage}", request.aid)))
    {
        return Err(forbidden());
    }
    tx.commit()?;
    Ok(Some(json!({"apiKey":secret,"apiKeyId":kid})))
}
fn date(text: &str) -> Result<NaiveDate, Error> {
    if text.len() != 10 {
        return Err(invalid("Dates must be YYYY-MM-DD"));
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| invalid("Invalid usage date"))
}
fn rows(
    db: &Connection,
    ctx: &Context,
    plan: &Value,
    key: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<Value, Error> {
    let mut result = Vec::new();
    let mut day = start;
    loop {
        let used = if plan.get("quota").is_some() {
            db.query_row(
                "SELECT used FROM rest_gateway_usage WHERE plan=?1 AND key=?2 AND day=?3 AND account=?4 AND region=?5",
                params![required(plan, "id")?, key, day.to_string(),ctx.account,ctx.region],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0)
        } else {
            0
        };
        result.push(json!([used, remaining(db, ctx, plan, key, day)?.max(0)]));
        if day == end {
            break;
        }
        day = day
            .succ_opt()
            .ok_or_else(|| invalid("Invalid date range"))?;
    }
    Ok(json!(result))
}
pub(super) fn report(
    db: &Connection,
    ctx: &Context,
    uri: &Uri,
    plan: &Value,
) -> Result<Value, Error> {
    let q = query(uri);
    let start = date(
        q.get("startDate")
            .ok_or_else(|| invalid("startDate is required"))?,
    )?;
    let end = date(
        q.get("endDate")
            .ok_or_else(|| invalid("endDate is required"))?,
    )?;
    if end < start || (end - start).num_days() > 366 {
        return Err(invalid("Usage report must cover at most 367 days"));
    }
    let pid = required(plan, "id")?;
    let mut keys = linked(db, ctx, pid)?;
    if let Some(key) = q.get("keyId") {
        association(db, ctx, pid, key)?;
        keys.retain(|k| k == key);
    }
    let paged = page(
        ctx,
        uri,
        keys.into_iter().map(|id| json!({"id":id})).collect(),
    )?;
    let mut result = json!({"usagePlanId":pid,"startDate":start.to_string(),"endDate":end.to_string(),"values":{}});
    if let Some(position) = paged.get("position") {
        result["position"] = position.clone();
    }
    for value in paged["item"].as_array().expect("page") {
        let key = required(value, "id")?;
        result["values"][key] = rows(db, ctx, plan, key, start, end)?;
    }
    Ok(result)
}
pub(super) fn update(
    db: &Connection,
    ctx: &Context,
    plan: &Value,
    key: &str,
    input: &Value,
) -> Result<Value, Error> {
    if plan.get("quota").is_none() {
        return Err(invalid("Usage plan has no quota"));
    }
    let ops = input["patchOperations"]
        .as_array()
        .ok_or_else(|| invalid("Invalid patchOperations"))?;
    if ops.is_empty() {
        return Err(invalid("No quota update"));
    }
    let today = Utc::now().date_naive();
    let pid = required(plan, "id")?;
    for op in ops {
        if op["op"] != "replace" || op["path"] != "/remaining" {
            return Err(invalid("Only replace /remaining is supported"));
        }
        let target = required(op, "value")?
            .parse::<i64>()
            .ok()
            .filter(|v| *v >= 0 && *v <= i32::MAX as i64)
            .ok_or_else(|| invalid("Invalid remaining quota"))?;
        let adjustment = target.saturating_sub(remaining(db, ctx, plan, key, today)?);
        db.execute("INSERT INTO rest_gateway_usage(plan,key,day,used,credit,account,region) VALUES(?1,?2,?3,0,?4,?5,?6) ON CONFLICT(account,region,plan,key,day) DO UPDATE SET credit=credit+excluded.credit",params![pid,key,today.to_string(),adjustment,ctx.account,ctx.region])?;
    }
    Ok(
        json!({"usagePlanId":pid,"startDate":today.to_string(),"endDate":today.to_string(),"values":{key:rows(db,ctx,plan,key,today,today)?}}),
    )
}
