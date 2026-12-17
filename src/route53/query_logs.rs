use super::*;

fn missing(code: &str) -> Error {
    let mut error = Error::new(code, "Resource does not exist");
    error.status = StatusCode::NOT_FOUND;
    error
}

fn config(row: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    Ok(
        json!({"Id": row.get::<_,String>(0)?, "HostedZoneId": row.get::<_,String>(1)?, "CloudWatchLogsLogGroupArn": row.get::<_,String>(2)?}),
    )
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    parts: &[&str],
    query: &Value,
    input: &Value,
) -> Result<(StatusCode, &'static str, Value), Error> {
    match (method.as_str(), parts) {
        ("POST", [_]) => {
            let zone = id(required(input, "HostedZoneId")?);
            if load(db, ctx, zone)?.0["Config"]["PrivateZone"] == true {
                return Err(invalid("Query logging requires a public hosted zone"));
            }
            let arn = required(input, "CloudWatchLogsLogGroupArn")?;
            let prefix = format!(
                "arn:{}:logs:us-east-1:{}:log-group:",
                ctx.partition(),
                ctx.account
            );
            let name = arn
                .strip_prefix(&prefix)
                .map(|s| s.strip_suffix(":*").unwrap_or(s))
                .filter(|s| !s.is_empty() && !s.contains(':'))
                .ok_or_else(|| {
                    invalid("Expected a CloudWatch Logs group in us-east-1 in this account")
                })?;
            check_group(db, ctx, name)?;
            let key = uuid::Uuid::new_v4().to_string();
            if db.execute(
                "INSERT INTO route53_query_logs VALUES(?1,?2,?3,?4) ON CONFLICT(zone) DO NOTHING",
                params![zone, ctx.account, key, arn],
            )? == 0
            {
                let mut error = Error::new(
                    "QueryLoggingConfigAlreadyExists",
                    "Hosted zone already has a query logging configuration",
                );
                error.status = StatusCode::CONFLICT;
                return Err(error);
            }
            Ok((
                StatusCode::CREATED,
                "CreateQueryLoggingConfig",
                json!({"QueryLoggingConfig":{"HostedZoneId":zone,"Id":key,"CloudWatchLogsLogGroupArn":arn}}),
            ))
        }
        ("GET", [_, key]) => {
            let row = db
                .query_row(
                    "SELECT id,zone,arn FROM route53_query_logs WHERE account=?1 AND id=?2",
                    params![ctx.account, key],
                    config,
                )
                .optional()?
                .ok_or_else(|| missing("NoSuchQueryLoggingConfig"))?;
            Ok((
                StatusCode::OK,
                "GetQueryLoggingConfig",
                json!({"QueryLoggingConfig":row}),
            ))
        }
        ("DELETE", [_, key]) => {
            if db.execute(
                "DELETE FROM route53_query_logs WHERE account=?1 AND id=?2",
                params![ctx.account, key],
            )? == 0
            {
                return Err(missing("NoSuchQueryLoggingConfig"));
            }
            Ok((StatusCode::OK, "DeleteQueryLoggingConfig", json!({})))
        }
        ("GET", [_]) => {
            let zone = query["hostedzoneid"].as_str().map(id);
            if let Some(zone) = zone {
                load(db, ctx, zone)?;
            }
            let max = integer(query, "maxresults", 100, 100)?;
            if max == 0 {
                return Err(invalid("MaxResults must be positive"));
            }
            let token = text(query, "nexttoken");
            if query.get("nexttoken").is_some() && (zone.is_some() || !db.query_row("SELECT EXISTS(SELECT 1 FROM route53_query_logs WHERE account=?1 AND id=?2)",params![ctx.account,token],|r|r.get::<_,bool>(0))?) {
                return Err(Error::new("InvalidPaginationToken","Invalid NextToken"));
            }
            let mut stmt=db.prepare("SELECT id,zone,arn FROM route53_query_logs WHERE account=?1 AND id>?2 AND (?3 IS NULL OR zone=?3) ORDER BY id LIMIT ?4")?;
            let mut rows = stmt
                .query_map(params![ctx.account, token, zone, max as i64 + 1], config)?
                .collect::<Result<Vec<_>, _>>()?;
            let mut result = json!({});
            if rows.len() > max as usize {
                rows.pop();
                result["NextToken"] = rows.last().unwrap()["Id"].clone();
            }
            result["QueryLoggingConfigs"] = Value::Array(rows);
            Ok((StatusCode::OK, "ListQueryLoggingConfigs", result))
        }
        _ => Err(invalid("Invalid query logging request")),
    }
}

#[cfg(not(feature = "logs"))]
fn check_group(_: &Connection, _: &Context, _: &str) -> Result<(), Error> {
    Err(Error::unsupported(
        "Query logging requires local CloudWatch Logs",
    ))
}

#[cfg(feature = "logs")]
fn check_group(db: &Connection, ctx: &Context, name: &str) -> Result<(), Error> {
    if !db.query_row("SELECT EXISTS(SELECT 1 FROM logs_groups WHERE account=?1 AND region='us-east-1' AND name=?2)",params![ctx.account,name],|r|r.get::<_,bool>(0))?{
        return Err(missing("NoSuchCloudWatchLogsLogGroup"));
    }
    Ok(())
}

#[cfg(feature = "logs")]
pub(super) fn record(
    db: &Connection,
    account: &str,
    zone: &str,
    query: &hickory_proto::op::Query,
    code: hickory_proto::op::ResponseCode,
    tcp: bool,
    subnet: Option<ipnet::IpNet>,
) -> Result<(), Error> {
    let Some(arn) = db
        .prepare_cached("SELECT arn FROM route53_query_logs WHERE zone=?1 AND account=?2")?
        .query_row(params![zone, account], |r| r.get::<_, String>(0))
        .optional()?
    else {
        return Ok(());
    };
    let group = arn.trim_end_matches(":*").rsplit(':').next().unwrap();
    let ctx = Context {
        account: account.to_owned(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let stream = format!("{zone}/LOC1");
    if !db.query_row("SELECT EXISTS(SELECT 1 FROM logs_streams s JOIN logs_groups g ON g.id=s.group_id WHERE g.account=?1 AND g.region='us-east-1' AND g.name=?2 AND s.name=?3)",params![account,group,stream],|r|r.get::<_,bool>(0))? {
        crate::logs::dispatch(db,&ctx,"CreateLogStream",&json!({"logGroupName":group,"logStreamName":stream}))?;
    }
    let now = chrono::Utc::now();
    let message = format!(
        "1.0 {} {zone} {} {} {} {} LOC1 127.0.0.1 {}",
        now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        query.name.to_ascii().trim_end_matches('.'),
        query.query_type,
        format!("{code:?}").to_ascii_uppercase(),
        if tcp { "TCP" } else { "UDP" },
        subnet.map_or_else(|| "-".to_owned(), |net| net.to_string())
    );
    crate::logs::dispatch(
        db,
        &ctx,
        "PutLogEvents",
        &json!({"logGroupName":group,"logStreamName":stream,"logEvents":[{"timestamp":now.timestamp_millis(),"message":message}]}),
    )?;
    Ok(())
}
