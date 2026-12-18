use super::*;

pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetAccountConfiguration" {
        let days: i64 = db
            .query_row(
                "SELECT days FROM acm_expiry_settings WHERE account=?1 AND region=?2",
                params![ctx.account, ctx.region],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(45);
        return Ok(json!({"ExpiryEvents":{"DaysBeforeExpiry":days}}));
    }
    let token = required(input, "IdempotencyToken")?;
    if token.len() > 32
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(invalid("Invalid IdempotencyToken"));
    }
    if input.get("ExpiryEvents").is_some_and(|v| !v.is_object()) {
        return Err(invalid("Expected ExpiryEvents object"));
    }
    let days = input["ExpiryEvents"]
        .get("DaysBeforeExpiry")
        .map(|v| {
            v.as_i64()
                .filter(|n| (1..=i32::MAX as i64).contains(n))
                .ok_or_else(|| invalid("DaysBeforeExpiry must be a positive integer"))
        })
        .transpose()?;
    let clock = now();
    db.execute("DELETE FROM acm_expiry_requests WHERE expires<=?1", [clock])?;
    if db.execute(
        "INSERT OR IGNORE INTO acm_expiry_requests VALUES(?1,?2,?3,?4,?5)",
        params![ctx.account, ctx.region, token, days, clock + 3600],
    )? == 0
    {
        let previous: Option<i64> = db.query_row(
            "SELECT days FROM acm_expiry_requests WHERE account=?1 AND region=?2 AND token=?3",
            params![ctx.account, ctx.region, token],
            |r| r.get(0),
        )?;
        if previous != days {
            return Err(Error::new(
                "ConflictException",
                "Idempotency token already used with different settings",
            ));
        }
        return Ok(json!({}));
    }
    if let Some(days) = days {
        db.execute("INSERT INTO acm_expiry_settings VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET days=excluded.days",params![ctx.account,ctx.region,days])?;
        db.execute(
            "UPDATE acm_expiry_schedule SET due=0 WHERE account=?1 AND region=?2 AND due<>?3",
            params![ctx.account, ctx.region, i64::MAX],
        )?;
    }
    Ok(json!({}))
}

// EventBridge commits routing and the notification checkpoint in one transaction.
#[cfg(feature = "eventbridge")]
pub(crate) fn tick(db: &Connection, clock: i64) -> Result<(), Error> {
    const DAY: i64 = 86400;
    let mut stmt = db.prepare_cached(
        "SELECT s.account,s.region,s.arn,s.last_day,c.document,a.days
       FROM acm_expiry_schedule s JOIN acm_certificates c USING(account,region,arn)
       LEFT JOIN acm_expiry_settings a USING(account,region)
       WHERE s.due<=?1 ORDER BY s.due LIMIT 100",
    )?;
    let rows = stmt
        .query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<i64>>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, region, arn, last, raw, days) in rows {
        let cert: Value = serde_json::from_str(&raw)?;
        let Some(end) = cert["NotAfter"].as_i64() else {
            continue;
        };
        let start = cert["NotBefore"].as_i64().unwrap_or(end);
        let imported = cert["Type"] == "IMPORTED";
        let threshold = end
            - days.unwrap_or(if cert["Type"] == "AMAZON_ISSUED" {
                30
            } else {
                45
            }) * DAY;
        let expired = clock >= end;
        let day = clock / DAY;
        let due = if expired || cert["Status"] != "ISSUED" {
            i64::MAX
        } else if clock < threshold {
            threshold
        } else {
            ((day + 1) * DAY).min(end)
        };
        let send = cert["Status"] == "ISSUED"
            && if expired {
                !imported
            } else {
                clock >= threshold && last != Some(day)
            };
        if send {
            let ctx = Context {
                account: account.clone(),
                region: region.clone(),
                access_key: String::new(),
                identity: None,
                endpoint: String::new(),
            };
            let mut detail = json!({"CommonName":cert["DomainName"],"FirstSubjectAlternativeName":cert["SubjectAlternativeNames"][0],
                "ValidityInDays":(end-start)/DAY,"CertificateKeyPairOrigin":if imported{"CUSTOMER_PROVIDED"}else{"AWS_MANAGED"}});
            if expired {
                detail["CertificateType"] = cert["Type"].clone()
            } else {
                detail["DaysToExpiry"] = json!((end - clock + DAY - 1) / DAY)
            }
            let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"source":"aws.acm",
                "detail-type":if expired{"ACM Certificate Expired"}else{"ACM Certificate Approaching Expiration"},
                "account":ctx.account,"region":ctx.region,"resources":[arn],"detail":detail,
                "time":chrono::DateTime::from_timestamp(clock,0).unwrap().to_rfc3339_opts(chrono::SecondsFormat::Secs,true)});
            crate::eventbridge::default_bus(db, &ctx)?;
            crate::eventbridge::route(db, &ctx, "default", &event, false, 0)?;
        }
        db.execute(
            "UPDATE acm_expiry_schedule SET due=?2,last_day=?3 WHERE arn=?1 AND account=?4 AND region=?5",
            params![arn, due, if send { Some(day) } else { last }, account, region],
        )?;
    }
    Ok(())
}
