//! SMS account settings and local sandbox lifecycle. No SMS is sent: the local
//! confirmation OTP is always 000000, valid for 15 minutes after creation/resend.
//! Delivery, spend enforcement, reports and delivery logs are not implemented.
use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CheckIfPhoneNumberIsOptedOut"
            | "OptInPhoneNumber"
            | "ListPhoneNumbersOptedOut"
            | "ListOriginationNumbers"
            | "GetSMSAttributes"
            | "SetSMSAttributes"
            | "GetSMSSandboxAccountStatus"
            | "CreateSMSSandboxPhoneNumber"
            | "VerifySMSSandboxPhoneNumber"
            | "DeleteSMSSandboxPhoneNumber"
            | "ListSMSSandboxPhoneNumbers"
    )
}
fn phone(input: &Value) -> Result<&str, Error> {
    let phone = required(input, "PhoneNumber")?;
    let valid = if let Some(digits) = phone.strip_prefix('+') {
        (8..=19).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
    } else {
        phone.len() <= 9 && phone.bytes().all(|b| b.is_ascii_digit())
    };
    if !valid {
        return Err(invalid(
            "PhoneNumber must match the SNS sandbox phone-number format",
        ));
    }
    Ok(phone)
}
fn attribute(ctx: &Context, key: &str, value: &str) -> Result<(), Error> {
    let valid = match key {
        "MonthlySpendLimit" => value
            .parse::<f64>()
            .is_ok_and(|v| v.is_finite() && v >= 0.0),
        "DeliveryStatusSuccessSamplingRate" => {
            !value.is_empty()
                && value.bytes().all(|b| b.is_ascii_digit())
                && value.parse::<u32>().is_ok_and(|v| v <= 100)
        }
        "DefaultSMSType" => matches!(value, "Promotional" | "Transactional"),
        "DefaultSenderID" => {
            (1..=11).contains(&value.len())
                && value.bytes().all(|b| b.is_ascii_alphanumeric())
                && value.bytes().any(|b| b.is_ascii_alphabetic())
        }
        "DeliveryStatusIAMRole" => value
            .strip_prefix(&format!(
                "arn:{}:iam::{}:role/",
                ctx.partition(),
                ctx.account
            ))
            .is_some_and(|name| {
                !name.is_empty()
                    && name.len() <= 512
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_+=,.@/-".contains(&b))
            }),
        "UsageReportS3Bucket" => {
            (3..=63).contains(&value.len())
                && value
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b".-".contains(&b))
                && value.as_bytes()[0].is_ascii_alphanumeric()
                && value.as_bytes()[value.len() - 1].is_ascii_alphanumeric()
                && !value.contains("..")
        }
        _ => false,
    };
    if !valid {
        return Err(invalid(format!("Invalid SMS attribute {key}")));
    }
    Ok(())
}
fn missing() -> Error {
    let mut error = Error::new(
        "ResourceNotFoundException",
        "Sandbox phone number does not exist",
    );
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetSMSSandboxAccountStatus" {
        return Ok(json!({"IsInSandbox":true}));
    }
    if matches!(action, "GetSMSAttributes" | "SetSMSAttributes") {
        let raw:Option<String>=db.query_row("SELECT document FROM sns_sms_attributes WHERE partition=?1 AND account=?2 AND region=?3",params![ctx.partition(),ctx.account,ctx.region],|r|r.get(0)).optional()?;
        let mut attributes:Value=raw.map(|s|serde_json::from_str(&s)).transpose()?.unwrap_or_else(||json!({"MonthlySpendLimit":"1","DefaultSMSType":"Promotional","DeliveryStatusSuccessSamplingRate":"0"}));
        if action == "GetSMSAttributes" {
            let requested = list(input, "attributes.member.")?;
            if !requested.is_empty() {
                attributes
                    .as_object_mut()
                    .expect("attributes")
                    .retain(|key, _| requested.contains(key));
            }
            return Ok(json!({"attributes":attributes}));
        }
        let changes = map(input, "attributes.entry.", "key", "value")?;
        if changes.is_empty() {
            return Err(invalid("attributes must not be empty"));
        }
        for (key, value) in changes {
            attribute(ctx, &key, &value)?;
            attributes[key] = json!(value);
        }
        db.execute("INSERT INTO sns_sms_attributes(partition,account,region,document) VALUES(?1,?2,?3,?4) ON CONFLICT(partition,account,region) DO UPDATE SET document=excluded.document",params![ctx.partition(),ctx.account,ctx.region,attributes.to_string()])?;
        return Ok(json!({}));
    }
    // STOP replies and carrier-provisioned numbers are external inputs, independent of sandbox destinations.
    if matches!(action, "CheckIfPhoneNumberIsOptedOut" | "OptInPhoneNumber") {
        let number = required(input, "phoneNumber")?;
        if !number.strip_prefix('+').is_some_and(|digits| {
            (1..=15).contains(&digits.len())
                && !digits.starts_with('0')
                && digits.bytes().all(|b| b.is_ascii_digit())
        }) {
            return Err(invalid("phoneNumber must be in E.164 format"));
        }
        let state: Option<(bool, Option<i64>)> = db.query_row(
            "SELECT opted_out,last_opt_in FROM sns_sms_opt_outs WHERE partition=?1 AND account=?2 AND region=?3 AND phone=?4",
            params![ctx.partition(),ctx.account,ctx.region,number], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if action == "CheckIfPhoneNumberIsOptedOut" {
            return Ok(json!({"isOptedOut":state.is_some_and(|(out,_)|out)}));
        }
        let now = chrono::Utc::now().timestamp();
        if state.is_some_and(|(_, last)| last.is_some_and(|t| t > now - 30 * 86400)) {
            return Err(invalid(
                "A phone number can only be opted in once every 30 days",
            ));
        }
        if !matches!(state, Some((true, _))) {
            return Err(invalid("Phone number is not opted out"));
        }
        db.execute("UPDATE sns_sms_opt_outs SET opted_out=0,last_opt_in=?5 WHERE partition=?1 AND account=?2 AND region=?3 AND phone=?4",
            params![ctx.partition(),ctx.account,ctx.region,number,now])?;
        return Ok(json!({}));
    }
    if matches!(
        action,
        "ListSMSSandboxPhoneNumbers" | "ListOriginationNumbers" | "ListPhoneNumbersOptedOut"
    ) {
        let opted = action == "ListPhoneNumbersOptedOut";
        let (token_key, numbers_key) = if opted {
            ("nextToken", "phoneNumbers")
        } else {
            ("NextToken", "PhoneNumbers")
        };
        let max = if action == "ListOriginationNumbers" {
            30
        } else {
            100
        };
        let limit = if opted {
            100
        } else {
            input
                .get("MaxResults")
                .map(|v| {
                    v.as_str()
                        .and_then(|s| s.parse::<usize>().ok())
                        .filter(|n| (1..=max).contains(n))
                        .ok_or_else(|| invalid(format!("MaxResults must be between 1 and {max}")))
                })
                .transpose()?
                .unwrap_or(max)
        };
        let binding = json!([ctx.partition(), ctx.account, ctx.region, action]);
        let after = if let Some(token) = input.get(token_key) {
            let raw = STANDARD
                .decode(token.as_str().ok_or_else(|| invalid("Invalid NextToken"))?)
                .map_err(|_| invalid("Invalid NextToken"))?;
            let token: Value =
                serde_json::from_slice(&raw).map_err(|_| invalid("Invalid NextToken"))?;
            if token["Binding"] != binding {
                return Err(invalid("NextToken belongs to another request"));
            }
            required(&token, "After")?.to_owned()
        } else {
            String::new()
        };
        let mut statement = db.prepare(match action {
            "ListOriginationNumbers" => "SELECT phone,document FROM sns_sms_origination_numbers WHERE partition=?1 AND account=?2 AND region=?3 AND phone>?4 ORDER BY phone LIMIT ?5",
            "ListPhoneNumbersOptedOut" => "SELECT phone FROM sns_sms_opt_outs WHERE partition=?1 AND account=?2 AND region=?3 AND opted_out=1 AND phone>?4 ORDER BY phone LIMIT ?5",
            _ => "SELECT phone,status FROM sns_sms_sandbox_numbers WHERE partition=?1 AND account=?2 AND region=?3 AND phone>?4 ORDER BY phone LIMIT ?5",
        })?;
        let mut entries = statement.query(params![
            ctx.partition(),
            ctx.account,
            ctx.region,
            after,
            limit as i64 + 1
        ])?;
        let mut rows = Vec::new();
        while let Some(row) = entries.next()? {
            let number: String = row.get(0)?;
            rows.push(match action {
                "ListOriginationNumbers" => {
                    let mut info: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
                    info["PhoneNumber"] = json!(number);
                    info
                }
                "ListPhoneNumbersOptedOut" => json!(number),
                _ => json!({"PhoneNumber":number,"Status":row.get::<_,String>(1)?}),
            });
        }
        let more = rows.len() > limit;
        rows.truncate(limit);
        let mut result = json!({(numbers_key):rows});
        if more {
            result[token_key] = json!(STANDARD.encode(serde_json::to_vec(
                &json!({"Binding":binding,"After":if opted { &rows[limit-1] } else { &rows[limit-1]["PhoneNumber"] }})
            )?));
        }
        return Ok(result);
    }
    let phone = phone(input)?;
    let now = chrono::Utc::now().timestamp();
    let existing:Option<(String,i64,i64)>=db.query_row("SELECT status,created,otp_created FROM sns_sms_sandbox_numbers WHERE partition=?1 AND account=?2 AND region=?3 AND phone=?4",params![ctx.partition(),ctx.account,ctx.region,phone],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    match action {
        "CreateSMSSandboxPhoneNumber" => {
            if let Some(language) = input.get("LanguageCode") {
                if !language.as_str().is_some_and(|s| {
                    [
                        "en-US", "en-GB", "es-419", "es-ES", "de-DE", "fr-CA", "fr-FR", "it-IT",
                        "ja-JP", "pt-BR", "kr-KR", "zh-CN", "zh-TW",
                    ]
                    .contains(&s)
                }) {
                    return Err(invalid("Invalid LanguageCode"));
                }
            }
            if existing
                .as_ref()
                .is_some_and(|(status, _, _)| status == "Verified")
            {
                return Ok(json!({}));
            }
            if existing.is_none() {
                let count:i64=db.query_row("SELECT COUNT(*) FROM sns_sms_sandbox_numbers WHERE partition=?1 AND account=?2 AND region=?3",params![ctx.partition(),ctx.account,ctx.region],|r|r.get(0))?;
                if count >= 10 {
                    return Err(Error::new(
                        "UserErrorException",
                        "SMS sandbox supports at most 10 phone numbers",
                    ));
                }
            }
            db.execute("INSERT INTO sns_sms_sandbox_numbers(partition,account,region,phone,status,created,otp_created) VALUES(?1,?2,?3,?4,'Pending',?5,?5) ON CONFLICT(partition,account,region,phone) DO UPDATE SET otp_created=excluded.otp_created",params![ctx.partition(),ctx.account,ctx.region,phone,now])?;
        }
        "VerifySMSSandboxPhoneNumber" => {
            let otp = required(input, "OneTimePassword")?;
            if !(5..=8).contains(&otp.len()) || !otp.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("OneTimePassword must be 5 to 8 digits"));
            }
            let (status, _, sent) = existing.ok_or_else(missing)?;
            if status == "Verified" {
                return Ok(json!({}));
            }
            if otp != "000000" || now - sent >= 900 {
                return Err(Error::new(
                    "VerificationException",
                    "Invalid or expired local OTP; use 000000 within 15 minutes of CreateSMSSandboxPhoneNumber (no SMS is sent)",
                ));
            }
            db.execute("UPDATE sns_sms_sandbox_numbers SET status='Verified',created=?5 WHERE partition=?1 AND account=?2 AND region=?3 AND phone=?4",params![ctx.partition(),ctx.account,ctx.region,phone,now])?;
        }
        "DeleteSMSSandboxPhoneNumber" => {
            let (_, created, sent) = existing.ok_or_else(missing)?;
            if now - created.max(sent) < 86400 {
                return Err(Error::new(
                    "UserErrorException",
                    "Wait 24 hours after verification or the last OTP request before deleting",
                ));
            }
            db.execute("DELETE FROM sns_sms_sandbox_numbers WHERE partition=?1 AND account=?2 AND region=?3 AND phone=?4",params![ctx.partition(),ctx.account,ctx.region,phone])?;
        }
        _ => return Err(Error::unsupported(action)),
    }
    Ok(json!({}))
}
