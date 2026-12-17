//! Persist configuration only; no utilization collection, notifications or automatic increases.
use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    standard_vcpus: u32,
) -> Result<Value, Error> {
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM servicequotas_auto_management WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    if action == "GetAutoManagementConfiguration" {
        return saved
            .map(|v| serde_json::from_str(&v).map_err(Error::from))
            .unwrap_or_else(|| Ok(json!({"OptInStatus":"DISABLED"})));
    }
    if action == "StopAutoManagement" {
        db.execute(
            "DELETE FROM servicequotas_auto_management WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
        )?;
        return Ok(json!({}));
    }
    let mut document = if action == "StartAutoManagement" {
        if input["OptInLevel"] != "ACCOUNT" {
            return Err(invalid("OptInLevel must be ACCOUNT"));
        }
        if input.get("OptInType").is_none() {
            return Err(invalid("OptInType is required"));
        }
        json!({"OptInLevel":"ACCOUNT","OptInStatus":"ENABLED","ExclusionList":{}})
    } else {
        serde_json::from_str(&saved.ok_or_else(|| {
            Error::new(
                "NoSuchResourceException",
                "Automatic Management is not enabled",
            )
        })?)?
    };
    if let Some(mode) = input.get("OptInType") {
        if mode != "NotifyOnly" && mode != "NotifyAndAdjust" {
            return Err(invalid("OptInType must be NotifyOnly or NotifyAndAdjust"));
        }
        document["OptInType"] = mode.clone();
    }
    if let Some(arn) = input.get("NotificationArn") {
        let value = arn
            .as_str()
            .ok_or_else(|| invalid("NotificationArn must be a string"))?;
        let parts: Vec<_> = value.splitn(6, ':').collect();
        if value.len() > 1011
            || parts.len() != 6
            || parts[0] != "arn"
            || !(parts[1] == "aws" || parts[1].starts_with("aws-"))
            || parts[2] != "notifications"
            || parts[4].len() != 12
            || !parts[4].bytes().all(|v| v.is_ascii_digit())
            || parts[5].is_empty()
        {
            return Err(invalid("NotificationArn must be a User Notifications ARN"));
        }
        document["NotificationArn"] = arn.clone();
    }
    if let Some(exclusions) = input.get("ExclusionList") {
        let exclusions = exclusions
            .as_object()
            .ok_or_else(|| invalid("ExclusionList must be a map"))?;
        let mut output = serde_json::Map::new();
        for (service, codes) in exclusions {
            if !valid_exclusion(service) {
                return Err(invalid("Invalid excluded service"));
            }
            if !SERVICES.iter().any(|(code, _)| code == service) {
                return Err(Error::new(
                    "NoSuchResourceException",
                    "Excluded service does not exist",
                ));
            }
            let codes = codes
                .as_array()
                .ok_or_else(|| invalid("Excluded quotas must be a list"))?;
            let quotas = catalog(ctx, service, false, standard_vcpus);
            let mut entries = Vec::new();
            for code in codes {
                let code = code
                    .as_str()
                    .filter(|v| valid_exclusion(v))
                    .ok_or_else(|| invalid("Invalid excluded quota"))?;
                let quota = quotas
                    .iter()
                    .find(|v| v["QuotaCode"] == code)
                    .ok_or_else(missing_quota)?;
                entries.push(json!({"QuotaCode":code,"QuotaName":quota["QuotaName"]}));
            }
            output.insert(service.clone(), json!(entries));
        }
        document["ExclusionList"] = Value::Object(output);
    }
    db.execute("INSERT INTO servicequotas_auto_management(account,region,document) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET document=excluded.document",
        params![ctx.account, ctx.region, document.to_string()])?;
    Ok(json!({}))
}

fn valid_exclusion(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b"-_ /".contains(&v))
}
