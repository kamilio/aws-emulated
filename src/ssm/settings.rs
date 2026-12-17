use super::*;

const TIER: &str = "/ssm/parameter-store/default-parameter-tier";
const THROUGHPUT: &str = "/ssm/parameter-store/high-throughput-enabled";

fn saved(db: &Connection, ctx: &Context, id: &str) -> Result<Option<Value>, Error> {
    let row: Option<String> = db
        .query_row(
            "SELECT document FROM ssm_settings WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(row.map(|doc| serde_json::from_str(&doc)).transpose()?)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = format!(
        "arn:{}:ssm:{}:{}:servicesetting",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let requested = required(input, "SettingId")?;
    let id = requested.strip_prefix(&arn).unwrap_or(requested);
    let default = match id {
        TIER => "Standard",
        THROUGHPUT => "false",
        _ => {
            return Err(Error::new(
                "ServiceSettingNotFound",
                "Unknown service setting",
            ))
        }
    };
    let mut setting = json!({"SettingId":id,"SettingValue":default,"ARN":format!("{arn}{id}"),"Status":"Default"});
    match action {
        "GetServiceSetting" => setting = saved(db, ctx, id)?.unwrap_or(setting),
        "ResetServiceSetting" => {
            db.execute(
                "DELETE FROM ssm_settings WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )?;
        }
        _ => {
            let value = required(input, "SettingValue")?;
            if !matches!(
                (id, value),
                (TIER, "Advanced" | "Standard" | "Intelligent-Tiering")
                    | (THROUGHPUT, "true" | "false")
            ) {
                return Err(invalid("Invalid parameter store setting value"));
            }
            setting["SettingValue"] = json!(value);
            setting["Status"] = json!("Customized");
            setting["LastModifiedDate"] = json!(std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system clock")
                .as_secs_f64());
            setting["LastModifiedUser"] = ctx
                .identity
                .as_ref()
                .map(|i| i["Arn"].clone())
                .unwrap_or_else(|| {
                    json!(format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account))
                });
            db.execute("INSERT INTO ssm_settings VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document",
                params![ctx.account,ctx.region,id,setting.to_string()])?;
            return Ok(json!({}));
        }
    }
    Ok(json!({"ServiceSetting":setting}))
}

pub(super) fn tier(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    old: Option<&Value>,
    size: usize,
) -> Result<&'static str, Error> {
    let setting;
    let requested = if input.get("Tier").is_some() {
        required(input, "Tier")?
    } else if let Some(old) = old {
        required(old, "Tier")?
    } else {
        setting = saved(db, ctx, TIER)?;
        setting
            .as_ref()
            .and_then(|s| s["SettingValue"].as_str())
            .unwrap_or("Standard")
    };
    let advanced = old.is_some_and(|p| p["Tier"] == "Advanced");
    let full = |tier: &str, limit: i64| -> Result<bool, Error> {
        Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM ssm_parameters WHERE account=?1 AND region=?2 AND json_extract(document,'$.Tier')=?3 LIMIT 1 OFFSET ?4)",
            params![ctx.account,ctx.region,tier,limit-1], |r| r.get(0))?)
    };
    let selected = match requested {
        "Standard" if advanced => return Err(invalid("Advanced parameters cannot be downgraded")),
        "Advanced" => "Advanced",
        "Intelligent-Tiering" if advanced || size > 4096 => "Advanced",
        "Standard" | "Intelligent-Tiering" => {
            if old.is_none() && full("Standard", 10000)? {
                if requested == "Standard" {
                    return Err(Error::new(
                        "ParameterLimitExceeded",
                        "Standard parameter limit reached",
                    ));
                }
                "Advanced"
            } else {
                "Standard"
            }
        }
        _ => return Err(invalid("Invalid parameter tier")),
    };
    if size > 8192 || (selected == "Standard" && size > 4096) {
        return Err(Error::new(
            "ParameterLimitExceeded",
            "Parameter exceeds the tier's value size limit",
        ));
    }
    if selected == "Advanced" && !advanced && full("Advanced", 100000)? {
        return Err(Error::new(
            "ParameterLimitExceeded",
            "Advanced parameter limit reached",
        ));
    }
    Ok(selected)
}
