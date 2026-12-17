//! Account settings and deletion checks against actual configuration reads.
use super::*;
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn settings(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM appconfig_account_settings WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    saved.map(|v|serde_json::from_str(&v).map_err(Into::into)).unwrap_or_else(||Ok(json!({"DeletionProtection":{"Enabled":false,"ProtectionPeriodInMinutes":60},"VendedMetrics":{"Enabled":false}})))
}
pub(super) fn http(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    input: &Value,
) -> Result<Response, Error> {
    let mut saved = settings(db, ctx)?;
    match method.as_str() {
        "GET" => {}
        "PATCH" => {
            for name in ["DeletionProtection", "VendedMetrics"] {
                if let Some(change) = input.get(name) {
                    if !change.is_object() {
                        return Err(invalid(format!("{name} must be an object")));
                    }
                    if let Some(enabled) = change.get("Enabled") {
                        let enabled = enabled
                            .as_bool()
                            .ok_or_else(|| invalid("Enabled must be boolean"))?;
                        if name == "VendedMetrics" && enabled {
                            return Err(Error::unsupported("AppConfig vended metrics publication"));
                        }
                        saved[name]["Enabled"] = json!(enabled);
                    }
                    if name == "DeletionProtection"
                        && let Some(period) = change.get("ProtectionPeriodInMinutes")
                    {
                        let period=period.as_u64().filter(|n|(15..=1440).contains(n)).ok_or_else(||invalid("ProtectionPeriodInMinutes must be an integer between 15 and 1440"))?;
                        saved[name]["ProtectionPeriodInMinutes"] = json!(period);
                    }
                }
            }
            db.execute("INSERT INTO appconfig_account_settings(account,region,document) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,saved.to_string()])?;
        }
        _ => return Err(Error::unsupported("AppConfig account settings method")),
    }
    Ok(json_response(200, saved))
}
pub(super) fn created(db: &Connection, ctx: &Context, key: &str) -> Result<(), Error> {
    db.execute(
        "INSERT INTO appconfig_resource_activity(account,region,path,created) VALUES(?1,?2,?3,?4)",
        params![ctx.account, ctx.region, key, now()],
    )?;
    Ok(())
}
pub(super) fn accessed(
    db: &Connection,
    ctx: &Context,
    environment: &str,
    profile: &str,
) -> Result<(), Error> {
    for key in [environment, profile] {
        // Old catalogs have no creation timestamps; do not grant another grace hour.
        db.execute("INSERT INTO appconfig_resource_activity(account,region,path,created,last_read) VALUES(?1,?2,?3,0,?4) ON CONFLICT(account,region,path) DO UPDATE SET last_read=excluded.last_read",params![ctx.account,ctx.region,key,now()])?;
    }
    Ok(())
}
pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
    identifier: &str,
    headers: &HeaderMap,
) -> Result<(), Error> {
    let mode = header(headers, "x-amzn-deletion-protection-check").unwrap_or("ACCOUNT_DEFAULT");
    if !matches!(mode, "ACCOUNT_DEFAULT" | "APPLY" | "BYPASS") {
        return Err(invalid("Invalid DeletionProtectionCheck"));
    }
    if mode == "BYPASS" {
        return Ok(());
    }
    let policy = settings(db, ctx)?;
    if mode == "ACCOUNT_DEFAULT" && policy["DeletionProtection"]["Enabled"] != true {
        return Ok(());
    }
    let resource = match resolve(db, ctx, kind, parent, identifier) {
        Ok(v) => v,
        Err(e) if e.code == "ResourceNotFoundException" => return Ok(()),
        Err(e) => return Err(e),
    };
    let activity: Option<(f64,Option<f64>)>=db.query_row("SELECT created,last_read FROM appconfig_resource_activity WHERE account=?1 AND region=?2 AND path=?3",params![ctx.account,ctx.region,path(kind,parent,id(&resource))],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((created, Some(read))) = activity {
        let current = now();
        let period = policy["DeletionProtection"]["ProtectionPeriodInMinutes"]
            .as_f64()
            .unwrap_or(60.0)
            * 60.0;
        if (mode == "APPLY" || current - created >= 3600.0) && current - read < period {
            return Err(invalid(
                "Deletion protection prevents deleting a resource accessed during the protection period; use BYPASS to override",
            ));
        }
    }
    Ok(())
}
