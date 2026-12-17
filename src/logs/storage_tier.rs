//! Persist the account's storage tier policy. Local SQLite storage has no tier
//! charges or physical tier migration: both policies keep every log readable.
//! Before the first update, the local default is STANDARD without an update time;
//! AWS's API model does not specify the response for an unconfigured account.
use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "PutStorageTierPolicy" {
        let tier = required(input, "storageTier")?;
        if !matches!(tier, "STANDARD" | "INTELLIGENT_TIERING") {
            return Err(invalid(
                "storageTier must be STANDARD or INTELLIGENT_TIERING",
            ));
        }
        let policy = json!({"storageTier":tier,"lastUpdatedTime":now()});
        db.execute(
            "INSERT INTO logs_storage_tier_policies(account,region,document) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET document=excluded.document",
            params![ctx.account, ctx.region, policy.to_string()],
        )?;
        return Ok(policy);
    }
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM logs_storage_tier_policies WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |row| row.get(0),
        )
        .optional()?;
    saved
        .map(|value| serde_json::from_str(&value).map_err(Into::into))
        .unwrap_or_else(|| Ok(json!({"storageTier":"STANDARD"})))
}
