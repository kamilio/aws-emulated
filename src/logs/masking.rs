use super::*;
mod patterns;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let identifier = data_protection_identifier(input);
    let selected = identifier
        .as_deref()
        .map(|name| group(db, ctx, name))
        .transpose();
    if action == "GetDataProtectionPolicy" {
        // Preserve the existing empty lookup for unconfigured and missing groups.
        let mut result = json!({});
        if let Some(identifier) = identifier {
            let name = identifier
                .split_once(":log-group:")
                .map(|(_, name)| name.strip_suffix(":*").unwrap_or(name))
                .unwrap_or(&identifier);
            result["logGroupIdentifier"] = json!(name);
        }
        match selected {
            Ok(Some((id, _))) => {
                if let Some((document, updated)) = db
                    .query_row(
                        "SELECT document,updated FROM logs_data_protection WHERE group_id=?1",
                        [id],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                    )
                    .optional()?
                {
                    result["policyDocument"] = json!(document);
                    result["lastUpdatedTime"] = json!(updated);
                }
            }
            Err(e) if e.code != "ResourceNotFoundException" => return Err(e),
            _ => {}
        }
        return Ok(result);
    }
    let (id, group) = selected?.ok_or_else(|| invalid("logGroupIdentifier is required"))?;
    if action == "DeleteDataProtectionPolicy" {
        if db.execute("DELETE FROM logs_data_protection WHERE group_id=?1", [&id])? == 0 {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Data protection policy not found",
            ));
        }
        db.execute("UPDATE logs_groups SET document=json_set(document,'$.dataProtectionStatus','DELETED') WHERE id=?1", [id])?;
        return Ok(json!({}));
    }
    if group["logGroupClass"] == "DELIVERY" {
        return Err(invalid(
            "Data protection is unavailable for DELIVERY log groups",
        ));
    }
    let raw = required(input, "policyDocument")?;
    if raw.encode_utf16().count() > 30720 {
        return Err(invalid("policyDocument exceeds the maximum size"));
    }
    patterns::compile(raw)?;
    let updated = now();
    db.execute(
        "INSERT INTO logs_data_protection(group_id,document,updated) VALUES(?1,?2,?3)
        ON CONFLICT(group_id) DO UPDATE SET document=excluded.document,updated=excluded.updated",
        params![id, raw, updated],
    )?;
    db.execute("UPDATE logs_groups SET document=json_set(document,'$.dataProtectionStatus','ACTIVATED') WHERE id=?1", [id])?;
    Ok(
        json!({"logGroupIdentifier":group["logGroupName"],"policyDocument":raw,"lastUpdatedTime":updated}),
    )
}

pub(super) fn policies(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<String>, Error> {
    let mut stmt = db.prepare_cached("SELECT document FROM logs_data_protection WHERE group_id=?1
        UNION ALL SELECT json_extract(document,'$.policyDocument') FROM logs_account_policies
        WHERE account=?2 AND region=?3 AND kind='DATA_PROTECTION_POLICY' AND json_type(json_extract(document,'$.policyDocument'),'$.Statement') IS NOT NULL")?;
    Ok(stmt
        .query_map(params![id, ctx.account, ctx.region], |r| r.get(0))?
        .collect::<Result<_, _>>()?)
}

pub(super) use patterns::{compile, mask};
