use super::*;

pub(super) fn api(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if matches!(action, "GetAccountSetting" | "PutAccountSetting") {
        let name = required(input, "name")?;
        let default = match name {
            "BASIC_SCAN_TYPE_VERSION" => "AWS_NATIVE",
            "REGISTRY_POLICY_SCOPE" => "V2",
            "BLOB_MOUNTING" => "DISABLED",
            _ => return Err(invalid("Unknown account setting")),
        };
        if action == "PutAccountSetting" {
            let value = required(input, "value")?;
            if value != default && !(name == "BLOB_MOUNTING" && value == "ENABLED") {
                return Err(invalid("Invalid account setting value"));
            }
            db.execute("INSERT INTO ecr_account_settings(account,region,name,value) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET value=excluded.value", params![ctx.account,ctx.region,name,value])?;
        }
        let value: Option<String> = db
            .query_row(
                "SELECT value FROM ecr_account_settings WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
                |r| r.get(0),
            )
            .optional()?;
        return Ok(json!({"name":name,"value":value.as_deref().unwrap_or(default)}));
    }
    if action == "ListPullTimeUpdateExclusions" {
        let mut stmt = db.prepare("SELECT principal FROM ecr_pull_exclusions WHERE account=?1 AND region=?2 ORDER BY principal")?;
        let values = stmt
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .map(|r| r.map(|p| json!({"principalArn":p})))
            .collect::<Result<Vec<_>, _>>()?;
        let mut result = page(ctx, action, input, Value::Null, values, "principalArn")?;
        result["pullTimeUpdateExclusions"] = result["values"]
            .as_array()
            .expect("page values")
            .iter()
            .map(|v| v["principalArn"].clone())
            .collect();
        result.as_object_mut().expect("page").remove("values");
        return Ok(result);
    }
    let principal = required(input, "principalArn")?;
    if principal.len() > 200
        || !regex::Regex::new(
            r"^arn:aws(-[a-z]+)*:iam::[0-9]{12}:(role|user)/[\w+=,.@-]+(/[\w+=,.@-]+)*$",
        )
        .expect("principal pattern")
        .is_match(principal)
    {
        return Err(invalid("Invalid IAM principal ARN"));
    }
    if action == "RegisterPullTimeUpdateExclusion" {
        let created = now();
        let inserted = db.execute("INSERT OR IGNORE INTO ecr_pull_exclusions(account,region,principal,created) VALUES(?1,?2,?3,?4)", params![ctx.account,ctx.region,principal,created])?;
        if inserted == 0 {
            return Err(Error::new(
                "ExclusionAlreadyExistsException",
                "Principal is already excluded",
            ));
        }
        Ok(json!({"principalArn":principal,"createdAt":created}))
    } else {
        let deleted = db.execute(
            "DELETE FROM ecr_pull_exclusions WHERE account=?1 AND region=?2 AND principal=?3",
            params![ctx.account, ctx.region, principal],
        )?;
        if deleted == 0 {
            return Err(Error::new(
                "ExclusionNotFoundException",
                "Principal is not excluded",
            ));
        }
        Ok(json!({"principalArn":principal}))
    }
}

pub(super) fn record_pull(
    db: &Connection,
    ctx: &Context,
    repository: i64,
    digest: &str,
) -> Result<(), Error> {
    let principal = ctx.identity.as_ref().and_then(|identity| {
        identity["RoleArn"]
            .as_str()
            .or_else(|| identity["Arn"].as_str())
    });
    if let Some(principal) = principal {
        let excluded: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecr_pull_exclusions WHERE account=?1 AND region=?2 AND principal=?3)", params![ctx.account,ctx.region,principal], |r| r.get(0))?;
        if excluded {
            return Ok(());
        }
    }
    db.execute("INSERT INTO ecr_image_pulls(repository,digest,pulled) VALUES(?1,?2,?3) ON CONFLICT(repository,digest) DO UPDATE SET pulled=excluded.pulled WHERE ecr_image_pulls.pulled<=excluded.pulled-86400", params![repository,digest,now()])?;
    Ok(())
}
