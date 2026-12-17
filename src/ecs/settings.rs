//! Persistent account defaults and principal overrides for cluster telemetry.
use super::*;

fn root(ctx: &Context) -> String {
    format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account)
}
fn principal(ctx: &Context, input: &Value) -> Result<String, Error> {
    let arn = input
        .get("principalArn")
        .map(|v| {
            v.as_str()
                .ok_or_else(|| invalid("principalArn must be a string"))
        })
        .transpose()?
        .or_else(|| {
            ctx.identity
                .as_ref()
                .and_then(|v| v["RoleArn"].as_str().or_else(|| v["Arn"].as_str()))
        })
        .map(str::to_owned)
        .unwrap_or_else(|| root(ctx));
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[2] != "iam"
        || !parts[3].is_empty()
        || parts[4] != ctx.account
        || !(parts[5] == "root"
            || parts[5]
                .strip_prefix("user/")
                .is_some_and(|v| !v.is_empty())
            || parts[5]
                .strip_prefix("role/")
                .is_some_and(|v| !v.is_empty()))
    {
        return Err(invalid(
            "principalArn must identify an IAM user, role, or root in this account",
        ));
    }
    Ok(arn)
}
fn name(input: &Value) -> Result<&str, Error> {
    let name = required(input, "name")?;
    if name != "containerInsights" {
        return Err(Error::unsupported(&format!("ECS account setting {name}")));
    }
    Ok(name)
}
fn saved(db: &Connection, ctx: &Context, principal: &str) -> Result<Option<String>, Error> {
    Ok(db.query_row("SELECT value FROM ecs_account_settings WHERE account=?1 AND region=?2 AND principal=?3 AND name='containerInsights'", params![ctx.account,ctx.region,principal], |r|r.get(0)).optional()?)
}
fn effective(db: &Connection, ctx: &Context, principal: &str) -> Result<String, Error> {
    Ok(saved(db, ctx, principal)?
        .or(saved(db, ctx, &root(ctx))?)
        .unwrap_or_else(|| "disabled".into()))
}
pub(super) fn cluster_defaults(
    db: &Connection,
    ctx: &Context,
    cluster: &mut Value,
) -> Result<(), Error> {
    if cluster["settings"].as_array().is_some_and(Vec::is_empty) {
        let principal = principal(ctx, &json!({}))?;
        cluster["settings"] =
            json!([{"name":"containerInsights","value":effective(db,ctx,&principal)?}]);
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let principal = if action == "PutAccountSettingDefault" {
        root(ctx)
    } else {
        principal(ctx, input)?
    };
    if action == "ListAccountSettings" {
        if input.get("name").is_some() {
            name(input)?;
        }
        let effective_settings = input
            .get("effectiveSettings")
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| invalid("effectiveSettings must be a boolean"))
            })
            .transpose()?
            .unwrap_or(false);
        let value_filter = input
            .get("value")
            .map(|v| v.as_str().ok_or_else(|| invalid("value must be a string")))
            .transpose()?;
        let value = if effective_settings {
            Some(effective(db, ctx, &principal)?)
        } else {
            saved(db, ctx, &principal)?
        };
        let values=value.filter(|v|value_filter.is_none_or(|filter|filter==v)).map(|value|json!({"name":"containerInsights","value":value,"principalArn":principal,"type":"user"})).into_iter().collect();
        let mut scoped = input.clone();
        scoped["principalArn"] = json!(principal);
        return page(ctx, action, &scoped, "settings", values);
    }
    let name = name(input)?;
    let value = if action == "DeleteAccountSetting" {
        db.execute("DELETE FROM ecs_account_settings WHERE account=?1 AND region=?2 AND principal=?3 AND name=?4",params![ctx.account,ctx.region,principal,name])?;
        effective(db, ctx, &principal)?
    } else {
        let value = required(input, "value")?;
        if !matches!(value, "enabled" | "disabled" | "enhanced") {
            return Err(invalid(
                "containerInsights must be enabled, disabled, or enhanced",
            ));
        }
        db.execute("INSERT INTO ecs_account_settings(account,region,principal,name,value) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,principal,name) DO UPDATE SET value=excluded.value",params![ctx.account,ctx.region,principal,name,value])?;
        value.to_owned()
    };
    Ok(json!({"setting":{"name":name,"value":value,"principalArn":principal,"type":"user"}}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn principal_defaults_apply_only_when_cluster_has_no_explicit_setting() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE ecs_account_settings(account TEXT, region TEXT, principal TEXT, name TEXT, value TEXT, PRIMARY KEY(account,region,principal,name));").unwrap();
        let ctx = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: "http://localhost".into(),
            identity: Some(
                json!({"Arn":"arn:aws:sts::000000000000:assumed-role/developer/session", "RoleArn":"arn:aws:iam::000000000000:role/developer"}),
            ),
            access_key: String::new(),
        };
        handle(
            &db,
            &ctx,
            "PutAccountSettingDefault",
            &json!({"name":"containerInsights","value":"enabled"}),
        )
        .unwrap();
        handle(
            &db,
            &ctx,
            "PutAccountSetting",
            &json!({"name":"containerInsights","value":"enhanced"}),
        )
        .unwrap();
        let mut cluster = json!({"settings":[]});
        cluster_defaults(&db, &ctx, &mut cluster).unwrap();
        assert_eq!(cluster["settings"][0]["value"], "enhanced");
        handle(
            &db,
            &ctx,
            "DeleteAccountSetting",
            &json!({"name":"containerInsights"}),
        )
        .unwrap();
        let mut inherited = json!({"settings":[]});
        cluster_defaults(&db, &ctx, &mut inherited).unwrap();
        assert_eq!(inherited["settings"][0]["value"], "enabled");
        cluster_defaults(&db, &ctx, &mut cluster).unwrap();
        assert_eq!(cluster["settings"][0]["value"], "enhanced");
    }
}
