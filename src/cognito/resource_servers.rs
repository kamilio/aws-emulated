use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateResourceServer"
            | "DescribeResourceServer"
            | "UpdateResourceServer"
            | "DeleteResourceServer"
            | "ListResourceServers"
    )
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let pool = required(input, "UserPoolId")?;
    load(db, ctx, "pool", pool)?;
    if action == "ListResourceServers" {
        let limit = input
            .get("MaxResults")
            .map_or(Some(50), Value::as_u64)
            .filter(|n| (1..=50).contains(n))
            .ok_or_else(|| invalid("MaxResults must be between 1 and 50"))?;
        return page(
            list(db, ctx, "resourceServer", Some(pool))?,
            &json!({"MaxResults":limit,"NextToken":input["NextToken"]}),
            "ResourceServers",
        );
    }
    let identifier = required(input, "Identifier")?;
    if !scope_token(identifier) {
        return Err(invalid("Invalid resource server identifier"));
    }
    let id = format!("{pool}/{identifier}");
    if action == "CreateResourceServer" {
        match load(db, ctx, "resourceServer", &id) {
            Ok(_) => {
                return Err(Error::new(
                    "ResourceConflictException",
                    "Resource server already exists",
                ));
            }
            Err(error) if error.code == "ResourceNotFoundException" => {}
            Err(error) => return Err(error),
        }
    } else {
        let resource = load(db, ctx, "resourceServer", &id)?;
        if action == "DescribeResourceServer" {
            return Ok(json!({"ResourceServer":resource}));
        }
        if action == "DeleteResourceServer" {
            db.execute("DELETE FROM cognito_resources WHERE account=?1 AND region=?2 AND kind='resourceServer' AND id=?3",params![ctx.account,ctx.region,id])?;
            return Ok(json!({}));
        }
    }
    let name = required(input, "Name")?;
    if name.chars().count() > 256
        || !name
            .chars()
            .all(|c| c.is_alphanumeric() || c.is_whitespace() || "_+=,.@-".contains(c))
    {
        return Err(invalid("Invalid resource server name"));
    }
    let scopes = input.get("Scopes").cloned().unwrap_or(json!([]));
    let entries = scopes
        .as_array()
        .filter(|v| v.len() <= 100)
        .ok_or_else(|| invalid("Scopes must contain at most 100 entries"))?;
    let mut seen = std::collections::BTreeSet::new();
    for scope in entries {
        let name = required(scope, "ScopeName")?;
        let description = required(scope, "ScopeDescription")?;
        if !scope_token(name)
            || name.contains('/')
            || description.chars().count() > 256
            || !seen.insert(name)
        {
            return Err(invalid("Invalid or duplicate resource server scope"));
        }
    }
    let resource = json!({"UserPoolId":pool,"Identifier":identifier,"Name":name,"Scopes":scopes});
    save(db, ctx, "resourceServer", &id, pool, &resource)?;
    Ok(json!({"ResourceServer":resource}))
}
pub(super) fn scope_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|b| matches!(b, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
}
pub(super) fn scopes(
    db: &Connection,
    ctx: &Context,
    pool: &str,
) -> Result<std::collections::BTreeSet<String>, Error> {
    let mut scopes = std::collections::BTreeSet::new();
    for resource in list(db, ctx, "resourceServer", Some(pool))? {
        for scope in resource["Scopes"].as_array().expect("scopes") {
            scopes.insert(format!(
                "{}/{}",
                required(&resource, "Identifier")?,
                required(scope, "ScopeName")?
            ));
        }
    }
    Ok(scopes)
}
