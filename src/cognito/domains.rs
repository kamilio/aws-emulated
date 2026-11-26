use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateUserPoolDomain"
            | "DescribeUserPoolDomain"
            | "UpdateUserPoolDomain"
            | "DeleteUserPoolDomain"
    )
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let domain = required(input, "Domain")?;
    if action == "DescribeUserPoolDomain" {
        return match load(db, ctx, "domain", domain) {
            Ok(value) => Ok(json!({"DomainDescription":value})),
            Err(error) if error.code == "ResourceNotFoundException" => {
                Ok(json!({"DomainDescription":{}}))
            }
            Err(error) => Err(error),
        };
    }
    let pool_id = required(input, "UserPoolId")?;
    let mut pool = load(db, ctx, "pool", pool_id)?;
    if input.get("CustomDomainConfig").is_some() || domain.contains('.') {
        return Err(Error::unsupported("Cognito custom domains"));
    }
    if input.get("Routing").is_some() {
        return Err(Error::unsupported("Cognito domain routing"));
    }
    if domain.len() > 63
        || !domain
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || domain.starts_with('-')
        || domain.ends_with('-')
    {
        return Err(invalid(
            "Domain must be a lowercase DNS label with at most 63 characters",
        ));
    }
    let mut saved = if action == "CreateUserPoolDomain" {
        if ["aws", "amazon", "cognito"]
            .iter()
            .any(|reserved| domain.contains(reserved))
        {
            return Err(invalid("Domain prefix contains a reserved name"));
        }
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM cognito_resources WHERE kind='domain' AND region=?1 AND id=?2)",params![ctx.region,domain],|row|row.get(0))?;
        if exists || !list(db, ctx, "domain", Some(pool_id))?.is_empty() {
            return Err(invalid(
                "Domain or user pool already has a prefix-domain association",
            ));
        }
        json!({"Domain":domain,"UserPoolId":pool_id,"AWSAccountId":ctx.account,"Status":"ACTIVE","ManagedLoginVersion":1,"Version":"1"})
    } else {
        let saved = load(db, ctx, "domain", domain)?;
        if saved["UserPoolId"] != pool_id {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Domain does not belong to this user pool",
            ));
        }
        saved
    };
    if action == "DeleteUserPoolDomain" {
        db.execute("DELETE FROM cognito_resources WHERE account=?1 AND region=?2 AND kind='domain' AND id=?3",params![ctx.account,ctx.region,domain])?;
        pool.as_object_mut().expect("pool").remove("Domain");
        save(db, ctx, "pool", pool_id, pool_id, &pool)?;
        return Ok(json!({}));
    }
    if let Some(version) = input.get("ManagedLoginVersion") {
        if !matches!(version.as_u64(), Some(1 | 2)) {
            return Err(invalid("ManagedLoginVersion must be 1 or 2"));
        }
        saved["ManagedLoginVersion"] = version.clone();
    }
    save(db, ctx, "domain", domain, pool_id, &saved)?;
    pool["Domain"] = json!(domain);
    save(db, ctx, "pool", pool_id, pool_id, &pool)?;
    Ok(json!({"ManagedLoginVersion":saved["ManagedLoginVersion"]}))
}
