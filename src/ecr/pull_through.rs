use super::*;

fn prefix(value: &Value) -> Result<&str, Error> {
    let value = templates::prefix(value)?;
    if value.len() > 30 || value.trim_end_matches('/').len() < 2 {
        return Err(invalid(
            "Repository prefixes must contain 2 to 30 characters",
        ));
    }
    Ok(value.trim_end_matches('/'))
}

fn missing() -> Error {
    Error::new(
        "PullThroughCacheRuleNotFoundException",
        "Pull through cache rule does not exist",
    )
}

fn upstream(url: &str) -> Result<&'static str, Error> {
    match url {
        "public.ecr.aws" => Ok("ecr-public"),
        "quay.io" => Ok("quay"),
        "registry.k8s.io" => Ok("k8s"),
        _ => {
            static ECR: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
            if ECR
                .get_or_init(|| {
                    regex::Regex::new(r"^[0-9]{12}\.dkr\.ecr\.[a-z0-9-]+\.amazonaws\.com(\.cn)?$")
                        .unwrap()
                })
                .is_match(url)
            {
                Ok("ecr")
            } else {
                Err(Error::new(
                    "UnsupportedUpstreamRegistryException",
                    "Unsupported upstream registry",
                ))
            }
        }
    }
}

fn role<'a>(ctx: &Context, input: &'a Value) -> Result<&'a str, Error> {
    let arn = required(input, "customRoleArn")?;
    let start = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if arn.len() > 2048
        || !arn.starts_with(&start)
        || arn.len() == start.len()
        || arn.contains(char::is_whitespace)
    {
        return Err(invalid("Invalid customRoleArn"));
    }
    Ok(arn)
}

pub(super) fn api(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("credentialArn").is_some() {
        return Err(Error::unsupported("ECR authenticated upstream registries"));
    }
    if action == "DescribePullThroughCacheRules" {
        let filters = input
            .get("ecrRepositoryPrefixes")
            .map(|values| {
                values
                    .as_array()
                    .filter(|list| (1..=100).contains(&list.len()))
                    .ok_or_else(|| invalid("Expected 1 to 100 ecrRepositoryPrefixes"))?
                    .iter()
                    .map(prefix)
                    .collect::<Result<std::collections::BTreeSet<_>, Error>>()
            })
            .transpose()?;
        let mut stmt = db.prepare("SELECT prefix,document FROM ecr_pull_through_rules WHERE account=?1 AND region=?2 ORDER BY prefix")?;
        let mut rows = stmt.query(params![ctx.account, ctx.region])?;
        let mut rules = Vec::new();
        while let Some(row) = rows.next()? {
            let name: String = row.get(0)?;
            if filters
                .as_ref()
                .is_none_or(|set| set.contains(name.as_str()))
            {
                rules.push(serde_json::from_str(&row.get::<_, String>(1)?)?);
            }
        }
        if filters.is_some() && rules.is_empty() {
            return Err(missing());
        }
        let mut result = page(
            ctx,
            action,
            input,
            json!(filters),
            rules,
            "ecrRepositoryPrefix",
        )?;
        result["pullThroughCacheRules"] = result.as_object_mut().unwrap().remove("values").unwrap();
        return Ok(result);
    }
    let name = prefix(&input["ecrRepositoryPrefix"])?;
    let key = params![ctx.account, ctx.region, name];
    let existing: Option<String> = db.query_row("SELECT document FROM ecr_pull_through_rules WHERE account=?1 AND region=?2 AND prefix=?3",key,|r|r.get(0)).optional()?;
    if action == "CreatePullThroughCacheRule" {
        if existing.is_some() {
            return Err(Error::new(
                "PullThroughCacheRuleAlreadyExistsException",
                "Repository prefix already in use",
            ));
        }
        let url = required(input, "upstreamRegistryUrl")?;
        let registry = upstream(url)?;
        if input.get("upstreamRegistry").is_some_and(|v| v != registry) {
            return Err(invalid(
                "upstreamRegistry does not match upstreamRegistryUrl",
            ));
        }
        let source = input
            .get("upstreamRepositoryPrefix")
            .map(prefix)
            .transpose()?
            .unwrap_or("ROOT");
        let count: i64 = db.query_row(
            "SELECT count(*) FROM ecr_pull_through_rules WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |row| row.get(0),
        )?;
        if count >= 50 {
            return Err(Error::new(
                "LimitExceededException",
                "Maximum of 50 pull through cache rules per registry",
            ));
        }
        let at = now();
        let mut rule = json!({"registryId":ctx.account,"ecrRepositoryPrefix":name,"upstreamRepositoryPrefix":source,"upstreamRegistry":registry,"upstreamRegistryUrl":url,"createdAt":at,"updatedAt":at});
        if input.get("customRoleArn").is_some() {
            if registry != "ecr" {
                return Err(invalid("customRoleArn requires an ECR upstream"));
            }
            rule["customRoleArn"] = json!(role(ctx, input)?);
        }
        db.execute(
            "INSERT INTO ecr_pull_through_rules VALUES(?1,?2,?3,?4)",
            params![ctx.account, ctx.region, name, rule.to_string()],
        )?;
        rule.as_object_mut().unwrap().remove("updatedAt");
        return Ok(rule);
    }
    let mut rule: Value = serde_json::from_str(&existing.ok_or_else(missing)?)?;
    match action {
        "DeletePullThroughCacheRule" => {
            db.execute(
                "DELETE FROM ecr_pull_through_rules WHERE account=?1 AND region=?2 AND prefix=?3",
                key,
            )?;
            rule.as_object_mut().unwrap().remove("updatedAt");
        }
        "UpdatePullThroughCacheRule" => {
            if rule["upstreamRegistry"] != "ecr" {
                return Err(invalid("customRoleArn requires an ECR upstream"));
            }
            rule["customRoleArn"] = json!(role(ctx, input)?);
            rule["updatedAt"] = json!(now());
            db.execute("UPDATE ecr_pull_through_rules SET document=?4 WHERE account=?1 AND region=?2 AND prefix=?3",params![ctx.account,ctx.region,name,rule.to_string()])?;
            rule.as_object_mut().unwrap().remove("createdAt");
            rule.as_object_mut().unwrap().remove("upstreamRegistryUrl");
        }
        _ => return Err(Error::unsupported("ECR upstream connectivity validation")),
    }
    rule.as_object_mut().unwrap().remove("upstreamRegistry");
    Ok(rule)
}
