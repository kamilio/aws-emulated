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

// Only resolve ECR repositories in this account and store. Never follow a
// second cache rule or contact the registry URL. Return true on a cold miss.
pub(super) fn pull(
    db: &Connection,
    ctx: &Context,
    name: &str,
    ids: &[Value],
) -> Result<bool, Error> {
    let rule: Option<String> = db
        .prepare_cached(
            "SELECT document FROM ecr_pull_through_rules WHERE account=?1 AND region=?2
         AND (prefix='ROOT' OR instr(?3,prefix||'/')=1)
         ORDER BY prefix='ROOT',length(prefix) DESC LIMIT 1",
        )?
        .query_row(params![ctx.account, ctx.region, name], |row| row.get(0))
        .optional()?;
    let Some(rule) = rule else { return Ok(false) };
    let rule: Value = serde_json::from_str(&rule)?;
    let url = required(&rule, "upstreamRegistryUrl")?;
    let Some(region) = url
        .strip_prefix(&format!("{}.dkr.ecr.", ctx.account))
        .and_then(|host| host.split('.').next())
    else {
        return Ok(false);
    };
    let prefix = required(&rule, "ecrRepositoryPrefix")?;
    let suffix = if prefix == "ROOT" {
        name
    } else {
        &name[prefix.len() + 1..]
    };
    let upstream = match required(&rule, "upstreamRepositoryPrefix")? {
        "ROOT" => suffix.to_owned(),
        root => format!("{root}/{suffix}"),
    };
    if region == ctx.region && upstream == name {
        return Ok(false);
    }
    let find = |region: &str, name: &str| {
        db.query_row(
            "SELECT id FROM ecr_repositories WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, region, name],
            |r| r.get::<_, i64>(0),
        )
        .optional()
    };
    let mut destination = find(&ctx.region, name)?;
    let source = find(region, &upstream)?;
    for image in ids {
        let tag = image["imageTag"].as_str();
        if tag.is_some_and(|t| !images::tag(t))
            || image
                .get("imageDigest")
                .is_some_and(|d| !d.as_str().is_some_and(valid_digest))
        {
            continue;
        }
        let cached = match (destination, tag) {
            (Some(id), Some(tag)) => {
                let row: Option<(String,Option<f64>)> = db.query_row(
                    "SELECT t.digest,c.checked FROM ecr_image_tags t LEFT JOIN ecr_pull_cache c USING(repository,tag)
                     WHERE t.repository=?1 AND t.tag=?2", params![id,tag], |r|Ok((r.get(0)?,r.get(1)?))
                ).optional()?;
                match row {
                    // Existing local tags without a cache entry belong to a direct push.
                    Some((digest, Some(at))) if at <= now() - 86400.0 => Some(digest),
                    Some(_) => continue,
                    None => None,
                }
            }
            (Some(id), None) => {
                let Some(digest) = image["imageDigest"].as_str() else {
                    continue;
                };
                if db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?2)",
                    params![id, digest],
                    |r| r.get::<_, bool>(0),
                )? {
                    continue;
                }
                None
            }
            _ => None,
        };
        #[cfg(feature = "eventbridge")]
        let notify = |success: bool, digest: Option<&str>| {
            let mut detail = json!({"rule-version":"1","sync-status":if success {"SUCCESS"} else {"FAILURE"},
                "repository-name":name,"ecr-repository-prefix":prefix,"upstream-registry-url":url});
            if let Some(tag) = tag {
                detail["image-tag"] = json!(tag);
            }
            if let Some(digest) = digest {
                detail["image-digest"] = json!(digest);
            }
            let arn = format!(
                "arn:{}:ecr:{}:{}:repository/{name}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            events::emit(
                db,
                ctx,
                "ECR Pull Through Cache Action",
                json!([arn]),
                detail,
            )
        };
        let resolved = source.map(|id| images::image_id(db, id, image).map(|digest| (id, digest)));
        let (source, digest) = match resolved {
            Some(Ok(pair)) => pair,
            Some(Err(e))
                if !matches!(
                    e.code.as_str(),
                    "ImageNotFoundException" | "InvalidParameterException"
                ) =>
            {
                return Err(e);
            }
            _ => {
                #[cfg(feature = "eventbridge")]
                notify(false, image["imageDigest"].as_str())?;
                continue;
            }
        };
        if images::archived(db, source, &digest)? {
            #[cfg(feature = "eventbridge")]
            notify(false, Some(&digest))?;
            continue;
        }
        db.execute_batch("SAVEPOINT cache_image")?;
        let result = (|| -> Result<i64, Error> {
            let (id, repo) = templates::for_event(db, ctx, name, "PULL_THROUGH_CACHE")?;
            if cached.as_ref() != Some(&digest) {
                if let Some(tag) = tag
                    && images::immutable(&repo, tag)
                    && cached.is_some()
                {
                    return Err(Error::new(
                        "ImageTagAlreadyExistsException",
                        "Cached tag is immutable",
                    ));
                }
                replication::copy_image(db, id, &repo, source, &digest, tag)?;
            }
            if let Some(tag) = tag {
                db.execute("INSERT INTO ecr_pull_cache(repository,tag,checked) VALUES(?1,?2,?3) ON CONFLICT(repository,tag) DO UPDATE SET checked=excluded.checked",params![id,tag,now()])?;
            }
            Ok(id)
        })();
        if result.is_err() {
            db.execute_batch("ROLLBACK TO cache_image")?;
        }
        db.execute_batch("RELEASE cache_image")?;
        #[cfg(feature = "eventbridge")]
        notify(result.is_ok(), Some(&digest))?;
        match result {
            Ok(id) => destination = Some(id),
            Err(_) if cached.is_some() => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(destination.is_none())
}
