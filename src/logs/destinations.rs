//! Logical subscription destinations owned by the receiving account.
use super::*;
use crate::iam_policy;

fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:logs:{}:{}:destination:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
pub(super) fn is_resource(arn: &str) -> bool {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    parts.len() == 6
        && parts[0] == "arn"
        && parts[2] == "logs"
        && parts[5].starts_with("destination:")
}
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "The specified destination does not exist.",
    )
}
fn name(input: &Value) -> Result<&str, Error> {
    let name = input["destinationName"]
        .as_str()
        .ok_or_else(|| invalid("destinationName is invalid."))?;
    if !(1..=512).contains(&name.chars().count()) || name.contains([':', '*']) {
        return Err(invalid("destinationName is invalid."));
    }
    Ok(name)
}
fn get(db: &Connection, ctx: &Context, name: &str) -> Result<(String, Value, bool), Error> {
    let row:Option<(String,String,bool)>=db.query_row("SELECT id,document,remote FROM logs_destinations WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (id, document, remote) = row.ok_or_else(missing)?;
    Ok((id, serde_json::from_str(&document)?, remote))
}
fn owner(ctx: &Context, value: &str) -> Result<(Context, String), Error> {
    let parts: Vec<_> = value.splitn(6, ':').collect();
    if !is_resource(value)
        || parts[1] != ctx.partition()
        || parts[3] != ctx.region
        || parts[4].len() != 12
        || !parts[4].bytes().all(|v| v.is_ascii_digit())
    {
        return Err(missing());
    }
    let mut owner = ctx.clone();
    owner.account = parts[4].into();
    Ok((
        owner,
        parts[5]
            .strip_prefix("destination:")
            .expect("destination")
            .into(),
    ))
}
pub(super) fn tags(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let Ok((owner, name)) = owner(ctx, arn) else {
        return Ok(json!({}));
    };
    let raw: Option<String> = db
        .query_row(
            "SELECT tags FROM logs_destinations WHERE account=?1 AND region=?2 AND name=?3",
            params![owner.account, owner.region, name],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(raw.as_deref().unwrap_or("{}"))?)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    if action == "DescribeDestinations" {
        return describe(db, ctx, input);
    }
    if matches!(
        action,
        "TagResource" | "UntagResource" | "ListTagsForResource"
    ) {
        return tag(db, ctx, action, input);
    }
    let name = name(input)?;
    match action {
        "PutDestination" => {
            let target = required(input, "targetArn")?;
            let role = required(input, "roleArn")?;
            if target.split(':').nth(1) != Some(ctx.partition()) {
                return Err(invalid("targetArn must belong to this partition."));
            }
            let target_ctx = subscriptions::delivery_context(ctx.clone(), target);
            if target_ctx.account != ctx.account
                || !matches!(
                    subscriptions::target(&target_ctx, target)?.0,
                    "kinesis" | "firehose"
                )
            {
                return Err(invalid(
                    "targetArn must be a Kinesis or Firehose stream owned by this account.",
                ));
            }
            let role_prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
            if !role.starts_with(&role_prefix) || role.len() <= role_prefix.len() {
                return Err(invalid("roleArn must name a role owned by this account."));
            }
            let supplied = input.get("tags").filter(|v| !v.is_null());
            if let Some(tags) = supplied {
                valid_tags(tags)?;
            }
            let saved:Option<(String,String,bool)>=db.query_row("SELECT id,document,remote FROM logs_destinations WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let (id, mut document, saved_remote) = match saved {
                Some((id, raw, remote)) => (id, serde_json::from_str::<Value>(&raw)?, Some(remote)),
                None => (
                    uuid::Uuid::new_v4().to_string(),
                    json!({"destinationName":name,"arn":arn(ctx,name),"creationTime":now()}),
                    None,
                ),
            };
            let kind = subscriptions::target(&target_ctx, target)?.0;
            let remote = if document["targetArn"] == target {
                saved_remote.unwrap_or(false)
            } else {
                discovery
                    && !match kind {
                        "kinesis" => cfg!(feature = "kinesis"),
                        "firehose" => cfg!(feature = "firehose"),
                        _ => false,
                    }
            };
            let changed = document["targetArn"] != target || document["roleArn"] != role;
            document["targetArn"] = json!(target);
            document["roleArn"] = json!(role);
            // Floci preserves existing tags, policy and creationTime on PutDestination updates.
            db.execute("INSERT INTO logs_destinations(id,account,region,name,document,tags,remote) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document,remote=excluded.remote",params![id,ctx.account,ctx.region,name,document.to_string(),supplied.cloned().unwrap_or(json!({})).to_string(),remote])?;
            if changed {
                // Queued batches retain their old physical target. Their responses cannot disable the new binding.
                db.execute("UPDATE logs_subscription_filters SET remote=?2,revision=?3,disabled_until=0,last_error=NULL WHERE destination_id=?1",params![id,remote,uuid::Uuid::new_v4().to_string()])?;
            }
            Ok(json!({"destination":document}))
        }
        "PutDestinationPolicy" => {
            let policy = required(input, "accessPolicy")?;
            if policy.len() > 5120 {
                return Err(invalid("accessPolicy exceeds the maximum size."));
            }
            let parsed: Value = serde_json::from_str(policy)
                .map_err(|_| invalid("accessPolicy must contain valid JSON."))?;
            if !parsed.is_object() {
                return Err(invalid("accessPolicy must contain a JSON object."));
            }
            if input
                .get("forceUpdate")
                .is_some_and(|v| !v.is_null() && !v.is_boolean())
            {
                return Err(invalid("forceUpdate must be Boolean"));
            }
            let (id, mut document, _) = get(db, ctx, name).map_err(|e| {
                if e.code == "ResourceNotFoundException" {
                    invalid("The specified destination does not exist.")
                } else {
                    e
                }
            })?;
            document["accessPolicy"] = json!(policy);
            db.execute(
                "UPDATE logs_destinations SET document=?2 WHERE id=?1",
                params![id, document.to_string()],
            )?;
            Ok(json!({}))
        }
        "DeleteDestination" => {
            let (id, _, _) = get(db, ctx, name)?;
            // Pending batches are removed with their destination. Filters keep their old incarnation,
            // so recreating an ARN cannot silently redirect a sender's logs.
            db.execute("DELETE FROM logs_destinations WHERE id=?1", [id])?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let prefix = optional(input, "DestinationNamePrefix")?
        .or(optional(input, "destinationNamePrefix")?)
        .unwrap_or("");
    let mut statement = db.prepare(
        "SELECT name,document FROM logs_destinations WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let mut values = Vec::new();
    for row in statement.query_map(params![ctx.account, ctx.region], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (name, document) = row?;
        if name.starts_with(prefix) {
            values.push((name, serde_json::from_str(&document)?));
        }
    }
    page(
        ctx,
        "DescribeDestinations",
        input,
        "",
        values,
        "destinations",
        false,
    )
}
fn tag(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let value = required(input, "resourceArn")?;
    let (owner, name) = owner(ctx, value)?;
    if owner.account != ctx.account {
        return Err(missing());
    }
    let (id, _, _) = get(db, ctx, &name)?;
    let mut tags = tags(db, ctx, value)?;
    if action == "ListTagsForResource" {
        return Ok(json!({"tags":tags}));
    }
    if action == "TagResource" {
        valid_tags(&input["tags"])?;
        for (key, value) in input["tags"].as_object().expect("tags") {
            tags[key] = value.clone();
        }
        valid_tags(&tags)?;
    } else {
        let keys = input["tagKeys"]
            .as_array()
            .ok_or_else(|| invalid("tagKeys are required"))?;
        if keys.len() > 50 {
            return Err(invalid("Too many tag keys"));
        }
        for key in keys {
            tags.as_object_mut().expect("tags").remove(
                key.as_str()
                    .ok_or_else(|| invalid("Tag keys must be strings"))?,
            );
        }
    }
    db.execute(
        "UPDATE logs_destinations SET tags=?2 WHERE id=?1",
        params![id, tags.to_string()],
    )?;
    Ok(json!({}))
}

/// Resolve and authorize a logical destination. Physical destinations keep their existing path.
pub(super) fn resolve(
    db: &Connection,
    ctx: &Context,
    value: &str,
    group: &str,
) -> Result<Option<(String, String, bool)>, Error> {
    if !is_resource(value) {
        return Ok(None);
    }
    let (owner, name) = owner(ctx, value)?;
    let (id, document, remote) = get(db, &owner, &name)?;
    authorize(ctx, &owner, &document, group)?;
    Ok(Some((id, required(&document, "targetArn")?.into(), remote)))
}
fn authorize(
    ctx: &Context,
    owner: &Context,
    destination: &Value,
    group: &str,
) -> Result<(), Error> {
    let denied = || {
        Error::new(
            "AccessDeniedException",
            "The destination access policy does not allow this subscription.",
        )
    };
    let mut allowed = ctx.account == owner.account;
    if let Some(policy) = destination["accessPolicy"].as_str() {
        let policy: Value = serde_json::from_str(policy)?;
        let statements = match iam_policy::statements(&policy) {
            Ok(s) => s,
            Err(_) => {
                if allowed {
                    return Ok(());
                } else {
                    return Err(denied());
                }
            }
        };
        let root = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
        let identity = ctx.identity.as_ref();
        let principal = identity.and_then(|v| v["Arn"].as_str()).unwrap_or(&root);
        let role = identity.and_then(|v| v["RoleArn"].as_str());
        let mut context = std::collections::BTreeMap::from([
            ("aws:principalaccount".into(), json!(ctx.account)),
            ("aws:principalarn".into(), json!(role.unwrap_or(principal))),
            ("aws:sourceaccount".into(), json!(ctx.account)),
            ("aws:sourcearn".into(), json!(super::arn(ctx, group))),
            ("aws:resourceaccount".into(), json!(owner.account)),
            ("aws:requestedregion".into(), json!(ctx.region)),
            (
                "aws:securetransport".into(),
                json!(ctx.endpoint.starts_with("https://")),
            ),
        ]);
        crate::request_metadata::policy_context(&mut context);
        for statement in statements {
            let (selection, invert) =
                match (statement.get("Principal"), statement.get("NotPrincipal")) {
                    (Some(v), None) => (v, false),
                    (None, Some(v)) => (v, true),
                    _ => return Err(denied()),
                };
            let selection = selection.get("AWS").unwrap_or(selection);
            let principals = iam_policy::strings(selection).map_err(|_| denied())?;
            let matches = principals.iter().any(|v| {
                *v == "*" || *v == ctx.account || *v == root || *v == principal || Some(*v) == role
            });
            if matches == invert {
                continue;
            }
            let mut statement = statement.clone();
            if statement.get("Resource").is_none() && statement.get("NotResource").is_none() {
                statement["Resource"] = destination["arn"].clone();
            }
            if iam_policy::applies(
                &statement,
                "logs:PutSubscriptionFilter",
                required(destination, "arn")?,
                &context,
            )
            .map_err(|_| denied())?
            {
                if statement["Effect"] == "Deny" {
                    return Err(denied());
                }
                allowed |= statement["Effect"] == "Allow";
            }
        }
    }
    if allowed { Ok(()) } else { Err(denied()) }
}
pub(super) fn targets(ctx: &Context, action: &str, input: &Value) -> Option<Vec<String>> {
    match action {
        "PutDestination" | "PutDestinationPolicy" | "DeleteDestination" => Some(vec![arn(
            ctx,
            input["destinationName"].as_str().unwrap_or_default(),
        )]),
        "DescribeDestinations" => Some(vec!["*".into()]),
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["resourceArn"].as_str().is_some_and(is_resource) =>
        {
            Some(vec![input["resourceArn"].as_str().expect("ARN").into()])
        }
        _ => None,
    }
}
