use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    vcpus: u32,
) -> Result<Value, Error> {
    let arn = required(input, "ResourceARN")?;
    let prefix = format!(
        "arn:{}:servicequotas:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let (service, code) = arn
        .strip_prefix(&prefix)
        .and_then(|s| s.split_once('/'))
        .ok_or_else(missing_quota)?;
    let quota = catalog(ctx, service, true, vcpus)
        .into_iter()
        .find(|q| q["QuotaCode"] == code)
        .ok_or_else(missing_quota)?;
    let region = if quota["GlobalQuota"] == true {
        "*"
    } else {
        &ctx.region
    };
    let raw:Option<String>=db.query_row("SELECT tags FROM servicequotas_quotas WHERE account=?1 AND region=?2 AND service=?3 AND quota=?4",params![ctx.account,region,service,code],|r|r.get(0)).optional()?;
    let mut tags: serde_json::Map<String, Value> =
        serde_json::from_str(raw.as_deref().unwrap_or("{}"))?;
    if action == "ListTagsForResource" {
        return Ok(
            json!({"Tags":tags.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()}),
        );
    }
    if action == "TagResource" {
        let values = input["Tags"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Tags must be a nonempty list"))?;
        let mut seen = std::collections::BTreeSet::new();
        for tag in values {
            let key = required(tag, "Key")?;
            let value = tag
                .get("Value")
                .map(|v| {
                    v.as_str()
                        .ok_or_else(|| invalid("Tag Value must be a string"))
                })
                .transpose()?
                .unwrap_or("");
            if key.chars().count() > 128
                || value.chars().count() > 256
                || key.to_ascii_lowercase().starts_with("aws:")
                || !key
                    .chars()
                    .chain(value.chars())
                    .all(|c| c.is_alphanumeric() || " _-.:/=+@".contains(c))
                || !seen.insert(key.clone())
            {
                return Err(invalid("Invalid or duplicate tag"));
            }
            tags.insert(key, json!(value));
        }
        if tags.len() > 50 {
            return Err(Error::new(
                "TooManyTagsException",
                "An applied quota supports at most 50 tags",
            ));
        }
    } else {
        let keys = input["TagKeys"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("TagKeys must be a nonempty list"))?;
        for key in keys {
            let key = key
                .as_str()
                .filter(|v| {
                    !v.is_empty()
                        && v.chars().count() <= 128
                        && !v.to_ascii_lowercase().starts_with("aws:")
                })
                .ok_or_else(|| invalid("Invalid tag key"))?;
            tags.remove(key);
        }
    }
    db.execute("INSERT INTO servicequotas_quotas(account,region,service,quota,tags) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,service,quota) DO UPDATE SET tags=excluded.tags",params![ctx.account,region,service,code,serde_json::to_string(&tags)?])?;
    Ok(json!({}))
}
