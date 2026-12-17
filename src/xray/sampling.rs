use super::*;
fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM xray_sampling_rules WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?;
    serde_json::from_str(&raw.ok_or_else(|| invalid("Sampling rule does not exist"))?)
        .map_err(Error::from)
}
fn save(db: &Connection, ctx: &Context, record: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE xray_sampling_rules SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![
            ctx.account,
            ctx.region,
            required(&record["SamplingRule"], "RuleName")?,
            record.to_string()
        ],
    )?;
    Ok(())
}
fn selected(ctx: &Context, input: &Value) -> Result<String, Error> {
    let by_arn = input
        .get("RuleARN")
        .map(|v| {
            v.as_str()
                .and_then(|s| s.strip_prefix(&arn(ctx, "")))
                .filter(|s| !s.is_empty() && !s.contains('/'))
                .ok_or_else(|| invalid("RuleARN belongs to another account or region"))
        })
        .transpose()?;
    let name = input
        .get("RuleName")
        .map(|_| required(input, "RuleName"))
        .transpose()?;
    if name.zip(by_arn).is_some_and(|(a, b)| a != b) {
        return Err(invalid("RuleName and RuleARN must identify the same rule"));
    }
    name.or(by_arn)
        .map(str::to_owned)
        .ok_or_else(|| invalid("RuleName or RuleARN is required"))
}
fn validate(rule: &Value) -> Result<(), Error> {
    let name = required(rule, "RuleName")?;
    if name.len() > 32
        || !name
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b"_-".contains(&v))
    {
        return Err(invalid("Invalid sampling rule name"));
    }
    if rule["Priority"]
        .as_u64()
        .is_none_or(|v| !(1..=9999).contains(&v))
    {
        return Err(invalid("Priority must be between 1 and 9999"));
    }
    let rate = number(rule, "FixedRate")?;
    if !(0.0..=1.0).contains(&rate) {
        return Err(invalid("FixedRate must be between 0 and 1"));
    }
    if rule["ReservoirSize"]
        .as_u64()
        .is_none_or(|v| v > i32::MAX as u64)
    {
        return Err(invalid("ReservoirSize must be a nonnegative integer"));
    }
    if rule["Version"] != 1 {
        return Err(invalid("Sampling rule Version must be 1"));
    }
    for (key, max) in [
        ("ResourceARN", 500),
        ("ServiceName", 64),
        ("ServiceType", 64),
        ("Host", 64),
        ("HTTPMethod", 10),
        ("URLPath", 128),
    ] {
        if rule[key]
            .as_str()
            .ok_or_else(|| invalid(format!("{key} must be a string")))?
            .chars()
            .count()
            > max
        {
            return Err(invalid(format!("{key} exceeds {max} characters")));
        }
    }
    if let Some(attrs) = rule.get("Attributes") {
        let attrs = attrs
            .as_object()
            .filter(|v| v.len() <= 5)
            .ok_or_else(|| invalid("Attributes must be an object with at most five entries"))?;
        if attrs
            .iter()
            .any(|(k, v)| k.is_empty() || k.len() > 32 || v.as_str().is_none_or(|s| s.len() > 32))
        {
            return Err(invalid("Invalid sampling rule attributes"));
        }
    }
    if rule.get("SamplingRateBoost").is_some() {
        return Err(Error::unsupported("X-Ray sampling rate boost"));
    }
    Ok(())
}
pub(super) fn tags(input: &Value) -> Result<BTreeMap<String, String>, Error> {
    let values = input
        .as_array()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Tags must contain at most 50 entries"))?;
    let mut tags = BTreeMap::new();
    for value in values {
        let key = required(value, "Key")?;
        let content = value["Value"]
            .as_str()
            .ok_or_else(|| invalid("Tag Value must be a string"))?;
        if key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || content.chars().count() > 256
            || tags.insert(key.into(), content.into()).is_some()
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(tags)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let clock = now();
    let default = json!({"SamplingRule":{"RuleName":"Default","RuleARN":arn(ctx,"Default"),"ResourceARN":"*","Priority":10000,"FixedRate":0.05,"ReservoirSize":1,"ServiceName":"*","ServiceType":"*","Host":"*","HTTPMethod":"*","URLPath":"*","Version":1,"Attributes":{}},"CreatedAt":0,"ModifiedAt":0});
    db.execute("INSERT OR IGNORE INTO xray_sampling_rules(account,region,name,document,tags) VALUES(?1,?2,'Default',?3,'{}')",params![ctx.account,ctx.region,default.to_string()])?;
    let result: Result<Value, Error> = match action {
        "CreateSamplingRule" => {
            let mut rule = input["SamplingRule"].clone();
            if !rule.is_object() {
                return Err(invalid("SamplingRule must be an object"));
            }
            let name = required(&rule, "RuleName")?.to_owned();
            rule["RuleARN"] = json!(arn(ctx, &name));
            if rule.get("ResourceARN").is_none() {
                rule["ResourceARN"] = rule["RuleARN"].clone()
            }
            validate(&rule)?;
            if db.query_row("SELECT EXISTS(SELECT 1 FROM xray_sampling_rules WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get::<_,bool>(0))?{return Err(invalid("Sampling rule already exists"))}
            let count:i64=db.query_row("SELECT count(*) FROM xray_sampling_rules WHERE account=?1 AND region=?2 AND name<>'Default'",params![ctx.account,ctx.region],|r|r.get(0))?;
            if count >= 25 {
                return Err(Error::new(
                    "RuleLimitExceededException",
                    "At most 25 custom sampling rules are allowed",
                ));
            }
            let tags = tags(input.get("Tags").unwrap_or(&json!([])))?;
            let record = json!({"SamplingRule":rule,"CreatedAt":clock,"ModifiedAt":clock});
            db.execute("INSERT INTO xray_sampling_rules(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,name,record.to_string(),serde_json::to_string(&tags)?])?;
            Ok(json!({"SamplingRuleRecord":record}))
        }
        "UpdateSamplingRule" => {
            let update = input["SamplingRuleUpdate"]
                .as_object()
                .ok_or_else(|| invalid("SamplingRuleUpdate must be an object"))?;
            let name = selected(ctx, &input["SamplingRuleUpdate"])?;
            if name == "Default" {
                return Err(invalid("The Default sampling rule cannot be updated"));
            }
            let mut record = load(db, ctx, &name)?;
            for (key, value) in update {
                if !matches!(key.as_str(), "RuleName" | "RuleARN") {
                    record["SamplingRule"][key] = value.clone()
                }
            }
            validate(&record["SamplingRule"])?;
            record["ModifiedAt"] = json!(clock);
            save(db, ctx, &record)?;
            Ok(json!({"SamplingRuleRecord":record}))
        }
        "DeleteSamplingRule" => {
            let name = selected(ctx, input)?;
            if name == "Default" {
                return Err(invalid("The Default sampling rule cannot be deleted"));
            }
            let record = load(db, ctx, &name)?;
            db.execute(
                "DELETE FROM xray_sampling_rules WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            Ok(json!({"SamplingRuleRecord":record}))
        }
        "GetSamplingRules" => {
            if input.get("NextToken").is_some() {
                return Err(invalid("Invalid NextToken"));
            }
            let mut stmt=db.prepare("SELECT document FROM xray_sampling_rules WHERE account=?1 AND region=?2 ORDER BY json_extract(document,'$.SamplingRule.Priority'),name")?;
            let records = stmt
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            Ok(json!({"SamplingRuleRecords":records}))
        }
        "GetSamplingTargets" => {
            if input.get("SamplingBoostStatisticsDocuments").is_some() {
                return Err(Error::unsupported("X-Ray sampling boost statistics"));
            }
            let records = list(input, "SamplingStatisticsDocuments", 25)?;
            let mut targets = Vec::new();
            let mut rejected = Vec::new();
            for record in records {
                let name = required(record, "RuleName")?;
                for key in ["RequestCount", "SampledCount", "BorrowCount"] {
                    if record.get(key).is_some() && record[key].as_u64().is_none() {
                        return Err(invalid(format!("{key} must be nonnegative")));
                    }
                }
                match load(db,ctx,name) {
                    Ok(record)=>targets.push(json!({"RuleName":name,"FixedRate":record["SamplingRule"]["FixedRate"],"ReservoirQuota":record["SamplingRule"]["ReservoirSize"],"ReservoirQuotaTTL":clock+10.0,"Interval":10})),
                    Err(error) if error.code=="InvalidRequestException"=>rejected.push(json!({"RuleName":name,"ErrorCode":"RuleNotFound","Message":"Sampling rule does not exist"})),
                    Err(error)=>return Err(error),
                }
            }
            let modified:f64=db.query_row("SELECT COALESCE((SELECT modified FROM xray_sampling_state WHERE account=?1 AND region=?2),0)",params![ctx.account,ctx.region],|r|r.get(0))?;
            Ok(
                json!({"SamplingTargetDocuments":targets,"UnprocessedStatistics":rejected,"LastRuleModification":modified}),
            )
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let resource = required(input, "ResourceARN")?;
            let group = if resource.contains(":group/") {
                Some(
                    groups::load(db, ctx, &json!({"GroupARN":resource})).map_err(|_| {
                        Error::new("ResourceNotFoundException", "Resource does not exist")
                    })?,
                )
            } else {
                None
            };
            let (table, name) = if let Some(group) = &group {
                ("xray_groups", required(group, "GroupName")?)
            } else {
                (
                    "xray_sampling_rules",
                    resource
                        .strip_prefix(&arn(ctx, ""))
                        .filter(|s| !s.is_empty() && !s.contains('/'))
                        .ok_or_else(|| {
                            Error::new("ResourceNotFoundException", "Resource does not exist")
                        })?,
                )
            };
            let raw: Option<String> = db
                .query_row(
                    &format!("SELECT tags FROM {table} WHERE account=?1 AND region=?2 AND name=?3"),
                    params![ctx.account, ctx.region, name],
                    |r| r.get(0),
                )
                .optional()?;
            let mut saved: BTreeMap<String, String> =
                serde_json::from_str(&raw.ok_or_else(|| {
                    Error::new("ResourceNotFoundException", "Resource does not exist")
                })?)?;
            if action == "ListTagsForResource" {
                if input.get("NextToken").is_some() {
                    return Err(invalid("Invalid NextToken"));
                }
                return Ok(
                    json!({"Tags":saved.iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
                );
            }
            if action == "TagResource" {
                saved.extend(tags(&input["Tags"])?);
                if saved.len() > 50 {
                    return Err(invalid("At most 50 tags are allowed"));
                }
            } else {
                for key in list(input, "TagKeys", 200)? {
                    saved.remove(
                        key.as_str()
                            .ok_or_else(|| invalid("TagKeys must be strings"))?,
                    );
                }
            }
            db.execute(
                &format!("UPDATE {table} SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3"),
                params![
                    ctx.account,
                    ctx.region,
                    name,
                    serde_json::to_string(&saved)?
                ],
            )?;
            Ok(json!({}))
        }
        _ => unreachable!(),
    };
    let result = result?;
    if matches!(
        action,
        "CreateSamplingRule" | "UpdateSamplingRule" | "DeleteSamplingRule"
    ) {
        db.execute("INSERT INTO xray_sampling_state(account,region,modified) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET modified=max(modified,excluded.modified)",params![ctx.account,ctx.region,clock])?;
    }
    Ok(result)
}
