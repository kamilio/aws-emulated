use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeResourcePolicies" {
        return describe(db, ctx, input);
    }
    let resource = resource(input)?;
    let name = text(input, "policyName")?;
    if name.is_some_and(|v| v.trim().is_empty()) {
        return Err(invalid("policyName must not be blank"));
    }
    let expected = text(input, "expectedRevisionId")?;
    if expected == Some("") {
        return Err(invalid("expectedRevisionId must not be empty"));
    }
    let (scope, key, group_id) = if let Some(arn) = &resource {
        let (id, document) = group(db, ctx, arn)?;
        (
            "RESOURCE",
            required(&document, "logGroupName")?.to_owned(),
            Some(id),
        )
    } else {
        if expected.is_some() {
            return Err(invalid("expectedRevisionId requires resourceArn"));
        }
        (
            "ACCOUNT",
            name.ok_or_else(|| invalid("policyName is required"))?
                .to_owned(),
            None,
        )
    };
    let saved: Option<String> = db.query_row(
        "SELECT document FROM logs_resource_policies WHERE account=?1 AND region=?2 AND scope=?3 AND name=?4",
        params![ctx.account, ctx.region, scope, key], |r| r.get(0),
    ).optional()?;
    let saved = saved
        .map(|v| serde_json::from_str::<Value>(&v))
        .transpose()?;
    if action == "DeleteResourcePolicy"
        && saved
            .as_ref()
            .is_none_or(|v| name.is_some_and(|n| v["policyName"] != n))
    {
        return Err(missing());
    }
    if resource.is_some() {
        match (&saved, expected) {
            (None, None) => {}
            (None, Some(_)) => {
                return Err(invalid(
                    "A new resource policy must not specify expectedRevisionId",
                ));
            }
            (Some(_), None) => {
                return Err(invalid(
                    "expectedRevisionId is required for an existing resource policy",
                ));
            }
            (Some(value), Some(revision)) if value["revisionId"] != revision => {
                if !issued(db, ctx, revision)? {
                    return Err(invalid("expectedRevisionId was not issued by this service"));
                }
                return Err(Error::new(
                    "OperationAbortedException",
                    "The resource policy revision has changed",
                ));
            }
            _ => {}
        }
    }
    if action == "DeleteResourcePolicy" {
        db.execute("DELETE FROM logs_resource_policies WHERE account=?1 AND region=?2 AND scope=?3 AND name=?4",
            params![ctx.account,ctx.region,scope,key])?;
        return Ok(json!({}));
    }
    let policy =
        text(input, "policyDocument")?.ok_or_else(|| invalid("policyDocument is required"))?;
    if !(1..=51200).contains(&policy.chars().count()) {
        return Err(invalid(
            "policyDocument must contain 1 through 51200 characters",
        ));
    }
    if !serde_json::from_str::<Value>(policy).is_ok_and(|v| v.is_object()) {
        return Err(invalid("policyDocument must be a JSON object"));
    }
    if scope == "ACCOUNT" && saved.is_none() {
        let count: i64 = db.query_row("SELECT count(*) FROM logs_resource_policies WHERE account=?1 AND region=?2 AND scope='ACCOUNT'",
            params![ctx.account,ctx.region], |r|r.get(0))?;
        if count >= 10 {
            return Err(Error::new(
                "LimitExceededException",
                "At most 10 account resource policies are allowed",
            ));
        }
    }
    let mut document = json!({"policyDocument":policy,"lastUpdatedTime":now(),"policyScope":scope});
    if let Some(name) = name {
        document["policyName"] = json!(name);
    }
    if let Some(resource) = resource {
        document["resourceArn"] = json!(resource);
        document["revisionId"] = json!(revision(db, ctx)?);
    }
    db.execute("INSERT INTO logs_resource_policies(account,region,scope,name,document,group_id) VALUES(?1,?2,?3,?4,?5,?6)
        ON CONFLICT(account,region,scope,name) DO UPDATE SET document=excluded.document",
        params![ctx.account,ctx.region,scope,key,document.to_string(),group_id])?;
    let mut response = json!({"resourcePolicy":document});
    if scope == "RESOURCE" {
        response["revisionId"] = response["resourcePolicy"]["revisionId"].clone();
    }
    Ok(response)
}

fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let selected = text(input, "policyScope")?.unwrap_or("ACCOUNT");
    if !matches!(selected, "ACCOUNT" | "RESOURCE") {
        return Err(invalid("policyScope must be ACCOUNT or RESOURCE"));
    }
    let resource = resource(input)?;
    let mut statement = db.prepare("SELECT name,document FROM logs_resource_policies WHERE account=?1 AND region=?2 AND scope=?3 ORDER BY name")?;
    let rows = statement.query_map(params![ctx.account, ctx.region, selected], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut values = Vec::new();
    for row in rows {
        let (key, document) = row?;
        let document: Value = serde_json::from_str(&document)?;
        if resource
            .as_ref()
            .is_none_or(|arn| document["resourceArn"] == *arn)
        {
            values.push((key, document));
        }
    }
    page(
        ctx,
        "DescribeResourcePolicies",
        input,
        "",
        values,
        "resourcePolicies",
        false,
    )
}

// AWS JSON optional parameters may be explicitly null.
fn text<'a>(input: &'a Value, key: &str) -> Result<Option<&'a str>, Error> {
    match input.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(Some)
            .ok_or_else(|| invalid(format!("{key} must be a string"))),
    }
}

fn resource(input: &Value) -> Result<Option<String>, Error> {
    let Some(arn) = text(input, "resourceArn")? else {
        return Ok(None);
    };
    let arn = arn.strip_suffix(":*").unwrap_or(arn);
    let parts: Vec<_> = arn.splitn(7, ':').collect();
    if parts.len() != 7
        || parts[0] != "arn"
        || parts[1].is_empty()
        || parts[2] != "logs"
        || parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || parts[5] != "log-group"
    {
        return Err(invalid("resourceArn must be a log group ARN"));
    }
    valid_group(parts[6])?;
    Ok(Some(arn.to_owned()))
}

fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "The specified resource policy does not exist",
    )
}

// A scope keeps its issued range after policy/group deletion. This distinguishes
// stale revisions from invalid values without retaining every previous document.
fn revision(db: &Connection, ctx: &Context) -> Result<String, Error> {
    let (prefix, issued): (String, i64) = db.query_row(
        "INSERT INTO logs_resource_policy_revisions(account,region,prefix,issued) VALUES(?1,?2,?3,1)
         ON CONFLICT(account,region) DO UPDATE SET issued=issued+1 RETURNING prefix,issued",
        params![ctx.account,ctx.region,uuid::Uuid::new_v4().to_string()],
        |r| Ok((r.get(0)?,r.get(1)?)),
    )?;
    Ok(format!("{prefix}/{issued}"))
}

fn issued(db: &Connection, ctx: &Context, revision: &str) -> Result<bool, Error> {
    let saved: Option<(String,i64)> = db.query_row(
        "SELECT prefix,issued FROM logs_resource_policy_revisions WHERE account=?1 AND region=?2",
        params![ctx.account,ctx.region], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    Ok(saved.is_some_and(|(prefix, maximum)| {
        revision
            .strip_prefix(&format!("{prefix}/"))
            .is_some_and(|suffix| {
                suffix.parse::<i64>().is_ok_and(|number| {
                    number > 0 && number <= maximum && number.to_string() == suffix
                })
            })
    }))
}
