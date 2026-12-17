//! Native Contributor Insights rule lifecycle shared by log ingestion and reports.
use super::*;
pub(crate) mod ingest;
pub(super) mod report;
pub(super) mod managed;

pub(super) const RETENTION: f64 = 15.0 * 86400.0;
pub(super) fn expire(db: &Connection) -> Result<(), Error> {
    db.execute(
        "DELETE FROM cloudwatch_contributor_events WHERE timestamp<?1",
        [now() - RETENTION],
    )?;
    Ok(())
}
pub(super) fn valid_name(value: &str) -> Result<(), Error> {
    if value.is_empty() || value.len() > 128 || !value.bytes().all(|c| (0x20..=0x7e).contains(&c)) {
        return Err(invalid(
            "RuleName must contain 1 to 128 printable ASCII characters",
        ));
    }
    Ok(())
}
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "Contributor Insights rule does not exist",
    )
}
fn load(db: &Connection, ctx: &Context, name: &str) -> Result<(String, Value), Error> {
    let row=db.query_row("SELECT id,document FROM cloudwatch_contributor_rules WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?.ok_or_else(missing)?;
    Ok((row.0, serde_json::from_str(&row.1)?))
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    expire(db)?;
    match action {
        "PutInsightRule" => put(db, ctx, input),
        "ListManagedInsightRules" => managed::list(db,ctx,input),
        "PutManagedInsightRules" => managed::put(db,ctx,input),
        "DescribeInsightRules" => describe(db, ctx, input),
        "EnableInsightRules" | "DisableInsightRules" | "DeleteInsightRules" => {
            batch(db, ctx, action, input)
        }
        "GetInsightRuleReport" => report::get(db, ctx, input),
        "TagResource" | "UntagResource" | "ListTagsForResource" => tags(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}
fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "RuleName")?;
    valid_name(name)?;
    if let Ok((_,doc))=load(db,ctx,name){if doc["ManagedRule"]==true{return Err(invalid("Provider rules must be changed through their owning service"));}}
    let raw = required(input, "RuleDefinition")?;
    if raw.len() > 8192 || !raw.is_ascii() {
        return Err(invalid(
            "RuleDefinition must contain at most 8192 ASCII characters",
        ));
    }
    let definition: Value = serde_json::from_str(raw)
        .map_err(|e| invalid(format!("Invalid RuleDefinition JSON: {e}")))?;
    ingest::validate(&definition)?;
    let state = match input.get("RuleState") {
        None => "ENABLED",
        Some(v) => v
            .as_str()
            .filter(|v| matches!(*v, "ENABLED" | "DISABLED"))
            .ok_or_else(|| invalid("RuleState must be ENABLED or DISABLED"))?,
    };
    let transformed = input
        .get("ApplyOnTransformedLogs")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("ApplyOnTransformedLogs must be Boolean"))
        })
        .transpose()?
        .unwrap_or(false);
    let tags = dashboards::tags(input.get("Tags"))?;
    let exists=db.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_contributor_rules WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get::<_,bool>(0))?;
    if !exists
        && db.query_row(
            "SELECT count(*) FROM cloudwatch_contributor_rules WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |r| r.get::<_, i64>(0),
        )? >= 100
    {
        return Err(Error::new(
            "LimitExceeded",
            "At most 100 Contributor Insights rules are supported per account and Region",
        ));
    }
    if exists {
        let (id, previous) = load(db, ctx, name)?;
        let old: Value = serde_json::from_str(previous["Definition"].as_str().unwrap())?;
        if old["Contribution"]["Keys"] != definition["Contribution"]["Keys"]
            || old["Contribution"]["ValueOf"] != definition["Contribution"]["ValueOf"]
            || old["AggregateOn"] != definition["AggregateOn"]
        {
            db.execute(
                "DELETE FROM cloudwatch_contributor_events WHERE rule_id=?1",
                [id],
            )?;
        }
    }
    let document = json!({"Name":name,"State":state,"Schema":"CloudWatchLogRule/1","Definition":raw,"ManagedRule":false,"ApplyOnTransformedLogs":transformed});
    db.execute("INSERT INTO cloudwatch_contributor_rules(id,account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,name,document.to_string(),serde_json::to_string(&tags)?])?;
    Ok(json!({}))
}
fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let limit = match input.get("MaxResults") {
        None => 500,
        Some(v) => v
            .as_u64()
            .filter(|v| (1..=500).contains(v))
            .ok_or_else(|| invalid("MaxResults must be 1 to 500"))? as usize,
    };
    let mut filters = input.clone();
    filters.as_object_mut().unwrap().remove("MaxResults");
    let binding = scope(ctx, "DescribeInsightRules", &filters);
    let invalid_token = || Error::new("InvalidNextToken", "Invalid rule pagination token");
    let after = if let Some(raw) = input.get("NextToken") {
        let raw = raw
            .as_str()
            .filter(|v| v.len() <= 4096)
            .ok_or_else(invalid_token)?;
        let cursor: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(raw).map_err(|_| invalid_token())?)
                .map_err(|_| invalid_token())?;
        if cursor["scope"] != binding {
            return Err(invalid_token());
        }
        cursor["after"]
            .as_str()
            .ok_or_else(invalid_token)?
            .to_owned()
    } else {
        String::new()
    };
    let mut stmt=db.prepare("SELECT name,document FROM cloudwatch_contributor_rules WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?4")?;
    let rows = stmt
        .query_map(
            params![ctx.account, ctx.region, after, (limit + 1) as i64],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let rules = rows
        .iter()
        .take(limit)
        .map(|(_, raw)| serde_json::from_str::<Value>(raw))
        .collect::<Result<Vec<_>, _>>()?;
    let mut result = json!({"InsightRules":rules});
    if rows.len() > limit {
        result["NextToken"] = json!(
            URL_SAFE_NO_PAD.encode(json!({"scope":binding,"after":rows[limit-1].0}).to_string())
        );
    }
    Ok(result)
}
fn batch(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let names = input["RuleNames"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("RuleNames must be a nonempty array"))?;
    for name in names {
        valid_name(
            name.as_str()
                .ok_or_else(|| invalid("RuleNames must contain strings"))?,
        )?;
    }
    let mut failures = Vec::new();
    let mut seen = HashSet::new();
    for name in names {
        let name = name.as_str().unwrap();
        if !seen.insert(name) {
            continue;
        }
        let (id, mut document) = match load(db, ctx, name) {
            Ok(value) => value,
            Err(error) if error.code == "ResourceNotFoundException" => {
                failures.push(json!({"FailureResource":name,"ExceptionType":"ResourceNotFoundException","FailureCode":"ResourceNotFoundException","FailureDescription":error.message}));
                continue;
            }
            Err(error) => return Err(error),
        };
        if document["ManagedRule"] == true && document.get("TemplateName").is_none() {
            failures.push(json!({"FailureResource":name,"ExceptionType":"InvalidParameterValueException","FailureCode":"InvalidParameterValue","FailureDescription":"Built-in rules cannot be modified"}));
            continue;
        }
        if action == "DeleteInsightRules" {
            db.execute("DELETE FROM cloudwatch_contributor_rules WHERE id=?1", [id])?;
        } else {
            document["State"] = json!(if action == "EnableInsightRules" {
                "ENABLED"
            } else {
                "DISABLED"
            });
            db.execute(
                "UPDATE cloudwatch_contributor_rules SET document=?2 WHERE id=?1",
                params![id, document.to_string()],
            )?;
        }
    }
    Ok(json!({"Failures":failures}))
}
fn tags(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let prefix = format!(
        "arn:{}:cloudwatch:{}:{}:insight-rule/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = required(input, "ResourceARN")?
        .strip_prefix(&prefix)
        .ok_or_else(missing)?;
    valid_name(name)?;
    let raw=db.query_row("SELECT tags FROM cloudwatch_contributor_rules WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|r.get::<_,String>(0)).optional()?.ok_or_else(missing)?;
    let mut tags: BTreeMap<String, String> = serde_json::from_str(&raw)?;
    if action == "ListTagsForResource" {
        return Ok(
            json!({"Tags":tags.iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
        );
    }
    if action == "TagResource" {
        tags.extend(dashboards::tags(input.get("Tags"))?);
        if tags.len() > 50 {
            return Err(invalid("At most 50 tags are allowed"));
        }
    } else {
        let keys = input["TagKeys"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 50)
            .ok_or_else(|| invalid("TagKeys requires 1 to 50 keys"))?;
        for key in keys {
            tags.remove(
                key.as_str()
                    .ok_or_else(|| invalid("TagKeys must contain strings"))?,
            );
        }
    }
    db.execute("UPDATE cloudwatch_contributor_rules SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,serde_json::to_string(&tags)?])?;
    Ok(json!({}))
}

/// Native service providers share the rule catalog and report engine, without
/// pretending their observations originated from CloudWatch Logs.
pub(crate) fn create_provider(
    db: &Connection,
    ctx: &Context,
    name: &str,
    definition: &Value,
) -> Result<String, Error> {
    valid_name(name)?;
    if load(db, ctx, name).is_ok() {
        return Err(invalid("Contributor rule already exists"));
    }
    let count: i64 = db.query_row(
        "SELECT count(*) FROM cloudwatch_contributor_rules WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region],
        |r| r.get(0),
    )?;
    if count >= 100 {
        return Err(Error::new(
            "LimitExceeded",
            "Contributor Insights rule quota exceeded",
        ));
    }
    let id = uuid::Uuid::new_v4().to_string();
    let doc = json!({"Name":name,"State":"ENABLED","Schema":"DynamoDBContributorInsightsRule/1","Definition":definition.to_string(),"ManagedRule":true,"ApplyOnTransformedLogs":false});
    db.execute("INSERT INTO cloudwatch_contributor_rules(id,account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5,'{}')",params![id,ctx.account,ctx.region,name,doc.to_string()])?;
    Ok(id)
}
pub(crate) fn delete_provider(db: &Connection, id: &str) -> Result<(), Error> {
    db.execute("DELETE FROM cloudwatch_contributor_rules WHERE id=?1 AND json_extract(document,'$.ManagedRule')=1",[id])?;
    Ok(())
}
pub(crate) fn observe_provider(
    db: &Connection,
    id: &str,
    keys: &[String],
    value: f64,
) -> Result<(), Error> {
    db.execute("INSERT INTO cloudwatch_contributor_events(rule_id,timestamp,keys,value) SELECT id,?2,?3,?4 FROM cloudwatch_contributor_rules WHERE id=?1 AND json_extract(document,'$.ManagedRule')=1 AND json_extract(document,'$.State')='ENABLED'",params![id,now(),serde_json::to_string(keys)?,value])?;
    Ok(())
}
