use super::*;
use sha2::{Digest, Sha256};

pub(super) fn ensure_default(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let arn = format!(
        "arn:{}:xray:{}:{}:group/Default",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let doc = json!({"GroupName":"Default","GroupARN":arn,"FilterExpression":"","InsightsConfiguration":{"InsightsEnabled":false,"NotificationsEnabled":false}});
    db.execute("INSERT OR IGNORE INTO xray_groups(account,region,name,arn,document,tags) VALUES(?1,?2,'Default',?3,?4,'{}')",params![ctx.account,ctx.region,arn,doc.to_string()])?;
    Ok(())
}
pub(super) fn load(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    ensure_default(db, ctx)?;
    let name = input
        .get("GroupName")
        .map(|_| required(input, "GroupName"))
        .transpose()?;
    let arn = input
        .get("GroupARN")
        .map(|_| required(input, "GroupARN"))
        .transpose()?;
    if name.is_none() && arn.is_none() {
        return Err(invalid("GroupName or GroupARN is required"));
    }
    let raw: Option<String> = db.query_row("SELECT document FROM xray_groups WHERE account=?1 AND region=?2 AND (?3 IS NULL OR name=?3) AND (?4 IS NULL OR arn=?4)",params![ctx.account,ctx.region,name,arn],|r|r.get(0)).optional()?;
    serde_json::from_str(
        &raw.ok_or_else(|| invalid("Group does not exist or identifiers do not match"))?,
    )
    .map_err(Into::into)
}
fn configure(doc: &mut Value, input: &Value) -> Result<(), Error> {
    if let Some(value) = input.get("FilterExpression") {
        let expression = value
            .as_str()
            .ok_or_else(|| invalid("FilterExpression must be a string"))?;
        if filter::parse(expression)?.needs_groups() {
            return Err(invalid("Group filters cannot reference another group"));
        }
        if doc["GroupName"] == "Default" && !expression.is_empty() {
            return Err(invalid("The Default group filter cannot be changed"));
        }
        doc["FilterExpression"] = value.clone();
    }
    if let Some(config) = input.get("InsightsConfiguration") {
        let config = config
            .as_object()
            .ok_or_else(|| invalid("InsightsConfiguration must be an object"))?;
        for (key, value) in config {
            if !matches!(key.as_str(), "InsightsEnabled" | "NotificationsEnabled")
                || !value.is_boolean()
            {
                return Err(invalid("Invalid insights configuration"));
            }
            doc["InsightsConfiguration"][key] = value.clone();
        }
        if doc["InsightsConfiguration"]["NotificationsEnabled"] == true
            && doc["InsightsConfiguration"]["InsightsEnabled"] != true
        {
            return Err(invalid(
                "Insights notifications require insights to be enabled",
            ));
        }
        if doc["InsightsConfiguration"]["NotificationsEnabled"] == true {
            return Err(Error::unsupported("X-Ray insights notifications"));
        }
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    ensure_default(db, ctx)?;
    if action == "GetGroups" {
        let digest = Sha256::digest(
            json!([ctx.account, ctx.region, "groups"])
                .to_string()
                .as_bytes(),
        );
        let scope = json!(URL_SAFE_NO_PAD.encode(&digest[..8]));
        let after = cursor(input, &scope)?
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| invalid("Invalid NextToken"))
            })
            .transpose()?;
        let mut stmt = db.prepare("SELECT name,document FROM xray_groups WHERE account=?1 AND region=?2 AND (?3 IS NULL OR name>?3) ORDER BY name LIMIT 26")?;
        let rows = stmt
            .query_map(params![ctx.account, ctx.region, after], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let groups = rows
            .iter()
            .take(25)
            .map(|(_, raw)| serde_json::from_str::<Value>(raw))
            .collect::<Result<Vec<_>, _>>()?;
        let mut result = json!({"Groups":groups});
        if rows.len() > 25 {
            result["NextToken"] = token(&scope, &json!(rows[24].0));
        }
        return Ok(result);
    }
    if action == "CreateGroup" {
        let name = required(input, "GroupName")?;
        if name == "Default"
            || name.len() > 32
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(invalid("Invalid or reserved group name"));
        }
        let exists: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM xray_groups WHERE account=?1 AND region=?2 AND name=?3)",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )?;
        if exists {
            return Err(invalid("Group already exists"));
        }
        let arn = format!(
            "arn:{}:xray:{}:{}:group/{}/{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            name,
            uuid::Uuid::new_v4().simple()
        );
        let mut doc = json!({"GroupName":name,"GroupARN":arn,"FilterExpression":"","InsightsConfiguration":{"InsightsEnabled":false,"NotificationsEnabled":false}});
        configure(&mut doc, input)?;
        let tags = sampling::tags(input.get("Tags").unwrap_or(&json!([])))?;
        db.execute("INSERT INTO xray_groups(account,region,name,arn,document,tags) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,name,arn,doc.to_string(),serde_json::to_string(&tags)?])?;
        return Ok(json!({"Group":doc}));
    }
    let mut doc = load(db, ctx, input)?;
    let name = required(&doc, "GroupName")?.to_owned();
    if action == "DeleteGroup" {
        if name == "Default" {
            return Err(invalid("The Default group cannot be deleted"));
        }
        db.execute(
            "DELETE FROM xray_groups WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
        )?;
        return Ok(json!({}));
    }
    if action == "UpdateGroup" {
        let before = doc["FilterExpression"].clone();
        configure(&mut doc, input)?;
        db.execute("UPDATE xray_groups SET document=?4,version=version+?5 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,doc.to_string(),i64::from(before != doc["FilterExpression"])])?;
    }
    Ok(json!({"Group":doc}))
}
pub(super) fn ingest(db: &Connection, ctx: &Context, summaries: &[(Value,Vec<traces::Segment>)]) -> Result<(), Error> {
    let mut stmt = db.prepare("SELECT name,document,version FROM xray_groups WHERE account=?1 AND region=?2 AND (name!='Default' OR json_extract(document,'$.InsightsConfiguration.InsightsEnabled')=1)")?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (name, raw, version) in rows {
        let doc: Value = serde_json::from_str(&raw)?;
        let filter = filter::parse(required(&doc, "FilterExpression").unwrap_or(""))?;
        for (summary, nodes) in summaries {
            if filter.matches(summary) {
                if doc["InsightsConfiguration"]["InsightsEnabled"] == true {
                    insights::observe(db, ctx, &doc, required(summary,"Id")?, nodes)?;
                }
                if name == "Default" { continue; }
                db.execute("INSERT OR IGNORE INTO xray_group_traces(account,region,group_name,trace,version) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,name,summary["Id"].as_str(),version])?;
            }
        }
    }
    Ok(())
}
pub(super) fn annotate(db: &Connection, ctx: &Context, summary: &mut Value) -> Result<(), Error> {
    let mut stmt = db.prepare("SELECT name,arn FROM xray_groups WHERE account=?1 AND region=?2 AND (name='Default' OR name IN (SELECT group_name FROM xray_group_traces WHERE account=?1 AND region=?2 AND trace=?3))")?;
    let rows = stmt
        .query_map(
            params![ctx.account, ctx.region, summary["Id"].as_str()],
            |r| Ok(json!({"name":r.get::<_,String>(0)?,"arn":r.get::<_,String>(1)?})),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    summary["_Groups"] = json!(rows);
    Ok(())
}
