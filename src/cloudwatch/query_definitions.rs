//! Saved expressions are opaque until a caller executes them with GetMetricData.
use super::*;
use std::collections::BTreeMap;

fn identifier(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || v == b'-')
    {
        return Err(invalid(
            "Id must contain 1 to 64 letters, digits or hyphens",
        ));
    }
    Ok(())
}
fn missing() -> Error {
    let mut error = Error::new(
        "ResourceNotFoundException",
        "The metric data query definition does not exist",
    );
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
fn arn(ctx: &Context, id: &str) -> String {
    format!(
        "arn:{}:cloudwatch:{}:{}:metric-query-definition/{id}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn get(db: &Connection, ctx: &Context, id: &str) -> Result<Option<Value>, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM cloudwatch_query_definitions WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
    raw.map(|v| serde_json::from_str(&v).map_err(Into::into))
        .transpose()
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListMetricDataQueryDefinitions" {
        let limit = input.get("MaxResults").map_or(Ok(100), |v| {
            v.as_u64()
                .filter(|v| (1..=100).contains(v))
                .ok_or_else(|| invalid("MaxResults must be 1 to 100"))
        })?;
        let scope = scope(ctx, action, &json!({}));
        let mut after = String::new();
        if let Some(token) = input.get("NextToken") {
            let error = || invalid("Invalid NextToken for metric data query definitions");
            let bytes = URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(error)?)
                .map_err(|_| error())?;
            let token: Value = serde_json::from_slice(&bytes).map_err(|_| error())?;
            if token["scope"] != scope {
                return Err(error());
            }
            after = token["after"].as_str().ok_or_else(error)?.to_owned();
            identifier(&after)?;
        }
        let mut stmt=db.prepare("SELECT id,document FROM cloudwatch_query_definitions WHERE account=?1 AND region=?2 AND id>?3 ORDER BY id LIMIT ?4")?;
        let mut entries = stmt
            .query_map(
                params![ctx.account, ctx.region, after, (limit + 1) as i64],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let more = entries.len() > limit as usize;
        entries.truncate(limit as usize);
        let mut items = vec![];
        for (_, raw) in &entries {
            let document: Value = serde_json::from_str(raw)?;
            items.push(json!({"Id":document["Id"],"Path":document["Path"],"Type":document["Type"],"UpdatedAt":document["UpdatedAt"]}));
        }
        let mut result = json!({"Items":items});
        if more {
            result["NextToken"] = json!(URL_SAFE_NO_PAD.encode(
                json!({"scope":scope,"after":entries.last().expect("nonempty page").0}).to_string()
            ));
        }
        return Ok(result);
    }
    if matches!(
        action,
        "TagResource" | "UntagResource" | "ListTagsForResource"
    ) {
        let resource = required(input, "ResourceARN")?;
        let prefix = arn(ctx, "");
        let id = resource.strip_prefix(&prefix).ok_or_else(missing)?;
        identifier(id)?;
        let raw:Option<String>=db.query_row("SELECT tags FROM cloudwatch_query_definitions WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
        let mut tags: BTreeMap<String, String> = serde_json::from_str(&raw.ok_or_else(missing)?)?;
        if action == "ListTagsForResource" {
            return Ok(
                json!({"Tags":tags.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()}),
            );
        }
        if action == "TagResource" {
            if input.get("Tags").is_none() {
                return Err(invalid("Tags is required"));
            }
            tags.extend(dashboards::tags(input.get("Tags"))?);
            if tags.len() > 50 {
                return Err(invalid("A definition can have at most 50 tags"));
            }
        } else {
            for key in input["TagKeys"]
                .as_array()
                .filter(|v| v.len() <= 50)
                .ok_or_else(|| invalid("Invalid TagKeys"))?
            {
                let key = key
                    .as_str()
                    .filter(|v| !v.is_empty() && v.chars().count() <= 128)
                    .ok_or_else(|| invalid("Invalid tag key"))?;
                tags.remove(key);
            }
        }
        db.execute("UPDATE cloudwatch_query_definitions SET tags=?4 WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id,serde_json::to_string(&tags)?])?;
        return Ok(json!({}));
    }
    if action == "PutMetricDataQueryDefinition" {
        let path = required(input, "Path")?;
        static ALLOWED: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
            regex::Regex::new(r"^[\p{L}\p{M}\p{N}\p{P}\p{S}\p{Zs}]+$").expect("definition path")
        });
        if path.len() > 1015
            || path.starts_with('/')
            || path.ends_with('/')
            || path.contains("//")
            || !ALLOWED.is_match(path)
        {
            return Err(invalid(
                "Path must contain 1 to 1015 UTF-8 bytes without empty folders or control characters",
            ));
        }
        let expression = required(input, "Expression")?;
        if expression.is_empty() || expression.chars().count() > 65536 {
            return Err(invalid("Expression must contain 1 to 65536 characters"));
        }
        let kind = required(input, "Type")?;
        if !matches!(kind, "SQL" | "PROMQL" | "METRIC_MATH") {
            return Err(invalid("Type must be SQL, PROMQL or METRIC_MATH"));
        }
        let update = input.get("Id");
        let id = if let Some(id) = update {
            let id = id.as_str().ok_or_else(|| invalid("Invalid Id"))?;
            identifier(id)?;
            id.to_owned()
        } else {
            uuid::Uuid::new_v4().to_string()
        };
        let old = if update.is_some() {
            Some(get(db, ctx, &id)?.ok_or_else(missing)?)
        } else {
            None
        };
        let conflict:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_query_definitions WHERE account=?1 AND region=?2 AND path=?3 AND id!=?4)",params![ctx.account,ctx.region,path,id],|r|r.get(0))?;
        if conflict {
            let mut error = Error::new(
                "ConflictException",
                "Another metric data query definition already uses this path",
            );
            error.status = axum::http::StatusCode::CONFLICT;
            return Err(error);
        }
        if old.is_none() {
            let count: i64 = db.query_row(
                "SELECT count(*) FROM cloudwatch_query_definitions WHERE account=?1 AND region=?2",
                params![ctx.account, ctx.region],
                |r| r.get(0),
            )?;
            if count >= 1000 {
                return Err(Error::new(
                    "LimitExceededException",
                    "At most 1000 metric data query definitions are allowed",
                ));
            }
        }
        let clock = now();
        let document = json!({"Id":id,"Arn":arn(ctx,&id),"Path":path,"Expression":expression,"Type":kind,"CreatedAt":old.as_ref().map(|v|v["CreatedAt"].clone()).unwrap_or(json!(clock)),"UpdatedAt":clock});
        // Tags on update are intentionally ignored, as specified by this API.
        let tags = if old.is_none() {
            dashboards::tags(input.get("Tags"))?
        } else {
            BTreeMap::new()
        };
        db.execute("INSERT INTO cloudwatch_query_definitions(account,region,id,path,document,tags) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,id) DO UPDATE SET path=excluded.path,document=excluded.document",params![ctx.account,ctx.region,id,path,document.to_string(),serde_json::to_string(&tags)?])?;
        return Ok(document);
    }
    let id = required(input, "Id")?;
    identifier(id)?;
    match action {
        "GetMetricDataQueryDefinition" => get(db, ctx, id)?.ok_or_else(missing),
        "DeleteMetricDataQueryDefinition" => {
            db.execute(
                "DELETE FROM cloudwatch_query_definitions WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
