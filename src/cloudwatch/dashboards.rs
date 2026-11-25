use super::{
    Connection, Context, Error, OptionalExtension, Value, invalid, json, now, params, required,
    text,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::collections::BTreeMap;

fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 255
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return Err(invalid(
            "DashboardName must contain 1 to 255 letters, digits, hyphens or underscores",
        ));
    }
    Ok(())
}
fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:cloudwatch::{}:dashboard/{name}",
        ctx.partition(),
        ctx.account
    )
}
fn missing(code: &str) -> Error {
    let mut error = Error::new(code, "The specified dashboard does not exist");
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
pub(super) fn tags(value: Option<&Value>) -> Result<BTreeMap<String, String>, Error> {
    let mut tags = BTreeMap::new();
    if let Some(value) = value {
        for tag in value
            .as_array()
            .filter(|v| v.len() <= 50)
            .ok_or_else(|| invalid("Tags must contain at most 50 entries"))?
        {
            let key = text(tag, "Key", 128)?;
            if key.to_ascii_lowercase().starts_with("aws:") {
                return Err(invalid("The aws: tag prefix is reserved"));
            }
            let value = tag["Value"]
                .as_str()
                .filter(|v| v.len() <= 256)
                .ok_or_else(|| invalid("Tag Value must be a string of at most 256 characters"))?;
            if tags.insert(key, value.to_owned()).is_some() {
                return Err(invalid("Duplicate tag keys"));
            }
        }
    }
    Ok(tags)
}
fn body_error(path: &str, message: &str) -> Error {
    let mut error = Error::new("InvalidParameterInput", "The dashboard body is invalid");
    error.details.insert(
        "dashboardValidationMessages".into(),
        json!([{"DataPath":path,"Message":message}]),
    );
    error
}
fn validate_body(body: &str) -> Result<(), Error> {
    if body.len() > 1024 * 1024 {
        return Err(body_error("/", "DashboardBody exceeds 1 MiB"));
    }
    let parsed: Value = serde_json::from_str(body)
        .map_err(|_| body_error("/", "DashboardBody must be valid JSON"))?;
    if !parsed.is_object() {
        return Err(body_error("/", "DashboardBody must be an object"));
    }
    if let Some(widgets) = parsed.get("widgets") {
        let widgets = widgets
            .as_array()
            .filter(|v| v.len() <= 500)
            .ok_or_else(|| body_error("/widgets", "widgets must contain at most 500 entries"))?;
        for (index, widget) in widgets.iter().enumerate() {
            let path = format!("/widgets/{index}");
            if !widget["type"]
                .as_str()
                .is_some_and(|v| matches!(v, "metric" | "text" | "log" | "alarm" | "explorer"))
                || !widget["properties"].is_object()
            {
                return Err(body_error(
                    &path,
                    "Each widget requires a supported type and properties object",
                ));
            }
            for (field, min, max) in [
                ("x", 0, 23),
                ("y", 0, i64::MAX),
                ("width", 1, 24),
                ("height", 1, 1000),
            ] {
                if widget
                    .get(field)
                    .is_some_and(|v| !v.as_i64().is_some_and(|v| (min..=max).contains(&v)))
                {
                    return Err(body_error(
                        &format!("{path}/{field}"),
                        "Invalid widget position or size",
                    ));
                }
            }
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
    match action {
        "PutDashboard" => {
            let dashboard = required(input, "DashboardName")?;
            name(dashboard)?;
            let body = required(input, "DashboardBody")?;
            validate_body(body)?;
            let tags = tags(input.get("Tags"))?;
            db.execute("INSERT INTO cloudwatch_dashboards(account,partition,name,body,modified,tags) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(account,partition,name) DO UPDATE SET body=excluded.body,modified=excluded.modified",params![ctx.account,ctx.partition(),dashboard,body,now(),serde_json::to_string(&tags)?])?;
            Ok(json!({"DashboardValidationMessages":[]}))
        }
        "GetDashboard" => {
            let dashboard = required(input, "DashboardName")?;
            name(dashboard)?;
            let body:Option<String>=db.query_row("SELECT body FROM cloudwatch_dashboards WHERE account=?1 AND partition=?2 AND name=?3",params![ctx.account,ctx.partition(),dashboard],|r|r.get(0)).optional()?;
            Ok(
                json!({"DashboardName":dashboard,"DashboardBody":body.ok_or_else(||missing("ResourceNotFound"))?,"DashboardArn":arn(ctx,dashboard)}),
            )
        }
        "DeleteDashboards" => {
            let names = input["DashboardNames"]
                .as_array()
                .filter(|v| !v.is_empty() && v.len() <= 100)
                .ok_or_else(|| invalid("DashboardNames must contain 1 to 100 names"))?;
            for value in names {
                name(
                    value
                        .as_str()
                        .ok_or_else(|| invalid("Invalid dashboard name"))?,
                )?;
            }
            for value in names {
                db.execute("DELETE FROM cloudwatch_dashboards WHERE account=?1 AND partition=?2 AND name=?3",params![ctx.account,ctx.partition(),value.as_str().expect("validated name")])?;
            }
            Ok(json!({}))
        }
        "ListDashboards" => {
            let prefix = input
                .get("DashboardNamePrefix")
                .map(|v| {
                    v.as_str()
                        .filter(|v| v.len() <= 255)
                        .ok_or_else(|| invalid("Invalid dashboard prefix"))
                })
                .transpose()?
                .unwrap_or("");
            let scope = json!([ctx.account, ctx.partition(), prefix]);
            let mut after = String::new();
            if let Some(token) = input.get("NextToken") {
                let error = || invalid("Invalid NextToken for this dashboard list");
                let bytes = URL_SAFE_NO_PAD
                    .decode(
                        token
                            .as_str()
                            .filter(|v| v.len() <= 4096)
                            .ok_or_else(error)?,
                    )
                    .map_err(|_| error())?;
                let token: Value = serde_json::from_slice(&bytes).map_err(|_| error())?;
                if token["scope"] != scope {
                    return Err(error());
                }
                after = token["after"].as_str().ok_or_else(error)?.to_owned();
            }
            let mut statement=db.prepare("SELECT name,body,modified FROM cloudwatch_dashboards WHERE account=?1 AND partition=?2 AND name>?3 AND substr(name,1,length(?4))=?4 ORDER BY name LIMIT 1001")?;
            let mut entries=statement.query_map(params![ctx.account,ctx.partition(),after,prefix],|r|{
                let name:String=r.get(0)?;let body:String=r.get(1)?;
                Ok(json!({"DashboardName":name,"DashboardArn":arn(ctx,&name),"Size":body.len(),"LastModified":r.get::<_,f64>(2)?}))
            })?.collect::<Result<Vec<_>,_>>()?;
            let more = entries.len() > 1000;
            entries.truncate(1000);
            let mut result = json!({"DashboardEntries":entries});
            if more {
                result["NextToken"]=json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":entries.last().expect("page")["DashboardName"]}).to_string()));
            }
            Ok(result)
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let resource = required(input, "ResourceARN")?;
            let dashboard = resource
                .strip_prefix(&format!(
                    "arn:{}:cloudwatch::{}:dashboard/",
                    ctx.partition(),
                    ctx.account
                ))
                .ok_or_else(|| missing("ResourceNotFoundException"))?;
            name(dashboard)?;
            let saved:Option<String>=db.query_row("SELECT tags FROM cloudwatch_dashboards WHERE account=?1 AND partition=?2 AND name=?3",params![ctx.account,ctx.partition(),dashboard],|r|r.get(0)).optional()?;
            let mut current: BTreeMap<String, String> =
                serde_json::from_str(&saved.ok_or_else(|| missing("ResourceNotFoundException"))?)?;
            if action == "ListTagsForResource" {
                return Ok(
                    json!({"Tags":current.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()}),
                );
            }
            if action == "TagResource" {
                if input.get("Tags").is_none() {
                    return Err(invalid("Tags is required"));
                }
                current.extend(tags(input.get("Tags"))?);
                if current.len() > 50 {
                    return Err(invalid("A dashboard can have at most 50 tags"));
                }
            } else {
                let keys = input["TagKeys"]
                    .as_array()
                    .filter(|v| v.len() <= 50)
                    .ok_or_else(|| invalid("TagKeys must contain at most 50 keys"))?;
                for key in keys {
                    current.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            db.execute("UPDATE cloudwatch_dashboards SET tags=?4 WHERE account=?1 AND partition=?2 AND name=?3",params![ctx.account,ctx.partition(),dashboard,serde_json::to_string(&current)?])?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
