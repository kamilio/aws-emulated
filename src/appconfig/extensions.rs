use super::*;
mod hooks;
pub(super) use hooks::{check, notify};

const POINTS: &[&str] = &[
    "PRE_CREATE_HOSTED_CONFIGURATION_VERSION",
    "PRE_START_DEPLOYMENT",
    "AT_DEPLOYMENT_TICK",
    "ON_DEPLOYMENT_START",
    "ON_DEPLOYMENT_STEP",
    "ON_DEPLOYMENT_BAKING",
    "ON_DEPLOYMENT_COMPLETE",
    "ON_DEPLOYMENT_ROLLED_BACK",
];
fn arn(ctx: &Context, key: &str) -> String {
    format!(
        "arn:{}:appconfig:{}:{}:{key}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn named(value: &str) -> bool {
    !value.is_empty()
        && value.chars().count() <= 64
        && !value
            .chars()
            .any(|c| matches!(c, '\\' | '/' | '#' | ':' | '\n'))
}
fn description(doc: &Value) -> Result<(), Error> {
    if doc
        .get("Description")
        .is_some_and(|v| !v.as_str().is_some_and(|s| s.chars().count() <= 1024))
    {
        return Err(invalid("Invalid Description"));
    }
    Ok(())
}
fn validate(doc: &Value) -> Result<(), Error> {
    if !named(required(doc, "Name")?) {
        return Err(invalid("Invalid extension name"));
    }
    description(doc)?;
    let actions = doc["Actions"]
        .as_object()
        .filter(|v| (1..=5).contains(&v.len()))
        .ok_or_else(|| invalid("Actions requires 1 to 5 action points"))?;
    for (point, actions) in actions {
        if !POINTS.contains(&point.as_str()) {
            return Err(invalid("Unknown action point"));
        }
        let actions = actions
            .as_array()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Each action point requires exactly one action"))?;
        let action = &actions[0];
        if !named(required(action, "Name")?) {
            return Err(invalid("Invalid action name"));
        }
        description(action)?;
        let target = required(action, "Uri")?;
        let p = target.splitn(6, ':').collect::<Vec<_>>();
        if p.len() != 6
            || p[0] != "arn"
            || !p[1].starts_with("aws")
            || !matches!(p[2], "lambda" | "sqs" | "sns" | "events")
            || p[3].is_empty()
            || p[4].len() != 12
            || !p[4].bytes().all(|b| b.is_ascii_digit())
            || p[5].is_empty()
            || target.len() > 2048
        {
            return Err(invalid(
                "Action Uri must be a Lambda, SQS, SNS or EventBridge ARN",
            ));
        }
        if p[2] == "lambda"
            && !p[5]
                .strip_prefix("function:")
                .is_some_and(|v| !v.is_empty())
            || p[2] == "events"
                && !p[5]
                    .strip_prefix("event-bus/")
                    .is_some_and(|v| !v.is_empty())
        {
            return Err(invalid("Invalid action target ARN"));
        }
        if let Some(role) = action.get("RoleArn") {
            let role = role.as_str().ok_or_else(|| invalid("Invalid RoleArn"))?;
            let p = role.splitn(6, ':').collect::<Vec<_>>();
            if p.len() != 6
                || p[0] != "arn"
                || p[2] != "iam"
                || !p[3].is_empty()
                || p[4].len() != 12
                || !p[4].bytes().all(|b| b.is_ascii_digit())
                || !p[5].strip_prefix("role/").is_some_and(|v| !v.is_empty())
            {
                return Err(invalid("RoleArn must be an IAM role ARN"));
            }
        }
    }
    if let Some(parameters) = doc.get("Parameters") {
        let parameters = parameters
            .as_object()
            .filter(|v| v.len() <= 10)
            .ok_or_else(|| invalid("At most 10 parameters are allowed"))?;
        for (name, parameter) in parameters {
            if !named(name) || !parameter.is_object() {
                return Err(invalid("Invalid extension parameter"));
            }
            description(parameter)?;
            for key in ["Required", "Dynamic"] {
                if parameter.get(key).is_some_and(|v| !v.is_boolean()) {
                    return Err(invalid("Parameter switches must be booleans"));
                }
            }
            if parameter["Required"] == true && parameter["Dynamic"] == true {
                return Err(invalid("Dynamic parameters cannot be required"));
            }
        }
    }
    Ok(())
}
fn parameters(extension: &Value, values: &Value) -> Result<(), Error> {
    let values = values
        .as_object()
        .filter(|v| v.len() <= 10)
        .ok_or_else(|| invalid("Invalid association Parameters"))?;
    for (name, value) in values {
        if extension["Parameters"].get(name).is_none()
            || !value.as_str().is_some_and(|s| s.len() <= 2048)
        {
            return Err(invalid("Unknown parameter or invalid parameter value"));
        }
        if extension["Parameters"][name]["Dynamic"] == true {
            return Err(invalid(
                "Dynamic parameters cannot be set on an association",
            ));
        }
    }
    for (name, definition) in extension["Parameters"].as_object().into_iter().flatten() {
        if definition["Required"] == true && !values.contains_key(name) {
            return Err(invalid(format!("Required parameter {name} is missing")));
        }
    }
    Ok(())
}
fn number(value: Option<&Value>) -> Result<Option<i64>, Error> {
    value
        .map(|v| {
            v.as_i64()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid("VersionNumber must be positive"))
        })
        .transpose()
}
fn query_number(q: &Query, key: &str) -> Result<Option<i64>, Error> {
    query(q, key)
        .map(|s| {
            s.parse::<i64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid("Version number must be positive"))
        })
        .transpose()
}
fn load(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
    version: Option<i64>,
) -> Result<(String, Value), Error> {
    let (identifier, embedded) = if identifier.starts_with("arn:") {
        let prefix = arn(ctx, "extension/");
        let key = identifier.strip_prefix(&prefix).ok_or_else(missing)?;
        let parts = key.split('/').collect::<Vec<_>>();
        if !(1..=2).contains(&parts.len()) || parts[0].is_empty() {
            return Err(missing());
        }
        (
            parts[0],
            parts
                .get(1)
                .map(|s| {
                    s.parse::<i64>()
                        .ok()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| invalid("Invalid extension version ARN"))
                })
                .transpose()?,
        )
    } else {
        (identifier, None)
    };
    if embedded.is_some() && version.is_some() && embedded != version {
        return Err(invalid("Extension ARN and version do not match"));
    }
    let extension = resolve(db, ctx, "extension", "", identifier)?;
    let key = path("extension", "", id(&extension));
    let version = version
        .or(embedded)
        .unwrap_or(extension["VersionNumber"].as_i64().expect("version"));
    let raw:Option<String>=db.query_row("SELECT document FROM appconfig_extension_versions WHERE account=?1 AND region=?2 AND extension=?3 AND number=?4",params![ctx.account,ctx.region,key,version],|r|r.get(0)).optional()?;
    Ok((key, serde_json::from_str(&raw.ok_or_else(missing)?)?))
}
fn target(db: &Connection, ctx: &Context, identifier: &str) -> Result<String, Error> {
    let prefix = arn(ctx, "");
    let key = identifier.strip_prefix(&prefix).ok_or_else(missing)?;
    let p = key.split('/').collect::<Vec<_>>();
    if !(p.len() == 2 && p[0] == "application"
        || p.len() == 4
            && p[0] == "application"
            && matches!(p[2], "environment" | "configurationprofile"))
    {
        return Err(invalid(
            "Associations require an application, environment or configuration profile ARN",
        ));
    }
    get(db, ctx, key)?;
    Ok(key.to_owned())
}
fn page_items(rows: Vec<Value>, ctx: &Context, kind: &str, q: &Query) -> Result<Response, Error> {
    let filter = q
        .iter()
        .filter(|(k, _)| !matches!(k.as_str(), "max_results" | "next_token"))
        .collect::<Vec<_>>();
    Ok(json_response(
        200,
        page(rows, ctx, &json!([kind, filter]).to_string(), "Id", q)?,
    ))
}
pub(super) fn http(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Query,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response, Error> {
    let mut input = input(body)?;
    if let Some(latest) = header(headers, "latest-version-number") {
        input["LatestVersionNumber"] = json!(
            latest
                .parse::<i64>()
                .map_err(|_| invalid("Invalid LatestVersionNumber"))?
        );
    }
    match (p, method.as_str()) {
        (["extensions"], "POST") => {
            let name = required(&input, "Name")?;
            let existing = rows(db, ctx, "extension", "")?
                .into_iter()
                .find(|v| v["Name"] == name);
            let (key, id, version) = if let Some(existing) = existing {
                if number(input.get("LatestVersionNumber"))? != existing["VersionNumber"].as_i64() {
                    return Err(conflict(
                        "LatestVersionNumber does not match the current extension",
                    ));
                }
                let key = path("extension", "", id(&existing));
                let next:i64=db.query_row("UPDATE appconfig_resources SET sequence=sequence+1 WHERE account=?1 AND region=?2 AND path=?3 RETURNING sequence",params![ctx.account,ctx.region,key],|r|r.get(0))?;
                (key, id(&existing).to_owned(), next)
            } else {
                if input.get("LatestVersionNumber").is_some() {
                    return Err(conflict("Extension has no existing version"));
                }
                let id = uuid::Uuid::new_v4().simple().to_string()[..7].to_owned();
                (path("extension", "", &id), id, 1)
            };
            let mut doc = json!({"Id":id,"Name":name,"VersionNumber":version,"Arn":arn(ctx,&format!("{key}/{version}")),"Actions":input["Actions"]});
            for key in ["Description", "Parameters"] {
                if let Some(v) = input.get(key) {
                    doc[key] = v.clone();
                }
            }
            validate(&doc)?;
            let tags = resources::tag_map(input.get("Tags").unwrap_or(&json!({})))?;
            db.execute("INSERT INTO appconfig_resources(account,region,path,parent,kind,document,tags,sequence) VALUES(?1,?2,?3,NULL,'extension',?4,'{}',?5) ON CONFLICT(account,region,path) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,key,doc.to_string(),version])?;
            db.execute("INSERT INTO appconfig_extension_versions(account,region,extension,number,document,tags) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,key,version,doc.to_string(),tags.to_string()])?;
            Ok(json_response(201, doc))
        }
        (["extensions"], "GET") => {
            let mut items = rows(db, ctx, "extension", "")?;
            if let Some(name) = query(q, "name") {
                items.retain(|v| v["Name"] == name);
            }
            for v in &mut items {
                v.as_object_mut().expect("extension").remove("Actions");
                v.as_object_mut().expect("extension").remove("Parameters");
            }
            page_items(items, ctx, "extensions", q)
        }
        (["extensions", identifier], "GET" | "PATCH" | "DELETE") => {
            let requested = if *method == Method::PATCH {
                number(input.get("VersionNumber"))?
            } else {
                query_number(
                    q,
                    if *method == Method::DELETE {
                        "version"
                    } else {
                        "version_number"
                    },
                )?
            };
            let (key, mut doc) = load(db, ctx, identifier, requested)?;
            let version = doc["VersionNumber"].as_i64().expect("version");
            if *method == Method::GET {
                return Ok(json_response(200, doc));
            }
            if *method == Method::DELETE {
                let linked:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM appconfig_extension_links WHERE account=?1 AND region=?2 AND extension=?3 AND version=?4)",params![ctx.account,ctx.region,key,version],|r|r.get(0))?;
                if linked {
                    return Err(conflict(
                        "Delete extension associations before deleting their version",
                    ));
                }
                db.execute("DELETE FROM appconfig_extension_versions WHERE account=?1 AND region=?2 AND extension=?3 AND number=?4",params![ctx.account,ctx.region,key,version])?;
                let latest:Option<String>=db.query_row("SELECT document FROM appconfig_extension_versions WHERE account=?1 AND region=?2 AND extension=?3 ORDER BY number DESC LIMIT 1",params![ctx.account,ctx.region,key],|r|r.get(0)).optional()?;
                if let Some(latest) = latest {
                    save(db, ctx, &key, &serde_json::from_str(&latest)?)?;
                } else {
                    db.execute("DELETE FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",params![ctx.account,ctx.region,key])?;
                }
                return Ok(empty());
            }
            for field in ["Description", "Actions", "Parameters"] {
                if let Some(v) = input.get(field) {
                    doc[field] = v.clone();
                }
            }
            validate(&doc)?;
            let mut stmt=db.prepare("SELECT r.document FROM appconfig_extension_links l JOIN appconfig_resources r ON r.account=l.account AND r.region=l.region AND r.path=l.association WHERE l.account=?1 AND l.region=?2 AND l.extension=?3 AND l.version=?4")?;
            let associated = stmt
                .query_map(params![ctx.account, ctx.region, key, version], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for raw in associated {
                parameters(&doc, &serde_json::from_str::<Value>(&raw)?["Parameters"])?;
            }
            db.execute("UPDATE appconfig_extension_versions SET document=?5 WHERE account=?1 AND region=?2 AND extension=?3 AND number=?4",params![ctx.account,ctx.region,key,version,doc.to_string()])?;
            if get(db, ctx, &key)?["VersionNumber"] == version {
                save(db, ctx, &key, &doc)?;
            }
            Ok(json_response(200, doc))
        }
        (["extensionassociations"], "POST") => {
            let (extension, doc) = load(
                db,
                ctx,
                required(&input, "ExtensionIdentifier")?,
                number(input.get("ExtensionVersionNumber"))?,
            )?;
            let resource = required(&input, "ResourceIdentifier")?;
            let parent = target(db, ctx, resource)?;
            let values = input.get("Parameters").cloned().unwrap_or(json!({}));
            parameters(&doc, &values)?;
            let tags = resources::tag_map(input.get("Tags").unwrap_or(&json!({})))?;
            let id = uuid::Uuid::new_v4().simple().to_string()[..7].to_owned();
            let key = path("extensionassociation", "", &id);
            let v = json!({"Id":id,"Arn":arn(ctx,&key),"ExtensionArn":doc["Arn"],"ExtensionVersionNumber":doc["VersionNumber"],"ResourceArn":resource,"Parameters":values});
            db.execute("INSERT INTO appconfig_resources(account,region,path,parent,kind,document,tags) VALUES(?1,?2,?3,?4,'extensionassociation',?5,?6)",params![ctx.account,ctx.region,key,parent,v.to_string(),tags.to_string()])?;
            db.execute("INSERT INTO appconfig_extension_links(account,region,association,extension,version) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,key,extension,doc["VersionNumber"].as_i64()])?;
            Ok(json_response(201, v))
        }
        (["extensionassociations"], "GET") => {
            let mut stmt=db.prepare("SELECT document FROM appconfig_resources WHERE account=?1 AND region=?2 AND kind='extensionassociation' ORDER BY path")?;
            let mut items = stmt
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            if let Some(resource) = query(q, "resource_identifier") {
                items.retain(|v| v["ResourceArn"] == resource);
            }
            if let Some(extension) = query(q, "extension_identifier") {
                let requested = query_number(q, "extension_version_number")?;
                let (key, doc) = load(db, ctx, extension, requested)?;
                if extension.starts_with("arn:") && extension.split('/').count() == 3 {
                    items.retain(|v| v["ExtensionVersionNumber"] == doc["VersionNumber"]);
                }
                let prefix = format!("{}/", arn(ctx, &key));
                items.retain(|v| {
                    v["ExtensionArn"]
                        .as_str()
                        .is_some_and(|v| v.starts_with(&prefix))
                });
            }
            if let Some(version) = query_number(q, "extension_version_number")? {
                items.retain(|v| v["ExtensionVersionNumber"] == version);
            }
            for v in &mut items {
                v.as_object_mut()
                    .expect("association")
                    .retain(|key, _| matches!(key.as_str(), "Id" | "ExtensionArn" | "ResourceArn"));
            }
            page_items(items, ctx, "extensionassociations", q)
        }
        (["extensionassociations", id], "GET" | "PATCH" | "DELETE") => {
            let key = path("extensionassociation", "", id);
            let mut doc = get(db, ctx, &key)?;
            if *method == Method::DELETE {
                db.execute(
                    "DELETE FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",
                    params![ctx.account, ctx.region, key],
                )?;
                return Ok(empty());
            }
            if *method == Method::PATCH {
                let (_, extension) = load(db, ctx, required(&doc, "ExtensionArn")?, None)?;
                let values = input
                    .get("Parameters")
                    .cloned()
                    .unwrap_or_else(|| doc["Parameters"].clone());
                parameters(&extension, &values)?;
                doc["Parameters"] = values;
                save(db, ctx, &key, &doc)?;
            }
            Ok(json_response(200, doc))
        }
        _ => Err(Error::unsupported("AppConfig extension operation")),
    }
}
