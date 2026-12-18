//! Persistent Amazon Managed Prometheus workspaces and rule-group management.
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
mod alertmanager;
mod authorization;
mod configuration;
mod detectors;
mod scrapers;

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS aps_workspaces(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id));
        CREATE TABLE IF NOT EXISTS aps_detectors(account TEXT NOT NULL,region TEXT NOT NULL,workspace TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,workspace,id),FOREIGN KEY(account,region,workspace) REFERENCES aps_workspaces(account,region,id) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS aps_namespaces(account TEXT NOT NULL,region TEXT NOT NULL,workspace TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,workspace,name),FOREIGN KEY(account,region,workspace) REFERENCES aps_workspaces(account,region,id) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS aps_alertmanager(account TEXT NOT NULL,region TEXT NOT NULL,workspace TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,workspace),FOREIGN KEY(account,region,workspace) REFERENCES aps_workspaces(account,region,id) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS aps_logging(account TEXT NOT NULL,region TEXT NOT NULL,workspace TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,workspace),FOREIGN KEY(account,region,workspace) REFERENCES aps_workspaces(account,region,id) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS aps_receipts(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,parameters TEXT NOT NULL,response TEXT NOT NULL,PRIMARY KEY(account,region,token));
        CREATE TABLE IF NOT EXISTS aps_iam_sources(account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,identity_id));")?;
    configuration::migrate(db)?;
    scrapers::migrate(db)?;
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn failure(code: &str, message: &str, status: StatusCode) -> Error {
    let mut error = Error::new(code, message);
    error.status = status;
    error
}
fn missing() -> Error {
    failure(
        "ResourceNotFoundException",
        "The requested AMP resource does not exist",
        StatusCode::NOT_FOUND,
    )
}
fn conflict(message: &str) -> Error {
    failure("ConflictException", message, StatusCode::CONFLICT)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} must be a nonempty string")))
}
fn optional<'a>(input: &'a Value, key: &str) -> Result<Option<&'a str>, Error> {
    match input.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(Some)
            .ok_or_else(|| invalid(format!("{key} must be a string"))),
    }
}
fn alias(input: &Value) -> Result<Value, Error> {
    Ok(optional(input, "alias")?
        .map(|s| json!(s.trim()))
        .unwrap_or(Value::Null))
}
fn tags(input: Option<&Value>) -> Result<Value, Error> {
    let Some(value) = input.filter(|v| !v.is_null()) else {
        return Ok(json!({}));
    };
    let items = value
        .as_object()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("tags must be a map with at most 50 entries"))?;
    for (key, value) in items {
        if key.is_empty()
            || key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || !value.as_str().is_some_and(|v| v.chars().count() <= 256)
        {
            return Err(invalid("Invalid tag key or value"));
        }
    }
    Ok(value.clone())
}
fn namespace_name(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.chars().count() > 128
        || name.contains(['/', '\r', '\n'])
        || !name.bytes().any(|b| b.is_ascii_alphanumeric())
    {
        return Err(invalid("Invalid rule groups namespace name"));
    }
    Ok(())
}
fn data(input: &Value) -> Result<Value, Error> {
    let encoded = required(input, "data")?;
    let decoded = STANDARD
        .decode(encoded)
        .map_err(|_| invalid("data must be base64 encoded"))?;
    if decoded.is_empty() || decoded.len() > 1024 * 1024 {
        return Err(invalid("Rule group data must contain 1 to 1048576 bytes"));
    }
    Ok(json!(STANDARD.encode(decoded)))
}
fn arn(ctx: &Context, resource: &str) -> String {
    format!(
        "arn:{}:aps:{}:{}:{resource}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
#[derive(Clone, Copy)]
enum Resource<'a> {
    Workspace,
    Scraper,
    Namespace(&'a str),
    Detector(&'a str),
}
fn resource_ids<'a>(ctx: &Context, value: &'a str) -> Result<(&'a str, Resource<'a>), Error> {
    let prefix = arn(ctx, "");
    let resource = value.strip_prefix(&prefix).ok_or_else(|| {
        invalid("The resource ARN does not belong to this AMP account and region")
    })?;
    if let Some(id) = resource.strip_prefix("scraper/").filter(|v| !v.is_empty() && !v.contains('/')) {
        return Ok((id, Resource::Scraper));
    }
    if let Some(id) = resource
        .strip_prefix("workspace/")
        .filter(|v| !v.is_empty() && !v.contains('/'))
    {
        return Ok((id, Resource::Workspace));
    }
    if let Some((kind, rest)) = resource.split_once('/')
        && let Some((id, name)) = rest.split_once('/')
        && !id.is_empty() && !name.is_empty() && !name.contains('/')
    {
        match kind {
            "rulegroupsnamespace" => return Ok((id, Resource::Namespace(name))),
            "anomalydetector" => return Ok((id, Resource::Detector(name))),
            _ => {}
        }
    }
    Err(invalid("Expected a workspace, scraper, rule groups namespace or anomaly detector ARN"))
}
fn workspace(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM aps_workspaces WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(missing)?)?)
}
fn namespace(db: &Connection, ctx: &Context, id: &str, name: &str) -> Result<Value, Error> {
    workspace(db, ctx, id)?;
    let raw:Option<String>=db.query_row("SELECT document FROM aps_namespaces WHERE account=?1 AND region=?2 AND workspace=?3 AND name=?4",params![ctx.account,ctx.region,id,name],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(missing)?)?)
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn creation(doc: &Value, field: &str) -> Value {
    let mut output = json!({"arn":doc["arn"],"status":doc["status"],"tags":doc["tags"]});
    output[field] = doc[field].clone();
    if let Some(value) = doc.get("kmsKeyArn") {
        output["kmsKeyArn"] = value.clone();
    }
    output
}
fn page(input: &Value, scope: &Value) -> Result<(usize, String), Error> {
    let limit = input
        .get("maxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v > 0 && *v <= 1000)
                .ok_or_else(|| invalid("maxResults must be 1 to 1000"))
        })
        .transpose()?
        .unwrap_or(100) as usize;
    let after = if let Some(token) = optional(input, "nextToken")? {
        if token.len() > 4096 {
            return Err(invalid("Invalid nextToken"));
        }
        let decoded: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid nextToken"))?,
        )
        .map_err(|_| invalid("Invalid nextToken"))?;
        if &decoded["scope"] != scope {
            return Err(invalid("nextToken belongs to another request"));
        }
        required(&decoded, "after")?.to_owned()
    } else {
        String::new()
    };
    Ok((limit, after))
}
fn list(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let is_workspace = action == "ListWorkspaces";
    let detector = action == "ListAnomalyDetectors";
    let id = if is_workspace {
        ""
    } else {
        required(input, "workspaceId")?
    };
    if !is_workspace {
        workspace(db, ctx, id)?;
    }
    let prefix = optional(input, if is_workspace || detector { "alias" } else { "name" })?.unwrap_or("");
    let prefix = if is_workspace { prefix.trim() } else { prefix };
    let scope = json!([ctx.account, ctx.region, action, id, prefix]);
    let (limit, after) = page(input, &scope)?;
    let rows = if is_workspace {
        db.prepare("SELECT document FROM aps_workspaces WHERE account=?1 AND region=?2 AND id>?3 AND (?4='' OR substr(json_extract(document,'$.alias'),1,length(?4))=?4) ORDER BY id LIMIT ?5")?.query_map(params![ctx.account,ctx.region,after,prefix,(limit+1) as i64],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?
    } else if detector {
        db.prepare("SELECT document FROM aps_detectors WHERE account=?1 AND region=?2 AND workspace=?3 AND id>?4 AND (?5='' OR json_extract(document,'$.alias')=?5) ORDER BY id LIMIT ?6")?.query_map(params![ctx.account,ctx.region,id,after,prefix,(limit+1) as i64],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?
    } else {
        db.prepare("SELECT document FROM aps_namespaces WHERE account=?1 AND region=?2 AND name>?3 AND substr(name,1,length(?4))=?4 AND workspace=?5 ORDER BY name LIMIT ?6")?.query_map(params![ctx.account,ctx.region,after,prefix,id,(limit+1) as i64],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?
    };
    let more = rows.len() > limit;
    let mut items = Vec::new();
    let mut last = String::new();
    for raw in rows.into_iter().take(limit) {
        let mut doc: Value = serde_json::from_str(&raw)?;
        last = required(&doc, if detector { "anomalyDetectorId" } else if is_workspace { "workspaceId" } else { "name" })?.to_owned();
        doc.as_object_mut().expect("resource").remove("data");
        if detector {
            for key in ["configuration","evaluationIntervalInSeconds","missingDataAction","labels"] {
                doc.as_object_mut().unwrap().remove(key);
            }
        }
        items.push(doc);
    }
    let mut output = json!({});
    output[if detector {
        "anomalyDetectors"
    } else if is_workspace {
        "workspaces"
    } else {
        "ruleGroupsNamespaces"
    }] = json!(items);
    if more {
        output["nextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":last}).to_string()));
    }
    Ok(output)
}
fn with_receipt(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    parameters: &Value,
    apply: impl FnOnce() -> Result<Value, Error>,
) -> Result<Value, Error> {
    let Some(token) = optional(input, "clientToken")? else {
        return apply();
    };
    if token.is_empty() || token.len() > 64 || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid("clientToken must contain 1 to 64 printable ASCII characters without spaces"));
    }
    // Keep existing workspace receipt keys. Spaces cannot appear in a client token.
    let key = if action == "CreateWorkspace" {
        token.to_owned()
    } else if action == "CreateScraper" {
        format!("{action} {token}")
    } else if action.contains("Scraper") {
        format!("{action} {} {token}", required(input, "scraperId")?)
    } else {
        format!("{action} {} {token}", required(input, "workspaceId")?)
    };
    let receipt: Option<(String, String)> = db.query_row(
        "SELECT parameters,response FROM aps_receipts WHERE account=?1 AND region=?2 AND token=?3",
        params![ctx.account,ctx.region,key], |row| Ok((row.get(0)?,row.get(1)?)),
    ).optional()?;
    if let Some((saved,response)) = receipt {
        if serde_json::from_str::<Value>(&saved)? != *parameters {
            return Err(conflict("clientToken has already been used with different parameters"));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    let response = apply()?;
    db.execute(
        "INSERT INTO aps_receipts(account,region,token,parameters,response) VALUES(?1,?2,?3,?4,?5)",
        params![ctx.account,ctx.region,key,parameters.to_string(),response.to_string()],
    )?;
    Ok(response)
}

/// Execute AMP operations. Authorization, resource updates and creation receipts commit together.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx, ctx, action, input)?;
    let output = match action {
        "CreateScraper" | "UpdateScraper" | "DeleteScraper" | "DescribeScraper"
        | "ListScrapers" | "GetDefaultScraperConfiguration"
        | "DescribeScraperLoggingConfiguration" | "UpdateScraperLoggingConfiguration"
        | "DeleteScraperLoggingConfiguration" => scrapers::handle(&tx, ctx, action, input)?,
        "CreateWorkspace" => {
            let alias = alias(input)?;
            let tags = tags(input.get("tags"))?;
            let kms = optional(input, "kmsKeyArn")?;
            let parameters = json!({"alias":alias,"tags":tags,"kmsKeyArn":kms});
            with_receipt(&tx, ctx, action, input, &parameters, || {
                let id = format!("ws-{}", uuid::Uuid::new_v4());
                let mut doc = json!({"workspaceId":id,"arn":arn(ctx,&format!("workspace/{id}")),"status":{"statusCode":"ACTIVE"},"createdAt":now(),"tags":tags});
                if !alias.is_null() {
                    doc["alias"] = alias;
                }
                if let Some(kms) = kms {
                    doc["kmsKeyArn"] = json!(kms);
                }
                let response = creation(&doc, "workspaceId");
                tx.execute(
                    "INSERT INTO aps_workspaces(account,region,id,document) VALUES(?1,?2,?3,?4)",
                    params![ctx.account, ctx.region, id, doc.to_string()],
                )?;
                Ok(response)
            })?
        }
        "DescribeWorkspace" => {
            let id = required(input, "workspaceId")?;
            let mut doc = workspace(&tx, ctx, id)?;
            doc["prometheusEndpoint"] = json!(format!(
                "{}/workspaces/{id}/",
                ctx.endpoint.trim_end_matches('/')
            ));
            json!({"workspace":doc})
        }
        "CreateAnomalyDetector" | "PutAnomalyDetector" | "DeleteAnomalyDetector" | "DescribeAnomalyDetector" => detectors::handle(&tx, ctx, action, input)?,
        "ListWorkspaces" | "ListRuleGroupsNamespaces" | "ListAnomalyDetectors" => list(&tx, ctx, action, input)?,
        "UpdateWorkspaceAlias" => {
            let id = required(input, "workspaceId")?;
            let mut doc = workspace(&tx, ctx, id)?;
            let alias = alias(input)?;
            if alias.is_null() {
                doc.as_object_mut().expect("workspace").remove("alias");
            } else {
                doc["alias"] = alias;
            }
            tx.execute(
                "UPDATE aps_workspaces SET document=?1 WHERE account=?2 AND region=?3 AND id=?4",
                params![doc.to_string(), ctx.account, ctx.region, id],
            )?;
            json!({})
        }
        "DeleteWorkspace" => {
            let id = required(input, "workspaceId")?;
            workspace(&tx, ctx, id)?;
            tx.execute(
                "DELETE FROM aps_workspaces WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )?;
            json!({})
        }
        "CreateRuleGroupsNamespace" => {
            let id = required(input, "workspaceId")?;
            workspace(&tx, ctx, id)?;
            let name = required(input, "name")?;
            namespace_name(name)?;
            let data = data(input)?;
            let tags = tags(input.get("tags"))?;
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM aps_namespaces WHERE account=?1 AND region=?2 AND workspace=?3 AND name=?4)",params![ctx.account,ctx.region,id,name],|r|r.get::<_,bool>(0))? {return Err(conflict("Rule groups namespace already exists"));}
            let now = now();
            let doc = json!({"name":name,"arn":arn(ctx,&format!("rulegroupsnamespace/{id}/{name}")),"status":{"statusCode":"ACTIVE"},"tags":tags,"data":data,"createdAt":now,"modifiedAt":now});
            tx.execute("INSERT INTO aps_namespaces(account,region,workspace,name,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,name,doc.to_string()])?;
            creation(&doc, "name")
        }
        "DescribeRuleGroupsNamespace" => {
            json!({"ruleGroupsNamespace":namespace(&tx,ctx,required(input,"workspaceId")?,required(input,"name")?)?})
        }
        "PutRuleGroupsNamespace" => {
            let id = required(input, "workspaceId")?;
            let name = required(input, "name")?;
            let mut doc = namespace(&tx, ctx, id, name)?;
            doc["data"] = data(input)?;
            doc["modifiedAt"] = json!(now());
            tx.execute("UPDATE aps_namespaces SET document=?1 WHERE account=?2 AND region=?3 AND workspace=?4 AND name=?5",params![doc.to_string(),ctx.account,ctx.region,id,name])?;
            creation(&doc, "name")
        }
        "DeleteRuleGroupsNamespace" => {
            let id = required(input, "workspaceId")?;
            let name = required(input, "name")?;
            namespace(&tx, ctx, id, name)?;
            tx.execute("DELETE FROM aps_namespaces WHERE account=?1 AND region=?2 AND workspace=?3 AND name=?4",params![ctx.account,ctx.region,id,name])?;
            json!({})
        }
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            let (id, resource_kind) = resource_ids(ctx, required(input, "resourceArn")?)?;
            let mut doc = if let Resource::Scraper = resource_kind {
                scrapers::load(&tx, ctx, id)?.ok_or_else(missing)?
            } else if let Resource::Detector(key) = resource_kind {
                detectors::load(&tx, ctx, id, key)?.ok_or_else(missing)?
            } else if let Resource::Namespace(name) = resource_kind {
                namespace(&tx, ctx, id, name)?
            } else {
                workspace(&tx, ctx, id)?
            };
            if action == "ListTagsForResource" {
                json!({"tags":doc["tags"]})
            } else {
                if action == "TagResource" {
                    let added = tags(Some(
                        input
                            .get("tags")
                            .ok_or_else(|| invalid("tags is required"))?,
                    ))?;
                    doc["tags"]
                        .as_object_mut()
                        .expect("tags")
                        .extend(added.as_object().expect("validated tags").clone());
                    tags(Some(&doc["tags"]))?;
                } else {
                    let keys = input
                        .get("tagKeys")
                        .and_then(Value::as_array)
                        .ok_or_else(|| invalid("tagKeys must be an array"))?;
                    for key in keys {
                        let key = key
                            .as_str()
                            .ok_or_else(|| invalid("tagKeys must contain strings"))?;
                        doc["tags"].as_object_mut().expect("tags").remove(key);
                    }
                }
                if let Resource::Scraper = resource_kind {
                    scrapers::save(&tx, ctx, id, &doc)?;
                } else if let Resource::Detector(key) = resource_kind {
                    detectors::save(&tx, ctx, id, key, &doc)?;
                } else if let Resource::Namespace(name) = resource_kind {
                    tx.execute("UPDATE aps_namespaces SET document=?1 WHERE account=?2 AND region=?3 AND workspace=?4 AND name=?5",params![doc.to_string(),ctx.account,ctx.region,id,name])?;
                } else {
                    tx.execute("UPDATE aps_workspaces SET document=?1 WHERE account=?2 AND region=?3 AND id=?4",params![doc.to_string(),ctx.account,ctx.region,id])?;
                }
                json!({})
            }
        }
        "DescribeWorkspaceConfiguration" | "DescribeQueryLoggingConfiguration" => {
            configuration::handle(&tx, ctx, action, input)?
        }
        "UpdateWorkspaceConfiguration"
        | "CreateQueryLoggingConfiguration"
        | "UpdateQueryLoggingConfiguration"
        | "DeleteQueryLoggingConfiguration" => with_receipt(&tx, ctx, action, input, input, || {
            configuration::handle(&tx, ctx, action, input)
        })?,
        "DescribeAlertManagerDefinition" => alertmanager::handle(&tx, ctx, action, input)?,
        "CreateAlertManagerDefinition"
        | "PutAlertManagerDefinition"
        | "DeleteAlertManagerDefinition" => with_receipt(&tx, ctx, action, input, input, || {
            alertmanager::handle(&tx, ctx, action, input)
        })?,
        "CreateLoggingConfiguration"
        | "UpdateLoggingConfiguration"
        | "DescribeLoggingConfiguration"
        | "DeleteLoggingConfiguration" => {
            let id = required(input, "workspaceId")?;
            workspace(&tx, ctx, id)?;
            let existing:Option<String>=tx.query_row("SELECT document FROM aps_logging WHERE account=?1 AND region=?2 AND workspace=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
            match action {
                "DescribeLoggingConfiguration" => {
                    json!({"loggingConfiguration":serde_json::from_str::<Value>(&existing.ok_or_else(missing)?)?})
                }
                "DeleteLoggingConfiguration" => {
                    existing.ok_or_else(missing)?;
                    tx.execute(
                        "DELETE FROM aps_logging WHERE account=?1 AND region=?2 AND workspace=?3",
                        params![ctx.account, ctx.region, id],
                    )?;
                    json!({})
                }
                _ => {
                    if action == "CreateLoggingConfiguration" && existing.is_some() {
                        return Err(conflict("Logging configuration already exists"));
                    }
                    if action == "UpdateLoggingConfiguration" && existing.is_none() {
                        return Err(missing());
                    }
                    let log = required(input, "logGroupArn")?;
                    let prefix = format!(
                        "arn:{}:logs:{}:{}:log-group:",
                        ctx.partition(),
                        ctx.region,
                        ctx.account
                    );
                    if !log
                        .strip_prefix(&prefix)
                        .is_some_and(|v| !v.is_empty() && v != "*")
                    {
                        return Err(invalid(
                            "logGroupArn must identify a log group in this account and region",
                        ));
                    }
                    let now = now();
                    let created = existing
                        .as_ref()
                        .map(|s| serde_json::from_str::<Value>(s))
                        .transpose()?
                        .map(|v| v["createdAt"].clone())
                        .unwrap_or_else(|| json!(now));
                    let doc = json!({"workspace":id,"logGroupArn":log,"createdAt":created,"modifiedAt":now,"status":{"statusCode":"ACTIVE"}});
                    tx.execute("INSERT INTO aps_logging(account,region,workspace,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,workspace) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,doc.to_string()])?;
                    json!({"status":doc["status"]})
                }
            }
        }
        _ => return Err(Error::unsupported(&format!("AMP {action}"))),
    };
    tx.commit()?;
    Ok(output)
}
/// Resolve independently owned IAM policy inputs before entering the resource transaction.
pub async fn handle_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let ctx = authorization::resolve(store, services, ctx).await?;
    handle(store, &ctx, action, input)
}
/// Select AMP by signing service so S3 paths remain available in mixed builds.
pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let credential = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split("Credential=").nth(1))
        .map(str::to_owned)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "X-Amz-Credential")
                .map(|(_, v)| v.into_owned())
        });
    credential.as_deref().and_then(|v| v.split('/').nth(3)) == Some("aps")
}
fn request(method: &Method, uri: &Uri, body: &Bytes) -> Result<(&'static str, Value), Error> {
    if body.len() > 2 * 1024 * 1024 {
        return Err(invalid("Request exceeds 2 MiB"));
    }
    let mut input: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| invalid("Invalid JSON request"))?
    };
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    let list_scrapers = method == Method::GET && uri.path() == "/scrapers";
    let mut filters = std::collections::BTreeMap::<_, Vec<_>>::new();
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "maxResults" => {
                input["maxResults"] = json!(
                    value
                        .parse::<u64>()
                        .map_err(|_| invalid("Invalid maxResults"))?
                )
            }
            _ if list_scrapers && key != "nextToken" && !key.starts_with("X-Amz-") => {
                filters.entry(key).or_default().push(value);
            }
            "nextToken" | "alias" | "name" | "clientToken" => input[key.as_ref()] = json!(value),
            _ => {}
        }
    }
    if !filters.is_empty() {
        input["filters"] = json!(filters);
    }
    if let Some(encoded) = uri.path().strip_prefix("/tags/") {
        if encoded.contains('/') {
            return Err(invalid(
                "resourceArn must be encoded as a single path segment",
            ));
        }
        let resource = percent_encoding::percent_decode_str(encoded)
            .decode_utf8()
            .map_err(|_| invalid("Invalid ARN encoding"))?;
        input["resourceArn"] = json!(resource);
        return Ok((
            match *method {
                Method::GET => "ListTagsForResource",
                Method::POST => "TagResource",
                Method::DELETE => {
                    input["tagKeys"] = json!(
                        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                            .filter(|(k, _)| k == "tagKeys")
                            .map(|(_, v)| v.into_owned())
                            .collect::<Vec<_>>()
                    );
                    "UntagResource"
                }
                _ => return Err(Error::unsupported("AMP tagging method")),
            },
            input,
        ));
    }
    let parts = uri
        .path()
        .trim_start_matches('/')
        .split('/')
        .map(|v| {
            percent_encoding::percent_decode_str(v)
                .decode_utf8()
                .map(|v| v.into_owned())
                .map_err(|_| invalid("Invalid path encoding"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let parts: Vec<_> = parts.iter().map(String::as_str).collect();
    let action = match (method, parts.as_slice()) {
        (&Method::GET, ["scraperconfiguration"]) => "GetDefaultScraperConfiguration",
        (&Method::POST, ["scrapers"]) => "CreateScraper",
        (&Method::GET, ["scrapers"]) => "ListScrapers",
        (_, ["scrapers", id, rest @ ..]) => {
            input["scraperId"] = json!(id);
            match (method, rest) {
                (&Method::GET, []) => "DescribeScraper",
                (&Method::PUT, []) => "UpdateScraper",
                (&Method::DELETE, []) => "DeleteScraper",
                (&Method::GET, ["logging-configuration"]) => "DescribeScraperLoggingConfiguration",
                (&Method::PUT, ["logging-configuration"]) => "UpdateScraperLoggingConfiguration",
                (&Method::DELETE, ["logging-configuration"]) => "DeleteScraperLoggingConfiguration",
                _ => return Err(Error::unsupported("AMP scraper operation")),
            }
        }
        (&Method::POST, ["workspaces"]) => "CreateWorkspace",
        (&Method::GET, ["workspaces"]) => "ListWorkspaces",
        (_, ["workspaces", id, rest @ ..]) => {
            input["workspaceId"] = json!(id);
            match (method, rest) {
                (&Method::GET, []) => "DescribeWorkspace",
                (&Method::DELETE, []) => "DeleteWorkspace",
                (&Method::POST, ["alias"]) => "UpdateWorkspaceAlias",
                (&Method::POST, ["alertmanager", "definition"]) => "CreateAlertManagerDefinition",
                (&Method::PUT, ["alertmanager", "definition"]) => "PutAlertManagerDefinition",
                (&Method::GET, ["alertmanager", "definition"]) => "DescribeAlertManagerDefinition",
                (&Method::DELETE, ["alertmanager", "definition"]) => "DeleteAlertManagerDefinition",
                (&Method::GET, ["configuration"]) => "DescribeWorkspaceConfiguration",
                (&Method::PATCH, ["configuration"]) => "UpdateWorkspaceConfiguration",
                (&Method::POST, ["logging", "query"]) => "CreateQueryLoggingConfiguration",
                (&Method::GET, ["logging", "query"]) => "DescribeQueryLoggingConfiguration",
                (&Method::PUT, ["logging", "query"]) => "UpdateQueryLoggingConfiguration",
                (&Method::DELETE, ["logging", "query"]) => "DeleteQueryLoggingConfiguration",
                (&Method::POST, ["logging"]) => "CreateLoggingConfiguration",
                (&Method::GET, ["logging"]) => "DescribeLoggingConfiguration",
                (&Method::PUT, ["logging"]) => "UpdateLoggingConfiguration",
                (&Method::DELETE, ["logging"]) => "DeleteLoggingConfiguration",
                (&Method::POST, ["anomalydetectors"]) => "CreateAnomalyDetector",
                (&Method::GET, ["anomalydetectors"]) => "ListAnomalyDetectors",
                (_, ["anomalydetectors", key]) => {
                    input["anomalyDetectorId"] = json!(key);
                    match *method {
                        Method::GET => "DescribeAnomalyDetector",
                        Method::PUT => "PutAnomalyDetector",
                        Method::DELETE => "DeleteAnomalyDetector",
                        _ => return Err(Error::unsupported("AMP detector method")),
                    }
                }
                (&Method::POST, ["rulegroupsnamespaces"]) => "CreateRuleGroupsNamespace",
                (&Method::GET, ["rulegroupsnamespaces"]) => "ListRuleGroupsNamespaces",
                (_, ["rulegroupsnamespaces", name]) => {
                    input["name"] = json!(name);
                    match *method {
                        Method::GET => "DescribeRuleGroupsNamespace",
                        Method::PUT => "PutRuleGroupsNamespace",
                        Method::DELETE => "DeleteRuleGroupsNamespace",
                        _ => return Err(Error::unsupported("AMP namespace method")),
                    }
                }
                _ => return Err(Error::unsupported("AMP HTTP operation")),
            }
        }
        (_, ["tags"]) => return Err(invalid("resourceArn must be encoded in the tagging path")),
        _ => return Err(Error::unsupported("AMP HTTP operation")),
    };
    Ok((action, input))
}
fn response(action: &str, result: Result<Value, Error>) -> Response {
    let mut response = match result {
        Ok(value) => {
            let status = match action {
                "UpdateWorkspaceAlias" => StatusCode::NO_CONTENT,
                "CreateWorkspace"
                | "CreateScraper"
                | "UpdateScraper"
                | "DeleteScraper"
                | "UpdateScraperLoggingConfiguration"
                | "DeleteScraperLoggingConfiguration"
                | "DeleteWorkspace"
                | "CreateAnomalyDetector"
                | "PutAnomalyDetector"
                | "DeleteAnomalyDetector"
                | "CreateRuleGroupsNamespace"
                | "PutRuleGroupsNamespace"
                | "DeleteRuleGroupsNamespace"
                | "CreateAlertManagerDefinition"
                | "PutAlertManagerDefinition"
                | "DeleteAlertManagerDefinition"
                | "CreateLoggingConfiguration"
                | "UpdateLoggingConfiguration"
                | "DeleteLoggingConfiguration"
                | "UpdateWorkspaceConfiguration"
                | "CreateQueryLoggingConfiguration"
                | "UpdateQueryLoggingConfiguration"
                | "DeleteQueryLoggingConfiguration" => StatusCode::ACCEPTED,
                _ => StatusCode::OK,
            };
            if value.as_object().is_some_and(|v| v.is_empty()) {
                status.into_response()
            } else {
                (status, axum::Json(value)).into_response()
            }
        }
        Err(mut error) => {
            if error.code == "InternalError" {
                error.code = "InternalServerException".into();
            }
            let mut body = error.details;
            body.insert("message".into(), json!(error.message));
            body.insert("__type".into(), json!(error.code));
            (
                error.status,
                [("x-amzn-errortype", error.code)],
                axum::Json(body),
            )
                .into_response()
        }
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        crate::request_metadata::id().parse().expect("request ID"),
    );
    response
}
pub async fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&crate::discovery::Discovery>,
) -> Response {
    let (action, input) = match request(method, uri, &body) {
        Ok(value) => value,
        Err(error) => return response("", Err(error)),
    };
    let mut ctx = ctx.clone();
    if let Err(error) = ctx
        .resolve_credentials_discovered(store, services, headers, uri)
        .await
    {
        return response(action, Err(error));
    }
    response(
        action,
        handle_discovered(store, services, &ctx, action, &input).await,
    )
}
/// Embed AMP with local policy ownership; independent HTTP callers can supply Discovery to `http`.
pub fn router(
    data: impl AsRef<std::path::Path>,
    endpoint: &str,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::{DefaultBodyLimit, State};
    use std::sync::Arc;
    let store = Arc::new(Store::open(data.as_ref())?);
    let endpoint = endpoint.to_owned();
    Ok(axum::Router::new()
        .fallback(
            |State((store, endpoint)): State<(Arc<Store>, String)>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, &endpoint);
                http(&store, &ctx, &method, &uri, &headers, body, None).await
            },
        )
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state((store, endpoint)))
}
