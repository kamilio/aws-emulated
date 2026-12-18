use crate::{Context, Error, Store};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

mod backfill;
pub use backfill::advance_backfills;
mod blobs;
mod deployment;
pub use deployment::workload;
#[cfg(any(feature = "ecs", feature = "lambda"))]
pub(crate) use deployment::{deployment, deployment_chunk};
mod images;
#[cfg(feature = "eventbridge")]
mod events;
mod lifecycle;
mod templates;
mod pull_through;
mod settings;
mod replication;
pub use lifecycle::expire;
pub mod registry;

/// Open the ECR API and streaming Docker registry without other services.
pub fn router(
    data: impl AsRef<std::path::Path>,
    endpoint: &str,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        extract::{Request, State},
        response::IntoResponse,
    };
    use std::sync::Arc;
    let endpoint = url::Url::parse(endpoint)?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host_str().is_none()
        || endpoint.path() != "/"
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
    {
        return Err("ECR endpoint must be an HTTP(S) origin".into());
    }
    let endpoint = endpoint.as_str().trim_end_matches('/').to_owned();
    let store = Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State((store, endpoint)): State<(Arc<Store>, String)>, request: Request| async move {
                if registry::is_request(request.uri(), request.headers()) {
                    return registry::handle(store, request).await;
                }
                let (parts, body) = request.into_parts();
                let bytes = match axum::body::to_bytes(body, 32 * 1024 * 1024).await {
                    Ok(bytes) => bytes,
                    Err(_) => return invalid("Invalid or oversized ECR request").json_response(),
                };
                let result = (|| {
                    if parts.method != axum::http::Method::POST {
                        return Err(Error::unsupported("ECR HTTP method"));
                    }
                    let action = parts
                        .headers
                        .get("x-amz-target")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| {
                            v.strip_prefix("AmazonEC2ContainerRegistry_V20150921.")
                                .or_else(|| v.strip_prefix("AwsEmulatedEcr."))
                        })
                        .ok_or_else(|| Error::new("InvalidAction", "Missing ECR action"))?;
                    let mut ctx = Context::from_request(&parts.headers, &parts.uri, &endpoint);
                    ctx.resolve_credentials(&store, &parts.headers, &parts.uri)?;
                    let input = serde_json::from_slice(&bytes)?;
                    if parts
                        .headers
                        .get("x-amz-target")
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.starts_with("AwsEmulatedEcr."))
                    {
                        workload(&store, &ctx, action, &input)
                    } else {
                        handle(&store, &ctx, action, &input)
                    }
                })();
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().expect("content type"),
                );
                response
            },
        )
        .with_state((store, endpoint)))
}

fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn digest(data: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(data))
}
fn valid_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|hash| {
        hash.len() == 64
            && hash
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    })
}
fn registry_host(ctx: &Context) -> String {
    ctx.endpoint
        .split_once("://")
        .map_or(ctx.endpoint.as_str(), |(_, host)| host)
        .trim_end_matches('/')
        .to_owned()
}
fn repository_uri(ctx: &Context, name: &str) -> String {
    format!(
        "{}/{}/{}/{name}",
        registry_host(ctx),
        ctx.account,
        ctx.region
    )
}
fn repository_name(value: &str) -> bool {
    static PATTERN: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    (2..=256).contains(&value.len())
        && PATTERN
            .get_or_init(|| {
                regex::Regex::new(
                    r"^(?:[a-z0-9]+(?:[._-][a-z0-9]+)*/)*[a-z0-9]+(?:[._-][a-z0-9]+)*$",
                )
                .expect("repository pattern")
            })
            .is_match(value)
}
fn repository(db: &Connection, ctx: &Context, name: &str) -> Result<(i64, Value), Error> {
    let row: Option<(i64, String)> = db
        .query_row(
            "SELECT id,document FROM ecr_repositories WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (id, document) = row.ok_or_else(|| {
        Error::new(
            "RepositoryNotFoundException",
            format!("Repository {name} does not exist"),
        )
    })?;
    let mut document: Value = serde_json::from_str(&document)?;
    document["repositoryUri"] = json!(repository_uri(ctx, name));
    Ok((id, document))
}
fn create_repository(
    db: &Connection,
    ctx: &Context,
    name: &str,
    input: &Value,
) -> Result<(i64, Value), Error> {
    let encryption = input
        .get("encryptionConfiguration")
        .cloned()
        .unwrap_or(json!({"encryptionType":"AES256"}));
    if encryption["encryptionType"] != "AES256" || encryption.get("kmsKey").is_some() {
        return Err(Error::unsupported("ECR KMS repository encryption"));
    }
    let tags = tags(input.get("tags"))?;
    let mut document = json!({"repositoryArn":format!("arn:{}:ecr:{}:{}:repository/{name}",ctx.partition(),ctx.region,ctx.account),"registryId":ctx.account,"repositoryName":name,"repositoryUri":repository_uri(ctx,name),"createdAt":now(),"encryptionConfiguration":encryption,"imageScanningConfiguration":scanning(input)?});
    mutability(input, &mut document)?;
    db.execute(
        "INSERT INTO ecr_repositories(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)",
        params![
            ctx.account,
            ctx.region,
            name,
            document.to_string(),
            serde_json::to_string(&tags)?
        ],
    )?;
    Ok((db.last_insert_rowid(), document))
}
fn save(db: &Connection, id: i64, document: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE ecr_repositories SET document=?2 WHERE id=?1",
        params![id, document.to_string()],
    )?;
    Ok(())
}
fn tags(value: Option<&Value>) -> Result<BTreeMap<String, String>, Error> {
    let mut tags = BTreeMap::new();
    if let Some(value) = value {
        let list = value
            .as_array()
            .filter(|v| v.len() <= 50)
            .ok_or_else(|| invalid("tags must contain at most 50 entries"))?;
        for item in list {
            let key = required(item, "Key")?;
            let value = item["Value"]
                .as_str()
                .ok_or_else(|| invalid("Tag Value must be a string"))?;
            if key.len() > 128 || value.len() > 256 || key.to_ascii_lowercase().starts_with("aws:")
            {
                return Err(invalid("Invalid repository tag"));
            }
            if tags.insert(key.into(), value.into()).is_some() {
                return Err(invalid("Duplicate tag key"));
            }
        }
    }
    Ok(tags)
}
fn mutability(input: &Value, document: &mut Value) -> Result<(), Error> {
    let mode = match input.get("imageTagMutability") {
        Some(_) => required(input, "imageTagMutability")?,
        None => "MUTABLE",
    };
    if !matches!(
        mode,
        "MUTABLE" | "IMMUTABLE" | "MUTABLE_WITH_EXCLUSION" | "IMMUTABLE_WITH_EXCLUSION"
    ) {
        return Err(invalid("Invalid imageTagMutability"));
    }
    let filters = input
        .get("imageTagMutabilityExclusionFilters")
        .cloned()
        .unwrap_or(json!([]));
    let values = filters
        .as_array()
        .filter(|v| {
            v.len() <= 5
                && (!v.is_empty() || input.get("imageTagMutabilityExclusionFilters").is_none())
        })
        .ok_or_else(|| invalid("Invalid imageTagMutabilityExclusionFilters"))?;
    if mode.ends_with("_WITH_EXCLUSION") != !values.is_empty() {
        return Err(invalid("Exclusion modes require 1 to 5 exclusion filters"));
    }
    for filter in values {
        let pattern = required(filter, "filter")?;
        if filter["filterType"] != "WILDCARD"
            || pattern.len() > 128
            || pattern.matches('*').count() > 4
            || !pattern
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'*' | b'-'))
        {
            return Err(invalid("Invalid tag mutability exclusion filter"));
        }
    }
    document["imageTagMutability"] = json!(mode);
    if values.is_empty() {
        document
            .as_object_mut()
            .expect("repository")
            .remove("imageTagMutabilityExclusionFilters");
    } else {
        document["imageTagMutabilityExclusionFilters"] = filters;
    }
    Ok(())
}
fn scanning(input: &Value) -> Result<Value, Error> {
    let config = input
        .get("imageScanningConfiguration")
        .cloned()
        .unwrap_or(json!({"scanOnPush":false}));
    if !config.is_object()
        || config
            .get("scanOnPush")
            .is_some_and(|value| !value.is_boolean())
    {
        return Err(invalid("Invalid imageScanningConfiguration"));
    }
    Ok(json!({"scanOnPush":config["scanOnPush"].as_bool().unwrap_or(false)}))
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    scope: Value,
    values: Vec<Value>,
    key: &str,
) -> Result<Value, Error> {
    let limit = input
        .get("maxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=1000).contains(v))
                .ok_or_else(|| invalid("maxResults must be between 1 and 1000"))
        })
        .transpose()?
        .unwrap_or(100) as usize;
    let scope = json!([ctx.account, ctx.region, action, scope]);
    let after = if let Some(token) = input.get("nextToken") {
        let bytes = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(|| invalid("Invalid nextToken"))?)
            .map_err(|_| invalid("Invalid nextToken"))?;
        let token: Value =
            serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid nextToken"))?;
        if token["scope"] != scope {
            return Err(invalid("nextToken belongs to another list"));
        }
        token["after"]
            .as_str()
            .ok_or_else(|| invalid("Invalid nextToken"))?
            .to_owned()
    } else {
        String::new()
    };
    let mut values = values
        .into_iter()
        .filter(|value| {
            value[key]
                .as_str()
                .is_some_and(|name| name > after.as_str())
        })
        .collect::<Vec<_>>();
    let mut response = json!({});
    if values.len() > limit {
        values.truncate(limit);
        response["nextToken"] = json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(
            &json!({"scope":scope,"after":values.last().expect("page")[key]})
        )?));
    }
    response["values"] = json!(values);
    Ok(response)
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be an object"));
    }
    if input
        .get("registryId")
        .is_some_and(|value| value != &ctx.account)
    {
        return Err(Error::new(
            "AccessDeniedException",
            "Cross-account registry access is not supported",
        ));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "StartReplicationBackfill" | "StopReplicationBackfill" | "DescribeReplicationBackfillResults"
        | "ListReplicationBackfills" => backfill::api(&tx, ctx, action, input)?,
        "DescribeRegistry" | "PutReplicationConfiguration" | "DescribeImageReplicationStatus" => {
            replication::api(&tx, ctx, action, input)?
        }
        "CreatePullThroughCacheRule" | "DescribePullThroughCacheRules" | "DeletePullThroughCacheRule"
        | "UpdatePullThroughCacheRule" | "ValidatePullThroughCacheRule" => pull_through::api(&tx, ctx, action, input)?,
        "CreateRepositoryCreationTemplate"
        | "UpdateRepositoryCreationTemplate"
        | "DeleteRepositoryCreationTemplate"
        | "DescribeRepositoryCreationTemplates" => templates::api(&tx, ctx, action, input)?,
        "GetAuthorizationToken" => {
            if let Some(ids) = input.get("registryIds") {
                let ids = ids
                    .as_array()
                    .filter(|ids| !ids.is_empty() && ids.len() <= 10)
                    .ok_or_else(|| invalid("Invalid registryIds"))?;
                if ids.iter().any(|id| id != &ctx.account) {
                    return Err(Error::new(
                        "AccessDeniedException",
                        "Cross-account registry access is not supported",
                    ));
                }
            }
            let password = format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            );
            let expires = now() + 43200.0;
            tx.execute("DELETE FROM ecr_authorizations WHERE expires<=?1", [now()])?;
            tx.execute(
                "INSERT INTO ecr_authorizations(token,account,region,expires) VALUES(?1,?2,?3,?4)",
                params![
                    digest(password.as_bytes()),
                    ctx.account,
                    ctx.region,
                    expires
                ],
            )?;
            json!({"authorizationData":[{"authorizationToken":STANDARD.encode(format!("AWS:{password}")),"expiresAt":expires,"proxyEndpoint":ctx.endpoint}]})
        }
        "CreateRepository" => {
            let name = required(input, "repositoryName")?;
            if !repository_name(name) {
                return Err(invalid("Invalid repositoryName"));
            }
            if repository(&tx, ctx, name).is_ok() {
                return Err(Error::new(
                    "RepositoryAlreadyExistsException",
                    "Repository already exists",
                ));
            }
            let (_, document) = create_repository(&tx, ctx, name, input)?;
            json!({"repository":document})
        }
        "DescribeRepositories" => {
            let repositories = if let Some(names) = input.get("repositoryNames") {
                if input.get("nextToken").is_some() || input.get("maxResults").is_some() {
                    return Err(invalid(
                        "Pagination cannot be combined with repositoryNames",
                    ));
                }
                names
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 100)
                    .ok_or_else(|| invalid("repositoryNames must contain 1 to 100 names"))?
                    .iter()
                    .map(|name| {
                        repository(
                            &tx,
                            ctx,
                            name.as_str()
                                .ok_or_else(|| invalid("Invalid repository name"))?,
                        )
                        .map(|(_, v)| v)
                    })
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                let mut statement=tx.prepare("SELECT name FROM ecr_repositories WHERE account=?1 AND region=?2 ORDER BY name")?;
                let names = statement
                    .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                names
                    .iter()
                    .map(|name| repository(&tx, ctx, name).map(|(_, v)| v))
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut result = page(
                ctx,
                action,
                input,
                Value::Null,
                repositories,
                "repositoryName",
            )?;
            result["repositories"] = result
                .as_object_mut()
                .expect("object")
                .remove("values")
                .expect("values");
            result
        }
        "DeleteRepository" => {
            let (id, document) = repository(&tx, ctx, required(input, "repositoryName")?)?;
            let images: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1)",
                [id],
                |r| r.get(0),
            )?;
            if images && input["force"] != true {
                return Err(Error::new(
                    "RepositoryNotEmptyException",
                    "Repository contains images; force is required",
                ));
            }
            tx.execute("DELETE FROM ecr_repositories WHERE id=?1", [id])?;
            json!({"repository":document})
        }
        "PutImageTagMutability" | "PutImageScanningConfiguration" => {
            let (id, mut document) = repository(&tx, ctx, required(input, "repositoryName")?)?;
            if action == "PutImageTagMutability" {
                required(input, "imageTagMutability")?;
                mutability(input, &mut document)?;
            } else {
                document["imageScanningConfiguration"] = scanning(input)?;
            }
            save(&tx, id, &document)?;
            document.as_object_mut().expect("repository").retain(|key, _| {
                matches!(key.as_str(), "registryId" | "repositoryName")
                    || if action == "PutImageTagMutability" {
                        matches!(
                            key.as_str(),
                            "imageTagMutability" | "imageTagMutabilityExclusionFilters"
                        )
                    } else {
                        key == "imageScanningConfiguration"
                    }
            });
            document
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let arn = required(input, "resourceArn")?;
            let prefix = format!(
                "arn:{}:ecr:{}:{}:repository/",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let name = arn
                .strip_prefix(&prefix)
                .ok_or_else(|| invalid("Repository ARN belongs to another account or region"))?;
            let (id, _) = repository(&tx, ctx, name)?;
            let value: String =
                tx.query_row("SELECT tags FROM ecr_repositories WHERE id=?1", [id], |r| {
                    r.get(0)
                })?;
            let mut existing: BTreeMap<String, String> = serde_json::from_str(&value)?;
            if action == "TagResource" {
                existing.extend(tags(Some(&input["tags"]))?);
                if existing.len() > 50 {
                    return Err(invalid("A repository supports at most 50 tags"));
                }
            }
            if action == "UntagResource" {
                for key in input["tagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("tagKeys must be an array"))?
                {
                    existing.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            if action != "ListTagsForResource" {
                tx.execute(
                    "UPDATE ecr_repositories SET tags=?2 WHERE id=?1",
                    params![id, serde_json::to_string(&existing)?],
                )?;
                json!({})
            } else {
                json!({"tags":existing.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()})
            }
        }
        "SetRepositoryPolicy" | "GetRepositoryPolicy" | "DeleteRepositoryPolicy" => {
            let (id, document) = repository(&tx, ctx, required(input, "repositoryName")?)?;
            let (column, field, missing) =
                ("policy", "policyText", "RepositoryPolicyNotFoundException");
            let text = if action.starts_with("Set") || action.starts_with("Put") {
                let text = required(input, field)?;
                let parsed: Value =
                    serde_json::from_str(text).map_err(|_| invalid("Invalid policy JSON"))?;
                if !parsed.is_object() {
                    return Err(invalid("Policy must be a JSON object"));
                }
                if !parsed["Statement"].is_array() && !parsed["Statement"].is_object() {
                    return Err(invalid("Policy Statement is required"));
                }
                tx.execute(
                    &format!("UPDATE ecr_repositories SET {column}=?2 WHERE id=?1"),
                    params![id, text],
                )?;
                text.to_owned()
            } else {
                let text: Option<String> = tx.query_row(
                    &format!("SELECT {column} FROM ecr_repositories WHERE id=?1"),
                    [id],
                    |r| r.get(0),
                )?;
                let text = text
                    .ok_or_else(|| Error::new(missing, "No policy exists for this repository"))?;
                if action.starts_with("Delete") {
                    tx.execute(
                        &format!("UPDATE ecr_repositories SET {column}=NULL WHERE id=?1"),
                        [id],
                    )?;
                }
                text
            };
            json!({"registryId":ctx.account,"repositoryName":document["repositoryName"],(field):text})
        }
        "GetAccountSetting" | "PutAccountSetting" | "RegisterPullTimeUpdateExclusion" | "DeregisterPullTimeUpdateExclusion" | "ListPullTimeUpdateExclusions" => settings::api(&tx, ctx, action, input)?,
        "StartLifecyclePolicyPreview" | "GetLifecyclePolicyPreview" => lifecycle::preview(&tx,ctx,action,input)?,
        "PutLifecyclePolicy" | "GetLifecyclePolicy" | "DeleteLifecyclePolicy" => {
            lifecycle::api(&tx, ctx, action, input)?
        }
        _ => images::api(&tx, ctx, action, input)?,
    };
    tx.commit()?;
    Ok(result)
}
