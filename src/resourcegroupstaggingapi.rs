//! Resource Groups Tagging queries and writes across independently owned catalogs.
pub mod cbor;
use crate::{Context, Error, Store, discovery::Discovery, tagging_catalog};
use axum::http::HeaderMap;
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn strings<'a>(input: &'a Value, key: &str, max: usize) -> Result<Vec<&'a str>, Error> {
    let Some(value) = input.get(key) else {
        return Ok(Vec::new());
    };
    let values = value
        .as_array()
        .ok_or_else(|| invalid(format!("{key} must be an array")))?;
    if values.len() > max {
        return Err(invalid(format!("Too many {key}")));
    }
    values
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid(format!("{key} must contain nonempty strings")))
        })
        .collect()
}
fn limit(input: &Value, key: &str, default: usize, min: usize, max: usize) -> Result<usize, Error> {
    match input.get(key) {
        None => Ok(default),
        Some(v) => v
            .as_u64()
            .filter(|v| *v >= min as u64 && *v <= max as u64)
            .map(|v| v as usize)
            .ok_or_else(|| invalid(format!("{key} must be between {min} and {max}"))),
    }
}
fn arn<'a>(value: &'a str, ctx: &Context) -> Result<Vec<&'a str>, Error> {
    let parts: Vec<_> = value.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[2].is_empty()
        || parts[5].is_empty()
        || value.len() > 2048
    {
        return Err(invalid("Invalid resource ARN or partition"));
    }
    if !parts[3].is_empty() && parts[3] != ctx.region {
        return Err(invalid(
            "Resource ARN region differs from the request region",
        ));
    }
    Ok(parts)
}
fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64
}

fn source(
    store: &Store,
    service: &str,
    services: Option<&Discovery>,
) -> Result<Option<String>, Error> {
    let saved: Option<String> = store
        .lock()?
        .query_row(
            "SELECT source FROM tagging_sources WHERE service=?1",
            [service],
            |r| r.get(0),
        )
        .optional()?;
    if saved.is_some() {
        return Ok(saved);
    }
    let selected = if tagging_catalog::retained(store, service)? {
        "local"
    } else {
        let Some(services) = services else {
            return Ok(None);
        };
        let publication = services.publication()?;
        let owners = publication["services"]
            .as_object()
            .ok_or_else(|| Error::internal("Invalid service discovery publication"))?;
        if !owners.contains_key(service) {
            return Ok(None);
        }
        "remote"
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute(
        "INSERT OR IGNORE INTO tagging_sources(service,source) VALUES(?1,?2)",
        params![service, selected],
    )?;
    let source = tx.query_row(
        "SELECT source FROM tagging_sources WHERE service=?1",
        [service],
        |r| r.get(0),
    )?;
    tx.commit()?;
    Ok(Some(source))
}

async fn call(
    store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
    headers: &HeaderMap,
    service: &str,
    source: &str,
    action: &str,
    mut input: Value,
) -> Result<Value, Error> {
    input["Service"] = json!(service);
    if source == "local" {
        tagging_catalog::handle(store, ctx, action, &input, services).await
    } else {
        services
            .ok_or_else(|| {
                Error::new("ServiceDisabled", "Resource owner discovery is unavailable")
            })?
            .json_with_headers(
                ctx,
                service,
                &format!("AwsEmulatedTagging.{action}"),
                &input,
                Some(headers),
            )
            .await
    }
}

/// Execute AWS JSON 1.1 tagging APIs. Forward original authorization headers when
/// using discovery, so owner APIs enforce the caller's identity and permissions.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
    headers: &HeaderMap,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Input must be an object"));
    }
    if !matches!(
        action,
        "GetResources" | "GetTagKeys" | "GetTagValues" | "TagResources" | "UntagResources"
    ) {
        return Err(Error::unsupported(action));
    }
    let write = matches!(action, "TagResources" | "UntagResources");
    let arns = strings(input, "ResourceARNList", if write { 20 } else { 100 })?;
    let types = strings(input, "ResourceTypeFilters", 100)?;
    for a in &arns {
        arn(a, ctx)?;
    }
    if write {
        if arns.is_empty() {
            return Err(invalid("Supply at least one resource ARN"));
        }
        if action == "TagResources" {
            let tags = input["Tags"]
                .as_object()
                .ok_or_else(|| invalid("Tags must be an object"))?;
            if tags.is_empty() || tags.len() > 50 {
                return Err(invalid("Supply between one and fifty tags"));
            }
            for (key, value) in tags {
                if key.is_empty()
                    || key.chars().count() > 128
                    || value.as_str().is_none_or(|s| s.chars().count() > 256)
                {
                    return Err(invalid("Invalid tag key or value"));
                }
            }
        } else {
            let keys = strings(input, "TagKeys", 50)?;
            if keys.is_empty() || keys.iter().any(|s| s.chars().count() > 128) {
                return Err(invalid("Supply between one and fifty valid tag keys"));
            }
        }
    }
    let filters = match input.get("TagFilters") {
        None => &[][..],
        Some(v) => v
            .as_array()
            .filter(|v| v.len() <= 50)
            .map(Vec::as_slice)
            .ok_or_else(|| invalid("Supply at most fifty tag filters"))?,
    };
    for filter in filters {
        if filter["Key"]
            .as_str()
            .is_none_or(|k| k.is_empty() || k.chars().count() > 128)
        {
            return Err(invalid("Invalid tag filter key"));
        }
        // Empty tag values are legal; an empty Values array means key presence.
        if let Some(values) = filter.get("Values") {
            if values.as_array().is_none_or(|v| {
                v.len() > 20
                    || v.iter()
                        .any(|s| s.as_str().is_none_or(|s| s.chars().count() > 256))
            }) {
                return Err(invalid("Invalid tag filter values"));
            }
        }
    }
    for key in ["IncludeComplianceDetails", "ExcludeCompliantResources"] {
        if let Some(value) = input.get(key) {
            if !value.is_boolean() {
                return Err(invalid(format!("{key} must be boolean")));
            }
            if value == true {
                return Err(Error::unsupported("Organization tag-policy compliance"));
            }
        }
    }
    if !arns.is_empty()
        && !write
        && (!types.is_empty()
            || !filters.is_empty()
            || ["PaginationToken", "ResourcesPerPage", "TagsPerPage"]
                .iter()
                .any(|k| input.get(k).is_some()))
    {
        return Err(invalid(
            "ResourceARNList cannot be combined with filters or pagination",
        ));
    }
    let size = if action == "GetResources" {
        limit(input, "ResourcesPerPage", 100, 1, 100)?
    } else {
        limit(input, "MaxResults", 100, 1, 1000)?
    };
    let tag_limit = limit(input, "TagsPerPage", 500, 100, 500)?;
    let key = if action == "GetTagValues" {
        Some(
            input["Key"]
                .as_str()
                .filter(|k| !k.is_empty() && k.chars().count() <= 128)
                .ok_or_else(|| invalid("Key is required"))?,
        )
    } else {
        None
    };
    let mut fingerprint = input.clone();
    for field in [
        "PaginationToken",
        "ResourcesPerPage",
        "TagsPerPage",
        "MaxResults",
    ] {
        fingerprint.as_object_mut().unwrap().remove(field);
    }
    let fingerprint = fingerprint.to_string();
    let token = input
        .get("PaginationToken")
        .map(|v| {
            v.as_str()
                .ok_or_else(|| invalid("Invalid pagination token"))
        })
        .transpose()?
        .unwrap_or_default();
    let after = if token.is_empty() {
        String::new()
    } else {
        let saved: Option<(String,i64)> = store.lock()?.query_row("SELECT last,expires FROM tagging_pages WHERE token=?1 AND account=?2 AND region=?3 AND action=?4 AND request=?5",params![token,ctx.account,ctx.region,action,fingerprint],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        let (last, expires) =
            saved.ok_or_else(|| invalid("Pagination token does not match this request"))?;
        if expires <= now() {
            return Err(Error::new(
                "PaginationTokenExpiredException",
                "Pagination token expired",
            ));
        }
        last
    };
    let mut owners = BTreeMap::new();
    for (service, _, _) in tagging_catalog::OWNERS {
        let relevant = if !arns.is_empty() {
            arns.iter().any(|a| a.split(':').nth(2) == Some(*service))
        } else {
            types.is_empty()
                || types.iter().any(|t| {
                    t.split(':')
                        .next()
                        .is_some_and(|s| s.eq_ignore_ascii_case(service))
                })
        };
        if relevant {
            if let Some(source) = source(store, service, services)? {
                owners.insert(*service, source);
            }
        }
    }
    if write {
        let mut failures = serde_json::Map::new();
        for a in arns {
            let parts = arn(a, ctx)?;
            let result = if !parts[4].is_empty() && parts[4] != ctx.account {
                let mut e = Error::new(
                    "AccessDeniedException",
                    "The resource belongs to another account",
                );
                e.status = axum::http::StatusCode::FORBIDDEN;
                Err(e)
            } else if let Some(source) = owners.get(parts[2]) {
                call(
                    store,
                    ctx,
                    services,
                    headers,
                    parts[2],
                    source,
                    if action == "TagResources" {
                        "Tag"
                    } else {
                        "Untag"
                    },
                    json!({"ResourceARN":a,"Tags":input["Tags"],"TagKeys":input["TagKeys"]}),
                )
                .await
            } else {
                Err(Error::new(
                    "ResourceNotFoundException",
                    "No supported resource owner is available",
                ))
            };
            if let Err(error) = result {
                failures.insert(a.into(),json!({"StatusCode":error.status.as_u16(),"ErrorCode":error.code,"ErrorMessage":error.message}));
            }
        }
        return Ok(json!({"FailedResourcesMap":failures}));
    }
    let mut entries = BTreeMap::<String, Value>::new();
    for (service, source) in owners {
        let mut cursor = String::new();
        loop {
            let page = call(
                store,
                ctx,
                services,
                headers,
                service,
                &source,
                "Catalog",
                json!({"After":cursor}),
            )
            .await?;
            for resource in page["Resources"]
                .as_array()
                .ok_or_else(|| Error::internal("Invalid owner catalog"))?
            {
                let a = resource["ResourceARN"]
                    .as_str()
                    .ok_or_else(|| Error::internal("Missing owner resource ARN"))?;
                let parts = arn(a, ctx)?;
                if parts[2] != service || (!parts[4].is_empty() && parts[4] != ctx.account) {
                    return Err(Error::internal("Owner returned an out-of-scope resource"));
                }
                let tags = resource["Tags"]
                    .as_object()
                    .ok_or_else(|| Error::internal("Invalid owner tags"))?;
                if tags.values().any(|v| !v.is_string()) {
                    return Err(Error::internal("Invalid owner tag value"));
                }
                if arns.is_empty() && tags.is_empty() {
                    continue;
                }
                if !arns.is_empty() && !arns.contains(&a) {
                    continue;
                }
                if !types.is_empty()
                    && !types.iter().any(|t| {
                        t.eq_ignore_ascii_case(service)
                            || resource["ResourceType"]
                                .as_str()
                                .is_some_and(|kind| kind.eq_ignore_ascii_case(t))
                    })
                {
                    continue;
                }
                if !filters.iter().all(|f| {
                    tags.get(f["Key"].as_str().unwrap()).is_some_and(|value| {
                        f["Values"]
                            .as_array()
                            .is_none_or(|vs| vs.is_empty() || vs.contains(value))
                    })
                }) {
                    continue;
                }
                entries.insert(a.into(), resource["Tags"].clone());
            }
            let next = page["Next"]
                .as_str()
                .ok_or_else(|| Error::internal("Missing owner catalog cursor"))?;
            if next.is_empty() {
                break;
            }
            if next <= cursor.as_str() {
                return Err(Error::internal("Owner catalog did not advance"));
            }
            cursor = next.into();
        }
    }
    let mut values = BTreeMap::new();
    for (a, tags) in entries {
        if action == "GetResources" {
            values.insert(a.clone(),json!({"ResourceARN":a,"Tags":tags.as_object().unwrap().iter().map(|(k,v)| json!({"Key":k,"Value":v})).collect::<Vec<_>>()}));
        } else {
            for (k, v) in tags.as_object().unwrap() {
                if action == "GetTagKeys" {
                    values.insert(k.clone(), json!(k));
                } else if Some(k.as_str()) == key {
                    let v = v.as_str().unwrap();
                    values.insert(v.into(), json!(v));
                }
            }
        }
    }
    let mut output = Vec::new();
    let mut tags = 0;
    let mut last = None;
    let mut more = false;
    for (id, value) in values {
        if !token.is_empty() && id <= after {
            continue;
        }
        let count = value["Tags"].as_array().map_or(0, Vec::len).max(1);
        if output.len() == size
            || (action == "GetResources" && !output.is_empty() && tags + count > tag_limit)
        {
            more = true;
            break;
        }
        tags += count;
        last = Some(id);
        output.push(value);
    }
    let next = if more {
        let token = uuid::Uuid::new_v4().to_string();
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        tx.execute("DELETE FROM tagging_pages WHERE expires<=?1", [now()])?;
        tx.execute("INSERT INTO tagging_pages(token,account,region,action,request,last,expires) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![token,ctx.account,ctx.region,action,fingerprint,last,now()+900])?;
        tx.commit()?;
        token
    } else {
        String::new()
    };
    let field = match action {
        "GetResources" => "ResourceTagMappingList",
        "GetTagKeys" => "TagKeys",
        _ => "TagValues",
    };
    Ok(json!({field:output,"PaginationToken":next}))
}

/// Embed an independent Tagging API with the same owner discovery as the CLI.
pub fn router(
    data: impl AsRef<std::path::Path>,
    services: Option<Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{Method, Uri},
        response::IntoResponse,
    };
    use std::sync::Arc;
    let store = Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State((store, services)): State<(Arc<Store>, Option<Discovery>)>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let result = async {
                    if method != Method::POST {
                        return Err(Error::unsupported("Tagging HTTP method"));
                    }
                    let target = cbor::action(&uri)
                        .or_else(|| {
                            headers
                                .get("x-amz-target")
                                .and_then(|v| v.to_str().ok())
                                .and_then(|v| v.strip_prefix("ResourceGroupsTaggingAPI_20170126."))
                        })
                        .ok_or_else(|| Error::unsupported("Tagging target"))?;
                    let mut ctx = Context::from_request(&headers, &uri, "");
                    ctx.resolve_credentials_discovered(&store, services.as_ref(), &headers, &uri)
                        .await?;
                    handle(
                        &store,
                        &ctx,
                        target,
                        &if cbor::action(&uri).is_some() {
                            cbor::decode(&body)?
                        } else {
                            serde_json::from_slice(&body)?
                        },
                        services.as_ref(),
                        &headers,
                    )
                    .await
                }
                .await;
                if cbor::action(&uri).is_some() {
                    return cbor::respond(result);
                }
                match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                }
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state((store, services)))
}
