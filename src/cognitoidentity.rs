//! Persistent Cognito Identity pool management, independently embeddable.
use crate::{Context, Error, Store};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS cognitoidentity_pools(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id));")?;
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn missing(id: &str) -> Error {
    let mut error = Error::new(
        "ResourceNotFoundException",
        format!("IdentityPool '{id}' not found."),
    );
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
pub(crate) fn parse_input(body: &[u8]) -> Result<Value, Error> {
    let error = || {
        Error::new(
            "SerializationException",
            "The request could not be parsed as valid JSON.",
        )
    };
    let input = if body.iter().all(u8::is_ascii_whitespace) {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| error())?
    };
    if !input.is_object() {
        return Err(error());
    }
    Ok(input)
}
// Match the upstream Jackson handler's scalar/string collection conversions.
fn scalar(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => String::new(),
        _ => value.to_string(),
    }
}
fn text(input: &Value, field: &str) -> Option<String> {
    input.get(field).filter(|v| !v.is_null()).map(scalar)
}
fn required(input: &Value, field: &str) -> Result<String, Error> {
    text(input, field)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| invalid(format!("{field} is required.")))
}
fn strings(value: &Value) -> Value {
    json!(
        value
            .as_array()
            .map(|a| a.iter().map(scalar).collect::<Vec<_>>())
            .unwrap_or_default()
    )
}
fn string_map(value: &Value) -> Value {
    Value::Object(
        value
            .as_object()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.clone(), json!(scalar(v))))
                    .collect()
            })
            .unwrap_or_default(),
    )
}
fn boolean(input: &Value, field: &str) -> Result<Option<bool>, Error> {
    match &input[field] {
        Value::Null => Ok(None),
        Value::Bool(b) => Ok(Some(*b)),
        _ => Err(Error::new(
            "SerializationException",
            format!("{field} must be a boolean."),
        )),
    }
}
fn coerced_boolean(value: &Value) -> bool {
    match value {
        Value::Bool(b) => *b,
        Value::String(s) => s.trim() == "true",
        Value::Number(n) => {
            n.as_i64().is_some_and(|v| v != 0) || n.as_u64().is_some_and(|v| v != 0)
        }
        _ => false,
    }
}
fn pool_shape(input: &Value) -> Result<Value, Error> {
    let allow = boolean(input,"AllowUnauthenticatedIdentities")?.ok_or_else(|| Error::new("ValidationException", "1 validation error detected: Value null at 'allowUnauthenticatedIdentities' failed to satisfy constraint: Member must not be null"))?;
    let mut pool = json!({"IdentityPoolId":text(input,"IdentityPoolId"),"IdentityPoolName":text(input,"IdentityPoolName"),"AllowUnauthenticatedIdentities":allow,"AllowClassicFlow":coerced_boolean(&input["AllowClassicFlow"]),"SupportedLoginProviders":string_map(&input["SupportedLoginProviders"]),"OpenIdConnectProviderARNs":strings(&input["OpenIdConnectProviderARNs"]),"SamlProviderARNs":strings(&input["SamlProviderARNs"]),"IdentityPoolTags":string_map(&input["IdentityPoolTags"]),"CognitoIdentityProviders":[]});
    if let Some(name) = text(input, "DeveloperProviderName") {
        pool["DeveloperProviderName"] = json!(name);
    }
    if let Some(providers) = input["CognitoIdentityProviders"].as_array() {
        pool["CognitoIdentityProviders"] = json!(providers.iter().map(|p| json!({"ProviderName":text(p,"ProviderName"),"ClientId":text(p,"ClientId"),"ServerSideTokenCheck":coerced_boolean(&p["ServerSideTokenCheck"])})).collect::<Vec<_>>());
    }
    Ok(pool)
}
fn validate_pool(pool: &Value) -> Result<(), Error> {
    let name = pool["IdentityPoolName"].as_str().unwrap_or_default();
    if name.trim().is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_ \t\n\r\x0b\x0c+=,.@-".contains(&b))
    {
        return Err(invalid(
            "IdentityPoolName must be 1-128 characters matching [\\w\\s+=,.@-]+.",
        ));
    }
    if let Some(name) = pool["DeveloperProviderName"].as_str() {
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return Err(invalid(
                "DeveloperProviderName must be 1-128 characters matching [\\w._-]+.",
            ));
        }
    }
    Ok(())
}
fn read(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM cognitoidentity_pools WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(|| missing(id))?)?)
}
fn save(db: &Connection, ctx: &Context, id: &str, doc: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO cognitoidentity_pools(account,region,id,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,doc.to_string()])?;
    Ok(())
}

/// Execute one management operation atomically in the caller's account and region.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = match action {
        "CreateIdentityPool" => {
            let mut pool = pool_shape(input)?;
            validate_pool(&pool)?;
            let id = format!("{}:{}", ctx.region, uuid::Uuid::new_v4());
            pool["IdentityPoolId"] = json!(id);
            let doc = json!({"pool":pool,"roles":{},"mappings":{},"principal":{}});
            save(&tx, ctx, &id, &doc)?;
            pool
        }
        "ListIdentityPools" => {
            let max = match &input["MaxResults"] {
                Value::Number(n) => n
                    .as_i64()
                    .map(|n| n as i32)
                    .or_else(|| n.as_u64().map(|n| n as i32))
                    .unwrap_or_else(|| n.as_f64().unwrap_or_default() as i32),
                _ => 60,
            };
            if !(1..=60).contains(&max) {
                return Err(invalid("MaxResults must be between 1 and 60."));
            }
            let token = text(input, "NextToken").unwrap_or_default();
            let offset = if token.trim().is_empty() {
                0
            } else {
                token
                    .parse::<i32>()
                    .ok()
                    .filter(|n| *n >= 0)
                    .ok_or_else(|| invalid(format!("Invalid NextToken: {token}")))?
            };
            let mut stmt = tx.prepare("SELECT document FROM cognitoidentity_pools WHERE account=?1 AND region=?2 ORDER BY id LIMIT ?3 OFFSET ?4")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region, max + 1, offset], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut values = Vec::new();
            for raw in rows.iter().take(max as usize) {
                let doc: Value = serde_json::from_str(raw)?;
                values.push(json!({"IdentityPoolId":doc["pool"]["IdentityPoolId"],"IdentityPoolName":doc["pool"]["IdentityPoolName"]}));
            }
            let mut result = json!({"IdentityPools":values});
            if rows.len() > max as usize {
                result["NextToken"] = json!((i64::from(offset) + i64::from(max)).to_string());
            }
            result
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let tags = string_map(&input["Tags"]);
            let keys = strings(&input["TagKeys"]);
            if action == "TagResource" && tags.as_object().unwrap().is_empty() {
                return Err(invalid("Tags is required."));
            }
            if action == "UntagResource" && keys.as_array().unwrap().is_empty() {
                return Err(invalid("TagKeys is required."));
            }
            let arn = text(input, "ResourceArn").unwrap_or_else(|| "null".into());
            let parts: Vec<_> = arn.splitn(6, ':').collect();
            if parts.len() != 6
                || parts[0] != "arn"
                || parts[1].is_empty()
                || parts[2] != "cognito-identity"
                || !parts[5].starts_with("identitypool/")
            {
                return Err(invalid(format!("Invalid ResourceArn: {arn}")));
            }
            let id = &parts[5][13..];
            let mut owner = ctx.clone();
            if !parts[3].is_empty() {
                owner.region = parts[3].into();
            }
            if parts[4] != ctx.account || parts[1] != owner.partition() {
                return Err(missing(id));
            }
            let mut doc = read(&tx, &owner, id)?;
            let stored = doc["pool"]["IdentityPoolTags"].as_object_mut().unwrap();
            match action {
                "TagResource" => stored.extend(tags.as_object().unwrap().clone()),
                "UntagResource" => {
                    for key in keys.as_array().unwrap() {
                        stored.remove(key.as_str().unwrap());
                    }
                }
                _ => (),
            }
            if action == "ListTagsForResource" {
                json!({"Tags":stored})
            } else {
                save(&tx, &owner, id, &doc)?;
                json!({})
            }
        }
        "DescribeIdentityPool"
        | "UpdateIdentityPool"
        | "DeleteIdentityPool"
        | "SetIdentityPoolRoles"
        | "GetIdentityPoolRoles"
        | "SetPrincipalTagAttributeMap"
        | "GetPrincipalTagAttributeMap" => {
            // Handler shape validation precedes service lookup in Floci.
            let shape = if action == "UpdateIdentityPool" {
                Some(pool_shape(input)?)
            } else {
                None
            };
            let defaults = if action == "SetPrincipalTagAttributeMap" {
                boolean(input, "UseDefaults")?.unwrap_or(false)
            } else {
                false
            };
            let id = required(input, "IdentityPoolId")?;
            let mut doc = read(&tx, ctx, &id)?;
            match action {
                "DescribeIdentityPool" => doc["pool"].clone(),
                "UpdateIdentityPool" => {
                    let mut pool = shape.unwrap();
                    validate_pool(&pool)?;
                    // AWS preserves tags omitted by Terraform and the once-set developer
                    // provider. Explicit tags still replace the complete tag set.
                    if !input
                        .as_object()
                        .is_some_and(|m| m.contains_key("IdentityPoolTags"))
                    {
                        pool["IdentityPoolTags"] = doc["pool"]["IdentityPoolTags"].clone();
                    }
                    if let Some(provider) = doc["pool"].get("DeveloperProviderName") {
                        pool["DeveloperProviderName"] = provider.clone();
                    }
                    doc["pool"] = pool.clone();
                    save(&tx, ctx, &id, &doc)?;
                    pool
                }
                "DeleteIdentityPool" => {
                    tx.execute("DELETE FROM cognitoidentity_pools WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id])?;
                    json!({})
                }
                "GetIdentityPoolRoles" => {
                    json!({"IdentityPoolId":id,"Roles":doc["roles"],"RoleMappings":doc["mappings"]})
                }
                "SetIdentityPoolRoles" => {
                    let roles = string_map(&input["Roles"]);
                    if !input["Roles"].is_object() {
                        return Err(invalid("Roles is required."));
                    }
                    for (key, value) in roles.as_object().unwrap() {
                        if key != "authenticated" && key != "unauthenticated" {
                            return Err(invalid(format!(
                                "Role key '{key}' must be one of authenticated, unauthenticated."
                            )));
                        }
                        if value.as_str().unwrap().trim().is_empty() {
                            return Err(invalid(format!(
                                "Role ARN for '{key}' must not be empty."
                            )));
                        }
                    }
                    let mappings = input["RoleMappings"]
                        .as_object()
                        .cloned()
                        .unwrap_or_default();
                    for (key, value) in &mappings {
                        match value["Type"].as_str() {
                            Some("Token") => (),
                            Some("Rules") => {
                                if !value["RulesConfiguration"]["Rules"]
                                    .as_array()
                                    .is_some_and(|a| !a.is_empty())
                                {
                                    return Err(invalid(format!(
                                        "RoleMapping '{key}' of type Rules requires RulesConfiguration.Rules."
                                    )));
                                }
                            }
                            _ => {
                                return Err(invalid(format!(
                                    "RoleMapping Type for '{key}' must be one of Token, Rules."
                                )));
                            }
                        }
                    }
                    doc["roles"] = roles;
                    doc["mappings"] = json!(mappings);
                    save(&tx, ctx, &id, &doc)?;
                    json!({})
                }
                _ => {
                    let provider = required(input, "IdentityProviderName")?;
                    if action == "SetPrincipalTagAttributeMap" {
                        doc["principal"][&provider] = json!({"UseDefaults":defaults,"PrincipalTags":string_map(&input["PrincipalTags"])});
                        save(&tx, ctx, &id, &doc)?;
                    }
                    let mapping = &doc["principal"][&provider];
                    json!({"IdentityPoolId":id,"IdentityProviderName":provider,"UseDefaults":mapping["UseDefaults"].as_bool().unwrap_or(false),"PrincipalTags":mapping.get("PrincipalTags").cloned().unwrap_or_else(|| json!({}))})
                }
            }
        }
        _ => {
            return Err(Error::new(
                "UnknownOperationException",
                format!("Operation {action} is not supported by aws-emulated"),
            ));
        }
    };
    tx.commit()?;
    Ok(output)
}

/// Embed Cognito Identity without the CLI or other service modules.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::{DefaultBodyLimit, State},
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let result = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("Cognito Identity HTTP method"));
                    }
                    let action = headers
                        .get("x-amz-target")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.strip_prefix("AWSCognitoIdentityService."))
                        .ok_or_else(|| invalid("Missing Cognito Identity action"))?;
                    let mut ctx = Context::from_request(&headers, &uri, "");
                    ctx.resolve_credentials(&store, &headers, &uri)?;
                    handle(&store, &ctx, action, &parse_input(&body)?)
                })();
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().unwrap(),
                );
                response.headers_mut().insert(
                    "x-amzn-requestid",
                    crate::request_metadata::id().parse().unwrap(),
                );
                response
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(store))
}
