//! Optional persistent Lambda deployment and version management.
mod aliases;
mod capacity;
pub(crate) mod scaling;
mod code;
mod concurrency;
mod destinations;
mod events;
mod image;
#[cfg(any(
    feature = "ssm",
    feature = "appconfig",
    feature = "stepfunctions",
    feature = "apigatewayv2",
    feature = "apigateway"
))]
mod invocation;
mod layers;
mod recursion;
mod runtime_management;
#[cfg(any(
    feature = "ssm",
    feature = "appconfig",
    feature = "stepfunctions",
    feature = "apigatewayv2",
    feature = "apigateway"
))]
pub(crate) use invocation::Invocation as ServiceInvocation;
mod policy;
mod urls;
pub use events::{claim_event, recover_events};
pub use urls::Urls;
mod mappings;
mod runtime;
mod streaming;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
pub use mappings::{claim_mapping, recover_mappings};
use base64::Engine;
#[cfg(any(feature = "sqs", feature = "discovery"))]
pub use mappings::deliver_settlements;
pub use runtime::Runtimes;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const API_PREFIXES: &[&str] = &[
    "/2014-11-13/",
    "/2021-11-15/",
    "/2015-03-31/",
    "/2016-08-19/",
    "/2017-03-31/",
    "/2017-10-31/",
    "/2018-10-31/",
    "/2019-09-30/",
    "/2019-09-25/",
    "/2020-06-30/",
    "/2021-07-20/",
    "/2021-10-31/",
    "/2024-08-31/",
    "/2025-11-30/",
];

pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    if url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .any(|(key, _)| key == "AWSAccessKeyId")
    {
        return false;
    }
    let credential = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split("Credential=").nth(1))
        .and_then(|value| value.split(',').next())
        .map(str::to_owned)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(key, _)| key == "X-Amz-Credential")
                .map(|(_, value)| value.into_owned())
        });
    if let Some(service) = credential
        .as_deref()
        .and_then(|value| value.split('/').nth(3))
    {
        return service == "lambda";
    }
    API_PREFIXES
        .iter()
        .any(|prefix| uri.path().starts_with(prefix))
}

#[allow(clippy::too_many_arguments)]
pub async fn handle(
    store: &Store,
    runtimes: &std::sync::Arc<Runtimes>,
    urls: &Urls,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let request_id = uuid::Uuid::new_v4().to_string();
    let result = async {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let parts = path_parts(uri)?;
        if parts.len() == 4
            && parts[1] == "functions"
            && matches!(
                (parts[0].as_str(), parts[3].as_str()),
                ("2015-03-31", "invocations")
                    | ("2014-11-13", "invoke-async")
                    | ("2021-11-15", "response-streaming-invocations")
            )
            && *method == Method::POST
        {
            let query: std::collections::BTreeMap<_, _> =
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .into_owned()
                    .collect();
            let (name, version) =
                resolve(&ctx, &parts[2], query.get("Qualifier").map(String::as_str))?;
            let (config, code, _) = load(&*store.lock()?, &ctx, &name, &version, true)?;
            if config.get("CapacityProviderConfig").is_some()
                && (parts[2].ends_with(":$LATEST") || query.get("Qualifier").is_some_and(|q| q == "$LATEST"))
            {
                return Err(conflict("The unpublished managed version is not invocable"));
            }
            let header = |key| headers.get(key).and_then(|v| v.to_str().ok());
            let streaming = parts[3] == "response-streaming-invocations";
            let invocation_type = if parts[3] == "invoke-async" {
                "Event"
            } else {
                header("x-amz-invocation-type").unwrap_or("RequestResponse")
            };
            if streaming && headers.contains_key("x-amz-tenant-id") {
                return Err(invalid("Tenant isolation is not supported"));
            }
            match invocation_type {
                "DryRun" if !streaming => return Ok(StatusCode::NO_CONTENT.into_response()),
                "DryRun" => {}
                "Event" if !streaming => {}
                "RequestResponse" => {}
                _ => return Err(invalid("Invalid invocation type")),
            }
            let logs = match header("x-amz-log-type").unwrap_or("None") {
                "None" => false,
                "Tail" => true,
                _ => return Err(invalid("Invalid log type")),
            };
            let limit = if invocation_type == "Event" {
                1024 * 1024
            } else {
                6 * 1024 * 1024
            };
            if body.len() > limit {
                let mut error = Error::new(
                    "RequestTooLargeException",
                    format!("Invocation exceeds {} MiB", limit / 1024 / 1024),
                );
                error.status = StatusCode::PAYLOAD_TOO_LARGE;
                return Err(error);
            }
            let payload = if body.is_empty() {
                Bytes::from_static(b"{}")
            } else {
                body
            };
            serde_json::from_slice::<Value>(&payload).map_err(|_| {
                Error::new(
                    "InvalidRequestContentException",
                    "Invocation payload must be JSON",
                )
            })?;
            if invocation_type == "Event" {
                events::enqueue(
                    &*store.lock()?,
                    &ctx,
                    &name,
                    &version,
                    required(&config, "Version")?,
                    &payload,
                    0,
                )?;
                return Ok(StatusCode::ACCEPTED.into_response());
            }
            let client_context = if let Some(encoded) = header("x-amz-client-context") {
                if encoded.len() > 3583 {
                    return Err(invalid("ClientContext exceeds 3583 encoded bytes"));
                }
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|_| invalid("ClientContext must be base64 JSON"))?;
                let value: Value = serde_json::from_slice(&decoded)
                    .map_err(|_| invalid("ClientContext must be base64 JSON"))?;
                if !value.is_object() {
                    return Err(invalid("ClientContext must be an object"));
                }
                Some(serde_json::to_string(&value).expect("client context JSON"))
            } else {
                None
            };
            if invocation_type == "DryRun" {
                return Ok(StatusCode::NO_CONTENT.into_response());
            }
            if streaming {
                let version = required(&config, "Version")?.to_owned();
                let invocation = streaming::start(
                    runtimes.clone(), ctx, config, code, payload, client_context, logs,
                    request_id.clone(),
                ).await?;
                return Ok(streaming::response(&version, logs, invocation));
            }
            let output = runtimes
                .invoke(
                    &ctx,
                    &config,
                    &code,
                    payload,
                    client_context,
                    logs,
                    &request_id,
                    None,
                    || Ok(()),
                )
                .await?;
            let mut response =
                ([("content-type", "application/json")], output.body).into_response();
            response.headers_mut().insert(
                "x-amz-executed-version",
                config["Version"]
                    .as_str()
                    .expect("version")
                    .parse()
                    .expect("version header"),
            );
            if output.failed {
                response.headers_mut().insert(
                    "x-amz-function-error",
                    "Unhandled".parse().expect("error header"),
                );
            }
            if logs {
                response.headers_mut().insert(
                    "x-amz-log-result",
                    base64::engine::general_purpose::STANDARD
                        .encode(output.logs)
                        .parse()
                        .expect("log header"),
                );
            }
            return Ok(response);
        }
        if parts.first().is_some_and(|part| part == "2021-10-31") {
            return urls.configure(&ctx, method, uri, &parts, &body);
        }
        if parts.len() == 4
            && parts[0] == "2019-09-30"
            && parts[1] == "functions"
            && parts[3] == "provisioned-concurrency"
        {
            return concurrency::provisioned(store, runtimes, &ctx, method, uri, &parts, &body)
                .await;
        }
        if parts.first().is_some_and(|p| p == "2015-03-31")
            && parts.get(1).is_some_and(|p| p == "event-source-mappings")
        {
            if parts.len() > 3 {
                return Err(Error::unsupported("Lambda event-source mapping path"));
            }
            let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
            let input = if body.is_empty() {
                json!({})
            } else {
                serde_json::from_slice(&body).map_err(|_| {
                    Error::new("InvalidRequestContentException", "Invalid JSON request")
                })?
            };
            return mappings::handle(
                store,
                &ctx,
                method,
                parts.get(2).map(String::as_str),
                &query,
                &input,
                runtimes,
            )
            .await;
        }
        let response = dispatch(
            store,
            &ctx,
            method,
            uri,
            &body,
            #[cfg(feature = "discovery")]
            runtimes.services.as_ref(),
        )
        .await?;
        if parts.len() >= 3
            && parts[0] == "2015-03-31"
            && parts[1] == "functions"
            && ((*method == Method::DELETE && parts.len() == 3)
                || (*method == Method::PUT
                    && parts
                        .get(3)
                        .is_some_and(|p| matches!(p.as_str(), "code" | "configuration"))))
        {
            let query: std::collections::BTreeMap<_, _> =
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .into_owned()
                    .collect();
            let (name, version) =
                resolve(&ctx, &parts[2], query.get("Qualifier").map(String::as_str))?;
            runtimes
                .invalidate(
                    &ctx,
                    &name,
                    if *method == Method::DELETE && version == "$LATEST" {
                        None
                    } else {
                        Some(&version)
                    },
                )
                .await;
        }
        Ok::<_, Error>(response)
    }
    .await;
    let mut response = match result {
        Ok(response) => response,
        Err(error) => error.json_response(),
    };
    response
        .headers_mut()
        .insert("x-amzn-requestid", request_id.parse().expect("request ID"));
    response
}

fn path_parts(uri: &Uri) -> Result<Vec<String>, Error> {
    uri.path()
        .trim_end_matches('/')
        .split('/')
        .skip(1)
        .map(|part| {
            percent_encoding::percent_decode_str(part)
                .decode_utf8()
                .map(|s| s.into_owned())
                .map_err(|_| invalid("Invalid path encoding"))
        })
        .collect()
}

async fn dispatch(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    body: &[u8],
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Response, Error> {
    if !API_PREFIXES
        .iter()
        .any(|prefix| uri.path().starts_with(prefix))
    {
        return Err(Error::unsupported("Lambda API version"));
    }
    let parts = path_parts(uri)?;
    let query: std::collections::BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let input: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body)
            .map_err(|_| Error::new("InvalidRequestContentException", "Invalid JSON request"))?
    };
    #[cfg(feature = "discovery")]
    let prepared = match image::prepare(store, ctx, method, &parts, &query, &input, services).await? {
        Some(image) => Some(image),
        None => code::prepare_s3(store, ctx, method, &parts, &query, &input, services).await?,
    };
    #[cfg(not(feature = "discovery"))]
    let prepared: Option<(Vec<u8>, Option<String>)> = None;
    let mut db = store.lock()?;
    if parts[0] == "2025-11-30" {
        if parts.len() == 4 && parts[1] == "functions" && parts[3] == "function-scaling-config" {
            let version = query.get("Qualifier").ok_or_else(|| invalid("Qualifier is required"))?;
            return scaling::handle(&mut db, ctx, method, &parts[2], version, &input);
        }
        if parts.get(1).is_some_and(|s| s == "capacity-providers") {
            return capacity::handle(&db, ctx, method, &parts, uri, &query, &input);
        }
        return Err(Error::unsupported("Lambda managed instances path"));
    }
    if parts.as_slice() == ["2016-08-19", "account-settings"] && *method == Method::GET {
        return concurrency::account_settings(&db, ctx);
    }
    if parts.first().is_some_and(|p| p == "2018-10-31")
        && parts.get(1).is_some_and(|p| p == "layers")
    {
        return layers::handle(
            &mut db,
            ctx,
            method,
            &parts,
            &query,
            &input,
            prepared.map(|(code, _)| code),
        );
    }
    if parts.len() == 2 && parts[0] == "2015-03-31" && parts[1] == "functions" {
        return match *method {
            Method::POST => {
                let name = required(&input, "FunctionName")?;
                validate_name(name)?;
                if exists(&db, ctx, name, "$LATEST")? {
                    return Err(conflict("Function already exists"));
                }
                let code = code::decode(
                    &db,
                    ctx,
                    &input["Code"],
                    input["PackageType"].as_str().unwrap_or("Zip"),
                    prepared.map(|(code, _)| code),
                )?;
                let config = configuration(&db, ctx, name, &input, None, &code)?;
                let tags = input.get("Tags").cloned().unwrap_or(json!({}));
                validate_tags(&tags)?;
                let tx = db.transaction()?;
                save(&tx, ctx, &config, &code, &tags)?;
                tx.execute("UPDATE lambda_functions SET s3_source=?4 WHERE account=?1 AND region=?2 AND name=?3 AND version='$LATEST'", params![ctx.account,ctx.region,name,code::s3_owner(&tx)?])?;
                let config = if input["Publish"].as_bool() == Some(true) || input.get("PublishTo").is_some() {
                    publish(&tx, ctx, name, &input)?
                } else {
                    config
                };
                tx.commit()?;
                Ok((StatusCode::CREATED, axum::Json(config)).into_response())
            }
            Method::GET => {
                if query.get("FunctionVersion").is_some_and(|v| v != "ALL") {
                    return Err(invalid("FunctionVersion must be ALL"));
                }
                let all = query.contains_key("FunctionVersion");
                let mut statement = db.prepare("SELECT configuration FROM lambda_functions WHERE account=?1 AND region=?2 AND (?3 OR version='$LATEST') ORDER BY name, CASE WHEN version='$LATEST' THEN 0 ELSE CAST(version AS INTEGER) END")?;
                let values = statement
                    .query_map(params![ctx.account, ctx.region, all], |r| {
                        r.get::<_, String>(0)
                    })?
                    .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                    .collect::<Result<Vec<_>, Error>>()?;
                Ok(axum::Json(page(values, "Functions", &query)?).into_response())
            }
            _ => Err(Error::unsupported("Lambda functions method")),
        };
    }
    if parts.len() < 3 {
        return Err(Error::unsupported("Lambda path"));
    }
    if parts[0] == "2017-03-31" && parts[1] == "tags" && parts.len() == 3 {
        if parts[2].contains(":capacity-provider:") {
            return capacity::handle(&db, ctx, method, &parts, uri, &query, &input);
        }
        if parts[2].contains(":event-source-mapping:") {
            return mappings::tags(&db, ctx, &parts[2], method, uri, &input);
        }
        return tag_function(&db, ctx, &parts[2], method, uri, &input);
    }
    if parts[1] != "functions" {
        return Err(Error::unsupported("Lambda path"));
    }
    let (name, version) = resolve(ctx, &parts[2], query.get("Qualifier").map(String::as_str))?;
    let action = parts.get(3).map(String::as_str).unwrap_or("");
    if parts.len() == 4 && parts[0] == "2024-08-31" && action == "recursion-config" {
        return recursion::configuration(&db, ctx, &name, &version, method, &input);
    }
    if parts[0] == "2015-03-31" && action == "aliases" {
        if version != "$LATEST" || parts.len() > 5 {
            return Err(invalid(
                "Aliases require an unqualified function and a valid alias path",
            ));
        }
        if !exists(&db, ctx, &name, "$LATEST")? {
            return Err(not_found("Function not found"));
        }
        return aliases::handle(
            &db,
            ctx,
            &name,
            method,
            parts.get(4).map(String::as_str),
            &query,
            &input,
        );
    }
    if parts[0] == "2015-03-31" && action == "policy" {
        if !exists(&db, ctx, &name, &version)? {
            return Err(not_found("Function not found"));
        }
        if parts.len() > 5 {
            return Err(Error::unsupported("Lambda policy path"));
        }
        if version == "$LATEST"
            && (query.contains_key("Qualifier") || parts[2].ends_with(":$LATEST"))
        {
            return Err(if *method == Method::POST {
                invalid(
                    "Policies cannot be attached to $LATEST; omit the qualifier for a function policy",
                )
            } else {
                not_found("Policy not found")
            });
        }
        return policy::handle(
            &db,
            ctx,
            &name,
            &version,
            method,
            parts.get(4).map(String::as_str),
            &query,
            &input,
        );
    }

    if parts.len() == 4
        && action == "concurrency"
        && ((parts[0] == "2019-09-30" && *method == Method::GET)
            || (parts[0] == "2017-10-31" && matches!(*method, Method::PUT | Method::DELETE)))
    {
        return concurrency::reserved(&db, ctx, &name, &version, method, &input);
    }
    let (mut config, mut code, tags) = load(&db, ctx, &name, &version, false)?;
    if parts[0] == "2019-09-25" && action == "event-invoke-config" {
        return events::configuration(
            &db,
            ctx,
            &config,
            &version,
            method,
            parts.get(4).map(String::as_str),
            &query,
            &input,
        );
    }
    if parts.len()==4 && parts[0] == "2021-07-20" && action == "runtime-management-config" {
        return runtime_management::configuration(&db,ctx,&name,&version,&config,method,&input);
    }
    if parts[0] == "2020-06-30" && action == "code-signing-config" && *method == Method::GET {
        return Ok(axum::Json(json!({"FunctionName":name})).into_response());
    }
    if parts[0] != "2015-03-31" {
        return Err(Error::unsupported("Lambda API version or operation"));
    }
    match (method.as_str(), action) {
        ("GET", "") => {
            let location = if config["PackageType"] == "Image" {
                let image: Value = serde_json::from_slice(&code)?;
                json!({"RepositoryType":"ECR","ImageUri":image["ImageUri"],"ResolvedImageUri":image["ResolvedImageUri"]})
            } else {
                let encoded = percent_encoding::utf8_percent_encode(
                    &name,
                    percent_encoding::NON_ALPHANUMERIC,
                );
                let credential =
                    format!("{}/local/{}/lambda/aws4_request", ctx.account, ctx.region);
                let query = url::form_urlencoded::Serializer::new(String::new())
                    .append_pair("Qualifier", config["Version"].as_str().expect("version"))
                    .append_pair("X-Amz-Credential", &credential)
                    .finish();
                json!({"RepositoryType":"S3","Location":format!("{}/2015-03-31/functions/{encoded}/code?{query}",ctx.endpoint)})
            };
            let mut response = json!({"Configuration":config,"Code":location,"Tags":tags});
            if let Some(count) = concurrency::reservation(&db, ctx, &name)? {
                response["Concurrency"] = json!({"ReservedConcurrentExecutions":count});
            }
            Ok(axum::Json(response).into_response())
        }
        ("GET", "code") => {
            if config["PackageType"] == "Image" {
                return Err(invalid(
                    "Container-image functions do not expose ZIP downloads",
                ));
            }
            Ok(([("content-type", "application/zip")], code).into_response())
        }
        ("GET", "configuration") => Ok(axum::Json(config).into_response()),
        ("DELETE", "") => {
            revision(&config, query.get("RevisionId").map(String::as_str))?;
            if version != "$LATEST" && version != "$LATEST.PUBLISHED" && !version.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("Use DeleteAlias to delete an alias"));
            }
            let tx = db.transaction()?;
            if version == "$LATEST" {
                if query.contains_key("Qualifier") || parts[2].ends_with(":$LATEST") {
                    return Err(invalid("Cannot delete $LATEST using a qualifier"));
                }
                remove_targets(&tx, ctx, &name, None)?;
                tx.execute(
                    "DELETE FROM lambda_aliases WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                )?;
                tx.execute(
                    "DELETE FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                )?;
            } else {
                if aliases::protects(&tx, ctx, &name, &version)? {
                    return Err(conflict("Function version is referenced by an alias"));
                }
                remove_targets(&tx, ctx, &name, Some(&version))?;
                tx.execute("DELETE FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4", params![ctx.account,ctx.region,name,version])?;
            }
            tx.commit()?;
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        ("PUT", "configuration" | "code") => {
            if version != "$LATEST" {
                return Err(invalid("Published versions cannot be modified"));
            }
            revision(&config, input.get("RevisionId").and_then(Value::as_str))?;
            if let Some((_, Some(expected))) = &prepared {
                revision(&config, Some(expected))?;
            }
            if action == "code" {
                if input["DryRun"].as_bool() == Some(true) {
                    return Err(Error::unsupported("Lambda UpdateFunctionCode DryRun"));
                }
                code = code::decode(
                    &db,
                    ctx,
                    &input,
                    config["PackageType"].as_str().unwrap_or("Zip"),
                    prepared.map(|(code, _)| code),
                )?;
                config = configuration(&db, ctx, &name, &input, Some(&config), &code)?;
            } else {
                config = configuration(&db, ctx, &name, &input, Some(&config), &code)?;
            }
            let tx = db.transaction()?;
            save(&tx, ctx, &config, &code, &tags)?;
            let config = if input["Publish"].as_bool() == Some(true) || input.get("PublishTo").is_some() {
                // The caller's revision was checked before saving the new code.
                let mut publication = json!({});
                if let Some(target) = input.get("PublishTo") {
                    publication["PublishTo"] = target.clone();
                }
                publish(&tx, ctx, &name, &publication)?
            } else {
                config
            };
            tx.commit()?;
            Ok(axum::Json(config).into_response())
        }
        ("POST", "versions") => {
            if version != "$LATEST" {
                return Err(invalid("PublishVersion requires an unqualified function"));
            }
            let tx = db.transaction()?;
            let config = publish(&tx, ctx, &name, &input)?;
            tx.commit()?;
            Ok((StatusCode::CREATED, axum::Json(config)).into_response())
        }
        ("GET", "versions") => {
            let mut statement = db.prepare("SELECT configuration FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 ORDER BY CASE WHEN version='$LATEST' THEN 0 ELSE CAST(version AS INTEGER) END")?;
            let values = statement
                .query_map(params![ctx.account, ctx.region, name], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            Ok(axum::Json(page(values, "Versions", &query)?).into_response())
        }
        _ => Err(Error::unsupported("Lambda operation")),
    }
}

fn configuration(
    db: &Connection,
    ctx: &Context,
    name: &str,
    input: &Value,
    previous: Option<&Value>,
    code: &[u8],
) -> Result<Value, Error> {
    let package = previous
        .map(|v| &v["PackageType"])
        .or_else(|| input.get("PackageType"))
        .and_then(Value::as_str)
        .unwrap_or("Zip");
    if !matches!(package, "Zip" | "Image") {
        return Err(invalid("PackageType must be Zip or Image"));
    }
    if input.get("PackageType").is_some_and(|v| v != package) {
        return Err(invalid("A function's PackageType cannot be changed"));
    }
    for field in [
        "DurableConfig",
        "RuntimeConfig",
        "AcceleratorConfig",
    ] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!("Lambda {field}")));
        }
    }
    if input
        .get("FileSystemConfigs")
        .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
    {
        return Err(Error::unsupported("Lambda FileSystemConfigs"));
    }
    for (field, subfield) in [
        ("VpcConfig", "SubnetIds"),
        ("VpcConfig", "SecurityGroupIds"),
    ] {
        if input[field]
            .get(subfield)
            .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
        {
            return Err(Error::unsupported("Lambda VPC attachment"));
        }
    }
    for field in ["KMSKeyArn", "CodeSigningConfigArn"] {
        if input
            .get(field)
            .is_some_and(|v| v.as_str().is_none_or(|s| !s.is_empty()))
        {
            return Err(Error::unsupported(&format!("Lambda {field}")));
        }
    }
    if input["TracingConfig"]
        .get("Mode")
        .is_some_and(|v| v != "PassThrough")
    {
        return Err(Error::unsupported("Lambda active tracing"));
    }
    if input["SnapStart"]
        .get("ApplyOn")
        .is_some_and(|v| v != "None")
    {
        return Err(Error::unsupported("Lambda SnapStart"));
    }
    let mut config = previous.cloned().unwrap_or_else(|| json!({"FunctionName":name,"FunctionArn":format!("arn:{}:lambda:{}:{}:function:{name}",ctx.partition(),ctx.region,ctx.account),"Version":"$LATEST","Description":"","Timeout":3,"MemorySize":128,"Architectures":["x86_64"],"EphemeralStorage":{"Size":512},"TracingConfig":{"Mode":"PassThrough"},"PackageType":"Zip","State":"Active","LastUpdateStatus":"Successful","Layers":[]}));
    config["PackageType"] = json!(package);
    if let Some(binding) = input.get("CapacityProviderConfig") {
        scaling::bind(db, ctx, binding)?;
        config["CapacityProviderConfig"] = binding.clone();
        config["State"] = json!("ActiveNonInvocable");
    }
    for field in [
        "Runtime",
        "Role",
        "Handler",
        "Description",
        "Timeout",
        "MemorySize",
        "Environment",
        "Architectures",
        "EphemeralStorage",
    ] {
        if let Some(value) = input.get(field) {
            config[field] = value.clone();
        }
    }
    if let Some(dead_letter) = input.get("DeadLetterConfig") {
        let value = dead_letter
            .as_object()
            .ok_or_else(|| invalid("DeadLetterConfig must be an object"))?;
        let arn = value
            .get("TargetArn")
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| invalid("DeadLetterConfig TargetArn must be a string"))
            })
            .transpose()?
            .unwrap_or_default();
        if !arn.is_empty() {
            if !matches!(arn.split(':').nth(2), Some("sqs" | "sns")) {
                return Err(invalid(
                    "DeadLetterConfig requires an SQS queue or SNS topic",
                ));
            }
            destinations::validate(db, ctx, arn)?;
            config["DeadLetterConfig"] = json!({"TargetArn":arn});
        } else {
            config["DeadLetterConfig"] = json!({});
        }
    }
    if let Some(logging) = input.get("LoggingConfig") {
        config["LoggingConfig"] = logging_config(name, logging)?;
    } else if config.get("LoggingConfig").is_none() {
        config["LoggingConfig"] = logging_config(name, &json!({}))?;
    }
    if package == "Zip" {
        if input.get("ImageConfig").is_some() {
            return Err(invalid("ImageConfig requires an image function"));
        }
        let runtime = required(&config, "Runtime")?;
        if !matches!(
            runtime,
            "python3.11"
                | "python3.12"
                | "python3.13"
                | "python3.14"
                | "nodejs20.x"
                | "nodejs22.x"
                | "nodejs24.x"
                | "nodejs18.x"
        ) {
            return Err(Error::unsupported(
                "Lambda runtime (Python 3.11–3.14 and Node 18–24 are supported)",
            ));
        }
        let handler = required(&config, "Handler")?;
        if !handler.contains('.') || handler.chars().any(char::is_whitespace) || handler.len() > 128
        {
            return Err(invalid("Invalid handler"));
        }
    } else {
        image::configure(input, &mut config)?;
    }
    let role = required(&config, "Role")?;
    if !role.starts_with(&format!(
        "arn:{}:iam::{}:role/",
        ctx.partition(),
        ctx.account
    )) || role.ends_with('/')
    {
        return Err(invalid(
            "Role must be an IAM role ARN in the function account",
        ));
    }
    if config["Architectures"] != json!(["x86_64"]) {
        return Err(Error::unsupported("Lambda non-x86_64 architecture"));
    }
    for (field, min, max) in [("Timeout", 1, 900), ("MemorySize", 128, 10240)] {
        if config[field].as_u64().is_none_or(|v| v < min || v > max) {
            return Err(invalid(&format!("{field} must be between {min} and {max}")));
        }
    }
    if config["EphemeralStorage"]["Size"]
        .as_u64()
        .is_none_or(|size| !(512..=10240).contains(&size))
    {
        return Err(invalid(
            "EphemeralStorage.Size must be between 512 and 10240 MiB",
        ));
    }
    if config["Description"].as_str().is_none_or(|v| v.len() > 256) {
        return Err(invalid("Description must be at most 256 bytes"));
    }
    if let Some(environment) = config.get("Environment") {
        let environment = environment
            .as_object()
            .ok_or_else(|| invalid("Environment must be an object"))?;
        let vars = environment
            .get("Variables")
            .map(|variables| {
                variables
                    .as_object()
                    .ok_or_else(|| invalid("Environment.Variables must be an object"))
            })
            .transpose()?;
        let mut size = 0;
        for (key, value) in vars.into_iter().flatten() {
            if key.len() < 2
                || !key.as_bytes()[0].is_ascii_alphabetic()
                || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(invalid("Invalid environment variable name"));
            }
            if key.starts_with("AWS_LAMBDA_")
                || matches!(
                    key.as_str(),
                    "AWS_REGION"
                        | "AWS_DEFAULT_REGION"
                        | "AWS_ACCESS_KEY_ID"
                        | "AWS_SECRET_ACCESS_KEY"
                        | "AWS_SESSION_TOKEN"
                        | "AWS_EXECUTION_ENV"
                        | "_X_AMZN_TRACE_ID"
                )
                || matches!(
                    key.as_str(),
                    "_HANDLER" | "LAMBDA_TASK_ROOT" | "LAMBDA_RUNTIME_DIR"
                )
            {
                return Err(invalid("Reserved Lambda environment variable"));
            }
            size += key.len()
                + value
                    .as_str()
                    .ok_or_else(|| invalid("Environment values must be strings"))?
                    .len();
        }
        if size > 4096 {
            return Err(invalid("Environment exceeds 4 KiB"));
        }
        if vars.is_none_or(|variables| variables.is_empty()) {
            config
                .as_object_mut()
                .expect("config")
                .remove("Environment");
        }
    }
    if package == "Zip" {
        layers::configure(db, ctx, input, &mut config, code)?;
        config["CodeSize"] = json!(code.len());
        config["CodeSha256"] =
            json!(base64::engine::general_purpose::STANDARD.encode(Sha256::digest(code)));
    } else {
        let image: Value = serde_json::from_slice(code)?;
        image::command(&image, &config)?;
        config["CodeSize"] = image["Size"].clone();
        config["CodeSha256"] = json!(
            base64::engine::general_purpose::STANDARD
                .encode(Sha256::digest(required(&image, "Manifest")?.as_bytes()))
        );
    }
    config["LastModified"] = json!(
        chrono::Utc::now()
            .format("%Y-%m-%dT%H:%M:%S%.3f+0000")
            .to_string()
    );
    config["RevisionId"] = json!(uuid::Uuid::new_v4().to_string());
    Ok(config)
}

fn publish(db: &Connection, ctx: &Context, name: &str, input: &Value) -> Result<Value, Error> {
    let (mut config, code, tags) = load(db, ctx, name, "$LATEST", false)?;
    revision(&config, input.get("RevisionId").and_then(Value::as_str))?;
    if input
        .get("CodeSha256")
        .is_some_and(|v| v != &config["CodeSha256"])
    {
        return Err(precondition("CodeSha256 does not match"));
    }
    let next = match input.get("PublishTo") {
        Some(target) if target == "LATEST_PUBLISHED" && config.get("CapacityProviderConfig").is_some() => {
            for table in ["lambda_runtime_management", "lambda_execution_roles"] {
                db.execute(&format!("DELETE FROM {table} WHERE account=?1 AND region=?2 AND name=?3 AND version='$LATEST.PUBLISHED'"), params![ctx.account,ctx.region,name])?;
            }
            "$LATEST.PUBLISHED".to_owned()
        }
        Some(_) => return Err(invalid("PublishTo requires LATEST_PUBLISHED and a capacity provider")),
        None => db.query_row("UPDATE lambda_functions SET next_version=next_version+1 WHERE account=?1 AND region=?2 AND name=?3 AND version='$LATEST' RETURNING next_version",params![ctx.account,ctx.region,name],|r| r.get::<_,i64>(0))?.to_string(),
    };
    if config.get("CapacityProviderConfig").is_some() {
        config["State"] = json!(scaling::state(&scaling::get(db, ctx, name, &next)?));
    }
    config["Version"] = json!(next);
    config["FunctionArn"] = json!(function_arn(ctx, name, &next));
    config["RevisionId"] = json!(uuid::Uuid::new_v4().to_string());
    if let Some(description) = input.get("Description") {
        if description.as_str().is_none_or(|s| s.len() > 256) {
            return Err(invalid("Invalid description"));
        }
        config["Description"] = description.clone();
    }
    save(db, ctx, &config, &code, &tags)?;
    runtime_management::publish(db,ctx,name,&next)?;
    db.execute("UPDATE lambda_functions SET s3_source=(SELECT s3_source FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version='$LATEST') WHERE account=?1 AND region=?2 AND name=?3 AND version=?4", params![ctx.account,ctx.region,name,next])?;
    db.execute("INSERT INTO lambda_execution_roles(account,region,name,version,role,source,role_id,issuer) SELECT account,region,name,?4,role,source,role_id,issuer FROM lambda_execution_roles WHERE account=?1 AND region=?2 AND name=?3 AND version='$LATEST' AND role=?5", params![ctx.account,ctx.region,name,next,config["Role"].as_str()])?;
    Ok(config)
}

fn save(
    db: &Connection,
    ctx: &Context,
    config: &Value,
    code: &[u8],
    tags: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO lambda_functions(account,region,name,version,configuration,code,tags) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,name,version) DO UPDATE SET configuration=excluded.configuration,code=excluded.code,tags=excluded.tags",params![ctx.account,ctx.region,config["FunctionName"].as_str(),config["Version"].as_str(),config.to_string(),code,tags.to_string()])?;
    if config["PackageType"] == "Zip" {
        code::check_storage(db, ctx)?;
    }
    Ok(())
}

fn load(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
    weighted: bool,
) -> Result<(Value, Vec<u8>, Value), Error> {
    let version = aliases::version(db, ctx, name, qualifier, weighted)?;
    let row = db.query_row("SELECT configuration,code,tags FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,version],|r| Ok((r.get::<_,String>(0)?,r.get::<_,Vec<u8>>(1)?,r.get::<_,String>(2)?))).optional()?.ok_or_else(|| not_found("Function not found"))?;
    let mut config: Value = serde_json::from_str(&row.0)?;
    if weighted && config["State"] == "Deactivated" {
        return Err(conflict("The function version is deactivated"));
    }
    if qualifier != version {
        config["FunctionArn"] = json!(function_arn(ctx, name, qualifier));
    }
    Ok((config, row.1, serde_json::from_str(&row.2)?))
}
fn exists(db: &Connection, ctx: &Context, name: &str, version: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4) OR EXISTS(SELECT 1 FROM lambda_aliases WHERE account=?1 AND region=?2 AND name=?3 AND alias=?4)",params![ctx.account,ctx.region,name,version],|r| r.get(0))?)
}
fn function_arn(ctx: &Context, name: &str, qualifier: &str) -> String {
    let base = format!(
        "arn:{}:lambda:{}:{}:function:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if qualifier == "$LATEST" {
        base
    } else {
        format!("{base}:{qualifier}")
    }
}
fn remove_targets(
    db: &Connection,
    ctx: &Context,
    name: &str,
    version: Option<&str>,
) -> Result<(), Error> {
    db.execute("DELETE FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND (?4 IS NULL OR qualifier=?4)",params![ctx.account,ctx.region,name,version])?;
    if version.is_none() {
        db.execute(
            "DELETE FROM lambda_recursion_configs WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
        )?;
        db.execute(
            "DELETE FROM lambda_reserved_concurrency WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
        )?;
    }
    db.execute("DELETE FROM lambda_urls WHERE account=?1 AND region=?2 AND name=?3 AND (?4 IS NULL OR qualifier=?4)",params![ctx.account,ctx.region,name,version])?;
    db.execute("DELETE FROM lambda_policies WHERE account=?1 AND region=?2 AND name=?3 AND (?4 IS NULL OR qualifier=?4)",params![ctx.account,ctx.region,name,version])?;
    for table in ["lambda_event_configs", "lambda_events"] {
        db.execute(&format!("DELETE FROM {table} WHERE account=?1 AND region=?2 AND name=?3 AND (?4 IS NULL OR version=?4)"),params![ctx.account,ctx.region,name,version])?;
    }
    Ok(())
}
fn resolve(ctx: &Context, raw: &str, qualifier: Option<&str>) -> Result<(String, String), Error> {
    let raw = if raw.starts_with("arn:") {
        raw.strip_prefix(&format!(
            "arn:{}:lambda:{}:{}:function:",
            ctx.partition(),
            ctx.region,
            ctx.account
        ))
        .ok_or_else(|| not_found("Function not found"))?
    } else if raw.contains(":function:") {
        raw.strip_prefix(&format!("{}:function:", ctx.account))
            .ok_or_else(|| not_found("Function not found"))?
    } else {
        raw
    };
    let mut parts = raw.split(':');
    let name = parts.next().unwrap_or_default();
    validate_name(name)?;
    let suffix = parts.next();
    if parts.next().is_some() || suffix.zip(qualifier).is_some_and(|(a, b)| a != b) {
        return Err(invalid("Invalid function qualifier"));
    }
    let version = qualifier.or(suffix).unwrap_or("$LATEST");
    if !matches!(version, "$LATEST" | "$LATEST.PUBLISHED") {
        if version.bytes().all(|b| b.is_ascii_digit()) {
            if version.is_empty() || version.starts_with('0') {
                return Err(not_found("Function version not found"));
            }
        } else {
            aliases::validate(version)?;
        }
    }
    Ok((name.into(), version.into()))
}
fn page(
    values: Vec<Value>,
    field: &str,
    query: &std::collections::BTreeMap<String, String>,
) -> Result<Value, Error> {
    let start = query
        .get("Marker")
        .map(|v| v.parse::<usize>().map_err(|_| invalid("Invalid marker")))
        .transpose()?
        .unwrap_or(0);
    let count = query
        .get("MaxItems")
        .map(|v| v.parse::<usize>().map_err(|_| invalid("Invalid MaxItems")))
        .transpose()?
        .unwrap_or(50);
    if count == 0 || count > 10000 || start > values.len() {
        return Err(invalid("Invalid pagination parameters"));
    }
    let end = (start + count.min(50)).min(values.len());
    let mut result = json!({field:values[start..end]});
    if end < values.len() {
        result["NextMarker"] = json!(end.to_string());
    }
    Ok(result)
}
fn logging_config(name: &str, input: &Value) -> Result<Value, Error> {
    let fields = input
        .as_object()
        .ok_or_else(|| invalid("LoggingConfig must be an object"))?;
    if fields.keys().any(|key| {
        !matches!(
            key.as_str(),
            "LogFormat" | "LogGroup" | "ApplicationLogLevel" | "SystemLogLevel"
        )
    }) {
        return Err(invalid("Unknown logging configuration field"));
    }
    let format = input
        .get("LogFormat")
        .map(|value| value.as_str().ok_or_else(|| invalid("Invalid LogFormat")))
        .transpose()?
        .unwrap_or("Text");
    if !matches!(format, "Text" | "JSON") {
        return Err(invalid("Invalid LogFormat"));
    }
    if format == "Text"
        && (input.get("ApplicationLogLevel").is_some() || input.get("SystemLogLevel").is_some())
    {
        return Err(invalid("Log levels require LogFormat=JSON"));
    }
    let default_group = format!("/aws/lambda/{name}");
    let group = input
        .get("LogGroup")
        .map(|value| value.as_str().ok_or_else(|| invalid("Invalid LogGroup")))
        .transpose()?
        .unwrap_or(&default_group);
    if group.is_empty()
        || group.len() > 512
        || group.starts_with("aws/")
        || !group
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b".-_/#".contains(&byte))
    {
        return Err(invalid("Invalid log group name"));
    }
    let mut result = json!({"LogFormat":format,"LogGroup":group});
    if format == "JSON" {
        for (key, allowed) in [
            (
                "ApplicationLogLevel",
                &["TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL"][..],
            ),
            ("SystemLogLevel", &["DEBUG", "INFO", "WARN"][..]),
        ] {
            let level = input
                .get(key)
                .map(|value| value.as_str().ok_or_else(|| invalid("Invalid log level")))
                .transpose()?
                .unwrap_or("INFO");
            if !allowed.contains(&level) {
                return Err(invalid("Invalid log level"));
            }
            result[key] = json!(level);
        }
    }
    Ok(result)
}

fn validate_name(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(invalid("Invalid function name"));
    }
    Ok(())
}
fn validate_tags(tags: &Value) -> Result<(), Error> {
    let tags = tags
        .as_object()
        .ok_or_else(|| invalid("Tags must be an object"))?;
    if tags.len() > 50
        || tags.iter().any(|(k, v)| {
            k.is_empty()
                || k.len() > 128
                || k.starts_with("aws:")
                || v.as_str().is_none_or(|s| s.len() > 256)
        })
    {
        return Err(invalid("Invalid tags"));
    }
    Ok(())
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(&format!("{key} is required")))
}
fn revision(config: &Value, revision: Option<&str>) -> Result<(), Error> {
    if revision.is_some_and(|r| config["RevisionId"] != r) {
        return Err(precondition("RevisionId does not match"));
    }
    Ok(())
}
fn invalid(message: &str) -> Error {
    Error::new("InvalidParameterValueException", message)
}
fn not_found(message: &str) -> Error {
    let mut error = Error::new("ResourceNotFoundException", message);
    error.status = StatusCode::NOT_FOUND;
    error
}
fn conflict(message: &str) -> Error {
    let mut error = Error::new("ResourceConflictException", message);
    error.status = StatusCode::CONFLICT;
    error
}
fn precondition(message: &str) -> Error {
    let mut error = Error::new("PreconditionFailedException", message);
    error.status = StatusCode::PRECONDITION_FAILED;
    error
}

/// Local service handoff preserving recursion depth across independent workers.
#[doc(hidden)]
pub fn enqueue_service_event(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let depth = input["ChainDepth"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| invalid("Invalid service event chain depth"))?;
    let arn = input["FunctionArn"]
        .as_str()
        .ok_or_else(|| invalid("FunctionArn is required"))?;
    let payload = input["Payload"]
        .as_str()
        .ok_or_else(|| invalid("Payload is required"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    enqueue_event(&tx, ctx, arn, payload.as_bytes(), depth)?;
    tx.commit()?;
    Ok(json!({}))
}

/// Queue a service-triggered invocation inside the caller's transaction.
pub(crate) fn enqueue_event(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    payload: &[u8],
    chain_depth: u32,
) -> Result<(), Error> {
    if payload.len() > 1024 * 1024 {
        return Err(invalid("Async Lambda payload exceeds 1 MiB"));
    }
    serde_json::from_slice::<Value>(payload)
        .map_err(|_| invalid("Invocation payload must be JSON"))?;
    let (name, version) = resolve(ctx, arn, None)?;
    let executed = aliases::version(db, ctx, &name, &version, true)?;
    events::enqueue(db, ctx, &name, &version, &executed, payload, chain_depth)
}

#[cfg(any(feature = "s3", feature = "logs", feature = "elbv2", feature = "ecs", feature = "discovery"))]
pub(crate) fn validate_event_target(
    db: &Connection,
    ctx: &Context,
    arn: &str,
) -> Result<(), Error> {
    let (name, qualifier) = resolve(ctx, arn, None)?;
    let version = aliases::version(db, ctx, &name, &qualifier, true)?;
    if exists(db, ctx, &name, &version)? {
        Ok(())
    } else {
        Err(not_found("Function not found"))
    }
}

/// Local Logs handoff. The destination checks its own runtime log provenance before admission.
#[cfg(any(feature = "logs", feature = "discovery"))]
#[doc(hidden)]
pub fn service_log_subscription(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = input["FunctionArn"]
        .as_str()
        .ok_or_else(|| invalid("FunctionArn is required"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    validate_event_target(&tx, ctx, arn)?;
    match action {
        "ValidateLogSubscription" => {}
        "EnqueueLogSubscription" => {
            let group = input["LogGroup"]
                .as_str()
                .ok_or_else(|| invalid("LogGroup is required"))?;
            let stream = input["LogStream"]
                .as_str()
                .ok_or_else(|| invalid("LogStream is required"))?;
            let data = input["Data"]
                .as_str()
                .ok_or_else(|| invalid("Data is required"))?;
            if !own_subscription_logs(&tx, ctx, arn, group, stream)? {
                enqueue_event(
                    &tx,
                    ctx,
                    arn,
                    &serde_json::to_vec(&json!({"awslogs":{"data":data}}))?,
                    0,
                )?;
            }
        }
        _ => return Err(Error::unsupported(action)),
    }
    tx.commit()?;
    Ok(json!({}))
}

#[cfg(any(feature = "logs", feature = "discovery"))]
pub(crate) fn own_subscription_logs(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    group: &str,
    stream: &str,
) -> Result<bool, Error> {
    if arn.split(':').nth(2) != Some("lambda") {
        return Ok(false);
    }
    let (function, _) = resolve(ctx, arn, None)?;
    let tail = stream.rsplit('/').next().unwrap_or(stream);
    if !(group == format!("/aws/lambda/{function}") && tail.starts_with('['))
        && !tail.starts_with(&format!("{function}["))
    {
        return Ok(false);
    }
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_log_provenance WHERE account=?1 AND region=?2 AND log_group=?3 AND log_stream=?4)",params![ctx.account,ctx.region,group,stream],|r|r.get(0))?)
}

// Shared by the public Lambda API and Resource Groups Tagging owner dispatch.
pub(crate) fn tag_function(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    method: &Method,
    uri: &Uri,
    input: &Value,
) -> Result<Response, Error> {
    let (name, qualifier) = resolve(ctx, arn, None)?;
    if qualifier != "$LATEST" {
        return Err(invalid("Tags apply to unqualified functions"));
    }
    let (_, _, mut tags) = load(db, ctx, &name, "$LATEST", false)?;
    match *method {
        Method::GET => return Ok(axum::Json(json!({"Tags": tags})).into_response()),
        Method::POST => {
            validate_tags(&input["Tags"])?;
            tags.as_object_mut()
                .expect("tags object")
                .extend(input["Tags"].as_object().expect("validated tags").clone());
            validate_tags(&tags)?;
        }
        Method::DELETE => {
            for (_, key) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .filter(|(k, _)| k == "tagKeys")
            {
                tags.as_object_mut()
                    .expect("tags object")
                    .remove(key.as_ref());
            }
        }
        _ => return Err(Error::unsupported("Lambda tags method")),
    }
    db.execute("UPDATE lambda_functions SET tags=?1 WHERE account=?2 AND region=?3 AND name=?4 AND version='$LATEST'", params![tags.to_string(),ctx.account,ctx.region,name])?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
