//! S3-owned authorization and object snapshots for the local CloudFront transport.
use super::*;

pub(super) fn is_request(method: &Method, uri: &Uri) -> bool {
    *method == Method::POST && uri.path() == "/_aws/s3/cloudfront"
}
fn denied() -> Error {
    s3_error(StatusCode::FORBIDDEN, "AccessDenied", "Access Denied")
}
fn value<'a>(input: &'a Value, key: &str) -> &'a str {
    input[key].as_str().unwrap_or_default()
}
fn strings(v: &Value) -> Vec<&str> {
    match v {
        Value::String(s) => vec![s],
        Value::Bool(true) => vec!["true"],
        Value::Bool(false) => vec!["false"],
        Value::Array(a) => a.iter().filter_map(Value::as_str).collect(),
        _ => vec![],
    }
}
fn wildcard(pattern: &str, value: &str) -> bool {
    let (p, v) = (pattern.as_bytes(), value.as_bytes());
    let (mut i, mut j, mut star, mut next) = (0, 0, None, 0);
    while j < v.len() {
        if i < p.len() && (p[i] == b'?' || p[i] == v[j]) {
            i += 1;
            j += 1;
        } else if i < p.len() && p[i] == b'*' {
            star = Some(i);
            i += 1;
            next = j;
        } else if let Some(s) = star {
            next += 1;
            j = next;
            i = s + 1;
        } else {
            return false;
        }
    }
    while i < p.len() && p[i] == b'*' {
        i += 1;
    }
    i == p.len()
}
fn conditions_match(statement: &Value, context: &BTreeMap<String, String>) -> bool {
    let Some(condition) = statement.get("Condition") else {
        return true;
    };
    let deny = statement["Effect"] == "Deny";
    let Some(groups) = condition.as_object() else {
        return deny;
    };
    groups.iter().all(|(operator, entries)| {
        let Some(entries) = entries.as_object() else {
            return deny;
        };
        entries.iter().all(|(key, expected)| {
            let actual = context.get(&key.to_ascii_lowercase());
            if operator == "Null" {
                return strings(expected)
                    .iter()
                    .any(|e| matches!(*e, "true" | "false") && (*e == "true") == actual.is_none());
            }
            let (operator, if_exists) = operator
                .strip_suffix("IfExists")
                .map(|s| (s, true))
                .unwrap_or((operator.as_str(), false));
            if actual.is_none() && if_exists {
                return true;
            }
            if !matches!(
                operator,
                "StringEquals"
                    | "ArnEquals"
                    | "StringLike"
                    | "ArnLike"
                    | "StringNotEquals"
                    | "ArnNotEquals"
                    | "StringNotLike"
                    | "ArnNotLike"
                    | "Bool"
            ) {
                return deny;
            }
            let Some(actual) = actual else {
                return deny;
            };
            let negative = operator.contains("Not");
            let matches = strings(expected).iter().any(|expected| {
                if operator.ends_with("Like") {
                    wildcard(expected, actual)
                } else {
                    *expected == actual
                }
            });
            matches != negative
        })
    })
}
#[allow(clippy::too_many_arguments)]
fn authorize(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    viewer: Option<&Context>,
    owner: &str,
    region: &str,
    config: &Value,
    key: &str,
    version: Option<&str>,
) -> Result<(), Error> {
    let mut bucket_ctx = ctx.clone();
    bucket_ctx.region = region.into();
    if bucket_ctx.partition() != ctx.partition() {
        return Err(denied());
    }
    let access = &input["Access"];
    let kind = value(access, "Type");
    let partition = ctx.partition();
    let arn = value(input, "DistributionArn");
    if !arn
        .strip_prefix(&format!(
            "arn:{partition}:cloudfront::{}:distribution/",
            ctx.account
        ))
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return Err(denied());
    }
    if !matches!(kind, "anonymous" | "oac" | "oai" | "viewer") {
        return Err(denied());
    }
    let mut context = BTreeMap::from([("aws:securetransport".into(), "true".into())]);
    let principal = match kind {
        "oac" => {
            context.insert("aws:sourcearn".into(), arn.into());
            context.insert("aws:sourceaccount".into(), ctx.account.clone());
            if partition == "aws-cn" {
                "cloudfront.amazonaws.com.cn".into()
            } else {
                "cloudfront.amazonaws.com".into()
            }
        }
        "oai" => {
            let id = value(access, "Id");
            let canonical = value(access, "CanonicalUserId");
            if id.is_empty()
                || canonical.len() != 64
                || !canonical.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(denied());
            }
            format!("arn:{partition}:iam::cloudfront:user/CloudFront Origin Access Identity {id}")
        }
        "viewer" => {
            let viewer = viewer.ok_or_else(denied)?;
            if viewer.partition() != partition {
                return Err(denied());
            }
            context.insert("aws:principalaccount".into(), viewer.account.clone());
            viewer
                .identity
                .as_ref()
                .and_then(|v| v["Arn"].as_str())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("arn:{partition}:iam::{}:root", viewer.account))
        }
        _ => String::new(),
    };
    if !principal.is_empty() {
        context.insert("aws:principalarn".into(), principal.clone());
    }
    let resource = format!("arn:{partition}:s3:::{}/{}", value(input, "Bucket"), key);
    let policy = config["policy"]
        .as_str()
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or(Value::Null);
    let statements = policy["Statement"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| vec![policy["Statement"].clone()]);
    let action = if version.is_some() {
        "s3:getobjectversion"
    } else {
        "s3:getobject"
    };
    let mut allowed = kind == "viewer" && viewer.is_some_and(|v| v.account == owner);
    for statement in statements {
        let principal_matches = |v: &Value| {
            v == "*"
                || strings(&v["AWS"]).iter().any(|s| {
                    *s == "*"
                        || *s == principal
                        || viewer.is_some_and(|v| {
                            *s == v.account
                                || *s == format!("arn:{partition}:iam::{}:root", v.account)
                        })
                })
                || kind == "oac" && strings(&v["Service"]).iter().any(|s| *s == principal)
                || kind == "oai"
                    && strings(&v["CanonicalUser"]).contains(&value(access, "CanonicalUserId"))
        };
        let selected = statement
            .get("Principal")
            .or_else(|| statement.get("NotPrincipal"))
            .is_some_and(principal_matches);
        if selected == statement.get("NotPrincipal").is_some() {
            continue;
        }
        let selected = strings(
            statement
                .get("Action")
                .or_else(|| statement.get("NotAction"))
                .unwrap_or(&Value::Null),
        )
        .iter()
        .any(|s| wildcard(&s.to_ascii_lowercase(), action));
        if selected == statement.get("NotAction").is_some() {
            continue;
        }
        let selected = strings(
            statement
                .get("Resource")
                .or_else(|| statement.get("NotResource"))
                .unwrap_or(&Value::Null),
        )
        .iter()
        .any(|s| wildcard(s, &resource));
        if selected == statement.get("NotResource").is_some()
            || !conditions_match(&statement, &context)
        {
            continue;
        }
        if statement["Effect"] == "Deny" {
            return Err(denied());
        }
        if statement["Effect"] == "Allow" {
            allowed = true;
        }
    }
    if kind == "anonymous"
        && config["publicAccessBlock"]
            .as_str()
            .and_then(|s| xml(s.as_bytes()).ok())
            .is_some_and(|doc| text(&doc, "RestrictPublicBuckets") == Some("true"))
    {
        return Err(denied());
    }
    if !allowed {
        return Err(denied());
    }
    if matches!(kind, "anonymous" | "oai")
        && value(input, "Method") == "GET"
        && load_object(db, value(input, "Bucket"), key, version, false, None)?.is_some_and(
            |object| {
                object
                    .headers
                    .get("x-amz-server-side-encryption")
                    .is_some_and(|v| v == "aws:kms")
            },
        )
    {
        return Err(denied());
    }
    Ok(())
}
fn headers(input: &Value) -> Result<HeaderMap, Error> {
    let mut out = HeaderMap::new();
    for pair in input["Headers"].as_array().into_iter().flatten() {
        let name = pair[0]
            .as_str()
            .ok_or_else(|| invalid("Invalid origin header"))?;
        if !matches!(
            name,
            "range"
                | "if-range"
                | "if-match"
                | "if-none-match"
                | "if-modified-since"
                | "if-unmodified-since"
                | "origin"
                | "access-control-request-method"
                | "access-control-request-headers"
                | "x-amz-checksum-mode"
        ) {
            continue;
        }
        out.append(
            name.parse::<axum::http::HeaderName>()
                .map_err(|_| invalid("Invalid origin header"))?,
            pair[1]
                .as_str()
                .ok_or_else(|| invalid("Invalid origin header"))?
                .parse()
                .map_err(|_| invalid("Invalid origin header"))?,
        );
    }
    Ok(out)
}
fn source(input: &Value) -> Result<(Method, Uri, String, BTreeMap<String, String>), Error> {
    let method: Method = value(input, "Method")
        .parse()
        .map_err(|_| invalid("Invalid origin method"))?;
    if !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS) {
        return Err(s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "S3 origins support GET, HEAD and OPTIONS",
        ));
    }
    let uri: Uri = value(input, "Path")
        .parse()
        .map_err(|_| invalid("Invalid origin path"))?;
    if uri.scheme().is_some() || uri.authority().is_some() || !uri.path().starts_with('/') {
        return Err(invalid("Expected an origin-relative path"));
    }
    let key = decode(uri.path().strip_prefix('/').unwrap_or_default())?;
    if value(input, "Bucket").is_empty() {
        return Err(invalid("An S3 object is required"));
    }
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .into_owned()
        .filter(|(k, _)| k == "versionId" || k == "partNumber" || k.starts_with("response-"))
        .collect();
    Ok((method, uri, key, query))
}
fn bucket(db: &Connection, input: &Value) -> Result<(String, String, Value), Error> {
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT account,region,configuration FROM s3_buckets WHERE name=?1",
            [value(input, "Bucket")],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (owner, region, config) = row.ok_or_else(|| {
        s3_error(
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "The specified bucket does not exist",
        )
    })?;
    Ok((owner, region, serde_json::from_str(&config)?))
}
fn viewer(input: &Value) -> Result<Option<(Context, HeaderMap, Uri)>, Error> {
    if value(&input["Access"], "Type") != "viewer" {
        return Ok(None);
    }
    let authorization = value(&input["Access"], "Authorization");
    if !(authorization.starts_with("AWS ")
        || authorization.starts_with("AWS4-HMAC-SHA256 ")
            && authorization.contains("/s3/aws4_request"))
    {
        return Err(denied());
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        authorization.parse().map_err(|_| denied())?,
    );
    let token = value(&input["Access"], "Token");
    if !token.is_empty() {
        headers.insert("x-amz-security-token", token.parse().map_err(|_| denied())?);
    }
    let uri: Uri = "/".parse().unwrap();
    let ctx = Context::from_request(&headers, &uri, "");
    Ok(Some((ctx, headers, uri)))
}
fn execute(
    store: &Store,
    ctx: &Context,
    input: &Value,
    viewer: Option<&Context>,
    prepared: Option<&encryption::Prepared>,
) -> Result<Response, Error> {
    let (method, _, key, query) = source(input)?;
    let mut headers = headers(input)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let (owner, region, config) = bucket(&tx, input)?;
    if method == Method::OPTIONS {
        let mut scoped = ctx.clone();
        scoped.region = region;
        if scoped.partition() != ctx.partition() {
            return Err(denied());
        }
        return cors::preflight(&config, &headers);
    }
    authorize(
        &tx,
        ctx,
        input,
        viewer,
        &owner,
        &region,
        &config,
        &key,
        query.get("versionId").map(String::as_str),
    )?;
    if let Some(prepared) = prepared {
        prepared.check(&tx)?;
    }
    if !header(&headers, "range").is_empty()
        && let Some(object) = load_object(
            &tx,
            value(input, "Bucket"),
            &key,
            query.get("versionId").map(String::as_str),
            false,
            None,
        )?
    {
        let range = header(&headers, "range");
        let if_range = header(&headers, "if-range");
        let invalid = range.contains(',')
            || !range.starts_with("bytes=")
            || range
                .strip_prefix("bytes=")
                .and_then(|s| s.split_once('-'))
                .is_none_or(|(a, b)| {
                    a.is_empty() && b.is_empty()
                        || !a.bytes().chain(b.bytes()).all(|b| b.is_ascii_digit())
                        || (!a.is_empty() && a.parse::<u64>().is_err())
                        || (!b.is_empty() && b.parse::<u64>().is_err())
                        || a.parse::<u64>()
                            .ok()
                            .zip(b.parse::<u64>().ok())
                            .is_some_and(|(a, b)| a > b)
                });
        if invalid
            || !if_range.is_empty()
                && if_range != object.etag
                && if_range != http_date(object.modified)
        {
            headers.remove("range");
        }
    }
    let mut response = object_operation(
        &tx,
        &method,
        value(input, "Bucket"),
        &key,
        &query,
        &headers,
        &config,
        &[],
        prepared,
        false,
    )?;
    cors::apply(&config, &method, &headers, &mut response)?;
    tx.commit()?;
    Ok(response)
}
fn finish(input: &Value, result: Result<Response, Error>) -> Response {
    let mut response = result.unwrap_or_else(error_response);
    if value(input, "Method") == "HEAD" {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}
pub(super) fn handle(store: &Store, ctx: &Context, body: &[u8]) -> Response {
    let input: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return error_response(invalid("Invalid CloudFront origin request")),
    };
    let result = (|| {
        lifecycle::expire_bucket(store, value(&input, "Bucket"))?;
        let mut viewer = viewer(&input)?;
        if let Some((ctx, headers, uri)) = &mut viewer {
            ctx.resolve_credentials(store, headers, uri)?;
        }
        execute(store, ctx, &input, viewer.as_ref().map(|v| &v.0), None)
    })();
    finish(&input, result)
}
#[cfg(feature = "discovery")]
pub async fn read(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    input: &Value,
) -> Response {
    let result = async {
        lifecycle::expire_bucket(store, value(input, "Bucket"))?;
        let mut viewer = viewer(input)?;
        if let Some((ctx, headers, uri)) = &mut viewer {
            ctx.resolve_credentials_discovered(store, services, headers, uri)
                .await?;
        }
        let (method, _, key, query) = source(input)?;
        let (owner, region, _) = {
            let db = store.lock()?;
            let (owner, region, config) = bucket(&db, input)?;
            if method != Method::OPTIONS {
                authorize(
                    &db,
                    ctx,
                    input,
                    viewer.as_ref().map(|v| &v.0),
                    &owner,
                    &region,
                    &config,
                    &key,
                    query.get("versionId").map(String::as_str),
                )?;
            }
            (owner, region, config)
        };
        let mut source_ctx = ctx.clone();
        source_ctx.account = owner;
        source_ctx.region = region;
        source_ctx.endpoint = "http://localhost".into();
        let mut uri = url::Url::parse("http://localhost/").unwrap();
        uri.path_segments_mut()
            .unwrap()
            .push(value(input, "Bucket"))
            .push(&key);
        for (k, v) in &query {
            uri.query_pairs_mut().append_pair(k, v);
        }
        let uri: Uri = uri
            .as_str()
            .parse()
            .map_err(|_| invalid("Invalid origin path"))?;
        let prepared = if let Some(services) = services {
            Some(
                encryption::prepare(
                    store,
                    services,
                    &source_ctx,
                    &method,
                    &uri,
                    &headers(input)?,
                    &[],
                )
                .await?,
            )
        } else {
            None
        };
        execute(
            store,
            ctx,
            input,
            viewer.as_ref().map(|v| &v.0),
            prepared.as_ref(),
        )
    }
    .await;
    finish(input, result)
}
#[cfg(feature = "discovery")]
pub(super) async fn handle_discovered(
    store: &Store,
    services: &crate::discovery::Discovery,
    ctx: &Context,
    body: &[u8],
) -> Response {
    let input: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return error_response(invalid("Invalid CloudFront origin request")),
    };
    read(store, Some(services), ctx, &input).await
}
