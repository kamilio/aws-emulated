use super::*;
use axum::{
    body::Body,
    http::{HeaderName, HeaderValue, Request},
};
use std::net::SocketAddr;

pub(super) fn matches(pattern: &str, value: &str) -> bool {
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
pub(super) fn normalize(path: &str) -> String {
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            _ => parts.push(part),
        }
    }
    let mut out = format!("/{}", parts.join("/"));
    if out != "/" && (path.ends_with('/') || path.ends_with("/.") || path.ends_with("/..")) {
        out.push('/');
    }
    out
}
fn hop(name: &str, headers: &HeaderMap) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    ) || headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|s| s.trim().eq_ignore_ascii_case(name))
}
pub(super) fn selects(config: &Value, category: &str, name: &str) -> bool {
    let (key, mode, values) = match category {
        "headers" => ("HeadersConfig", "HeaderBehavior", "Headers"),
        "cookies" => ("CookiesConfig", "CookieBehavior", "Cookies"),
        _ => ("QueryStringsConfig", "QueryStringBehavior", "QueryStrings"),
    };
    let selected = items(&config[key][values])
        .iter()
        .filter_map(Value::as_str)
        .any(|v| {
            if category == "headers" {
                v.eq_ignore_ascii_case(name)
            } else {
                v == name
            }
        });
    match text(&config[key], mode) {
        "all" | "allViewer" | "allViewerAndWhitelistCloudFront" => true,
        "whitelist" => selected,
        "allExcept" => !selected,
        _ => false,
    }
}
pub(super) fn forwards(behavior: &Value, cache: &Value, origin: &Value, category: &str, name: &str) -> bool {
    if !text(behavior, "CachePolicyId").is_empty() {
        return selects(
            &cache["ParametersInCacheKeyAndForwardedToOrigin"],
            category,
            name,
        ) || selects(origin, category, name);
    }
    let legacy = &behavior["ForwardedValues"];
    match category {
        "headers" => {
            !matches!(
                name,
                "accept"
                    | "accept-charset"
                    | "accept-language"
                    | "authorization"
                    | "host"
                    | "referer"
                    | "user-agent"
                    | "x-http-method-override"
            ) || items(&legacy["Headers"])
                .iter()
                .filter_map(Value::as_str)
                .any(|v| v == "*" || v.eq_ignore_ascii_case(name))
        }
        "cookies" => {
            text(&legacy["Cookies"], "Forward") == "all"
                || text(&legacy["Cookies"], "Forward") == "whitelist"
                    && items(&legacy["Cookies"]["WhitelistedNames"])
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|p| matches(p, name))
        }
        _ => boolean(&legacy["QueryString"]).unwrap_or(false),
    }
}
pub(super) fn default_host(doc: &Value, host: &str) -> bool {
    let id = text(doc, "Id").to_ascii_lowercase();
    host == text(doc, "DomainName")
        || host == format!("{id}.cloudfront.localhost")
        || host == format!("{id}.cloudfront.localhost.floci.io")
}
pub(super) fn select(
    store: &Store,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Option<(Value, String, String)>, Error> {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if auth.contains("/cloudfront/aws4_request") {
        return Ok(None);
    }
    let explicit = uri
        .path()
        .strip_prefix("/_cloudfront/")
        .map(|s| s.split_once('/').unwrap_or((s, "")));
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .split(':')
        .next()
        .unwrap_or_default()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let db = store.lock()?;
    let mut stmt = db.prepare("SELECT partition,account,document FROM cloudfront_distributions")?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })?;
    let mut selected = None;
    let mut score = 0;
    let mut ambiguous = false;
    for row in rows {
        let (partition, account, document) = row?;
        let doc: Value = serde_json::from_str(&document)?;
        let rank = if let Some((id, _)) = explicit {
            if text(&doc, "Id") == id {
                usize::MAX
            } else {
                0
            }
        } else {
            if default_host(&doc, &host) {
                usize::MAX
            } else {
                items(&doc["DistributionConfig"]["Aliases"])
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.to_ascii_lowercase())
                    .filter_map(|alias| {
                        if alias == host {
                            Some(usize::MAX)
                        } else {
                            alias
                                .strip_prefix('*')
                                .filter(|suffix| {
                                    host.len() > suffix.len() && host.ends_with(suffix)
                                })
                                .map(str::len)
                        }
                    })
                    .max()
                    .unwrap_or(0)
            }
        };
        if rank > 0 && rank == score {
            ambiguous = true;
        }
        if rank > score {
            ambiguous = false;
            score = rank;
            selected = Some((doc, partition, account));
        }
    }
    if explicit.is_none() {
        let mut tenants = db.prepare(
            "SELECT t.partition,t.account,d.document,t.id,t.etag,
                    json_extract(t.document,'$.Enabled') AND coalesce(json_extract(g.document,'$.Enabled'),0),
                    json_extract(t.document,'$.Customizations')
             FROM cloudfront_tenant_domains h
             JOIN cloudfront_tenants t ON t.partition=h.partition AND t.account=h.account AND t.id=h.tenant
             JOIN cloudfront_distributions d ON d.partition=t.partition AND d.account=t.account
                AND d.id=json_extract(t.document,'$.DistributionId')
             LEFT JOIN cloudfront_connection_groups g ON g.partition=t.partition AND g.account=t.account
                AND g.id=json_extract(t.document,'$.ConnectionGroupId')
             WHERE h.domain=?1",
        )?;
        let mut rows = tenants.query([&host])?;
        while let Some(row) = rows.next()? {
            if score == usize::MAX {
                ambiguous = true;
                break;
            }
            let partition = row.get(0)?;
            let account = row.get(1)?;
            let mut doc: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
            doc["_TenantId"] = json!(row.get::<_, String>(3)?);
            doc["_TenantVersion"] = json!(row.get::<_, String>(4)?);
            doc["_TenantEnabled"] = json!(row.get::<_, bool>(5)?);
            if let Some(raw) = row.get::<_, Option<String>>(6)? {
                let custom: Value = serde_json::from_str(&raw)?;
                if let Some(geo) = custom.get("GeoRestrictions") {
                    doc["DistributionConfig"]["Restrictions"]["GeoRestriction"] = geo.clone();
                }
                if custom["WebAcl"]["Action"] == "override" {
                    doc["_TenantWebAcl"] = json!(true);
                }
            }
            selected = Some((doc, partition, account));
            score = usize::MAX;
            ambiguous = false;
        }
    }
    if ambiguous {
        return Err(error(
            "Conflict",
            "The viewer host matches multiple distributions",
            StatusCode::CONFLICT,
        ));
    }
    if explicit.is_some() && selected.is_none() {
        return Err(error(
            "NoSuchDistribution",
            "Distribution does not exist",
            StatusCode::NOT_FOUND,
        ));
    }
    if let Some((doc, partition, account)) = &mut selected {
        deployment::select(&db,&super::standard_logs::context(partition,account.clone()),doc,headers)?;
        standard_logs::snapshot(&db, doc, partition, account)?;
        super::realtime_logs::snapshot(&db,doc,&super::standard_logs::context(partition,account.clone()))?;
    }
    Ok(selected)
}
/// Route viewer requests before API routes such as /health.
pub async fn middleware(
    axum::extract::State(store): axum::extract::State<std::sync::Arc<Store>>,
    request: Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    middleware_discovered(axum::extract::State((store, None)), request, next).await
}
/// Viewer middleware with independently discovered origin services.
pub async fn middleware_discovered(
    axum::extract::State((store, services)): axum::extract::State<(
        std::sync::Arc<Store>,
        Option<crate::discovery::Discovery>,
    )>,
    request: Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    let selected = match select(&store, request.uri(), request.headers()) {
        Ok(None) => return next.run(request).await,
        Ok(Some(value)) => value,
        Err(error) => return super::respond(Err(error)),
    };
    viewer_request(&store, services.as_ref(), selected, request, false).await
}
pub(super) async fn viewer_request(
    store: &std::sync::Arc<Store>,
    services: Option<&crate::discovery::Discovery>,
    selected: (Value, String, String),
    request: Request<Body>,
    https: bool,
) -> Response {
    let peer = request
        .extensions()
        .get::<axum::extract::ConnectInfo<SocketAddr>>()
        .map(|peer| peer.0);
    let standard = standard_logs::Record::new(
        &selected,
        request.method(),
        request.uri(),
        request.headers(),
        peer,
        https,
        request.version(),
    );
    let record =
        super::logging::Record::new(&selected, request.method(), request.uri(), peer, https);
    let cookie=text(&selected.0,"_DeploymentCookie").to_owned();
    let mut response = viewer_response(store, services, selected, request, peer, https).await;
    deployment::response(&cookie,https,&mut response);
    let response = record.finish(store, response);
    match standard {
        Some(record) => record.finish(store, response),
        None => response,
    }
}
async fn viewer_response(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    selected: (Value, String, String),
    mut request: Request<Body>,
    peer: Option<SocketAddr>,
    https: bool,
) -> Response {
    let upgrade = match super::websocket::Upgrade::take(&mut request) {
        Ok(upgrade) => upgrade,
        Err(error) => return super::respond(Err(error)),
    };
    let (parts, body) = request.into_parts();
    let body = match axum::body::to_bytes(body, 128 * 1024 * 1024).await {
        Ok(body) => body,
        Err(_) => {
            return super::respond(Err(error(
                "RequestEntityTooLarge",
                "Viewer body exceeds the local request limit",
                StatusCode::PAYLOAD_TOO_LARGE,
            )));
        }
    };
    if upgrade.is_some() && !body.is_empty() {
        return super::respond(Err(invalid("WebSocket handshakes must not contain a body")));
    }
    match serve(
        store,
        services,
        selected,
        &parts.method,
        &parts.uri,
        &parts.headers,
        body,
        peer,
        https,
        upgrade,
    )
    .await
    {
        Ok(response) => response,
        Err(error) => super::respond(Err(error)),
    }
}
/// Serve a distribution domain, alias, or /_cloudfront/{id}/path before AWS API credential routing.
pub async fn request(
    store: &Store,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    peer: Option<SocketAddr>,
) -> Option<Response> {
    let selected = match select(store, uri, headers) {
        Ok(None) => return None,
        Ok(Some(v)) => v,
        Err(e) => return Some(super::respond(Err(e))),
    };
    let standard = standard_logs::Record::new(
        &selected,
        method,
        uri,
        headers,
        peer,
        false,
        axum::http::Version::HTTP_11,
    );
    let record = super::logging::Record::new(&selected, method, uri, peer, false);
    let cookie=text(&selected.0,"_DeploymentCookie").to_owned();
    let mut response = match serve(
        store, None, selected, method, uri, headers, body, peer, false, None,
    )
    .await
    {
        Ok(response) => response,
        Err(error) => super::respond(Err(error)),
    };
    deployment::response(&cookie,false,&mut response);
    let response = record.finish(store, response);
    Some(match standard {
        Some(record) => record.finish_borrowed(store, response),
        None => response,
    })
}
#[allow(clippy::too_many_arguments)]
async fn serve(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    (doc, partition, account): (Value, String, String),
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    peer: Option<SocketAddr>,
    https: bool,
    upgrade: Option<super::websocket::Upgrade>,
) -> Result<Response, Error> {
    let config = &doc["DistributionConfig"];
    if doc["_TenantWebAcl"] == true {
        return Err(Error::unsupported("Tenant web ACL evaluation"));
    }
    if config["ConnectionMode"] == "tenant-only" && doc["_TenantEnabled"] != true {
        return Err(error(
            "AccessDenied",
            "An enabled tenant and connection group are required",
            StatusCode::FORBIDDEN,
        ));
    }
    if !boolean(&config["Enabled"])? {
        return Err(error(
            "AccessDenied",
            "Distribution is disabled",
            StatusCode::FORBIDDEN,
        ));
    }
    let raw = uri
        .path()
        .strip_prefix("/_cloudfront/")
        .map(|s| s.find('/').map(|i| &s[i..]).unwrap_or("/"))
        .unwrap_or(uri.path());
    let decoded = percent_encoding::percent_decode_str(raw).decode_utf8_lossy();
    let normalized = normalize(&decoded);
    let behavior = select_behavior(config, &normalized);
    let ctx = Context {
        account,
        region: match partition.as_str() {
            "aws-cn" => "cn-north-1",
            "aws-us-gov" => "us-gov-west-1",
            _ => "us-east-1",
        }
        .into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    if boolean(&behavior["TrustedKeyGroups"]["Enabled"]).unwrap_or(false) {
        signed::verify(
            &*store.lock()?,
            &ctx,
            &behavior["TrustedKeyGroups"],
            uri,
            headers,
            raw,
            https,
            headers
                .get("host")
                .and_then(|h| h.to_str().ok())
                .unwrap_or(text(&doc, "DomainName")),
            peer.map(|p| p.ip()),
        )?;
    }
    if boolean(&behavior["TrustedSigners"]["Enabled"]).unwrap_or(false) {
        return Err(error(
            "AccessDenied",
            "Legacy trusted account signers are not implemented",
            StatusCode::FORBIDDEN,
        ));
    }
    if !matches!(
        text(&config["Restrictions"]["GeoRestriction"], "RestrictionType"),
        "" | "none"
    ) {
        return Err(error(
            "AccessDenied",
            "Geographic restrictions are not implemented",
            StatusCode::FORBIDDEN,
        ));
    }
    let allowed = items(&behavior["AllowedMethods"]);
    if if allowed.is_empty() {
        !matches!(*method, Method::GET | Method::HEAD)
    } else {
        !allowed.iter().any(|v| v.as_str() == Some(method.as_str()))
    } {
        return Err(error(
            "AccessDenied",
            "Method is not allowed by this cache behavior",
            StatusCode::FORBIDDEN,
        ));
    }
    match text(behavior, "ViewerProtocolPolicy") {
        "https-only" if !https => {
            return Err(error(
                "AccessDenied",
                "HTTPS is required",
                StatusCode::FORBIDDEN,
            ));
        }
        "redirect-to-https" if !https => {
            let host = headers
                .get("host")
                .and_then(|h| h.to_str().ok())
                .unwrap_or(text(&doc, "DomainName"));
            let host = super::tls::redirect_host(
                store,
                &doc,
                host,
                uri.path().starts_with("/_cloudfront/"),
            )?;
            let query = uri.query().map(|q| format!("?{q}")).unwrap_or_default();
            return Ok((
                if matches!(*method, Method::GET | Method::HEAD) {
                    StatusCode::MOVED_PERMANENTLY
                } else {
                    StatusCode::TEMPORARY_REDIRECT
                },
                [("location", format!("https://{host}{raw}{query}"))],
            )
                .into_response());
        }
        _ => {}
    }
    let response_policy = policies::config(
        &*store.lock()?,
        &ctx,
        "response-headers-policy",
        text(behavior, "ResponseHeadersPolicyId"),
    )?;
    let policy = policies::config(&*store.lock()?, &ctx, "cache-policy", text(behavior,"CachePolicyId"))?;
    let lookup = if upgrade.is_none() && body.is_empty() {
        cache::lookup(store,&doc,behavior,&policy,method,uri,headers).await
    } else { cache::Lookup::Bypass };
    let (mut result, fill, hit) = match lookup {
        cache::Lookup::Hit(response) => (response, None, true),
        miss => {
            let response = route(store,services,&ctx,&doc,behavior,method,uri,headers,body,peer,https,upgrade.is_some(),false).await?;
            let fill = match miss {
                cache::Lookup::Miss(fill) if fill.accepts(&response) => Some(fill),
                _ => None,
            };
            (response, fill, false)
        }
    };
    if (result.status().is_client_error() || result.status().is_server_error())
        && let Some(custom) = items(&config["CustomErrorResponses"])
            .iter()
            .find(|item| number(&item["ErrorCode"]) == Some(result.status().as_u16() as u64))
    {
        let status = number(&custom["ResponseCode"])
            .and_then(|code| u16::try_from(code).ok())
            .and_then(|code| StatusCode::from_u16(code).ok())
            .unwrap_or(result.status());
        let path = text(custom, "ResponsePagePath");
        if path.is_empty() {
            *result.status_mut() = status;
        } else {
            let path = normalize(path);
            let page: Uri = path
                .parse()
                .map_err(|_| invalid("Invalid error-page path"))?;
            let decoded = percent_encoding::percent_decode_str(&path).decode_utf8_lossy();
            let page_behavior = select_behavior(config, &normalize(&decoded));
            // Drop the discarded stream before fetching the replacement. Internal page
            // requests do not replay viewer headers, bodies, ranges or signature checks.
            drop(result);
            result = route(
                store,
                services,
                &ctx,
                &doc,
                page_behavior,
                if *method == Method::HEAD {
                    &Method::HEAD
                } else {
                    &Method::GET
                },
                &page,
                headers,
                Bytes::new(),
                None,
                https,
                false,
                true,
            )
            .await?;
            if !result.status().is_client_error() && !result.status().is_server_error() {
                *result.status_mut() = status;
            }
        }
    }
    let tunnel = if result.status() == StatusCode::SWITCHING_PROTOCOLS {
        let incoming = upgrade.ok_or_else(|| {
            error(
                "OriginConnectError",
                "Unexpected origin upgrade",
                StatusCode::BAD_GATEWAY,
            )
        })?;
        crate::websocket::validate_response(headers, result.headers())?;
        Some((incoming, hyper::upgrade::on(&mut result)))
    } else {
        None
    };
    let (mut parts, body) = result.into_parts();
    let remove: Vec<_> = parts
        .headers
        .keys()
        .filter(|k| hop(k.as_str(), &parts.headers))
        .cloned()
        .collect();
    for key in remove {
        parts.headers.remove(key);
    }
    let body = match fill {
        Some(fill) => fill.capture(behavior, &policy, &parts.headers, body),
        None => body,
    };
    if tunnel.is_some() {
        insert(&mut parts.headers, "connection", "upgrade", true)?;
        insert(&mut parts.headers, "upgrade", "websocket", true)?;
        parts.headers.remove("content-length");
    } else {
        response_headers(
            &response_policy,
            text(behavior, "ResponseHeadersPolicyId"),
            method,
            headers,
            &mut parts.headers,
        )?;
    }
    insert(&mut parts.headers, "x-cache", if hit { "Hit from cloudfront" } else { "Miss from cloudfront" }, true)?;
    insert(&mut parts.headers, "x-amz-cf-id", &etag(), true)?;
    if let Some((incoming, outgoing)) = tunnel {
        incoming.relay(outgoing);
    }
    Ok(Response::from_parts(parts, body))
}
pub(super) fn select_behavior<'a>(config: &'a Value, normalized: &str) -> &'a Value {
    items(&config["CacheBehaviors"])
        .iter()
        .find(|b| {
            matches(
                text(b, "PathPattern").trim_start_matches('/'),
                normalized.trim_start_matches('/'),
            )
        })
        .unwrap_or(&config["DefaultCacheBehavior"])
}
#[allow(clippy::too_many_arguments)]
async fn route(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    doc: &Value,
    behavior: &Value,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    peer: Option<SocketAddr>,
    https: bool,
    upgrade: bool,
    error_page: bool,
) -> Result<Response, Error> {
    let config = &doc["DistributionConfig"];
    let target = text(behavior, "TargetOriginId");
    let group = items(&config["OriginGroups"])
        .iter()
        .find(|g| text(g, "Id") == target);
    let primary = group
        .and_then(|g| items(&g["Members"]).first())
        .map(|v| text(v, "OriginId"))
        .unwrap_or(target);
    let fetch = async |id: &str| {
        let origin = items(&config["Origins"])
            .iter()
            .find(|o| text(o, "Id") == id)
            .ok_or_else(|| {
                error(
                    "InvalidOrigin",
                    "No origin matched the request",
                    StatusCode::BAD_GATEWAY,
                )
            })?;
        match fetch_origin(
            store,
            services,
            ctx,
            doc,
            behavior,
            origin,
            method,
            uri,
            headers,
            body.clone(),
            peer,
            https,
            upgrade,
            error_page,
        )
        .await
        {
            Ok(response) => Ok(response),
            Err(e)
                if matches!(
                    e.status,
                    StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
                ) =>
            {
                Ok(super::respond(Err(e)))
            }
            Err(e) => Err(e),
        }
    };
    let result = fetch(primary).await?;
    if let Some(group) = group
        && matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
        && items(&group["FailoverCriteria"]["StatusCodes"])
            .iter()
            .any(|v| number(v) == Some(result.status().as_u16() as u64))
    {
        let secondary = items(&group["Members"])
            .get(1)
            .map(|v| text(v, "OriginId"))
            .ok_or_else(|| {
                error(
                    "InvalidOrigin",
                    "The origin group has no secondary origin",
                    StatusCode::BAD_GATEWAY,
                )
            })?;
        drop(result);
        return fetch(secondary).await;
    }
    Ok(result)
}
#[allow(clippy::too_many_arguments)]
async fn fetch_origin(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    doc: &Value,
    behavior: &Value,
    origin: &Value,
    method: &Method,
    uri: &Uri,
    viewer: &HeaderMap,
    body: Bytes,
    peer: Option<SocketAddr>,
    https: bool,
    upgrade: bool,
    error_page: bool,
) -> Result<Response, Error> {
    let config = &doc["DistributionConfig"];
    let raw = uri
        .path()
        .strip_prefix("/_cloudfront/")
        .map(|s| s.find('/').map(|i| &s[i..]).unwrap_or("/"))
        .unwrap_or(uri.path());
    let decoded = percent_encoding::percent_decode_str(raw).decode_utf8_lossy();
    let normalized = normalize(&decoded);
    let empty = HeaderMap::new();
    let headers = if error_page { &empty } else { viewer };
    let peer = if error_page { None } else { peer };
    if origin.get("S3OriginConfig").is_none() && !text(origin, "OriginAccessControlId").is_empty() {
        return Err(Error::unsupported("Custom-origin access control signing"));
    }
    let (cache, origin_policy) = {
        let db = store.lock()?;
        (
            policies::config(&db, ctx, "cache-policy", text(behavior, "CachePolicyId"))?,
            policies::config(
                &db,
                ctx,
                "origin-request-policy",
                text(behavior, "OriginRequestPolicyId"),
            )?,
        )
    };
    let forward =
        |category: &str, name: &str| forwards(behavior, &cache, &origin_policy, category, name);
    let app_query = signed::app_query(uri.query().unwrap_or_default());
    let query = app_query
        .split('&')
        .filter(|entry| {
            let name = entry.split('=').next().unwrap_or_default();
            let name = url::form_urlencoded::parse(format!("{name}=").as_bytes())
                .next()
                .map(|(k, _)| k.into_owned())
                .unwrap_or_default();
            let restricted_s3 = origin.get("S3OriginConfig").is_some()
                && matches!(
                    text(behavior, "OriginRequestPolicyId"),
                    "216adef6-5c7f-47e4-b989-5492eafa07d3"
                        | "33f36d7e-f396-46d9-90e0-52428a34d9dc"
                        | "b689b0a8-53d0-40ab-baf2-68738e2966ac"
                        | "775133bc-15f2-49f9-abea-afb2e0bf67d2"
                )
                && matches!(
                    name.as_str(),
                    "response-content-type"
                        | "response-content-disposition"
                        | "response-content-encoding"
                );
            !restricted_s3 && forward("query", &name)
        })
        .collect::<Vec<_>>()
        .join("&");
    let path = if !error_page && normalized == "/" && !text(config, "DefaultRootObject").is_empty()
    {
        format!(
            "/{}",
            text(config, "DefaultRootObject").trim_start_matches('/')
        )
    } else {
        raw.into()
    };
    let path = format!(
        "{}{path}{}",
        text(origin, "OriginPath").trim_end_matches('/'),
        if query.is_empty() {
            String::new()
        } else {
            format!("?{query}")
        }
    );
    let mut outgoing = HeaderMap::new();
    let uncached = matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    ) || *method == Method::OPTIONS
        && !items(&behavior["AllowedMethods"]["CachedMethods"])
            .iter()
            .any(|m| m == "OPTIONS");
    for (name, value) in headers {
        let key = name.as_str();
        if hop(key, headers)
            || matches!(
                key,
                "content-length"
                    | "cookie"
                    | "expect"
                    | "x-amz-cf-id"
                    | "x-real-ip"
                    | "x-forwarded-proto"
            )
            || key.starts_with("cloudfront-")
            || key.starts_with("x-edge-")
        {
            continue;
        }
        if forward("headers", key)
            || key == "authorization" && uncached
            || key == "content-type" && uncached
            || matches!(key, "if-none-match" | "if-modified-since" | "if-match" | "if-unmodified-since")
                && matches!(*method, Method::GET | Method::HEAD)
            || matches!(key, "range" | "if-range")
                && headers.contains_key("range")
                && matches!(*method, Method::GET | Method::HEAD)
        {
            outgoing.append(name, value.clone());
        }
    }
    let parameters = &cache["ParametersInCacheKeyAndForwardedToOrigin"];
    let legacy = text(behavior, "CachePolicyId").is_empty();
    let gzip = legacy || boolean(&parameters["EnableAcceptEncodingGzip"]).unwrap_or(false);
    let brotli = legacy || boolean(&parameters["EnableAcceptEncodingBrotli"]).unwrap_or(false);
    let explicit = items(&behavior["ForwardedValues"]["Headers"])
        .iter()
        .filter_map(Value::as_str)
        .any(|s| s == "*" || s.eq_ignore_ascii_case("accept-encoding"));
    if legacy && !explicit || !legacy && (gzip || brotli) {
        outgoing.remove("accept-encoding");
        let accepted: Vec<_> = headers
            .get_all("accept-encoding")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .map(|v| {
                v.split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .to_ascii_lowercase()
            })
            .collect();
        let encodings = [("br", brotli), ("gzip", gzip)]
            .into_iter()
            .filter(|(s, enabled)| *enabled && accepted.iter().any(|v| v == s))
            .map(|(s, _)| s)
            .collect::<Vec<_>>()
            .join(",");
        if !encodings.is_empty() || !legacy {
            insert(
                &mut outgoing,
                "accept-encoding",
                if encodings.is_empty() {
                    "identity"
                } else {
                    &encodings
                },
                true,
            )?;
        }
    }
    let cookies = headers
        .get_all("cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .map(str::trim)
        .filter(|v| {
            v.split_once('=').is_some_and(|(name, _)| {
                !name
                    .strip_prefix("CloudFront-")
                    .is_some_and(signed::parameter)
                    && name!="aws-cf-cd-id"
                    && forward("cookies", name)
            })
        })
        .collect::<Vec<_>>()
        .join("; ");
    if !cookies.is_empty() {
        insert(&mut outgoing, "cookie", &cookies, true)?;
    }
    if !outgoing.contains_key("user-agent") {
        insert(&mut outgoing, "user-agent", "Amazon CloudFront", true)?;
    }
    insert(&mut outgoing, "x-amz-cf-id", &etag(), true)?;
    insert(&mut outgoing, "via", "1.1 aws-emulated (CloudFront)", true)?;
    if let Some(peer) = peer {
        let old = headers
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        insert(
            &mut outgoing,
            "x-forwarded-for",
            &format!(
                "{}{}",
                if old.is_empty() {
                    String::new()
                } else {
                    format!("{old}, ")
                },
                peer.ip()
            ),
            true,
        )?;
    }
    for row in items(&origin["CustomHeaders"]) {
        insert(
            &mut outgoing,
            required(row, "HeaderName")?,
            text(row, "HeaderValue"),
            true,
        )?;
    }
    let result =
        if origin.get("S3OriginConfig").is_some() {
            origins::read(
                store, services, ctx, doc, origin, method, &path, &outgoing, viewer,
            )
            .await?
        } else {
            let endpoint;
            let custom = if let Some(vpc) = origin.get("VpcOriginConfig") {
                if !text(origin, "DomainName").parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
                    return Err(Error::unsupported("VPC origin delivery requires a loopback IP"));
                }
                endpoint = vpc_origins::load(&*store.lock()?, ctx, required(vpc, "VpcOriginId")?)?.0;
                &endpoint["VpcOriginEndpointConfig"]
            } else {
                &origin["CustomOriginConfig"]
            };
            let tls = text(custom, "OriginProtocolPolicy") == "https-only"
                || https && text(custom, "OriginProtocolPolicy") == "match-viewer";
            let port = number(&custom[if tls { "HTTPSPort" } else { "HTTPPort" }])
                .unwrap_or(if tls { 443 } else { 80 }) as u16;
            let domain = text(origin, "DomainName");
            if !outgoing.contains_key("host") {
                insert(&mut outgoing, "host", &format!("{domain}:{port}"), true)?;
            }
            if upgrade {
                insert(&mut outgoing, "connection", "upgrade", true)?;
                insert(&mut outgoing, "upgrade", "websocket", true)?;
            }
            let mut request = Request::builder()
                .method(method.clone())
                .uri(path)
                .body(body)
                .map_err(|_| invalid("Invalid origin request path"))?;
            *request.headers_mut() = outgoing;
            transport::request(store, services, ctx, origin, tls, port, request).await?
        };
    Ok(result)
}
pub(super) async fn send<S>(
    stream: S,
    request: Request<Body>,
) -> Result<hyper::Response<hyper::body::Incoming>, String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        if let Err(e) = connection.with_upgrades().await {
            tracing::debug!("CloudFront origin connection: {e}");
        }
    });
    sender
        .send_request(request)
        .await
        .map_err(|e| e.to_string())
}
fn insert(headers: &mut HeaderMap, name: &str, value: &str, replace: bool) -> Result<(), Error> {
    let name = HeaderName::try_from(name).map_err(|_| invalid("Invalid header name"))?;
    if replace || !headers.contains_key(&name) {
        headers.insert(
            name,
            HeaderValue::try_from(value).map_err(|_| invalid("Invalid header value"))?,
        );
    }
    Ok(())
}
fn response_headers(
    policy: &Value,
    policy_id: &str,
    method: &Method,
    viewer: &HeaderMap,
    headers: &mut HeaderMap,
) -> Result<(), Error> {
    for row in items(&policy["RemoveHeadersConfig"]) {
        headers.remove(text(row, "Header"));
    }
    for row in items(&policy["CustomHeadersConfig"]) {
        insert(
            headers,
            text(row, "Header"),
            text(row, "Value"),
            boolean(&row["Override"])?,
        )?;
    }
    let security = &policy["SecurityHeadersConfig"];
    for (key, name, field) in [
        (
            "ContentSecurityPolicy",
            "content-security-policy",
            "ContentSecurityPolicy",
        ),
        ("FrameOptions", "x-frame-options", "FrameOption"),
        ("ReferrerPolicy", "referrer-policy", "ReferrerPolicy"),
    ] {
        if let Some(config) = security.get(key) {
            insert(
                headers,
                name,
                text(config, field),
                boolean(&config["Override"])?,
            )?;
        }
    }
    if let Some(config) = security.get("ContentTypeOptions") {
        insert(
            headers,
            "x-content-type-options",
            "nosniff",
            boolean(&config["Override"])?,
        )?;
    }
    if let Some(config) = security.get("XSSProtection") {
        let protection = boolean(&config["Protection"])?;
        let mut value = if protection { "1" } else { "0" }.to_string();
        if protection && boolean(&config["ModeBlock"]).unwrap_or(false) {
            value.push_str("; mode=block");
        } else if protection && !text(config, "ReportUri").is_empty() {
            value.push_str("; report=");
            value.push_str(text(config, "ReportUri"));
        }
        insert(
            headers,
            "x-xss-protection",
            &value,
            boolean(&config["Override"])?,
        )?;
    }
    if let Some(config) = security.get("StrictTransportSecurity") {
        let value = format!(
            "max-age={}{}{}",
            number(&config["AccessControlMaxAgeSec"]).unwrap_or(0),
            if boolean(&config["IncludeSubdomains"]).unwrap_or(false) {
                "; includeSubDomains"
            } else {
                ""
            },
            if boolean(&config["Preload"]).unwrap_or(false) {
                "; preload"
            } else {
                ""
            }
        );
        insert(
            headers,
            "strict-transport-security",
            &value,
            boolean(&config["Override"])?,
        )?;
    }
    if let Some(cors) = policy.get("CorsConfig") {
        let replace = boolean(&cors["OriginOverride"])?;
        let origin = viewer
            .get("origin")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let allowed = items(&cors["AccessControlAllowOrigins"]);
        let Some(value) = allowed
            .iter()
            .filter_map(Value::as_str)
            .find(|s| *s == "*" || *s == origin)
        else {
            return Ok(());
        };
        if origin.is_empty()
            || !replace
                && headers
                    .keys()
                    .any(|name| name.as_str().starts_with("access-control-"))
        {
            return Ok(());
        }
        insert(headers, "access-control-allow-origin", value, replace)?;
        let preflight =
            *method == Method::OPTIONS && viewer.contains_key("access-control-request-method");
        let managed_preflight = matches!(
            policy_id,
            "5cc3b908-e619-4b99-88e5-2cf7f45965bd" | "eaab4381-ed33-4a86-88ca-d9558dc6cd63"
        );
        for (field, name) in [
            ("AccessControlAllowMethods", "access-control-allow-methods"),
            ("AccessControlAllowHeaders", "access-control-allow-headers"),
            (
                "AccessControlExposeHeaders",
                "access-control-expose-headers",
            ),
        ] {
            if let Some(list) = cors.get(field)
                && (preflight || field == "AccessControlExposeHeaders" && !managed_preflight)
                && !items(list).is_empty()
            {
                insert(
                    headers,
                    name,
                    &items(list)
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", "),
                    replace,
                )?;
            }
        }
        if boolean(&cors["AccessControlAllowCredentials"]).unwrap_or(false) {
            insert(headers, "access-control-allow-credentials", "true", replace)?;
        }
        if preflight && let Some(age) = number(&cors["AccessControlMaxAgeSec"]) {
            insert(headers, "access-control-max-age", &age.to_string(), replace)?;
        }
    }
    Ok(())
}
