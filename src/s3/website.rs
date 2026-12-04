use super::*;
use roxmltree::Node;

/// Identify virtual-hosted S3 website requests, including HTTP/2 URI authorities.
pub fn bucket<'a>(uri: &'a Uri, headers: &'a HeaderMap) -> Option<&'a str> {
    let host = headers
        .get("host")
        .and_then(|h| h.to_str().ok())
        .or_else(|| uri.authority().map(|a| a.as_str()))?;
    host.split_once(".s3-website-")
        .or_else(|| host.split_once(".s3-website."))
        .map(|(bucket, _)| bucket)
        .filter(|b| !b.is_empty())
}
fn child<'a, 'i>(node: Node<'a, 'i>, name: &str) -> Option<Node<'a, 'i>> {
    node.children().find(|n| n.has_tag_name(name))
}
fn value<'a, 'i>(node: Node<'a, 'i>, name: &str) -> Option<&'a str> {
    child(node, name).map(|n| n.text().unwrap_or(""))
}
fn fields(node: Node<'_, '_>, allowed: &[&str]) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for n in node.children().filter(Node::is_element) {
        let name = n.tag_name().name();
        if !allowed.contains(&name) || !seen.insert(name) {
            return Err(invalid("Invalid or duplicate website configuration field"));
        }
    }
    Ok(())
}
fn host(value: &str) -> Result<(), Error> {
    let parsed = url::Url::parse(&format!("http://{value}"))
        .map_err(|_| invalid("Invalid redirect hostname"))?;
    if value.is_empty()
        || value.chars().any(char::is_whitespace)
        || value.contains(['/', '\\', '@', '?', '#'])
        || parsed.host_str().is_none()
    {
        return Err(invalid("Invalid redirect hostname"));
    }
    Ok(())
}
fn redirect_fields(node: Node<'_, '_>, all: bool, prefix: bool) -> Result<(), Error> {
    fields(
        node,
        if all {
            &["HostName", "Protocol"]
        } else {
            &[
                "HostName",
                "Protocol",
                "HttpRedirectCode",
                "ReplaceKeyWith",
                "ReplaceKeyPrefixWith",
            ]
        },
    )?;
    if all && value(node, "HostName").is_none() {
        return Err(invalid("RedirectAllRequestsTo requires HostName"));
    }
    if let Some(name) = value(node, "HostName") {
        host(name)?;
    }
    if child(node, "Protocol").is_some()
        && !matches!(value(node, "Protocol"), Some("http" | "https"))
    {
        return Err(invalid("Redirect protocol must be http or https"));
    }
    if let Some(code) = value(node, "HttpRedirectCode")
        && !matches!(code, "301" | "302" | "303" | "307" | "308")
    {
        return Err(invalid("Unsupported website redirect status"));
    }
    if child(node, "ReplaceKeyWith").is_some() && child(node, "ReplaceKeyPrefixWith").is_some() {
        return Err(invalid("Redirect key replacements are mutually exclusive"));
    }
    if child(node, "ReplaceKeyPrefixWith").is_some() && !prefix {
        return Err(invalid(
            "Prefix replacement requires a KeyPrefixEquals condition",
        ));
    }
    for field in ["ReplaceKeyWith", "ReplaceKeyPrefixWith"] {
        if value(node, field).is_some_and(|v| v.len() > 1024) {
            return Err(invalid("Redirect key exceeds 1024 bytes"));
        }
    }
    Ok(())
}
pub(super) fn validate(body: &[u8]) -> Result<(), Error> {
    let doc = xml(body)?;
    let root = doc.root_element();
    if !root.has_tag_name("WebsiteConfiguration") {
        return Err(invalid("Expected WebsiteConfiguration"));
    }
    fields(
        root,
        &[
            "IndexDocument",
            "ErrorDocument",
            "RedirectAllRequestsTo",
            "RoutingRules",
        ],
    )?;
    if let Some(all) = child(root, "RedirectAllRequestsTo") {
        if root.children().filter(Node::is_element).count() != 1 {
            return Err(invalid(
                "RedirectAllRequestsTo cannot coexist with other website settings",
            ));
        }
        return redirect_fields(all, true, false);
    }
    let index =
        child(root, "IndexDocument").ok_or_else(|| invalid("Website requires IndexDocument"))?;
    fields(index, &["Suffix"])?;
    if value(index, "Suffix").is_none_or(|v| v.is_empty() || v.contains('/') || v.len() > 1024) {
        return Err(invalid(
            "IndexDocument requires a nonempty suffix without slashes",
        ));
    }
    if let Some(error) = child(root, "ErrorDocument") {
        fields(error, &["Key"])?;
        if value(error, "Key").is_none_or(|v| v.is_empty() || v.len() > 1024) {
            return Err(invalid("ErrorDocument requires a key"));
        }
    }
    if let Some(rules) = child(root, "RoutingRules") {
        let rules = rules
            .children()
            .filter(Node::is_element)
            .collect::<Vec<_>>();
        if rules.len() > 50 {
            return Err(invalid("At most 50 website routing rules are allowed"));
        }
        for rule in rules {
            if !rule.has_tag_name("RoutingRule") {
                return Err(invalid("Expected RoutingRule"));
            }
            fields(rule, &["Condition", "Redirect"])?;
            let condition = child(rule, "Condition");
            if let Some(condition) = condition {
                fields(
                    condition,
                    &["KeyPrefixEquals", "HttpErrorCodeReturnedEquals"],
                )?;
                if child(condition, "HttpErrorCodeReturnedEquals").is_some()
                    && value(condition, "HttpErrorCodeReturnedEquals")
                        .and_then(|v| v.parse::<u16>().ok())
                        .is_none_or(|code| !(400..=599).contains(&code))
                {
                    return Err(invalid("Invalid routing error status"));
                }
            }
            let redirect =
                child(rule, "Redirect").ok_or_else(|| invalid("RoutingRule requires Redirect"))?;
            redirect_fields(
                redirect,
                false,
                condition.is_some_and(|n| child(n, "KeyPrefixEquals").is_some()),
            )?;
        }
    }
    Ok(())
}
pub(super) fn validate_object_redirect(location: &str) -> Result<(), Error> {
    if location.is_empty() || location.len() > 2048 || location.contains(['\r', '\n', '\\']) {
        return Err(invalid("Invalid website object redirect"));
    }
    if location.starts_with('/') && !location.starts_with("//") {
        return Ok(());
    }
    let url = url::Url::parse(location)
        .map_err(|_| invalid("Redirect requires an absolute path or HTTP(S) URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid("Invalid website object redirect"));
    }
    Ok(())
}
pub(super) fn error_response(error: Error) -> Response {
    let body = format!(
        "<!doctype html><html><head><title>{} {}</title></head><body><h1>{}</h1><p>{}</p></body></html>",
        error.status.as_u16(),
        escape(&error.code),
        escape(&error.code),
        escape(&error.message)
    );
    response(
        error.status,
        &[
            ("content-type", "text/html; charset=utf-8".into()),
            ("content-length", body.len().to_string()),
        ],
        body.into_bytes(),
    )
    .expect("static HTML response headers")
}
fn encoded_key(key: &str) -> String {
    key.split('/')
        .map(|part| percent_encoding::utf8_percent_encode(part, URL_CHARS).to_string())
        .collect::<Vec<_>>()
        .join("/")
}
fn origin(ctx: &Context, uri: &Uri, headers: &HeaderMap) -> Result<String, Error> {
    let authority = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .or_else(|| uri.authority().map(|v| v.as_str()))
        .ok_or_else(|| invalid("Missing website host"))?;
    host(authority)?;
    let endpoint = url::Url::parse(&ctx.endpoint).map_err(|_| invalid("Invalid endpoint"))?;
    Ok(format!(
        "{}://{authority}",
        uri.scheme_str().unwrap_or(endpoint.scheme())
    ))
}
fn redirect(
    node: Node<'_, '_>,
    origin: &str,
    key: &str,
    prefix: Option<&str>,
    query: Option<&str>,
) -> Result<Response, Error> {
    let mut target = url::Url::parse(origin).map_err(|_| invalid("Invalid website origin"))?;
    let authority = value(node, "HostName")
        .map(str::to_owned)
        .unwrap_or_else(|| target[url::Position::BeforeHost..url::Position::AfterPort].to_owned());
    let protocol = value(node, "Protocol").unwrap_or(target.scheme());
    let replacement = if let Some(value) = value(node, "ReplaceKeyWith") {
        value.to_owned()
    } else if let Some(value) = value(node, "ReplaceKeyPrefixWith") {
        format!(
            "{value}{}",
            key.strip_prefix(prefix.unwrap_or_default()).unwrap_or(key)
        )
    } else {
        key.to_owned()
    };
    target = url::Url::parse(&format!(
        "{protocol}://{authority}/{}",
        encoded_key(&replacement)
    ))
    .map_err(|_| invalid("Invalid website redirect"))?;
    target.set_query(query);
    let status = value(node, "HttpRedirectCode")
        .and_then(|s| s.parse().ok())
        .and_then(|n| StatusCode::from_u16(n).ok())
        .unwrap_or(StatusCode::MOVED_PERMANENTLY);
    response(status, &[("location", target.to_string())], Vec::new())
}
fn strings(value: &Value) -> Vec<&str> {
    value.as_str().map(|v| vec![v]).unwrap_or_else(|| {
        value
            .as_array()
            .map(|v| v.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default()
    })
}
fn wildcard(pattern: &str, text: &str) -> bool {
    let p = pattern.chars().collect::<Vec<_>>();
    let t = text.chars().collect::<Vec<_>>();
    let (mut i, mut j, mut star, mut retry) = (0, 0, None, 0);
    while j < t.len() {
        if i < p.len() && (p[i] == '?' || p[i] == t[j]) {
            i += 1;
            j += 1;
        } else if i < p.len() && p[i] == '*' {
            star = Some(i);
            i += 1;
            retry = j;
        } else if let Some(position) = star {
            i = position + 1;
            retry += 1;
            j = retry;
        } else {
            return false;
        }
    }
    while i < p.len() && p[i] == '*' {
        i += 1;
    }
    i == p.len()
}
fn public(config: &Value, bucket: &str, region: &str, key: &str) -> bool {
    if config["publicAccessBlock"]
        .as_str()
        .and_then(|s| xml(s.as_bytes()).ok())
        .is_some_and(|doc| text(&doc, "RestrictPublicBuckets") == Some("true"))
    {
        return false;
    }
    let Some(policy) = config["policy"]
        .as_str()
        .and_then(|p| serde_json::from_str::<Value>(p).ok())
    else {
        return false;
    };
    let statements = policy["Statement"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| vec![policy["Statement"].clone()]);
    let partition = if region.starts_with("cn-") {
        "aws-cn"
    } else if region.starts_with("us-gov-") {
        "aws-us-gov"
    } else {
        "aws"
    };
    let resource = format!("arn:{partition}:s3:::{bucket}/{key}");
    let mut allowed = false;
    for statement in statements {
        let principal = statement
            .get("Principal")
            .or_else(|| statement.get("NotPrincipal"));
        let matches = principal.is_some_and(|p| p == "*" || strings(&p["AWS"]).contains(&"*"));
        if matches == statement.get("NotPrincipal").is_some() {
            continue;
        }
        let matches = strings(
            statement
                .get("Action")
                .or_else(|| statement.get("NotAction"))
                .unwrap_or(&Value::Null),
        )
        .iter()
        .any(|v| wildcard(&v.to_ascii_lowercase(), "s3:getobject"));
        if matches == statement.get("NotAction").is_some() {
            continue;
        }
        let matches = strings(
            statement
                .get("Resource")
                .or_else(|| statement.get("NotResource"))
                .unwrap_or(&Value::Null),
        )
        .iter()
        .any(|v| wildcard(v, &resource));
        if matches == statement.get("NotResource").is_some() {
            continue;
        }
        // Website access implements unconditional anonymous policies only. Unknown conditions cannot grant access or bypass a deny.
        if statement["Effect"] == "Deny" {
            return false;
        }
        if statement["Effect"] == "Allow"
            && statement
                .get("Condition")
                .is_none_or(|v| v.as_object().is_some_and(|v| v.is_empty()))
        {
            allowed = true;
        }
    }
    allowed
}
#[allow(clippy::too_many_arguments)]
fn object(
    db: &Connection,
    config: &Value,
    bucket: &str,
    region: &str,
    key: &str,
    method: &Method,
    headers: &HeaderMap,
    origin: &str,
) -> Result<Response, Error> {
    if !public(config, bucket, region, key) {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "Anonymous website reads require an unconditional public bucket policy",
        ));
    }
    let object = load_object(db, bucket, key, None, false, None)?
        .filter(|o| !o.deleted)
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "The website object does not exist",
            )
        })?;
    if object
        .headers
        .get("x-amz-server-side-encryption")
        .is_some_and(|v| v == "aws:kms")
    {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "SSE-KMS objects cannot be read anonymously",
        ));
    }
    if let Some(location) = object.headers.get("x-amz-website-redirect-location") {
        let location = url::Url::parse(origin)
            .and_then(|url| url.join(location))
            .map_err(|_| invalid("Invalid stored object redirect"))?;
        return response(
            StatusCode::MOVED_PERMANENTLY,
            &[("location", location.to_string())],
            Vec::new(),
        );
    }
    object_operation(
        db,
        method,
        bucket,
        key,
        &BTreeMap::new(),
        headers,
        config,
        &[],
        None,
        false,
    )
}
pub(super) fn dispatch(
    store: &Store,
    ctx: &Context,
    bucket: &str,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Response, Error> {
    if !matches!(*method, Method::GET | Method::HEAD) {
        return Err(s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "Website endpoints accept only GET and HEAD",
        ));
    }
    let db = store.lock()?;
    let record: Option<(String, String)> = db
        .query_row(
            "SELECT region,configuration FROM s3_buckets WHERE name=?1",
            [bucket],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (region, configuration) = record.ok_or_else(|| {
        s3_error(
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "The website bucket does not exist",
        )
    })?;
    let config: Value = serde_json::from_str(&configuration)?;
    let raw = config["website"].as_str().ok_or_else(|| {
        s3_error(
            StatusCode::NOT_FOUND,
            "NoSuchWebsiteConfiguration",
            "Website hosting is not configured",
        )
    })?;
    let doc = xml(raw.as_bytes())?;
    let root = doc.root_element();
    let path = decode(uri.path().strip_prefix('/').unwrap_or_default())?;
    let origin = origin(ctx, uri, headers)?;
    if let Some(all) = child(root, "RedirectAllRequestsTo") {
        return redirect(all, &origin, &path, None, uri.query());
    }
    let index = child(root, "IndexDocument")
        .and_then(|n| value(n, "Suffix"))
        .ok_or_else(|| invalid("Missing website index"))?;
    let key = if path.is_empty() || path.ends_with('/') {
        format!("{path}{index}")
    } else {
        path.clone()
    };
    let result = object(
        &db, &config, bucket, &region, &key, method, headers, &origin,
    );
    let code = result.as_ref().err().map(|e| e.status.as_u16());
    if let Some(rules) = child(root, "RoutingRules") {
        for rule in rules.children().filter(|n| n.has_tag_name("RoutingRule")) {
            let condition = child(rule, "Condition");
            let prefix = condition.and_then(|c| value(c, "KeyPrefixEquals"));
            let status = condition
                .and_then(|c| value(c, "HttpErrorCodeReturnedEquals"))
                .and_then(|v| v.parse::<u16>().ok());
            if prefix.is_none_or(|p| path.starts_with(p)) && status.is_none_or(|s| code == Some(s))
            {
                let target =
                    child(rule, "Redirect").ok_or_else(|| invalid("Missing routing redirect"))?;
                return redirect(target, &origin, &path, prefix, uri.query());
            }
        }
    }
    match result {
        Ok(response) => Ok(response),
        Err(error) => {
            if error.status == StatusCode::NOT_MODIFIED {
                return response(StatusCode::NOT_MODIFIED, &[], Vec::new());
            }
            // An existing directory index turns the slashless spelling into the canonical URL.
            if error.status == StatusCode::NOT_FOUND && !path.is_empty() && !path.ends_with('/') {
                let candidate = format!("{path}/{index}");
                if public(&config, bucket, &region, &candidate)
                    && load_object(&db, bucket, &candidate, None, false, None)?
                        .is_some_and(|o| !o.deleted)
                {
                    let mut location = format!("{origin}/{}/", encoded_key(&path));
                    if let Some(query) = uri.query() {
                        location.push('?');
                        location.push_str(query);
                    }
                    return response(StatusCode::FOUND, &[("location", location)], Vec::new());
                }
            }
            if let Some(key) = child(root, "ErrorDocument").and_then(|n| value(n, "Key")) {
                // The error page has its own read permission and does not inherit range/conditional request headers.
                if let Ok(mut page) = object(
                    &db,
                    &config,
                    bucket,
                    &region,
                    key,
                    method,
                    &HeaderMap::new(),
                    &origin,
                ) && page.status() == StatusCode::OK
                {
                    *page.status_mut() = error.status;
                    return Ok(page);
                }
            }
            Ok(error_response(error))
        }
    }
}
