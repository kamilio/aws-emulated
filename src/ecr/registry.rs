use super::*;
use axum::{
    body::{Body, Bytes},
    extract::Request,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use http_body_util::BodyExt;
use std::sync::Arc;

pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    // Signed S3 paths can contain a bucket named v2; do not intercept them.
    if headers.contains_key("x-amz-target")
        || headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("AWS"))
        || url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .any(|(key, _)| matches!(key.as_ref(), "X-Amz-Credential" | "AWSAccessKeyId"))
    {
        return false;
    }
    let path = uri.path();
    path == "/v2"
        || path == "/v2/"
        || path == "/v2/_catalog"
        || path.starts_with("/_aws/ecr/blobs/")
        || path
            .strip_prefix("/v2/")
            .and_then(|s| s.split('/').next())
            .is_some_and(|s| s.len() == 12 && s.bytes().all(|b| b.is_ascii_digit()))
}
fn fail(code: &str, message: impl Into<String>, status: StatusCode) -> Error {
    let mut error = Error::new(code, message);
    error.status = status;
    error
}
fn error(error: Error) -> Response {
    let (code, status) = match error.code.as_str() {
        "RepositoryNotFoundException" => ("NAME_UNKNOWN", StatusCode::NOT_FOUND),
        "ImageNotFoundException" | "ImageInaccessible" => ("MANIFEST_UNKNOWN", StatusCode::NOT_FOUND),
        "UploadNotFoundException" => ("BLOB_UPLOAD_UNKNOWN", StatusCode::NOT_FOUND),
        "InvalidLayerPartException" => ("RANGE_INVALID", StatusCode::RANGE_NOT_SATISFIABLE),
        "InvalidLayerException" | "ImageDigestDoesNotMatchException" => {
            ("DIGEST_INVALID", StatusCode::BAD_REQUEST)
        }
        "LayersNotFoundException" | "ReferencedImagesNotFoundException" => {
            ("MANIFEST_BLOB_UNKNOWN", StatusCode::BAD_REQUEST)
        }
        "ImageTagAlreadyExistsException" => ("DENIED", StatusCode::FORBIDDEN),
        "InvalidParameterException" => ("MANIFEST_INVALID", StatusCode::BAD_REQUEST),
        "ImageReferencedByManifestList" => ("DENIED", StatusCode::CONFLICT),
        _ => (error.code.as_str(), error.status),
    };
    let mut response = (
        status,
        axum::Json(json!({"errors":[{"code":code,"message":error.message}]})),
    )
        .into_response();
    if status == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(
            "www-authenticate",
            "Basic realm=\"ECR registry\"".parse().expect("header"),
        );
    }
    response
}
fn authentication(store: &Store, headers: &HeaderMap) -> Result<Context, Error> {
    let denied = || {
        fail(
            "UNAUTHORIZED",
            "A valid ECR authorization token is required",
            StatusCode::UNAUTHORIZED,
        )
    };
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Basic "))
        .ok_or_else(denied)?;
    let bytes = STANDARD.decode(auth).map_err(|_| denied())?;
    let auth = std::str::from_utf8(&bytes).map_err(|_| denied())?;
    let password = auth.strip_prefix("AWS:").ok_or_else(denied)?;
    let db = store.lock()?;
    let scope: Option<(String, String)> = db
        .query_row(
            "SELECT account,region FROM ecr_authorizations WHERE token=?1 AND expires>?2",
            params![digest(password.as_bytes()), now()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (account, region) = scope.ok_or_else(denied)?;
    Ok(Context {
        account,
        region,
        endpoint: String::new(),
        access_key: String::new(),
        identity: None,
    })
}
fn scope<'a>(ctx: &Context, path: &'a str) -> Result<&'a str, Error> {
    path.strip_prefix(&format!("{}/{}/", ctx.account, ctx.region))
        .filter(|name| repository_name(name))
        .ok_or_else(|| {
            fail(
                "DENIED",
                "Repository path does not belong to this authorization token",
                StatusCode::FORBIDDEN,
            )
        })
}
fn response(status: StatusCode, headers: &[(&str, String)], body: Body) -> Result<Response, Error> {
    let mut response = Response::builder().status(status);
    for (name, value) in headers {
        response = response.header(*name, value);
    }
    response
        .body(body)
        .map_err(|_| Error::internal("Invalid registry response"))
}
pub async fn handle(store: Arc<Store>, request: Request) -> Response {
    let mut result = match dispatch(store, request).await {
        Ok(response) => response,
        Err(failure) => error(failure),
    };
    result.headers_mut().insert(
        "docker-distribution-api-version",
        "registry/2.0".parse().expect("header"),
    );
    result
}
fn upload_headers(path: &str, id: &str, size: i64) -> Vec<(&'static str, String)> {
    vec![
        ("location", format!("/v2/{path}/blobs/uploads/{id}")),
        ("docker-upload-uuid", id.into()),
        ("range", format!("0-{}", (size - 1).max(0))),
    ]
}
async fn append(
    store: &Store,
    repo: i64,
    id: &str,
    headers: &HeaderMap,
    mut body: Body,
) -> Result<i64, Error> {
    let mut offset = blobs::size(&*store.lock()?, repo, id)?;
    let start = offset;
    let expected = if let Some(range) = headers.get("content-range") {
        let invalid = || Error::new("InvalidLayerPartException", "Invalid upload Content-Range");
        let range = range.to_str().map_err(|_| invalid())?;
        let range = range.strip_prefix("bytes ").unwrap_or(range);
        let (first, last) = range.split_once('-').ok_or_else(invalid)?;
        let first = first.parse::<i64>().map_err(|_| invalid())?;
        let last = last.parse::<i64>().map_err(|_| invalid())?;
        if first != offset || last < first {
            return Err(invalid());
        }
        let length = last
            .checked_sub(first)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(invalid)?;
        if let Some(value) = headers.get("content-length")
            && value.to_str().ok().and_then(|v| v.parse::<i64>().ok()) != Some(length)
        {
            return Err(invalid());
        }
        Some(length)
    } else {
        None
    };
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| {
            Error::new(
                "InvalidLayerPartException",
                "Layer upload body was interrupted",
            )
        })?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        if expected.is_some_and(|length| offset - start + data.len() as i64 > length) {
            return Err(Error::new(
                "InvalidLayerPartException",
                "Layer body exceeds Content-Range",
            ));
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        offset = blobs::append(&tx, repo, id, offset, &data)?;
        tx.commit()?;
    }
    if expected.is_some_and(|length| offset - start != length) {
        return Err(Error::new(
            "InvalidLayerPartException",
            "Layer body does not match Content-Range",
        ));
    }
    Ok(offset)
}
fn blob(
    store: Arc<Store>,
    repo: i64,
    digest: String,
    method: &Method,
    headers: &HeaderMap,
) -> Result<Response, Error> {
    let length = blobs::length(&*store.lock()?, repo, &digest)?.ok_or_else(|| {
        fail(
            "BLOB_UNKNOWN",
            "Layer does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    let etag = format!("\"{digest}\"");
    if headers
        .get("if-none-match")
        .is_some_and(|value| value == etag.as_str() || value == "*")
    {
        return response(StatusCode::NOT_MODIFIED, &[("etag", etag)], Body::empty());
    }
    let mut first = 0i64;
    let mut end = length;
    let mut status = StatusCode::OK;
    let mut output = vec![
        ("content-type", "application/octet-stream".into()),
        ("docker-content-digest", digest.clone()),
        ("etag", etag),
        ("accept-ranges", "bytes".into()),
    ];
    if let Some(range) = headers.get("range") {
        let invalid = || {
            fail(
                "RANGE_INVALID",
                "Invalid layer byte range",
                StatusCode::RANGE_NOT_SATISFIABLE,
            )
        };
        let range = range
            .to_str()
            .ok()
            .and_then(|v| v.strip_prefix("bytes="))
            .ok_or_else(invalid)?;
        let (start, last) = range.split_once('-').ok_or_else(invalid)?;
        if start.is_empty() {
            let suffix = last
                .parse::<i64>()
                .ok()
                .filter(|v| *v > 0)
                .ok_or_else(invalid)?;
            first = (length - suffix).max(0);
        } else {
            first = start.parse().map_err(|_| invalid())?;
            if !last.is_empty() {
                end = last
                    .parse::<i64>()
                    .ok()
                    .and_then(|v| v.checked_add(1))
                    .ok_or_else(invalid)?
                    .min(length);
            }
        }
        if first < 0 || first >= end {
            return response(
                StatusCode::RANGE_NOT_SATISFIABLE,
                &[("content-range", format!("bytes */{length}"))],
                Body::empty(),
            );
        }
        status = StatusCode::PARTIAL_CONTENT;
        output.push((
            "content-range",
            format!("bytes {first}-{}/{length}", end - 1),
        ));
    }
    output.push(("content-length", (end - first).to_string()));
    if method == Method::HEAD {
        return response(status, &output, Body::empty());
    }
    let stream = futures_util::stream::unfold(
        (store, repo, digest, first, end, false),
        |(store, repo, digest, offset, end, failed)| async move {
            if offset >= end || failed {
                return None;
            }
            let result = (|| -> Result<Bytes, Error> {
                let db = store.lock()?;
                let part:Option<(i64,Vec<u8>)>=db.query_row("SELECT offset,data FROM ecr_blob_chunks WHERE repository=?1 AND digest=?2 AND offset<=?3 AND offset+length(data)>?3 ORDER BY offset DESC LIMIT 1",params![repo,digest,offset],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                let (start, data) =
                    part.ok_or_else(|| Error::internal("Layer data is no longer available"))?;
                let first = (offset - start) as usize;
                let last = (data.len() as i64).min(end - start) as usize;
                Ok(Bytes::copy_from_slice(&data[first..last]))
            })();
            let next = offset + result.as_ref().map_or(0, |data| data.len() as i64);
            let failed = result.is_err();
            Some((
                result.map_err(|_| std::io::Error::other("Layer download interrupted")),
                (store, repo, digest, next, end, failed),
            ))
        },
    );
    response(status, &output, Body::from_stream(stream))
}
fn paginated(
    path: &str,
    query: &BTreeMap<String, String>,
    mut values: Vec<String>,
    mut document: Value,
    field: &str,
) -> Result<Response, Error> {
    let limit = query
        .get("n")
        .map(|n| {
            n.parse::<usize>()
                .ok()
                .filter(|n| *n > 0 && *n <= 10000)
                .ok_or_else(|| invalid("n must be between 1 and 10000"))
        })
        .transpose()?;
    if let Some(last) = query.get("last") {
        values.retain(|value| value > last);
    }
    let mut link = None;
    if let Some(limit) = limit
        && values.len() > limit
    {
        values.truncate(limit);
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("n", &limit.to_string())
            .append_pair("last", values.last().expect("nonempty page"))
            .finish();
        link = Some(format!("<{path}?{query}>; rel=\"next\""));
    }
    document[field] = json!(values);
    let mut response = axum::Json(document).into_response();
    if let Some(link) = link {
        response.headers_mut().insert(
            "link",
            link.parse()
                .map_err(|_| Error::internal("Invalid pagination link"))?,
        );
    }
    Ok(response)
}
async fn dispatch(store: Arc<Store>, request: Request) -> Result<Response, Error> {
    let (parts, body) = request.into_parts();
    let method = parts.method;
    let uri = parts.uri;
    let headers = parts.headers;
    let path = uri.path();
    if let Some(token) = path.strip_prefix("/_aws/ecr/blobs/") {
        if !matches!(method, Method::GET | Method::HEAD) {
            return Err(fail(
                "UNSUPPORTED",
                "Method is not supported",
                StatusCode::METHOD_NOT_ALLOWED,
            ));
        }
        let target: Option<(i64, String)> = store
            .lock()?
            .query_row(
                "SELECT repository,digest FROM ecr_downloads WHERE token=?1 AND expires>?2",
                params![digest(token.as_bytes()), now()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (repo, digest) = target.ok_or_else(|| {
            fail(
                "DENIED",
                "Layer download URL is invalid or expired",
                StatusCode::FORBIDDEN,
            )
        })?;
        return blob(store, repo, digest, &method, &headers);
    }
    let ctx = authentication(&store, &headers)?;
    if matches!(path, "/v2" | "/v2/") {
        if !matches!(method, Method::GET | Method::HEAD) {
            return Err(fail(
                "UNSUPPORTED",
                "Method is not supported",
                StatusCode::METHOD_NOT_ALLOWED,
            ));
        }
        return Ok(axum::Json(json!({})).into_response());
    }
    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    if path == "/v2/_catalog" && method == Method::GET {
        let db = store.lock()?;
        let mut statement = db.prepare(
            "SELECT name FROM ecr_repositories WHERE account=?1 AND region=?2 ORDER BY name",
        )?;
        let names = statement
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        return paginated(
            path,
            &query,
            names
                .iter()
                .map(|name| format!("{}/{}/{name}", ctx.account, ctx.region))
                .collect(),
            json!({}),
            "repositories",
        );
    }
    let path = path.strip_prefix("/v2/").ok_or_else(|| {
        fail(
            "NAME_UNKNOWN",
            "Unknown repository path",
            StatusCode::NOT_FOUND,
        )
    })?;
    let (name, operation, reference) =
        if let Some((name, reference)) = path.rsplit_once("/blobs/uploads/") {
            (name, "upload", reference)
        } else if let Some((name, reference)) = path.rsplit_once("/manifests/") {
            (name, "manifest", reference)
        } else if let Some((name, reference)) = path.rsplit_once("/blobs/") {
            (name, "blob", reference)
        } else if let Some(name) = path.strip_suffix("/tags/list") {
            (name, "tags", "")
        } else {
            return Err(fail(
                "NAME_UNKNOWN",
                "Unknown registry operation",
                StatusCode::NOT_FOUND,
            ));
        };
    let repo_name = scope(&ctx, name)?;
    let previous = match repository(&*store.lock()?, &ctx, repo_name) {
        Ok((id, _)) => Some(id),
        Err(error) if error.code == "RepositoryNotFoundException" => None,
        Err(error) => return Err(error),
    };
    if operation == "manifest" && method == Method::PUT {
        let bytes = axum::body::to_bytes(body, 4 * 1024 * 1024)
            .await
            .map_err(|_| invalid("Invalid or oversized image manifest"))?;
        let manifest =
            std::str::from_utf8(&bytes).map_err(|_| invalid("Image manifest must be UTF-8"))?;
        let media = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(';').next().expect("media type"));
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        // Policy changes made while the request body was arriving apply to this write.
        let (repo, document) = templates::on_push(&tx, &ctx, repo_name)?;
        if previous.is_some_and(|id| id != repo) {
            return Err(Error::new(
                "RepositoryNotFoundException",
                "Repository was replaced during the upload",
            ));
        }
        let (digest, _, _unchanged) = images::put(
            &tx,
            repo,
            &document,
            manifest,
            media,
            (!valid_digest(reference)).then_some(reference),
            valid_digest(reference).then_some(reference),
        )?;
        replication::push(&tx, &ctx, repo_name, repo, &digest, (!valid_digest(reference)).then_some(reference))?;
        #[cfg(feature = "eventbridge")]
        if !_unchanged {
            events::image(&tx, &ctx, repo_name, "PUSH", &digest, (!valid_digest(reference)).then_some(reference))?;
        }
        tx.commit()?;
        return response(
            StatusCode::CREATED,
            &[
                ("location", format!("/v2/{name}/manifests/{digest}")),
                ("docker-content-digest", digest),
            ],
            Body::empty(),
        );
    }
    if operation == "upload" && method == Method::POST && reference.is_empty() {
        if previous.is_none() && query.contains_key("digest") {
            return Err(Error::unsupported(
                "ECR create-on-push monolithic upload; initiate a multipart upload first",
            ));
        }
        let (repo, id) = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let (repo, _) = templates::on_push(&tx, &ctx, repo_name)?;
            if let (Some(digest), Some(from)) = (query.get("mount"), query.get("from")) {
                let source = scope(&ctx, from)?;
                if settings::api(&tx, &ctx, "GetAccountSetting", &json!({"name":"BLOB_MOUNTING"}))?["value"] == "ENABLED"
                    && let Ok((source, _)) = repository(&tx, &ctx, source)
                    && blobs::mount(&tx, source, repo, digest)?
                {
                    tx.commit()?;
                    return response(
                        StatusCode::CREATED,
                        &[
                            ("location", format!("/v2/{name}/blobs/{digest}")),
                            ("docker-content-digest", digest.clone()),
                        ],
                        Body::empty(),
                    );
                }
            }
            let id = blobs::initiate(&tx, repo)?;
            tx.commit()?;
            (repo, id)
        };
        return if let Some(digest) = query.get("digest") {
            append(&store, repo, &id, &headers, body).await?;
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            blobs::complete(&tx, repo, &id, digest)?;
            tx.commit()?;
            response(
                StatusCode::CREATED,
                &[
                    ("location", format!("/v2/{name}/blobs/{digest}")),
                    ("docker-content-digest", digest.clone()),
                ],
                Body::empty(),
            )
        } else {
            response(
                StatusCode::ACCEPTED,
                &upload_headers(name, &id, 0),
                Body::empty(),
            )
        };
    }
    if operation == "manifest" && matches!(method, Method::GET | Method::HEAD) {
        let key = if valid_digest(reference) { "imageDigest" } else { "imageTag" };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        pull_through::pull(&tx, &ctx, repo_name, &[json!({(key):reference})])?;
        tx.commit()?;
    }
    let (repo, _) = repository(&*store.lock()?, &ctx, repo_name)?;
    match (operation, method.as_str()) {
        ("upload", "PATCH" | "PUT") if !reference.is_empty() => {
            let size = append(&store, repo, reference, &headers, body).await?;
            if method == Method::PUT {
                let digest = query
                    .get("digest")
                    .ok_or_else(|| invalid("Layer digest is required"))?;
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                blobs::complete(&tx, repo, reference, digest)?;
                tx.commit()?;
                response(
                    StatusCode::CREATED,
                    &[
                        ("location", format!("/v2/{name}/blobs/{digest}")),
                        ("docker-content-digest", digest.clone()),
                    ],
                    Body::empty(),
                )
            } else {
                response(
                    StatusCode::ACCEPTED,
                    &upload_headers(name, reference, size),
                    Body::empty(),
                )
            }
        }
        ("upload", "GET" | "DELETE") if !reference.is_empty() => {
            let db = store.lock()?;
            let size = blobs::size(&db, repo, reference)?;
            if method == Method::DELETE {
                db.execute(
                    "DELETE FROM ecr_uploads WHERE id=?1 AND repository=?2",
                    params![reference, repo],
                )?;
            }
            response(
                StatusCode::NO_CONTENT,
                &upload_headers(name, reference, size),
                Body::empty(),
            )
        }
        ("blob", "GET" | "HEAD") => blob(store, repo, reference.into(), &method, &headers),
        ("manifest", "GET" | "HEAD") => {
            let (digest, media, manifest) = images::read(&*store.lock()?, repo, reference)?;
            if headers.contains_key("accept")
                && !headers.get_all("accept").iter().any(|header| {
                    header.to_str().is_ok_and(|value| {
                        value.split(',').any(|range| {
                            let mut parts = range.split(';');
                            let kind = parts.next().unwrap_or_default().trim();
                            let quality = parts
                                .find_map(|part| part.trim().strip_prefix("q="))
                                .map_or(Some(1.0), |value| value.parse::<f64>().ok());
                            quality.is_some_and(|q| q > 0.0 && q <= 1.0)
                                && (kind == media || kind == "*/*" || kind == "application/*")
                        })
                    })
                })
            {
                return Err(fail(
                    "MANIFEST_UNKNOWN",
                    "Requested manifest media type is unavailable",
                    StatusCode::NOT_ACCEPTABLE,
                ));
            }
            let etag = format!("\"{digest}\"");
            if headers
                .get("if-none-match")
                .is_some_and(|value| value == etag.as_str() || value == "*")
            {
                return response(StatusCode::NOT_MODIFIED, &[("etag", etag)], Body::empty());
            }
            if method == Method::GET {
                settings::record_pull(&*store.lock()?, &ctx, repo, &digest)?;
            }
            let output = [
                ("content-type", media),
                ("docker-content-digest", digest),
                ("etag", etag),
                ("content-length", manifest.len().to_string()),
            ];
            response(
                StatusCode::OK,
                &output,
                if method == Method::HEAD {
                    Body::empty()
                } else {
                    Body::from(manifest)
                },
            )
        }
        ("manifest", "DELETE") => {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let digest = images::resolve(&tx, repo, reference)?;
            images::remove_local(&tx, repo, &digest)?;
            replication::deleted(&tx, repo, &digest, (!valid_digest(reference)).then_some(reference))?;
            #[cfg(feature = "eventbridge")]
            events::image(&tx, &ctx, repo_name, "DELETE", &digest, (!valid_digest(reference)).then_some(reference))?;
            tx.commit()?;
            response(StatusCode::ACCEPTED, &[], Body::empty())
        }
        ("tags", "GET") => {
            let db = store.lock()?;
            let mut statement =
                db.prepare("SELECT tag FROM ecr_image_tags t WHERE repository=?1 AND NOT EXISTS(SELECT 1 FROM ecr_storage s WHERE s.repository=t.repository AND s.digest=t.digest AND s.activated IS NULL) ORDER BY tag")?;
            let tags = statement
                .query_map([repo], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            paginated(uri.path(), &query, tags, json!({"name":name}), "tags")
        }
        _ => Err(fail(
            "UNSUPPORTED",
            "Registry method is not supported",
            StatusCode::METHOD_NOT_ALLOWED,
        )),
    }
}
