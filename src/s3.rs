#[cfg(feature = "discovery")]
mod audit;
mod acl;
mod annotations;
mod storage;
mod rename;
mod append;
mod torrent;
mod select;
mod chunked;
pub mod cloudfront;
pub(crate) mod cloudfront_logs;
pub(crate) mod control;
mod cors;
mod metrics;
mod metadata_tables;
mod analysis;
mod tiering;
mod inventory;
pub use inventory::report::tick as inventory_tick;
mod encryption;
#[cfg(all(feature = "kms", feature = "logs"))]
pub(crate) use encryption::authorize_delivery_encryption;
#[cfg(any(
    feature = "cloudtrail",
    feature = "msk",
    feature = "logs",
    feature = "dynamodb",
    feature = "elasticache",
    all(any(feature = "firehose", feature = "lambda"), feature = "discovery")
))]
pub use encryption::Prepared as PreparedEncryption;
mod lifecycle;
pub use lifecycle::expire;
#[cfg(feature = "discovery")]
mod discovered;
mod multipart;
mod post;
mod notifications;
#[cfg(feature = "discovery")]
pub use discovered::{deliver as deliver_discovered, handle as handle_discovered};
mod object_lock;
mod website;
pub use notifications::deliver;
pub use website::bucket as website_bucket;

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
use md5::{Digest, Md5};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const NS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
const URL_CHARS: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// Open a persistent S3 service as an Axum router.
///
/// `endpoint` is the HTTP(S) origin clients use. Bind the returned router with
/// `axum::serve`, or merge it into an application. No VM or Kafka runtime starts.
/// The database remains exclusively locked until the router and its requests drop.
pub fn router(
    data: impl AsRef<std::path::Path>,
    endpoint: &str,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    let endpoint = url::Url::parse(endpoint)?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host_str().is_none()
        || endpoint.path() != "/"
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err("S3 endpoint must be an HTTP(S) origin".into());
    }
    let store = Store::open(data.as_ref())?;
    Ok(axum::Router::new()
        .fallback(
            |axum::extract::State(state): axum::extract::State<std::sync::Arc<(Store, String)>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                #[cfg(feature = "discovery")]
                if let Some(action) = header(&headers, "x-amz-target").strip_prefix("AwsEmulatedTagging.") {
                    let result = async {
                        let mut ctx = Context::from_request(&headers, &uri, &state.1);
                        ctx.resolve_credentials(&state.0, &headers, &uri)?;
                        let input: Value = serde_json::from_slice(&body)?;
                        if method != Method::POST || input["Service"] != "s3" { return Err(Error::unsupported("S3 catalog request")); }
                        crate::tagging_catalog::handle(&state.0, &ctx, action, &input, None).await
                    }.await;
                    return match result { Ok(value) => axum::Json(value).into_response(), Err(error) => error.json_response() };
                }
                if !is_request(&method, &uri, &headers) {
                    return Error::unsupported("Only S3 is enabled on this router").json_response();
                }
                let context = Context::from_request(&headers, &uri, &state.1);
                handle(&state.0, &context, &method, &uri, &headers, body)
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(128 * 1024 * 1024))
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state(std::sync::Arc::new((
            store,
            endpoint.as_str().trim_end_matches('/').to_owned(),
        ))))
}

pub fn is_request(method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
    if *method == Method::POST && uri.path() == "/WriteGetObjectResponse" { return true; }
    if header(headers, "x-amz-target").starts_with("AwsEmulatedTagging.") { return false; }
    if website::bucket(uri, headers).is_some() {
        return true;
    }
    if header(headers, "authorization").contains("/s3/aws4_request")
        || uri.query().is_some_and(|query| {
            url::form_urlencoded::parse(query.as_bytes()).any(|(key, value)| {
                key == "X-Amz-Credential" && value.split('/').nth(3) == Some("s3")
            })
        })
    {
        return true;
    }
    if uri.path().starts_with("/v1/")
        || uri.path().starts_with("/api/v2/")
        || (uri.path().starts_with("/replication/v1/")
            && (header(headers, "authorization").contains("/kafka/aws4_request")
                || uri.query().is_some_and(|query| {
                    url::form_urlencoded::parse(query.as_bytes()).any(|(key, value)| {
                        key == "X-Amz-Credential" && value.split('/').nth(3) == Some("kafka")
                    })
                })))
        || headers.contains_key("x-amz-target")
        || header(headers, "smithy-protocol") == "rpc-v2-cbor"
    {
        return false;
    }
    if uri.query().is_some_and(|query| {
        url::form_urlencoded::parse(query.as_bytes())
            .any(|(key, _)| matches!(key.as_ref(), "Action" | "Operation"))
    }) {
        return false;
    }
    matches!(
        *method,
        Method::GET | Method::HEAD | Method::PUT | Method::DELETE | Method::OPTIONS
    ) || (method == Method::POST
        && !header(headers, "content-type").starts_with("application/x-www-form-urlencoded"))
}

pub fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    if post::is_request(method, headers) {
        return match post::Upload::parse(ctx, uri, headers, &body) {
            Ok(upload) => {
                let response = handle_prepared(store, &upload.ctx, &Method::PUT, &upload.uri, &upload.headers, upload.body.clone(), None, true);
                upload.finish(response)
            }
            Err(error) => error_response(error),
        };
    }
    handle_prepared(store, ctx, method, uri, headers, body, None, false)
}

fn handle_prepared(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    prepared: Option<&encryption::Prepared>,
    post: bool,
) -> Response {
    let mut ctx = ctx.clone();
    if *method == Method::POST && header(headers,"x-amz-target") == cloudfront_logs::TARGET {
        if let Err(error)=ctx.resolve_credentials(store,headers,uri) {return error.json_response();}
        return cloudfront_logs::handle(store,&ctx,&body);
    }
    if cloudfront::is_request(method,uri) {
        if let Err(error)=ctx.resolve_credentials(store,headers,uri) {return error_response(error);}
        return cloudfront::handle(store,&ctx,&body);
    }
    let website_bucket = website::bucket(uri, headers);
    let result = if let Some(bucket) = website_bucket {
        lifecycle::expire_bucket(store, bucket).and_then(|_| website::dispatch(store, &ctx, bucket, method, uri, headers))
    } else {
        ctx.resolve_credentials(store, headers, uri).and_then(|_| {
            if prepared.is_none() {
                lifecycle::expire_request(store, &ctx, uri, headers)?;
            }
            if header(headers, "content-encoding")
                .split(',')
                .any(|value| value.trim().eq_ignore_ascii_case("aws-chunked"))
            {
                chunked::decode(headers, &body).and_then(|(headers, body)| {
                    dispatch(store, &ctx, method, uri, &headers, &body, prepared, post)
                })
            } else {
                dispatch(store, &ctx, method, uri, headers, &body, prepared, post)
            }
        })
    };
    #[cfg(feature = "discovery")]
    if website_bucket.is_none()
        && !(method == Method::PUT && headers.contains_key("x-aws-emulated-cloudtrail-event-region") && result.as_ref().is_ok_and(|r| r.status().is_success()))
        && let Err(error) = audit::record(store, &ctx, method, uri, headers, result.as_ref().err().or_else(|| result.as_ref().ok()?.extensions().get::<std::sync::Arc<Error>>().map(std::sync::Arc::as_ref))) {
        tracing::error!(%error, "CloudTrail S3 event capture failed");
    }
    let mut response = result.unwrap_or_else(|error| {
        if website_bucket.is_some() {
            website::error_response(error)
        } else {
            error_response(error)
        }
    });
    response.headers_mut().entry("x-amz-request-id").or_insert_with(|| crate::request_metadata::id().parse().expect("request ID"));
    if method == Method::HEAD {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}

pub fn error_response(error: Error) -> Response {
    let id = crate::request_metadata::id();
    let mut response = xml_response(
        error.status,
        "Error",
        &format!(
            "{}{}{}",
            field("Code", &error.code),
            field("Message", &error.message),
            field("RequestId", &id)
        ),
    );
    response.headers_mut().insert("x-amz-request-id", id.parse().expect("request ID"));
    // Preserve the structured failure for audit capture after CORS handling.
    response.extensions_mut().insert(std::sync::Arc::new(error));
    response
}

fn dispatch(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    prepared: Option<&encryption::Prepared>,
    post: bool,
) -> Result<Response, Error> {
    if *method == Method::POST && uri.path() == "/WriteGetObjectResponse" {
        for name in ["x-amz-request-route", "x-amz-request-token"] {
            if header(headers, name).is_empty() {
                return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", &format!("{name} is required")));
            }
        }
        // This API completes a pending Object Lambda GetObject; it never creates an S3 object.
        // Object Lambda invocations are not implemented, so no matching output request exists.
        return Err(s3_error(StatusCode::BAD_REQUEST, "ValidationError", "Invalid token"));
    }
    if control::is_request(uri, headers) {
        return control::dispatch(store, ctx, method, uri, headers, body);
    }
    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let path = decode(uri.path().strip_prefix('/').unwrap_or_default())?;
    let (bucket, key) = bucket_key(ctx, &path, headers)?;
    if !bucket.is_empty()
        && (!(3..=63).contains(&bucket.len())
            || bucket.parse::<std::net::Ipv4Addr>().is_ok()
            || !bucket.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
            || !bucket.as_bytes()[0].is_ascii_alphanumeric()
            || !bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
            || bucket.contains(".."))
    {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidBucketName",
            "The specified bucket is not valid",
        ));
    }
    if !bucket.is_empty() && !key.is_empty() && query.contains_key("select") { return select::handle(store,ctx,bucket,key,method,&query,headers,body,prepared); }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = if bucket.is_empty() {
        if method != Method::GET {
            return Err(Error::unsupported("S3 root operation"));
        }
        let directory = header(headers, "host").starts_with("s3express-control.")
            || header(headers, "authorization").contains("/s3express/aws4_request")
            || query.get("X-Amz-Credential").is_some_and(|v| v.split('/').nth(3) == Some("s3express"))
            || query.contains_key("max-directory-buckets");
        list_buckets(&tx, ctx, &query, directory)?
    } else if method == Method::PUT && key.is_empty() && query.keys().all(|key| auth_query(key)) {
        let existing: Option<String> = tx
            .query_row(
                "SELECT account FROM s3_buckets WHERE name=?1",
                [bucket],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(owner) = existing {
            if owner != ctx.account {
                return Err(s3_error(
                    StatusCode::CONFLICT,
                    "BucketAlreadyExists",
                    "The bucket name is already in use",
                ));
            }
            if ctx.region != "us-east-1" {
                return Err(s3_error(
                    StatusCode::CONFLICT,
                    "BucketAlreadyOwnedByYou",
                    "You already own this bucket",
                ));
            }
        } else {
            let location = if body.is_empty() {
                ctx.region.clone()
            } else {
                let document = xml(body)?;
                text(&document, "LocationConstraint")
                    .unwrap_or(&ctx.region)
                    .to_owned()
            };
            let location = if location == "EU" {
                "eu-west-1"
            } else {
                &location
            };
            let mut configuration = json!({"identity":uuid::Uuid::new_v4().to_string(), "kms_source":encryption::owner(&tx)?});
            if bucket.ends_with("--x-s3") && body.is_empty() {
                return Err(invalid("Directory buckets require a zone and bucket configuration"));
            }
            acl::create(&ctx.account, headers, &mut configuration)?;
            if !body.is_empty() {
                let document = xml(body)?;
                rename::configure(bucket, &document, headers, &mut configuration)?;
                if document.descendants().any(|n| n.has_tag_name("Tags")) {
                    validate_tags(&document, 50)?;
                    configuration["tagging"] = json!(format!(
                        "<Tagging xmlns=\"{NS}\">{}</Tagging>",
                        serialize_tags(&document)
                    ));
                }
            }
            if header(headers, "x-amz-bucket-object-lock-enabled") == "true" {
                configuration["object-lock"] = json!(format!(
                    "<ObjectLockConfiguration xmlns=\"{NS}\"><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"
                ));
                configuration["versioning"] = json!(format!(
                    "<VersioningConfiguration xmlns=\"{NS}\"><Status>Enabled</Status></VersioningConfiguration>"
                ));
            }
            tx.execute("INSERT INTO s3_buckets(name,account,region,created,configuration) VALUES(?1,?2,?3,?4,?5)",params![bucket,ctx.account,location,now(),configuration.to_string()])?;
        }
        response(
            StatusCode::OK,
            &[("location", format!("/{bucket}"))],
            Vec::new(),
        )?
    } else {
        let (region, config) = bucket_configuration(&tx, ctx, bucket, headers)?;
        let before=metrics::before_delete(&tx,method,bucket,key,&query,&config)?;
        let operation = if method == Method::OPTIONS {
            cors::preflight(&config, headers)
        } else if query.contains_key("renameObject") {
            if method != Method::PUT || !body.is_empty() || query.keys().any(|k| k != "renameObject" && !auth_query(k)) {
                Err(invalid("Invalid RenameObject request"))
            } else {
                rename::apply(&tx, bucket, key, &config, headers)
            }
        } else if key.is_empty() {
            bucket_operation(
                &tx, ctx, method, bucket, &region, &query, headers, &config, body,
            )
        } else {
            prepared.map_or(Ok(()), |prepared| prepared.check(&tx)).and_then(|()| {
                object_operation(&tx, method, bucket, key, &query, headers, &config, body, prepared, post)
            })
        };
        let mut response = match operation {
            Ok(response) => response,
            Err(error) => {
                tx.rollback()?;
                let mut response = error_response(error);
                cors::apply(&config, if post { &Method::POST } else { method }, headers, &mut response)?;
                if metrics::enabled(&config) {
                    let metric_tx=db.transaction()?;
                    metrics::record(&metric_tx,ctx,if post {&Method::POST}else{method},bucket,&region,key,&query,&config,body,&response,before.as_deref())?;
                    metric_tx.commit()?;
                }
                return Ok(response);
            }
        };
        cors::apply(&config, if post { &Method::POST } else { method }, headers, &mut response)?;
        metrics::record(&tx,ctx,if post {&Method::POST}else{method},bucket,&region,key,&query,&config,body,&response,before.as_deref())?;
        if method==Method::PUT && !key.is_empty() && response.status().is_success()
            && !header(headers,"x-amz-copy-source").is_empty()
            && query.keys().all(|key|auth_query(key) || matches!(key.as_str(),"uploadId"|"partNumber")) {
            metrics::copied(&tx,ctx,headers)?;
        }
        response
    };
    #[cfg(feature = "discovery")]
    if method == Method::PUT && headers.contains_key("x-aws-emulated-cloudtrail-event-region") {
        audit::record_delivery(&tx, ctx, headers, bucket, key)?;
    }
    tx.commit()?;
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn bucket_operation(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    bucket: &str,
    region: &str,
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    let directory = config.get("directory_zone").is_some();
    if directory && method == Method::GET
        && (query.contains_key("versions") || query.contains_key("start-after")
            || query.contains_key("upload-id-marker")
            || query.get("delimiter").is_some_and(|v| v != "/")
            || query.get("prefix").is_some_and(|v| !v.is_empty() && !v.ends_with('/')))
    {
        return Err(invalid("Unsupported directory bucket listing parameter"));
    }
    if let Some(operation) = query.keys().find(|key| matches!(key.as_str(),
        "metadataConfiguration" | "metadataTable" | "metadataJournalTable" | "metadataInventoryTable" | "metadataAnnotationTable")) {
        return metadata_tables::configuration(db, ctx, method, bucket, region, operation, config, body);
    }
    if query.contains_key("analytics") || query.contains_key("intelligent-tiering") { return analysis::configuration(db,ctx,method,bucket,query,config,body); }
    if query.contains_key("inventory") {return inventory::configuration(db,ctx,method,bucket,query,config,body);}
    if query.contains_key("metrics") {return metrics::configuration(db,method,bucket,query,config,body);}
    if query.contains_key("lifecycle") {
        return lifecycle::configuration(db, method, bucket, headers, config, body);
    }
    if query.contains_key("notification") {
        return notifications::configuration(
            db, ctx, method, bucket, region, headers, config, body,
        );
    }
    if query.contains_key("uploads") && method == Method::GET {
        return multipart::list(db, bucket, query, config);
    }
    if query.keys().any(|key| {
        !auth_query(key)
            && !matches!(
                key.as_str(),
                "location"
                    | "delete"
                    | "versions"
                    | "tagging"
                    | "versioning"
                    | "policy"
                    | "encryption"
                    | "ownershipControls"
                    | "publicAccessBlock"
                    | "acl"
                    | "logging"
                    | "lifecycle"
                    | "replication"
                    | "website"
                    | "cors"
                    | "notification"
                    | "accelerate"
                    | "requestPayment"
                    | "object-lock"
                    | "policyStatus"
                    | "prefix"
                    | "delimiter"
                    | "list-type"
                    | "max-keys"
                    | "marker"
                    | "start-after"
                    | "continuation-token"
                    | "encoding-type"
                    | "key-marker"
                    | "version-id-marker"
            )
    }) {
        return Err(Error::unsupported("S3 bucket subresource"));
    }
    if method == Method::HEAD {
        let mut result = vec![("x-amz-bucket-region", region.to_owned())];
        if let Some(zone) = config["directory_zone"].as_str() {
            result.extend([
                ("x-amz-bucket-location-name", zone.to_owned()),
                ("x-amz-bucket-location-type", "AvailabilityZone".into()),
                ("x-amz-bucket-arn", directory_arn(ctx, region, bucket)),
            ]);
        }
        return response(StatusCode::OK, &result, Vec::new());
    }
    if query.contains_key("location") && method == Method::GET {
        return Ok(xml_response(
            StatusCode::OK,
            "LocationConstraint",
            &escape(if region == "us-east-1" { "" } else { region }),
        ));
    }
    if query.contains_key("delete") && method == Method::POST {
        let document = xml(body)?;
        let quiet = text(&document, "Quiet") == Some("true");
        let mut result = String::new();
        let entries = document
            .descendants()
            .filter(|n| n.has_tag_name("Object"))
            .collect::<Vec<_>>();
        if entries.is_empty() || entries.len() > 1000 {
            return Err(invalid("DeleteObjects requires 1 to 1000 objects"));
        }
        let bypass = object_lock::bypass(headers)?;
        for entry in entries {
            let key = child_text(entry, "Key").ok_or_else(|| invalid("Missing object key"))?;
            let version = child_text(entry, "VersionId");
            let predicate = |name: &str| entry.children().find(|n| n.has_tag_name(name))
                .map(|n| n.text().unwrap_or_default());
            let etag = predicate("ETag");
            let size = predicate("Size");
            let modified = predicate("LastModifiedTime");
            let check = if etag.is_some() || size.is_some() || modified.is_some() {
                let existing = load_object(db, bucket, key, None, false, None)?;
                if etag.is_some() && existing.is_none() {
                    Err(s3_error(StatusCode::NOT_FOUND, "NoSuchKey", "The object does not exist"))
                } else {
                    delete_conditions(existing.as_ref().filter(|o| !o.deleted), directory, etag, size, modified)
                }
            } else {
                Ok(())
            };
            let (id, marker) = match check.and_then(|()| {
                delete_object(db, bucket, key, version, config, bypass, false)
            }) {
                Ok(result) => result,
                Err(error) if matches!(error.code.as_str(), "AccessDenied" | "PreconditionFailed" | "NoSuchKey") => {
                    result.push_str(&format!(
                        "<Error>{}{}{}{}</Error>",
                        field("Key", key),
                        version.map(|v| field("VersionId", v)).unwrap_or_default(),
                        field("Code", &error.code),
                        field("Message", &error.message)
                    ));
                    continue;
                }
                Err(error) => return Err(error),
            };
            if !quiet {
                result.push_str(&format!(
                    "<Deleted>{}{}{}{}</Deleted>",
                    field("Key", key),
                    version.map(|v| field("VersionId", v)).unwrap_or_default(),
                    if marker {
                        field("DeleteMarker", "true")
                    } else {
                        String::new()
                    },
                    if marker {
                        field("DeleteMarkerVersionId", &id)
                    } else {
                        String::new()
                    }
                ));
            }
        }
        return Ok(xml_response(StatusCode::OK, "DeleteResult", &result));
    }
    if query.contains_key("versions") && method == Method::GET {
        return list_versions(db, bucket, query, headers);
    }
    let operation = [
        "tagging",
        "versioning",
        "policy",
        "encryption",
        "ownershipControls",
        "publicAccessBlock",
        "acl",
        "logging",
        "lifecycle",
        "replication",
        "website",
        "cors",
        "notification",
        "accelerate",
        "requestPayment",
        "object-lock",
        "policyStatus",
    ]
    .into_iter()
    .find(|name| query.contains_key(*name));
    if let Some(operation) = operation {
        if operation == "acl" {
            if method == Method::GET {
                return acl::get(&ctx.account, config);
            }
            if method != Method::PUT {
                return Err(Error::unsupported("S3 bucket ACL method"));
            }
            let mut changed = config.clone();
            changed["acl"] = json!(acl::put(&ctx.account, config, headers, body)?);
            db.execute("UPDATE s3_buckets SET configuration=?2 WHERE name=?1", params![bucket, changed.to_string()])?;
            return response(StatusCode::OK, &[], Vec::new());
        }
        if method == Method::GET {
            if let Some(saved) = config[operation].as_str() {
                return response(
                    StatusCode::OK,
                    &[(
                        "content-type",
                        if operation == "policy" {
                            "application/json"
                        } else {
                            "application/xml"
                        }
                        .into(),
                    )],
                    saved.as_bytes().to_vec(),
                );
            }
            let default = match operation {
                "versioning" => Some(("VersioningConfiguration", "")),
                "logging" => Some(("BucketLoggingStatus", "")),
                "notification" => Some(("NotificationConfiguration", "")),
                "accelerate" => Some(("AccelerateConfiguration", "")),
                "requestPayment" => {
                    Some(("RequestPaymentConfiguration", "<Payer>BucketOwner</Payer>"))
                }
                "encryption" => Some((
                    "ServerSideEncryptionConfiguration",
                    "<Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule>",
                )),
                _ => None,
            };
            if let Some((root, content)) = default {
                return Ok(xml_response(StatusCode::OK, root, content));
            }
            let code = match operation {
                "tagging" => "NoSuchTagSet",
                "policy" | "policyStatus" => "NoSuchBucketPolicy",
                "ownershipControls" => "OwnershipControlsNotFoundError",
                "publicAccessBlock" => "NoSuchPublicAccessBlockConfiguration",
                "lifecycle" => "NoSuchLifecycleConfiguration",
                "replication" => "ReplicationConfigurationNotFoundError",
                "website" => "NoSuchWebsiteConfiguration",
                "cors" => "NoSuchCORSConfiguration",
                "object-lock" => "ObjectLockConfigurationNotFoundError",
                _ => "NoSuchConfiguration",
            };
            return Err(s3_error(
                StatusCode::NOT_FOUND,
                code,
                "The requested bucket configuration does not exist",
            ));
        }
        let mut config = config.clone();
        if method == Method::DELETE {
            if !matches!(
                operation,
                "policy"
                    | "tagging"
                    | "encryption"
                    | "ownershipControls"
                    | "publicAccessBlock"
                    | "cors"
                    | "lifecycle"
                    | "replication"
                    | "website"
            ) {
                return Err(Error::unsupported("S3 configuration deletion"));
            }
            config
                .as_object_mut()
                .expect("bucket configuration")
                .remove(operation);
        } else if method == Method::PUT {
            if operation == "policy" {
                let _: Value = serde_json::from_slice(body).map_err(|_| {
                    s3_error(
                        StatusCode::BAD_REQUEST,
                        "MalformedPolicy",
                        "Invalid policy JSON",
                    )
                })?;
            } else {
                let document = xml(body)?;
                match operation {
                    "object-lock" | "versioning" if config.get("directory_zone").is_some() => {
                        return Err(invalid("Directory buckets do not support versioning or object lock"));
                    }
                    "object-lock" => object_lock::configuration(&config, body)?,
                    "versioning" => {
                        object_lock::prevent_suspension(&config, text(&document, "Status"))?;
                        if !matches!(text(&document, "Status"), Some("Enabled" | "Suspended")) {
                            return Err(invalid("Versioning status must be Enabled or Suspended"));
                        }
                        match text(&document, "MfaDelete").or_else(|| text(&document, "MFADelete"))
                        {
                            None | Some("Disabled") => {}
                            Some("Enabled") => return Err(Error::unsupported("S3 MFA delete")),
                            _ => return Err(invalid("MFA delete must be Enabled or Disabled")),
                        }
                    }
                    "tagging" => validate_tags(&document, 50)?,
                    "cors" => cors::validate(body)?,
                    "website" => website::validate(body)?,
                    "encryption" => {
                        if document.descendants().any(|n| {
                            n.has_tag_name("SSEAlgorithm")
                                && !matches!(n.text(), Some("AES256" | "aws:kms"))
                        }) {
                            return Err(Error::unsupported("S3 encryption algorithm"));
                        }
                    }
                    "ownershipControls" => acl::ownership(&ctx.account, &config, body)?,
                    "publicAccessBlock" => {}
                    _ => return Err(Error::unsupported(&format!("S3 {operation} configuration"))),
                }
            }
            config[operation] = json!(
                std::str::from_utf8(body).map_err(|_| invalid("Invalid UTF-8 configuration"))?
            );
        } else {
            return Err(Error::unsupported("S3 bucket configuration method"));
        }
        db.execute(
            "UPDATE s3_buckets SET configuration=?2 WHERE name=?1",
            params![bucket, config.to_string()],
        )?;
        return response(
            if method == Method::DELETE {
                StatusCode::NO_CONTENT
            } else {
                StatusCode::OK
            },
            &[],
            Vec::new(),
        );
    }
    if method == Method::GET {
        if directory && !query.get("list-type").is_some_and(|value| value == "2") {
            return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Directory buckets require ListObjectsV2"));
        }
        return list_objects(db, bucket, query, headers, directory);
    }
    if method == Method::DELETE {
        if query.keys().any(|key| !auth_query(key)) {
            return Err(Error::unsupported("S3 bucket deletion with a subresource"));
        }
        let occupied: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM s3_objects WHERE bucket=?1)
             OR (?2 AND EXISTS(SELECT 1 FROM s3_uploads WHERE bucket=?1))",
            params![bucket, directory], |r| r.get(0),
        )?;
        if occupied {
            return Err(s3_error(
                StatusCode::CONFLICT,
                "BucketNotEmpty",
                "The bucket is not empty",
            ));
        }
        db.execute("DELETE FROM s3_buckets WHERE name=?1", [bucket])?;
        return response(StatusCode::NO_CONTENT, &[], Vec::new());
    }
    Err(Error::unsupported("S3 bucket operation"))
}

struct Object {
    version: String,
    deleted: bool,
    body: Vec<u8>,
    size: usize,
    modified: i64,
    etag: String,
    headers: BTreeMap<String, String>,
    tags: String,
    restored_until: Option<i64>,
    access_tier: Option<String>,
}

fn load_object(
    db: &Connection,
    bucket: &str,
    key: &str,
    version: Option<&str>,
    data: bool,
    prepared: Option<&encryption::Prepared>,
) -> Result<Option<Object>, Error> {
    let row = db.query_row("SELECT version,deleted,CASE WHEN ?4 THEN body ELSE x'' END,COALESCE(size,length(body)),modified,etag,headers,tags,restored_until,access_tier FROM s3_objects WHERE bucket=?1 AND key=?2 AND (?3 IS NULL OR version=?3) ORDER BY id DESC LIMIT 1",params![bucket,key,version,data],|r|Ok((r.get::<_,String>(0)?,r.get::<_,bool>(1)?,r.get::<_,Vec<u8>>(2)?,r.get::<_,i64>(3)? as usize,r.get::<_,i64>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,String>(7)?,r.get::<_,Option<i64>>(8)?,r.get::<_,Option<String>>(9)?))).optional()?;
    row.map(
        |(version, deleted, body, size, modified, etag, headers, tags, restored_until, access_tier)| {
            let headers = serde_json::from_str(&headers)?;
            let body = if data && !deleted {
                storage::readable(&headers, restored_until, access_tier.as_deref())?;
                encryption::decode(db, bucket, key, &headers, body, prepared)?
            } else {
                body
            };
            Ok(Object {
                version,
                deleted,
                body,
                size,
                modified,
                etag,
                headers,
                tags,
                restored_until,
                access_tier,
            })
        },
    )
    .transpose()
}

pub(crate) fn destination_bucket(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
) -> Result<Value, Error> {
    let (owner, config) = delivery_bucket(db, ctx, bucket)?;
    if owner != ctx.account {
        return Err(s3_error(StatusCode::FORBIDDEN, "AccessDenied",
            "The destination bucket must belong to the caller account and region"));
    }
    Ok(config)
}

pub(crate) fn delivery_bucket(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
) -> Result<(String, Value), Error> {
    let (owner, region, configuration): (String, String, String) = db
        .query_row(
            "SELECT account,region,configuration FROM s3_buckets WHERE name=?1",
            [bucket],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "The destination bucket does not exist",
            )
        })?;
    if region != ctx.region {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "The destination bucket must belong to the caller account and region",
        ));
    }
    Ok((owner, serde_json::from_str(&configuration)?))
}

// Reuse ordinary PUT behavior within the caller's checkpoint transaction.
#[cfg(feature = "lambda")]
pub(crate) fn put_lambda_failure(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    body: &[u8],
    prepared: Option<&encryption::Prepared>,
) -> Result<(), Error> {
    let config = destination_bucket(db, ctx, bucket)?;
    if let Some(prepared) = prepared {
        prepared.check(db)?;
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        axum::http::HeaderValue::from_static("application/json"),
    );
    object_operation(
        db,
        &Method::PUT,
        bucket,
        key,
        &BTreeMap::new(),
        &headers,
        &config,
        body,
        prepared,
        false,
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn put_delivery_object(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    body: &[u8],
    encoding: Option<&str>,
    kms: Option<&str>,
    prepared: Option<&encryption::Prepared>,
) -> Result<(), Error> {
    let headers = delivery_headers(encoding, kms)?;
    put_delivery_object_with_headers(db,ctx,bucket,key,body,&headers,prepared)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn put_delivery_object_with_headers(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    body: &[u8],
    headers: &HeaderMap,
    prepared: Option<&encryption::Prepared>,
) -> Result<(), Error> {
    let config = destination_bucket(db, ctx, bucket)?;
    if let Some(prepared) = prepared {
        prepared.check(db)?;
    }
    let response=object_operation(
        db,
        &Method::PUT,
        bucket,
        key,
        &BTreeMap::new(),
        headers,
        &config,
        body,
        prepared,
        false,
    )?;
    metrics::record(db,ctx,&Method::PUT,bucket,&ctx.region,key,&BTreeMap::new(),&config,body,&response,None)?;
    Ok(())
}

pub(crate) fn delivery_headers(encoding: Option<&str>, kms: Option<&str>) -> Result<HeaderMap, Error> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        "application/octet-stream".parse().expect("content type"),
    );
    headers.insert(
        "x-amz-checksum-algorithm",
        "CRC32".parse().expect("algorithm"),
    );
    if let Some(encoding) = encoding {
        headers.insert(
            "content-encoding",
            encoding
                .parse()
                .map_err(|_| Error::internal("Invalid compression header"))?,
        );
    }
    if let Some(kms) = kms {
        headers.insert(
            "x-amz-server-side-encryption",
            "aws:kms".parse().expect("algorithm"),
        );
        headers.insert(
            "x-amz-server-side-encryption-aws-kms-key-id",
            kms.parse()
                .map_err(|_| Error::internal("Invalid KMS header"))?,
        );
    }
    Ok(headers)
}

/// Prepare encryption for a local S3 delivery before starting its checkpoint transaction.
#[cfg(all(
    any(feature = "cloudtrail", feature = "firehose", feature = "lambda", feature = "msk", feature = "logs", feature = "dynamodb", feature = "elasticache"),
    feature = "discovery"
))]
pub async fn prepare_delivery_object(
    store: &Store,
    services: &crate::discovery::Discovery,
    ctx: &Context,
    bucket: &str,
    key: &str,
    encoding: Option<&str>,
    kms: Option<&str>,
) -> Result<PreparedEncryption, Error> {
    destination_bucket(&*store.lock()?, ctx, bucket)?;
    let headers = delivery_headers(encoding, kms)?;
    let mut uri = url::Url::parse("http://localhost/").expect("local origin");
    uri.path_segments_mut()
        .expect("HTTP URL")
        .clear()
        .push(bucket)
        .push(key);
    let uri: Uri = uri
        .as_str()
        .parse()
        .map_err(|_| invalid("Invalid S3 destination"))?;
    // Background delivery has no listener address. This origin is used only
    // to parse the path-style S3 request; no HTTP request is made to S3.
    let mut ctx = ctx.clone();
    ctx.endpoint = "http://localhost".into();
    encryption::prepare(store, services, &ctx, &Method::PUT, &uri, &headers, &[]).await
}

/// Write native MSK broker output in the caller's log-checkpoint transaction.
#[cfg(feature = "msk")]
pub fn put_msk_logs(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    body: &[u8],
) -> Result<(), Error> {
    put_msk_logs_prepared(db, ctx, bucket, key, body, None)
}

/// Write broker output with previously prepared encryption in the caller's transaction.
#[cfg(feature = "msk")]
pub fn put_msk_logs_prepared(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    body: &[u8],
    prepared: Option<&PreparedEncryption>,
) -> Result<(), Error> {
    use std::io::Write;
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(body)
        .map_err(|error| Error::internal(error.to_string()))?;
    let compressed = gzip
        .finish()
        .map_err(|error| Error::internal(error.to_string()))?;
    put_delivery_object(
        db, ctx, bucket, key, &compressed, Some("gzip"), None, prepared,
    )
}

#[cfg(feature = "elasticache")]
pub(crate) fn source_headers(
    db: &Connection,
    bucket: &str,
    key: &str,
) -> Result<BTreeMap<String, String>, Error> {
    load_object(db, bucket, key, None, false, None)?
        .map(|object| object.headers)
        .ok_or_else(|| Error::internal("Source object disappeared during read"))
}

// Service consumers reuse the native reader so versions, storage classes and
// KMS decryption remain consistent with ordinary S3 reads.
#[cfg(any(feature = "lambda", feature = "stepfunctions", feature = "dynamodb", feature = "ses", feature = "rds", feature = "elasticache"))]
pub(crate) fn source_object(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    version: Option<&str>,
    maximum: usize,
) -> Result<Vec<u8>, Error> {
    let (owner, region): (String, String) = db
        .query_row(
            "SELECT account,region FROM s3_buckets WHERE name=?1",
            [bucket],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "The specified bucket does not exist",
            )
        })?;
    if owner != ctx.account {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "The bucket belongs to a different local account",
        ));
    }
    if region != ctx.region {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "The source bucket must be in the caller's region",
        ));
    }
    source_bytes(db, bucket, key, version, maximum, None)
}

#[cfg(any(feature = "lambda", feature = "stepfunctions", feature = "dynamodb", feature = "ses", feature = "rds", feature = "elasticache"))]
fn source_bytes(db: &Connection, bucket: &str, key: &str, version: Option<&str>, maximum: usize,
    prepared: Option<&encryption::Prepared>) -> Result<Vec<u8>, Error> {
    let object = load_object(db, bucket, key, version, maximum == usize::MAX, prepared)?
        .filter(|object| !object.deleted)
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                if version.is_some() {
                    "NoSuchVersion"
                } else {
                    "NoSuchKey"
                },
                "The source object does not exist or is a delete marker",
            )
        })?;
    if maximum == usize::MAX { tiering::access(db,bucket,key,&object)?; return Ok(object.body); }
    if object.size > maximum {
        return Err(s3_error(StatusCode::BAD_REQUEST, "EntityTooLarge", "The source object exceeds the local reader limit"));
    }
    let loaded = load_object(db,bucket,key,Some(&object.version),true,prepared)?
        .ok_or_else(|| Error::internal("Source object disappeared during read"))?;
    tiering::access(db,bucket,key,&loaded)?;
    Ok(loaded.body)
}

#[cfg(all(feature = "lambda", feature = "discovery"))]
pub(crate) async fn source_object_discovered(
    store: &Store,
    ctx: &Context,
    bucket: &str,
    key: &str,
    version: Option<&str>,
    maximum: usize,
    services: &crate::discovery::Discovery,
) -> Result<Vec<u8>, Error> {
    let mut uri = url::Url::parse("http://localhost/").expect("local origin");
    uri.path_segments_mut()
        .expect("HTTP URL")
        .clear()
        .push(bucket)
        .push(key);
    if let Some(version) = version {
        uri.query_pairs_mut().append_pair("versionId", version);
    }
    let uri: Uri = uri
        .as_str()
        .parse()
        .map_err(|_| invalid("Invalid object source"))?;
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-expected-bucket-owner",
        ctx.account
            .parse()
            .map_err(|_| invalid("Invalid source account"))?,
    );
    headers.insert(
        "x-aws-emulated-source-region",
        ctx.region
            .parse()
            .map_err(|_| invalid("Invalid source region"))?,
    );
    let prepared =
        encryption::prepare(store, services, ctx, &Method::GET, &uri, &headers, &[]).await?;
    let db = store.lock()?;
    prepared.check(&db)?;
    destination_bucket(&db, ctx, bucket)?;
    source_bytes(&db,bucket,key,version,maximum,Some(&prepared))
}

#[allow(clippy::too_many_arguments)]
fn object_operation(
    db: &Connection,
    method: &Method,
    bucket: &str,
    key: &str,
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
    config: &Value,
    body: &[u8],
    prepared: Option<&encryption::Prepared>,
    post: bool,
) -> Result<Response, Error> {
    if key.len() > 1024 {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "KeyTooLongError",
            "The object key is too long",
        ));
    }
    let append = headers.contains_key("x-amz-write-offset-bytes");
    if append && (config.get("directory_zone").is_none() || method != Method::PUT || post
        || headers.contains_key("x-amz-copy-source") || query.keys().any(|key| !auth_query(key)))
    {
        return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Write offsets require a directory bucket PutObject"));
    }
    if query.keys().any(|key| {
        !matches!(
            key.as_str(),
            "versionId"
                | "acl"
                | "restore"
                | "tagging"
                | "annotation"
                | "annotationName"
                | "annotation-prefix"
                | "max-annotation-results"
                | "continuation-token"
                | "attributes"
                | "torrent"
                | "select"
                | "select-type"
                | "retention"
                | "legal-hold"
                | "uploads"
                | "uploadId"
                | "partNumber"
                | "part-number-marker"
                | "max-parts"
                | "x-id"
                | "AWSAccessKeyId"
                | "Signature"
                | "Expires"
        ) && !auth_query(key)
            && !key.starts_with("response-")
    }) {
        return Err(Error::unsupported("S3 object subresource"));
    }
    if query.contains_key("torrent") {
        if method != Method::GET {
            return Err(s3_error(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "Object torrents require GET"));
        }
        if headers.contains_key("range") || query.keys().any(|key| !matches!(key.as_str(), "torrent" | "x-id") && !auth_query(key)) {
            return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Torrent requests cannot select versions, ranges, or other subresources"));
        }
    }
    if query.contains_key("annotation") {return annotations::handle(db,method,bucket,key,config,query,headers,body,prepared);}
    if query.contains_key("restore") {
        return storage::restore(db, method, bucket, key, config, query, body);
    }
    if query.contains_key("acl") {
        return acl::object(db, method, bucket, key, query, headers, config, body);
    }
    if query.contains_key("retention") || query.contains_key("legal-hold") {
        return object_lock::object(db, method, bucket, key, query, headers, config, body);
    }
    let version = query.get("versionId").map(String::as_str);
    if query.contains_key("uploads") || query.contains_key("uploadId") {
        return multipart::object(db, method, bucket, key, query, headers, config, body, prepared);
    }
    if query.contains_key("part-number-marker") || query.contains_key("max-parts") {
        return Err(Error::unsupported("S3 object part query"));
    }
    let requested_part = query
        .get("partNumber")
        .map(|value| {
            if !matches!(*method, Method::GET | Method::HEAD)
                || query.contains_key("tagging")
                || query.contains_key("attributes")
            {
                return Err(invalid("partNumber requires an object GET or HEAD"));
            }
            if headers.contains_key("range") {
                return Err(invalid("Range and partNumber cannot be requested together"));
            }
            value
                .parse::<i32>()
                .ok()
                .filter(|number| (1..=10000).contains(number))
                .ok_or_else(|| invalid("partNumber must be between 1 and 10000"))
        })
        .transpose()?;
    if method == Method::DELETE && !query.contains_key("tagging") {
        let existing = load_object(db, bucket, key, None, false, None)?;
        if headers.contains_key("if-match") && existing.is_none() {
            return Err(s3_error(StatusCode::NOT_FOUND, "NoSuchKey", "The object does not exist"));
        }
        let current = existing.as_ref().filter(|o| !o.deleted);
        conditions(headers, current, false)?;
        delete_conditions(
            current, config.get("directory_zone").is_some(), None,
            headers.get("x-amz-if-match-size").map(|v| v.to_str().unwrap_or_default()),
            headers.get("x-amz-if-match-last-modified-time").map(|v| v.to_str().unwrap_or_default()),
        )?;
        let (id, marker) = delete_object(
            db,
            bucket,
            key,
            version,
            config,
            object_lock::bypass(headers)?,
            false,
        )?;
        let mut result = vec![];
        if version.is_some() || config.get("versioning").is_some() {
            result.push(("x-amz-version-id", id));
        }
        if marker {
            result.push(("x-amz-delete-marker", "true".into()));
        }
        return response(StatusCode::NO_CONTENT, &result, Vec::new());
    }
    if method == Method::PUT && !query.contains_key("tagging") {
        if version.is_some() {
            return Err(invalid("A new object cannot specify versionId"));
        }
        let existing = load_object(db, bucket, key, None, false, None)?;
        conditions(headers, existing.as_ref().filter(|o| !o.deleted), false)?;
        if append {
            let offset = header(headers, "x-amz-write-offset-bytes").parse::<usize>()
                .map_err(|_| invalid("Invalid write offset"))?;
            if offset != existing.as_ref().map_or(0, |object| object.size) {
                return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidWriteOffset", "Write offset must equal the current object size"));
            }
        }
        let acl = acl::upload(db, bucket, config, headers)?;
        let mut stored_headers = metadata(db, bucket, headers, config, prepared)?;
        let mut tags = tag_header(header(headers, "x-amz-tagging"))?;
        let copy = !header(headers, "x-amz-copy-source").is_empty();
        let source = copy.then(|| copy_source(db, bucket, headers, true, prepared)).transpose()?;
        let copied_annotations=source.as_ref().map(|source|annotations::snapshot(db,headers,bucket,key,source)).transpose()?.flatten();
        let data = if let Some(source) = &source {
            if !stored_headers.contains_key(storage::HEADER) {
                if let Some(class) = source.headers.get(storage::HEADER) { stored_headers.insert(storage::HEADER.into(), class.clone()); }
            }
            if header(headers, "x-amz-metadata-directive") != "REPLACE" {
                stored_headers.retain(|name, _| {
                    name.starts_with("x-amz-server-side-encryption")
                        || name == "x-amz-website-redirect-location"
                        || name.starts_with("x-amz-object-lock-")
                        || name == storage::HEADER
                });
                stored_headers.extend(
                    source
                        .headers
                        .iter()
                        .filter(|(name, _)| {
                            !name.starts_with("x-amz-server-side-encryption")
                                && name.as_str() != "x-amz-website-redirect-location"
                                && !name.starts_with("x-amz-object-lock-")
                                && name.as_str() != storage::HEADER
                        })
                        .map(|(name, value)| (name.clone(), value.clone())),
                );
            }
            match header(headers, "x-amz-tagging-directive") {
                "" | "COPY" => tags = source.tags.clone(),
                "REPLACE" => {}
                _ => return Err(invalid("Invalid tagging directive")),
            }
            source.body.as_slice()
        } else {
            body
        };
        let algorithm = if !header(headers, "x-amz-checksum-algorithm").is_empty() {
            header(headers, "x-amz-checksum-algorithm")
        } else {
            header(headers, "x-amz-sdk-checksum-algorithm")
        };
        for name in ["sha256", "sha1", "crc32", "crc32c", "crc64nvme"] {
            let key = format!("x-amz-checksum-{name}");
            if let Some(checksum) = headers.get(&key) {
                let actual = digest(name, data)?;
                if checksum.to_str().unwrap_or_default() != actual {
                    return Err(s3_error(
                        StatusCode::BAD_REQUEST,
                        "BadDigest",
                        "The supplied checksum does not match the object",
                    ));
                }
                stored_headers.insert(key, actual);
                stored_headers.insert("x-amz-checksum-type".into(), "FULL_OBJECT".into());
            }
        }
        if !algorithm.is_empty() {
            stored_headers.insert(
                format!("x-amz-checksum-{}", algorithm.to_ascii_lowercase()),
                digest(&algorithm.to_ascii_lowercase(), data)?,
            );
            stored_headers.insert("x-amz-checksum-type".into(), "FULL_OBJECT".into());
        }
        if copy {
            let algorithms = stored_headers
                .keys()
                .filter_map(|key| key.strip_prefix("x-amz-checksum-"))
                .filter(|name| *name != "type")
                .map(str::to_owned)
                .collect::<Vec<_>>();
            for algorithm in algorithms {
                stored_headers.insert(
                    format!("x-amz-checksum-{algorithm}"),
                    digest(&algorithm, data)?,
                );
            }
            if stored_headers.contains_key("x-amz-checksum-type") {
                stored_headers.insert("x-amz-checksum-type".into(), "FULL_OBJECT".into());
            }
        }
        if !header(headers, "content-md5").is_empty()
            && header(headers, "content-md5") != STANDARD.encode(Md5::digest(data))
        {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "BadDigest",
                "Content-MD5 does not match the object",
            ));
        }
        let modified = now();
        let (etag, version, size) = if append && let Some(object) = existing {
            let size = object.size + data.len();
            let etag = append::write(db, bucket, key, object, data, &mut stored_headers, modified)?;
            (etag, "null".to_owned(), size)
        } else {
            if append && !stored_headers.contains_key("x-amz-checksum-type") {
                stored_headers.insert("x-amz-checksum-crc64nvme".into(), digest("crc64nvme", data)?);
                stored_headers.insert("x-amz-checksum-type".into(), "FULL_OBJECT".into());
            }
            let etag = format!("\"{:x}\"", Md5::digest(data));
            object_lock::defaults(config, &mut stored_headers, modified)?;
            let version = write_object(
                db, bucket, key, config, data, &etag, &stored_headers, &tags, Some(&acl), modified, prepared,
            )?;
            if append {
                append::first_part(db, &stored_headers, data.len())?;
            }
            annotations::copy(db,bucket,key,&version,copied_annotations.as_ref(),&stored_headers,prepared)?;
            (etag, version, data.len())
        };
        notifications::emit(
            db,
            bucket,
            key,
            config,
            if copy {
                notifications::Event::Copy(copied_annotations.is_some())
            } else if post {
                notifications::Event::Standard("ObjectCreated:Post")
            } else {
                notifications::Event::Standard("ObjectCreated:Put")
            },
            &version,
            Some((size, &etag)),
        )?;
        let mut result = vec![("etag", etag.clone())];
        if append {
            result.push(("x-amz-object-size", size.to_string()));
        }
        if let Some(expiration) = lifecycle::header(config, key, size, &tags, modified)? {
            result.push(("x-amz-expiration", expiration));
        }
        result.extend(
            stored_headers
                .iter()
                .filter(|(name, _)| name.starts_with("x-amz-server-side-encryption"))
                .map(|(name, value)| (name.as_str(), value.clone())),
        );
        if config.get("versioning").is_some() {
            result.push(("x-amz-version-id", version));
        }
        if copy {
            let source = source.as_ref().expect("copy source");
            if source.version != "null" {
                result.push(("x-amz-copy-source-version-id", source.version.clone()));
            }
            let mut content = format!(
                "{}{}",
                field("ETag", &etag),
                field("LastModified", &timestamp(modified))
            );
            for (key, value) in &stored_headers {
                if let Some(name) = checksum_field(key) {
                    content.push_str(&field(name, value));
                }
            }
            let mut response = xml_response(StatusCode::OK, "CopyObjectResult", &content);
            for (key, value) in result {
                response.headers_mut().insert(
                    axum::http::HeaderName::from_bytes(key.as_bytes())
                        .map_err(|_| invalid("Invalid header"))?,
                    value.parse().map_err(|_| invalid("Invalid header"))?,
                );
            }
            return Ok(response);
        }
        for (key, value) in &stored_headers {
            if key.starts_with("x-amz-checksum-") {
                result.push((key.as_str(), value.clone()));
            }
        }
        return response(StatusCode::OK, &result, Vec::new());
    }
    let read_data = method == Method::GET
        && !query.contains_key("tagging")
        && !query.contains_key("attributes")
        && !query.contains_key("torrent");
    let ranged = requested_part.is_some() || !header(headers, "range").is_empty();
    let mut object =
        load_object(db, bucket, key, version, read_data && !ranged, prepared)?.ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                if version.is_some() {
                    "NoSuchVersion"
                } else {
                    "NoSuchKey"
                },
                "The specified object does not exist",
            )
        })?;
    let encrypted = object
        .headers
        .get("x-amz-server-side-encryption")
        .is_some_and(|algorithm| algorithm == "aws:kms");
    if read_data && !object.deleted { storage::readable(&object.headers, object.restored_until, object.access_tier.as_deref())?; }
    if read_data && ranged && encrypted && !object.deleted {
        // Authenticated encryption needs the complete ciphertext, even for a range.
        // Preserve KMS validation before serving any part of the object.
        let body = db.query_row(
            "SELECT body FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",
            params![bucket, key, object.version],
            |r| r.get::<_, Vec<u8>>(0),
        )?;
        object.body = encryption::decode(db, bucket, key, &object.headers, body, prepared)?;
    }
    if object.deleted {
        let status = if version.is_some() {
            StatusCode::METHOD_NOT_ALLOWED
        } else {
            StatusCode::NOT_FOUND
        };
        let mut response = error_response(s3_error(status, "NoSuchKey", "The requested version is a delete marker"));
        response
            .headers_mut()
            .insert("x-amz-delete-marker", "true".parse().expect("header"));
        response.headers_mut().insert(
            "x-amz-version-id",
            object
                .version
                .parse()
                .map_err(|_| invalid("Invalid version"))?,
        );
        return Ok(response);
    }
    if query.contains_key("torrent") {
        return torrent::get(db, bucket, key, &object, headers, prepared);
    }
    if query.contains_key("tagging") {
        if config.get("directory_zone").is_some() {
            return Err(Error::unsupported("Directory bucket object tagging"));
        }
        let mut result = if method == Method::GET {
            xml_response(StatusCode::OK, "Tagging", &object.tags)
        } else {
            let (tags, event, status) = if method == Method::DELETE {
                ("<TagSet/>".into(), "ObjectTagging:Delete", StatusCode::NO_CONTENT)
            } else if method == Method::PUT {
                let document = xml(body)?;
                validate_object_tags(&document)?;
                (serialize_tags(&document), "ObjectTagging:Put", StatusCode::OK)
            } else {
                return Err(Error::unsupported("S3 object tagging method"));
            };
            db.execute(
                "UPDATE s3_objects SET tags=?4 WHERE bucket=?1 AND key=?2 AND version=?3",
                params![bucket, key, object.version, tags],
            )?;
            notifications::emit(db, bucket, key, config, notifications::Event::Standard(event), &object.version,
                Some((object.size, &object.etag)))?;
            response(status, &[], Vec::new())?
        };
        if config.get("versioning").is_some() || version.is_some() {
            result.headers_mut().insert("x-amz-version-id",
                object.version.parse().map_err(|_| invalid("Invalid version"))?);
        }
        return Ok(result);
    }
    if method != Method::GET && method != Method::HEAD {
        return Err(Error::unsupported("S3 object operation"));
    }
    conditions(headers, Some(&object), true)?;
    if query.contains_key("attributes") {
        let mut content = format!(
            "{}{}",
            field("ETag", object.etag.trim_matches('"')),
            field("ObjectSize", &object.size.to_string())
        );
        content.push_str(&field("StorageClass", storage::class(&object.headers)));
        let mut checksums = String::new();
        for (key, value) in &object.headers {
            if let Some(name) = checksum_field(key) {
                checksums.push_str(&field(
                    name,
                    value.split_once('-').map(|(sum, _)| sum).unwrap_or(value),
                ));
            }
        }
        if !checksums.is_empty() {
            content.push_str(&format!("<Checksum>{checksums}</Checksum>"));
        }
        content.push_str(&multipart::attributes(
            db,
            bucket,
            key,
            &object.version,
            headers,
        )?);
        return Ok(xml_response(
            StatusCode::OK,
            "GetObjectAttributesOutput",
            &content,
        ));
    }
    let mut part_count = None;
    let selected = if let Some(part) = requested_part {
        let (start, end, count) =
            multipart::part_range(db, bucket, key, &object.version, part, object.size)?;
        part_count = count;
        Some((start, end))
    } else if !header(headers, "range").is_empty() {
        Some(byte_range(header(headers, "range"), object.size)?)
    } else {
        None
    };
    if method == Method::GET
        && !encrypted
        && let Some((start, end)) = selected
    {
        let id = db.query_row(
            "SELECT id FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",
            params![bucket, key, object.version],
            |r| r.get::<_, i64>(0),
        )?;
        object.body.resize(end - start + 1, 0);
        // SQL substr(body, ...) still materializes the entire BLOB inside SQLite.
        db.blob_open("main", "s3_objects", "body", id, true)?
            .read_at_exact(&mut object.body, start)?;
    }
    if method == Method::GET { tiering::access(db,bucket,key,&object)?; }
    let mut result = vec![
        ("etag", object.etag.clone()),
        ("last-modified", http_date(object.modified)),
        ("accept-ranges", "bytes".into()),
    ];
    let current: bool = version.is_none()
        || db.query_row(
            "SELECT version=?3 FROM s3_objects WHERE bucket=?1 AND key=?2 ORDER BY id DESC LIMIT 1",
            params![bucket, key, object.version],
            |r| r.get(0),
        )?;
    if current
        && let Some(expiration) =
            lifecycle::header(config, key, object.size, &object.tags, object.modified)?
    {
        result.push(("x-amz-expiration", expiration));
    }
    if let Some(tier) = object.access_tier.as_deref().filter(|v| tiering::archived(Some(v))) { result.push(("x-amz-archive-status",tier.to_owned())); }
    if let Some(value) = storage::restore_header(&object) { result.push(("x-amz-restore", value)); }
    if config.get("versioning").is_some() || version.is_some() {
        result.push(("x-amz-version-id", object.version));
    }
    if !matches!(object.tags.as_str(), "" | "<TagSet/>" | "<TagSet></TagSet>") {
        let tags = xml(object.tags.as_bytes())?;
        let count = tags.descendants().filter(|n| n.has_tag_name("Tag")).count();
        if count > 0 {
            result.push(("x-amz-tagging-count", count.to_string()));
        }
    }
    if let Some(count) = part_count {
        result.push(("x-amz-mp-parts-count", count.to_string()));
    }
    for (key, value) in &object.headers {
        if key == encryption::CONTEXT {
            continue;
        }
        if !key.starts_with("x-amz-checksum-")
            || (header(headers, "x-amz-checksum-mode") == "ENABLED" && selected.is_none())
        {
            result.push((key.as_str(), value.clone()));
        }
    }
    for (parameter, header) in [
        ("response-cache-control", "cache-control"),
        ("response-content-disposition", "content-disposition"),
        ("response-content-encoding", "content-encoding"),
        ("response-content-language", "content-language"),
        ("response-content-type", "content-type"),
        ("response-expires", "expires"),
    ] {
        if let Some(value) = query.get(parameter) {
            result.retain(|(name, _)| *name != header);
            result.push((header, value.clone()));
        }
    }
    let mut status = StatusCode::OK;
    let data = if let Some((start, end)) = selected {
        status = StatusCode::PARTIAL_CONTENT;
        result.push((
            "content-range",
            format!("bytes {start}-{end}/{}", object.size),
        ));
        result.push(("content-length", (end - start + 1).to_string()));
        if method == Method::HEAD {
            Vec::new()
        } else if encrypted {
            object.body[start..=end].to_vec()
        } else {
            object.body
        }
    } else {
        result.push(("content-length", object.size.to_string()));
        object.body
    };
    response(status, &result, data)
}

fn copy_location(headers: &HeaderMap) -> Result<(String, String, Option<String>), Error> {
    let encoded = header(headers, "x-amz-copy-source");
    let (path, query) = encoded.split_once('?').unwrap_or((encoded, ""));
    let path = decode(path)?;
    let (source_bucket, source_key) = path
        .trim_start_matches('/')
        .split_once('/')
        .ok_or_else(|| invalid("Invalid copy source"))?;
    let version = url::form_urlencoded::parse(query.as_bytes())
        .find(|(key, _)| key == "versionId")
        .map(|(_, value)| value.into_owned());
    Ok((source_bucket.into(), source_key.into(), version))
}

fn copy_source(db: &Connection, bucket: &str, headers: &HeaderMap, data: bool, prepared: Option<&encryption::Prepared>) -> Result<Object, Error> {
    if headers.contains_key("x-amz-copy-source-server-side-encryption-customer-algorithm") {
        return Err(Error::unsupported("S3 customer encryption"));
    }
    let (source_bucket, source_key, version) = copy_location(headers)?;
    let (source_bucket, source_key) = (source_bucket.as_str(), source_key.as_str());
    let same_account: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM s3_buckets WHERE name=?1 AND account=(SELECT account FROM s3_buckets WHERE name=?2))",params![source_bucket,bucket],|r|r.get(0))?;
    if !same_account {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "The copy source is not owned by this local account",
        ));
    }
    if let Some(owner) = headers.get("x-amz-source-expected-bucket-owner") {
        let actual: String = db.query_row(
            "SELECT account FROM s3_buckets WHERE name=?1",
            [source_bucket],
            |row| row.get(0),
        )?;
        if owner.to_str().unwrap_or_default() != actual {
            return Err(s3_error(
                StatusCode::FORBIDDEN,
                "AccessDenied",
                "Unexpected copy source owner",
            ));
        }
    }
    let source = load_object(db, source_bucket, source_key, version.as_deref(), data, prepared)?
        .filter(|object| !object.deleted)
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                if version.is_some() {
                    "NoSuchVersion"
                } else {
                    "NoSuchKey"
                },
                "The copy source does not exist",
            )
        })?;
    storage::readable(&source.headers, source.restored_until, source.access_tier.as_deref())?;
    let mut preconditions = HeaderMap::new();
    for name in [
        "if-match",
        "if-none-match",
        "if-modified-since",
        "if-unmodified-since",
    ] {
        if let Some(value) = headers.get(format!("x-amz-copy-source-{name}")) {
            preconditions.insert(axum::http::HeaderName::from_static(name), value.clone());
        }
    }
    conditions(&preconditions, Some(&source), true).map_err(|_| {
        s3_error(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "Copy source condition failed",
        )
    })?;
    if data { tiering::access(db,source_bucket,source_key,&source)?; }
    Ok(source)
}

fn metadata(
    db: &Connection,
    bucket: &str,
    headers: &HeaderMap,
    config: &Value,
    prepared: Option<&encryption::Prepared>,
) -> Result<BTreeMap<String, String>, Error> {
    let mut stored: BTreeMap<String, String> = headers
        .iter()
        .filter(|(name, _)| {
            name.as_str().starts_with("x-amz-meta-")
                || matches!(
                    name.as_str(),
                    "content-type"
                        | "content-encoding"
                        | "content-disposition"
                        | "content-language"
                        | "cache-control"
                        | "expires"
                        | "x-amz-website-redirect-location"
                )
        })
        .map(|(name, value)| {
            Ok((
                name.to_string(),
                value
                    .to_str()
                    .map_err(|_| invalid("Invalid metadata header"))?
                    .to_owned(),
            ))
        })
        .collect::<Result<_, Error>>()?;

    if let Some(location) = stored.get("x-amz-website-redirect-location") {
        website::validate_object_redirect(location)?;
    }
    if config.get("directory_zone").is_some() {
        if headers.contains_key(storage::HEADER) && header(headers, storage::HEADER) != "EXPRESS_ONEZONE" {
            return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidStorageClass", "Expected EXPRESS_ONEZONE"));
        }
        stored.insert(storage::HEADER.into(), "EXPRESS_ONEZONE".into());
    } else if headers.contains_key(storage::HEADER) {
        stored.insert(storage::HEADER.into(), storage::normalize(header(headers, storage::HEADER))?);
    }
    object_lock::metadata(headers, config, &mut stored)?;
    stored
        .entry("content-type".into())
        .or_insert_with(|| "binary/octet-stream".into());
    stored.extend(encryption::headers(db, bucket, headers, config, prepared)?);
    Ok(stored)
}

#[allow(clippy::too_many_arguments)]
fn write_object(
    db: &Connection,
    bucket: &str,
    key: &str,
    config: &Value,
    body: &[u8],
    etag: &str,
    headers: &BTreeMap<String, String>,
    tags: &str,
    acl: Option<&str>,
    modified: i64,
    prepared: Option<&encryption::Prepared>,
) -> Result<String, Error> {
    let enabled = config["versioning"].as_str().is_some_and(|value| {
        roxmltree::Document::parse(value)
            .ok()
            .is_some_and(|doc| text(&doc, "Status") == Some("Enabled"))
    });
    let version = if enabled {
        uuid::Uuid::new_v4().to_string()
    } else {
        "null".into()
    };
    db.execute("UPDATE s3_objects SET noncurrent_at=?3 WHERE id=(SELECT max(id) FROM s3_objects WHERE bucket=?1 AND key=?2)",params![bucket,key,modified])?;
    if !enabled {
        db.execute(
            "DELETE FROM s3_objects WHERE bucket=?1 AND key=?2 AND version='null'",
            params![bucket, key],
        )?;
    }
    let encrypted = encryption::encode(db, bucket, key, headers, body, prepared)?;
    db.execute("INSERT INTO s3_objects(bucket,key,version,deleted,body,modified,etag,headers,tags,size,acl) VALUES(?1,?2,?3,0,?4,?5,?6,?7,?8,?9,?10)",params![bucket,key,version,encrypted.as_deref().unwrap_or(body),modified,etag,serde_json::to_string(headers)?,tags,body.len() as i64,acl])?;
    Ok(version)
}

#[allow(clippy::too_many_arguments)]
fn delete_object(
    db: &Connection,
    bucket: &str,
    key: &str,
    version: Option<&str>,
    config: &Value,
    bypass: bool,
    lifecycle: bool,
) -> Result<(String, bool), Error> {
    let removed_event = if lifecycle {
        "LifecycleExpiration:Delete"
    } else {
        "ObjectRemoved:Delete"
    };
    if let Some(version) = version {
        let existing = load_object(db, bucket, key, Some(version), false, None)?;
        if let Some(object) = &existing {
            object_lock::protect(object, bypass)?;
        }
        let marker = existing.as_ref().is_some_and(|o| o.deleted);
        db.execute(
            "DELETE FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",
            params![bucket, key, version],
        )?;
        db.execute("UPDATE s3_objects SET noncurrent_at=NULL WHERE id=(SELECT max(id) FROM s3_objects WHERE bucket=?1 AND key=?2)",params![bucket,key])?;
        if existing.is_some() {
            notifications::emit(db, bucket, key, config, notifications::Event::Standard(removed_event), version, None)?;
        }
        return Ok((version.into(), marker));
    }
    if config.get("versioning").is_some() {
        let id = write_object(
            db,
            bucket,
            key,
            config,
            &[],
            "",
            &BTreeMap::new(),
            "<TagSet/>",
            None,
            now(),
            None,
        )?;
        db.execute(
            "UPDATE s3_objects SET deleted=1 WHERE bucket=?1 AND key=?2 AND version=?3",
            params![bucket, key, id],
        )?;
        notifications::emit(
            db,
            bucket,
            key,
            config,
            if lifecycle {
                notifications::Event::Standard("LifecycleExpiration:DeleteMarkerCreated")
            } else {
                notifications::Event::Standard("ObjectRemoved:DeleteMarkerCreated")
            },
            &id,
            None,
        )?;
        return Ok((id, true));
    }
    let removed = db.execute(
        "DELETE FROM s3_objects WHERE bucket=?1 AND key=?2",
        params![bucket, key],
    )?;
    if removed > 0 {
        notifications::emit(db, bucket, key, config, notifications::Event::Standard(removed_event), "null", None)?;
    }
    Ok(("null".into(), false))
}

fn directory_arn(ctx: &Context, region: &str, bucket: &str) -> String {
    format!("arn:{}:s3express:{region}:{}:bucket/{bucket}", ctx.partition(), ctx.account)
}

fn list_buckets(
    db: &Connection,
    ctx: &Context,
    query: &BTreeMap<String, String>,
    directory: bool,
) -> Result<Response, Error> {
    if directory && query.keys().any(|key| !auth_query(key)
        && !matches!(key.as_str(), "max-directory-buckets" | "continuation-token"))
    {
        return Err(invalid("Unsupported directory bucket listing parameter"));
    }
    let (parameter, minimum, maximum) = if directory {
        ("max-directory-buckets", 0, 1000)
    } else {
        ("max-buckets", 1, 10000)
    };
    let limit = match query.get(parameter) {
        None => maximum,
        Some(value) => value.parse::<i64>().ok()
            .filter(|n| (minimum..=maximum).contains(n))
            .ok_or_else(|| invalid("Invalid bucket page size"))?,
    };
    let prefix = query.get("prefix").map(String::as_str).unwrap_or_default();
    let region = if directory { Some(ctx.region.as_str()) } else { query.get("bucket-region").map(String::as_str) };
    if region == Some("") {
        return Err(invalid("bucket-region must not be empty"));
    }
    let scope = if directory {
        json!(["ListDirectoryBuckets", ctx.account, region])
    } else {
        json!(["ListBuckets", ctx.account, prefix, region])
    };
    let mut after = String::new();
    if let Some(token) = query
        .get("continuation-token")
        .filter(|token| !token.is_empty())
    {
        let incorrect = || invalid("The continuation token provided is incorrect");
        if token.len() > 1024 {
            return Err(incorrect());
        }
        let token = if directory { token.strip_prefix("dir.").ok_or_else(incorrect)? } else { token };
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| incorrect())?;
        let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| incorrect())?;
        if cursor["scope"] != scope {
            return Err(incorrect());
        }
        after = cursor["after"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(incorrect)?
            .to_owned();
    }
    let reports_region = [
        "max-buckets",
        "prefix",
        "bucket-region",
        "continuation-token",
    ]
    .iter()
    .any(|key| query.contains_key(*key));
    let mut statement = db.prepare(
        "SELECT name,created,region FROM s3_buckets WHERE account=?1 AND name>?2 AND substr(name,1,length(?3))=?3 AND (?4 IS NULL OR region=?4) AND (json_extract(configuration,'$.directory_zone') IS NOT NULL)=?6 ORDER BY name LIMIT ?5",
    )?;
    let mut buckets = statement
        .query_map(
            params![ctx.account, after, prefix, region, limit + 1, directory],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = limit > 0 && buckets.len() > limit as usize;
    buckets.truncate(limit as usize);
    let mut content = if directory {
        "<Buckets>".to_owned()
    } else {
        format!("<Owner>{}</Owner><Buckets>", field("ID", &ctx.account))
    };
    for (name, created, region) in &buckets {
        content.push_str(&format!(
            "<Bucket>{}{}",
            field("Name", name),
            field("CreationDate", &timestamp(*created))
        ));
        if directory {
            content.push_str(&field("BucketArn", &directory_arn(ctx, region, name)));
        } else if reports_region {
            content.push_str(&field("BucketRegion", region));
        }
        content.push_str("</Bucket>");
    }
    content.push_str("</Buckets>");
    if query.contains_key("prefix") {
        content.push_str(&field("Prefix", prefix));
    }
    if more {
        let token = URL_SAFE_NO_PAD.encode(
            json!({"scope":scope,"after":buckets.last().expect("nonempty page").0}).to_string(),
        );
        let token = if directory { format!("dir.{token}") } else { token };
        content.push_str(&field("ContinuationToken", &token));
    }
    Ok(xml_response(
        StatusCode::OK,
        if directory { "ListAllMyDirectoryBucketsResult" } else { "ListAllMyBucketsResult" },
        &content,
    ))
}

fn listing_checksums(headers: &str) -> Result<String, Error> {
    let headers: BTreeMap<String, String> = serde_json::from_str(headers)?;
    let mut output = String::new();
    for algorithm in ["CRC32", "CRC32C", "SHA1", "SHA256", "CRC64NVME"] {
        if headers.contains_key(&format!(
            "x-amz-checksum-{}",
            algorithm.to_ascii_lowercase()
        )) {
            output.push_str(&field("ChecksumAlgorithm", algorithm));
        }
    }
    if !output.is_empty()
        && let Some(kind) = headers.get("x-amz-checksum-type")
    {
        output.push_str(&field("ChecksumType", kind));
    }
    Ok(output)
}

// Both HTTP listings and workflow readers stream the current visible versions.
const LATEST_OBJECTS: &str = "SELECT o.key,o.modified,o.etag,COALESCE(o.size,length(o.body)),o.headers,o.restored_until FROM (SELECT key,MAX(id) AS id FROM s3_objects WHERE bucket=?1 AND key>=?2 GROUP BY key ORDER BY key) latest CROSS JOIN s3_objects o ON o.id=latest.id WHERE o.deleted=0 ORDER BY latest.key";

/// Native object listing shared by workflow readers and table imports.
#[cfg(any(feature = "stepfunctions", feature = "dynamodb", feature = "rds"))]
pub(crate) fn source_objects(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    prefix: &str,
    limit: usize,
) -> Result<Vec<Value>, Error> {
    destination_bucket(db, ctx, bucket)?;
    let mut objects = Vec::new();
    if limit == 0 { return Ok(objects); }
    let mut statement = db.prepare(LATEST_OBJECTS)?;
    let mut rows = statement.query([bucket, prefix])?;
    let mut bytes = 2;
    while objects.len() < limit {
        let Some(row) = rows.next()? else { break; };
        let key: String = row.get(0)?;
        if !key.starts_with(prefix) { break; }
        let headers: BTreeMap<String,String> = serde_json::from_str(&row.get::<_,String>(4)?)?;
        let value = json!({"Key":key,"Etag":row.get::<_,String>(2)?,"Size":row.get::<_,i64>(3)?,
            "LastModified":row.get::<_,i64>(1)?,"StorageClass":storage::class(&headers)});
        bytes += serde_json::to_vec(&value)?.len() + usize::from(!objects.is_empty());
        if bytes > 16 * 1024 * 1024 {
            return Err(s3_error(StatusCode::BAD_REQUEST,"EntityTooLarge","The source listing exceeds the local reader limit"));
        }
        objects.push(value);
    }
    Ok(objects)
}

fn list_objects(
    db: &Connection,
    bucket: &str,
    query: &BTreeMap<String, String>,
    request_headers: &HeaderMap,
    directory: bool,
) -> Result<Response, Error> {
    let prefix = query.get("prefix").map(String::as_str).unwrap_or_default();
    let delimiter = query
        .get("delimiter")
        .map(String::as_str)
        .unwrap_or_default();
    let v2 = query.get("list-type").is_some_and(|value| value == "2");
    let limit = query
        .get("max-keys")
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| invalid("Invalid max-keys"))?
        .unwrap_or(1000)
        .min(1000);
    let marker = if let Some(token) = query.get("continuation-token") {
        String::from_utf8(
            URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid continuation token"))?,
        )
        .map_err(|_| invalid("Invalid continuation token"))?
    } else {
        query
            .get(if v2 { "start-after" } else { "marker" })
            .cloned()
            .unwrap_or_default()
    };
    // Seek into the key index and read only enough latest versions to fill the
    // page. Collecting the bucket first makes even tiny GC pages scale with it.
    let mut statement=db.prepare(LATEST_OBJECTS)?;
    let rows = statement
        .query_map([bucket, prefix.max(marker.as_str())], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<i64>>(5)?,
            ))
        })?;
    let encode = |value: &str| {
        if query.get("encoding-type").is_some_and(|v| v == "url") {
            percent_encoding::utf8_percent_encode(value, URL_CHARS).to_string()
        } else {
            value.to_owned()
        }
    };
    let mut entries = BTreeMap::new();
    if limit > 0 {
        for row in rows {
            let (key, modified, etag, size, headers, restored_until) = row?;
            let Some(suffix) = key.strip_prefix(prefix) else {
                break;
            };
            if !delimiter.is_empty()
                && let Some(position) = suffix.find(delimiter)
            {
                let common = &key[..prefix.len() + position + delimiter.len()];
                if common > marker.as_str() {
                    entries.entry(common.to_owned()).or_insert(None);
                }
            } else if key > marker {
                entries.insert(key, Some((modified, etag, size, headers, restored_until)));
            }
            if entries.len() > limit { break; }
        }
    }
    // In-progress uploads contribute prefixes, never object entries. Read at most
    // one page of distinct prefixes before merging with the ordered object page.
    if directory && delimiter == "/" && limit > 0 {
        let mut uploads = db.prepare_cached(
            "SELECT key FROM s3_uploads WHERE bucket=?1 AND key>=?2 ORDER BY key",
        )?;
        let mut rows = uploads.query(params![bucket, prefix.max(marker.as_str())])?;
        let mut added = 0;
        while let Some(row) = rows.next()? {
            let key = row.get::<_, String>(0)?;
            let Some(suffix) = key.strip_prefix(prefix) else { break };
            if let Some(pos) = suffix.find('/') {
                let common = &key[..prefix.len() + pos + 1];
                if common > marker.as_str() && !entries.contains_key(common) {
                    entries.insert(common.to_owned(), None);
                    added += 1;
                    if added > limit { break; }
                }
            }
        }
    }
    let truncated = limit > 0 && entries.len() > limit;
    let mut content = format!(
        "{}{}{}{}",
        field("Name", bucket),
        field("Prefix", &encode(prefix)),
        field("MaxKeys", &limit.to_string()),
        field("IsTruncated", if truncated { "true" } else { "false" })
    );
    if v2 {
        content.push_str(&field("KeyCount", &entries.len().min(limit).to_string()));
    } else {
        content.push_str(&field("Marker", &encode(&marker)));
    }
    if !delimiter.is_empty() {
        content.push_str(&field("Delimiter", &encode(delimiter)));
    }
    if query.contains_key("encoding-type") {
        content.push_str(&field("EncodingType", "url"));
    }
    if let Some(token) = query.get("continuation-token") {
        content.push_str(&field("ContinuationToken", token));
    }
    if let Some(start) = query.get("start-after") {
        content.push_str(&field("StartAfter", &encode(start)));
    }
    let mut last = String::new();
    for (key, object) in entries.into_iter().take(limit) {
        last = key.clone();
        if let Some((modified, etag, size, headers, restored_until)) = object {
            content.push_str(&format!(
                "<Contents>{}{}{}{}{}{}</Contents>",
                field("Key", &encode(&key)),
                field("LastModified", &timestamp(modified)),
                field("ETag", &etag),
                field("Size", &size.to_string()),
                storage::listing(&headers, restored_until, request_headers)?,
                listing_checksums(&headers)?
            ));
        } else {
            content.push_str(&format!(
                "<CommonPrefixes>{}</CommonPrefixes>",
                field("Prefix", &encode(&key))
            ));
        }
    }
    if truncated {
        content.push_str(&field(
            if v2 {
                "NextContinuationToken"
            } else {
                "NextMarker"
            },
            &if v2 {
                URL_SAFE_NO_PAD.encode(last)
            } else {
                encode(&last)
            },
        ));
    }
    Ok(xml_response(StatusCode::OK, "ListBucketResult", &content))
}

fn list_versions(
    db: &Connection,
    bucket: &str,
    query: &BTreeMap<String, String>,
    request_headers: &HeaderMap,
) -> Result<Response, Error> {
    let prefix = query.get("prefix").map(String::as_str).unwrap_or_default();
    let marker = query
        .get("key-marker")
        .map(String::as_str)
        .unwrap_or_default();
    let version_marker = query.get("version-id-marker").map(String::as_str);
    let max = query
        .get("max-keys")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| invalid("Invalid max-keys"))?
        .unwrap_or(1000)
        .min(1000);
    let delimiter = query
        .get("delimiter")
        .map(String::as_str)
        .unwrap_or_default();
    if version_marker.is_some_and(|v| !v.is_empty()) && marker.is_empty() {
        return Err(invalid("A version-id marker requires a key marker"));
    }
    if query.get("encoding-type").is_some_and(|v| v != "url") {
        return Err(invalid("Invalid encoding-type"));
    }
    let encode = |value: &str| {
        if query.contains_key("encoding-type") {
            percent_encoding::utf8_percent_encode(value, URL_CHARS).to_string()
        } else {
            value.to_owned()
        }
    };
    let mut statement=db.prepare("SELECT key,version,deleted,modified,etag,COALESCE(size,length(body)),headers,restored_until FROM s3_objects WHERE bucket=?1 ORDER BY key,id DESC")?;
    let rows = statement
        .query_map([bucket], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, bool>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, Option<i64>>(7)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut seen = BTreeSet::new();
    let mut prefixes = BTreeSet::new();
    let mut entries = vec![];
    // A client may delete a page before fetching its successor. If the marker
    // version is gone, keep listing the remaining versions of that key.
    let mut passed = version_marker.is_none_or(|target| {
        target.is_empty()
            || !rows
                .iter()
                .any(|(key, version, ..)| key == marker && version == target)
    });
    for (key, version, deleted, modified, etag, size, headers, restored_until) in rows {
        let latest = seen.insert(key.clone());
        let Some(suffix) = key.strip_prefix(prefix) else {
            continue;
        };
        if !delimiter.is_empty()
            && let Some(position) = suffix.find(delimiter)
        {
            let common = &key[..prefix.len() + position + delimiter.len()];
            if common > marker && prefixes.insert(common.to_owned()) {
                entries.push((common.to_owned(), None));
            }
            continue;
        }
        if key.as_str() < marker {
            continue;
        }
        if key == marker {
            if let Some(target) = version_marker.filter(|v| !v.is_empty()) {
                if !passed {
                    if version == target {
                        passed = true;
                    }
                    continue;
                }
            } else {
                continue;
            }
        }
        entries.push((
            key,
            Some((version, deleted, modified, etag, size, latest, headers, restored_until)),
        ));
    }
    let truncated = max > 0 && entries.len() > max;
    let mut content = format!(
        "{}{}{}{}{}{}",
        field("Name", bucket),
        field("Prefix", &encode(prefix)),
        field("KeyMarker", &encode(marker)),
        field("VersionIdMarker", version_marker.unwrap_or_default()),
        field("MaxKeys", &max.to_string()),
        field("IsTruncated", if truncated { "true" } else { "false" })
    );
    if query.contains_key("delimiter") {
        content.push_str(&field("Delimiter", &encode(delimiter)));
    }
    if query.contains_key("encoding-type") {
        content.push_str(&field("EncodingType", "url"));
    }
    for (index, (key, object)) in entries.into_iter().take(max).enumerate() {
        if truncated && index + 1 == max {
            content.push_str(&field("NextKeyMarker", &encode(&key)));
            content.push_str(&field(
                "NextVersionIdMarker",
                object.as_ref().map_or("", |v| v.0.as_str()),
            ));
        }
        let Some((version, deleted, modified, etag, size, latest, headers, restored_until)) = object else {
            content.push_str(&format!(
                "<CommonPrefixes>{}</CommonPrefixes>",
                field("Prefix", &encode(&key))
            ));
            continue;
        };
        let kind = if deleted { "DeleteMarker" } else { "Version" };
        content.push_str(&format!(
            "<{kind}>{}{}{}{}",
            field("Key", &encode(&key)),
            field("VersionId", &version),
            field("IsLatest", if latest { "true" } else { "false" }),
            field("LastModified", &timestamp(modified))
        ));
        if !deleted {
            content.push_str(&format!(
                "{}{}{}{}",
                field("ETag", &etag),
                field("Size", &size.to_string()),
                storage::listing(&headers, restored_until, request_headers)?,
                listing_checksums(&headers)?
            ));
        }
        content.push_str(&format!("</{kind}>"));
    }
    Ok(xml_response(StatusCode::OK, "ListVersionsResult", &content))
}

fn delete_conditions(
    object: Option<&Object>,
    directory: bool,
    etag: Option<&str>,
    size: Option<&str>,
    modified: Option<&str>,
) -> Result<(), Error> {
    if !directory && (size.is_some() || modified.is_some()) {
        return Err(invalid("Size and modification time require a directory bucket"));
    }
    let size = size.map(str::parse::<usize>).transpose()
        .map_err(|_| invalid("Invalid conditional delete size"))?;
    let modified = modified.map(|value| {
        chrono::DateTime::parse_from_rfc2822(value)
            .or_else(|_| chrono::DateTime::parse_from_rfc3339(value))
            .map_err(|_| invalid("Invalid conditional delete timestamp"))
    }).transpose()?;
    if etag.is_some_and(|tag| !object.is_some_and(|o| tag == "*" || tag == o.etag))
        || object.is_some_and(|o| {
            size.is_some_and(|n| n != o.size)
                || modified.is_some_and(|t| t.timestamp() != o.modified || t.timestamp_subsec_nanos() != 0)
        })
    {
        return Err(s3_error(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "Conditional delete failed",
        ));
    }
    Ok(())
}

fn conditions(headers: &HeaderMap, object: Option<&Object>, read: bool) -> Result<(), Error> {
    let present = object.is_some();
    let matches = |value: &str| {
        value
            .split(',')
            .any(|tag| tag.trim() == "*" && present || object.is_some_and(|o| tag.trim() == o.etag))
    };
    if headers.contains_key("if-match") && !matches(header(headers, "if-match")) {
        return Err(s3_error(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "If-Match condition failed",
        ));
    }
    if headers.contains_key("if-none-match") && matches(header(headers, "if-none-match")) {
        return Err(s3_error(
            if read {
                StatusCode::NOT_MODIFIED
            } else {
                StatusCode::PRECONDITION_FAILED
            },
            if read {
                "NotModified"
            } else {
                "PreconditionFailed"
            },
            "If-None-Match condition failed",
        ));
    }
    if let Some(object) = object {
        if let Ok(date) =
            chrono::DateTime::parse_from_rfc2822(header(headers, "if-unmodified-since"))
            && !headers.contains_key("if-match")
            && object.modified > date.timestamp()
        {
            return Err(s3_error(
                StatusCode::PRECONDITION_FAILED,
                "PreconditionFailed",
                "Object has been modified",
            ));
        }
        if read
            && !headers.contains_key("if-none-match")
            && let Ok(date) =
                chrono::DateTime::parse_from_rfc2822(header(headers, "if-modified-since"))
            && object.modified <= date.timestamp()
        {
            return Err(s3_error(
                StatusCode::NOT_MODIFIED,
                "NotModified",
                "Object has not been modified",
            ));
        }
    }
    Ok(())
}

fn byte_range(value: &str, size: usize) -> Result<(usize, usize), Error> {
    let parse = || -> Option<(usize, usize)> {
        let (start, end) = value.strip_prefix("bytes=")?.split_once('-')?;
        if size == 0 {
            return None;
        }
        let (start, end) = if start.is_empty() {
            let length = end.parse::<usize>().ok()?;
            if length == 0 {
                return None;
            }
            (size.saturating_sub(length), size - 1)
        } else {
            (
                start.parse::<usize>().ok()?,
                if end.is_empty() {
                    size - 1
                } else {
                    end.parse::<usize>().ok()?.min(size - 1)
                },
            )
        };
        if start > end || start >= size {
            None
        } else {
            Some((start, end))
        }
    };
    parse().ok_or_else(|| {
        s3_error(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "InvalidRange",
            "The requested range is not satisfiable",
        )
    })
}

fn digest(algorithm: &str, body: &[u8]) -> Result<String, Error> {
    Ok(match algorithm {
        "sha256" => STANDARD.encode(sha2::Sha256::digest(body)),
        "sha512" => STANDARD.encode(sha2::Sha512::digest(body)),
        "md5" => STANDARD.encode(Md5::digest(body)),
        "xxhash64" => STANDARD.encode(xxhash_rust::xxh64::xxh64(body,0).to_be_bytes()),
        "xxhash3" => STANDARD.encode(xxhash_rust::xxh3::xxh3_64(body).to_be_bytes()),
        "xxhash128" => STANDARD.encode(xxhash_rust::xxh3::xxh3_128(body).to_be_bytes()),
        "sha1" => STANDARD.encode(sha1::Sha1::digest(body)),
        "crc32" => STANDARD.encode(
            crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC)
                .checksum(body)
                .to_be_bytes(),
        ),
        "crc32c" => STANDARD.encode(
            crc::Crc::<u32>::new(&crc::CRC_32_ISCSI)
                .checksum(body)
                .to_be_bytes(),
        ),
        "crc64nvme" => STANDARD.encode(
            crc::Crc::<u64>::new(&crc::CRC_64_NVME)
                .checksum(body)
                .to_be_bytes(),
        ),
        _ => return Err(invalid("Unsupported checksum algorithm")),
    })
}

fn checksum_field(header: &str) -> Option<&'static str> {
    match header {
        "x-amz-checksum-sha256" => Some("ChecksumSHA256"),
        "x-amz-checksum-sha1" => Some("ChecksumSHA1"),
        "x-amz-checksum-crc32" => Some("ChecksumCRC32"),
        "x-amz-checksum-crc32c" => Some("ChecksumCRC32C"),
        "x-amz-checksum-crc64nvme" => Some("ChecksumCRC64NVME"),
        "x-amz-checksum-type" => Some("ChecksumType"),
        _ => None,
    }
}
fn tag_header(value: &str) -> Result<String, Error> {
    let tags = url::form_urlencoded::parse(value.as_bytes()).collect::<Vec<_>>();
    if tags.len() > 10 {
        return Err(invalid("An object can have at most 10 tags"));
    }
    let mut result = "<TagSet>".to_owned();
    let mut keys = BTreeSet::new();
    for (key, value) in tags {
        if key.is_empty() || !keys.insert(key.clone()) || key.encode_utf16().count() > 128 || value.encode_utf16().count() > 256 {
            return Err(invalid("Invalid or duplicate tag"));
        }
        result.push_str(&format!(
            "<Tag>{}{}</Tag>",
            field("Key", &key),
            field("Value", &value)
        ));
    }
    result.push_str("</TagSet>");
    Ok(result)
}
fn validate_object_tags(document: &roxmltree::Document<'_>) -> Result<(), Error> {
    let malformed = || s3_error(StatusCode::BAD_REQUEST, "MalformedXML", "Expected Tagging with one TagSet and Key/Value pairs");
    let root = document.root_element();
    let mut children = root.children().filter(|n| n.is_element());
    let set = children.next().filter(|n| n.has_tag_name("TagSet")).ok_or_else(malformed)?;
    if !root.has_tag_name("Tagging") || children.next().is_some() {
        return Err(malformed());
    }
    let has_text = |node: roxmltree::Node<'_, '_>| {
        node.children().any(|c| c.is_text() && !c.text().unwrap_or_default().trim().is_empty())
    };
    if has_text(root) || has_text(set) {
        return Err(malformed());
    }
    for tag in set.children().filter(|n| n.is_element()) {
        if !tag.has_tag_name("Tag") || has_text(tag) {
            return Err(malformed());
        }
        let mut key = false;
        let mut value = false;
        for field in tag.children().filter(|n| n.is_element()) {
            if field.children().any(|child| child.is_element()) {
                return Err(malformed());
            }
            match field.tag_name().name() {
                "Key" if !key => key = true,
                "Value" if !value => value = true,
                _ => return Err(malformed()),
            }
        }
        if !key || !value {
            return Err(malformed());
        }
    }
    validate_tags(document, 10)
}

fn validate_tags(document: &roxmltree::Document<'_>, limit: usize) -> Result<(), Error> {
    let mut keys = BTreeSet::new();
    for tag in document.descendants().filter(|n| n.has_tag_name("Tag")) {
        let key = child_text(tag, "Key").ok_or_else(|| invalid("Missing tag key"))?;
        let value = child_text(tag, "Value").unwrap_or_default();
        if key.is_empty() || !keys.insert(key) || key.encode_utf16().count() > 128 || value.encode_utf16().count() > 256 {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    if keys.len() > limit {
        return Err(invalid("Too many tags"));
    }
    Ok(())
}
fn serialize_tags(document: &roxmltree::Document<'_>) -> String {
    let mut result = "<TagSet>".to_owned();
    for tag in document.descendants().filter(|n| n.has_tag_name("Tag")) {
        result.push_str(&format!(
            "<Tag>{}{}</Tag>",
            field("Key", child_text(tag, "Key").unwrap_or_default()),
            field("Value", child_text(tag, "Value").unwrap_or_default())
        ));
    }
    result.push_str("</TagSet>");
    result
}
fn xml(body: &[u8]) -> Result<roxmltree::Document<'_>, Error> {
    roxmltree::Document::parse(std::str::from_utf8(body).map_err(|_| invalid("Invalid UTF-8 XML"))?)
        .map_err(|_| {
            s3_error(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "The XML document is not well formed",
            )
        })
}
fn text<'a>(document: &'a roxmltree::Document<'_>, name: &str) -> Option<&'a str> {
    document
        .descendants()
        .find(|node| node.has_tag_name(name))
        .and_then(|node| node.text())
}
fn child_text<'a>(node: roxmltree::Node<'a, '_>, name: &str) -> Option<&'a str> {
    node.children()
        .find(|node| node.has_tag_name(name))
        .and_then(|node| node.text())
}
fn auth_query(key: &str) -> bool {
    key.starts_with("X-Amz-")
        || matches!(
            key,
            "AWSAccessKeyId"
                | "Signature"
                | "Expires"
                | "x-id"
                | "SecurityToken"
                | "x-amz-security-token"
        )
}
fn header<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
}
fn decode(value: &str) -> Result<String, Error> {
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|v| v.into_owned())
        .map_err(|_| invalid("Invalid UTF-8 path"))
}
fn escape(value: &str) -> String {
    quick_xml::escape::escape(value).replace('\r', "&#13;")
}
fn field(name: &str, value: &str) -> String {
    format!("<{name}>{}</{name}>", escape(value))
}
fn now() -> i64 {
    chrono::Utc::now().timestamp()
}
fn timestamp(value: i64) -> String {
    chrono::DateTime::from_timestamp(value, 0)
        .expect("stored timestamp")
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
fn http_date(value: i64) -> String {
    chrono::DateTime::from_timestamp(value, 0)
        .expect("stored timestamp")
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}
fn s3_error(status: StatusCode, code: &str, message: &str) -> Error {
    Error {
        code: code.into(),
        message: message.into(),
        status,
        details: serde_json::Map::new(),
    }
}
fn invalid(message: &str) -> Error {
    s3_error(StatusCode::BAD_REQUEST, "InvalidArgument", message)
}
fn xml_response(status: StatusCode, root: &str, content: &str) -> Response {
    (
        status,
        [("content-type", "application/xml")],
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><{root}{}>{content}</{root}>",
            if root == "Error" {
                String::new()
            } else {
                format!(" xmlns=\"{NS}\"")
            }
        ),
    )
        .into_response()
}
fn response(
    status: StatusCode,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Result<Response, Error> {
    let mut response = (status, body).into_response();
    for (key, value) in headers {
        response.headers_mut().insert(
            axum::http::HeaderName::from_bytes(key.as_bytes())
                .map_err(|_| invalid("Invalid header name"))?,
            value.parse().map_err(|_| invalid("Invalid header value"))?,
        );
    }
    Ok(response)
}

fn bucket_key<'a>(
    ctx: &Context,
    path: &'a str,
    headers: &'a HeaderMap,
) -> Result<(&'a str, &'a str), Error> {
    let host = header(headers, "host")
        .split(':')
        .next()
        .unwrap_or_default();
    let endpoint = url::Url::parse(&ctx.endpoint).map_err(|e| Error::internal(e.to_string()))?;
    let virtual_bucket = endpoint
        .host_str()
        .and_then(|base| host.strip_suffix(&format!(".{base}")))
        .or_else(|| host.split_once(".s3.").map(|(bucket, _)| bucket))
        .or_else(|| host.split_once(".s3express-").map(|(bucket, _)| bucket));
    let (bucket, key) = if let Some(bucket) = virtual_bucket {
        (bucket, path)
    } else {
        path.split_once('/').unwrap_or((path, ""))
    };
    Ok((bucket, key))
}

fn bucket_configuration(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    headers: &HeaderMap,
) -> Result<(String, Value), Error> {
    let (owner, region, configuration): (String, String, String) = db
        .query_row(
            "SELECT account,region,configuration FROM s3_buckets WHERE name=?1",
            [bucket],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "The specified bucket does not exist",
            )
        })?;
    if owner != ctx.account {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "The bucket belongs to a different local account",
        ));
    }
    if headers.contains_key("x-amz-expected-bucket-owner")
        && header(headers, "x-amz-expected-bucket-owner") != owner
    {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "Unexpected bucket owner",
        ));
    }
    // Internal service deliveries retain the source region even if the bucket
    // is replaced between destination validation and this transaction.
    if headers.contains_key("x-aws-emulated-source-region")
        && header(headers, "x-aws-emulated-source-region") != region
    {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "The destination bucket must belong to the source region",
        ));
    }
    let config: Value = serde_json::from_str(&configuration)?;
    Ok((region, config))
}
