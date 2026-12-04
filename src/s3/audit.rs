use super::*;

pub(super) fn record(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    error: Option<&Error>,
) -> Result<(), Error> {
    if method == Method::OPTIONS || headers.contains_key("x-amz-target") {
        return Ok(());
    }
    let path = decode(uri.path().trim_start_matches('/'))?;
    let (bucket, key) = bucket_key(ctx, &path, headers)?;
    let q: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let mut read = matches!(*method, Method::GET | Method::HEAD);
    let mut data = !key.is_empty();
    let action = if key.is_empty() {
        match (method, bucket.is_empty()) {
            (&Method::GET, true) => "ListBuckets".into(),
            (&Method::POST, false) if q.contains_key("delete") => {
                data = true;
                "DeleteObjects".into()
            }
            (&Method::GET, false) if q.contains_key("versions") => {
                data = true;
                "ListObjectVersions".into()
            }
            (&Method::GET, false)
                if q.keys().all(|key| {
                    auth_query(key)
                        || matches!(
                            key.as_str(),
                            "list-type"
                                | "prefix"
                                | "delimiter"
                                | "marker"
                                | "continuation-token"
                                | "start-after"
                                | "max-keys"
                                | "encoding-type"
                                | "fetch-owner"
                        )
                }) =>
            {
                data = true;
                "ListObjects".into()
            }
            (&Method::PUT, false) if q.keys().all(|k| auth_query(k)) => "CreateBucket".into(),
            (&Method::DELETE, false) if q.keys().all(|k| auth_query(k)) => "DeleteBucket".into(),
            (&Method::HEAD, false) => {
                data = true;
                "HeadBucket".into()
            }
            _ => return Ok(()),
        }
    } else if q.contains_key("uploadId") {
        match *method {
            Method::PUT => {
                if headers.contains_key("x-amz-copy-source") {
                    "UploadPartCopy"
                } else {
                    "UploadPart"
                }
            }
            Method::POST => "CompleteMultipartUpload",
            Method::DELETE => "AbortMultipartUpload",
            Method::GET => "ListParts",
            _ => return Ok(()),
        }
        .into()
    } else if q.contains_key("uploads") {
        "CreateMultipartUpload".into()
    } else if q.contains_key("select") && method == Method::POST {
        read = true;
        "SelectObjectContent".into()
    } else if q.contains_key("retention") && method == Method::PUT {
        "PutObjectLockRetention".into()
    } else if q.contains_key("restore") {
        "RestoreObject".into()
    } else if let Some((_, suffix)) = [
        ("acl", "Acl"),
        ("tagging", "Tagging"),
        ("attributes", "Attributes"),
        ("retention", "Retention"),
        ("legal-hold", "LegalHold"),
        ("torrent", "Torrent"),
    ]
    .iter()
    .find(|(query, _)| q.contains_key(*query))
    {
        format!(
            "{}Object{suffix}",
            if read {
                "Get"
            } else if method == Method::DELETE {
                "Delete"
            } else {
                "Put"
            }
        )
    } else {
        match *method {
            Method::GET => "GetObject",
            Method::HEAD => "HeadObject",
            Method::PUT => {
                if headers.contains_key("x-amz-copy-source") {
                    "CopyObject"
                } else {
                    "PutObject"
                }
            }
            Method::DELETE => "DeleteObject",
            _ => return Ok(()),
        }
        .into()
    };
    if data {
        let mut event_ctx = ctx.clone();
        if let Some(region) = headers
            .get("x-aws-emulated-cloudtrail-event-region")
            .and_then(|v| v.to_str().ok())
        {
            event_ctx.region = region.into();
            if region.is_empty() || event_ctx.partition() != ctx.partition() {
                return Err(Error::new(
                    "InvalidArgument",
                    "CloudTrail delivery event region must use the bucket partition",
                ));
            }
        }
        let event = crate::cloudtrail_capture::s3_event(
            &event_ctx,
            &action,
            read,
            &bucket,
            if key.is_empty() { None } else { Some(&key) },
            header(headers, "user-agent"),
            error,
        );
        crate::cloudtrail_capture::capture(store, &event_ctx, &event)
    } else {
        crate::cloudtrail_capture::record(
            store,
            ctx,
            "s3",
            &action,
            read,
            Value::Null,
            json!({"bucketName":bucket}),
            error,
        )
    }
}

// CloudTrail writes need their source audit event in the same transaction as
// the object, so an independent sender can retry a failed capture safely.
pub(super) fn record_delivery(
    db: &Connection,
    ctx: &Context,
    headers: &HeaderMap,
    bucket: &str,
    key: &str,
) -> Result<(), Error> {
    let mut event_ctx = ctx.clone();
    event_ctx.region = header(headers, "x-aws-emulated-cloudtrail-event-region").into();
    if key.is_empty() || event_ctx.region.is_empty() || event_ctx.partition() != ctx.partition() {
        return Err(invalid(
            "CloudTrail delivery requires an object and an event region in the bucket partition",
        ));
    }
    let event = crate::cloudtrail_capture::s3_event(
        &event_ctx,
        "PutObject",
        false,
        bucket,
        Some(key),
        "cloudtrail.amazonaws.com",
        None,
    );
    crate::cloudtrail_capture::persist(db, &event_ctx, &event)
}
