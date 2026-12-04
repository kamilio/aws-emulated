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
    let read = matches!(*method, Method::GET | Method::HEAD);
    let mut data = !key.is_empty();
    let action = if key.is_empty() {
        match (method, bucket.is_empty()) {
            (&Method::GET, true) => "ListBuckets".into(),
            (&Method::POST, false) if q.contains_key("delete") => {
                data = true;
                "DeleteObjects".into()
            }
            (&Method::GET, false)
                if q.is_empty() || q.contains_key("list-type") || q.contains_key("prefix") =>
            {
                data = true;
                "ListObjects".into()
            }
            (&Method::PUT, false) if q.keys().all(|k| auth_query(k)) => "CreateBucket".into(),
            (&Method::DELETE, false) if q.keys().all(|k| auth_query(k)) => "DeleteBucket".into(),
            (&Method::HEAD, false) => "HeadBucket".into(),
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
    } else if q.contains_key("restore") {
        "RestoreObject".into()
    } else if let Some((_, suffix)) = [
        ("acl", "Acl"),
        ("tagging", "Tagging"),
        ("attributes", "Attributes"),
        ("retention", "Retention"),
        ("legal-hold", "LegalHold"),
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
    let resources = if data {
        json!([{"type":if key.is_empty(){"AWS::S3::Bucket"}else{"AWS::S3::Object"},"ARN":format!("arn:{}:s3:::{bucket}{}",ctx.partition(),if key.is_empty(){String::new()}else{format!("/{key}")}),"accountId":ctx.account}])
    } else {
        Value::Null
    };
    crate::cloudtrail_capture::record(
        store,
        ctx,
        "s3",
        &action,
        read,
        resources,
        json!({"bucketName":bucket,"key":key}),
        error,
    )
}
