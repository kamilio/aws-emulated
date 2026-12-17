use super::*;

pub(super) fn configure(
    bucket: &str,
    doc: &roxmltree::Document<'_>,
    headers: &HeaderMap,
    config: &mut Value,
) -> Result<(), Error> {
    let settings = doc.descendants().find(|n| n.has_tag_name("Bucket"));
    if !bucket.ends_with("--x-s3") && settings.is_none() {
        return Ok(());
    }
    let settings = settings.ok_or_else(|| invalid("Missing directory bucket configuration"))?;
    let location = doc
        .descendants()
        .find(|n| n.has_tag_name("Location"))
        .ok_or_else(|| invalid("Missing directory bucket location"))?;
    let zone = child_text(location, "Name")
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("Missing zone ID"))?;
    if child_text(settings, "Type") != Some("Directory")
        || child_text(settings, "DataRedundancy") != Some("SingleAvailabilityZone")
        || child_text(location, "Type") != Some("AvailabilityZone")
        || !bucket.ends_with(&format!("--{zone}--x-s3"))
        || bucket.contains('.')
        || header(headers, "x-amz-bucket-object-lock-enabled") == "true"
    {
        return Err(invalid("Invalid directory bucket configuration"));
    }
    config["directory_zone"] = json!(zone);
    Ok(())
}

fn check(headers: &HeaderMap, object: Option<&Object>) -> Result<(), Error> {
    let failed = || {
        s3_error(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "Rename condition failed",
        )
    };
    for name in ["if-modified-since", "if-unmodified-since"] {
        if headers.contains_key(name)
            && chrono::DateTime::parse_from_rfc2822(header(headers, name)).is_err()
        {
            return Err(invalid("Invalid rename condition date"));
        }
    }
    if object.is_none() && headers.contains_key("if-modified-since") {
        return Err(failed());
    }
    conditions(headers, object, true).map_err(|error| {
        if error.status == StatusCode::NOT_MODIFIED {
            failed()
        } else {
            error
        }
    })
}

pub(super) fn apply(
    db: &Connection,
    bucket: &str,
    key: &str,
    config: &Value,
    headers: &HeaderMap,
) -> Result<Response, Error> {
    let unsupported = |message| s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", message);
    if config.get("directory_zone").is_none() || config.get("versioning").is_some() {
        return Err(unsupported("RenameObject requires a directory bucket"));
    }
    let raw = decode(header(headers, "x-amz-rename-source"))?;
    let source = raw
        .trim_start_matches('/')
        .strip_prefix(bucket)
        .and_then(|s| s.strip_prefix('/'))
        .unwrap_or(&raw);
    if [key, source]
        .iter()
        .any(|s| s.is_empty() || s.ends_with('/') || s.len() > 1024)
        || source == key
    {
        return Err(unsupported(
            "Invalid source or destination for RenameObject",
        ));
    }
    let mut source_headers = HeaderMap::new();
    let mut request = vec![source, key];
    for name in [
        "if-match",
        "if-none-match",
        "if-modified-since",
        "if-unmodified-since",
    ] {
        let src = format!("x-amz-rename-source-{name}");
        if let Some(value) = headers.get(&src) {
            source_headers.insert(name, value.clone());
        }
        request.extend([header(headers, &src), header(headers, name)]);
    }
    let token = header(headers, "x-amz-client-token");
    if headers.contains_key("x-amz-client-token") {
        if !(1..=64).contains(&token.len()) || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid("Invalid client token"));
        }
        let request = STANDARD.encode(sha2::Sha256::digest(serde_json::to_vec(&request)?));
        // The receipt and the key update commit together. Failed conditions leave no receipt.
        if db.execute(
            "INSERT OR IGNORE INTO s3_renames(bucket,token,request) VALUES(?1,?2,?3)",
            params![bucket, token, request],
        )? == 0
        {
            let previous: String = db.query_row(
                "SELECT request FROM s3_renames WHERE bucket=?1 AND token=?2",
                params![bucket, token],
                |row| row.get(0),
            )?;
            if previous != request {
                return Err(s3_error(
                    StatusCode::BAD_REQUEST,
                    "IdempotentParameterMismatch",
                    "Client token already used for another rename",
                ));
            }
            return response(StatusCode::OK, &[], Vec::new());
        }
    }
    let object = load_object(db, bucket, source, None, false, None)?
        .filter(|o| !o.deleted)
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "Source object does not exist",
            )
        })?;
    if storage::class(&object.headers) != "EXPRESS_ONEZONE" {
        return Err(unsupported("RenameObject requires EXPRESS_ONEZONE"));
    }
    if object
        .headers
        .get("x-amz-server-side-encryption")
        .is_some_and(|s| s == "aws:kms")
        && !object
            .headers
            .get("x-amz-server-side-encryption-bucket-key-enabled")
            .is_some_and(|s| s == "true")
    {
        return Err(unsupported(
            "Cannot rename an object with key-specific encryption context",
        ));
    }
    check(&source_headers, Some(&object))?;
    let destination = load_object(db, bucket, key, None, false, None)?;
    check(headers, destination.as_ref())?;
    db.execute(
        "DELETE FROM s3_objects WHERE bucket=?1 AND key=?2",
        params![bucket, key],
    )?;
    db.execute(
        "UPDATE s3_objects SET key=?3 WHERE bucket=?1 AND key=?2",
        params![bucket, source, key],
    )?;
    response(StatusCode::OK, &[], Vec::new())
}
