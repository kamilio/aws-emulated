//! Storage-class metadata and temporary access to archived object versions.
use super::*;

pub(super) const HEADER: &str = "x-amz-storage-class";

pub(super) fn class(headers: &BTreeMap<String, String>) -> &str {
    headers
        .get(HEADER)
        .map(String::as_str)
        .unwrap_or("STANDARD")
}

pub(super) fn normalize(value: &str) -> Result<String, Error> {
    let value = value.trim().to_ascii_uppercase();
    let value = if value.is_empty() { "STANDARD" } else { &value };
    if !matches!(
        value,
        "STANDARD"
            | "STANDARD_IA"
            | "ONEZONE_IA"
            | "INTELLIGENT_TIERING"
            | "GLACIER"
            | "DEEP_ARCHIVE"
            | "REDUCED_REDUNDANCY"
            | "GLACIER_IR"
            | "OUTPOSTS"
            | "SNOW"
            | "EXPRESS_ONEZONE"
    ) {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidStorageClass",
            "The storage class you specified is not valid",
        ));
    }
    Ok(value.into())
}

pub(super) fn readable(
    headers: &BTreeMap<String, String>,
    restored_until: Option<i64>,
    access_tier: Option<&str>,
) -> Result<(), Error> {
    if tiering::archived(access_tier) || (matches!(class(headers), "GLACIER" | "DEEP_ARCHIVE")
        && restored_until.is_none_or(|until| until <= now()))
    {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "InvalidObjectState",
            "The operation is not valid for the object's storage class",
        ));
    }
    Ok(())
}

pub(super) fn restore_header(object: &Object) -> Option<String> {
    object
        .restored_until
        .filter(|until| *until > now())
        .map(|until| {
            format!(
                "ongoing-request=\"false\", expiry-date=\"{}\"",
                http_date(until)
            )
        })
}

pub(super) fn listing(
    raw: &str,
    restored_until: Option<i64>,
    headers: &HeaderMap,
) -> Result<String, Error> {
    let stored: BTreeMap<String, String> = serde_json::from_str(raw)?;
    let mut result = field("StorageClass", class(&stored));
    if header(headers, "x-amz-optional-object-attributes")
        .split(',')
        .any(|s| s.trim() == "RestoreStatus")
        && let Some(until) = restored_until.filter(|until| *until > now())
    {
        result.push_str(&format!(
            "<RestoreStatus>{}{}</RestoreStatus>",
            field("IsRestoreInProgress", "false"),
            field("RestoreExpiryDate", &timestamp(until))
        ));
    }
    Ok(result)
}

fn malformed() -> Error {
    s3_error(
        StatusCode::BAD_REQUEST,
        "MalformedXML",
        "Invalid RestoreRequest XML",
    )
}

fn fields(node: roxmltree::Node<'_, '_>, allowed: &[&str]) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for child in node.children() {
        if child.is_text() && !child.text().unwrap_or_default().trim().is_empty() {
            return Err(malformed());
        }
        if child.is_element()
            && (!allowed.contains(&child.tag_name().name())
                || !seen.insert(child.tag_name().name()))
        {
            return Err(malformed());
        }
    }
    Ok(())
}

fn restore_days(body: &[u8], class: &str) -> Result<i64, Error> {
    let doc = xml(body)?;
    let root = doc.root_element();
    if !root.has_tag_name("RestoreRequest") {
        return Err(malformed());
    }
    fields(
        root,
        &["Days", "Tier", "GlacierJobParameters", "Description"],
    )?;
    for scalar in root.descendants().filter(|node| {
        node.is_element() && matches!(node.tag_name().name(), "Days" | "Tier" | "Description")
    }) {
        if scalar.children().any(|n| n.is_element()) {
            return Err(malformed());
        }
    }
    if let Some(parameters) = root
        .children()
        .find(|n| n.has_tag_name("GlacierJobParameters"))
    {
        fields(parameters, &["Tier"])?;
        if child_text(parameters, "Tier").is_none() {
            return Err(malformed());
        }
    }
    for tier in root.descendants().filter(|node| node.has_tag_name("Tier")) {
        if !matches!(tier.text(), Some("Standard" | "Bulk" | "Expedited")) {
            return Err(malformed());
        }
        if class == "DEEP_ARCHIVE" && tier.text() == Some("Expedited") {
            return Err(invalid(
                "Expedited retrievals are not supported for S3 Glacier Deep Archive",
            ));
        }
    }
    if class == "INTELLIGENT_TIERING" {
        if root.children().any(|n|n.has_tag_name("Days")) { return Err(invalid("Intelligent-Tiering restores must not specify Days")); }
        return Ok(0);
    }
    child_text(root, "Days")
        .and_then(|days| days.parse::<i64>().ok())
        .filter(|days| *days > 0 && *days <= i32::MAX as i64)
        .ok_or_else(malformed)
}

pub(super) fn restore(
    db: &Connection,
    method: &Method,
    bucket: &str,
    key: &str,
    config: &Value,
    query: &BTreeMap<String, String>,
    body: &[u8],
) -> Result<Response, Error> {
    if *method != Method::POST {
        return Err(Error::unsupported("S3 restore method"));
    }
    if [
        "acl",
        "tagging",
        "attributes",
        "retention",
        "legal-hold",
        "uploadId",
        "uploads",
        "partNumber",
    ]
    .iter()
    .any(|name| query.contains_key(*name))
    {
        return Err(invalid(
            "Object restore cannot be combined with another subresource",
        ));
    }
    let version = query.get("versionId").map(String::as_str);
    let object = load_object(db, bucket, key, version, false, None)?.ok_or_else(|| {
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
    if object.deleted {
        let mut result = error_response(s3_error(
            if version.is_some() { StatusCode::METHOD_NOT_ALLOWED } else { StatusCode::NOT_FOUND },
            if version.is_some() { "MethodNotAllowed" } else { "NoSuchKey" },
            "The requested version is a delete marker",
        ));
        result
            .headers_mut()
            .insert("x-amz-delete-marker", "true".parse().expect("header"));
        result.headers_mut().insert(
            "x-amz-version-id",
            object
                .version
                .parse()
                .map_err(|_| invalid("Invalid version"))?,
        );
        if version.is_some() {
            result.headers_mut().insert(
                "last-modified",
                http_date(object.modified)
                    .parse()
                    .map_err(|_| invalid("Invalid modification date"))?,
            );
        }
        return Ok(result);
    }
    let source = class(&object.headers);
    let days = restore_days(body, source)?;
    let emit = |change| notifications::emit(
        db, bucket, key, config, change, &object.version, Some((object.size, &object.etag)),
    );
    if class(&object.headers) == "INTELLIGENT_TIERING" && tiering::archived(object.access_tier.as_deref()) {
        let document=xml(body)?;
        if object.access_tier.as_deref()==Some("DEEP_ARCHIVE_ACCESS") && document.descendants().any(|n|n.has_tag_name("Tier")&&n.text()==Some("Expedited")) {return Err(invalid("Expedited retrievals are not supported for deep archive access"));}
        emit(notifications::Event::RestorePost(source))?;
        tiering::access(db,bucket,key,&object)?;
        emit(notifications::Event::RestoreCompleted(source, None))?;
        return response(StatusCode::ACCEPTED,&[],Vec::new());
    }
    if !matches!(class(&object.headers), "GLACIER" | "DEEP_ARCHIVE") {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "ObjectAlreadyInActiveTierError",
            "This operation is not valid for objects in the active storage tier",
        ));
    }
    // Floci's default completes restores immediately. Data stays in place; only
    // the selected version's temporary access window changes, rounded up to UTC midnight.
    let at = chrono::Utc::now();
    let expires = at
        .checked_add_signed(chrono::Duration::days(days))
        .ok_or_else(malformed)?;
    let until = (expires.timestamp().div_euclid(86400) + 1) * 86400;
    if chrono::DateTime::from_timestamp(until, 0).is_none() {
        return Err(malformed());
    }
    let active = object.restored_until.is_some_and(|expiry| expiry > at.timestamp());
    if !active {
        if object.restored_until.is_some() {
            emit(notifications::Event::Standard("ObjectRestore:Delete"))?;
        }
        emit(notifications::Event::RestorePost(source))?;
    }
    db.execute(
        "UPDATE s3_objects SET restored_until=?4 WHERE bucket=?1 AND key=?2 AND version=?3",
        params![bucket, key, object.version, until],
    )?;
    let status = if active {
        StatusCode::OK
    } else {
        emit(notifications::Event::RestoreCompleted(source, Some(until)))?;
        StatusCode::ACCEPTED
    };
    response(status, &[("x-amz-version-id", object.version)], Vec::new())
}

/// Clear expired temporary copies and enqueue their notifications atomically.
pub(super) fn expire_restores(db: &Connection) -> Result<(), Error> {
    let mut tx = db.unchecked_transaction()?;
    let rows = {
        let mut statement = tx.prepare(
            "SELECT id,bucket,key,version,coalesce(size,length(body)),etag FROM s3_objects WHERE restored_until IS NOT NULL AND restored_until<=?1 AND deleted=0 ORDER BY restored_until LIMIT 256",
        )?;
        statement
            .query_map([now()], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut failure = None;
    for (id, bucket, key, version, size, etag) in rows {
        let configuration: String = tx.query_row(
            "SELECT configuration FROM s3_buckets WHERE name=?1",
            [&bucket],
            |row| row.get(0),
        )?;
        let config: Value = serde_json::from_str(&configuration)?;
        let item = tx.savepoint()?;
        if let Err(error) = notifications::emit(
            &item,
            &bucket,
            &key,
            &config,
            notifications::Event::Standard("ObjectRestore:Delete"),
            &version,
            Some((size as usize, &etag)),
        ) {
            failure.get_or_insert(error);
            continue;
        }
        item.execute("UPDATE s3_objects SET restored_until=NULL WHERE id=?1", [id])?;
        item.commit()?;
    }
    tx.commit()?;
    failure.map_or(Ok(()), Err)
}
