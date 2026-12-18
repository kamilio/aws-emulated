use super::*;

pub(super) struct Upload {
    key: String,
    pub(super) headers: BTreeMap<String, String>,
    tags: String,
    algorithm: String,
    algorithm_explicit: bool,
    checksum_type: String,
}

pub(super) fn load(db: &Connection, bucket: &str, key: &str, id: &str) -> Result<Upload, Error> {
    let row=db.query_row("SELECT key,headers,tags,algorithm,checksum_type,algorithm_explicit FROM s3_uploads WHERE bucket=?1 AND id=?2 AND key=?3",params![bucket,id,key],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,bool>(5)?))).optional()?.ok_or_else(||s3_error(StatusCode::NOT_FOUND,"NoSuchUpload","The specified multipart upload does not exist"))?;
    Ok(Upload {
        key: row.0,
        headers: serde_json::from_str(&row.1)?,
        tags: row.2,
        algorithm: row.3,
        checksum_type: row.4,
        algorithm_explicit: row.5,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn object(
    db: &Connection,
    method: &Method,
    bucket: &str,
    key: &str,
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
    config: &Value,
    body: &[u8],
    prepared: Option<&encryption::Prepared>,
) -> Result<Response, Error> {
    if query.contains_key("uploads") && method == Method::POST {
        acl::upload(db, bucket, config, headers)?;
        let mut metadata = metadata(db, bucket, headers, config, prepared)?;
        // Keep the original ACL request so completion rechecks current ownership
        // and public-access settings. These fields never become object headers.
        for name in headers.keys().filter(|name| acl::is_header(name.as_str())) {
            let values = headers.get_all(name).iter().map(|v| v.to_str()
                .map_err(|_| invalid("Invalid ACL header"))).collect::<Result<Vec<_>, _>>()?;
            metadata.insert(name.to_string(), values.join(","));
        }
        let tags = tag_header(header(headers, "x-amz-tagging"))?;
        let algorithm = match header(headers, "x-amz-checksum-algorithm") {
            "" => "crc64nvme",
            value => value,
        };
        let algorithm = algorithm.to_ascii_lowercase();
        digest(&algorithm, &[])?;
        let checksum_type = match header(headers, "x-amz-checksum-type") {
            "" => {
                if algorithm == "crc64nvme" {
                    "FULL_OBJECT"
                } else {
                    "COMPOSITE"
                }
            }
            value => value,
        };
        if !matches!(checksum_type, "FULL_OBJECT" | "COMPOSITE")
            || checksum_type == "FULL_OBJECT" && matches!(algorithm.as_str(), "sha1" | "sha256")
            || checksum_type == "COMPOSITE" && algorithm == "crc64nvme"
        {
            return Err(invalid(
                "The checksum type is not supported by this algorithm",
            ));
        }
        let id = uuid::Uuid::new_v4().to_string();
        db.execute("INSERT INTO s3_uploads(id,bucket,key,created,headers,tags,algorithm,checksum_type,algorithm_explicit) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![id,bucket,key,now(),serde_json::to_string(&metadata)?,tags,algorithm,checksum_type,!header(headers,"x-amz-checksum-algorithm").is_empty()])?;
        let mut response = xml_response(
            StatusCode::OK,
            "InitiateMultipartUploadResult",
            &format!(
                "{}{}{}",
                field("Bucket", bucket),
                field("Key", key),
                field("UploadId", &id)
            ),
        );
        for (name, value) in metadata
            .iter()
            .filter(|(name, _)| name.starts_with("x-amz-server-side-encryption"))
        {
            response.headers_mut().insert(
                axum::http::HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| invalid("Invalid encryption header"))?,
                value
                    .parse()
                    .map_err(|_| invalid("Invalid encryption header"))?,
            );
        }
        response.headers_mut().insert(
            "x-amz-checksum-algorithm",
            algorithm
                .to_ascii_uppercase()
                .parse()
                .expect("checksum algorithm"),
        );
        response.headers_mut().insert(
            "x-amz-checksum-type",
            checksum_type.parse().expect("checksum type"),
        );
        return Ok(response);
    }
    let id = query
        .get("uploadId")
        .ok_or_else(|| invalid("Missing uploadId"))?;
    let upload = load(db, bucket, key, id)?;
    if method == Method::DELETE {
        db.execute("DELETE FROM s3_uploads WHERE id=?1", [id])?;
        return response(StatusCode::NO_CONTENT, &[], Vec::new());
    }
    if method == Method::PUT {
        let copied = headers
            .contains_key("x-amz-copy-source")
            .then(|| copy_source(db, bucket, headers, true, prepared))
            .transpose()?;
        let body = if let Some(source) = &copied {
            if let Some(range) = headers.get("x-amz-copy-source-range") {
                if source.size < 5 * 1024 * 1024 {
                    return Err(s3_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidRequest",
                        "The copy source is too small for a byte-range copy",
                    ));
                }
                let (start, end) = range
                    .to_str()
                    .ok()
                    .and_then(|value| value.strip_prefix("bytes="))
                    .and_then(|value| value.split_once('-'))
                    .and_then(|(start, end)| {
                        Some((start.parse::<usize>().ok()?, end.parse::<usize>().ok()?))
                    })
                    .filter(|(start, end)| start <= end && *end < source.size)
                    .ok_or_else(|| {
                        invalid("Copy range must be bytes=first-last within the source object")
                    })?;
                &source.body[start..=end]
            } else {
                source.body.as_slice()
            }
        } else {
            body
        };
        let part = query
            .get("partNumber")
            .and_then(|s| s.parse::<i32>().ok())
            .filter(|n| (1..=10000).contains(n))
            .ok_or_else(|| invalid("partNumber must be between 1 and 10000"))?;
        let checksum = digest(&upload.algorithm, body)?;
        let checksum_header = format!("x-amz-checksum-{}", upload.algorithm);
        let mut supplied = false;
        for algorithm in ["sha256", "sha1", "crc32", "crc32c", "crc64nvme"] {
            let name = format!("x-amz-checksum-{algorithm}");
            if headers.contains_key(&name) {
                supplied = true;
                if header(headers, &name) != digest(algorithm, body)? {
                    return Err(s3_error(
                        StatusCode::BAD_REQUEST,
                        "BadDigest",
                        "The part checksum does not match",
                    ));
                }
            }
        }
        if upload.algorithm_explicit && supplied && !headers.contains_key(&checksum_header) {
            return Err(invalid("Part checksum algorithm differs from the upload"));
        }
        // Concrete checksum headers take precedence over the SDK's helper hint.
        if !header(headers, "x-amz-sdk-checksum-algorithm").is_empty() && !supplied {
            return Err(invalid(
                "ChecksumAlgorithm requires a checksum or decoded checksum trailer",
            ));
        }
        if !header(headers, "content-md5").is_empty()
            && header(headers, "content-md5") != STANDARD.encode(Md5::digest(body))
        {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "BadDigest",
                "Content-MD5 does not match the part",
            ));
        }
        let etag = format!("\"{:x}\"", Md5::digest(body));
        let encrypted = encryption::encode(db, bucket, key, &upload.headers, body, prepared)?;
        let modified = now();
        db.execute("INSERT INTO s3_upload_parts(upload_id,number,body,etag,checksum,modified,size) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(upload_id,number) DO UPDATE SET body=excluded.body,etag=excluded.etag,checksum=excluded.checksum,modified=excluded.modified,size=excluded.size",params![id,part,encrypted.as_deref().unwrap_or(body),etag,checksum,modified,body.len() as i64])?;
        let mut response = if let Some(source) = &copied {
            let mut response = xml_response(
                StatusCode::OK,
                "CopyPartResult",
                &format!(
                    "{}{}{}",
                    field("ETag", &etag),
                    field("LastModified", &timestamp(modified)),
                    field(
                        checksum_field(&checksum_header).expect("supported checksum"),
                        &checksum
                    )
                ),
            );
            if source.version != "null" {
                response.headers_mut().insert(
                    "x-amz-copy-source-version-id",
                    source
                        .version
                        .parse()
                        .map_err(|_| invalid("Invalid source version"))?,
                );
            }
            response
        } else {
            response(StatusCode::OK, &[], Vec::new())?
        };
        let mut result = vec![("etag", etag), (checksum_header.as_str(), checksum)];
        result.extend(
            upload
                .headers
                .iter()
                .filter(|(name, _)| {
                    name.starts_with("x-amz-server-side-encryption")
                        && name.as_str() != encryption::CONTEXT
                })
                .map(|(name, value)| (name.as_str(), value.clone())),
        );
        for (name, value) in result {
            response.headers_mut().insert(
                axum::http::HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| invalid("Invalid response header"))?,
                value
                    .parse()
                    .map_err(|_| invalid("Invalid response header"))?,
            );
        }
        return Ok(response);
    }
    if method == Method::GET {
        return list_parts(db, bucket, id, &upload, query);
    }
    if method != Method::POST {
        return Err(Error::unsupported("S3 multipart method"));
    }
    let mut acl_headers = HeaderMap::new();
    for (name, value) in upload.headers.iter().filter(|(name, _)| acl::is_header(name)) {
        acl_headers.insert(
            axum::http::HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid("Invalid stored ACL header"))?,
            value.parse().map_err(|_| invalid("Invalid stored ACL header"))?,
        );
    }
    let acl = acl::upload(db, bucket, config, &acl_headers)?;
    if !header(headers, "x-amz-checksum-type").is_empty()
        && header(headers, "x-amz-checksum-type") != upload.checksum_type
    {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "ChecksumType differs from the initiated upload",
        ));
    }
    let document = xml(body)?;
    let requested = document
        .descendants()
        .filter(|n| n.has_tag_name("Part"))
        .collect::<Vec<_>>();
    if requested.is_empty() || requested.len() > 10000 {
        return Err(invalid("CompleteMultipartUpload requires 1 to 10000 parts"));
    }
    let existing = load_object(db, bucket, key, None, false, None)?;
    conditions(headers, existing.as_ref().filter(|o| !o.deleted), false)?;
    let mut data = Vec::new();
    let mut part_checksums = Vec::new();
    let mut part_md5 = Vec::new();
    let mut parts = Vec::new();
    let mut previous = 0;
    for (index, entry) in requested.iter().enumerate() {
        let number = child_text(*entry, "PartNumber")
            .and_then(|s| s.parse::<i32>().ok())
            .filter(|n| (1..=10000).contains(n))
            .ok_or_else(|| invalid("Invalid part number"))?;
        if config.get("directory_zone").is_some() && number != previous + 1 {
            return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidPartOrder",
                "Directory bucket parts must be numbered consecutively starting at 1"));
        }
        if number <= previous {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "InvalidPartOrder",
                "Parts must be in ascending order",
            ));
        }
        previous = number;
        let (body, etag, checksum): (Vec<u8>, String, String) = db
            .query_row(
                "SELECT body,etag,checksum FROM s3_upload_parts WHERE upload_id=?1 AND number=?2",
                params![id, number],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| {
                s3_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidPart",
                    "The specified part does not exist",
                )
            })?;
        let body = encryption::decode(db, bucket, key, &upload.headers, body, prepared)?;
        if child_text(*entry, "ETag")
            .is_none_or(|value| value.trim_matches('"') != etag.trim_matches('"'))
        {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "InvalidPart",
                "The specified ETag does not match the part",
            ));
        }
        let mut supplied = false;
        for algorithm in ["sha256", "sha1", "crc32", "crc32c", "crc64nvme"] {
            let field =
                checksum_field(&format!("x-amz-checksum-{algorithm}")).expect("supported checksum");
            if let Some(expected) = child_text(*entry, field) {
                supplied = true;
                if upload.algorithm_explicit && algorithm != upload.algorithm {
                    return Err(s3_error(
                        StatusCode::BAD_REQUEST,
                        "BadDigest",
                        "The part checksum algorithm differs from the upload",
                    ));
                }
                if expected != digest(algorithm, &body)? {
                    return Err(s3_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidPart",
                        "The specified checksum does not match the part",
                    ));
                }
            }
        }
        if upload.algorithm_explicit && upload.checksum_type == "COMPOSITE" && !supplied {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Composite uploads require a checksum for each completed part",
            ));
        }
        if index + 1 < requested.len() && body.len() < 5 * 1024 * 1024 {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "EntityTooSmall",
                "All parts except the last must be at least 5 MiB",
            ));
        }
        if data.len() + body.len() > 128 * 1024 * 1024 {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "EntityTooLarge",
                "This build buffers multipart objects and limits them to 128 MiB",
            ));
        }
        part_md5.extend_from_slice(&Md5::digest(&body));
        part_checksums.extend_from_slice(
            &STANDARD
                .decode(&checksum)
                .map_err(|_| Error::internal("Invalid stored checksum"))?,
        );
        parts.push((number, body.len() as i64, checksum));
        data.extend(body);
    }
    let etag = format!("\"{:x}-{}\"", Md5::digest(part_md5), parts.len());
    let checksum = if upload.checksum_type == "COMPOSITE" {
        format!(
            "{}-{}",
            digest(&upload.algorithm, &part_checksums)?,
            parts.len()
        )
    } else {
        digest(&upload.algorithm, &data)?
    };
    let checksum_header = format!("x-amz-checksum-{}", upload.algorithm);
    for algorithm in ["sha256", "sha1", "crc32", "crc32c", "crc64nvme"] {
        let name = format!("x-amz-checksum-{algorithm}");
        if headers.contains_key(&name) {
            let expected = header(headers, &name);
            let matches = algorithm == upload.algorithm
                && (expected == checksum
                    || upload.checksum_type == "COMPOSITE"
                        && Some(expected) == checksum.rsplit_once('-').map(|(value, _)| value));
            if !matches {
                return Err(s3_error(
                    StatusCode::BAD_REQUEST,
                    "BadDigest",
                    "The supplied object checksum does not match",
                ));
            }
        }
    }
    if headers.contains_key("x-amz-mp-object-size")
        && header(headers, "x-amz-mp-object-size")
            .parse::<usize>()
            .ok()
            != Some(data.len())
    {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "MpuObjectSize differs from the assembled object size",
        ));
    }
    let mut stored = upload.headers;
    stored.retain(|name, _| !acl::is_header(name));
    stored.insert(checksum_header.clone(), checksum.clone());
    stored.insert("x-amz-checksum-type".into(), upload.checksum_type.clone());
    let modified = now();
    object_lock::defaults(config, &mut stored, modified)?;
    let version = write_object(
        db,
        bucket,
        key,
        config,
        &data,
        &etag,
        &stored,
        &upload.tags,
        Some(&acl),
        modified,
        prepared,
    )?;
    let object_id = db.last_insert_rowid();
    for (number, size, checksum) in &parts {
        db.execute(
            "INSERT INTO s3_object_parts(object_id,number,size,checksum) VALUES(?1,?2,?3,?4)",
            params![object_id, number, size, checksum],
        )?;
    }
    db.execute("DELETE FROM s3_uploads WHERE id=?1", [id])?;
    notifications::emit(
        db,
        bucket,
        key,
        config,
        notifications::Event::Standard("ObjectCreated:CompleteMultipartUpload"),
        &version,
        Some((data.len(), &etag)),
    )?;
    let mut response = xml_response(
        StatusCode::OK,
        "CompleteMultipartUploadResult",
        &format!(
            "{}{}{}{}{}",
            field("Bucket", bucket),
            field("Key", key),
            field("ETag", &etag),
            field(
                checksum_field(&checksum_header).expect("supported algorithm"),
                &checksum
            ),
            field("ChecksumType", &upload.checksum_type)
        ),
    );
    if let Some(expiration) = lifecycle::header(config, key, data.len(), &upload.tags, modified)? {
        response.headers_mut().insert(
            "x-amz-expiration",
            expiration
                .parse()
                .map_err(|_| invalid("Invalid expiration header"))?,
        );
    }
    response.headers_mut().insert(
        "x-amz-checksum-type",
        upload.checksum_type.parse().expect("checksum type"),
    );
    for (name, value) in stored.iter().filter(|(name, _)| {
        name.starts_with("x-amz-server-side-encryption") && name.as_str() != encryption::CONTEXT
    }) {
        response.headers_mut().insert(
            axum::http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| invalid("Invalid encryption header"))?,
            value
                .parse()
                .map_err(|_| invalid("Invalid encryption header"))?,
        );
    }
    if config.get("versioning").is_some() {
        response
            .headers_mut()
            .insert("x-amz-version-id", version.parse().expect("version ID"));
    }
    Ok(response)
}

fn list_parts(
    db: &Connection,
    bucket: &str,
    id: &str,
    upload: &Upload,
    query: &BTreeMap<String, String>,
) -> Result<Response, Error> {
    let marker = query
        .get("part-number-marker")
        .map(|s| s.parse::<i32>())
        .transpose()
        .map_err(|_| invalid("Invalid part-number-marker"))?
        .unwrap_or(0);
    let max = query
        .get("max-parts")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| invalid("Invalid max-parts"))?
        .unwrap_or(1000)
        .min(1000);
    let mut statement=db.prepare("SELECT number,etag,COALESCE(size,length(body)),checksum,modified FROM s3_upload_parts WHERE upload_id=?1 AND number>?2 ORDER BY number")?;
    let rows = statement
        .query_map(params![id, marker], |r| {
            Ok((
                r.get::<_, i32>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let truncated = max > 0 && rows.len() > max;
    let mut content = format!(
        "{}{}{}{}{}{}{}",
        field("Bucket", bucket),
        field("Key", &upload.key),
        field("UploadId", id),
        field("PartNumberMarker", &marker.to_string()),
        field("MaxParts", &max.to_string()),
        field("IsTruncated", if truncated { "true" } else { "false" }),
        field("ChecksumAlgorithm", &upload.algorithm.to_ascii_uppercase())
    );
    content.push_str(&field("StorageClass", storage::class(&upload.headers)));
    for (index, (number, etag, size, checksum, modified)) in rows.into_iter().take(max).enumerate()
    {
        content.push_str(&format!(
            "<Part>{}{}{}{}{}</Part>",
            field("PartNumber", &number.to_string()),
            field("ETag", &etag),
            field("Size", &size.to_string()),
            field("LastModified", &timestamp(modified)),
            field(
                checksum_field(&format!("x-amz-checksum-{}", upload.algorithm)).expect("algorithm"),
                &checksum
            )
        ));
        if truncated && index + 1 == max {
            content.push_str(&field("NextPartNumberMarker", &number.to_string()));
        }
    }
    Ok(xml_response(StatusCode::OK, "ListPartsResult", &content))
}

pub(super) fn list(
    db: &Connection,
    bucket: &str,
    query: &BTreeMap<String, String>,
    config: &Value,
) -> Result<Response, Error> {
    let directory = config.get("directory_zone").is_some();
    let delimiter = query
        .get("delimiter")
        .map(String::as_str)
        .unwrap_or_default();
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
    let prefix = query.get("prefix").map(String::as_str).unwrap_or_default();
    let supplied = query.get("key-marker").map(String::as_str).unwrap_or_default();
    let cursor;
    let (marker, id_marker) = if directory && !supplied.is_empty() {
        let bad = || invalid("Invalid directory upload marker");
        let raw = URL_SAFE_NO_PAD.decode(supplied.strip_prefix("mpu.").ok_or_else(bad)?).map_err(|_| bad())?;
        cursor = serde_json::from_slice::<[String; 5]>(&raw).map_err(|_| bad())?;
        if cursor[0] != config["identity"] || cursor[1] != prefix || cursor[2] != delimiter {
            return Err(bad());
        }
        (cursor[3].as_str(), cursor[4].as_str())
    } else {
        (supplied, query.get("upload-id-marker").map(String::as_str).unwrap_or_default())
    };
    let max = query
        .get("max-uploads")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| invalid("Invalid max-uploads"))?
        .unwrap_or(1000)
        .min(1000);
    let mut statement =
        db.prepare("SELECT id,key,created,headers FROM s3_uploads WHERE bucket=?1 AND key>=?2 ORDER BY key,id")?;
    let rows = statement
        .query_map([bucket, prefix.max(marker)], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
    let mut entries = vec![];
    let mut prefixes = BTreeSet::new();
    for row in rows {
        if entries.len() > max || max == 0 { break; }
        let (id, key, created, headers) = row?;
        let Some(suffix) = key.strip_prefix(prefix) else {
            break;
        };
        if !delimiter.is_empty()
            && let Some(position) = suffix.find(delimiter)
        {
            let common = &key[..prefix.len() + position + delimiter.len()];
            if common > marker && prefixes.insert(common.to_owned()) {
                entries.push((common.to_owned(), None));
            }
        } else if key.as_str() > marker
            || key == marker && !id_marker.is_empty() && id.as_str() > id_marker
        {
            entries.push((key, Some((id, created, headers))));
        }
    }
    let truncated = max > 0 && entries.len() > max;
    let mut content = format!(
        "{}{}{}{}{}{}",
        field("Bucket", bucket),
        field("Prefix", &encode(prefix)),
        field("KeyMarker", &encode(supplied)),
        if directory { String::new() } else { field("UploadIdMarker", id_marker) },
        field("MaxUploads", &max.to_string()),
        field("IsTruncated", if truncated { "true" } else { "false" })
    );
    if query.contains_key("delimiter") {
        content.push_str(&field("Delimiter", &encode(delimiter)));
    }
    if query.contains_key("encoding-type") {
        content.push_str(&field("EncodingType", "url"));
    }
    for (index, (key, upload)) in entries.into_iter().take(max).enumerate() {
        if truncated && index + 1 == max {
            let upload_id = upload.as_ref().map_or("", |v| v.0.as_str());
            if directory {
                let cursor = json!([config["identity"], prefix, delimiter, key, upload_id]);
                let token = URL_SAFE_NO_PAD.encode(cursor.to_string());
                content.push_str(&field("NextKeyMarker", &format!("mpu.{token}")));
            } else {
                content.push_str(&field("NextKeyMarker", &encode(&key)));
                content.push_str(&field("NextUploadIdMarker", upload_id));
            }
        }
        if let Some((id, created, headers)) = upload {
            content.push_str(&format!(
                "<Upload>{}{}{}{}</Upload>",
                field("Key", &encode(&key)),
                field("UploadId", &id),
                field("Initiated", &timestamp(created)),
                field("StorageClass", storage::class(&serde_json::from_str(&headers)?))
            ));
        } else {
            content.push_str(&format!(
                "<CommonPrefixes>{}</CommonPrefixes>",
                field("Prefix", &encode(&key))
            ));
        }
    }
    Ok(xml_response(
        StatusCode::OK,
        "ListMultipartUploadsResult",
        &content,
    ))
}

pub(super) fn attributes(
    db: &Connection,
    bucket: &str,
    key: &str,
    version: &str,
    headers: &HeaderMap,
) -> Result<String, Error> {
    if !header(headers, "x-amz-object-attributes")
        .split(',')
        .any(|s| s.trim() == "ObjectParts")
    {
        return Ok(String::new());
    }
    let marker = header(headers, "x-amz-part-number-marker")
        .parse::<i32>()
        .unwrap_or(0);
    let max = header(headers, "x-amz-max-parts")
        .parse::<usize>()
        .unwrap_or(1000)
        .min(1000);
    let mut statement=db.prepare("SELECT p.number,p.size,p.checksum,o.headers FROM s3_object_parts p JOIN s3_objects o ON o.id=p.object_id WHERE o.bucket=?1 AND o.key=?2 AND o.version=?3 ORDER BY p.number")?;
    let rows = statement
        .query_map(params![bucket, key, version], |r| {
            Ok((
                r.get::<_, i32>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        return Ok(String::new());
    }
    let total = rows.len();
    let rows = rows
        .into_iter()
        .filter(|(number, _, _, _)| *number > marker)
        .collect::<Vec<_>>();
    let truncated = max > 0 && rows.len() > max;
    let mut content = format!(
        "<ObjectParts>{}{}{}{}",
        field("PartsCount", &total.to_string()),
        field("PartNumberMarker", &marker.to_string()),
        field("MaxParts", &max.to_string()),
        field("IsTruncated", if truncated { "true" } else { "false" })
    );
    for (index, (number, size, checksum, headers)) in rows.into_iter().take(max).enumerate() {
        let headers: BTreeMap<String, String> = serde_json::from_str(&headers)?;
        let field_name = headers
            .keys()
            .filter_map(|name| checksum_field(name))
            .find(|name| *name != "ChecksumType")
            .ok_or_else(|| Error::internal("Missing multipart checksum algorithm"))?;
        content.push_str(&format!(
            "<Part>{}{}{}</Part>",
            field("PartNumber", &number.to_string()),
            field("Size", &size.to_string()),
            field(field_name, &checksum)
        ));
        if truncated && index + 1 == max {
            content.push_str(&field("NextPartNumberMarker", &number.to_string()));
        }
    }
    content.push_str("</ObjectParts>");
    Ok(content)
}

pub(super) fn part_range(
    db: &Connection,
    bucket: &str,
    key: &str,
    version: &str,
    number: i32,
    object_size: usize,
) -> Result<(usize, usize, Option<usize>), Error> {
    let mut statement = db.prepare("SELECT p.number,p.size FROM s3_object_parts p JOIN s3_objects o ON o.id=p.object_id WHERE o.bucket=?1 AND o.key=?2 AND o.version=?3 ORDER BY p.number")?;
    let parts = statement
        .query_map(params![bucket, key, version], |row| {
            Ok((row.get::<_, i32>(0)?, row.get::<_, i64>(1)? as usize))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if parts.is_empty() && number == 1 && object_size > 0 {
        return Ok((0, object_size - 1, None));
    }
    let count = parts.len();
    let mut offset = 0;
    for (part, size) in parts {
        if part == number && size > 0 {
            return Ok((offset, offset + size - 1, Some(count)));
        }
        offset += size;
    }
    Err(s3_error(
        StatusCode::RANGE_NOT_SATISFIABLE,
        "InvalidPartNumber",
        "The requested part does not exist",
    ))
}
