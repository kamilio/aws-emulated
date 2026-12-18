//! Version-owned annotation payloads; object deletion cascades through the store.
use super::*;

pub(super) struct Annotation {
    name: String,
    body: Vec<u8>,
    modified: i64,
    etag: String,
    headers: BTreeMap<String, String>,
}
fn object_id(db: &Connection, bucket: &str, key: &str, version: &str) -> Result<i64, Error> {
    Ok(db.query_row(
        "SELECT id FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",
        params![bucket, key, version],
        |r| r.get(0),
    )?)
}
fn valid_name(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 512
        || !name
            .chars()
            .all(|c| c.is_alphabetic() || c.is_ascii_digit() || "_.-".contains(c))
        || ["aws", "s3"]
            .iter()
            .any(|prefix| name.to_ascii_lowercase().starts_with(prefix))
    {
        return Err(invalid("Invalid annotation name"));
    }
    Ok(())
}
fn encryption_headers(parent: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut headers: BTreeMap<_, _> = parent
        .iter()
        .filter(|(key, _)| key.starts_with("x-amz-server-side-encryption"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    headers
        .entry("x-amz-server-side-encryption".into())
        .or_insert("AES256".into());
    headers
}
#[allow(clippy::too_many_arguments)]
fn persist(
    db: &Connection,
    bucket: &str,
    key: &str,
    id: i64,
    parent: &BTreeMap<String, String>,
    annotation: &Annotation,
    prepared: Option<&encryption::Prepared>,
) -> Result<(), Error> {
    let mut headers = encryption_headers(parent);
    headers.extend(
        annotation
            .headers
            .iter()
            .filter(|(k, _)| k.starts_with("x-amz-checksum-"))
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    let encrypted = encryption::encode(db, bucket, key, &headers, &annotation.body, prepared)?;
    db.execute("INSERT INTO s3_annotations(object_id,name,body,size,modified,etag,headers) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(object_id,name) DO UPDATE SET body=excluded.body,size=excluded.size,modified=excluded.modified,etag=excluded.etag,headers=excluded.headers",params![id,annotation.name,encrypted.as_deref().unwrap_or(&annotation.body),annotation.body.len() as i64,annotation.modified,annotation.etag,serde_json::to_string(&headers)?])?;
    Ok(())
}
pub(super) struct CopySource {
    bucket: String,
    key: String,
    id: i64,
    staged: bool,
}
pub(super) fn snapshot(
    db: &Connection,
    headers: &HeaderMap,
    destination_bucket: &str,
    destination_key: &str,
    source: &Object,
) -> Result<Option<CopySource>, Error> {
    let directive = if headers.contains_key("x-amz-object-annotation-directive") {
        header(headers, "x-amz-object-annotation-directive")
    } else {
        header(headers, "x-amz-annotation-directive")
    };
    if !matches!(directive, "" | "COPY" | "EXCLUDE") {
        return Err(invalid("Invalid annotation directive"));
    }
    if directive == "EXCLUDE" {
        return Ok(None);
    }
    let (bucket, key, _) = copy_location(headers)?;
    let id = object_id(db, &bucket, &key, &source.version)?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM s3_annotations WHERE object_id=?1)",
        [id],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let staged = bucket == destination_bucket && key == destination_key && source.version == "null";
    if staged {
        // Keep self-copy payloads on disk inside this transaction while write_object
        // replaces the null version and cascades its annotations. Rollback removes it.
        db.execute(
            "CREATE TABLE s3_annotation_copy AS SELECT * FROM s3_annotations WHERE object_id=?1",
            [id],
        )?;
    }
    Ok(Some(CopySource {
        bucket,
        key,
        id,
        staged,
    }))
}
pub(super) fn copy(
    db: &Connection,
    bucket: &str,
    key: &str,
    version: &str,
    source: Option<&CopySource>,
    parent_headers: &BTreeMap<String, String>,
    prepared: Option<&encryption::Prepared>,
) -> Result<(), Error> {
    let Some(source) = source else {
        return Ok(());
    };
    let id = object_id(db, bucket, key, version)?;
    let table = if source.staged {
        "s3_annotation_copy"
    } else {
        "s3_annotations"
    };
    let mut stmt = db.prepare(&format!(
        "SELECT name,body,etag,headers FROM {table} WHERE object_id=?1"
    ))?;
    let rows = stmt.query_map([source.id], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, Vec<u8>>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })?;
    for row in rows {
        let (name, body, etag, raw) = row?;
        let headers = serde_json::from_str(&raw)?;
        let annotation = Annotation {
            name,
            body: encryption::decode(db, &source.bucket, &source.key, &headers, body, prepared)?,
            modified: now(),
            etag,
            headers,
        };
        persist(db, bucket, key, id, parent_headers, &annotation, prepared)?;
    }
    drop(stmt);
    if source.staged {
        db.execute("DROP TABLE s3_annotation_copy", [])?;
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    db: &Connection,
    method: &Method,
    bucket: &str,
    key: &str,
    config: &Value,
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
    body: &[u8],
    prepared: Option<&encryption::Prepared>,
) -> Result<Response, Error> {
    let version = query.get("versionId").map(String::as_str);
    let parent = load_object(db, bucket, key, version, false, prepared)?.ok_or_else(|| {
        s3_error(
            StatusCode::NOT_FOUND,
            if version.is_some() {
                "NoSuchVersion"
            } else {
                "NoSuchKey"
            },
            "Object does not exist",
        )
    })?;
    if parent.deleted {
        let mut response = error_response(s3_error(
            if version.is_some() {
                StatusCode::METHOD_NOT_ALLOWED
            } else {
                StatusCode::NOT_FOUND
            },
            "NoSuchKey",
            "Annotations cannot be attached to delete markers",
        ));
        response
            .headers_mut()
            .insert("x-amz-delete-marker", "true".parse().unwrap());
        return Ok(response);
    }
    let id = object_id(db, bucket, key, &parent.version)?;
    let response_headers = vec![("x-amz-object-version-id", parent.version.clone())];
    if *method == Method::GET && !query.contains_key("annotationName") {
        return list(db, bucket, key, id, &parent.version, query);
    }
    let name = query
        .get("annotationName")
        .ok_or_else(|| invalid("annotationName is required"))?;
    valid_name(name)?;
    if matches!(*method, Method::PUT | Method::DELETE) {
        let expected = header(headers, "x-amz-object-if-match");
        if !expected.is_empty()
            && expected != "*"
            && expected.trim_matches('"') != parent.etag.trim_matches('"')
        {
            return Err(s3_error(
                StatusCode::PRECONDITION_FAILED,
                "PreconditionFailed",
                "Object ETag does not match",
            ));
        }
    }
    match *method {
        Method::PUT => {
            if body.is_empty() || body.len() > 1024 * 1024 {
                return Err(invalid("Annotation payload must contain 1 byte to 1 MiB"));
            }
            if std::str::from_utf8(body).is_err() {
                return Err(s3_error(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "UnsupportedMediaType",
                    "Annotation payload must be valid UTF-8",
                ));
            }
            let exists: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM s3_annotations WHERE object_id=?1 AND name=?2)",
                params![id, name],
                |r| r.get(0),
            )?;
            if exists {
                object_lock::protect(&parent, object_lock::bypass(headers)?)?;
            }
            if !exists
                && db.query_row(
                    "SELECT count(*) FROM s3_annotations WHERE object_id=?1",
                    [id],
                    |r| r.get::<_, i64>(0),
                )? >= 1000
            {
                return Err(s3_error(
                    StatusCode::BAD_REQUEST,
                    "TooManyAnnotations",
                    "An object version can have at most 1000 annotations",
                ));
            }
            let mut stored = encryption_headers(&parent.headers);
            for algorithm in [
                "crc32",
                "crc32c",
                "crc64nvme",
                "sha1",
                "sha256",
                "sha512",
                "md5",
                "xxhash64",
                "xxhash3",
                "xxhash128",
            ] {
                let key = format!("x-amz-checksum-{algorithm}");
                if headers.contains_key(&key) {
                    let actual = digest(algorithm, body)?;
                    if header(headers, &key) != actual {
                        return Err(s3_error(
                            StatusCode::BAD_REQUEST,
                            "BadDigest",
                            "Annotation checksum does not match",
                        ));
                    }
                    stored.insert(key, actual);
                }
            }
            let supplied = header(headers, "content-md5");
            if !supplied.is_empty() && supplied != digest("md5", body)? {
                return Err(s3_error(
                    StatusCode::BAD_REQUEST,
                    "BadDigest",
                    "Content-MD5 does not match",
                ));
            }
            let algorithm = header(headers, "x-amz-sdk-checksum-algorithm").to_ascii_lowercase();
            if !algorithm.is_empty() {
                stored.insert(
                    format!("x-amz-checksum-{algorithm}"),
                    digest(&algorithm, body)?,
                );
            }
            if !stored.keys().any(|k| k.starts_with("x-amz-checksum-")) {
                stored.insert(
                    "x-amz-checksum-crc64nvme".into(),
                    digest("crc64nvme", body)?,
                );
            }
            stored.insert("x-amz-checksum-type".into(), "FULL_OBJECT".into());
            let annotation = Annotation {
                name: name.clone(),
                body: body.to_vec(),
                modified: now(),
                etag: format!("\"{:x}\"", Md5::digest(body)),
                headers: stored,
            };
            persist(db, bucket, key, id, &parent.headers, &annotation, prepared)?;
            notifications::emit(
                db, bucket, key, config,
                notifications::Event::PutAnnotation(&name, body.len(), &annotation.etag),
                &parent.version, Some((parent.size, &parent.etag)),
            )?;
            let mut response = xml_response(
                StatusCode::OK,
                "PutObjectAnnotationResult",
                &format!("{}{}", field("Key", key), field("AnnotationName", name)),
            );
            response
                .headers_mut()
                .insert("x-amz-object-version-id", parent.version.parse().unwrap());
            response
                .headers_mut()
                .insert("etag", annotation.etag.parse().unwrap());
            for (key, value) in annotation.headers {
                response.headers_mut().insert(
                    axum::http::HeaderName::from_bytes(key.as_bytes())
                        .map_err(|_| invalid("Invalid header"))?,
                    value.parse().map_err(|_| invalid("Invalid header"))?,
                );
            }
            Ok(response)
        }
        Method::DELETE => {
            object_lock::protect(&parent, object_lock::bypass(headers)?)?;
            if db.execute(
                "DELETE FROM s3_annotations WHERE object_id=?1 AND name=?2",
                params![id, name],
            )? > 0 {
                notifications::emit(
                    db, bucket, key, config, notifications::Event::DeleteAnnotation(&name),
                    &parent.version, Some((parent.size, &parent.etag)),
                )?;
            }
            response(StatusCode::NO_CONTENT, &response_headers, Vec::new())
        }
        Method::GET => {
            let row:Option<(Vec<u8>,i64,i64,String,String)>=db.query_row("SELECT body,size,modified,etag,headers FROM s3_annotations WHERE object_id=?1 AND name=?2",params![id,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
            let (data, size, modified, etag, raw) = row.ok_or_else(|| {
                s3_error(
                    StatusCode::NOT_FOUND,
                    "NoSuchAnnotation",
                    "Annotation does not exist",
                )
            })?;
            let stored: BTreeMap<String, String> = serde_json::from_str(&raw)?;
            let mut output = response_headers;
            output.extend([
                ("content-length", size.to_string()),
                ("last-modified", http_date(modified)),
                ("etag", etag),
            ]);
            for (key, value) in &stored {
                if key.starts_with("x-amz-server-side-encryption")
                    || header(headers, "x-amz-checksum-mode") == "ENABLED"
                {
                    output.push((key.as_str(), value.clone()));
                }
            }
            response(
                StatusCode::OK,
                &output,
                encryption::decode(db, bucket, key, &stored, data, prepared)?,
            )
        }
        _ => Err(Error::unsupported("S3 annotation method")),
    }
}
fn list(
    db: &Connection,
    bucket: &str,
    key: &str,
    id: i64,
    version: &str,
    query: &BTreeMap<String, String>,
) -> Result<Response, Error> {
    let prefix = query
        .get("annotation-prefix")
        .map(String::as_str)
        .unwrap_or("");
    let limit = query
        .get("max-annotation-results")
        .map(|v| {
            v.parse::<usize>()
                .ok()
                .filter(|v| (1..=1000).contains(v))
                .ok_or_else(|| invalid("Invalid max-annotation-results"))
        })
        .transpose()?
        .unwrap_or(1000);
    let after = if let Some(token) = query.get("continuation-token") {
        let value: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid continuation token"))?,
        )
        .map_err(|_| invalid("Invalid continuation token"))?;
        if value["object"] != id || value["prefix"] != prefix {
            return Err(invalid("Continuation token does not match this object"));
        }
        value["after"]
            .as_str()
            .ok_or_else(|| invalid("Invalid continuation token"))?
            .to_owned()
    } else {
        String::new()
    };
    let mut stmt=db.prepare("SELECT name,size,modified,etag,headers FROM s3_annotations WHERE object_id=?1 AND name>?2 AND substr(name,1,length(?3))=?3 ORDER BY name LIMIT ?4")?;
    let rows = stmt
        .query_map(params![id, after, prefix, (limit + 1) as i64], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut content = format!(
        "{}{}{}{}{}<Annotations>",
        field("Bucket", bucket),
        field("Key", key),
        field("AnnotationPrefix", prefix),
        field("MaxAnnotationResults", &limit.to_string()),
        field("AnnotationCount", &rows.len().min(limit).to_string())
    );
    for (name, size, modified, etag, raw) in rows.iter().take(limit) {
        content.push_str(&format!(
            "<AnnotationEntry>{}{}{}{}",
            field("AnnotationName", name),
            field("Size", &size.to_string()),
            field("LastModified", &timestamp(*modified)),
            field("ETag", etag)
        ));
        let headers: BTreeMap<String, String> = serde_json::from_str(raw)?;
        for key in headers.keys() {
            if let Some(algorithm) = key.strip_prefix("x-amz-checksum-") {
                if algorithm != "type" {
                    content.push_str(&field("ChecksumAlgorithm", &algorithm.to_ascii_uppercase()));
                }
            }
        }
        content.push_str("</AnnotationEntry>");
    }
    content.push_str("</Annotations>");
    if let Some(token) = query.get("continuation-token") {
        content.push_str(&field("ContinuationToken", token));
    }
    if rows.len() > limit {
        content.push_str(&field(
            "NextContinuationToken",
            &URL_SAFE_NO_PAD
                .encode(json!({"object":id,"prefix":prefix,"after":rows[limit-1].0}).to_string()),
        ));
    }
    let mut response = xml_response(StatusCode::OK, "ListObjectAnnotationsResult", &content);
    response
        .headers_mut()
        .insert("x-amz-object-version-id", version.parse().unwrap());
    Ok(response)
}
