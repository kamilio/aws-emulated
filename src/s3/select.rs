//! S3 Select runs queries against object data in a separate, ephemeral SQLite database.
use super::*;
use std::io::Read;
mod data;
mod query;
const MAX_BYTES: usize = 64 * 1024 * 1024;

fn failure(code: &str, message: impl Into<String>) -> Error {
    s3_error(StatusCode::BAD_REQUEST, code, &message.into())
}
fn option<'a>(node: roxmltree::Node<'a, '_>, name: &str, default: &'a str) -> &'a str {
    child_text(node, name).unwrap_or(default)
}
// XML parsers normalize literal CRLF. Preserve the delimiter bytes sent by SDKs.
fn delimiter<'a>(node: roxmltree::Node<'a, '_>) -> Result<std::borrow::Cow<'a, str>, Error> {
    let Some(value) =
        child(node, "RecordDelimiter").and_then(|v| v.children().find(|v| v.is_text()))
    else {
        return Ok("\n".into());
    };
    let raw = &value.document().input_text()[value.range()];
    quick_xml::escape::unescape(raw)
        .map_err(|_| failure("InvalidRequest", "Invalid record delimiter"))
}
fn single(node: roxmltree::Node<'_, '_>, name: &str, default: u8) -> Result<u8, Error> {
    let Some(value) = child_text(node, name) else {
        return Ok(default);
    };
    if value.len() != 1 || !value.is_ascii() {
        return Err(failure(
            "InvalidRequest",
            format!("{name} must be one ASCII character"),
        ));
    }
    Ok(value.as_bytes()[0])
}
fn child<'a>(node: roxmltree::Node<'a, '_>, name: &str) -> Option<roxmltree::Node<'a, 'a>> {
    node.children().find(|n| n.has_tag_name(name))
}
pub(super) fn handle(
    store: &Store,
    ctx: &Context,
    bucket: &str,
    key: &str,
    method: &Method,
    q: &BTreeMap<String, String>,
    headers: &HeaderMap,
    body: &[u8],
    prepared: Option<&encryption::Prepared>,
) -> Result<Response, Error> {
    let (region, config) = bucket_configuration(&*store.lock()?, ctx, bucket, headers)?;
    let mut response = execute(store, bucket, key, method, q, headers, body, prepared)
        .unwrap_or_else(error_response);
    cors::apply(&config, method, headers, &mut response)?;
    if metrics::enabled(&config) {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        metrics::record(
            &tx, ctx, method, bucket, &region, key, q, &config, body, &response, None,
        )?;
        tx.commit()?;
    }
    Ok(response)
}
fn execute(
    store: &Store,
    bucket: &str,
    key: &str,
    method: &Method,
    q: &BTreeMap<String, String>,
    headers: &HeaderMap,
    body: &[u8],
    prepared: Option<&encryption::Prepared>,
) -> Result<Response, Error> {
    if *method != Method::POST || q.get("select-type").map(String::as_str) != Some("2") {
        return Err(failure(
            "InvalidRequest",
            "Select requires POST and select-type=2",
        ));
    }
    if q.keys()
        .any(|key| !matches!(key.as_str(), "select" | "select-type") && !auth_query(key))
    {
        return Err(failure(
            "InvalidRequest",
            "Select cannot be combined with other subresources",
        ));
    }
    if headers.contains_key("range") || q.contains_key("versionId") {
        return Err(failure(
            "InvalidRequest",
            "Select does not support Range or versionId",
        ));
    }
    let document = xml(body)?;
    let root = document.root_element();
    if !root.has_tag_name("SelectObjectContentRequest") {
        return Err(failure(
            "MalformedXML",
            "Expected SelectObjectContentRequest",
        ));
    }
    if child_text(root, "ExpressionType") != Some("SQL") {
        return Err(failure(
            "InvalidExpressionType",
            "ExpressionType must be SQL",
        ));
    }
    let expression = child_text(root, "Expression")
        .filter(|v| !v.is_empty() && v.len() <= 256 * 1024)
        .ok_or_else(|| {
            failure(
                "InvalidRequest",
                "Expression is required and must not exceed 256 KiB",
            )
        })?;
    let input = child(root, "InputSerialization")
        .ok_or_else(|| failure("InvalidRequest", "InputSerialization is required"))?;
    let output = child(root, "OutputSerialization")
        .ok_or_else(|| failure("InvalidRequest", "OutputSerialization is required"))?;
    let object = {
        let db = store.lock()?;
        if let Some(prepared) = prepared {
            prepared.check(&db)?;
        }
        let metadata = load_object(&db, bucket, key, None, false, prepared)?
            .filter(|v| !v.deleted)
            .ok_or_else(|| {
                s3_error(
                    StatusCode::NOT_FOUND,
                    "NoSuchKey",
                    "The specified object does not exist",
                )
            })?;
        if metadata.size as usize > MAX_BYTES {
            return Err(Error::unsupported("S3 Select local input limit (64 MiB)"));
        }
        let object = load_object(&db, bucket, key, None, true, prepared)?
            .filter(|v| !v.deleted)
            .ok_or_else(|| {
                s3_error(
                    StatusCode::NOT_FOUND,
                    "NoSuchKey",
                    "The specified object does not exist",
                )
            })?;
        storage::readable(
            &object.headers,
            object.restored_until,
            object.access_tier.as_deref(),
        )?;
        tiering::access(&db, bucket, key, &object)?;
        object
    };
    if child(input, "Parquet").is_some() && option(input, "CompressionType", "NONE") != "NONE" {
        return Err(failure(
            "InvalidRequest",
            "Parquet supports column compression only, not whole-object compression",
        ));
    }
    let size = object.body.len();
    let range = child(root, "ScanRange")
        .map(|node| {
            let invalid = || {
                failure(
                    "InvalidRequest",
                    "Invalid ScanRange or incompatible input format",
                )
            };
            if option(input, "CompressionType", "NONE") != "NONE"
                || child(input, "CSV").is_some_and(|csv| {
                    option(csv, "AllowQuotedRecordDelimiter", "false") != "false"
                })
                || child(input, "JSON").is_some_and(|json| option(json, "Type", "") != "LINES")
            {
                return Err(invalid());
            }
            let bound = |key| {
                child(node, key)
                    .map(|value| {
                        value
                            .text()
                            .and_then(|s| s.trim().parse::<usize>().ok())
                            .ok_or_else(invalid)
                    })
                    .transpose()
            };
            match (bound("Start")?, bound("End")?) {
                (Some(start), Some(end)) if start <= end => {
                    Ok(start.min(size)..end.saturating_add(1).min(size))
                }
                (Some(start), None) => Ok(start.min(size)..size),
                (None, Some(length)) => Ok(size.saturating_sub(length)..size),
                _ => Err(invalid()),
            }
        })
        .transpose()?;
    let scanned = range.as_ref().map_or(size, |r| r.len());
    let bytes = match option(input, "CompressionType", "NONE") {
        "NONE" => object.body,
        "GZIP" => {
            let mut bytes = Vec::new();
            flate2::read::MultiGzDecoder::new(object.body.as_slice())
                .take((MAX_BYTES + 1) as u64)
                .read_to_end(&mut bytes)
                .map_err(|_| failure("TruncatedInput", "Invalid GZIP input"))?;
            bytes
        }
        "BZIP2" => return Err(Error::unsupported("S3 Select BZIP2 input")),
        _ => {
            return Err(failure(
                "InvalidCompressionFormat",
                "Invalid compression type",
            ));
        }
    };
    if bytes.len() > MAX_BYTES {
        return Err(Error::unsupported(
            "S3 Select local decompressed input limit (64 MiB)",
        ));
    }
    let (rows, processed) = data::parse(input, &bytes, range)?;
    let selected = query::run(expression, &rows)?;
    let records = data::serialize(output, &selected)?;
    if records.len() > MAX_BYTES {
        return Err(Error::unsupported(
            "S3 Select local serialized result limit (64 MiB)",
        ));
    }
    let statistics = format!(
        "<BytesScanned>{scanned}</BytesScanned><BytesProcessed>{}</BytesProcessed><BytesReturned>{}</BytesReturned>",
        processed,
        records.len()
    );
    let mut stream = Vec::new();
    for chunk in records.chunks(64 * 1024) {
        stream.extend(crate::eventstream::frame(
            "Records",
            false,
            "application/octet-stream",
            chunk,
        ));
    }
    if let Some(progress) = child(root, "RequestProgress") {
        match option(progress, "Enabled", "false") {
            "true" => stream.extend(crate::eventstream::frame(
                "Progress",
                false,
                "text/xml",
                format!("<Progress>{statistics}</Progress>").as_bytes(),
            )),
            "false" => {}
            _ => {
                return Err(failure(
                    "InvalidRequest",
                    "RequestProgress Enabled must be true or false",
                ));
            }
        }
    }
    stream.extend(crate::eventstream::frame(
        "Stats",
        false,
        "text/xml",
        format!("<Stats>{statistics}</Stats>").as_bytes(),
    ));
    stream.extend(crate::eventstream::frame(
        "End",
        false,
        "application/octet-stream",
        &[],
    ));
    response(
        StatusCode::OK,
        &[("content-type", "application/vnd.amazon.eventstream".into())],
        stream,
    )
}
