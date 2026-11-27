use super::*;
use flate2::{Compression, Decompress, FlushDecompress, Status};
use std::io::{Read, Write};

// Custom response mappings can omit the backend's Content-Encoding header.
#[derive(Clone, Copy)]
pub(super) struct BackendEncoded;

fn unsupported() -> Error {
    failure(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "Invalid or unsupported content encoding",
    )
}

pub(super) fn request(body: Bytes, headers: &mut HeaderMap) -> Result<Bytes, Error> {
    let mut values = headers.get_all("content-encoding").iter();
    let Some(encoding) = values.next() else {
        return Ok(body);
    };
    if values.next().is_some() {
        return Err(unsupported());
    }
    let encoding = encoding.to_str().map_err(|_| unsupported())?.trim();
    if encoding.eq_ignore_ascii_case("identity") {
        return Ok(body);
    }
    let mut decoded = Vec::new();
    if encoding.eq_ignore_ascii_case("gzip") {
        flate2::read::MultiGzDecoder::new(&body[..])
            .take((LIMIT + 1) as u64)
            .read_to_end(&mut decoded)
            .map_err(|_| unsupported())?;
    } else if encoding.eq_ignore_ascii_case("deflate") {
        // HTTP deflate uses a zlib wrapper. Check StreamEnd explicitly: a read
        // adapter alone can accept a truncated stream without its checksum.
        let mut inflater = Decompress::new(true);
        loop {
            let mut chunk = [0; 8192];
            let before_in = inflater.total_in();
            let before_out = inflater.total_out();
            let status = inflater
                .decompress(
                    &body[before_in as usize..],
                    &mut chunk,
                    FlushDecompress::None,
                )
                .map_err(|_| unsupported())?;
            let count = (inflater.total_out() - before_out) as usize;
            if decoded.len() + count > LIMIT {
                return Err(failure(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "Request exceeds 10 MiB",
                ));
            }
            decoded.extend_from_slice(&chunk[..count]);
            if status == Status::StreamEnd {
                if inflater.total_in() != body.len() as u64 {
                    return Err(unsupported());
                }
                break;
            }
            if inflater.total_in() == before_in && count == 0 {
                return Err(unsupported());
            }
        }
    } else {
        return Err(unsupported());
    }
    if decoded.len() > LIMIT {
        return Err(failure(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Request exceeds 10 MiB",
        ));
    }
    for name in [
        "content-encoding",
        "content-md5",
        "digest",
        "content-digest",
        "repr-digest",
    ] {
        headers.remove(name);
    }
    headers.insert(
        "content-length",
        decoded.len().to_string().parse().expect("length"),
    );
    Ok(decoded.into())
}

// Prefer the highest weighted token, preserving client order for ties. AWS
// leaves the body uncompressed when that token is unsupported, * or identity.
fn negotiated(headers: &HeaderMap) -> Option<&'static str> {
    let mut best = (0.0, None);
    for field in headers.get_all("accept-encoding") {
        for item in field.to_str().ok()?.split(',') {
            let mut parts = item.trim().split(';');
            let token = parts.next()?.trim();
            if token.is_empty() {
                continue;
            }
            let weight = match parts.next() {
                None => 1.0,
                Some(parameter) => {
                    let (key, value) = parameter.trim().split_once('=')?;
                    if !key.trim().eq_ignore_ascii_case("q") || parts.next().is_some() {
                        return None;
                    }
                    let weight: f64 = value.trim().parse().ok()?;
                    if !weight.is_finite() || !(0.0..=1.0).contains(&weight) {
                        return None;
                    }
                    weight
                }
            };
            if weight > best.0 {
                best = (
                    weight,
                    if token.eq_ignore_ascii_case("gzip") {
                        Some("gzip")
                    } else if token.eq_ignore_ascii_case("deflate") {
                        Some("deflate")
                    } else {
                        None
                    },
                );
            }
        }
    }
    best.1
}

pub(super) async fn response(
    response: Response,
    method: &Method,
    request_headers: &HeaderMap,
    threshold: Option<u64>,
) -> Result<Response, Error> {
    let Some(threshold) = threshold else {
        return Ok(response);
    };
    if *method == Method::HEAD
        || response.status().is_informational()
        || matches!(response.status().as_u16(), 204 | 205 | 206 | 304)
        || response.headers().contains_key("content-encoding")
        || response.extensions().get::<BackendEncoded>().is_some()
        || response.headers().contains_key("content-range")
    {
        return Ok(response);
    }
    let (mut parts, body) = response.into_parts();
    if !parts
        .headers
        .get_all("vary")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim() == "*" || v.trim().eq_ignore_ascii_case("accept-encoding"))
    {
        parts
            .headers
            .append("vary", "Accept-Encoding".parse().expect("header"));
    }
    let Some(encoding) = negotiated(request_headers) else {
        return Ok(Response::from_parts(parts, body));
    };
    let body = axum::body::to_bytes(body, LIMIT)
        .await
        .map_err(|_| gateway())?;
    if (body.len() as u64) < threshold {
        return Ok(Response::from_parts(parts, body.into()));
    }
    let compressed = if encoding == "gzip" {
        let mut writer = flate2::write::GzEncoder::new(Vec::new(), Compression::default());
        writer.write_all(&body).map_err(|_| gateway())?;
        writer.finish().map_err(|_| gateway())?
    } else {
        let mut writer = flate2::write::ZlibEncoder::new(Vec::new(), Compression::default());
        writer.write_all(&body).map_err(|_| gateway())?;
        writer.finish().map_err(|_| gateway())?
    };
    parts
        .headers
        .insert("content-encoding", encoding.parse().expect("encoding"));
    parts.headers.insert(
        "content-length",
        compressed.len().to_string().parse().expect("length"),
    );
    // Encoding changes the representation; retain only validators that remain valid.
    for name in ["content-md5", "digest", "content-digest", "repr-digest"] {
        parts.headers.remove(name);
    }
    if let Some(etag) = parts.headers.get("etag")
        && etag.as_bytes().starts_with(b"\"")
    {
        let mut weak = b"W/".to_vec();
        weak.extend_from_slice(etag.as_bytes());
        parts.headers.insert(
            "etag",
            axum::http::HeaderValue::from_bytes(&weak).map_err(|_| gateway())?,
        );
    }
    Ok(Response::from_parts(parts, compressed.into()))
}
