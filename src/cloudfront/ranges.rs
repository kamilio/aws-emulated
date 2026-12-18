use super::*;

fn number(s: &str) -> Option<usize> {
    (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

fn interval(spec: &str, length: usize) -> Option<(usize, usize)> {
    let (start, end) = spec.trim().split_once('-')?;
    if start.is_empty() {
        return Some((
            length.saturating_sub(number(end)?),
            length.saturating_sub(1),
        ));
    }
    let start = number(start)?;
    let end = if end.is_empty() {
        usize::MAX
    } else {
        number(end)?
    };
    (start <= end).then_some((start, end))
}

pub(super) fn matches_partial(range: &str, content_range: &str, length: usize) -> bool {
    let Some((bounds, total)) = content_range
        .strip_prefix("bytes ")
        .and_then(|v| v.split_once('/'))
    else {
        return false;
    };
    let Some((start, end)) = bounds.split_once('-') else {
        return false;
    };
    let (Some(start), Some(end), Some(total)) = (number(start), number(end), number(total)) else {
        return false;
    };
    if start > end || end >= total || end - start + 1 != length {
        return false;
    }
    range
        .strip_prefix("bytes=")
        .and_then(|spec| interval(spec, total))
        .is_some_and(|(first, last)| first == start && last.min(total - 1) == end)
}

pub(super) fn apply(viewer: &HeaderMap, response: &mut Response, body: &Bytes) {
    if response.status() != StatusCode::OK || viewer.get_all("range").iter().count() != 1 {
        return;
    }
    let Some(value) = viewer.get("range").and_then(|v| v.to_str().ok()) else {
        return;
    };
    let Some(value) = value.strip_prefix("bytes=") else {
        return;
    };
    if let Some(condition) = viewer.get("if-range") {
        let Ok(condition) = condition.to_str() else {
            return;
        };
        let matches = if condition.starts_with('"') {
            response
                .headers()
                .get("etag")
                .is_some_and(|v| v == condition)
        } else if condition.starts_with("W/") {
            false
        } else {
            let date = chrono::DateTime::parse_from_rfc2822(condition).ok();
            let modified = response
                .headers()
                .get("last-modified")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| chrono::DateTime::parse_from_rfc2822(v).ok());
            date.is_some() && date == modified
        };
        if !matches {
            return;
        }
    }

    let length = body.len();
    let mut ranges = Vec::new();
    let mut previous_end = None;
    for part in value.split(',') {
        let Some((start, end)) = interval(part, length) else {
            return;
        };
        // CloudFront returns the full object for overlapping or unordered ranges.
        if previous_end.is_some_and(|previous| start <= previous) {
            return;
        }
        previous_end = Some(end);
        if start < length {
            ranges.push((start, end.min(length - 1)));
        }
    }

    response.headers_mut().remove("transfer-encoding");
    response
        .headers_mut()
        .insert("accept-ranges", "bytes".parse().unwrap());
    if ranges.is_empty() {
        *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
        response.headers_mut().insert(
            "content-range",
            format!("bytes */{length}").parse().unwrap(),
        );
        response
            .headers_mut()
            .insert("content-length", "0".parse().unwrap());
        *response.body_mut() = axum::body::Body::empty();
        return;
    }
    *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    if let [(start, end)] = ranges.as_slice() {
        response.headers_mut().insert(
            "content-range",
            format!("bytes {start}-{end}/{length}").parse().unwrap(),
        );
        response.headers_mut().insert(
            "content-length",
            (end - start + 1).to_string().parse().unwrap(),
        );
        *response.body_mut() = axum::body::Body::from(body.slice(*start..=*end));
        return;
    }

    let boundary = uuid::Uuid::new_v4().simple().to_string();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok());
    let mut multipart = Vec::new();
    for (start, end) in ranges {
        multipart.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        if let Some(content_type) = content_type {
            multipart.extend_from_slice(format!("Content-Type: {content_type}\r\n").as_bytes());
        }
        multipart.extend_from_slice(
            format!("Content-Range: bytes {start}-{end}/{length}\r\n\r\n").as_bytes(),
        );
        multipart.extend_from_slice(&body[start..=end]);
        multipart.extend_from_slice(b"\r\n");
    }
    multipart.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    response.headers_mut().remove("content-range");
    response.headers_mut().insert(
        "content-type",
        format!("multipart/byteranges; boundary={boundary}")
            .parse()
            .unwrap(),
    );
    response.headers_mut().insert(
        "content-length",
        multipart.len().to_string().parse().unwrap(),
    );
    *response.body_mut() = axum::body::Body::from(multipart);
}
