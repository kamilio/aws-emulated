use super::*;

pub(super) fn decode(headers: &HeaderMap, mut input: &[u8]) -> Result<(HeaderMap, Vec<u8>), Error> {
    let expected = header(headers, "x-amz-decoded-content-length")
        .parse::<usize>()
        .map_err(|_| invalid("An AWS chunked body requires x-amz-decoded-content-length"))?;
    if expected > 128 * 1024 * 1024 {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "EntityTooLarge",
            "The decoded object exceeds 128 MiB",
        ));
    }
    let declared = header(headers, "x-amz-trailer")
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_ascii_lowercase)
        .collect::<BTreeSet<_>>();
    for name in &declared {
        if !matches!(checksum_field(name), Some(name) if name != "ChecksumType") {
            return Err(Error::unsupported("AWS chunked trailer algorithm"));
        }
    }
    let mut normalized = headers.clone();
    let mut decoded = Vec::new();
    loop {
        let size =
            std::str::from_utf8(line(&mut input)?).map_err(|_| invalid("Invalid chunk size"))?;
        let size = size.split(';').next().unwrap_or_default();
        let size = usize::from_str_radix(size, 16).map_err(|_| invalid("Invalid chunk size"))?;
        if size == 0 {
            break;
        }
        if size > input.len() || size > expected.saturating_sub(decoded.len()) {
            return Err(incomplete());
        }
        decoded.extend_from_slice(&input[..size]);
        input = input[size..].strip_prefix(b"\r\n").ok_or_else(incomplete)?;
    }
    let mut seen = BTreeSet::new();
    loop {
        let trailer = line(&mut input)?;
        if trailer.is_empty() {
            break;
        }
        let trailer = std::str::from_utf8(trailer).map_err(|_| invalid("Invalid chunk trailer"))?;
        let (name, value) = trailer
            .split_once(':')
            .ok_or_else(|| invalid("Invalid chunk trailer"))?;
        let name = name.to_ascii_lowercase();
        // Signatures are not authenticated anywhere in this local emulator.
        if name == "x-amz-trailer-signature" {
            continue;
        }
        if !declared.contains(&name) || !seen.insert(name.clone()) {
            return Err(invalid("Unexpected or duplicate chunk trailer"));
        }
        if headers.contains_key(&name) && header(headers, &name) != value.trim() {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "BadDigest",
                "Conflicting checksum header and trailer",
            ));
        }
        normalized.insert(
            axum::http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| invalid("Invalid trailer name"))?,
            value
                .trim()
                .parse()
                .map_err(|_| invalid("Invalid trailer value"))?,
        );
    }
    if !input.is_empty() || decoded.len() != expected || seen != declared {
        return Err(incomplete());
    }
    let encodings = header(headers, "content-encoding")
        .split(',')
        .map(str::trim)
        .filter(|value| !value.eq_ignore_ascii_case("aws-chunked"))
        .collect::<Vec<_>>()
        .join(",");
    if encodings.is_empty() {
        normalized.remove("content-encoding");
    } else {
        normalized.insert(
            "content-encoding",
            encodings
                .parse()
                .map_err(|_| invalid("Invalid content encoding"))?,
        );
    }
    normalized.remove("x-amz-trailer");
    normalized.remove("x-amz-decoded-content-length");
    normalized.remove("content-length");
    Ok((normalized, decoded))
}

fn line<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let end = input
        .windows(2)
        .position(|bytes| bytes == b"\r\n")
        .ok_or_else(incomplete)?;
    let result = &input[..end];
    *input = &input[end + 2..];
    Ok(result)
}

fn incomplete() -> Error {
    s3_error(
        StatusCode::BAD_REQUEST,
        "IncompleteBody",
        "The chunk framing, trailers, or decoded length are incomplete",
    )
}
