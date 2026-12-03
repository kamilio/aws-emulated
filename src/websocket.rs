use crate::Error;
use axum::http::{HeaderMap, Method, StatusCode, Version};
use base64::{Engine, engine::general_purpose::STANDARD};
use sha1::{Digest, Sha1};

fn failure(status: StatusCode, message: &str) -> Error {
    let mut error = Error::new("WebSocketError", message);
    error.status = status;
    error
}

fn token(headers: &HeaderMap, name: &str, expected: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim().eq_ignore_ascii_case(expected))
}
pub(crate) fn requested(request: &axum::extract::Request) -> Result<bool, Error> {
    let headers = request.headers();
    if !headers.contains_key("upgrade") && !token(headers, "connection", "upgrade") {
        return Ok(false);
    }
    if request.method() != Method::GET
        || request.version() != Version::HTTP_11
        || !headers
            .get("upgrade")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
        || headers.get_all("upgrade").iter().count() != 1
        || headers.get_all("sec-websocket-version").iter().count() != 1
        || !token(headers, "connection", "upgrade")
        || headers
            .get("sec-websocket-version")
            .is_none_or(|v| v != "13")
        || headers.get_all("sec-websocket-key").iter().count() != 1
        || headers.get("sec-websocket-key").is_none_or(|v| {
            STANDARD
                .decode(v.as_bytes())
                .map_or(true, |v| v.len() != 16)
        })
    {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "Invalid WebSocket handshake",
        ));
    }
    Ok(true)
}
pub(crate) fn validate_response(request: &HeaderMap, response: &HeaderMap) -> Result<(), Error> {
    let mut hash = Sha1::new();
    hash.update(
        request
            .get("sec-websocket-key")
            .map(|v| v.as_bytes())
            .unwrap_or_default(),
    );
    hash.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    let accept = STANDARD.encode(hash.finalize());
    if !token(response, "connection", "upgrade")
        || response.get_all("upgrade").iter().count() != 1
        || [
            "sec-websocket-accept",
            "sec-websocket-protocol",
            "sec-websocket-extensions",
        ]
        .iter()
        .any(|name| token(response, "connection", name))
        || !response
            .get("upgrade")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
        || response.get_all("sec-websocket-accept").iter().count() != 1
        || response
            .get("sec-websocket-accept")
            .is_none_or(|v| v.as_bytes() != accept.as_bytes())
        || response.get_all("sec-websocket-protocol").iter().count() > 1
        || response
            .get("sec-websocket-protocol")
            .is_some_and(|chosen| {
                !request
                    .get_all("sec-websocket-protocol")
                    .iter()
                    .filter_map(|v| v.to_str().ok())
                    .flat_map(|v| v.split(','))
                    .any(|v| v.trim().as_bytes() == chosen.as_bytes())
            })
    {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            "Invalid target WebSocket handshake",
        ));
    }
    Ok(())
}
