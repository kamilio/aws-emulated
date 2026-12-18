//! Shared transport and Lambda proxy response handling for API Gateway services.
mod authorizer;
mod invocation;
pub(crate) mod template;
pub(crate) use invocation::invoke as invoke_lambda;
pub(crate) mod jwt;
use crate::Error;
pub(crate) use authorizer::authorizer_response;
use axum::http::HeaderValue;
use axum::{
    http::{HeaderMap, HeaderName, StatusCode},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
const LIMIT: usize = 10 * 1024 * 1024;
// A v2 link may still be deployed by a REST API when only the HTTP module
// is loaded. Only stages pointing at a snapshot keep that snapshot in use.
pub(crate) fn rest_link_in_use(
    db: &rusqlite::Connection,
    ctx: &crate::Context,
    id: &str,
) -> Result<bool, Error> {
    if !db.table_exists(None, "rest_gateway_resources")? {
        return Ok(false);
    }
    Ok(db.query_row(
        "WITH stages AS (
            SELECT s.api, json_extract(s.document,'$.deploymentId') AS deployment,
                   json_extract(s.document,'$.variables') AS vars
            FROM rest_gateway_resources s JOIN rest_gateway_apis a ON a.id=s.api
            WHERE a.account=?1 AND a.region=?2 AND s.kind='stages'
        ), nodes AS (
            SELECT r.document AS node, s.vars FROM rest_gateway_resources r
            JOIN rest_gateway_apis a ON a.id=r.api LEFT JOIN stages s ON r.api=s.api
            WHERE a.account=?1 AND a.region=?2 AND r.kind='resources'
            UNION ALL
            SELECT n.value, s.vars FROM stages s JOIN rest_gateway_resources d
            ON d.api=s.api AND d.kind='deployments' AND d.id=s.deployment,
            json_each(d.snapshot,'$.resources') n
        )
        SELECT EXISTS(
            SELECT 1 FROM nodes, json_each(node,'$.resourceMethods') m
            WHERE json_extract(m.value,'$.methodIntegration.connectionType')='VPC_LINK'
              AND (json_extract(m.value,'$.methodIntegration.connectionId')=?3
                OR EXISTS(SELECT 1 FROM json_each(nodes.vars) v WHERE v.value=?3
                  AND json_extract(m.value,'$.methodIntegration.connectionId')='${stageVariables.'||v.key||'}'))
        )",
        rusqlite::params![ctx.account,ctx.region,id],
        |row| row.get(0),
    )?)
}

fn failure(status: StatusCode, message: &str) -> Error {
    let mut e = Error::new("GatewayException", message);
    e.status = status;
    e
}
fn gateway() -> Error {
    failure(StatusCode::BAD_GATEWAY, "Internal Server Error")
}
pub(crate) fn hop_header(name: &str, headers: &HeaderMap) -> bool {
    matches!(
        name,
        "connection"
            | "content-length"
            | "transfer-encoding"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "upgrade"
    ) || headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim().eq_ignore_ascii_case(name))
}
pub(crate) async fn forward(request: reqwest::RequestBuilder) -> Result<Response, Error> {
    let mut upstream = request.send().await.map_err(|error| {
        tracing::warn!(%error,"API Gateway HTTP integration failed");
        gateway()
    })?;
    let status = upstream.status();
    let mut headers = upstream.headers().clone();
    let remove = headers
        .keys()
        .filter(|name| hop_header(name.as_str(), &headers))
        .cloned()
        .collect::<Vec<HeaderName>>();
    for name in remove {
        headers.remove(name);
    }
    let mut body = Vec::new();
    while let Some(chunk) = upstream.chunk().await.map_err(|_| gateway())? {
        if body.len() + chunk.len() > LIMIT {
            return Err(gateway());
        }
        body.extend_from_slice(&chunk);
    }
    Ok((status, headers, body).into_response())
}

pub(crate) fn lambda_response(value: &Value, version: &str) -> Result<Response, Error> {
    if version == "2.0" && value.get("statusCode").is_none() {
        let body = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        if body.len() > LIMIT {
            return Err(gateway());
        }
        return Ok(([("content-type", "application/json")], body).into_response());
    }
    let status = value["statusCode"]
        .as_u64()
        .filter(|v| (200..=599).contains(v))
        .and_then(|v| StatusCode::from_u16(v as u16).ok())
        .ok_or_else(gateway)?;
    let encoded = value
        .get("isBase64Encoded")
        .map(|v| v.as_bool().ok_or_else(gateway))
        .transpose()?
        .unwrap_or(false);
    let body = match value.get("body") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(body)) if encoded => STANDARD.decode(body).map_err(|_| gateway())?,
        Some(Value::String(body)) => body.as_bytes().to_vec(),
        _ => return Err(gateway()),
    };
    if body.len() > LIMIT {
        return Err(gateway());
    }
    let mut headers = HeaderMap::new();
    if let Some(values) = value.get("headers").filter(|v| !v.is_null()) {
        for (key, value) in values.as_object().ok_or_else(gateway)? {
            headers.insert(
                HeaderName::from_bytes(key.as_bytes()).map_err(|_| gateway())?,
                HeaderValue::from_str(value.as_str().ok_or_else(gateway)?)
                    .map_err(|_| gateway())?,
            );
        }
    }
    if version == "1.0"
        && let Some(values) = value.get("multiValueHeaders").filter(|v| !v.is_null())
    {
        for (key, values) in values.as_object().ok_or_else(gateway)? {
            let key = HeaderName::from_bytes(key.as_bytes()).map_err(|_| gateway())?;
            headers.remove(&key);
            for value in values.as_array().ok_or_else(gateway)? {
                headers.append(
                    key.clone(),
                    HeaderValue::from_str(value.as_str().ok_or_else(gateway)?)
                        .map_err(|_| gateway())?,
                );
            }
        }
    }
    if version == "2.0"
        && let Some(cookies) = value.get("cookies")
    {
        for cookie in cookies.as_array().ok_or_else(gateway)? {
            headers.append(
                "set-cookie",
                HeaderValue::from_str(cookie.as_str().ok_or_else(gateway)?)
                    .map_err(|_| gateway())?,
            );
        }
    }
    let remove = headers
        .keys()
        .filter(|k| hop_header(k.as_str(), &headers))
        .cloned()
        .collect::<Vec<_>>();
    for key in remove {
        headers.remove(key);
    }
    if !headers.contains_key("content-type") {
        headers.insert(
            "content-type",
            "application/json".parse().expect("content type"),
        );
    }
    Ok((status, headers, body).into_response())
}
