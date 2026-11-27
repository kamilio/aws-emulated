use super::*;
use axum::http::HeaderName;

pub(super) fn hop_header(name: &str, headers: &HeaderMap) -> bool {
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
pub(super) async fn invoke(
    store: &Store,
    request: &Request<'_>,
    integration: &Value,
) -> Result<Response, Error> {
    let mut target = required(integration, "integrationUri")?.to_owned();
    for (key, value) in &request.parameters {
        // Encode each segment; a greedy parameter preserves its separators.
        let greedy = request.route["routeKey"]
            .as_str()
            .is_some_and(|route| route.ends_with(&format!("{{{key}+}}")));
        let encoded = if greedy {
            value
                .split('/')
                .map(|v| {
                    percent_encoding::utf8_percent_encode(v, percent_encoding::NON_ALPHANUMERIC)
                        .to_string()
                })
                .collect::<Vec<_>>()
                .join("/")
        } else {
            percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC)
                .to_string()
        };
        target = target.replace(&format!("{{{key}}}"), &encoded);
    }
    let mut target = url::Url::parse(&target).map_err(|_| gateway())?;
    if !matches!(target.scheme(), "http" | "https")
        || target.host_str().is_none()
        || !target.username().is_empty()
        || target.password().is_some()
    {
        return Err(gateway());
    }
    if let Some(query) = request.uri.query() {
        let query = target
            .query()
            .map(|base| format!("{base}&{query}"))
            .unwrap_or_else(|| query.into());
        target.set_query(Some(&query));
    }
    let method = integration["integrationMethod"]
        .as_str()
        .filter(|v| *v != "ANY")
        .map(|v| Method::from_bytes(v.as_bytes()))
        .transpose()
        .map_err(|_| gateway())?
        .unwrap_or_else(|| request.method.clone());
    let mut client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy();
    if integration["connectionType"] == "VPC_LINK" && target.scheme() == "https" {
        let address = match target.host() {
            Some(url::Host::Ipv4(ip)) => ip.into(),
            Some(url::Host::Ipv6(ip)) => ip.into(),
            _ => return Err(gateway()),
        };
        let port = target.port_or_known_default().ok_or_else(gateway)?;
        let name = required(&integration["tlsConfig"], "serverNameToVerify")?;
        target.set_host(Some(name)).map_err(|_| gateway())?;
        // Use the requested identity for certificate verification and SNI, but dial
        // only the scoped listener or discovered instance address.
        client = client.resolve(
            target.host_str().ok_or_else(gateway)?,
            SocketAddr::new(address, port),
        );
        // Local ACM issuance substitutes for publicly trusted ACM certificates.
        // Imported roots do not become trusted merely by attaching a certificate.
        let root: Option<String> = {
            let db = store.lock()?;
            let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='acm_authority')", [], |r| r.get(0))?;
            if exists {
                db.query_row(
                    "SELECT json_extract(material,'$.Certificate') FROM acm_authority WHERE id=1",
                    [],
                    |r| r.get(0),
                )
                .optional()?
            } else {
                None
            }
        };
        if let Some(root) = root {
            client = client.add_root_certificate(
                reqwest::Certificate::from_pem(root.as_bytes()).map_err(|_| gateway())?,
            );
        }
    }
    let client = client.build().map_err(|_| gateway())?;
    let mut headers = HeaderMap::new();
    for (name, value) in request.headers {
        if name == "host" || hop_header(name.as_str(), request.headers) {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    headers.insert(
        "x-forwarded-for",
        request.peer.ip().to_string().parse().expect("IP"),
    );
    headers.insert("x-forwarded-proto", "http".parse().expect("protocol"));
    headers.insert("via", "1.1 AmazonAPIGateway".parse().expect("via"));
    let mut upstream = client
        .request(method, target)
        .headers(headers)
        .body(request.body.clone())
        .send()
        .await
        .map_err(|error| {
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
