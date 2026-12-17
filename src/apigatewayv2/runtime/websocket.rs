use super::*;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use futures_util::SinkExt;
use regex::Regex;

const MAX_MESSAGE: usize = 128 * 1024;

struct Session {
    snapshot: Value,
    stage: String,
    id: String,
    client: reqwest::Client,
    patterns: BTreeMap<String, Regex>,
}

pub(super) async fn open(
    upgrade: WebSocketUpgrade,
    snapshot: Value,
    stage: &Value,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Response, Error> {
    let mut patterns = BTreeMap::new();
    for response in snapshot["responses"]
        .as_object()
        .into_iter()
        .flat_map(|m| m.values())
        .filter_map(Value::as_array)
        .flatten()
    {
        if let Some(key) = response["integrationResponseKey"].as_str()
            && let Some(pattern) = key.strip_prefix('/').and_then(|s| s.strip_suffix('/'))
        {
            patterns.insert(
                key.to_owned(),
                Regex::new(&format!("^(?:{pattern})$")).map_err(|_| gateway())?,
            );
        }
    }
    let session = Session {
        snapshot,
        stage: required(stage, "stageName")?.to_owned(),
        id: uuid::Uuid::new_v4().simple().to_string(),
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| gateway())?,
        patterns,
    };
    if let Some(route) = session.route("$connect") {
        if route["authorizationType"] != "NONE" || route["apiKeyRequired"] == true {
            return Err(Error::unsupported("WebSocket connection authorization"));
        }
        for (key, constraint) in route["requestParameters"].as_object().into_iter().flatten() {
            if constraint["required"] != true {
                continue;
            }
            let present = if let Some(name) = key.strip_prefix("route.request.header.") {
                headers.contains_key(name)
            } else if let Some(name) = key.strip_prefix("route.request.querystring.") {
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .any(|(k, _)| k == name)
            } else {
                false
            };
            if !present {
                return Err(invalid("Missing required connection parameter"));
            }
        }
        session.invoke(route, "").await?;
    }
    Ok(upgrade
        .max_frame_size(32 * 1024)
        .max_message_size(MAX_MESSAGE)
        .on_upgrade(move |socket| session.run(socket)))
}

impl Session {
    fn route(&self, key: &str) -> Option<&Value> {
        self.snapshot["routes"]
            .as_array()?
            .iter()
            .find(|r| r["routeKey"] == key)
    }

    async fn run(self, mut socket: WebSocket) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(7200);
        loop {
            let until = deadline.min(tokio::time::Instant::now() + Duration::from_secs(600));
            let message = match tokio::time::timeout_at(until, socket.recv()).await {
                Ok(Some(Ok(Message::Text(text)))) => {
                    let key = mapping::select(
                        required(&self.snapshot["api"], "routeSelectionExpression")
                            .unwrap_or("$default"),
                        &text,
                        0,
                    );
                    let route = key
                        .as_deref()
                        .filter(|k| !matches!(*k, "$connect" | "$disconnect"))
                        .and_then(|k| self.route(k))
                        .or_else(|| self.route("$default"));
                    let result = match route {
                        Some(route) => self.invoke(route, &text).await,
                        None => Err(failure(StatusCode::NOT_FOUND, "Not Found")),
                    };
                    match result {
                        Ok(Some(reply)) if reply.len() <= MAX_MESSAGE => Message::Text(reply.into()),
                        Ok(Some(_)) => Message::Close(Some(CloseFrame {code: 1009, reason: "Message too large".into()})),
                        Ok(None) => continue,
                        Err(error) => Message::Text(json!({"message":error.message,"connectionId":self.id,"requestId":id()}).to_string().into()),
                    }
                }
                Ok(Some(Ok(Message::Binary(_)))) => Message::Close(Some(CloseFrame {
                    code: 1003,
                    reason: "Binary messages are unsupported".into(),
                })),
                Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
                Ok(Some(Ok(Message::Close(_)))) => {
                    let _ = socket.flush().await;
                    break;
                }
                Ok(Some(Err(error))) => {
                    match error.into_inner().downcast_ref::<tungstenite::Error>() {
                        Some(tungstenite::Error::Capacity(_)) => Message::Close(Some(CloseFrame {
                            code: 1009,
                            reason: "Message too large".into(),
                        })),
                        _ => break,
                    }
                }
                Ok(None) => break,
                Err(_) => Message::Close(Some(CloseFrame {
                    code: 1001,
                    reason: "Connection expired".into(),
                })),
            };
            let closing = matches!(message, Message::Close(_));
            if !matches!(
                tokio::time::timeout_at(until, socket.send(message)).await,
                Ok(Ok(()))
            ) || closing
            {
                break;
            }
        }
        if let Some(route) = self.route("$disconnect") {
            let _ = self.invoke(route, "").await;
        }
    }

    fn map(
        &self,
        target: &Value,
        field: &str,
        body: &str,
        key: &str,
        status: u16,
    ) -> Result<String, Error> {
        let choice = target["templateSelectionExpression"]
            .as_str()
            .and_then(|expr| mapping::select(expr, body, status));
        let templates = &target[field];
        let template = choice
            .as_deref()
            .and_then(|name| templates[name].as_str())
            .or_else(|| templates["$default"].as_str())
            .or_else(|| templates["application/json"].as_str());
        match template {
            Some(t) => mapping::render(t, body, &self.id, key, &self.stage),
            None => Ok(body.to_owned()),
        }
    }

    async fn invoke(&self, route: &Value, body: &str) -> Result<Option<String>, Error> {
        let key = required(route, "routeKey")?;
        let target = required(route, "target")?
            .strip_prefix("integrations/")
            .ok_or_else(gateway)?;
        let integration = self.snapshot["integrations"]
            .as_array()
            .and_then(|items| items.iter().find(|v| v["integrationId"] == target))
            .ok_or_else(gateway)?;
        let kind = required(integration, "integrationType")?;
        let (status, output) = match kind {
            "MOCK" => {
                let request = self.map(integration, "requestTemplates", body, key, 0)?;
                let status = serde_json::from_str::<Value>(&request)
                    .ok()
                    .and_then(|doc| doc["statusCode"].as_u64())
                    .unwrap_or(200);
                (u16::try_from(status).map_err(|_| gateway())?, request)
            }
            "HTTP" | "HTTP_PROXY" if integration["connectionType"] == "INTERNET" => {
                let payload = if kind == "HTTP_PROXY" {
                    body.to_owned()
                } else {
                    self.map(integration, "requestTemplates", body, key, 0)?
                };
                let method = integration["integrationMethod"]
                    .as_str()
                    .filter(|v| *v != "ANY")
                    .unwrap_or("POST");
                let mut response = self
                    .client
                    .request(
                        Method::from_bytes(method.as_bytes()).map_err(|_| gateway())?,
                        required(integration, "integrationUri")?,
                    )
                    .timeout(Duration::from_millis(
                        integration["timeoutInMillis"].as_u64().unwrap_or(29000),
                    ))
                    .header("content-type", "application/json")
                    .body(payload)
                    .send()
                    .await
                    .map_err(|_| gateway())?;
                let mut bytes = Vec::new();
                while let Some(chunk) = response.chunk().await.map_err(|_| gateway())? {
                    if bytes.len() + chunk.len() > MAX_MESSAGE {
                        return Err(gateway());
                    }
                    bytes.extend_from_slice(&chunk);
                }
                (
                    response.status().as_u16(),
                    String::from_utf8(bytes).map_err(|_| gateway())?,
                )
            }
            _ => return Err(Error::unsupported("WebSocket integration type")),
        };
        if matches!(key, "$connect" | "$disconnect") {
            if !(200..300).contains(&status) {
                return Err(failure(
                    StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                    "Connection rejected",
                ));
            }
            return Ok(None);
        }
        let responses = &self.snapshot["responses"];
        if !responses[format!("routeresponses/{}", required(route, "routeId")?)].is_array() {
            return Ok(None);
        }
        if kind == "HTTP_PROXY" {
            return Ok(Some(output));
        }
        let options = responses[format!("integrationresponses/{target}")]
            .as_array()
            .ok_or_else(gateway)?;
        let code = status.to_string();
        let selected = options
            .iter()
            .find(|item| {
                item["integrationResponseKey"].as_str().is_some_and(|k| {
                    k == code || self.patterns.get(k).is_some_and(|p| p.is_match(&code))
                })
            })
            .or_else(|| {
                options
                    .iter()
                    .find(|item| item["integrationResponseKey"] == "$default")
            })
            .ok_or_else(gateway)?;
        self.map(selected, "responseTemplates", &output, key, status)
            .map(Some)
    }
}
