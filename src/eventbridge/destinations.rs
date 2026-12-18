use super::*;
use futures_util::{StreamExt, stream};
use reqwest::{
    Client, Url,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use std::{sync::OnceLock, time::Duration};
use targets::Delivery;

pub(super) fn resource_name<'a>(resource: &'a str, kind: &str) -> Result<&'a str, Error> {
    let mut parts = resource.rsplit(':').next().unwrap_or_default().split('/');
    let (Some(prefix), Some(n), Some(id), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid("Invalid resource ARN"));
    };
    if prefix != kind || id.is_empty() {
        return Err(invalid("Invalid resource ARN"));
    }
    name(n, 64)?;
    Ok(n)
}

fn load(db: &Connection, ctx: &Context, n: &str) -> Result<Option<Value>, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM eventbridge_api_destinations WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,n],|r|r.get(0)).optional()?;
    Ok(raw.map(|s| serde_json::from_str(&s)).transpose()?)
}

fn connection(db: &Connection, ctx: &Context, doc: &Value) -> Result<Value, Error> {
    let resource = required(doc, "ConnectionArn")?;
    let value = connections::load(db, ctx, resource_name(resource, "connection")?)?;
    if value["ConnectionArn"] != resource {
        return Err(missing());
    }
    Ok(value)
}

fn endpoint(doc: &Value) -> Result<Url, Error> {
    let raw = required(doc, "InvocationEndpoint")?;
    let url = Url::parse(raw).map_err(|_| invalid("Invalid invocation endpoint"))?;
    if raw.len() > 2048
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !matches!(url.scheme(), "http" | "https")
    {
        return Err(invalid("Invalid invocation endpoint"));
    }
    Ok(url)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListApiDestinations" {
        let mut stmt=db.prepare("SELECT document FROM eventbridge_api_destinations WHERE account=?1 AND region=?2 ORDER BY name")?;
        let mut rows = Vec::new();
        for raw in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
            let mut doc: Value = serde_json::from_str(&raw?)?;
            if required(&doc, "Name")?.starts_with(input["NamePrefix"].as_str().unwrap_or(""))
                && input
                    .get("ConnectionArn")
                    .is_none_or(|v| v == &doc["ConnectionArn"])
            {
                doc.as_object_mut().unwrap().remove("Description");
                rows.push(doc);
            }
        }
        return page(ctx, action, input, rows, "ApiDestinations");
    }
    let n = required(input, "Name")?;
    name(n, 64)?;
    let old = load(db, ctx, n)?;
    let mut doc = if action == "CreateApiDestination" {
        if old.is_some() {
            return Err(Error::new(
                "ResourceAlreadyExistsException",
                "API destination already exists",
            ));
        }
        json!({"Name":n,"ApiDestinationArn":arn(ctx,&format!("api-destination/{n}/{}",uuid::Uuid::new_v4())),"CreationTime":now(),"InvocationRateLimitPerSecond":300})
    } else {
        old.ok_or_else(missing)?
    };
    if action == "DescribeApiDestination" {
        return Ok(doc);
    }
    if action == "DeleteApiDestination" {
        if db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_targets WHERE account=?1 AND region=?2 AND json_extract(document,'$.Arn')=?3)",params![ctx.account,ctx.region,doc["ApiDestinationArn"].as_str()],|r|r.get::<_,bool>(0))?{
            return Err(Error::new("ResourceInUseException","API destination is a rule target"))
        }
        db.execute(
            "DELETE FROM eventbridge_api_destinations WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, n],
        )?;
        return Ok(json!({}));
    }
    for key in [
        "InvocationEndpoint",
        "HttpMethod",
        "ConnectionArn",
        "InvocationRateLimitPerSecond",
        "Description",
    ] {
        if let Some(value) = input.get(key) {
            doc[key] = value.clone();
        }
    }
    endpoint(&doc)?;
    if !matches!(
        required(&doc, "HttpMethod")?,
        "POST" | "GET" | "HEAD" | "OPTIONS" | "PUT" | "PATCH" | "DELETE"
    ) || !doc["InvocationRateLimitPerSecond"]
        .as_i64()
        .is_some_and(|v| v >= 1)
        || doc
            .get("Description")
            .is_some_and(|v| v.as_str().is_none_or(|s| s.chars().count() > 512))
    {
        return Err(invalid("Invalid API destination parameters"));
    }
    let active = connection(db, ctx, &doc)?["ConnectionState"] == "AUTHORIZED";
    doc["ApiDestinationState"] = json!(if active { "ACTIVE" } else { "INACTIVE" });
    doc["LastModifiedTime"] = json!(now());
    db.execute("INSERT INTO eventbridge_api_destinations(account,region,name,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,n,doc.to_string()])?;
    doc.as_object_mut().unwrap().retain(|k, _| {
        matches!(
            k.as_str(),
            "ApiDestinationArn" | "ApiDestinationState" | "CreationTime" | "LastModifiedTime"
        )
    });
    Ok(doc)
}

pub(super) fn validate_target(
    db: &Connection,
    ctx: &Context,
    target: &Value,
) -> Result<Value, Error> {
    let resource = required(target, "Arn")?;
    let doc = load(db, ctx, resource_name(resource, "api-destination")?)?.ok_or_else(missing)?;
    if doc["ApiDestinationArn"] != resource {
        return Err(missing());
    }
    let http = &target["HttpParameters"];
    if target.get("HttpParameters").is_some() && !http.is_object() {
        return Err(invalid("Invalid HttpParameters"));
    }
    for key in ["HeaderParameters", "QueryStringParameters"] {
        if http.get(key).is_some_and(|v| {
            v.as_object()
                .is_none_or(|m| m.values().any(|v| !v.is_string()))
        }) {
            return Err(invalid("Invalid HTTP parameter map"));
        }
    }
    let paths = http["PathParameterValues"].as_array();
    if http.get("PathParameterValues").is_some()
        && paths.is_none_or(|a| a.iter().any(|v| !v.is_string()))
        || endpoint(&doc)?.path().matches('*').count() != paths.map_or(0, Vec::len)
    {
        return Err(invalid("Path parameters must match endpoint wildcards"));
    }
    Ok(doc)
}

fn parameter(value: &Value, event: &Value) -> Result<String, Error> {
    let s = value
        .as_str()
        .ok_or_else(|| invalid("Expected HTTP parameter string"))?;
    if s.starts_with("$.") {
        let selected =
            input::select(s, event)?.ok_or_else(|| invalid("HTTP parameter path not found"))?;
        return Ok(selected
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| selected.to_string()));
    }
    Ok(s.into())
}

fn header(headers: &mut HeaderMap, key: &str, value: &str) -> Result<(), Error> {
    let name =
        HeaderName::from_bytes(key.as_bytes()).map_err(|_| invalid("Invalid header name"))?;
    if matches!(
        name.as_str(),
        "host"
            | "content-length"
            | "transfer-encoding"
            | "connection"
            | "proxy-authorization"
            | "user-agent"
    ) {
        return Err(invalid("Reserved invocation header"));
    }
    headers.insert(
        name,
        HeaderValue::from_str(value).map_err(|_| invalid("Invalid HTTP header"))?,
    );
    Ok(())
}

fn prepare(
    db: &Connection,
    delivery: &Delivery,
    clock: f64,
) -> Result<Option<reqwest::RequestBuilder>, Error> {
    let mut payload = delivery.payload(clock)?;
    let ctx = &delivery.ctx;
    let doc = validate_target(db, ctx, &delivery.target)?;
    let conn = connection(db, ctx, &doc)?;
    if conn["ConnectionState"] != "AUTHORIZED" {
        return Err(Error::new("AuthorizationError", "Connection is inactive"));
    }
    let mut url = endpoint(&doc)?;
    if !matches!(url.host(),Some(url::Host::Ipv4(ip)) if ip.is_loopback())
        && !matches!(url.host(),Some(url::Host::Ipv6(ip)) if ip.is_loopback())
    {
        return Err(Error::new(
            "InvalidEndpoint",
            "Local delivery requires a loopback IP address",
        ));
    }
    let http = &delivery.target["HttpParameters"];
    if let Some(paths) = http["PathParameterValues"].as_array() {
        let mut parts = url.path().split('*');
        let mut path = parts.next().unwrap_or_default().to_owned();
        for (value, tail) in paths.iter().zip(parts) {
            let part = parameter(value, &delivery.event)?;
            path.extend(
                url::form_urlencoded::byte_serialize(part.as_bytes())
                    .map(|s| if s == "+" { "%20" } else { s }),
            );
            path.push_str(tail);
        }
        url.set_path(&path);
    }
    let mut headers = HeaderMap::new();
    header(
        &mut headers,
        "Content-Type",
        "application/json; charset=utf-8",
    )?;
    let mut query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    let auth = &conn["AuthParameters"];
    let params = &auth["InvocationHttpParameters"];
    for field in ["HeaderParameters", "QueryStringParameters"] {
        let mut set = |key: &str, val: &str| -> Result<(), Error> {
            if field == "HeaderParameters" {
                header(&mut headers, key, val)?;
            } else {
                query.insert(key.into(), val.into());
            }
            Ok(())
        };
        if let Some(values) = http[field].as_object() {
            for (key, value) in values {
                set(key, &parameter(value, &delivery.event)?)?;
            }
        }
        if let Some(values) = params[field].as_array() {
            for entry in values {
                set(required(entry, "Key")?, required(entry, "Value")?)?;
            }
        }
    }
    if !query.is_empty() {
        url.query_pairs_mut().clear().extend_pairs(query);
    }
    if let Some(values) = params["BodyParameters"]
        .as_array()
        .filter(|v| !v.is_empty())
    {
        let mut body: Value = serde_json::from_str(&payload)
            .map_err(|_| invalid("Body parameters require a JSON object"))?;
        if !body.is_object() {
            return Err(invalid("Body parameters require a JSON object"));
        }
        for entry in values {
            body[required(entry, "Key")?] = entry["Value"].clone();
        }
        payload = body.to_string();
    }
    match required(&conn, "AuthorizationType")? {
        "API_KEY" => {
            let key = &auth["ApiKeyAuthParameters"];
            header(
                &mut headers,
                required(key, "ApiKeyName")?,
                required(key, "ApiKeyValue")?,
            )?;
        }
        "BASIC" => {
            let basic = &auth["BasicAuthParameters"];
            let encoded = base64::engine::general_purpose::STANDARD.encode(format!(
                "{}:{}",
                required(basic, "Username")?,
                required(basic, "Password")?
            ));
            header(&mut headers, "Authorization", &format!("Basic {encoded}"))?;
        }
        _ => return Err(invalid("Unsupported connection type")),
    }
    static CLIENT: OnceLock<Result<Client, reqwest::Error>> = OnceLock::new();
    let client = CLIENT
        .get_or_init(|| {
            Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .user_agent("Amazon/EventBridge/ApiDestinations")
                .build()
        })
        .as_ref()
        .map_err(|_| Error::internal("HTTP client unavailable"))?;
    let method = required(&doc, "HttpMethod")?
        .parse()
        .map_err(|_| invalid("Invalid HTTP method"))?;
    let slot = clock.floor() as i64;
    if db.execute("UPDATE eventbridge_api_destinations SET calls=CASE WHEN window=?4 THEN calls+1 ELSE 1 END,window=?4 WHERE account=?1 AND region=?2 AND name=?3 AND (window!=?4 OR calls<?5)",params![ctx.account,ctx.region,doc["Name"].as_str(),slot,doc["InvocationRateLimitPerSecond"].as_i64()])?==0{
        db.execute("UPDATE eventbridge_deliveries SET available=?2 WHERE id=?1",params![delivery.id,slot+1])?;
        return Ok(None)
    }
    #[cfg(feature = "logs")]
    bus_logs::started(db, delivery);
    Ok(Some(
        client.request(method, url).headers(headers).body(payload),
    ))
}

async fn invoke(request: reqwest::RequestBuilder) -> Result<(), Error> {
    let response = request
        .send()
        .await
        .map_err(|_| Error::internal("API destination request failed or timed out"))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let mut error = Error::new(
        "HttpError",
        format!("API destination returned HTTP {status}"),
    );
    error.status = status;
    if let Some(delay) = response
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<i64>().ok())
    {
        error.details.insert("RetryAfter".into(), json!(delay));
    }
    Err(error)
}

/// Keep HTTP waits outside database transactions and the ordinary target worker.
/// Terminal errors return to the ordinary worker for local or discovered DLQ delivery.
pub async fn tick(store: &Store) -> Result<(), Error> {
    let rows = targets::due(&*store.lock()?, now(), true)?;
    let mut deliveries = stream::iter(rows)
        .map(|delivery| async move {
            let request = {
                let db = store.lock()?;
                prepare(&db, &delivery, now())
            };
            let outcome = match request {
                Ok(Some(req)) => invoke(req).await,
                Ok(None) => return Ok(None),
                Err(error) => Err(error),
            };
            Ok::<_, Error>(Some((delivery, outcome)))
        })
        .buffer_unordered(32);
    while let Some(done) = deliveries.next().await {
        let Some((mut delivery, result)) = done? else {
            continue;
        };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !delivery.pending(&tx)? {
            continue;
        }
        match result {
            Ok(()) => delivery.acknowledge(&tx)?,
            Err(error) => {
                delivery.failed(&tx, &error, now())?;
            }
        }
        tx.commit()?;
    }
    Ok(())
}
