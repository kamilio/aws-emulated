use super::*;
use std::{
    collections::BTreeMap,
    net::IpAddr,
    sync::{Arc, Mutex},
};
mod http;
mod signature;

/// Persistent, dedicated HTTP endpoints for buffered Lambda Function URLs.
pub struct Urls {
    store: Arc<Store>,
    runtimes: Arc<Runtimes>,
    bind: IpAddr,
    endpoint: String,
    listeners: Mutex<BTreeMap<String, tokio::task::JoinHandle<()>>>,
}

impl Drop for Urls {
    fn drop(&mut self) {
        for (_, task) in std::mem::take(self.listeners.get_mut().expect("URL listeners")) {
            task.abort();
        }
    }
}

impl Urls {
    pub fn new(store: Arc<Store>, runtimes: Arc<Runtimes>, bind: IpAddr, endpoint: String) -> Self {
        Self {
            store,
            runtimes,
            bind,
            endpoint,
            listeners: Mutex::new(BTreeMap::new()),
        }
    }
    pub fn restore(&self) -> Result<(), Error> {
        let rows = {
            let db = self.store.lock()?;
            let mut statement = db.prepare("SELECT id,port FROM lambda_urls")?;
            statement
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u16>(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for (id, port) in rows {
            self.listen(&id, self.bind(port)?);
        }
        Ok(())
    }
    pub async fn stop_all(&self) {
        let tasks = std::mem::take(&mut *self.listeners.lock().expect("URL listeners"));
        for (_, task) in tasks {
            task.abort();
            let _ = task.await;
        }
    }
    fn bind(&self, port: u16) -> Result<tokio::net::TcpListener, Error> {
        let listener = std::net::TcpListener::bind((self.bind, port)).map_err(|error| {
            Error::internal(format!("Unable to bind Lambda URL port {port}: {error}"))
        })?;
        listener
            .set_nonblocking(true)
            .map_err(|error| Error::internal(error.to_string()))?;
        tokio::net::TcpListener::from_std(listener)
            .map_err(|error| Error::internal(error.to_string()))
    }
    fn listen(&self, id: &str, listener: tokio::net::TcpListener) {
        let state = Arc::new(http::State {
            store: self.store.clone(),
            runtimes: self.runtimes.clone(),
            id: id.into(),
            endpoint: self.endpoint.clone(),
        });
        let router = axum::Router::new()
            .fallback(http::serve)
            .layer(axum::extract::DefaultBodyLimit::max(6 * 1024 * 1024))
            .with_state(state);
        let task = tokio::spawn(async move {
            if let Err(error) = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await
            {
                tracing::error!(%error,"Lambda URL listener failed");
            }
        });
        self.listeners
            .lock()
            .expect("URL listeners")
            .insert(id.into(), task);
    }
    pub(super) fn configure(
        &self,
        ctx: &Context,
        method: &Method,
        uri: &Uri,
        parts: &[String],
        body: &[u8],
    ) -> Result<Response, Error> {
        if parts.len() != 4
            || parts[1] != "functions"
            || !matches!(parts[3].as_str(), "url" | "urls")
        {
            return Err(Error::unsupported("Lambda Function URL path"));
        }
        let query: BTreeMap<String, String> =
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
        let (name, qualifier) =
            resolve(ctx, &parts[2], query.get("Qualifier").map(String::as_str))?;
        if qualifier != "$LATEST" {
            aliases::validate(&qualifier)?;
        }
        if qualifier == "$LATEST"
            && (query.contains_key("Qualifier") || parts[2].ends_with(":$LATEST"))
        {
            return Err(invalid(
                "Function URLs require an alias or an unqualified function",
            ));
        }
        let input: Value = if body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(body).map_err(|_| invalid("Invalid JSON request"))?
        };
        let db = self.store.lock()?;
        if !exists(&db, ctx, &name, &qualifier)? {
            return Err(not_found("Function not found"));
        }
        if parts[3] == "urls" {
            if *method != Method::GET || qualifier != "$LATEST" {
                return Err(invalid(
                    "ListFunctionUrlConfigs requires an unqualified function",
                ));
            }
            let mut statement=db.prepare("SELECT document FROM lambda_urls WHERE account=?1 AND region=?2 AND name=?3 ORDER BY qualifier")?;
            let values = statement
                .query_map(params![ctx.account, ctx.region, name], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            return Ok(axum::Json(page(values, "FunctionUrlConfigs", &query)?).into_response());
        }
        let previous:Option<(String,String)>=db.query_row("SELECT id,document FROM lambda_urls WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,name,qualifier],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        match *method {
            Method::GET => Ok(axum::Json(serde_json::from_str::<Value>(
                &previous
                    .ok_or_else(|| not_found("Function URL not found"))?
                    .1,
            )?)
            .into_response()),
            Method::DELETE => {
                if previous.is_none() {
                    return Err(not_found("Function URL not found"));
                }
                db.execute("DELETE FROM lambda_urls WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,name,qualifier])?;
                // Existing listeners return Forbidden for deleted URLs until shutdown.
                Ok(StatusCode::NO_CONTENT.into_response())
            }
            Method::POST | Method::PUT => {
                if *method == Method::POST && previous.is_some() {
                    return Err(conflict("Function URL already exists"));
                }
                if *method == Method::PUT && previous.is_none() {
                    return Err(not_found("Function URL not found"));
                }
                let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                let mut config=previous.as_ref().map(|(_,doc)|serde_json::from_str::<Value>(doc)).transpose()?
                    .unwrap_or_else(||json!({"FunctionArn":function_arn(ctx,&name,&qualifier),"CreationTime":now,"InvokeMode":"BUFFERED"}));
                for field in ["AuthType", "InvokeMode", "Cors"] {
                    if let Some(value) = input.get(field) {
                        config[field] = value.clone();
                    }
                }
                match required(&config, "AuthType")? {
                    "NONE" => {}
                    "AWS_IAM" => return Err(Error::unsupported("Signed AWS_IAM Function URLs")),
                    _ => return Err(invalid("AuthType must be NONE or AWS_IAM")),
                }
                match required(&config, "InvokeMode")? {
                    "BUFFERED" => {}
                    "RESPONSE_STREAM" => {
                        return Err(Error::unsupported("Lambda Function URL response streaming"));
                    }
                    _ => return Err(invalid("Invalid InvokeMode")),
                }
                if let Some(cors) = config.get("Cors") {
                    http::validate_cors(cors)?;
                }
                if config
                    .get("Cors")
                    .and_then(Value::as_object)
                    .is_some_and(|cors| cors.is_empty())
                {
                    config.as_object_mut().expect("URL config").remove("Cors");
                }
                config["LastModifiedTime"] = json!(now);
                if let Some((id, _)) = previous {
                    db.execute(
                        "UPDATE lambda_urls SET document=?1 WHERE id=?2",
                        params![config.to_string(), id],
                    )?;
                    Ok(axum::Json(config).into_response())
                } else {
                    let listener = self.bind(0)?;
                    let port = listener
                        .local_addr()
                        .map_err(|error| Error::internal(error.to_string()))?
                        .port();
                    let mut endpoint = url::Url::parse(&self.endpoint)
                        .map_err(|error| Error::internal(error.to_string()))?;
                    endpoint
                        .set_scheme("http")
                        .map_err(|_| Error::internal("Invalid endpoint scheme"))?;
                    endpoint
                        .set_port(Some(port))
                        .map_err(|_| Error::internal("Invalid endpoint port"))?;
                    config["FunctionUrl"] = json!(endpoint.to_string());
                    let id = uuid::Uuid::new_v4().simple().to_string();
                    db.execute("INSERT INTO lambda_urls(id,account,region,name,qualifier,port,document) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![id,ctx.account,ctx.region,name,qualifier,port,config.to_string()])?;
                    self.listen(&id, listener);
                    Ok((StatusCode::CREATED, axum::Json(config)).into_response())
                }
            }
            _ => Err(Error::unsupported("Lambda Function URL operation")),
        }
    }
}
