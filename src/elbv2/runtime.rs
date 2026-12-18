use super::*;
use axum::{
    Extension, Router,
    body::Bytes,
    extract::{ConnectInfo, DefaultBodyLimit, FromRequest, State},
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Mutex, Weak, atomic::AtomicU64},
    time::Duration,
};
use tokio::task::JoinHandle;
const LIMIT: usize = 128 * 1024 * 1024;

pub(crate) struct Listeners {
    pub(super) operations: Mutex<()>,
    pub(super) network_operations: tokio::sync::Mutex<()>,
    tasks: Mutex<BTreeMap<(String, bool), JoinHandle<()>>>,
    client: reqwest::Client,
    requests: super::selection::Requests,
}
impl Listeners {
    pub(crate) fn new() -> Result<Self, Error> {
        // ALBs encrypt HTTPS target connections without validating target certificates.
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(true)
            .build()
            .map_err(|e| Error::internal(e.to_string()))?;
        Ok(Self {
            operations: Mutex::new(()),
            network_operations: tokio::sync::Mutex::new(()),
            tasks: Mutex::new(BTreeMap::new()),
            client,
            requests: super::selection::Requests::default(),
        })
    }
    pub(super) fn start(
        &self,
        app: &Arc<App>,
        ctx: Context,
        listener: &Value,
        socket: std::net::TcpListener,
    ) -> Result<(), Error> {
        let id = required(listener, "ListenerArn")?.to_owned();
        let ipv6 = socket.local_addr().map_err(|e| Error::internal(e.to_string()))?.is_ipv6();
        let socket = tokio::net::TcpListener::from_std(socket)
            .map_err(|e| Error::internal(e.to_string()))?;
        let (shutdown, closed) = tokio::sync::watch::channel(());
        let state = Arc::new(Endpoint {
            app: Arc::downgrade(app),
            ctx,
            listener: id.clone(),
            closed,
            sequence: AtomicU64::new(0),
        });
        let router = Router::new()
            .fallback(invoke)
            .layer(DefaultBodyLimit::max(LIMIT))
            .with_state(state.clone());
        let task = tokio::spawn(async move {
            let _shutdown = shutdown;
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = connections.join_next(), if !connections.is_empty() => {},
                    accepted = socket.accept() => {
                        let (stream, peer) = match accepted {
                            Ok(value) => value,
                            Err(error) => {
                                tracing::error!(%error, "Load balancer accept failed");
                                tokio::time::sleep(Duration::from_millis(100)).await;
                                continue;
                            }
                        };
                        let state = state.clone();
                        let router = router.clone();
                        connections.spawn(async move {
                            let config = async {
                                let app = state.app.upgrade().ok_or_else(|| Error::internal("Load balancer stopped"))?;
                                let (listener,private,http2) = {
                                    let db = app.store.lock()?;
                                    let (listener,private) = load(&db, &state.ctx, "listener", &state.listener)?;
                                    let (_, lb) = load(&db, &state.ctx, "loadbalancer", required(&listener,"LoadBalancerArn")?)?;
                                    let http2 = lb["attributes"]["routing.http2.enabled"] != "false";
                                    (listener,private,http2)
                                };
                                let tls = if matches!(listener["Protocol"].as_str(),Some("HTTPS"|"TLS")) {Some(super::certificate_catalog::configuration(&app,&state.ctx,&listener,&private,http2).await?)} else {None};
                                Ok::<_,Error>((tls,http2,super::network::is_network(&listener)))
                            }.await;
                            let (tls,http2,network) = match config {Ok(config)=>config,Err(error)=>{tracing::debug!(%error,"Listener configuration failed");return}};
                            if network {
                                if let Some(app)=state.app.upgrade()
                                    && let Err(error)=super::network::serve(&app,&state.ctx,&state.listener,&state.sequence,stream,tls).await {
                                    tracing::debug!(%error,"Network load balancer connection closed");
                                }
                                return;
                            }
                            let scheme = if tls.is_some() {axum::http::uri::Scheme::HTTPS} else {axum::http::uri::Scheme::HTTP};
                            let router = router.layer(Extension(ConnectInfo(peer))).layer(Extension(scheme));
                            if let Some(config) = tls {
                                let accepted = tokio::time::timeout(Duration::from_secs(10),tokio_rustls::TlsAcceptor::from(config).accept(stream)).await;
                                if let Ok(Ok(stream)) = accepted {connection(stream,router,http2).await;}
                            } else {connection(stream,router,http2).await;}
                        });
                    }
                }
            }
        });
        let mut tasks = self
            .tasks
            .lock()
            .map_err(|_| Error::internal("Listener state is poisoned"))?;
        if let Some(previous) = tasks.insert((id, ipv6), task) {
            previous.abort();
        }
        Ok(())
    }
    pub(super) fn stop(&self, arn: &str) -> Result<(), Error> {
        self.stop_family(arn, false)?;
        self.stop_family(arn, true)
    }
    pub(super) fn stop_family(&self, arn: &str, ipv6: bool) -> Result<(), Error> {
        if let Some(task) = self
            .tasks
            .lock()
            .map_err(|_| Error::internal("Listener state is poisoned"))?
            .remove(&(arn.to_owned(), ipv6))
        {
            task.abort();
        }
        Ok(())
    }
    pub(crate) fn stop_all(&self) {
        for (_, task) in std::mem::take(
            &mut *self
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        ) {
            task.abort();
        }
    }
}
impl Drop for Listeners {
    fn drop(&mut self) {
        self.stop_all();
    }
}
async fn connection<I>(stream: I, router: Router, http2: bool)
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    let builder = if http2 { builder } else { builder.http1_only() };
    if let Err(error) = builder
        .serve_connection_with_upgrades(
            hyper_util::rt::TokioIo::new(stream),
            hyper_util::service::TowerToHyperService::new(router),
        )
        .await
    {
        tracing::debug!(%error,"Load balancer connection closed");
    }
}
struct Endpoint {
    app: Weak<App>,
    ctx: Context,
    listener: String,
    closed: tokio::sync::watch::Receiver<()>,
    sequence: AtomicU64,
}
pub(crate) fn restore(app: &Arc<App>) -> Result<(), Error> {
    let entries = {
        let db = app.store.lock()?;
        let mut statement = db
            .prepare("SELECT account,region,document FROM elbv2_resources WHERE kind='listener'")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, raw) in entries {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let listener: Value = serde_json::from_str(&raw)?;
        let (lb, _) = {
            let db = app.store.lock()?;
            load(
                &db,
                &ctx,
                "loadbalancer",
                required(&listener, "LoadBalancerArn")?,
            )?
        };
        let (_, mut private) = load(&*app.store.lock()?, &ctx, "listener", required(&listener, "ListenerArn")?)?;
        let sockets = super::control::bind(&lb, &listener, &mut private, app.native_aws)?;
        if app.native_aws { save(&*app.store.lock()?, &ctx, "listener", &listener, &private)?; }
        for socket in sockets {
            app.load_balancers.start(app, ctx.clone(), &listener, socket)?;
        }
    }
    Ok(())
}
pub(super) fn status_match(matcher: &str, status: u16, network: bool) -> Result<bool, Error> {
    let mut matched = false;
    for range in matcher.split(',') {
        let (from, to) = range.split_once('-').unwrap_or((range, range));
        let from = from
            .parse::<u16>()
            .map_err(|_| invalid("Invalid health status matcher"))?;
        let to = to
            .parse::<u16>()
            .map_err(|_| invalid("Invalid health status matcher"))?;
        if from < 200 || to > (if network { 599 } else { 499 }) || from > to {
            return Err(invalid("Invalid health status matcher"));
        }
        matched |= (from..=to).contains(&status);
    }
    Ok(matched)
}
pub(super) async fn address(
    app: &Arc<App>,
    ctx: &Context,
    group: &Value,
    target: &Value,
    port: u16,
) -> Result<SocketAddr, Error> {
    let host = target_host(app, ctx, group, target, port).await?;
    let ip = host.parse().map_err(|_| Error::internal("Invalid target address"))?;
    Ok(SocketAddr::new(ip, port))
}

async fn target_host(
    app: &Arc<App>,
    ctx: &Context,
    group: &Value,
    target: &Value,
    port: u16,
) -> Result<String, Error> {
    if group["TargetType"] == "ip"
        && required(target, "Id")?
            .parse::<std::net::Ipv6Addr>()
            .is_ok_and(|address| !address.is_loopback())
    {
        return Err(Error::unsupported("IPv6 target routing beyond loopback"));
    }
    if let Some(address) = super::ecs::address(app, ctx, group, target, port).await? {
        return Ok(address);
    }
    if let Some(address) = super::network_catalog::address(app, ctx, group, target, port).await? {
        return Ok(address);
    }
    #[cfg(not(feature = "ec2"))]
    return Err(Error::unsupported(
        "Restore EC2 to use the saved local network catalog",
    ));
    #[cfg(feature = "ec2")]
    {
        let id = required(target, "Id")?;
        if group["TargetType"] == "instance" {
            return aws_mock::ec2_catalog::forward_port(&app.store, ctx, id, port).await;
        }
        let instance = {
            let db = app.store.lock()?;
            ec2::list(&db, ctx, "instance")?.into_iter().find(|i| {
                i["vpcId"] == group["VpcId"]
                    && i["privateIpAddress"] == id
                    && i["instanceState"]["name"] != "terminated"
            })
        };
        if let Some(instance) = instance {
            return aws_mock::ec2_catalog::forward_port(
                &app.store,
                ctx,
                required(&instance, "instanceId")?,
                port,
            )
            .await;
        }
        #[cfg(feature = "ecs")]
        if let Some(address) = app
            .tasks
            .forward_port(ctx, required(group, "VpcId")?, id, port)?
        {
            return Ok(address);
        }
        #[cfg(not(feature = "ecs"))]
        {
            let managed: bool = app.store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.privateIpAddress')=?4 AND json_extract(attributes,'$.ecsTask') IS NOT NULL)",params![ctx.account,ctx.region,required(group,"VpcId")?,id],|r|r.get(0))?;
            if managed {
                return Err(Error::new(
                    "EcsTargetModuleUnavailable",
                    "ECS module is required to reach this target",
                ));
            }
        }
        Ok(id.to_owned())
    }
}
fn wildcard(pattern: &str, value: &str, ignore_case: bool) -> bool {
    let (pattern, value) = if ignore_case {
        (pattern.to_lowercase(), value.to_lowercase())
    } else {
        (pattern.to_owned(), value.to_owned())
    };
    let regex = format!(
        "^{}$",
        regex::escape(&pattern)
            .replace("\\*", ".*")
            .replace("\\?", ".")
    );
    regex::Regex::new(&regex).is_ok_and(|r| r.is_match(&value))
}
fn matches(
    rule: &Value,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    peer: SocketAddr,
) -> bool {
    list(rule, "Conditions").iter().all(|condition| {
        let field = text(condition, "Field");
        let config = match field {
            "host-header" => "HostHeaderConfig",
            "path-pattern" => "PathPatternConfig",
            "http-request-method" => "HttpRequestMethodConfig",
            "http-header" => "HttpHeaderConfig",
            "query-string" => "QueryStringConfig",
            "source-ip" => "SourceIpConfig",
            _ => return false,
        };
        let values = list(&condition[config], "Values");
        match field {
            "host-header" => {
                let host = headers
                    .get("host")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .split(':')
                    .next()
                    .unwrap_or_default();
                values
                    .iter()
                    .any(|v| v.as_str().is_some_and(|p| wildcard(p, host, true)))
            }
            "path-pattern" => values
                .iter()
                .any(|v| v.as_str().is_some_and(|p| wildcard(p, uri.path(), false))),
            "http-request-method" => values.iter().any(|v| v == method.as_str()),
            "http-header" => headers
                .get_all(text(&condition[config], "HttpHeaderName"))
                .iter()
                .filter_map(|v| v.to_str().ok())
                .any(|v| {
                    values
                        .iter()
                        .any(|p| p.as_str().is_some_and(|p| wildcard(p, v, true)))
                }),
            "query-string" => values.iter().any(|v| {
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()).any(
                    |(key, value)| {
                        (v.get("Key").is_none() || wildcard(text(v, "Key"), &key, true))
                            && wildcard(text(v, "Value"), &value, true)
                    },
                )
            }),
            "source-ip" => values.iter().any(|v| {
                v.as_str()
                    .and_then(|s| s.parse::<ipnet::IpNet>().ok())
                    .is_some_and(|net| net.contains(&peer.ip()))
            }),
            _ => false,
        }
    })
}
pub(super) fn hop(name: &str, headers: &HeaderMap) -> bool {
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
async fn invoke(
    State(endpoint): State<Arc<Endpoint>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(scheme): Extension<axum::http::uri::Scheme>,
    mut request: axum::extract::Request,
) -> Response {
    let websocket = match crate::websocket::requested(&request) {
        Ok(value) => value,
        Err(error) => return (error.status, error.message).into_response(),
    };
    let upgrade = websocket.then(|| hyper::upgrade::on(&mut request));
    let (method, uri, mut headers) = (
        request.method().clone(),
        request.uri().clone(),
        request.headers().clone(),
    );
    let body = match Bytes::from_request(request, &()).await {
        Ok(body) => body,
        Err(rejection) => return rejection.into_response(),
    };
    if websocket && !body.is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if let Some(authority) = uri.authority() {
        match authority.as_str().parse() {
            Ok(host) => {
                headers.insert("host", host);
            }
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        }
    }
    let Some(app) = endpoint.app.upgrade() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let result = serve(
        &app,
        &endpoint,
        peer,
        (method, scheme),
        &uri,
        &headers,
        (body, upgrade),
    )
    .await;
    match result {
        Ok(response) => response,
        Err(error) => {
            tracing::debug!(%error,"Load balancer request failed");
            (error.status, error.message).into_response()
        }
    }
}
pub(super) fn failure(status: StatusCode, message: &str) -> Error {
    let mut error = Error::new("LoadBalancerError", message);
    error.status = status;
    error
}
async fn serve(
    app: &Arc<App>,
    endpoint: &Endpoint,
    peer: SocketAddr,
    (method, scheme): (Method, axum::http::uri::Scheme),
    uri: &Uri,
    headers: &HeaderMap,
    (body, mut upgrade): (Bytes, Option<hyper::upgrade::OnUpgrade>),
) -> Result<Response, Error> {
    let (listener, listener_settings, lb_settings, action) = {
        let db = app.store.lock()?;
        let (listener, settings) = load(&db, &endpoint.ctx, "listener", &endpoint.listener)?;
        let (_, lb_settings) = load(
            &db,
            &endpoint.ctx,
            "loadbalancer",
            required(&listener, "LoadBalancerArn")?,
        )?;
        let mut rules = resources(&db, &endpoint.ctx, "rule")?
            .into_iter()
            .filter(|(_, p)| p["listener"] == endpoint.listener)
            .map(|(r, _)| r)
            .collect::<Vec<_>>();
        rules.sort_by_key(|r| text(r, "Priority").parse::<u32>().unwrap_or(u32::MAX));
        let rule = rules
            .iter()
            .find(|r| r["IsDefault"] == true || matches(r, &method, uri, headers, peer))
            .ok_or_else(|| failure(StatusCode::SERVICE_UNAVAILABLE, "No listener action"))?;
        let action = rule["Actions"][0].clone();
        (listener, settings, lb_settings, action)
    };
    let mut sticky_cookie = None;
    let mut target_cookie = None;
    let mut tunnel = None;
    let mut response = match text(&action, "Type") {
        "fixed-response" => {
            let config = &action["FixedResponseConfig"];
            let status = text(config, "StatusCode")
                .parse::<u16>()
                .ok()
                .and_then(|v| StatusCode::from_u16(v).ok())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let content_type = config["ContentType"].as_str().unwrap_or("text/plain");
            (
                status,
                [("content-type", content_type)],
                text(config, "MessageBody").to_owned(),
            )
                .into_response()
        }
        "redirect" => {
            let config = &action["RedirectConfig"];
            let host = headers
                .get("host")
                .and_then(|h| h.to_str().ok())
                .unwrap_or("localhost");
            let hostname = host.split(':').next().unwrap_or(host);
            let port = listener["Port"].to_string();
            let path = uri.path().trim_start_matches('/');
            let query = uri.query().unwrap_or_default();
            let expand = |value: &str| {
                value
                    .replace("#{protocol}", scheme.as_str())
                    .replace("#{host}", hostname)
                    .replace("#{port}", &port)
                    .replace("#{path}", path)
                    .replace("#{query}", query)
            };
            let protocol =
                expand(config["Protocol"].as_str().unwrap_or("#{protocol}")).to_lowercase();
            let host = expand(config["Host"].as_str().unwrap_or("#{host}"));
            let port = expand(config["Port"].as_str().unwrap_or("#{port}"));
            let path = expand(config["Path"].as_str().unwrap_or("/#{path}"));
            let query = expand(config["Query"].as_str().unwrap_or("#{query}"));
            let mut location = format!("{protocol}://{host}");
            if !((protocol == "http" && port == "80") || (protocol == "https" && port == "443")) {
                location.push(':');
                location.push_str(&port);
            }
            location.push_str(&path);
            if !query.is_empty() {
                location.push('?');
                location.push_str(&query);
            }
            let status = if config["StatusCode"] == "HTTP_301" {
                StatusCode::MOVED_PERMANENTLY
            } else {
                StatusCode::FOUND
            };
            (status, [("location", location)]).into_response()
        }
        "forward" => {
            let (group, private) = {
                let db = app.store.lock()?;
                let (selected, cookie) = super::forwarding::select(
                    &db,
                    &endpoint.ctx,
                    required(&listener, "LoadBalancerArn")?,
                    &action,
                    headers,
                )?;
                sticky_cookie = cookie;
                load(&db, &endpoint.ctx, "targetgroup", &selected)?
            };
            let active = list(&private, "targets")
                .into_iter()
                .filter(|t| t.get("removeAt").is_none())
                .collect::<Vec<_>>();
            let healthy = active
                .iter()
                .filter(|t| t["health"]["State"] == "healthy")
                .collect::<Vec<_>>();
            let candidates = if healthy.is_empty() {
                active.iter().collect::<Vec<_>>()
            } else {
                healthy
            };
            if candidates.is_empty() {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "No registered targets",
                ));
            }
            if group["TargetType"] != "lambda"
                && let Err(error) = aws_mock::elbv2_catalog::metrics::record_bound(
                    &app.store,
                    &endpoint.ctx,
                    required(&listener, "LoadBalancerArn")?,
                    required(&group, "TargetGroupArn")?,
                    candidates.len(),
                    app.services.is_some(),
                )
            {
                // A metric-store failure must not prevent client traffic from reaching a target.
                tracing::warn!(%error, "Cannot record load balancer request count");
            }
            target_cookie = super::stickiness::TargetCookie::read(
                &*app.store.lock()?,
                &endpoint.ctx,
                required(&listener, "LoadBalancerArn")?,
                &group,
                &private["attributes"],
                headers,
            )?;
            let pinned = target_cookie.as_ref().and_then(|cookie| {
                candidates
                    .iter()
                    .position(|t| t["health"]["State"] == "healthy" && cookie.matches(&t["Target"]))
            });
            let (index, in_flight) = app.load_balancers.requests.select(
                required(&listener, "LoadBalancerArn")?,
                required(&group, "TargetGroupArn")?,
                &candidates,
                text(&private["attributes"], "load_balancing.algorithm.type"),
                pinned,
            )?;
            let target = &candidates[index]["Target"];
            if let Some(cookie) = &mut target_cookie {
                cookie.target = target.clone();
            }
            let settings = &lb_settings["attributes"];
            let mut forwarded = HeaderMap::new();
            for (name, value) in headers {
                if !hop(name.as_str(), headers) {
                    forwarded.append(name.clone(), value.clone());
                }
            }
            let forwarded_for = match text(settings, "routing.http.xff_header_processing.mode") {
                "remove" => None,
                "preserve" => headers.get("x-forwarded-for").cloned(),
                _ => {
                    let client = if settings["routing.http.xff_client_port.enabled"] == "true" {
                        peer.to_string()
                    } else {
                        peer.ip().to_string()
                    };
                    let value = headers
                        .get("x-forwarded-for")
                        .and_then(|v| v.to_str().ok())
                        .map(|v| format!("{v}, {client}"))
                        .unwrap_or(client);
                    Some(value.parse().expect("forwarded address"))
                }
            };
            forwarded.remove("x-forwarded-for");
            if let Some(value) = forwarded_for {
                forwarded.insert("x-forwarded-for", value);
            }
            forwarded.insert(
                "x-forwarded-proto",
                scheme.as_str().parse().expect("protocol"),
            );
            forwarded.insert(
                "x-forwarded-port",
                listener["Port"].to_string().parse().expect("port"),
            );
            if settings["routing.http.preserve_host_header.enabled"] != "true"
                && let Some(host) = headers.get("host").and_then(|v| v.to_str().ok())
            {
                let host = host.split(':').next().unwrap_or(host);
                let host = if listener["Port"] == 80 || listener["Port"] == 443 {
                    host.to_owned()
                } else {
                    format!("{host}:{}", listener["Port"])
                };
                forwarded.insert(
                    "host",
                    host.parse()
                        .map_err(|_| failure(StatusCode::BAD_REQUEST, "Invalid host"))?,
                );
            }
            if group["TargetType"] == "lambda" {
                if headers.contains_key("upgrade") {
                    return Err(failure(
                        StatusCode::BAD_REQUEST,
                        "Lambda targets do not support upgrades",
                    ));
                }
                if let Some(length) = headers.get("content-length") {
                    forwarded.insert("content-length", length.clone());
                }
                super::lambda::forward(
                    app,
                    &endpoint.ctx,
                    &group,
                    &private,
                    target,
                    &method,
                    uri,
                    forwarded,
                    body,
                )
                .await?
            } else {
                let port = target["Port"].as_u64().expect("target port") as u16;
                let address = address(app, &endpoint.ctx, &group, target, port)
                    .await
                    .map_err(|error| {
                        if error.code == "EcsTargetModuleUnavailable" {
                            failure(StatusCode::SERVICE_UNAVAILABLE, &error.message)
                        } else {
                            failure(StatusCode::BAD_GATEWAY, "Target instance is unavailable")
                        }
                    })?;
                let target_url = format!(
                    "{}://{address}{}",
                    text(&group, "Protocol").to_lowercase(),
                    uri.path_and_query().map(|v| v.as_str()).unwrap_or("/")
                );
                let timeout = text(settings, "idle_timeout.timeout_seconds")
                    .parse::<u64>()
                    .unwrap_or(60);
                let websocket = upgrade.is_some();
                if websocket {
                    forwarded.insert("connection", "upgrade".parse().expect("upgrade"));
                    forwarded.insert("upgrade", "websocket".parse().expect("websocket"));
                }
                let mut request = app
                    .load_balancers
                    .client
                    .request(method, &target_url)
                    .headers(forwarded)
                    .body(body)
                    .timeout(Duration::from_secs(timeout));
                if websocket {
                    request = request.version(axum::http::Version::HTTP_11);
                }
                let mut upstream = request.send().await.map_err(|e| {
                    failure(
                        if e.is_timeout() {
                            StatusCode::GATEWAY_TIMEOUT
                        } else {
                            StatusCode::BAD_GATEWAY
                        },
                        "Target request failed",
                    )
                })?;
                let status = upstream.status();
                let switching = status == StatusCode::SWITCHING_PROTOCOLS;
                if switching {
                    if !websocket {
                        return Err(failure(
                            StatusCode::BAD_GATEWAY,
                            "Unexpected target upgrade",
                        ));
                    }
                    crate::websocket::validate_response(headers, upstream.headers())?;
                }
                let mut response_headers = upstream.headers().clone();
                let remove = response_headers
                    .keys()
                    .filter(|n| hop(n.as_str(), &response_headers))
                    .cloned()
                    .collect::<Vec<_>>();
                for name in remove {
                    response_headers.remove(name);
                }
                if switching {
                    response_headers.insert("connection", "upgrade".parse().expect("upgrade"));
                    response_headers.insert("upgrade", "websocket".parse().expect("websocket"));
                    let outgoing = upstream
                        .upgrade()
                        .await
                        .map_err(|_| failure(StatusCode::BAD_GATEWAY, "Target upgrade failed"))?;
                    tunnel = Some((
                        upgrade.take().expect("upgrade"),
                        outgoing,
                        group.clone(),
                        target.clone(),
                        Duration::from_secs(timeout),
                        in_flight,
                    ));
                    (status, response_headers, Bytes::new()).into_response()
                } else {
                    let mut body = Vec::new();
                    while let Some(chunk) = upstream
                        .chunk()
                        .await
                        .map_err(|_| failure(StatusCode::BAD_GATEWAY, "Target response failed"))?
                    {
                        if body.len().saturating_add(chunk.len()) > LIMIT {
                            return Err(failure(
                                StatusCode::BAD_GATEWAY,
                                "Target response exceeds local size limit",
                            ));
                        }
                        body.extend_from_slice(&chunk);
                    }
                    (status, response_headers, body).into_response()
                }
            }
        }
        _ => {
            return Err(failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unsupported listener action",
            ));
        }
    };
    if let Some(cookie) = target_cookie {
        cookie.finish(
            &*app.store.lock()?,
            &endpoint.ctx,
            required(&listener, "LoadBalancerArn")?,
            headers,
            response.headers_mut(),
        )?;
    }
    if let Some(cookie) = sticky_cookie {
        response.headers_mut().append(
            "set-cookie",
            format!("AWSALBTG={cookie}")
                .parse()
                .expect("stickiness cookie"),
        );
        if headers.contains_key("origin")
            || super::forwarding::cookies(headers).any(|(name, _)| name == "AWSALBTGCORS")
        {
            response.headers_mut().append(
                "set-cookie",
                format!("AWSALBTGCORS={cookie}; SameSite=None; Secure")
                    .parse()
                    .expect("CORS cookie"),
            );
        }
    }
    if listener_settings["attributes"]["routing.http.response.server.enabled"] != "false" {
        response
            .headers_mut()
            .insert("server", "awselb/2.0".parse().expect("server"));
    }
    if let Some((incoming, outgoing, group, target, idle, in_flight)) = tunnel {
        let app = app.clone();
        let ctx = endpoint.ctx.clone();
        let closed = endpoint.closed.clone();
        tokio::spawn(async move {
            if let Err(error) = super::websocket::relay(
                app,
                ctx,
                (group, target),
                (incoming, outgoing),
                idle,
                closed,
                in_flight,
            )
            .await
            {
                tracing::debug!(%error, "WebSocket connection closed");
            }
        });
    }
    Ok(response)
}

struct Probe {
    ctx: Context,
    group: Value,
    target: Value,
    multi_value: bool,
}
fn probes(app: &App, limit: usize) -> Result<Vec<Probe>, Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let now = chrono::Utc::now().timestamp_millis();
    tx.execute("DELETE FROM elbv2_group_cookies WHERE expires<=?1", [now])?;
    tx.execute("DELETE FROM elbv2_target_cookies WHERE expires<=?1", [now])?;
    let live = tx
        .prepare("SELECT arn FROM elbv2_resources WHERE kind IN ('loadbalancer','targetgroup')")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<Result<BTreeSet<_>, _>>()?;
    app.load_balancers.requests.retain_resources(&live)?;
    let rows = {
        let mut stmt = tx.prepare(
            "SELECT account,region,document,internal FROM elbv2_resources WHERE kind='targetgroup'",
        )?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut jobs = vec![];
    for (account, region, doc, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let group: Value = serde_json::from_str(&doc)?;
        let mut private: Value = serde_json::from_str(&raw)?;
        let associated =
            !super::control::associations(&tx, &ctx, required(&group, "TargetGroupArn")?)?
                .is_empty();
        let multi_value = private["attributes"]["lambda.multi_value_headers.enabled"] == "true";
        let targets = private["targets"]
            .as_array_mut()
            .ok_or_else(|| Error::internal("Missing target list"))?;
        let previous = targets.len();
        targets.retain(|t| t["removeAt"].as_i64().is_none_or(|time| time > now));
        let mut changed = previous != targets.len();
        for target in targets.iter_mut() {
            if associated
                && group["HealthCheckEnabled"] != false
                && (group["TargetType"] != "lambda" || cfg!(feature = "lambda"))
                && jobs.len() < limit
                && target.get("removeAt").is_none()
                && target["nextCheck"].as_i64().unwrap_or(0) <= now
            {
                changed = true;
                target["nextCheck"] =
                    json!(now + group["HealthCheckIntervalSeconds"].as_i64().unwrap_or(30) * 1000);
                jobs.push(Probe {
                    ctx: ctx.clone(),
                    group: group.clone(),
                    target: target.clone(),
                    multi_value,
                });
            }
        }
        if changed {
            save(&tx, &ctx, "targetgroup", &group, &private)?;
        }
    }
    tx.commit()?;
    Ok(jobs)
}
async fn probe(app: &Arc<App>, job: Probe) -> Result<(), Error> {
    let status = async {
        if job.group["TargetType"] == "lambda" {
            return super::lambda::probe(
                app,
                &job.ctx,
                &job.group,
                &job.target["Target"],
                job.multi_value,
            )
            .await;
        }
        let port = if job.group["HealthCheckPort"] == "traffic-port" {
            job.target["Target"]["Port"].as_u64().expect("port") as u16
        } else {
            text(&job.group, "HealthCheckPort")
                .parse::<u16>()
                .expect("health port")
        };
        let address = address(app, &job.ctx, &job.group, &job.target["Target"], port).await?;
        if job.group["HealthCheckProtocol"] == "TCP" {
            return tokio::time::timeout(
                Duration::from_secs(
                    job.group["HealthCheckTimeoutSeconds"]
                        .as_u64()
                        .unwrap_or(10),
                ),
                async {
                    let stream = tokio::net::TcpStream::connect(address).await?;
                    if Some(address.ip()) != text(&job.target["Target"], "Id").parse().ok() {
                        // QEMU/Docker forwards accept locally before dialing the actual target.
                        // A successful local handshake alone can hide a refused guest port.
                        let mut byte = [0];
                        match tokio::time::timeout(
                            Duration::from_millis(250),
                            stream.peek(&mut byte),
                        )
                        .await
                        {
                            Ok(Ok(0)) => {
                                return Err(std::io::Error::new(
                                    std::io::ErrorKind::ConnectionRefused,
                                    "Forwarded target closed the connection",
                                ));
                            }
                            Ok(Err(error)) => return Err(error),
                            _ => {}
                        }
                    }
                    Ok::<_, std::io::Error>(())
                },
            )
            .await
            .map_err(|_| Error::new("Target.Timeout", "TCP health check timed out"))?
            .map(|_| ())
            .map_err(|e| Error::new("Target.FailedHealthChecks", e.to_string()));
        }
        let endpoint = format!(
            "{}://{address}{}",
            text(&job.group, "HealthCheckProtocol").to_lowercase(),
            text(&job.group, "HealthCheckPath")
        );
        let response = app
            .load_balancers
            .client
            .get(endpoint)
            .header("user-agent", "ELB-HealthChecker/2.0")
            .timeout(Duration::from_secs(
                job.group["HealthCheckTimeoutSeconds"].as_u64().unwrap_or(5),
            ))
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    if e.is_timeout() {
                        "Target.Timeout"
                    } else {
                        "Target.FailedHealthChecks"
                    },
                    e.to_string(),
                )
            })?;
        if status_match(
            required(&job.group["Matcher"], "HttpCode")?,
            response.status().as_u16(),
            super::network::is_network(&job.group),
        )? {
            Ok(())
        } else {
            Err(Error::new(
                "Target.ResponseCodeMismatch",
                format!(
                    "Health checks failed with these codes: [{}]",
                    response.status().as_u16()
                ),
            ))
        }
    }
    .await;
    if status
        .as_ref()
        .is_err_and(|error| error.code == "EcsTargetModuleUnavailable")
    {
        return Ok(());
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let (group, mut private) = match load(
        &tx,
        &job.ctx,
        "targetgroup",
        required(&job.group, "TargetGroupArn")?,
    ) {
        Ok(v) => v,
        Err(e) if e.code == "TargetGroupNotFound" => return Ok(()),
        Err(e) => return Err(e),
    };
    if group["TargetType"] == "lambda"
        && (private["attributes"]["lambda.multi_value_headers.enabled"] == "true")
            != job.multi_value
    {
        return Ok(());
    }
    for key in [
        "HealthCheckEnabled",
        "HealthCheckProtocol",
        "HealthCheckPort",
        "HealthCheckPath",
        "HealthCheckTimeoutSeconds",
        "Matcher",
    ] {
        if group[key] != job.group[key] {
            return Ok(());
        }
    }
    if let Some(target) = private["targets"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Missing targets"))?
        .iter_mut()
        .find(|t| t["generation"] == job.target["generation"] && t.get("removeAt").is_none())
    {
        match status {
            Ok(()) => {
                target["failures"] = json!(0);
                target["successes"] = json!(target["successes"].as_u64().unwrap_or(0) + 1);
                if target["health"]["State"] == "initial"
                    || target["successes"].as_u64().unwrap_or(0)
                        >= group["HealthyThresholdCount"].as_u64().unwrap_or(5)
                {
                    target["health"] = json!({"State":"healthy"});
                }
            }
            Err(error) => {
                target["successes"] = json!(0);
                target["failures"] = json!(target["failures"].as_u64().unwrap_or(0) + 1);
                if target["failures"].as_u64().unwrap_or(0)
                    >= group["UnhealthyThresholdCount"].as_u64().unwrap_or(2)
                {
                    target["health"] = json!({"State":"unhealthy","Reason":if error.code.starts_with("Target."){error.code.as_str()}else{"Target.FailedHealthChecks"},"Description":error.message});
                }
            }
        }
        save(&tx, &job.ctx, "targetgroup", &group, &private)?;
    }
    tx.commit()?;
    Ok(())
}
pub(crate) async fn monitor(app: Weak<App>) {
    let mut interval = tokio::time::interval(Duration::from_millis(200));
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {_=interval.tick()=>{},result=tasks.join_next(),if !tasks.is_empty()=>{if let Some(Err(error))=result{tracing::error!(%error,"Load balancer health check task failed");}}}
        let Some(app) = app.upgrade() else {
            return;
        };
        match probes(&app, 32usize.saturating_sub(tasks.len())) {
            Ok(jobs) => {
                for job in jobs {
                    let app = app.clone();
                    tasks.spawn(async move {
                        if let Err(error) = probe(&app, job).await {
                            tracing::error!(%error,"Load balancer health check failed");
                        }
                    });
                }
            }
            Err(error) => tracing::error!(%error,"Cannot schedule load balancer health checks"),
        }
    }
}

pub(crate) async fn monitor_metrics(app: Weak<App>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) = aws_mock::elbv2_catalog::metrics::publish_discovered(
            &app.store,
            app.services.as_ref(),
        )
        .await
        {
            tracing::warn!(%error, "Load balancer metric publication will retry");
        }
    }
}
