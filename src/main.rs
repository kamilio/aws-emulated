mod ec2;
mod kafka;
mod msk;
mod protocol;
mod s3;
mod sqs;
mod store;

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, Method, Uri},
    response::Response,
    routing::get,
};
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::sync::Notify;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    #[arg(long, env = "AWS_MOCK_BIND", default_value = "127.0.0.1:4566")]
    bind: SocketAddr,
    #[arg(long, env = "AWS_MOCK_DATA", default_value = "data/aws-mock.sqlite")]
    data: PathBuf,
    #[arg(long, env = "AWS_MOCK_ENDPOINT")]
    endpoint: Option<String>,
    #[arg(long, env = "AWS_MOCK_REDPANDA", default_value = "redpanda")]
    redpanda: PathBuf,
    #[arg(long, env = "AWS_MOCK_QEMU", default_value = "qemu-system-x86_64")]
    qemu: PathBuf,
    #[arg(long, env = "AWS_MOCK_QEMU_IMG", default_value = "qemu-img")]
    qemu_img: PathBuf,
    /// Map an AWS AMI ID to a local x86_64 cloud image: ami-0123456789abcdef0=/path/image.qcow2.
    #[arg(long, env = "AWS_MOCK_EC2_IMAGE", value_delimiter = ',')]
    ec2_image: Vec<String>,
}

struct App {
    store: store::Store,
    endpoint: String,
    messages: Notify,
    brokers: msk::Brokers,
    instances: ec2::instances::Instances,
    api_address: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "aws_mock=info".into()),
        )
        .init();
    let args = Args::parse();
    let store = store::Store::open(&args.data)?;
    let listener = tokio::net::TcpListener::bind(args.bind).await?;
    let address = listener.local_addr()?;
    let endpoint = args.endpoint.unwrap_or_else(|| {
        let ip = if address.ip().is_unspecified() {
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        } else {
            address.ip()
        };
        format!("http://{}", SocketAddr::new(ip, address.port()))
    });
    let endpoint = url::Url::parse(&endpoint)?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host_str().is_none()
        || endpoint.path() != "/"
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err("--endpoint must be an HTTP(S) origin".into());
    }
    let app = Arc::new(App {
        store,
        endpoint: endpoint.as_str().trim_end_matches('/').to_owned(),
        messages: Notify::new(),
        brokers: msk::Brokers::new(
            args.redpanda,
            args.data.with_extension("msk"),
            address.ip(),
            endpoint
                .host()
                .expect("validated endpoint host")
                .to_string(),
        )?,
        instances: ec2::instances::Instances::new(
            args.qemu,
            args.qemu_img,
            args.ec2_image,
            args.data.with_extension("ec2"),
        )?,
        api_address: address,
    });
    msk::restore(&app).await?;
    ec2::instances::restore(&app).await?;
    let instance_monitor = tokio::spawn(ec2::instances::monitor(Arc::downgrade(&app)));
    let broker_monitor = tokio::spawn(msk::monitor(Arc::downgrade(&app)));
    let router = Router::new()
        .route(
            "/health",
            get(|| async {
                axum::Json(serde_json::json!({"status":"running", "services":{"sqs":"running","ec2":"running","sts":"running","kafka":"running"}}))
            }),
        )
        .fallback(dispatch)
        .layer(DefaultBodyLimit::max(128 * 1024 * 1024))
        .with_state(app.clone());
    tracing::info!(%address, "AWS endpoint listening");
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown())
        .await;
    instance_monitor.abort();
    let _ = instance_monitor.await;
    broker_monitor.abort();
    let _ = broker_monitor.await;
    app.instances.stop_all().await;
    app.brokers.stop_all().await;
    result?;
    Ok(())
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! { _ = ctrl_c => {}, _ = terminate.recv() => {} }
    }
    #[cfg(not(unix))]
    ctrl_c.await;
}

async fn dispatch(
    State(app): State<Arc<App>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if method == Method::GET
        && let Some(response) = ec2::instances::seed(&app, &uri)
    {
        return response;
    }
    let context = protocol::Context::from_request(&headers, &uri, &app.endpoint);
    if s3::is_request(&method, &uri, &headers) {
        return s3::handle(&app.store, &context, &method, &uri, &headers, body);
    }
    let request = match protocol::Request::parse(&method, &uri, &headers, &body) {
        Ok(request) => request,
        Err(error) => return error.json_response(),
    };
    tracing::debug!(service = %request.service, action = %request.action, region = %context.region, "AWS request");
    let result = match request.service.as_str() {
        "sqs" => sqs::handle(&app, &context, &request.action, request.input).await,
        "ec2" => ec2::handle(&app, &context, &request.action, &request.input).await,
        "kafka" => msk::handle(&app, &context, &request.action, request.input).await,
        "sts" if request.action == "GetCallerIdentity" => Ok(serde_json::json!({
            "Account":context.account, "Arn":format!("arn:{}:iam::{}:root", context.partition(), context.account), "UserId":context.account
        })),
        _ => Err(protocol::Error::unsupported(&request.action)),
    };
    protocol::respond(&request.service, &request.action, request.query, result)
}
