#[cfg(feature = "elbv2")]
mod websocket;
#[cfg(feature = "elbv2")]
use aws_mock::Error;
#[cfg(feature = "autoscaling")]
mod autoscaling;
#[cfg(feature = "ec2")]
mod ec2;
#[cfg(feature = "elbv2")]
mod elbv2;
mod endpoints;
mod https;
#[cfg(feature = "msk")]
mod kafka;
#[cfg(feature = "msk")]
mod msk;
mod stack;
mod local;
mod endpoint_cli;
#[cfg(any(feature = "ecs", feature = "rds", feature = "elasticache"))]
mod doctor;
#[cfg(feature = "ecs")]
mod ecs_cli;
#[cfg(feature = "ecs")]
mod container;
mod mock;
mod terraform;
use aws_mock::Store;
#[cfg(feature = "dynamodb")]
use aws_mock::dynamodb;
#[cfg(feature = "iam")]
use aws_mock::iam;
#[cfg(feature = "kms")]
use aws_mock::kms;
#[cfg(feature = "lambda")]
use aws_mock::lambda;
#[cfg(feature = "logs")]
use aws_mock::logs;
use aws_mock::protocol;
#[cfg(feature = "rds")]
use aws_mock::rds;
#[cfg(feature = "s3")]
use aws_mock::s3;
#[cfg(feature = "secretsmanager")]
use aws_mock::secretsmanager;
#[cfg(feature = "sns")]
use aws_mock::sns;
#[cfg(feature = "sqs")]
use aws_mock::sqs;
#[cfg(feature = "ssm")]
use aws_mock::ssm;
#[cfg(feature = "sts")]
use aws_mock::sts;

use axum::{
    Router,
    body::Bytes,
    extract::{ConnectInfo, DefaultBodyLimit, State},
    http::{HeaderMap, Method, Uri},
    response::Response,
    routing::get,
};
use clap::{CommandFactory, FromArgMatches, Parser};
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
#[cfg(feature = "sqs")]
use tokio::sync::Notify;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,
    /// API listener. Stack uses this IP with a separate persistent port per service.
    #[arg(
        long,
        global = true,
        env = "AWS_MOCK_BIND",
        default_value = "127.0.0.1:4566"
    )]
    bind: SocketAddr,
    /// Applied EC2 Standard On-Demand vCPU quota reported by Service Quotas.
    #[cfg(feature = "servicequotas")]
    #[arg(long, env = "AWS_MOCK_STANDARD_ON_DEMAND_VCPUS", default_value_t = 5)]
    standard_on_demand_vcpus: u32,
    #[arg(long, env = "AWS_MOCK_DATA", default_value = "data/aws-mock.sqlite")]
    data: PathBuf,
    #[arg(long, env = "AWS_MOCK_ENDPOINT")]
    endpoint: Option<String>,
    /// Accept HTTPS alongside HTTP on the API port, using a persistent local CA.
    #[arg(long, global = true, env = "AWS_MOCK_TLS")]
    tls: bool,
    /// Publish this process's endpoints as JSON after service startup.
    #[arg(long, env = "AWS_MOCK_ENDPOINT_FILE")]
    endpoint_file: Option<PathBuf>,
    /// Discover other local services through the stack endpoint file.
    #[arg(long, env = "AWS_MOCK_SERVICE_ENDPOINTS")]
    service_endpoints: Option<PathBuf>,
    /// Serve authoritative DNS on this UDP and TCP address.
    #[cfg(any(feature = "ec2", feature = "route53", feature = "ecs"))]
    #[arg(long, env = "AWS_MOCK_DNS_BIND")]
    dns_bind: Option<SocketAddr>,
    /// Account whose Route 53 zones are visible through the DNS listener.
    #[cfg(any(feature = "ec2", feature = "route53", feature = "ecs"))]
    #[arg(long, env = "AWS_MOCK_DNS_ACCOUNT", default_value = "000000000000")]
    dns_account: String,
    #[cfg(feature = "elasticache")]
    #[arg(long, env = "AWS_MOCK_REDIS_SERVER", default_value = "redis-server")]
    redis_server: PathBuf,
    /// Additional native Redis/Valkey server binaries; repeat for multiple versions.
    #[cfg(feature = "elasticache")]
    #[arg(long, env = "AWS_MOCK_CACHE_RUNTIMES", value_delimiter = ',')]
    cache_runtime: Vec<PathBuf>,
    /// Native memory budget for a micro cache node, scaled for larger node sizes.
    #[cfg(feature = "elasticache")]
    #[arg(long, env = "AWS_MOCK_CACHE_MEMORY_UNIT_MIB", default_value_t = 128)]
    cache_memory_unit_mib: u64,
    /// Native gocryptfs executable for encrypted cache and RDS storage and backups.
    #[cfg(any(feature = "elasticache", feature = "rds"))]
    #[arg(long, visible_alias = "storage-cryptfs", env = "AWS_MOCK_CACHE_CRYPTFS", default_value = "gocryptfs")]
    cache_cryptfs: PathBuf,
    #[cfg(feature = "rds")]
    #[arg(long, env = "AWS_MOCK_POSTGRES_BIN")]
    postgres_bin: Option<PathBuf>,
    /// Native MySQL server executable (install MySQL and client tools manually).
    #[cfg(feature = "rds")]
    #[arg(long, env = "AWS_MOCK_MYSQL_SERVER", default_value = "mysqld")]
    mysql_server: PathBuf,
    #[cfg(feature = "rds")]
    #[arg(long, env = "AWS_MOCK_MYSQL_CLIENT", default_value = "mysql")]
    mysql_client: PathBuf,
    /// Use a PGlite lease-protocol server executable instead of native PostgreSQL.
    #[cfg(feature = "rds")]
    #[arg(long, env = "AWS_MOCK_PGLITE_SERVER", conflicts_with = "postgres_bin")]
    pglite_server: Option<PathBuf>,
    #[cfg(feature = "msk")]
    #[arg(long, env = "AWS_MOCK_REDPANDA", default_value = "redpanda")]
    redpanda: PathBuf,
    #[cfg(any(feature = "ec2", feature = "lambda", feature = "eks", feature = "ecs"))]
    #[arg(long, env = "AWS_MOCK_QEMU", default_value = "qemu-system-x86_64")]
    qemu: PathBuf,
    #[cfg(any(feature = "ec2", feature = "eks", feature = "ecs"))]
    #[arg(long, env = "AWS_MOCK_QEMU_IMG", default_value = "qemu-img")]
    qemu_img: PathBuf,
    #[cfg(any(feature = "lambda", feature = "ecs", feature = "eks"))]
    #[arg(long, env = "AWS_MOCK_DOCKER", default_value = "docker")]
    docker: PathBuf,
    /// Run ECS tasks in an unprivileged Podman/QEMU VM without Docker.
    #[cfg(feature = "ecs")]
    #[arg(long, env = "AWS_MOCK_ECS_NATIVE")]
    ecs_native: bool,
    /// JSON mapping of ECS image names to installed local entryPoint/workingDirectory.
    /// Runs as the host user. Task user and read-only flags are metadata only.
    #[cfg(feature = "ecs")]
    #[arg(long, env = "AWS_MOCK_ECS_LOCAL", conflicts_with = "ecs_native")]
    ecs_local: Option<PathBuf>,
    /// Debian cloud image used by the native ECS runtime.
    #[cfg(feature = "ecs")]
    #[arg(long, env = "AWS_MOCK_ECS_IMAGE", default_value = ".tools/images/debian-12-genericcloud-amd64.qcow2")]
    ecs_image: PathBuf,
    /// Run newly created EKS clusters in native QEMU VMs.
    #[cfg(feature = "eks")]
    #[arg(long, env = "AWS_MOCK_EKS_NATIVE")]
    eks_native: bool,
    /// Pinned Debian cloud image used by native EKS nodes.
    #[cfg(feature = "eks")]
    #[arg(long, env = "AWS_MOCK_EKS_IMAGE", default_value = ".tools/images/debian-12-genericcloud-amd64.qcow2")]
    eks_image: PathBuf,
    /// k3s binary and airgap image archive installed by scripts/install-eks-runtime.sh.
    #[cfg(feature = "eks")]
    #[arg(long, env = "AWS_MOCK_EKS_RUNTIME", default_value = ".tools/eks")]
    eks_runtime: PathBuf,
    /// Address of this process reachable from EKS nodes; native VMs map the default to 10.0.2.2.
    #[cfg(feature = "eks")]
    #[arg(
        long,
        env = "AWS_MOCK_EKS_RUNTIME_HOST",
        default_value = "host.docker.internal"
    )]
    eks_runtime_host: String,
    /// Use Docker for Lambda functions instead of native ZIP processes and image VMs.
    #[cfg(feature = "lambda")]
    #[arg(long, env = "AWS_MOCK_LAMBDA_DOCKER")]
    lambda_docker: bool,
    /// Kernel/init directory installed by scripts/install-lambda-vm.sh.
    #[cfg(feature = "lambda")]
    #[arg(long, env = "AWS_MOCK_LAMBDA_VM", default_value = ".tools/lambda-vm")]
    lambda_vm: PathBuf,
    /// Address of this process as seen from Lambda containers on the Docker host network.
    #[cfg(feature = "lambda")]
    #[arg(
        long,
        env = "AWS_MOCK_LAMBDA_RUNTIME_HOST",
        default_value = "127.0.0.1"
    )]
    lambda_runtime_host: String,
    /// Map an AWS AMI ID to a local x86_64 cloud image: ami-0123456789abcdef0=/path/image.qcow2.
    #[cfg(feature = "ec2")]
    #[arg(long, env = "AWS_MOCK_EC2_IMAGE", value_delimiter = ',')]
    ec2_image: Vec<String>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Run standalone service executables with assigned ports and separate state.
    Stack(stack::Args),
    /// Serve local HTTP, GraphQL and streaming fixtures without upstream requests.
    Mock(mock::Args),
    /// Apply existing AWS Terraform in an isolated local working copy.
    Terraform(terraform::Args),
    /// Use Podman's remote client with the emulator's native container runtime.
    #[cfg(feature = "ecs")]
    Container(container::Args),
    /// Start or drain local ECS services.
    #[cfg(feature = "ecs")]
    Ecs(ecs_cli::Args),
    /// Resolve local workload addresses and register PrivateLink targets.
    Endpoint(endpoint_cli::Args),
    /// Check selected native runtimes and print manual installation instructions.
    #[cfg(any(feature = "ecs", feature = "rds", feature = "elasticache"))]
    Doctor(doctor::Args),
}

struct App {
    #[cfg(feature = "servicequotas")]
    standard_on_demand_vcpus: u32,
    #[cfg(feature = "eventbridgev2")]
    eventbridgev2_endpoint: String,
    #[cfg(feature = "cloudfront")]
    cloudfront_address: SocketAddr,
    #[cfg_attr(
        not(any(
            feature = "s3", feature = "sns", feature = "ecs", feature = "lambda", feature = "ec2", feature = "rds", feature = "elasticache"
        )),
        allow(dead_code)
    )]
    services: Option<aws_mock::discovery::Discovery>,
    #[cfg(any(feature = "ec2", feature = "route53", feature = "ecs"))]
    dns_address: Option<SocketAddr>,
    #[cfg(feature = "elbv2")]
    load_balancers: elbv2::Listeners,
    #[cfg_attr(
        not(any(
            feature = "s3",
            feature = "sqs",
            feature = "ec2",
            feature = "kms",
            feature = "secretsmanager",
            feature = "iam"
        )),
        allow(dead_code)
    )]
    store: Arc<Store>,
    endpoint: String,
    native_aws: bool,
    #[cfg(feature = "eks")]
    clusters: Arc<aws_mock::eks::Clusters>,
    #[cfg(feature = "elasticache")]
    caches: aws_mock::elasticache::Caches,
    #[cfg(feature = "rds")]
    databases: rds::Databases,
    #[cfg(feature = "rdsdata")]
    rds_data: Arc<aws_mock::rdsdata::DataApi>,
    #[cfg(feature = "lambda")]
    functions: Arc<lambda::Runtimes>,
    #[cfg(feature = "ecs")]
    tasks: Arc<aws_mock::ecs::Tasks>,
    #[cfg(feature = "lambda")]
    function_urls: lambda::Urls,
    #[cfg(feature = "sqs")]
    messages: Notify,
    #[cfg(feature = "msk")]
    brokers: msk::Brokers,
    #[cfg(feature = "ec2")]
    instances: ec2::instances::Instances,
    #[cfg(feature = "ec2")]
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
    let specification = Args::command();
    let matches = specification.clone().get_matches();
    let mut args = Args::from_arg_matches(&matches)?;
    match args.command.take() {
        Some(Command::Stack(stack_args)) => {
            let runtime = stack::runtime_environment(&specification, &matches)?;
            return stack::run(stack_args, args.bind, args.tls, runtime).await;
        }
        Some(Command::Mock(mock_args)) => return mock::run(mock_args, args.bind).await,
        Some(Command::Terraform(terraform_args)) => return terraform::run(terraform_args).await,
        #[cfg(feature = "ecs")]
        Some(Command::Container(container_args)) => return container::run(container_args).await,
        #[cfg(feature = "ecs")]
        Some(Command::Ecs(options)) => return ecs_cli::run(options).await,
        Some(Command::Endpoint(options)) => return endpoint_cli::run(options).await,
        #[cfg(any(feature = "ecs", feature = "rds", feature = "elasticache"))]
        Some(Command::Doctor(options)) => return doctor::run(options, &args).await,
        None => {}
    }
    let publication = args
        .endpoint_file
        .as_deref()
        .map(endpoints::Publication::new)
        .transpose()?;
    let store = Arc::new(Store::open(&args.data)?);
    #[cfg(feature = "sns")]
    {
        let signing_store = store.clone();
        tokio::task::spawn_blocking(move || sns::signing::initialize(&signing_store)).await??;
    }
    let address_path = args.data.with_added_extension("listener.json");
    let listener = endpoints::bind(&address_path, args.bind).await?;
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
    #[cfg(feature = "ecs")]
    let native_aws = args.ecs_native;
    #[cfg(not(feature = "ecs"))]
    let native_aws = false;
    let tls = if args.tls || native_aws { Some(https::Authority::open(store.clone(), &endpoint, native_aws).map_err(|e| e.to_string())?) } else { None };
    #[cfg(feature = "lambda")]
    let functions = Arc::new(
        lambda::Runtimes::new(
            args.docker.clone(),
            &args.data,
            address.ip(),
            args.lambda_runtime_host,
            store.clone(),
        )?
        .docker_for_zip(args.lambda_docker)
        .native_images(args.qemu.clone(), args.lambda_vm)
        .discovered_logs(args.service_endpoints.is_some())
        .discovery(
            args.service_endpoints
                .as_ref()
                .map(aws_mock::discovery::Discovery::new)
                .transpose()?,
        ),
    );
    #[cfg(any(feature = "ec2", feature = "route53", feature = "ecs"))]
    let dns_server = if let Some(bind) = args.dns_bind {
        if args.dns_account.len() != 12 || !args.dns_account.bytes().all(|b| b.is_ascii_digit()) {
            return Err("--dns-account must be a 12-digit account ID".into());
        }
        Some(aws_mock::dns::bind(store.clone(), bind, args.dns_account).await?)
    } else {
        None
    };
    #[cfg(feature = "ecs")]
    let tasks = {
        let mut tasks = aws_mock::ecs::Tasks::new(store.clone(), args.docker.clone(), &args.data)?;
        if args.ecs_native { tasks = tasks.native(&args.data, args.qemu.clone(), args.qemu_img.clone(), args.ecs_image)?; }
        if let Some(manifest) = &args.ecs_local { tasks = tasks.local(&args.data, manifest)?; }
        if let Some(path) = &args.service_endpoints {
            tasks = tasks.discovery(aws_mock::discovery::Discovery::new(path)?);
        }
        if let Some(bind) = args.dns_bind {
            tasks.enable_dns(bind.ip());
        }
        Arc::new(tasks)
    };
    #[cfg(feature = "ecs")]
    let ecs_worker = {
        let tasks = tasks.clone();
        tokio::spawn(async move {
            loop {
                if let Err(error) = tasks.tick().await {
                    tracing::warn!(%error,"ECS task worker will retry");
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        })
    };
    #[cfg(feature = "eks")]
    let eks_callback = {
        let mut callback = url::Url::parse("http://localhost/")?;
        callback
            .set_host(Some(&args.eks_runtime_host))
            .map_err(|_| "Invalid EKS runtime host")?;
        callback
            .set_port(Some(address.port()))
            .map_err(|_| "Invalid EKS callback port")?;
        callback.to_string()
    };
    #[cfg(feature = "eks")]
    let clusters = {
        let mut clusters = aws_mock::eks::Clusters::new(store.clone(), args.docker.clone(), &args.data, eks_callback)?;
        if args.eks_native {
            clusters = clusters.native(args.qemu.clone(), args.qemu_img.clone(), args.eks_image, args.eks_runtime)?;
        }
        if let Some(path) = &args.service_endpoints {
            clusters = clusters.discovered(aws_mock::discovery::Discovery::new(path)?);
        }
        Arc::new(clusters)
    };
    #[cfg(feature = "eks")]
    let eks_worker = {
        let clusters = clusters.clone();
        tokio::spawn(async move {
            loop {
                if let Err(error) = clusters.tick().await {
                    tracing::warn!(%error, "EKS worker will retry");
                }
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        })
    };
    let services = args
        .service_endpoints
        .as_ref()
        .map(aws_mock::discovery::Discovery::new)
        .transpose()?;
    #[cfg(feature = "cloudfront")]
    let cloudfront_viewer = aws_mock::cloudfront::bind_viewer(store.clone(),services.clone(),address.ip()).await?;
    let app = Arc::new(App {
        #[cfg(feature = "servicequotas")]
        standard_on_demand_vcpus: args.standard_on_demand_vcpus,
        #[cfg(feature = "eventbridgev2")]
        eventbridgev2_endpoint: format!("http://{}", SocketAddr::new(match address.ip() {
            std::net::IpAddr::V4(ip) if ip.is_unspecified() => std::net::Ipv4Addr::LOCALHOST.into(),
            std::net::IpAddr::V6(ip) if ip.is_unspecified() => std::net::Ipv6Addr::LOCALHOST.into(),
            ip => ip,
        }, address.port())),
        #[cfg(feature = "cloudfront")]
        cloudfront_address: cloudfront_viewer.address,
        #[cfg(feature = "eks")]
        clusters,
        #[cfg(feature = "ecs")]
        tasks,
        #[cfg(any(feature = "ec2", feature = "route53", feature = "ecs"))]
        dns_address: dns_server.as_ref().map(|server| server.address),
        #[cfg(feature = "elbv2")]
        load_balancers: elbv2::Listeners::new()?,
        #[cfg(feature = "lambda")]
        function_urls: lambda::Urls::new(
            store.clone(),
            functions.clone(),
            address.ip(),
            endpoint.as_str().trim_end_matches('/').to_owned(),
        ),
        #[cfg(feature = "lambda")]
        functions,
        #[cfg(feature = "elasticache")]
        caches: aws_mock::elasticache::Caches::new(args.redis_server, &args.data)?.with_runtimes(args.cache_runtime)?.with_memory_unit_mib(args.cache_memory_unit_mib)?.with_encryption_runtime(args.cache_cryptfs.clone()).with_identity(store.clone(), services.clone()),
        #[cfg(feature = "rdsdata")]
        rds_data: Arc::new(aws_mock::rdsdata::DataApi::default()),
        #[cfg(feature = "rds")]
        databases: rds::Databases::new(
            args.postgres_bin.unwrap_or_default(),
            &args.data,
            address.ip(),
            endpoint.host().expect("endpoint host").to_string(),
        )?
        .with_pglite(args.pglite_server)?.with_mysql(args.mysql_server, args.mysql_client)?.with_encryption_runtime(args.cache_cryptfs),
        services: services.clone(),
        store: store.clone(),
        endpoint: endpoint.as_str().trim_end_matches('/').to_owned(),
        native_aws,
        #[cfg(feature = "sqs")]
        messages: Notify::new(),
        #[cfg(feature = "msk")]
        brokers: msk::Brokers::new(
            args.redpanda,
            args.data.with_extension("msk"),
            address.ip(),
            endpoint
                .host()
                .expect("validated endpoint host")
                .to_string(),
            services.clone(),
        )?,
        #[cfg(feature = "ec2")]
        instances: ec2::instances::Instances::new(
            args.qemu,
            args.qemu_img,
            args.ec2_image,
            args.data.with_extension("ec2"),
            store.clone(),
        )?,
        #[cfg(feature = "ec2")]
        api_address: address,
    });
    #[cfg(feature = "elasticache")]
    app.caches.recover(&app.store).await?;
    #[cfg(feature = "rds")]
    app.databases.recover(&app.store).await?;
    #[cfg(feature = "lambda")]
    if let Err(error) = app.functions.recover_logs().await {
        tracing::warn!(%error,"Pending Lambda logs could not be recovered");
    }
    #[cfg(feature = "lambda")]
    app.function_urls.restore()?;
    #[cfg(feature = "msk")]
    msk::restore(&app).await?;
    #[cfg(feature = "msk")]
    msk::scram::reconcile(&app, true).await?;
    #[cfg(feature = "ec2")]
    ec2::instances::restore(&app).await?;
    #[cfg(feature = "autoscaling")]
    autoscaling::recover(&app)?;
    #[cfg(feature = "elbv2")]
    elbv2::restore(&app)?;
    #[cfg(all(feature = "route53", not(feature = "elbv2")))]
    if let Some(services) = app.services.clone() {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            while let Some(owner) = app.upgrade() {
                if let Err(error) = aws_mock::route53::refresh_aliases(&owner.store, &services).await {
                    tracing::debug!(%error, "Route 53 alias refresh will retry");
                }
                drop(owner);
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });
    }
    #[cfg(feature = "route53")]
    let route53_monitor = tokio::spawn(aws_mock::route53::monitor(app.store.clone()));
    #[cfg(feature = "elbv2")]
    let load_balancer_monitor = tokio::spawn(elbv2::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "elbv2")]
    let load_balancer_metrics_monitor = tokio::spawn(elbv2::monitor_metrics(Arc::downgrade(&app)));
    #[cfg(feature = "elbv2")]
    let load_balancer_network_monitor = tokio::spawn(elbv2::network_catalog::reconcile(Arc::downgrade(&app)));
    #[cfg(feature = "elbv2")]
    let load_balancer_role_monitor = tokio::spawn(elbv2::role::monitor(Arc::downgrade(&app)));
    #[cfg(all(feature = "resourcegroups", feature = "eventbridge"))]
    let resource_groups_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::resourcegroups::tick(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "Resource Groups membership reconciliation will retry");
                }
            }
        })
    };
    #[cfg(feature = "appconfig")]
    let deployment_monitor = {
        let store = Arc::downgrade(&app.store);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(store) = store.upgrade() else { break };
                if let Err(error) = aws_mock::appconfig::tick(&store) {
                    tracing::warn!(%error, "AppConfig deployment completion will retry");
                }
            }
        })
    };
    #[cfg(feature = "efs")]
    let efs_monitor = {
        let store = Arc::downgrade(&app.store);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(store) = store.upgrade() else { break };
                match tokio::task::spawn_blocking(move || aws_mock::efs::reconcile(&store)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::warn!(%error, "EFS replication will retry"),
                    Err(error) => tracing::error!(%error, "EFS replication worker failed"),
                }
            }
        })
    };
    #[cfg(feature = "cloudfront")]
    let cloudfront_certificate_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::cloudfront::reconcile_certificates(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "CloudFront certificate cleanup will retry");
                }
                if let Err(error) = aws_mock::cloudfront::deliver_standard_logs(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "CloudFront standard log delivery will retry");
                }
                if let Err(error) = aws_mock::cloudfront::reconcile_functions(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "CloudFront function store cleanup will retry");
                }
            }
        })
    };
    #[cfg(feature = "rdsdata")]
    let rds_data_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                app.rds_data.cleanup();
            }
        })
    };
    #[cfg(feature = "rds")]
    let rds_restore_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = rds::deliver_events(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "RDS event notification delivery will retry");
                }
                if let Err(error) = app.databases.delete_pending(&app.store).await {
                    tracing::warn!(%error, "RDS deletion reconciliation failed");
                }
                if let Err(error) = app.databases.copy_pending(&app.store).await {
                    tracing::warn!(%error, "RDS snapshot copy reconciliation failed");
                }
                if let Err(error) = app.databases.reconcile_roles(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "RDS service-linked role reconciliation will retry");
                }
                if let Err(error) = app.databases.reconcile_credentials(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "RDS remote credential reconciliation will retry");
                }
                if let Err(error) = app.databases.cleanup_networks(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "RDS network cleanup will retry");
                }
                if let Err(error) = app.databases.restore_pending(&app.store).await {
                    tracing::warn!(%error, "RDS snapshot restore reconciliation failed");
                }
                if app.services.is_some() {
                    if let Err(error) = app.databases.collect_logs_discovered(&app.store).await {
                        tracing::warn!(%error, "RDS log capture will retry");
                    }
                } else {
                    #[cfg(feature = "logs")]
                    if let Err(error) = app.databases.collect_logs(&app.store).await {
                        tracing::warn!(%error, "RDS log delivery will retry");
                    }
                }
            }
        })
    };
    #[cfg(all(feature = "rds", feature = "secretsmanager", feature = "kms"))]
    let rds_credentials_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else {
                    break;
                };
                if let Err(error) = app.databases.rotate_due_credentials(&app.store).await {
                    tracing::warn!(%error, "RDS credential rotation failed");
                }
            }
        })
    };
    #[cfg(feature = "s3")]
    let s3_notifications = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else {
                    break;
                };
                let result = if let Some(services) = &app.services {
                    aws_mock::s3::deliver_discovered(&app.store, services).await
                } else {
                    aws_mock::s3::deliver(&app.store)
                };
                match result {
                    #[cfg(feature = "sqs")]
                    Ok(count) if count > 0 => app.messages.notify_waiters(),
                    Ok(_) => {}
                    Err(error) => tracing::error!(%error, "S3 notification delivery failed"),
                }
            }
        })
    };
    #[cfg(feature = "stepfunctions")]
    let workflow_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else {
                    break;
                };
                match aws_mock::stepfunctions::tick_with_endpoint(&app.store, &app.endpoint) {
                    #[cfg(feature = "sqs")]
                    Ok(count) if count > 0 => app.messages.notify_waiters(),
                    Ok(_) => {}
                    Err(error) => tracing::error!(%error,"Step Functions execution failed"),
                }
                if let Err(error) = aws_mock::stepfunctions::deliver(&app.store) {
                    tracing::error!(%error,"Step Functions event delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "stepfunctions")]
    let workflow_event_delivery = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Some(services) = app.services.as_ref()
                    && let Err(error) = aws_mock::stepfunctions::deliver_discovered(&app.store, services).await {
                    tracing::error!(%error,"Independent Step Functions event delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "stepfunctions")]
    let workflow_log_delivery = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(200));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::stepfunctions::deliver_logs_discovered(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"Step Functions log delivery will retry");
                }
            }
        })
    };
    #[cfg(any(feature = "stepfunctions", feature = "scheduler", feature = "logs", feature = "sqs", feature = "kinesis", feature = "s3", feature = "autoscaling", feature = "lambda", feature = "route53"))]
    let service_metrics = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(200));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::service_metrics::deliver(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"Service metric delivery will retry");
                }
            }
        })
    };
    #[cfg(feature = "stepfunctions")]
    aws_mock::stepfunctions::recover_ecs_tasks(&app.store)?;
    #[cfg(feature = "stepfunctions")]
    let workflow_ecs_tasks = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {},
                    result = tasks.join_next(), if !tasks.is_empty() => {
                        if let Some(Err(error)) = result { tracing::error!(%error,"Workflow ECS worker failed"); }
                    }
                }
                let Some(app) = app.upgrade() else { break };
                while tasks.len() < 8 {
                    match aws_mock::stepfunctions::claim_ecs_task(&app.store, &app.endpoint) {
                        Ok(Some(task)) => {
                            let app = app.clone();
                            tasks.spawn(async move {
                                if let Err(error) = task.deliver(&app.store,
                                    #[cfg(feature = "ecs")] &app.tasks,
                                    app.services.as_ref(),
                                ).await { tracing::error!(%error,"Workflow ECS delivery failed"); }
                            });
                        }
                        Ok(None) => break,
                        Err(error) => { tracing::error!(%error,"Unable to claim workflow ECS task"); break; }
                    }
                }
            }
        })
    };
    #[cfg(feature = "stepfunctions")]
    aws_mock::stepfunctions::recover_tasks(&app.store)?;
    #[cfg(feature = "stepfunctions")]
    let workflow_tasks = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                tokio::select! {
                    _ = interval.tick() => {},
                    result = tasks.join_next(), if !tasks.is_empty() => {
                        if let Some(Err(error)) = result { tracing::error!(%error,"Workflow task worker failed"); }
                    }
                }
                let Some(app) = app.upgrade() else {
                    break;
                };
                while tasks.len() < 8 {
                    match aws_mock::stepfunctions::claim_task(&app.store, &app.endpoint) {
                        Ok(Some(task)) => {
                            let app = app.clone();
                            tasks.spawn(async move {
                                if task.is_rdsdata() {
                                    if let Err(error) = task.deliver_rdsdata(
                                        &app.store,
                                        #[cfg(feature = "rdsdata")]
                                        &app.rds_data,
                                        app.services.as_ref(),
                                        #[cfg(all(feature = "rds", feature = "rdsdata"))]
                                        Some(&app.databases),
                                    ).await {
                                        tracing::error!(%error, "Workflow RDS Data task delivery failed");
                                    }
                                    return;
                                }
                                #[cfg(feature = "lambda")]
                                if let Err(error) = task.deliver(&app.store, &app.functions).await {
                                    tracing::error!(%error,"Workflow task delivery failed");
                                }
                            });
                        }
                        Ok(None) => break,
                        Err(error) => {
                            tracing::error!(%error,"Unable to claim workflow task");
                            break;
                        }
                    }
                }
            }
        })
    };
    #[cfg(feature = "applicationautoscaling")]
    let application_scaling_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::applicationautoscaling::tick(&app.store) {
                    tracing::error!(%error, "Application Auto Scaling scheduled action failed");
                }
            }
        })
    };
    #[cfg(feature = "applicationautoscaling")]
    let application_scaling_roles = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::applicationautoscaling::reconcile_roles(&app.store,app.services.as_ref()).await {
                    tracing::warn!(%error,"Application Auto Scaling IAM ownership will retry");
                }
            }
        })
    };
    #[cfg(feature = "applicationautoscaling")]
    let application_scaling_capacity = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval=tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app)=app.upgrade() else {break};
                if let Err(error)=aws_mock::applicationautoscaling::tick_capacity(&app.store,app.services.as_ref()).await {
                    tracing::warn!(%error,"Independent Application Auto Scaling capacity will retry");
                }
            }
        })
    };
    #[cfg(feature = "applicationautoscaling")]
    let application_scaling_alarm_cleanup = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::applicationautoscaling::update_alarms(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"Application Auto Scaling alarm update will retry");
                }
                if let Err(error) = aws_mock::applicationautoscaling::cleanup_alarms(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"Application Auto Scaling alarm cleanup will retry");
                }
            }
        })
    };
    #[cfg(any(feature = "cloudfront", feature = "eks", feature = "ecs", feature = "lambda", feature = "ec2", feature = "msk", feature = "rds", feature = "elasticache", all(feature = "kinesis", feature = "s3"), feature = "route53resolver"))]
    let native_log_delivery = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(200));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Some(services) = &app.services
                    && let Err(error) = aws_mock::discovery::deliver_logs(&app.store, services).await
                {
                    tracing::warn!(%error, "Native log delivery will retry");
                }
            }
        })
    };
    #[cfg(feature = "cognito")]
    let cognito_emails = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::cognito::deliver_emails(&app.store, app.services.as_ref()).await {
                    tracing::warn!(code=%error.code,"Cognito email delivery will retry");
                }
            }
        })
    };
    #[cfg(feature = "secretsmanager")]
    let secret_replication = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = secretsmanager::deliver_replication(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "Secret replication will retry");
                }
            }
        })
    };
    #[cfg(feature = "apigatewayv2")]
    let gateway_networks = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::apigatewayv2::cleanup_networks(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "API Gateway network cleanup will retry");
                }
            }
        })
    };
    #[cfg(feature = "route53resolver")]
    {
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                if let Some(services) = app.services.as_ref() {
                    let (s3, firehose) = tokio::join!(
                        aws_mock::route53resolver::flush_remote(&app.store, services),
                        aws_mock::route53resolver::flush_firehose(&app.store, services)
                    );
                    if let Err(error) = s3.and(firehose) {
                        tracing::warn!(%error, "Resolver remote query log delivery will retry");
                    }
                }
                #[cfg(feature = "s3")]
                if let Err(error) = aws_mock::route53resolver::flush_query_logs(&app.store) {
                    tracing::warn!(%error, "Resolver query log delivery will retry");
                }
                if let Err(error) = aws_mock::route53resolver::recover(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "Resolver network recovery failed");
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });
    }
    #[cfg(feature = "servicediscovery")]
    if let Some(services) = app.services.clone() {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            loop {
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::servicediscovery::refresh_health(&app.store, &services).await {
                    tracing::warn!(%error, "Cloud Map health refresh will retry");
                }
                drop(app);
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });
    }
    #[cfg(feature = "servicediscovery")]
    let cloudmap_dns = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::servicediscovery::deliver(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "Cloud Map DNS delivery will retry");
                }
            }
        })
    };
    #[cfg(feature = "logs")]
    let log_queries = aws_mock::logs::start_query_worker_discovered(&app.store, app.services.clone());
    #[cfg(feature = "logs")]
    let log_exports = aws_mock::logs::start_export_worker_discovered(&app.store, app.services.clone());
    #[cfg(feature = "logs")]
    let log_subscriptions = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::logs::deliver_subscriptions_discovered(&app.store, app.services.as_ref()).await {
                    tracing::error!(%error, "Log subscription delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "logs")]
    let log_metrics = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::logs::publish_metrics_discovered(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error, "Log metric publication will retry");
                }
            }
        })
    };
    #[cfg(feature = "firehose")]
    let firehose_msk_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::firehose::poll_msk_discovered(&app.store, app.services.as_ref()).await {
                    tracing::error!(%error, "Firehose MSK ingestion failed");
                }
            }
        })
    };
    #[cfg(feature = "firehose")]
    let firehose_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) =
                    aws_mock::firehose::tick_discovered(&app.store, app.services.as_ref()).await
                {
                    tracing::error!(%error, "Firehose delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "xray")]
    let xray_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                let Some(services) = app.services.as_ref() else { break };
                if let Err(error) = aws_mock::xray::deliver_discovered(&app.store, services).await {
                    tracing::error!(%error, "X-Ray insight delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "ssm")]
    let ssm_events_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            let mut windows = ssm::maintenance_windows::Worker::default();
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = windows.tick(&app.store, &app.endpoint, #[cfg(feature="lambda")] &app.functions) {
                    tracing::error!(%error, "Maintenance window execution failed");
                }
                if let Err(error) = ssm::events::deliver_discovered(&app.store, app.services.as_ref()).await {
                    tracing::error!(%error, "SSM event delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "eventbridgev2")]
    let eventbridgev2_sources = aws_mock::eventbridgev2::sources::worker(&app.store, app.services.clone());
    #[cfg(feature = "eventbridgev2")]
    let eventbridgev2_worker = aws_mock::eventbridgev2::worker(&app.store, &app.eventbridgev2_endpoint, app.services.clone());
    #[cfg(feature = "pipes")]
    let pipes_worker = {
        let pipes_endpoint = format!(
            "http://{}",
            SocketAddr::new(
                if address.ip().is_unspecified() {
                    std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                } else {
                    address.ip()
                },
                address.port(),
            )
        );
        aws_mock::pipes::worker(&app.store, &pipes_endpoint, app.services.clone())
    };
    let cloudtrail_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(250));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break; };
                if let Err(error) = aws_mock::cloudtrail_capture::deliver(&app.store, app.services.as_ref()).await {
                    tracing::debug!(%error, "CloudTrail event handoff pending");
                }
                #[cfg(feature = "cloudtrail")]
                if let Err(error) = aws_mock::cloudtrail::deliver(&app.store, app.services.as_ref()).await {
                    tracing::error!(%error, "CloudTrail S3 delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "cloudtrail")]
    let cloudtrail_logs_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(250));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break; };
                if let Err(error) = aws_mock::cloudtrail::deliver_logs(&app.store, app.services.as_ref()).await {
                    tracing::error!(%error, "CloudTrail Logs delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "scheduler")]
    let scheduler_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else {
                    break;
                };
                let result=aws_mock::scheduler::tick_discovered(&app.store,&app.endpoint,app.services.as_ref(),#[cfg(feature="ecs")] &app.tasks).await;
                match result {
                    #[cfg(feature = "sqs")]
                    Ok(count) if count > 0 => app.messages.notify_waiters(),
                    Ok(_) => {}
                    Err(error) => tracing::error!(%error,"Scheduler delivery failed"),
                }
            }
        })
    };
    #[cfg(feature = "eventbridge")]
    let api_destination_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break; };
                if let Err(error) = aws_mock::eventbridge::tick_api_destinations(&app.store).await {
                    tracing::error!(%error,"EventBridge API destination delivery failed");
                }
            }
        })
    };
    #[cfg(feature = "eventbridge")]
    let event_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else {
                    break;
                };
                let result = if let Some(services) = &app.services {
                    aws_mock::eventbridge::tick_discovered(&app.store, services).await
                } else {
                    aws_mock::eventbridge::tick(&app.store)
                };
                match result {
                    #[cfg(feature = "sqs")]
                    Ok(count) if count > 0 => app.messages.notify_waiters(),
                    Ok(_) => {}
                    Err(error) => tracing::error!(%error,"EventBridge delivery failed"),
                }
            }
        })
    };
    #[cfg(feature = "sqs")]
    let redrive_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = sqs::publish_metrics_discovered(&app.store, app.services.as_ref()) {
                    tracing::warn!(%error, "SQS backlog metrics will retry");
                }
                match sqs::tick_discovered(&app.store,app.services.as_ref()).await {
                    Ok(count) if count > 0 => app.messages.notify_waiters(),
                    Ok(_) => {}
                    Err(error) => tracing::error!(%error,"SQS message move failed"),
                }
            }
        })
    };
    #[cfg(feature = "ecr")]
    let ecr_lifecycle_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::ecr::advance_backfills(&app.store, &app.endpoint) {
                    tracing::error!(%error, "ECR replication backfill failed");
                }
                if let Err(error) = aws_mock::ecr::expire(&app.store) {
                    tracing::error!(%error, "ECR lifecycle expiration failed");
                }
            }
        })
    };
    #[cfg(feature = "s3")]
    let lifecycle_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::s3::expire(&app.store) {
                    tracing::error!(%error,"S3 lifecycle expiration failed");
                }
                let inventory_app = app.clone();
                match tokio::task::spawn_blocking(move || {
                    #[cfg(feature = "kinesis")]
                    if let Err(error) = aws_mock::kinesis::deliver_channels(&inventory_app.store) {
                        tracing::error!(%error,"Kinesis channel delivery failed; will retry");
                    }
                    aws_mock::s3::inventory_tick(&inventory_app.store)
                }).await {
                    Ok(Ok(_)) => {},
                    Ok(Err(error)) => tracing::error!(%error,"S3 inventory progress failed; will retry"),
                    Err(error) => tracing::error!(%error,"S3 inventory worker failed"),
                }
            }
        })
    };
    #[cfg(feature = "ses")]
    let ses_exports = tokio::spawn(aws_mock::ses::run_exports(Arc::downgrade(&app.store)));
    #[cfg(feature = "dynamodb")]
    let ttl_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::dynamodb::expire(&app.store) {
                    tracing::error!(%error,"DynamoDB TTL expiration failed");
                }
                let export_app = app.clone();
                match tokio::task::spawn_blocking(move || {
                    #[cfg(feature = "kinesis")]
                    // Release the store between batches and leave time for exports during bursts.
                    for _ in 0..10 {
                        match aws_mock::dynamodb::deliver_kinesis_pending(&export_app.store) {
                            Ok(100..) => continue,
                            Ok(_) => break,
                            Err(error) => {
                                tracing::error!(%error,"DynamoDB Kinesis delivery failed; will retry");
                                break;
                            }
                        }
                    }
                    #[cfg(feature = "s3")]
                    if let Err(error) = aws_mock::dynamodb::import_pending(&export_app.store) {
                        tracing::error!(%error,"DynamoDB import progress failed; will retry");
                    }
                    #[cfg(feature = "s3")]
                    if let Err(error) = aws_mock::dynamodb::bulk_pending(&export_app.store) {
                        tracing::error!(%error,"DynamoDB bulk progress failed; will retry");
                    }
                    aws_mock::dynamodb::export_pending(&export_app.store)
                }).await {
                    Ok(Ok(())) => {},
                    Ok(Err(error)) => tracing::error!(%error,"DynamoDB export progress failed; will retry"),
                    Err(error) => tracing::error!(%error,"DynamoDB export worker failed"),
                }
            }
        })
    };
    #[cfg(feature = "ec2")]
    let ec2_metrics_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::ec2_metrics::publish_discovered(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"EC2 metric publication will retry");
                }
            }
        })
    };
    #[cfg(feature = "ecs")]
    let ecs_role_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::ecs::reconcile_roles(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"ECS role ownership will retry");
                }
            }
        })
    };
    #[cfg(feature = "ecs")]
    let ecs_metrics_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(20));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = app.tasks.publish_metrics().await {
                    tracing::warn!(%error,"ECS utilization metrics will retry");
                }
            }
        })
    };
    #[cfg(feature = "ecs")]
    let ecs_metrics_delivery = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = app.tasks.deliver_metrics().await {
                    tracing::warn!(%error,"ECS metric delivery will retry");
                }
            }
        })
    };
    #[cfg(feature = "cloudwatch")]
    let alarm_delivery = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::cloudwatch::alarms::deliver_discovered(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"CloudWatch alarm notification will retry");
                }
            }
        })
    };
    #[cfg(feature = "cloudwatch")]
    let metric_delivery = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = aws_mock::cloudwatch::deliver_streams_discovered(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"CloudWatch metric stream will retry");
                }
            }
        })
    };
    #[cfg(feature = "cloudwatch")]
    let alarm_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else {
                    break;
                };
                if let Err(error) = aws_mock::cloudwatch::deliver_streams(&app.store) {
                    tracing::error!(%error,"CloudWatch metric stream delivery failed");
                }
                if let Err(error) = aws_mock::cloudwatch::alarms::tick(&app.store) {
                    tracing::error!(%error,"CloudWatch alarm evaluation failed");
                }
            }
        })
    };
    #[cfg(feature = "elasticache")]
    let cache_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = app.caches.cleanup_networks(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"ElastiCache network cleanup will retry");
                }
                if let Err(error) = app.caches.reconcile_roles(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"ElastiCache service-linked role reconciliation will retry");
                }
                if let Err(error) = app.caches.tick(&app.store).await {
                    tracing::error!(%error,"Cache reconciliation failed");
                }
                if app.services.is_some() {
                    if let Err(error) = app.caches.collect_logs_discovered(&app.store).await {
                        tracing::warn!(%error, "Redis log capture will retry");
                    }
                } else {
                    #[cfg(feature = "logs")]
                    if let Err(error) = app.caches.collect_logs(&app.store).await {
                        tracing::warn!(%error, "Redis log delivery will retry");
                    }
                }
            }
        })
    };
    #[cfg(feature = "ec2")]
    let instance_monitor = tokio::spawn(ec2::instances::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "ec2")]
    let privatelink_monitor = tokio::spawn(ec2::privatelink::runtime::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "ec2")]
    let flow_log_monitor = tokio::spawn(ec2::flow_logs::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "autoscaling")]
    let autoscaling_monitor = tokio::spawn(autoscaling::monitor(Arc::downgrade(&app)));
    #[cfg(any(feature = "autoscaling", feature = "eks"))]
    let autoscaling_role_monitor = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { return };
                if let Err(error) = aws_mock::autoscaling_role::reconcile(&app.store, app.services.as_ref()).await {
                    tracing::warn!(%error,"Auto Scaling IAM ownership will retry");
                }
            }
        })
    };
    #[cfg(feature = "autoscaling")]
    let autoscaling_alarm_cleanup = tokio::spawn(autoscaling::monitor_alarm_cleanup(Arc::downgrade(&app)));
    #[cfg(feature = "msk")]
    let broker_monitor = tokio::spawn(msk::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "msk")]
    let broker_metrics_monitor = tokio::spawn(msk::metrics::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "msk")]
    let broker_metrics_delivery = tokio::spawn(msk::metrics::deliver(Arc::downgrade(&app)));
    #[cfg(feature = "msk")]
    let broker_log_delivery = tokio::spawn(msk::logging::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "msk")]
    let scram_monitor = tokio::spawn(msk::scram::monitor(Arc::downgrade(&app)));
    #[cfg(feature = "sns")]
    let notification_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else {
                    break;
                };
                let result = if let Some(services) = &app.services {
                    Ok(sns::deliver_discovered(&app.store, &app.endpoint, services).await)
                } else {
                    let worker_app = app.clone();
                    tokio::task::spawn_blocking(move || {
                        sns::deliver(&worker_app.store, &worker_app.endpoint)
                    })
                    .await
                };
                match result {
                    #[cfg(feature = "sqs")]
                    Ok(Ok(count)) if count > 0 => app.messages.notify_waiters(),
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => tracing::error!(%error, "SNS delivery failed"),
                    Err(error) => tracing::error!(%error, "SNS delivery worker failed"),
                }
            }
        })
    };
    #[cfg(feature = "sns")]
    let notification_http_worker = {
        sns::http::recover(&app.store)?;
        tokio::spawn(sns::http::run_discovered(
            Arc::downgrade(&app.store),
            app.endpoint.clone(),
            sns::http::client()?,
            app.services.clone(),
        ))
    };
    #[cfg(feature = "lambda")]
    lambda::recover_events(&app.store)?;
    #[cfg(feature = "lambda")]
    let provisioned_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut reconciliation = tokio::task::JoinSet::new();
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(250));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                app.functions.prune_idle().await;
                while let Some(result) = reconciliation.try_join_next() {
                    if let Err(error) = result {
                        tracing::error!(%error,"Lambda provisioned-concurrency task failed");
                    }
                }
                if reconciliation.is_empty() {
                    reconciliation.spawn(async move {
                        let (credentials, pools)=tokio::join!(app.functions.release_runtime_credentials(),app.functions.reconcile_provisioned(&app.endpoint));
                        if let Err(error)=credentials {tracing::warn!(%error,"Lambda credential release will retry");}
                        if let Err(error)=pools {tracing::warn!(%error,"Lambda provisioned-concurrency reconciliation failed");}
                    });
                }
            }
        })
    };
    #[cfg(feature = "lambda")]
    let lambda_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut deliveries = tokio::task::JoinSet::new();
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                tokio::select! {
                    _=interval.tick()=>{},
                    result=deliveries.join_next(), if !deliveries.is_empty()=>{
                        if let Some(Err(error))=result { tracing::error!(%error,"Lambda async worker failed"); }
                    }
                }
                let Some(app) = app.upgrade() else {
                    break;
                };
                while deliveries.len() < 8 {
                    match lambda::claim_event(&app.store, &app.endpoint) {
                        Ok(Some(event)) => {
                            let app = app.clone();
                            deliveries.spawn(async move {
                                if let Err(error) = event.deliver(&app.store, &app.functions).await
                                {
                                    tracing::error!(%error,"Lambda asynchronous delivery failed");
                                }
                                #[cfg(feature = "sqs")]
                                app.messages.notify_waiters();
                            });
                        }
                        Ok(None) => break,
                        Err(error) => {
                            tracing::error!(%error,"Unable to claim Lambda event");
                            break;
                        }
                    }
                }
            }
        })
    };
    #[cfg(feature = "lambda")]
    lambda::recover_mappings(&app.store)?;
    #[cfg(feature = "lambda")]
    let queue_settlement_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                interval.tick().await;
                let Some(app) = app.upgrade() else { break };
                if let Err(error) = lambda::deliver_settlements(&app.store, &app.endpoint, app.services.as_ref()).await {
                    tracing::error!(%error,"Lambda queue acknowledgement failed");
                }
            }
        })
    };
    #[cfg(feature = "lambda")]
    let mapping_worker = {
        let app = Arc::downgrade(&app);
        tokio::spawn(async move {
            let mut deliveries = tokio::task::JoinSet::new();
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                tokio::select! {
                    _=interval.tick()=>{},
                    result=deliveries.join_next(), if !deliveries.is_empty()=>{
                        if let Some(Err(error))=result { tracing::error!(%error,"Lambda source worker failed"); }
                    }
                }
                let Some(app) = app.upgrade() else {
                    break;
                };
                while deliveries.len() < 8 {
                    match lambda::claim_mapping(&app.store, &app.endpoint) {
                        Ok(Some(mapping)) => {
                            let app = app.clone();
                            deliveries.spawn(async move {
                                if let Err(error) =
                                    mapping.deliver(&app.store, &app.functions).await
                                {
                                    tracing::error!(%error,"Lambda source delivery failed");
                                }
                                #[cfg(feature = "sqs")]
                                app.messages.notify_waiters();
                            });
                        }
                        Ok(None) => break,
                        Err(error) => {
                            tracing::error!(%error,"Unable to claim Lambda source mapping");
                            break;
                        }
                    }
                }
            }
        })
    };
    let router = Router::new()
        .route(
            "/health",
            get(|State(_app): State<Arc<App>>| async move {
                let services = service_names()
                    .map(|name| (name, "running"))
                    .collect::<std::collections::BTreeMap<_, _>>();
                let response = serde_json::json!({"status":"running", "services":services});
                #[cfg(any(feature = "ec2", feature = "route53", feature = "ecs"))]
                let response = if let Some(address) = _app.dns_address {
                    let mut response = response;
                    response["dns_address"] = serde_json::json!(address.to_string());
                    response
                } else {
                    response
                };
                #[cfg(feature = "cloudfront")]
                let response = { let mut response=response; response["cloudfront_https_address"]=serde_json::json!(_app.cloudfront_address.to_string()); response };
                axum::Json(response)
            }),
        )
        .fallback(dispatch)
        .layer(DefaultBodyLimit::max(128 * 1024 * 1024))
        .with_state(app.clone());
    #[cfg(feature = "ecr")]
    let router = router.layer(axum::middleware::from_fn_with_state(
        app.clone(),
        ecr_registry,
    ));
    #[cfg(feature = "s3")]
    let router = router.layer(axum::middleware::from_fn_with_state(
        app.clone(),
        s3_website,
    ));
    #[cfg(feature = "cloudfront")]
    let router = router.layer(axum::middleware::from_fn_with_state(
        (app.store.clone(), app.services.clone()),
        aws_mock::cloudfront::middleware_discovered,
    ));
    #[cfg(feature = "eventbridgev2")]
    let router = router.layer(axum::middleware::from_fn_with_state(app.clone(), eventbridgev2_webhook));
    let certificate_app = app.clone();
    let certificate_api = tls.as_ref().map(|authority| authority.certificate().to_owned());
    let router = router.route("/_aws/ca.pem", get(move || {
        let app = certificate_app.clone();
        let api = certificate_api.clone();
        async move {
            let bundle = (|| -> Result<String, aws_mock::Error> {
                let mut certificates = std::collections::BTreeSet::new();
                certificates.extend(api);
                #[cfg(feature = "acm")]
                certificates.extend(aws_mock::acm::certificate_authority(&app.store)?);
                #[cfg(feature = "rds")]
                certificates.extend(app.databases.certificate_authority()?);
                #[cfg(feature = "elasticache")]
                certificates.extend(app.caches.certificate_authority()?);
                let _ = app;
                Ok(certificates.into_iter().collect::<Vec<_>>().join("\n"))
            })();
            use axum::response::IntoResponse;
            match bundle {
                Ok(bundle) => ([("content-type", "application/x-pem-file"), ("cache-control", "no-store")], bundle).into_response(),
                Err(error) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, error.message).into_response(),
            }
        }
    }));
    #[cfg(feature = "ecs")]
    let router = {
        let app = app.clone();
        let certificate = tls.as_ref().map(|authority| authority.certificate().to_owned()).unwrap_or_default();
        router.route("/_aws/ecs/engine", axum::routing::post(move |ConnectInfo(connection): ConnectInfo<https::Connection>| {
            let app = app.clone();
            let certificate = certificate.clone();
            async move {
                use axum::response::IntoResponse;
                if !connection.peer.ip().is_loopback() {
                    return axum::http::StatusCode::FORBIDDEN.into_response();
                }
                match app.tasks.container_engine(&app.endpoint, &certificate).await {
                    Ok(socket) => axum::Json(serde_json::json!({"socket":socket})).into_response(),
                    Err(error) => (error.status, error.message).into_response(),
                }
            }
        }))
    };
    endpoints::write(&address_path, &serde_json::json!(address))?;
    if let Some(publication) = &publication {
        let services = service_names()
            .map(|name| (name, app.endpoint.as_str()))
            .collect::<std::collections::BTreeMap<_, _>>();
        publication.write(&serde_json::json!({"pid": std::process::id(), "services": services}))?;
    }
    tracing::info!(%address, "AWS endpoint listening");
    #[cfg(feature = "kinesis")]
    let subscription_store = app.store.clone();
    let (shutdown_started, shutdown_notice) = tokio::sync::oneshot::channel();
    let router = router.layer(axum::middleware::from_fn(aws_mock::request_metadata::capture));
    let serving = axum::serve(
        https::Listener::new(listener, tls),
        router.layer(axum::middleware::from_fn(https::connection_info)).into_make_service_with_connect_info::<https::Connection>(),
    )
    .with_graceful_shutdown(async move {
        shutdown().await;
        #[cfg(feature = "kinesis")]
        aws_mock::kinesis::shutdown_subscriptions(&subscription_store);
        let _ = shutdown_started.send(());
    });
    let result = tokio::select! {
        result = std::future::IntoFuture::into_future(serving) => result,
        _ = async {
            let _ = shutdown_notice.await;
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        } => {
            tracing::warn!("HTTP shutdown drain exceeded five seconds; closing remaining connections");
            Ok(())
        }
    };
    #[cfg(any(feature = "ec2", feature = "route53", feature = "ecs"))]
    drop(dns_server);
    #[cfg(feature = "route53")]
    {
        route53_monitor.abort();
        let _ = route53_monitor.await;
    }
    #[cfg(feature = "lambda")]
    {
        mapping_worker.abort();
        queue_settlement_worker.abort();
        let _ = mapping_worker.await;
        let _ = queue_settlement_worker.await;
    }
    #[cfg(feature = "eks")]
    {
        eks_worker.abort();
        let _ = eks_worker.await;
    }
    #[cfg(feature = "ecs")]
    {
        ecs_worker.abort();
        let _ = ecs_worker.await;
        app.tasks.close_container_engine().await?;
    }
    #[cfg(feature = "lambda")]
    {
        lambda_worker.abort();
        provisioned_worker.abort();
        let _ = lambda_worker.await;
        let _ = provisioned_worker.await;
    }
    #[cfg(feature = "sns")]
    {
        notification_worker.abort();
        notification_http_worker.abort();
        let _ = notification_worker.await;
        let _ = notification_http_worker.await;
    }
    #[cfg(all(feature = "resourcegroups", feature = "eventbridge"))]
    {
        resource_groups_monitor.abort();
        let _ = resource_groups_monitor.await;
    }
    #[cfg(feature = "appconfig")]
    {
        deployment_monitor.abort();
        let _ = deployment_monitor.await;
    }
    #[cfg(feature = "efs")]
    {
        efs_monitor.abort();
        let _ = efs_monitor.await;
    }
    #[cfg(feature = "cloudfront")]
    {
        drop(cloudfront_viewer);
        cloudfront_certificate_monitor.abort();
        let _ = cloudfront_certificate_monitor.await;
    }
    #[cfg(feature = "elbv2")]
    {
        load_balancer_monitor.abort();
        load_balancer_metrics_monitor.abort();
        load_balancer_network_monitor.abort();
        load_balancer_role_monitor.abort();
        let _ = load_balancer_monitor.await;
        let _ = load_balancer_metrics_monitor.await;
        let _ = load_balancer_network_monitor.await;
        let _ = load_balancer_role_monitor.await;
        app.load_balancers.stop_all();
    }
    #[cfg(feature = "autoscaling")]
    {
        autoscaling_monitor.abort();
        autoscaling_alarm_cleanup.abort();
        let _ = autoscaling_monitor.await;
        let _ = autoscaling_alarm_cleanup.await;
    }
    #[cfg(any(feature = "autoscaling", feature = "eks"))]
    {
        autoscaling_role_monitor.abort();
        let _ = autoscaling_role_monitor.await;
    }
    #[cfg(feature = "ec2")]
    {
        privatelink_monitor.abort();
        let _ = privatelink_monitor.await;
        flow_log_monitor.abort();
        let _ = flow_log_monitor.await;
        ec2::flow_logs::shutdown(&app);
        instance_monitor.abort();
    }
    #[cfg(feature = "ec2")]
    let _ = instance_monitor.await;
    #[cfg(feature = "stepfunctions")]
    {
        workflow_tasks.abort();
        let _ = workflow_tasks.await;
    }
    #[cfg(feature = "s3")]
    {
        s3_notifications.abort();
        let _ = s3_notifications.await;
    }
    #[cfg(any(feature = "stepfunctions", feature = "scheduler", feature = "logs", feature = "sqs", feature = "kinesis", feature = "s3", feature = "autoscaling", feature = "lambda", feature = "route53"))]
    { service_metrics.abort(); let _ = service_metrics.await; }
    #[cfg(feature = "stepfunctions")]
    { workflow_ecs_tasks.abort(); let _ = workflow_ecs_tasks.await; }
    #[cfg(feature = "stepfunctions")]
    workflow_worker.abort();
    #[cfg(feature = "stepfunctions")]
    let _ = workflow_worker.await;
    #[cfg(feature = "stepfunctions")]
    {
        workflow_event_delivery.abort();
        let _ = workflow_event_delivery.await;
        workflow_log_delivery.abort();
        let _ = workflow_log_delivery.await;
    }
    #[cfg(feature = "sqs")]
    redrive_worker.abort();
    #[cfg(feature = "sqs")]
    let _ = redrive_worker.await;
    #[cfg(any(feature = "cloudfront", feature = "eks", feature = "ecs", feature = "lambda", feature = "ec2", feature = "msk", feature = "rds", feature = "elasticache", all(feature = "kinesis", feature = "s3"), feature = "route53resolver"))]
    {
        native_log_delivery.abort();
        let _ = native_log_delivery.await;
    }
    #[cfg(feature = "secretsmanager")]
    {
        secret_replication.abort();
        let _ = secret_replication.await;
    }
    #[cfg(feature = "cognito")]
    {
        cognito_emails.abort();
        let _ = cognito_emails.await;
    }
    #[cfg(feature = "apigatewayv2")]
    {
        gateway_networks.abort();
        let _ = gateway_networks.await;
    }
    #[cfg(feature = "servicediscovery")]
    {
        cloudmap_dns.abort();
        let _ = cloudmap_dns.await;
    }
    #[cfg(feature = "logs")]
    {
        log_exports.abort();
        let _ = log_exports.await;
        log_queries.abort();
        let _ = log_queries.await;
        log_metrics.abort();
        let _ = log_metrics.await;
        log_subscriptions.abort();
        let _ = log_subscriptions.await;
    }
    #[cfg(feature = "firehose")]
    {
        firehose_msk_worker.abort();
        let _ = firehose_msk_worker.await;
        firehose_worker.abort();
        let _ = firehose_worker.await;
    }
    #[cfg(feature = "xray")]
    {xray_worker.abort();let _=xray_worker.await;}
    #[cfg(feature = "ssm")]
    {ssm_events_worker.abort();let _=ssm_events_worker.await;}
    #[cfg(feature = "eventbridgev2")]
    {eventbridgev2_worker.abort();let _=eventbridgev2_worker.await;eventbridgev2_sources.abort();let _=eventbridgev2_sources.await;}
    #[cfg(feature = "pipes")]
    pipes_worker.abort();
    #[cfg(feature = "pipes")]
    let _ = pipes_worker.await;
    cloudtrail_worker.abort();
    #[cfg(feature = "cloudtrail")]
    cloudtrail_logs_worker.abort();
    #[cfg(feature = "scheduler")]
    scheduler_worker.abort();
    #[cfg(feature = "scheduler")]
    let _ = scheduler_worker.await;
    #[cfg(feature = "eventbridge")]
    {
        api_destination_worker.abort();
        event_worker.abort();
        let _ = api_destination_worker.await;
    }
    #[cfg(feature = "applicationautoscaling")]
    {
        application_scaling_worker.abort();
        application_scaling_roles.abort();
        application_scaling_alarm_cleanup.abort();
        application_scaling_capacity.abort();
        let _ = application_scaling_worker.await;
        let _ = application_scaling_roles.await;
        let _ = application_scaling_alarm_cleanup.await;
        let _ = application_scaling_capacity.await;
    }
    #[cfg(feature = "eventbridge")]
    let _ = event_worker.await;
    #[cfg(feature = "ecr")]
    ecr_lifecycle_monitor.abort();
    #[cfg(feature = "ecr")]
    let _ = ecr_lifecycle_monitor.await;
    #[cfg(feature = "s3")]
    lifecycle_monitor.abort();
    #[cfg(feature = "s3")]
    let _ = lifecycle_monitor.await;
    #[cfg(feature = "ses")]
    {
        ses_exports.abort();
        let _ = ses_exports.await;
    }
    #[cfg(feature = "dynamodb")]
    ttl_monitor.abort();
    #[cfg(feature = "dynamodb")]
    let _ = ttl_monitor.await;
    #[cfg(feature = "ec2")]
    {
        ec2_metrics_monitor.abort();
        let _ = ec2_metrics_monitor.await;
    }
    #[cfg(feature = "ecs")]
    {
        ecs_role_monitor.abort();
        let _ = ecs_role_monitor.await;
        ecs_metrics_monitor.abort();
        ecs_metrics_delivery.abort();
        let _ = ecs_metrics_monitor.await;
        let _ = ecs_metrics_delivery.await;
    }
    #[cfg(feature = "cloudwatch")]
    alarm_monitor.abort();
    #[cfg(feature = "cloudwatch")]
    {
        alarm_delivery.abort();
        let _ = alarm_delivery.await;
    }
    #[cfg(feature = "cloudwatch")]
    {
        metric_delivery.abort();
        let _ = metric_delivery.await;
    }
    #[cfg(feature = "cloudwatch")]
    let _ = alarm_monitor.await;
    #[cfg(feature = "msk")]
    scram_monitor.abort();
    #[cfg(feature = "msk")]
    let _ = scram_monitor.await;
    #[cfg(feature = "msk")]
    broker_log_delivery.abort();
    #[cfg(feature = "msk")]
    let _ = broker_log_delivery.await;
    #[cfg(feature = "msk")]
    {
        broker_monitor.abort();
        broker_metrics_monitor.abort();
        broker_metrics_delivery.abort();
        let _ = broker_monitor.await;
        let _ = broker_metrics_monitor.await;
        let _ = broker_metrics_delivery.await;
    }
    #[cfg(feature = "ec2")]
    app.instances.stop_all().await;
    #[cfg(feature = "msk")]
    app.brokers.stop_all().await;
    #[cfg(feature = "elasticache")]
    {
        cache_monitor.abort();
        let _ = cache_monitor.await;
        app.caches.stop_all().await;
    }
    #[cfg(all(feature = "rds", feature = "secretsmanager", feature = "kms"))]
    {
        rds_credentials_monitor.abort();
        let _ = rds_credentials_monitor.await;
    }
    #[cfg(feature = "rdsdata")]
    {
        rds_data_monitor.abort();
        let _ = rds_data_monitor.await;
    }
    #[cfg(feature = "rds")]
    {
        rds_restore_monitor.abort();
        let _ = rds_restore_monitor.await;
        app.databases.stop_all().await;
    }
    #[cfg(feature = "lambda")]
    {
        app.function_urls.stop_all().await;
        app.functions.stop_all().await;
    }
    result?;
    Ok(())
}

fn service_names() -> impl Iterator<Item = &'static str> {
    [
        ("s3", cfg!(feature = "s3")),
        ("ssm", cfg!(feature = "ssm")),
        ("dynamodb", cfg!(feature = "dynamodb")),
        ("firehose", cfg!(feature = "firehose")),
        ("kinesis", cfg!(feature = "kinesis")),
        ("ecs", cfg!(feature = "ecs")),
        ("eks", cfg!(feature = "eks")),
        (
            "application-autoscaling",
            cfg!(feature = "applicationautoscaling"),
        ),
        ("ecr", cfg!(feature = "ecr")),
        ("lambda", cfg!(feature = "lambda")),
        ("logs", cfg!(feature = "logs")),
        ("cloudwatch", cfg!(feature = "cloudwatch")),
        ("events", cfg!(feature = "eventbridge")),
        ("scheduler", cfg!(feature = "scheduler")),
        ("pipes", cfg!(feature = "pipes")),
        ("states", cfg!(feature = "stepfunctions")),
        ("rds", cfg!(feature = "rds")),
        ("rds-data", cfg!(feature = "rdsdata")),
        ("elasticache", cfg!(feature = "elasticache")),
        ("kms", cfg!(feature = "kms")),
        ("acm", cfg!(feature = "acm")),
        ("cloudfront", cfg!(feature = "cloudfront")),
        ("cloudfront-keyvaluestore", cfg!(feature = "cloudfrontkeyvaluestore")),
        ("route53", cfg!(feature = "route53")),
        ("route53resolver", cfg!(feature = "route53resolver")),
        ("servicediscovery", cfg!(feature = "servicediscovery")),
        ("iam", cfg!(feature = "iam")),
        ("secretsmanager", cfg!(feature = "secretsmanager")),
        ("resource-groups", cfg!(feature = "resourcegroups")),
        ("cognito-identity", cfg!(feature = "cognitoidentity")),
        ("cognito-idp", cfg!(feature = "cognito")),
        ("sqs", cfg!(feature = "sqs")),
        ("sns", cfg!(feature = "sns")),
        ("ses", cfg!(feature = "ses")),
        ("eventsv2", cfg!(feature = "eventbridgev2")),
        ("aps", cfg!(feature = "aps")),
        ("efs", cfg!(feature = "efs")),
        ("servicequotas", cfg!(feature = "servicequotas")),
        ("rum", cfg!(feature = "rum")),
        ("oam", cfg!(feature = "oam")),
        ("xray", cfg!(feature = "xray")),
        ("resourcegroupstaggingapi", cfg!(feature = "resourcegroupstaggingapi")),
        ("cloudtrail", cfg!(feature = "cloudtrail")),
        ("appconfig", cfg!(feature = "appconfig")),
        ("appconfigdata", cfg!(feature = "appconfigdata")),
        ("ec2", cfg!(feature = "ec2")),
        ("autoscaling", cfg!(feature = "autoscaling")),
        ("elasticloadbalancing", cfg!(feature = "elbv2")),
        ("sts", cfg!(feature = "sts")),
        ("kafka", cfg!(feature = "msk")),
        ("apigatewayv2", cfg!(feature = "apigatewayv2")),
        ("apigateway", cfg!(feature = "apigateway")),
    ]
    .into_iter()
    .filter(|(_, enabled)| *enabled)
    .map(|(name, _)| name)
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

#[cfg(feature = "s3")]
async fn s3_website(
    State(app): State<Arc<App>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if s3::website_bucket(request.uri(), request.headers()).is_some() {
        let context =
            protocol::Context::from_request(request.headers(), request.uri(), &app.endpoint);
        s3::handle(
            &app.store,
            &context,
            request.method(),
            request.uri(),
            request.headers(),
            Bytes::new(),
        )
    } else {
        next.run(request).await
    }
}

#[cfg(feature = "ecr")]
async fn ecr_registry(
    State(app): State<Arc<App>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if aws_mock::ecr::registry::is_request(request.uri(), request.headers()) {
        aws_mock::ecr::registry::handle(Arc::clone(&app.store), request).await
    } else {
        next.run(request).await
    }
}

#[cfg(feature = "eventbridgev2")]
async fn eventbridgev2_webhook(State(app):State<Arc<App>>, request:axum::extract::Request, next:axum::middleware::Next)->Response {
    if aws_mock::eventbridgev2::webhook_host_id(request.uri(),request.headers()).is_some() {
        aws_mock::eventbridgev2::webhook_http(&app.store,&app.eventbridgev2_endpoint,app.services.as_ref(),request).await
    } else { next.run(request).await }
}

async fn dispatch(
    State(app): State<Arc<App>>,
    ConnectInfo(_peer): ConnectInfo<SocketAddr>,
    ConnectInfo(_connection): ConnectInfo<https::Connection>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    #[cfg(feature = "apigatewayv2")]
    socket: Result<axum::extract::WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
    body: Bytes,
) -> Response {
    if let Err(error) = aws_mock::cloudtrail_capture::configure(&app.store, app.services.as_ref()) {
        tracing::error!(%error, "CloudTrail capture setup failed");
    }
    #[cfg(feature = "sns")]
    if uri.path().starts_with(sns::signing::CERTIFICATE_PREFIX) {
        use axum::{http::StatusCode, response::IntoResponse};
        if method != Method::GET && method != Method::HEAD {
            return (StatusCode::METHOD_NOT_ALLOWED, [("allow", "GET, HEAD")], "").into_response();
        }
        return match sns::signing::certificate(&app.store, uri.path()) {
            Ok(certificate) => (
                [
                    ("content-type", "application/x-pem-file"),
                    ("cache-control", "public, max-age=3600"),
                ],
                if method == Method::HEAD {
                    String::new()
                } else {
                    certificate
                },
            )
                .into_response(),
            Err(error) => (error.status, error.message).into_response(),
        };
    }
    #[cfg(feature = "cognito")]
    if let Some(response) = aws_mock::cognito::http_request_discovered(
        app.store.clone(),
        &method,
        &uri,
        &headers,
        &body,
        &app.endpoint,
        app.services.as_ref(),
    )
    .await
    {
        return response;
    }
    #[cfg(feature = "ecs")]
    if let Some(response) = app.tasks.agent_request(&method, &uri, &body) {
        return response;
    }
    #[cfg(feature = "ecs")]
    if let Some(response) = app.tasks.credentials_request_discovered(&method, &uri, &headers).await {
        return response;
    }
    #[cfg(feature = "ec2")]
    if let Some(response) = aws_mock::ec2_metrics::request_discovered(&app.store, app.services.as_ref(), &method, &uri, &body).await {
        return response;
    }
    #[cfg(feature = "ec2")]
    if let Some(response) = ec2::metadata_request(&app, &method, &uri, &headers).await {
        return response;
    }
    #[cfg(feature = "ec2")]
    if let Some(response) = ec2::instances::seed(&app, &method, &uri, &body).await {
        return response;
    }
    #[cfg(any(feature = "apigateway", feature = "apigatewayv2"))]
    let floci_api = if let Some(_path) = uri.path().strip_prefix("/execute-api/") {
        // This alias is also a legal S3 bucket/object prefix. Keep signed S3
        // traffic on its own route, including presigned v2 and v4 requests.
        let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes());
        let s3 = headers.get("authorization").and_then(|v| v.to_str().ok()).is_some_and(|v| {
            v.starts_with("AWS ") || v.split("Credential=").nth(1).and_then(|v| v.split('/').nth(3)) == Some("s3")
        }) || query.clone().any(|(key, value)| key == "X-Amz-Credential" && value.split('/').nth(3) == Some("s3"))
            && query.clone().any(|(key, _)| key == "X-Amz-Signature")
            || query.clone().any(|(key, _)| key == "AWSAccessKeyId")
                && query.clone().any(|(key, _)| key == "Signature")
                && query.clone().any(|(key, _)| key == "Expires");
        if s3 {
            None
        } else {
            #[cfg(feature = "apigatewayv2")]
            let http = {
                let db = match app.store.lock() {
                    Ok(db) => db,
                    Err(error) => return error.json_response(),
                };
                match db.query_row("SELECT EXISTS(SELECT 1 FROM apigateway_apis WHERE id=?1)",
                    [_path.split('/').next().unwrap_or_default()], |row| row.get::<_, bool>(0)) {
                    Ok(found) => found,
                    Err(error) => return aws_mock::Error::from(error).json_response(),
                }
            };
            #[cfg(not(feature = "apigatewayv2"))]
            let http = false;
            Some(http)
        }
    } else {
        None
    };
    #[cfg(feature = "apigatewayv2")]
    use aws_mock::apigatewayv2 as gateway_hosts;
    #[cfg(all(feature = "apigateway", not(feature = "apigatewayv2")))]
    use aws_mock::apigateway as gateway_hosts;
    #[cfg(any(feature = "apigateway", feature = "apigatewayv2"))]
    let custom_domain = !uri.path().starts_with("/execute-api/")
        && !uri.path().starts_with("/_aws/apigateway")
        && match gateway_hosts::is_custom_domain(&app.store, &headers) {
            Ok(found) => found,
            Err(error) => return error.json_response(),
        };
    #[cfg(any(feature = "apigateway", feature = "apigatewayv2"))]
    let rule = if custom_domain {
        match gateway_hosts::routing_rule(&app.store, &headers, uri.path()) {
            Ok(rule) => rule,
            Err(error) => return error.json_response(),
        }
    } else { None };
    #[cfg(all(feature = "apigatewayv2", not(feature = "apigateway")))]
    if rule.is_some() {
        return aws_mock::Error::unsupported("REST API module is disabled").json_response();
    }
    #[cfg(all(feature = "apigateway", not(feature = "apigatewayv2")))]
    if custom_domain && rule.is_none() {
        let mut error = aws_mock::Error::new("NotFoundException", "No matching REST mapping");
        error.status = axum::http::StatusCode::NOT_FOUND;
        return error.json_response();
    }
    #[cfg(feature = "apigateway")]
    if rule.is_some() || floci_api == Some(false)
        || !uri.path().starts_with("/execute-api/") && aws_mock::apigateway::is_invocation(&uri, &headers)
    {
        return aws_mock::apigateway::invoke_discovered(
            &app.store,
            #[cfg(feature = "sqs")]
            &app.messages,
            #[cfg(feature = "lambda")]
            &app.functions,
            &app.endpoint,
            _peer,
            &method,
            &uri,
            &headers,
            body,
            rule,
            app.services.as_ref(),
        )
        .await;
    }
    #[cfg(feature = "apigatewayv2")]
    if uri.path().starts_with("/_aws/apigateway/")
        || floci_api == Some(true)
        || cfg!(not(feature = "apigateway")) && floci_api.is_some()
        || custom_domain
    {
        return aws_mock::apigatewayv2::invoke_discovered(
            &app.store,
            #[cfg(feature = "ecs")]
            &app.tasks,
            #[cfg(feature = "lambda")]
            &app.functions,
            &app.endpoint,
            _peer,
            &method,
            &uri,
            &headers,
            body,
            socket.ok().map(|upgrade| (upgrade, app.store.clone())),
            app.services.as_ref(),
        )
        .await;
    }
    #[cfg(feature = "eventbridgev2")]
    if headers.get("smithy-protocol").is_some_and(|v| v == "rpc-v2-cbor")
        && aws_mock::eventbridgev2::wire::action(&uri).is_some() {
        let endpoint = if aws_mock::eventbridgev2::wire::action(&uri) == Some("CreateEventSource") {
            let mut endpoint = url::Url::parse(&app.endpoint).expect("validated endpoint");
            if _connection.secure { let _ = endpoint.set_scheme("https"); }
            endpoint.to_string()
        } else {app.eventbridgev2_endpoint.clone()};
        return aws_mock::eventbridgev2::wire::http(&app.store, &endpoint, app.services.as_ref(), &method, &uri, &headers, &body).await;
    }
    let mut context = protocol::Context::from_request(&headers, &uri, &app.endpoint);
    if let Err(error) = context.resolve_credentials_discovered(&app.store, app.services.as_ref(), &headers, &uri).await {
        return credential_error(&method, &uri, &headers, &body, error);
    }
    #[cfg(feature = "logs")]
    if method == Method::POST && uri.path() == "/v1/logs" {
        return logs::otlp::ingest(&app.store,&context,&headers,&body,app.services.as_ref()).await
            .unwrap_or_else(|error| error.json_response());
    }
    #[cfg(feature = "route53resolver")]
    if headers.get("smithy-protocol").is_some_and(|v| v == "rpc-v2-cbor")
        && aws_mock::route53resolver::wire::cbor_action(&uri).is_some() {
        return aws_mock::route53resolver::wire::http(&app.store, app.services.as_ref(), &method, &uri, &headers, &body).await;
    }
    #[cfg(feature = "resourcegroupstaggingapi")]
    if let Some(action) = aws_mock::resourcegroupstaggingapi::cbor::action(&uri) {
        let result = async {
            if method != Method::POST || action.is_empty() || action.contains('/') { return Err(protocol::Error::new("InvalidAction", "Invalid Tagging operation")); }
            let input = aws_mock::resourcegroupstaggingapi::cbor::decode(&body)?;
            aws_mock::resourcegroupstaggingapi::handle(&app.store, &context, action, &input, app.services.as_ref(), &headers).await
        }.await;
        return aws_mock::resourcegroupstaggingapi::cbor::respond(result);
    }
    #[cfg(feature = "cloudwatch")]
    if aws_mock::cloudwatch::is_query_get(&method, &uri, &headers) {
        let request = match protocol::Request::parse(&method, &uri, &headers, &body) {
            Ok(request) => request,
            Err(error) => return protocol::respond("cloudwatch", "", true, Err(error)),
        };
        let result = context
            .resolve_credentials(&app.store, &headers, &uri)
            .and_then(|()| {
                aws_mock::cloudwatch::handle_discovered(&app.store, app.services.as_ref(), &context, &request.action, &request.input)
            });
        if let Err(error) = aws_mock::cloudtrail_capture::management(&app.store, &context, "cloudwatch", &request.action, result.as_ref().err()) {
            tracing::error!(%error, "CloudTrail CloudWatch GET capture failed");
        }
        if request.raw_widget() && let Ok(body) = &result {
            return protocol::widget_png(body);
        }
        return protocol::respond("cloudwatch", &request.action, true, result);
    }
    #[cfg(feature = "lambda")]
    if lambda::is_request(&uri, &headers) {
        return lambda::handle(
            &app.store,
            &app.functions,
            &app.function_urls,
            &context,
            &method,
            &uri,
            &headers,
            body,
        )
        .await;
    }
    #[cfg(feature = "eks")]
    if aws_mock::eks::is_request(&uri, &headers)
        && !matches!(headers.get("x-amz-target").and_then(|v| v.to_str().ok()), Some("AwsEmulatedEks.GetSigningKeys" | "AwsEmulatedEks.GetWorkerConsole"))
    {
        return aws_mock::eks::http(&app.clusters, &context, &method, &uri, &headers, body).await;
    }
    #[cfg(feature = "pipes")]
    if aws_mock::pipes::is_request(&uri, &headers) {
        return aws_mock::pipes::http(&app.store, &context, &method, &uri, &headers, body);
    }
    #[cfg(feature = "appconfigdata")]
    if aws_mock::appconfigdata::is_request(&uri, &headers) {
        return aws_mock::appconfigdata::http(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref()).await;
    }
    #[cfg(feature = "appconfig")]
    if aws_mock::appconfig::is_request(&uri, &headers) {
        return aws_mock::appconfig::http_discovered(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref(), #[cfg(feature = "lambda")] Some(&app.functions)).await;
    }
    #[cfg(feature = "aps")]
    if aws_mock::aps::is_request(&uri, &headers) {
        return aws_mock::aps::http(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref()).await;
    }
    #[cfg(feature = "efs")]
    if aws_mock::efs::is_request(&uri, &headers) {
        return aws_mock::efs::http(&app.store, &context, &method, &uri, &headers, body);
    }
    #[cfg(feature = "rum")]
    if aws_mock::rum::is_request(&uri, &headers) {
        return aws_mock::rum::http(&app.store, &context, &method, &uri, &headers, body);
    }
    #[cfg(feature = "resourcegroups")]
    if aws_mock::resourcegroups::is_request(&uri, &headers) {
        return aws_mock::resourcegroups::http(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref()).await;
    }
    #[cfg(feature = "oam")]
    if aws_mock::oam::is_request(&uri, &headers) {
        return aws_mock::oam::http(&app.store, &context, &method, &uri, &headers, body);
    }
    #[cfg(feature = "xray")]
    if aws_mock::xray::is_request(&uri, &headers) {
        return aws_mock::xray::http(&app.store, &context, &method, &uri, &headers, body);
    }
    #[cfg(feature = "scheduler")]
    if aws_mock::scheduler::is_request(&uri, &headers) {
        return aws_mock::scheduler::handle(&app.store, &context, &method, &uri, &headers, body);
    }
    #[cfg(feature = "apigateway")]
    if aws_mock::apigateway::is_request(&uri, &headers) {
        return aws_mock::apigateway::handle_discovered(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref()).await;
    }
    #[cfg(feature = "apigatewayv2")]
    if aws_mock::apigatewayv2::is_request(&uri, &headers) {
        return aws_mock::apigatewayv2::handle_discovered(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref()).await;
    }
    #[cfg(feature = "servicediscovery")]
    if aws_mock::servicediscovery::is_request(&uri, &headers) {
        return aws_mock::servicediscovery::http_discovered(
            &app.store, &context, &method, &uri, &headers, body, app.services.as_ref(),
        ).await;
    }
    #[cfg(feature = "rdsdata")]
    if aws_mock::rdsdata::is_request(&uri, &headers) {
        return app.rds_data.http(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref(), #[cfg(feature = "rds")] Some(&app.databases)).await;
    }
    #[cfg(feature = "cloudfrontkeyvaluestore")]
    if aws_mock::cloudfrontkeyvaluestore::is_request(&uri, &headers) {
        return aws_mock::cloudfrontkeyvaluestore::http(&app.store, &context, &method, &uri, &headers, body);
    }
    #[cfg(feature = "cloudfront")]
    if aws_mock::cloudfront::is_request(&uri, &headers) {
        return aws_mock::cloudfront::handle_discovered(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref()).await;
    }
    #[cfg(feature = "route53")]
    if aws_mock::route53::is_request(&uri, &headers) {
        return aws_mock::route53::handle_discovered(
            &app.store,
            &context,
            &method,
            &uri,
            &headers,
            body,
            app.services.as_ref(),
        )
        .await;
    }
    #[cfg(feature = "firehose")]
    if headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("Firehose_20150804."))
    {
        return aws_mock::firehose::http_discovered(
            &app.store, &context, &method, &uri, &headers, body, app.services.as_ref(),
        ).await;
    }
    #[cfg(feature = "kinesis")]
    if headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("Kinesis_20131202."))
    {
        return aws_mock::kinesis::http_discovered(&app.store, &context, &method, &uri, &headers, body, app.services.as_ref()).await;
    }
    #[cfg(feature = "ses")]
    if aws_mock::ses::is_request(&method, &uri, &headers, &body) {
        return aws_mock::ses::http_context(&app.store, &context, &method, &uri, &headers, &body);
    }
    #[cfg(feature = "s3")]
    if s3::is_request(&method, &uri, &headers) {
        if let Some(services) = &app.services {
            return s3::handle_discovered(
                &app.store, services, &context, &method, &uri, &headers, body,
            )
            .await;
        }
        return s3::handle(&app.store, &context, &method, &uri, &headers, body);
    }
    let request = match protocol::Request::parse(&method, &uri, &headers, &body) {
        Ok(request) => request,
        Err(error) => {
            #[cfg(feature = "cloudwatch")]
            if let Some(action) = aws_mock::cloudwatch::cbor::action(&uri) {
                return aws_mock::cloudwatch::cbor::respond(action, Err(error));
            }
            #[cfg(feature = "dynamodb")]
            if headers
                .get("x-amz-target")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| {
                    value.starts_with("DynamoDB_20120810.")
                        || value.starts_with("DynamoDBStreams_20120810.")
                })
            {
                return dynamodb::respond(Err(aws_mock::Error::new(
                    "SerializationException",
                    error.message,
                )));
            }
            return error.json_response();
        }
    };
    let credentials = context.resolve_credentials(&app.store, &headers, &uri);
    #[cfg(feature = "cloudwatch")]
    let raw_widget = request.raw_widget();
    let respond = |result: Result<serde_json::Value, aws_mock::Error>| {
        #[cfg(feature = "ecs")]
        let result = result.map(|value| if app.native_aws {
            aws_mock::ecs::endpoints::present(&request.service, &context, value)
        } else { value });
        #[cfg(feature = "cloudwatch")]
        if raw_widget && let Ok(body) = &result {
            return protocol::widget_png(body);
        }
        #[cfg(feature = "cloudwatch")]
        if request.cbor {
            return aws_mock::cloudwatch::cbor::respond(&request.action, result);
        }
        #[cfg(feature = "ec2")]
        if request.service == "ec2" {
            return ec2::respond(&request.action, &aws_mock::request_metadata::id(), result);
        }
        #[cfg(feature = "sts")]
        if request.service == "sts" {
            return aws_mock::sts::respond(&request.action, request.query, &headers, result);
        }
        protocol::respond(&request.service, &request.action, request.query, result)
    };
    if let Err(error) = credentials {
        return respond(Err(error));
    }
    #[cfg(feature = "logs")]
    if request.service == "logs" && request.action == "GetLogObject" {
        return logs::otlp::get(&app.store,&context,&request.input,app.services.as_ref()).await
            .unwrap_or_else(|error| error.json_response());
    }
    #[cfg(feature = "logs")]
    if request.service == "logs" && request.action == "StartLiveTail" {
        return logs::start_live_tail(app.store.clone(), &context, &request.input, app.services.as_ref()).await.unwrap_or_else(|error| error.json_response());
    }
    tracing::debug!(service = %request.service, action = %request.action, region = %context.region, "AWS request");
    #[cfg(all(feature="ecs",feature="ec2"))]
    if request.service == "ecs" && request.action == "CreateExpressGatewayService"
        && request.input["networkConfiguration"].get("subnets").is_none()
        && let Err(error) = ec2::defaults::initialize(&app, &context) {
        return respond(Err(error));
    }
    let result = match request.service.as_str() {
        #[cfg(feature = "logs")]
        "AwsEmulatedLogs" if request.action == "CreateLogStream" => aws_mock::logs::handle_discovered(&app.store, app.services.as_ref(), &context, &request.action, &request.input).await,
        #[cfg(feature = "servicequotas")]
        "servicequotas" => aws_mock::servicequotas::handle(&app.store, &context, &request.action, &request.input, app.standard_on_demand_vcpus),
        #[cfg(feature = "cognitoidentity")]
        "cognito-identity" => aws_mock::cognitoidentity::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "cloudtrail")]
        "cloudtrail" => aws_mock::cloudtrail::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "cloudtrail")]
        "AwsEmulatedCloudTrail" if request.action == "ReadImport" => aws_mock::cloudtrail::read_import(&app.store, &context, &request.input),
        #[cfg(feature = "cloudtrail")]
        "AwsEmulatedCloudTrail" if request.action == "RecordEvents" => aws_mock::cloudtrail::ingest(&app.store, &context, &request.input),
        #[cfg(feature = "rds")]
        "AwsEmulatedRds" if request.action == "DataApiTarget" => app.databases.data_api_target(&app.store, &context, &request.input),
        #[cfg(feature = "elasticache")]
        "elasticache" => {
            aws_mock::elasticache::dispatch_discovered(
                &app.store,
                &app.caches,
                &context,
                &request.action,
                &request.input,
                app.services.as_ref(),
            )
            .await
        }
        #[cfg(feature = "rds")]
        "rds" => {
            rds::dispatch_discovered(
                &app.store,
                &app.databases,
                &context,
                &request.action,
                &request.input,
                app.services.as_ref(),
            )
            .await
        }
        #[cfg(feature = "stepfunctions")]
        "AwsEmulatedStates" if request.action == "StartServiceExecution" => {
            aws_mock::stepfunctions::start_service_discovered(&app.store, &context, &request.input, app.services.as_ref()).await
        }
        #[cfg(feature = "stepfunctions")]
        "states" => {
            aws_mock::stepfunctions::dispatch_discovered(&app.store, &context, &request.action, &request.input, app.services.as_ref())
                .await
        }
        #[cfg(feature = "eventbridge")]
        "events" => {
            aws_mock::eventbridge::handle(&app.store, &context, &request.action, &request.input)
        }
        #[cfg(feature = "cloudwatch")]
        "cloudwatch" => {
            aws_mock::cloudwatch::handle_discovered(&app.store, app.services.as_ref(), &context, &request.action, &request.input)
        }
        #[cfg(feature = "logs")]
        "logs" => logs::handle_discovered(&app.store, app.services.as_ref(), &context, &request.action, &request.input).await,
        #[cfg(feature = "applicationautoscaling")]
        "application-autoscaling" => aws_mock::applicationautoscaling::handle_discovered(
            &app.store,
            &context,
            &request.action,
            &request.input,
            app.services.as_ref(),
        ).await,
        #[cfg(feature = "applicationautoscaling")]
        "AwsEmulatedApplicationAutoScaling" if request.action == "ExecuteAlarmActions" => aws_mock::applicationautoscaling::execute_alarm_actions_discovered(&app.store, app.services.as_ref(), &context, &request.input).await,
        #[cfg(feature = "ecs")]
        "AwsEmulatedEcs" if matches!(request.action.as_str(), "ReadScalingService" | "ApplyScalingCapacity" | "ReleaseScalingTarget") => aws_mock::ecs::scaling_capacity(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "ecr")]
        "AwsEmulatedEcr" => aws_mock::ecr::workload(&app.store,&context,&request.action,&request.input),
        #[cfg(feature = "ecs")]
        "ecs" => app.tasks.handle_discovered(&context, &request.action, &request.input).await,
        #[cfg(feature = "dynamodb")]
        "dynamodb" | "dynamodbstreams" | "AwsEmulatedDynamoDb" => dynamodb::handle_discovered(&app.store, &context, &request.service, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "sns")]
        "sns" => sns::handle_discovered(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "ssm")]
        "ssm" => ssm::handle_discovered(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "cognito")]
        "cognito-idp" => {
            aws_mock::cognito::dispatch_discovered(
                app.store.clone(),
                context.clone(),
                request.action.clone(),
                request.input.clone(),
                app.services.as_ref(),
            )
            .await
        }
        #[cfg(feature = "secretsmanager")]
        "AwsEmulatedSecretsManager" if request.action == "GetSecretValue" => secretsmanager::handle_discovered(&app.store,&context,"GetSecretValue",&request.input,app.services.as_ref()).await,
        #[cfg(feature = "secretsmanager")]
        "AwsEmulatedSecretsManager" if request.action == "GetSecretReference" => secretsmanager::handle_reference(&app.store,&context,&request.input,app.services.as_ref()).await,
        #[cfg(feature = "secretsmanager")]
        "AwsEmulatedSecretsManager" if matches!(request.action.as_str(),"DescribeWebhookKey"|"AcquireWebhookSecret"|"DescribeWebhookSecret"|"DescribeWebhookSecretChange"|"RotateWebhookSecret"|"UpdateWebhookSecretKey"|"ReleaseWebhookSecret") => secretsmanager::handle_webhook(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "secretsmanager")]
        "AwsEmulatedSecretsManager" => secretsmanager::handle_rds(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "secretsmanager")]
        "secretsmanager" => {
            secretsmanager::handle_discovered(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await
        }
        #[cfg(feature = "iam")]
        "iam" => {
            let result = iam::handle(&app.store, &context, &request.action, &request.input);
            if let Err(error) = iam::audit::record(&app.store, &context, &request.action, &request.input, &result) {
                tracing::error!(%error, "CloudTrail IAM event capture failed");
            }
            return respond(result);
        },
        #[cfg(feature = "acm")]
        "acm" => {
            aws_mock::acm::dispatch(
                app.store.clone(),
                context.clone(),
                request.action.clone(),
                request.input.clone(),
            )
            .await
        }
        "AwsEmulatedTagging" => aws_mock::tagging_catalog::handle(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "route53resolver")]
        "AwsEmulatedResolver" => aws_mock::route53resolver::dns::handle(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "route53resolver")]
        "route53resolver" => aws_mock::route53resolver::handle(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "resourcegroupstaggingapi")]
        "resourcegroupstaggingapi" => aws_mock::resourcegroupstaggingapi::handle(&app.store, &context, &request.action, &request.input, app.services.as_ref(), &headers).await,
        #[cfg(feature = "ecr")]
        "ecr" => aws_mock::ecr::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "kms")]
        "kms" => {
            kms::dispatch_discovered(
                app.store.clone(),
                context.clone(),
                request.action.clone(),
                request.input.clone(),
                app.services.as_ref(),
            )
            .await
        }
        #[cfg(feature = "sqs")]
        "sqs" => {
            sqs::handle_discovered(
                &app.store,
                &app.messages,
                &context,
                &request.action,
                request.input,
                app.services.as_ref(),
            )
            .await
        }
        #[cfg(feature = "elbv2")]
        "elbv2" => elbv2::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "autoscaling")]
        "autoscaling" => autoscaling::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "ec2" => ec2::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ses")]
        "AwsEmulatedSes" if request.action == "DeliverCognitoEmail" => aws_mock::ses::deliver_cognito_email(&app.store, &context, &request.input),
        #[cfg(feature = "cognito")]
        "AwsEmulatedCognito" if request.action == "GetSigningKeys" => aws_mock::cognito::signing_keys(&app.store, &request.input),
        #[cfg(feature = "eks")]
        "AwsEmulatedEks" if request.action == "GetWorkerConsole" => app.clusters.service_worker_console(&context,&request.input).await,
        #[cfg(feature = "eks")]
        "AwsEmulatedEks" if request.action == "GetSigningKeys" => aws_mock::eks::signing_keys(&app.store, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireListenerCertificates" | "GetListenerCertificates" | "GetListenerCertificateNames" | "ReleaseListenerCertificates") => aws_mock::iam::listener_certificates::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireApplicationScalingServiceRole" | "ReleaseApplicationScalingServiceRole") => aws_mock::iam::application_scaling_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireAutoScalingServiceRole" | "ReleaseAutoScalingServiceRole") => aws_mock::iam::autoscaling_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireElbv2ServiceRole" | "ReleaseElbv2ServiceRole") => aws_mock::iam::elbv2_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireEcsServiceRole" | "ReleaseEcsServiceRole") => aws_mock::iam::ecs_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireMskServiceRole" | "ReleaseMskServiceRole") => aws_mock::iam::msk_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireCacheServiceRole" | "ReleaseCacheServiceRole") => aws_mock::iam::cache_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireRdsServiceRole" | "ReleaseRdsServiceRole") => aws_mock::iam::rds_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if matches!(request.action.as_str(), "AcquireEksNodeRole" | "ReleaseEksNodeRole") => aws_mock::iam::eks_node_roles::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if request.action == "GetWebIdentityProvider" => aws_mock::iam::web_identity_provider(&app.store, &context, &request.input),
        #[cfg(feature = "iam")]
        "AwsEmulatedIam" if request.action == "GetFunctionUrlPolicies" => aws_mock::iam::function_url_policies(&app.store, &context, &request.input),
        #[cfg(feature = "sts")]
        "AwsEmulatedSts" if matches!(request.action.as_str(), "GetEc2InstanceCredentials" | "ReleaseEc2InstanceCredentials") => aws_mock::sts::ec2_credentials(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "sts")]
        "AwsEmulatedSts" if matches!(request.action.as_str(), "GetLambdaRuntimeCredentials" | "ReleaseLambdaRuntimeCredentials") => aws_mock::sts::lambda_credentials(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "sts")]
        "AwsEmulatedSts" if request.action == "ResolveServiceRole" => aws_mock::sts::resolve_service_role(&app.store, &context, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "sts")]
        "AwsEmulatedSts" => aws_mock::sts::ecs_credentials(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(any(feature = "iam", feature = "sts"))]
        "AwsEmulatedCredentials" if request.action == "Resolve" => aws_mock::discovery::resolve_credential(&app.store, &context, &request.input),
        #[cfg(any(feature = "iam", feature = "sts"))]
        "AwsEmulatedCredentials" if request.action == "VerifyEksToken" => aws_mock::discovery::verify_eks_token(&app.store, &context, &request.input).await,
        #[cfg(any(feature = "iam", feature = "sts"))]
        "AwsEmulatedCredentials" if matches!(request.action.as_str(), "VerifyMskToken" | "VerifyCacheToken") => aws_mock::discovery::verify_msk_token(&app.store, &context, &request.input).await,
        #[cfg(any(feature = "iam", feature = "sts"))]
        "AwsEmulatedCredentials" if request.action == "VerifyFunctionUrlRequest" => aws_mock::discovery::verify_function_url_request(&app.store, &context, &request.input).await,
        #[cfg(feature = "sns")]
        "AwsEmulatedSns" if request.action == "PublishServiceEvent" => aws_mock::sns::publish_service_event_discovered(&app.store, &context, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "cloudwatch")]
        "AwsEmulatedCloudWatch" if request.action == "PublishMetricBatch" => aws_mock::cloudwatch::publish_metric_batch(&app.store, &context, &request.input),
        #[cfg(feature = "cloudwatch")]
        "AwsEmulatedCloudWatch" if request.action == "PublishLogSample" => aws_mock::cloudwatch::publish_log_sample(&app.store, &context, &request.input),
        #[cfg(feature = "cloudwatch")]
        "AwsEmulatedCloudWatch" if matches!(request.action.as_str(), "PutAutoScalingPolicyAlarms" | "GetAutoScalingTrackingAlarms") => aws_mock::cloudwatch::alarms::service_tracking(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "cloudwatch")]
        "AwsEmulatedCloudWatch" if matches!(request.action.as_str(), "GetAutoScalingPolicyAlarms" | "DeleteAutoScalingPolicyActions") => aws_mock::cloudwatch::alarms::service_scaling_policy(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "autoscaling")]
        "AwsEmulatedAutoScaling" if matches!(request.action.as_str(), "ReserveEksScaling" | "FinishEksScaling") => autoscaling::role::managed(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "autoscaling")]
        "AwsEmulatedAutoScaling" if request.action == "GetInstanceMetricState" => autoscaling::instance_metric_state(&app.store, &context, &request.input),
        #[cfg(feature = "autoscaling")]
        "AwsEmulatedAutoScaling" if request.action == "ExecuteAlarmActions" => aws_mock::autoscaling_policy::execute_discovered_alarm_actions(&app.store, app.services.as_ref(), &context, &request.input).await,
        #[cfg(feature = "lambda")]
        "AwsEmulatedLambda" if request.action == "EnqueueServiceEvent" => aws_mock::lambda::enqueue_service_event(&app.store, &context, &request.input),
        #[cfg(feature = "lambda")]
        "AwsEmulatedLambda" => aws_mock::lambda::service_log_subscription(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "firehose")]
        "AwsEmulatedFirehose" => aws_mock::firehose::service_msk_logs(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "route53")]
        "AwsEmulatedRoute53" if matches!(request.action.as_str(), "GetVpcDnsZones" | "ResolveVpcDns") => aws_mock::route53::dns::service(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "servicediscovery")]
        "AwsEmulatedCloudMap" if request.action == "GetEcsRegistry" => aws_mock::servicediscovery::ecs_registry(&app.store, &context, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "servicediscovery")]
        "AwsEmulatedCloudMap" if matches!(request.action.as_str(), "SyncEcsInstance" | "ReleaseEcsInstance") => aws_mock::servicediscovery::ecs::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "servicediscovery")]
        "AwsEmulatedCloudMap" if request.action == "DiscoverGatewayInstances" => aws_mock::servicediscovery::gateway_instances(&app.store, &context, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "route53")]
        "AwsEmulatedRoute53" if request.action == "GetCloudMapZone" => aws_mock::route53::get_cloudmap_zone(&app.store, &context, &request.input),
        #[cfg(feature = "route53")]
        "AwsEmulatedRoute53" if request.action == "GetCloudMapHealth" => aws_mock::route53::cloudmap_health(&app.store, &context, &request.input),
        #[cfg(feature = "route53")]
        "AwsEmulatedRoute53" if request.action == "ApplyCloudMap" => aws_mock::route53::apply_cloudmap(&app.store, &context, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "kinesis")]
        "AwsEmulatedKinesis" if matches!(request.action.as_str(), "GetLambdaSource" | "ReadLambdaSource" | "GetPipeSource" | "ReleasePipeSource") => aws_mock::stream_source::handle_discovered(&app.store, &context, "kinesis", &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "kinesis")]
        "AwsEmulatedKinesis" => aws_mock::kinesis::service_source_discovered(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "eventbridgev2")]
        "AwsEmulatedEventsV2" if request.action == "PutServiceEvent" => aws_mock::eventbridgev2::sources::put_service_event(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutV2Rule" => aws_mock::eventbridge::managed::put_v2_rule(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutEcsHookEvent" => aws_mock::eventbridge::put_ecs_hook_event(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutXrayEvent" => aws_mock::eventbridge::put_xray_event(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutRdsEvent" => aws_mock::eventbridge::put_rds_event(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutSsmEvent" => aws_mock::eventbridge::put_ssm_event(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutS3Event" => aws_mock::eventbridge::put_s3_event(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutPipeEvents" => aws_mock::eventbridge::put_pipe_events(&app.store, &context, &request.input),
        #[cfg(feature = "eventbridge")]
        "AwsEmulatedEvents" if request.action == "PutStepFunctionsEvent" => aws_mock::eventbridge::put_stepfunctions_event(&app.store, &context, &request.input),
        #[cfg(feature = "acm")]
        "AwsEmulatedAcm" => aws_mock::acm::service_load_balancer(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "elbv2")]
        "AwsEmulatedElbv2" if matches!(request.action.as_str(), "AcquireAutoScalingTargets" | "GetAutoScalingTargets" | "SyncAutoScalingTargets" | "ReleaseAutoScalingTargets") => elbv2::autoscaling::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ecs")]
        "AwsEmulatedEcs" if request.action == "ResolveLoadBalancerTarget" => app.tasks.resolve_load_balancer_target(&context, &request.input),
        #[cfg(feature = "ecs")]
        "AwsEmulatedEcs" if request.action == "ResolveEndpoint" => aws_mock::ecs::endpoints::resolve(&app.store, &context, &request.input),
        #[cfg(feature = "elbv2")]
        "AwsEmulatedElbv2" if matches!(request.action.as_str(), "AcquireEcsTargets" | "GetEcsTargets" | "ReleaseEcsTargets" | "RegisterEcsTaskTargets" | "GetEcsTaskTargets" | "ReleaseEcsTaskTargets" | "ApplyEcsDeploymentTraffic") => elbv2::ecs::handle(&app, &context, &request.action, &request.input),
        #[cfg(feature = "elbv2")]
        "AwsEmulatedElbv2" if request.action == "ListAliasTargets" => aws_mock::elbv2_catalog::alias_targets(&app.store, &context),
        #[cfg(feature = "elbv2")]
        "AwsEmulatedElbv2" if request.action == "GetGatewayListener" => aws_mock::elbv2_catalog::gateway_listener_discovered(&app.store, &context, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if request.action == "GetInstancePrivateIp" =>
            app.store.lock().and_then(|db| aws_mock::ec2_catalog::instance_private_ip(
                &db, &context, aws_mock::ec2_catalog::required(&request.input, "InstanceId")?,
            )),
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if request.action == "ValidateHealthCheckSource" =>
            app.store.lock().and_then(|db| aws_mock::health_source_network::validate(&db, &context, &request.input)),
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if request.action == "RegisterMockVpcEndpointService" => ec2::privatelink::register_mock(&app, &context, &request.input),
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "AcquireEksCompute" | "ReleaseEksCompute" | "ReadEksCompute" | "AllocateEksWorker" | "ReleaseEksWorker" | "ReadEksWorker" | "CheckpointEksWorker") => {
            let _operation = app.store.ec2_operations.lock().await;
            aws_mock::ec2_catalog::eks_compute::handle(&app.store, &context, &request.action, &request.input)
        },
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "AcquireEksNetwork" | "EnsureEksNetwork" | "ReleaseEksNetwork") => {
            let _operation = app.store.ec2_operations.lock().await;
            aws_mock::ec2_catalog::eks::handle(&app.store, &context, &request.action, &request.input)
        },
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "AcquireResolverNetwork" | "UpdateResolverNetwork" | "ReleaseResolverNetwork" | "ReadResolverVpc" | "ListResolverVpcs") => aws_mock::ec2_catalog::resolver::handle(&app.store, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "AcquireCacheNetwork" | "ReleaseCacheNetwork") => ec2::cache_network::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "AcquireRdsNetwork" | "ReleaseRdsNetwork") => ec2::rds_network::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "AcquireGatewayNetwork" | "ReleaseGatewayNetwork" | "ResolveGatewayTarget") => ec2::gateway_network::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "AcquireLoadBalancerNetwork" | "ReleaseLoadBalancerNetwork" | "ValidateLoadBalancerTargets" | "ResolveLoadBalancerTarget") => ec2::elbv2_network::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "DescribeAutoScalingResources" | "ExecuteAutoScalingInstance") => ec2::autoscaling::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" if matches!(request.action.as_str(), "ValidateEcsNetwork" | "AcquireEcsNetwork" | "ReleaseEcsNetwork") => ec2::ecs_network::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "ec2")]
        "AwsEmulatedEc2" => ec2::msk_network::handle(&app, &context, &request.action, &request.input).await,
        #[cfg(feature = "kms")]
        "AwsEmulatedKms" if request.action.starts_with("SecretsManager") || request.action.starts_with("ParameterStore") => aws_mock::kms::dispatch_discovered(app.store.clone(),context.clone(),format!("AwsEmulatedKms.{}",request.action),request.input.clone(),app.services.as_ref()).await,
        #[cfg(feature = "kms")]
        "AwsEmulatedKms" if matches!(request.action.as_str(),"EncryptKinesisRecords"|"DecryptKinesisRecords"|"EncryptLogEvents"|"DecryptLogEvents"|"EncryptSqsMessages"|"DecryptSqsMessages") => aws_mock::kms::stream_records_discovered(&app.store,&context,&request.action,&request.input,app.services.as_ref()).await,
        #[cfg(feature = "kms")]
        "AwsEmulatedKms" if request.action == "DecryptSecretValue" => aws_mock::kms::decrypt_secret_value(&app.store, &context, &request.input),
        #[cfg(feature = "kms")]
        "AwsEmulatedKms" if request.action == "EncryptSecretValue" => aws_mock::kms::encrypt_secret_value(&app.store, &context, &request.input),
        #[cfg(feature = "msk")]
        "AwsEmulatedKafka" if matches!(request.action.as_str(), "ReadScalingCluster" | "ApplyScalingCapacity" | "ReleaseScalingTarget") => aws_mock::msk_storage::scaling::handle(&app.store, &context, &request.action, &request.input),
        #[cfg(feature = "sqs")]
        "AwsEmulatedSqs" if request.action == "SendServiceMessage" => aws_mock::sqs::service::send_message_discovered(&app.store, &context, &request.input, app.services.as_ref()).await,
        #[cfg(feature = "sqs")]
        "AwsEmulatedSqs" => aws_mock::sqs::lambda::handle_discovered(&app.store, &context, &request.action, &request.input,app.services.as_ref()).await,
        #[cfg(feature = "msk")]
        "AwsEmulatedKafka" if matches!(request.action.as_str(), "GetPipeSource" | "DescribePipeSource" | "ReadPipeSource" | "CommitPipeSource" | "ReleasePipeSource") => aws_mock::kafka_wire::pipes::handle(&app.store, &context, &request.action, &request.input).await,
        #[cfg(feature = "msk")]
        "AwsEmulatedKafka" if request.action == "GetLambdaSource" => aws_mock::kafka_wire::source::lambda(&app.store, &context, &request.input),
        #[cfg(feature = "msk")]
        "AwsEmulatedKafka" if request.action == "GetFirehoseSource" => aws_mock::kafka_wire::source::handle(&app.store, &context, &request.input),
        #[cfg(feature = "msk")]
        "kafka" => msk::handle(&app, &context, &request.action, request.input).await,
        #[cfg(feature = "sts")]
        "sts" if request.action == "AssumeRoleWithWebIdentity" => {
            sts::assume_role_with_web_identity_discovered(&app.store, &context, &request.input, app.services.as_ref()).await
        }
        #[cfg(feature = "sts")]
        "sts" => sts::handle_discovered(&app.store, &context, &request.action, &request.input, app.services.as_ref()).await,
        _ => Err(protocol::Error::unsupported(&request.action)),
    };
    if let Err(error) = aws_mock::cloudtrail_capture::management(&app.store, &context, &request.service, &request.action, result.as_ref().err()) {
        tracing::error!(%error, "CloudTrail management event capture failed");
    }
    respond(result)
}

// Credential failures must use the same wire encoding as the addressed service.
fn credential_error(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    error: aws_mock::Error,
) -> Response {
    #[cfg(feature = "resourcegroupstaggingapi")]
    if aws_mock::resourcegroupstaggingapi::cbor::action(uri).is_some() {
        return aws_mock::resourcegroupstaggingapi::cbor::respond(Err(error));
    }
    #[cfg(feature = "cloudwatch")]
    if let Some(action) = aws_mock::cloudwatch::cbor::action(uri) {
        return aws_mock::cloudwatch::cbor::respond(action, Err(error));
    }
    #[cfg(feature = "servicediscovery")]
    if aws_mock::servicediscovery::is_request(uri, headers) {
        return aws_mock::servicediscovery::respond(
            Err(error),
            uri.path()
                .starts_with("/service/Route53AutoNaming_v20170314/operation/"),
        );
    }
    #[cfg(feature = "kinesis")]
    if aws_mock::kinesis::cbor::requested(headers) {
        return aws_mock::kinesis::cbor::respond("", Err(error));
    }
    #[cfg(feature = "cloudfront")]
    if aws_mock::cloudfront::is_request(uri, headers) {
        return aws_mock::cloudfront::respond(Err(error));
    }
    #[cfg(feature = "route53")]
    if aws_mock::route53::is_request(uri, headers) {
        return aws_mock::route53::respond(Err(error));
    }
    #[cfg(feature = "s3")]
    if headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("AWS ") || v.contains("/s3/aws4_request"))
        || uri.query().is_some_and(|q| {
            url::form_urlencoded::parse(q.as_bytes()).any(|(k, v)| {
                k == "AWSAccessKeyId"
                    || k == "X-Amz-Credential" && v.split('/').nth(3) == Some("s3")
            })
        })
    {
        let mut response = s3::error_response(error);
        if *method == Method::HEAD {
            *response.body_mut() = axum::body::Body::empty();
        }
        return response;
    }
    #[cfg(feature = "ses")]
    if aws_mock::ses::is_request(method, uri, headers, body) {
        if uri.path().starts_with("/v2/email/") || uri.path() == "/_aws/ses" {
            return error.json_response();
        }
        return protocol::respond("ses", "", true, Err(error));
    }
    if let Ok(request) = protocol::Request::parse(method, uri, headers, body) {
        #[cfg(feature = "ec2")]
        if request.service == "ec2" {
            return ec2::respond(
                &request.action,
                &uuid::Uuid::new_v4().to_string(),
                Err(error),
            );
        }
        #[cfg(feature = "sts")]
        if request.service == "sts" {
            return aws_mock::sts::respond(&request.action, request.query, headers, Err(error));
        }
        return protocol::respond(&request.service, &request.action, request.query, Err(error));
    }
    error.json_response()
}
