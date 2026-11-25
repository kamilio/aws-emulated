# aws-mock

A Rust AWS emulator under development, intended to replace Floci for local development. The HTTP control plane and persistent state are implemented in Rust. MSK launches native Redpanda processes for actual Kafka traffic; no JVM is required.

**This is an early implementation, not a complete Floci replacement.** Passing the included Terraform fixtures does not establish compatibility with arbitrary production Terraform. EC2 can now run a small set of x86_64 cloud images in QEMU; production environments still require many unsupported services and behaviors.

## Run locally

The verified environment is Linux x86_64 with Rust 1.99, Python 3.15.2, and Redpanda 26.2.2. SQLite is bundled. Each Kafka broker currently uses one CPU thread and a 512 MB memory budget, plus disk storage.

```sh
cargo build --locked
# Needed only for MSK. Downloads the pinned official runtime, verifies every
# content digest, and installs under .tools/redpanda without using Docker.
python3 scripts/install-redpanda.py
cargo run --locked -- \
  --bind 127.0.0.1:4566 \
  --data data/aws-mock.sqlite \
  --redpanda "$PWD/.tools/redpanda/run"
```

An existing native Redpanda executable can be supplied with `--redpanda`. The downloaded Redpanda runtime has its own license; see [Redpanda licensing](https://github.com/redpanda-data/redpanda/tree/v26.2.2/licenses).

```sh
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL=http://127.0.0.1:4566
aws sqs create-queue --queue-name jobs
```

`GET /health` checks the HTTP service. It does not assert that individual Kafka clusters are healthy; use `DescribeCluster` or `DescribeClusterV2` for that.

`--endpoint` controls URLs returned by the API, such as SQS queue URLs, and the host advertised in Kafka metadata. Kafka client listeners bind to the same IP as the HTTP API; internal broker RPC and administration stay on loopback. The equivalent environment variables are `AWS_MOCK_BIND`, `AWS_MOCK_DATA`, `AWS_MOCK_ENDPOINT`, and `AWS_MOCK_REDPANDA`.

State lives in the SQLite database, its WAL files, and the adjacent `.msk` and `.ec2` directories. Keep these together. One process can own a database at a time. Graceful shutdown stops brokers; Linux parent-death signals also stop them if the emulator crashes. Restart preserves broker addresses, messages, and committed consumer offsets. Deleting a cluster removes its broker data.

Credentials select local state; they are not authenticated against AWS. A twelve-digit access key selects that local account ID; other unissued keys use `000000000000`. Keys created by local IAM select their recorded user and account across services, track usage, and respect inactive/deleted status after restarts. Deleted keys retain a revocation record without the secret key. AWS signatures are not verified. The signing region selects region-specific state. Temporary credentials issued by STS select their session identity and require their matching token until expiration. Role trust policies are checked for supported conditions; IAM permission policies are not enforced. Bind to loopback for local use.

## Implemented coverage

| Service | Implemented and exercised | Material gaps |
| --- | --- | --- |
| S3 | Persistent buckets and objects, versions/delete markers, conditional writes, byte ranges, checksums, copies, tags, listing/pagination, presigned URL routing, persistent multipart uploads and part checksums, AWS chunked payload decoding, optional SSE-KMS, multipart copies and individual-part reads; Terraform bucket configuration and objects | Lifecycle/replication/notifications and signature/policy enforcement absent; 128 MiB object/request limit |
| CloudWatch Logs | Persistent STANDARD log groups, streams, tags, deletion protection, retention, concurrent event ingestion, text, regex, JSON, space-delimited and timestamp/stream filtering, pattern testing and bidirectional pagination; Terraform group/stream lifecycle | No Logs Insights, subscriptions, metrics, KMS encryption, non-standard classes, linked accounts or IAM enforcement |
| Lambda | Persistent direct/S3 ZIP deployments, immutable versions and weighted aliases, resource policies, code downloads, tags and real synchronous/asynchronous Python/Node execution in official AWS images; warm state, Runtime API context/errors, timeouts, log tails, durable retries, SQS destinations, SQS event-source mappings, public/private buffered Function URLs and persistent CloudWatch log delivery; Terraform lifecycle | Linux Docker host networking; one execution at a time per function version; no stream/Kafka event sources, filters, streaming Function URLs, layers, image deployments or VPC attachment |
| DynamoDB | Persistent tables, tags, typed items, put/get/delete/update, conditions, batches, atomic transactions, ordered queries, GSI/LSI projections, filtered scans and pagination; Terraform table/item lifecycle and S3-backend locks | No streams, TTL expiration, backups/PITR, global tables, encryption or policy enforcement; incomplete batch capacity/response-limit behavior |
| SQS | Standard/FIFO queues, send/receive/delete, batches, visibility, long polling, delay, deduplication, dead letters, attributes, tags, managed/KMS message encryption, JSON and Query/XML, restart persistence | Partial validation and policy semantics; no IAM enforcement or KMS data-key cache; incomplete API coverage |
| SNS | Persistent standard/FIFO topics and SQS subscriptions, raw/enveloped delivery, filters, tags/policies, batches, deduplication, durable retries and dead letters | SQS delivery only; no HTTP/email/SMS/mobile/Lambda/Firehose delivery, signed notification envelopes, topic encryption, archives/replay, feedback logs or policy enforcement |
| EC2 | VPCs, subnets, security groups and rules, network interfaces with IPv4 allocation, secondary addresses and attributes, tags, filters, DNS attributes; route tables, subnet/main associations, IPv4 routes, internet gateways, and default ACL metadata; QEMU instance launch/stop/start/termination, console output, root volumes and crash recovery | No VPC traffic routing or firewall enforcement; most EC2 APIs absent; see VM limits below |
| RDS | Native PostgreSQL 16 instances, real SQL, SCRAM and verified TLS, stable ports, stop/start/reboot/delete, crash recovery, password rotation, tags and persistent subnet/parameter groups; Terraform lifecycle | Linux native runtime; no other engines, clusters, snapshots/backups, encryption at rest, IAM DB authentication, security-group enforcement, or edits to attached subnet groups |
| MSK | Cluster/configuration CRUD, revisions, tags, v1/v2 reads, nodes, bootstrap brokers; real Kafka topics, replication, produce/consume, consumer groups, crash recovery; TLS/plaintext and SASL/SCRAM listeners, encrypted broker replication, encrypted-secret associations and rotation, live configuration-revision updates and persistent operation history | No serverless, SASL/IAM, client certificate authentication, Kafka ACL enforcement, other cluster updates or scaling; incomplete pagination and configuration coverage |
| KMS | Persistent symmetric keys and aliases, AES-256-GCM encrypt/decrypt/re-encrypt, data keys, encryption context, tags/policies, enable/disable, scheduled deletion and rotation settings; Terraform key/alias lifecycle | No asymmetric/HMAC keys, grants, IAM/policy enforcement, imported/multi-region keys or automatic key-material rotation; local ciphertext format |
| Secrets Manager | Persistent string/binary versions, optional KMS encryption, idempotent writes, staging labels, tags, policies, filtering/pagination, deletion and restore; Terraform secret/version/policy lifecycle | Plaintext storage without an explicit KMS key; no rotation execution, replication, policy enforcement or policy safety validation |
| SSM Parameter Store | Persistent standard String/StringList and optional KMS SecureString values, versions, labels, tags, path/filter queries and pagination; Terraform parameter lifecycle | No advanced tiers, parameter policies, sharing, public AMI parameters, secret references, commands, sessions or IAM enforcement |
| IAM | Persistent users, roles, groups, instance profiles, managed/inline policies, versions, attachments, permissions-boundary metadata, tags, access keys and usage; bundled AWS-managed policy catalog; Terraform lifecycle | Authorization limited to Lambda URLs; no service-linked roles, OIDC/SAML providers, MFA, login profiles or complete API coverage; EC2 profile attachment remains unsupported |
| STS | Persistent `AssumeRole`, `GetSessionToken`, `GetFederationToken`, caller identity, token/expiration checks, role chaining, external IDs, source identity, session tags; Terraform assumed-role providers | No web identity/SAML, MFA, session policies, identity-policy enforcement or complete trust-condition coverage |

MSK supports `auto.create.topics.enable` and `default.replication.factor` configuration properties. Other properties fail explicitly. `kafkaVersion` is control-plane metadata, not a selection of a different broker binary. Redpanda implements Kafka's protocol and does not reproduce every Apache Kafka behavior. A small Rust proxy translates even replication counts in `CreateTopics` into explicit assignments, which Redpanda accepts.

Changing an attached MSK configuration revision applies the supported properties to the native brokers without restarting them or replacing client connections. `UpdateClusterConfiguration` checks `CurrentVersion`, persists an operation, and reports completion only after all brokers acknowledge the settings. The cluster keeps its previous version until completion, and exposes its bootstrap addresses while updating. Removing an override restores the native default. Operation describe/list APIs support both v1 and v2, account/region isolation and scoped pagination; deleting a cluster removes its operation history. An interrupted update resumes its saved target revision on restart. Pending target configurations cannot be deleted. An update that cannot be confirmed attempts to restore the previous settings and leaves the cluster version unchanged; failed recovery marks the cluster failed and closes its listeners. Broker failures mark both the cluster and its operation as failed and close its listeners. Kafka version, scaling, authentication and monitoring updates remain unsupported.

MSK defaults to TLS for client connections and encryption between brokers, matching the AWS API defaults. `TLS_PLAINTEXT` exposes both client transports; `PLAINTEXT` exposes only plaintext. `GetBootstrapBrokers` returns the fields for the enabled transports, and Kafka metadata advertises the matching listener ports. The Rust listener terminates client TLS and forwards to a loopback-only native broker listener; inter-broker replication uses native mutual TLS. Client certificates and SASL/IAM authentication are rejected explicitly.

OpenSSL must be installed for MSK TLS and encrypted replication. Trust the local CA next to your database (`state.sqlite` → `state.msk/ca.crt`) in Kafka clients. For librdkafka/confluent-kafka, set `security.protocol=SSL`, `ssl.ca.location` to that file, and keep hostname verification enabled. The CA and server identities persist across restarts; restarting repairs missing exported certificate/key files from their committed identity files. Changing the advertised hostname reissues the server certificate under the same CA, so clients retain their existing trust configuration. Keep the entire `.msk` directory with the database. The TLS Terraform fixture in `tests/terraform/msk-tls` exercises default encryption, real Kafka traffic, tag and configuration-revision updates, restart, zero-change plans, and destroy.

SASL/SCRAM clusters use `ClientAuthentication.Sasl.Scram.Enabled=true` and TLS client encryption. `BootstrapBrokerStringSaslScram` connects to a separate authenticated listener; optional unauthenticated listeners retain their own bootstrap fields. Kafka clients use `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-512`, their username/password, and the same local CA. Kafka ACL enforcement is not implemented.

Associate `AmazonMSK_` Secrets Manager secrets encrypted with a customer-managed symmetric KMS key through `BatchAssociateScramSecret` or Terraform's `aws_msk_scram_secret_association`. Secrets must belong to the cluster's account and region and contain a JSON username/password. Association and rotation require the `secretsmanager` and `kms` features. The monitor checks `AWSCURRENT` every second; pending versions do not change credentials. Invalid or unreadable rotations retain the last working credentials. Deleting a secret revokes its native user while retaining its association; restoring the secret reapplies it. Disassociation removes credentials. Interrupted association, username changes and disassociation resume from persisted intent. Associations store version identifiers and usernames, without another plaintext password copy. Native credential verifiers persist across restart, including when the secret modules are omitted. Multiple secrets sharing a username use the last applied credentials; removing one triggers surviving associations to reapply. Existing authenticated Kafka connections are not forcibly disconnected by credential changes.

The SCRAM Terraform fixture in `tests/terraform/msk-scram` covers encrypted secret creation, association import, actual authenticated Kafka traffic, username/password rotation, restart, zero-change plans and destruction. MSK's automatic secret resource-policy installation and complete service quotas are not emulated.

Other Floci services, including ECS, ELB, and CloudWatch Metrics, remain unimplemented.

## Select services or embed a module

Cargo features select the services included in the build: `s3`, `sqs`, `ec2`, `msk`, `sts`, `kms`, `secretsmanager`, `iam`, `ssm`, `sns`, `dynamodb`, `lambda`, `logs`, and `rds`. The default build includes them all. `msk` also enables `ec2` because clusters validate their VPC subnets and security groups. `cli` includes the executable and command-line parser.

Run only S3:

```sh
cargo run --no-default-features --features cli,s3 -- \
  --bind 127.0.0.1:4566 --data data/s3.sqlite
```

This build creates only S3 tables, starts no VM or broker managers, and has no QEMU or Redpanda command-line settings. `/health` lists only enabled services. Selecting services never deletes another service's existing data from a shared database.

Embed S3 in another Rust program:

```toml
[dependencies]
aws-mock = { git = "https://github.com/kamilio/aws-emulated", default-features = false, features = ["s3"] }
```

```rust
let listener = tokio::net::TcpListener::bind("127.0.0.1:4566").await?;
let router = aws_mock::s3::router("data/s3.sqlite", "http://127.0.0.1:4566")?;
axum::serve(listener, router).await?;
```

The caller supplies Axum and Tokio. A complete executable example is in [examples/s3.rs](examples/s3.rs); run it with `cargo run --no-default-features --features s3 --example s3`. The S3 library build excludes Kafka protocol, VM support, Redpanda's HTTP client, and CLI dependencies. KMS also has an embedded router: select `features = ["kms"]` and call `aws_mock::kms::router("data/kms.sqlite")`. Its endpoint is independent of S3. Secrets Manager similarly exposes `aws_mock::secretsmanager::router("data/secrets.sqlite")` with only `features = ["secretsmanager"]`. Parameter Store exposes `aws_mock::ssm::router("data/parameters.sqlite")` with `features = ["ssm"]`. DynamoDB exposes `aws_mock::dynamodb::router("data/dynamodb.sqlite")` with `features = ["dynamodb"]`. CloudWatch Logs exposes `aws_mock::logs::router("data/logs.sqlite")` with `features = ["logs"]`. RDS configuration resources expose `aws_mock::rds::router("data/rds.sqlite")` with `features = ["rds"]`. Other services currently support selection in the standalone build; their embedded router APIs are still to come.

## RDS / PostgreSQL

Select `cli,rds` for RDS alone, or `cli,rds,ec2` to create the VPC subnets used by subnet groups. A subnet group requires existing subnets in this account and region, in one VPC and at least two availability zones. RDS-only builds can read a network catalog created by a previous EC2-enabled build. Group state, tags and parameter overrides survive restarts. Terraform tests exercise create, update, import, parameter removal/reset, zero-change refresh and destroy with AWS provider 6.70.0.

The `postgres16` family supports `max_connections`, `shared_buffers`, `work_mem`, `maintenance_work_mem`, `statement_timeout`, `idle_in_transaction_session_timeout`, `log_min_duration_statement`, `log_statement`, and `rds.force_ssl`. Parameter edits validate the entire batch before persisting it; static settings require `pending-reboot`. The default group is immutable. The local `shared_buffers` default is 2048 PostgreSQL blocks (16 MiB), not AWS's instance-size formula. Unknown families and parameters fail explicitly. Unsupported features include other engines, cluster parameter groups and IAM enforcement. Attached parameter groups support immediate dynamic changes, deferred changes and reset. The group update and each attached instance's desired values commit together. Dynamic changes reload PostgreSQL without replacing the postmaster or disconnecting existing SQL sessions; application session overrides keep PostgreSQL's normal semantics. Static settings and dynamic changes marked `pending-reboot` remain pending until `RebootDBInstance` or stop/start. An emulator restart preserves the effective values and pending changes instead of implicitly applying a deferred API update. Changes affect every instance attached to the group, within its account and region. Resetting a deferred setting to the current effective value cancels the pending change.

Configuration writes use atomic file replacement. Reload errors leave the desired values persisted and the instance's parameter status `failed-to-apply`; other attached instances still receive the change. Retrying the update or restarting the emulator after correcting the failure applies the saved values. Stopped instances receive their changes on start. Attached parameter groups cannot be deleted. Attached subnet groups cannot yet be modified or deleted. The configuration-only embedded router rejects updates to attached parameter groups; use the runtime-aware `rds::dispatch` for those updates.

The standalone server runs actual native PostgreSQL 16 processes on Linux; integration tests use PostgreSQL 16.15. Install PostgreSQL and OpenSSL with your package manager, or use the local Ubuntu 24.04 amd64 installer:

```sh
python3 scripts/install-postgres.py
cargo run -- --postgres-bin "$PWD/.tools/postgres/bin"
```

`--postgres-bin` / `AWS_MOCK_POSTGRES_BIN` selects the directory containing `postgres`, `initdb`, and `psql`; by default those executables are found on `PATH`. PostgreSQL runs as the emulator's operating-system user, not root. Each instance gets a private directory next to the state database (`state.sqlite` → `state.rds/<uuid>/pgdata`). SQL storage survives both API stop/start and emulator restart. Graceful shutdown stops owned databases, and on Linux a parent-death signal stops them after an emulator crash. Startup restores running instances before the API listens. Failed creations remain visible for deletion; missing saved data is never silently reinitialized.

The endpoint uses the configured API hostname and a separately allocated PostgreSQL port; an explicit `Port` reserves that requested local port. Ports remain stable across restarts, and conflicts fail rather than selecting another port. Expose these ports as well as the AWS API port when running inside containers. Instance class, allocated storage, public accessibility, maintenance windows and automatic minor upgrades are control-plane metadata, not resource limits, routing or scheduled maintenance. Without an explicit subnet group, an instance uses the local listener directly. With a group, its subnets and security groups are validated against EC2; deleting a referenced EC2 resource fails. VPC routing and security-group rules do not govern SQL traffic.

Connections use PostgreSQL's SCRAM authentication and require TLS by default (`rds.force_ssl=1`). The instance master has LOGIN, CREATEDB and CREATEROLE, but is not a PostgreSQL superuser and cannot read host files through SQL. Bootstrap credentials pass through a private temporary SQL file and stdin; after successful initialization only PostgreSQL's password verifier remains. `ModifyDBInstance` rotates passwords and changes deletion protection and supported metadata immediately; deferred modifications, renames, group reassignment and port changes are unsupported. Automated backups require `BackupRetentionPeriod=0`, and deletion requires `SkipFinalSnapshot=true`. This implementation does not provide snapshots, replicas, storage encryption, managed secrets or IAM database login.

Trust the persistent local CA at `state.rds/ca.crt`, for example `PGSSLROOTCERT=/absolute/path/state.rds/ca.crt PGSSLMODE=verify-full`. Server certificates cover the advertised hostname/IP and localhost; the local CA is not an AWS CA. The CA lasts ten years and server certificates 825 days; automatic certificate rotation is not implemented. An incomplete CA/key pair fails visibly instead of silently replacing client trust. The embedded `rds::router` currently serves configuration resources; applications can construct `rds::Databases` and call the async `rds::dispatch` for instance operations, with `recover` and `stop_all` at application startup/shutdown.

## CloudWatch Logs

Use `--no-default-features --features cli,logs` for a Logs-only server, or embed its router with the `logs` library feature. JSON requests using the SDK's `Logs_20140328` target prefix and Floci's documented `Logs` prefix share the same API. Log groups, streams, tags and events persist per account and region. Terraform's log-group and log-stream lifecycle covers default/explicit tags, retention updates, deletion protection, restart, zero-change plans and destroy.

`PutLogEvents` ignores sequence tokens, supports concurrent batches, enforces chronological order, the 10,000-event and 1 MiB UTF-8-plus-overhead batch limits, and a 24-hour span for events inside the 14-day/two-hour ingestion window, including retention-expired events. It reports old, retention-expired and future event indexes while storing valid events. Invalid batches make no partial writes. Retention removes expired events on Logs requests; unlike AWS's delayed storage cleanup, local deletion is immediate. Log group deletion cascades to its streams and events unless deletion protection is enabled.

`GetLogEvents` supports time ranges, forward/backward tokens and polling an initially empty stream. `FilterLogEvents` supports time ranges, stream names/prefixes and unstructured filter patterns: case-sensitive terms, quoted phrases, exclusions (`ERROR -timeout`), alternatives (`?ERROR ?WARN`), and standalone `%regex%` patterns. Required or excluded terms override optional terms, matching the recorded AWS behavior. The regex subset rejects unsupported characters, parentheses and non-ASCII pattern literals. `TestMetricFilter` validates these patterns against up to 50 sample messages. JSON filters support scalar comparisons, `IS NULL`/`IS TRUE`/`IS FALSE`, `NOT EXISTS`, `&&`/`||`, parentheses, quoted property names, array indexes and object/array wildcards, for example `{ $.level = "ERROR" && $.latency >= 10 }`. Wildcards are limited to one per selector and three per pattern; structured patterns allow two regex expressions. Local parenthesized conditions are limited to 32 nested levels. Space-delimited filters support named/unnamed fields, field conditions and one `...` wildcard. Quoted or bracketed text forms one field; without `...`, the final field captures the remaining text. `TestMetricFilter` returns the extracted named and positional values. `FilterLogEvents` includes events at its end time; `GetLogEvents` excludes them. Pages are bounded by event count and 1 MiB, and tokens remain scoped to the request/account/region and resource generation across restarts, expiring after 24 hours. Filter scans also have a 10,000-event/1-MiB bound; an empty page with a `nextToken` still has more events to scan. Descending filtering requires a start time on or after January 1, 2024. Logs Insights, subscriptions, metric filter resources, KMS encryption, non-standard classes, linked accounts, data protection and authorization are not implemented; requested unsupported operations fail explicitly. With both `lambda` and `logs`, runtime output and platform records are delivered into persistent log groups and streams. Filter matching and field extraction are checked against 148 synthetic AWS response cases recorded by Floci, plus local restart and pagination tests. This is recorded-reference validation, not a new live AWS run.

## Lambda

Select `cli,lambda` for a standalone Lambda server. Deployments, configuration, tags and immutable versions persist in SQLite. Create/update operations validate ZIPs before changing state; archives cannot escape their destination or contain links. Terraform's Lambda function create, refresh, update, publish and destroy lifecycle is exercised with the real AWS provider. With `lambda,s3`, `S3Bucket`/`S3Key` and optional `S3ObjectVersion` deploy a snapshot from a bucket in the same local account and region. Later overwrites, deletion or source-key disablement do not change the deployed function. SSE-KMS sources require `kms`; source read/decryption and ZIP validation finish before the function changes. Direct ZIP uploads have a 50 MiB limit; S3 packages use the S3 service's 128 MiB object limit. Both enforce 250 MiB expanded contents. Lambda's separate `SourceKMSKeyArn` deployment-storage encryption remains unsupported. The S3 Terraform fixture covers encrypted versioned objects, function updates, published snapshots, restart, zero-change plans and destroy.

Aliases have persistent revisions, descriptions and weighted routing between two published versions. Reads preserve the requested alias ARN while returning the primary version; invocation reports the version that actually ran and keeps the alias ARN in the handler context. Aliases and direct version calls share warm containers. Names, full ARNs and partial account/function ARNs resolve consistently. Versions referenced by aliases cannot be deleted. Terraform alias creation, weighted updates and refresh are exercised with actual synchronous calls, async destinations and SQS triggers.

`AddPermission`, `GetPolicy` and `RemovePermission` persist separate resource policies for unqualified functions, published versions and aliases. Grants retain source ARN/account, organization, Alexa token and Function URL conditions. Policy revisions support atomic conditional writes, and the 20 KiB policy quota is enforced. Publishing a version does not copy a policy; alias retargeting preserves its grants, while deleting a function/version/alias removes its policy. Function URLs evaluate these grants together with caller policies; ordinary SDK invocation and other Lambda control APIs do not yet enforce IAM authorization.

`aws_lambda_function_url` supports public (`AuthType=NONE`) and signed private (`AuthType=AWS_IAM`), buffered HTTP invocation of unqualified functions and aliases, including weighted aliases. Each URL gets its own HTTP port on the API's bind address and uses the configured endpoint hostname. Make these ports reachable from callers when using containers or a remote host. URLs and ports persist across restarts; an occupied saved port fails startup instead of silently changing the address. Deleting a URL or its target makes its existing listener return 403 until shutdown; only active URLs are restored afterward.

Public calls require both `lambda:InvokeFunctionUrl` and `lambda:InvokeFunction` resource grants for the URL's function or alias. URL auth-type and invocation conditions are enforced; grants restricted to an account, source or organization do not authorize anonymous callers. Requests use payload format 2.0 with query parameters, cookies, text/binary bodies and the same request ID in HTTP, event and runtime context. Proxy responses support status, headers, cookies and binary bodies. CORS preflight does not start a runtime; ordinary responses, including invocation errors, receive matching CORS headers. The Terraform URL fixture exercises real HTTP invocation, alias updates, CORS changes, restart, stable URLs, zero-change plans and destroy. TLS and response streaming remain unsupported; streaming configurations fail explicitly.

Function URLs verify presented SigV4 header signatures and presigned query signatures for the target region and `lambda` service. Locally issued IAM keys and STS sessions use their actual secrets, status, token and expiry; `test` and twelve-digit account keys use the local secret `test`. Unknown keys, tampering, mismatched body hashes and expired signatures fail with 403. Header signatures allow five minutes of clock skew; presigned URLs accept 1–604800 seconds and remain limited by session expiry. Unsigned/streaming payload markers are rejected. Ordinary application Bearer headers still reach the handler. Signed callers use identity and resource policies: same-account calls need either grant, and cross-account calls need both, for each of the two invocation actions. The local account root credential has implicit identity permissions. Private URL events include the verified caller in `requestContext.authorizer.iam`; public URL events omit it. Other service endpoints still use their existing credential resolution without signature verification.

URL authorization resolves identity policies by stable IAM user/role IDs and reads user/group/role inline policies, attached customer and bundled AWS-managed policies, the selected managed-policy version, and permission boundaries on every call. Renaming a user preserves its applicable policies; replacing a role does not transfer the replacement’s identity policies to old sessions. Explicit denies override grants. Direct same-account user/session grants bypass implicit boundary denies; role-ARN grants retain the boundary. Wildcards, `NotAction`/`NotResource`, single-value string/ARN/Boolean/null/numeric/date/IP conditions and context-variable substitution are supported, including URL conditions, principal/resource tags, region and source IP. Unsupported condition operators or context keys fail explicitly rather than silently ignoring a relevant policy. Organizations/SCPs, session policies, multivalue condition operators and complete IAM policy-language coverage are still absent. Policies and previously issued credentials remain usable in a Lambda-only build; IAM and STS are needed to create or update them through their APIs.

Federated STS sessions currently have no session-policy permissions because `GetFederationToken` does not accept session policies yet. A direct same-account function grant can authorize them; explicit denies on the issuing user still apply. New federation sessions retain their issuer for this evaluation; older sessions without issuer metadata fail URL authorization explicitly. The private-URL Terraform fixture provisions a function alias, IAM user/access key and scoped identity policy, exercises live authorization changes and restart without drift, then destroys the stack.

Account-ID principals are normalized to their root ARN, matching Floci and Amazon's emulator. AWS provider 6.70.0 [reads that ARN directly into `principal`](https://github.com/hashicorp/terraform-provider-aws/blob/v6.70.0/internal/service/lambda/permission.go#L241) and does not suppress the difference from an account ID, causing repeated replacement plans. Use an explicit root ARN such as `arn:aws:iam::123456789012:root` in `aws_lambda_permission`. The permission Terraform fixture exercises account, organization, version-specific service and alias/Function URL grants, updates, restart, zero-change plans and destroy.

Synchronous invocation launches the matching official `public.ecr.aws/lambda/python` or `public.ecr.aws/lambda/nodejs` image through Docker. Docker is required only when invoking a function. The daemon is selected using the normal Docker CLI environment/context (`DOCKER_HOST` works); `--docker` / `AWS_MOCK_DOCKER` selects the executable. Missing images are pulled by Docker on first invocation. Pull them in advance to avoid client timeouts during downloads. Runtime images carry their own licenses.

```sh
docker pull public.ecr.aws/lambda/python:3.11
cargo run --no-default-features --features cli,lambda -- \
  --bind 127.0.0.1:4566 --data data/lambda.sqlite
```

Containers use the Linux Docker daemon's host network and run as UID/GID 1000 with root-owned deployment files, a 512 MiB temporary filesystem and the configured memory limit. Temporary files currently use RAM and count against that memory limit, unlike AWS's disk-backed ephemeral storage. The Rust server implements the Lambda Runtime API directly: handlers receive real request context, and exceptions are distinguished from successful JSON containing error-shaped fields. `LogType=Tail` returns up to 4 KiB of runtime output plus START/END/REPORT records. Reports measure local execution/init duration and, when available, the container’s peak memory usage; they are not AWS billing estimates. Docker logs rotate at 1 MiB with two files.

Python 3.11 and Node 18 are exercised with official images. Python 3.12–3.14 and Node 20/22/24 select their respective official images but have not yet been exercised here; their Amazon Linux 2023 base requires a newer virtual CPU than the available test Docker VM. Only x86_64 ZIP runtimes are accepted. Other runtime languages, ARM, custom ephemeral storage, layers, VPC/filesystem attachment, active tracing, SnapStart and deployment encryption are unsupported.

By default the runtime connects to `127.0.0.1`, which works with a local Linux Docker daemon. For a daemon in a VM or another machine, set `--lambda-runtime-host` / `AWS_MOCK_LAMBDA_RUNTIME_HOST` to an address of the emulator reachable from that daemon's host network, and bind the emulator accordingly. Each runtime listens on a separate dynamic TCP port using the emulator's bind IP. Docker copy transfers deployment contents without host bind mounts. Deadlines and log cursors use the container's clock, while timeout duration is enforced by Rust.

With `lambda,logs`, output is collected every 500 ms and at invocation completion, configuration updates, deletion and shutdown. Delivery checkpoints and events commit together; startup recovers retained output from orphaned containers without requiring another invocation. Container removal follows the final successful flush. Unfinished lines are checkpointed; lines exceeding 256 KiB are split at UTF-8 boundaries. Output exceeding Docker’s retained two-file buffer before collection or during an emulator outage can be lost. Log groups survive function deletion and obey their configured retention policy. Execution-role permissions are not enforced for local log delivery.

`LoggingConfig` supports Text/JSON, custom log groups and JSON application/system levels. The official runtime handles application formatting/filtering (verified with Python’s `logging` module); arbitrary stdout/`print` output is forwarded unchanged. System level WARN suppresses normal platform records. Default streams are `YYYY/MM/DD/[version]<execution-id>`; custom groups also include the function name. Settings belong to each immutable published version. A supplied logging configuration replaces the previous configuration, with omitted fields reset to defaults. Lambda-only builds retain configuration and log tails without creating CloudWatch resources; Logs-only and S3-only builds remain independent.

Function SDKs receive local account credentials, region and `AWS_ENDPOINT_URL` pointing at this emulator. Loopback endpoints are translated to the configured runtime host; an explicit `AWS_ENDPOINT_URL` function environment value overrides the default. IAM role permission enforcement is not implemented. Host networking does not reproduce Lambda VPC isolation.

Each function version keeps one warm container and serializes invocations; separate functions and versions can run concurrently. Updates replace the warm `$LATEST` runtime. Delete and graceful shutdown remove owned containers. After a crash, the first invocation removes containers labeled for that database before starting new ones; crash-time container termination is not immediate. Runtime initialization failures, handler exceptions, process exits, memory exhaustion and timeout failures are returned as invocation errors. There are no aliases, reserved/provisioned concurrency, function URLs or resource policies yet.

`InvocationType=Event` commits a payload of up to 1 MiB before returning `202`. Background workers run at most eight async events concurrently, with one active event per function version. Handler failures retry after one minute and then two minutes by default. `Put/Update/Get/List/DeleteFunctionEventInvokeConfig` persist configurable zero-to-two retries and a 60-second-to-six-hour maximum event age. Runtime infrastructure failures retry with backoff until the age limit and do not consume the handler-error retry allowance. Restart releases interrupted claims; execution is at least once, so functions must tolerate duplicate events after a crash.

Async alias invocations select their numeric version when accepted and keep that selection through retries and restarts. Alias-specific retry/destination settings remain separate from version settings; API responses return only explicitly configured retry/age limits, while delivery applies AWS defaults for omitted limits. Completed events persist the executed version before destination delivery, so a later alias update cannot relabel an old result.

With `lambda,sqs`, standard queues in the same account and region can be `OnSuccess` and `OnFailure` destinations. Records contain the original event, final response, condition and attempt count. The runtime result is persisted before destination delivery, and SQS insertion and event acknowledgement commit atomically. An expired event goes to its failure destination without starting a runtime. Missing/oversized destination deliveries are logged and discarded; CloudWatch delivery-failure metrics are not implemented. SNS, S3, EventBridge and Lambda destinations, legacy dead-letter configuration and IAM enforcement remain unsupported. The `aws_lambda_function_event_invoke_config` Terraform lifecycle is exercised, including restart and updates without drift.

SQS event-source mappings are available with `lambda,sqs`. Terraform can create, read, tag, enable/disable, retarget and delete mappings, including targets pinned to published function versions or following an alias. Weighted aliases route SQS invocations too. Function and alias deletion preserve mappings; use `DeleteEventSourceMapping` to remove them. A missing target leaves messages queued until it is restored or the mapping is retargeted. Existing databases migrate their async settings, queued events and buffered mapping receipts transactionally. Standard queues support batches of 1–10,000 records with a 0–300 second batching window; batches above ten require a nonzero window. FIFO queues support up to ten records without a batching window. Every invocation stays within the 6 MiB synchronous payload limit; messages that do not fit remain queued without consuming a receive attempt.

Buffered receipts, metadata and window start times persist across restarts. Message bodies stay in SQS storage, preserving queue encryption; they are decrypted when preparing an invocation. The poller sends the AWS SQS event envelope, including system attributes and binary message attributes. Successful receipts are deleted. Handler errors and invalid partial-batch responses retry the entire batch; `ReportBatchItemFailures` retries only identified failed records. Retries use the queue's visibility timeout and redrive policy, including encrypted messages and FIFO ordering. While buffering or executing, leases protect records from other consumers; heartbeats extend protection during slow cold starts. Disabling or deleting an idle mapping releases its buffered receipts. In-flight invocations can finish, and processing remains at least once.

The source poller runs at most eight mapping jobs concurrently, with one active batch per mapping; function versions still serialize execution. Source queues must be in the function account and region, and their visibility timeout must be at least the configured function timeout when creating/updating the mapping. Event filters, cross-account sources, concurrency scaling, provisioned pollers, event-source metrics, Kafka/stream/document sources and IAM enforcement are not implemented; unsupported settings fail explicitly.

## DynamoDB

Select `dynamodb` for persistent tables and typed items, or `cli,dynamodb` for a standalone DynamoDB server. It creates only its own tables and requires no other service. The embedded Axum router also works without the CLI.

Tables support string, number and binary hash/range keys, provisioned/on-demand billing settings, table classes, deletion protection, tags and listing. Item operations preserve nested maps/lists, binary values and sets. Numbers use exact decimal arithmetic with DynamoDB's 38-digit precision and magnitude bounds; numerically equivalent key strings identify the same item. Writes validate the 400 KiB item limit using decoded binary bytes. Single operations and batches commit atomically in SQLite, so failed validation or conditional writes do not leave partial changes.

`UpdateItem` accepts legacy `AttributeUpdates`, nested map/list `SET` and `REMOVE`, and top-level numeric/set `ADD` and set `DELETE` expressions. `SET` supports attribute copies, exact addition/subtraction, `if_not_exists` and `list_append`; all operands and list destinations resolve against the original item before any update is applied. Out-of-range list writes append in index order; nested parent containers must already exist, and overlapping destinations fail atomically. Numeric increments, list appends and set operations work atomically under concurrent writers.

Conditions and filters support comparisons, `BETWEEN`, `IN`, boolean operators, nested document/list paths, existence/type checks, `begins_with`, `contains`, and `size`. Projections select nested map fields and list elements across item, batch, query and scan reads, including names escaped through aliases. Partial update return values use the same path selection and preserve map/list shapes.

Legacy `Expected`, `QueryFilter`, `ScanFilter`, `ConditionalOperator` and `AttributesToGet` support older SDKs and ORMs. Comparisons preserve DynamoDB's missing-attribute behavior, exact numeric equality, literal attribute names and binary substring matching. Legacy `IN` accepts more than 100 operands; expression `IN` retains its 100-operand limit. Incompatible legacy/expression combinations fail without changing data; legacy `KeyConditions` can still accompany modern filters and projections.

Queries enforce partition-key equality and optional sort-key comparisons, and return numeric/string/binary keys in the correct order, including descending pages. Both expression and legacy key conditions work. Queries and scans paginate at the requested item limit or 1 MiB of evaluated item data, before filtering and projection; an empty filtered page can still have a continuation key. Unsupported expression forms fail explicitly. Capacity, billing and warm-throughput fields describe configuration and readiness; they do not throttle local traffic.

Global and local secondary indexes support sparse membership, ALL/KEYS_ONLY/INCLUDE projections, index queries/scans, GSI creation/capacity changes/deletion, and stable pagination when multiple items share an index key. GSI reads enforce projected-attribute and consistency restrictions; LSI reads can fetch table attributes. Index keys are validated atomically with item writes. Index results are derived from persisted items and changes become visible immediately; asynchronous backfill and eventual consistency are not emulated.

`TransactWriteItems` atomically combines up to 100 distinct-item puts, updates, deletes and condition checks across local tables. Failures roll back every write and report cancellation reasons in request order. `ReturnValuesOnConditionCheckFailure=ALL_OLD` returns the original typed item for failed conditions, including ordinary put/update/delete calls. `TransactGetItems` reads a consistent snapshot, preserves request order and supports nested projections. Requests enforce the 4 MiB write-payload or full-read-item limit, including decoded binary bytes.

Transaction retry tokens are scoped to account and region, persisted with the writes, and valid for ten minutes without extending on retries. Identical retries survive process crashes; different parameters return `IdempotentParameterMismatchException`. Table names/ARNs, equivalent decimal values, reordered sets and omitted/default reporting options normalize to the same request. The cache stores a SHA-256 fingerprint and response metadata, not another copy of the submitted items. Transaction reads and writes report base-table capacity, and retries report reads; secondary-index capacity accounting remains incomplete. Local-index item-collection metrics estimate stored table/index bytes. Local transactions serialize through SQLite; AWS throttling and distributed transaction-conflict timing are not emulated.

Streams, TTL expiration, backups/PITR, replication, encryption and IAM/resource-policy enforcement remain unimplemented. Batch-get response-size limits and complete consumed-capacity reporting also remain incomplete. Items are stored unencrypted in the local database.

The Terraform fixture exercises table/item creation with and without GSI/LSI indexes, indexed reads, billing/tag/item updates, crash recovery, zero-change plans and destroy. Existing S3 backend configurations using `dynamodb_table` pass real state writes, checksum records, lock-conflict detection, restart recovery and destroy, with both plaintext and KMS-encrypted state objects. SDK checks cover exact numeric keys, byte limits, concurrent lock acquisition and counters, batch rollback, scan pagination, account/region isolation and persistent data. Floci's 21 applicable DynamoDB tests and 134 legacy-condition tests pass; enabling PITR remains outside this coverage. The legacy suite includes upstream response observations recorded against AWS; these checks did not contact real AWS. Additional query tests cover exact numeric ordering, binary keys, empty filtered pages, deleted cursor items, malformed conditions and concurrent conditional version updates.

## SQS encryption

New queues encrypt message bodies by default using persistent, per-queue AES-256-GCM keys. This works with the `sqs` feature alone. Set `SqsManagedSseEnabled=false` to store new messages unencrypted. Existing plaintext messages remain readable when upgrading an older database.

With both `sqs` and `kms`, `KmsMasterKeyId` selects a local KMS key or alias. `alias/aws/sqs` creates a persistent AWS-managed local key on first use. Changing an alias or a queue's encryption mode affects new messages; each stored message retains its original key and authenticated queue/message identifiers. Receives fail without changing receipts or receive counts if a required key is unavailable or ciphertext authentication fails. Dead-letter moves preserve the original encryption, including after the source queue is deleted. SNS delivery uses these same queue encryption settings and retries failed encrypted writes.

A build without `kms` preserves KMS-encrypted messages but rejects their payload reads and new KMS-encrypted writes. It can still process SQS-managed and plaintext messages. `KmsDataKeyReusePeriodSeconds` is validated and retained as configuration; the local implementation checks KMS key state on every operation and does not emulate AWS data-key caching. Message attributes, queue metadata and local key material remain in the same database. This supports application encryption behavior; it does not protect data from someone who can read the database.

The SQS Terraform fixture covers managed encryption and custom/default KMS keys, actual message traffic, a crash followed by a zero-change plan, visibility/reuse-period updates, switching from KMS to managed encryption, and destroy. SDK regressions cover plaintext database migration, alias changes, ciphertext tampering, failed-receive rollback, source-queue deletion after dead-letter delivery, SNS retries, and exact message/batch byte limits including attributes. A full → SQS-only → full check preserves encrypted payloads while KMS is unavailable. The SQS-only build passes the queue SDK, Query/XML, and managed-encryption regressions.

## SNS messaging

Enable `sns` for the topic/subscription API and `sqs` for local queue delivery. SNS is independently selectable: `--no-default-features --features cli,sns` creates no SQS tables or VM/broker managers. It retains pending queue deliveries until a build with both services opens the same database. The default build includes both.

Standard and FIFO topics persist their attributes, tags, policies and subscriptions. SQS subscriptions support raw messages or JSON notification envelopes, message attributes, attribute/body filtering, and dead-letter queue settings. Filters include exact matches, prefixes/suffixes, case-insensitive strings, numeric comparisons, CIDR ranges, existence checks, exclusions, nested body fields and `$or`. Unsupported operators fail when setting the filter. Topic/queue policies and permissions round-trip as configuration; they do not enforce authorization.

Publishing records queue deliveries durably before replying. A local worker inserts each message through the same SQS implementation used by direct SDK calls and acknowledges it in the same SQLite transaction. Failed deliveries retry with exponential delays from one second to one minute. After five failed attempts, a configured subscription dead-letter queue receives the message; if that queue is unavailable, the pending delivery remains. Without a dead-letter queue, retries continue until delivery succeeds or the subscription/topic is deleted. This local retry schedule differs from AWS. Topic/subscription deletion removes its pending deliveries.

FIFO topics support explicit/content-based deduplication, topic/group scopes, sequence numbers, and ordering within a subscription's message group. Publisher group and deduplication IDs pass through to FIFO queues. Configure a queue's deduplication scope to match the intended topic behavior; the queue still applies its own deduplication rules. Deduplication records and pending deliveries survive restarts. Batch publishes report individual entry failures.

Only SQS subscriptions currently deliver messages. HTTP/email/SMS/mobile/Lambda/Firehose endpoints, signed notification envelopes, topic encryption, archives/replay and delivery feedback logs remain unsupported. Terraform's zero-valued feedback settings are accepted as disabled configuration. SNS-only builds preserve subscriptions and pending deliveries without executing them.

Floci's 10 SNS and 17 SQS SDK tests pass. Additional tests exercise raw/enveloped fan-out, binary attributes, filter rejection, FIFO ordering and identifiers, batches, cross-account queue delivery, restart recovery and subscription dead letters. The Terraform fixture passed apply, actual queue delivery, zero-change refresh after restart, topic/tag/filter updates and destroy. Independent SNS/SQS builds are checked, including restoring pending delivery after switching from SNS-only to the combined build. The SQS-only build also passes its SDK, Query/XML and receipt-persistence regressions.

## S3 coverage

S3 object data and version history persist transactionally in SQLite. Conditional writes are atomic, including `If-None-Match: *` used by Terraform S3 state locks. Path-style endpoints work with the SDK and Terraform; virtual-host requests require DNS resolving the bucket-prefixed hostname to this server. Presigned URL requests route locally, but signatures and expiry are not authenticated.

Bucket policy, public-access-block, ownership, and AES256 encryption settings are stored as API configuration. They do not enforce access policy or encrypt the local SQLite file. With both `s3` and `kms` enabled, SSE-KMS encrypts object bodies and multipart parts with local KMS key material, authenticates the S3 ARN context, and checks key state on writes and reads. Explicit keys and bucket-default keys work; copies use the destination encryption settings. AWS-managed keys, additional encryption contexts, and customer-provided encryption remain unsupported. A build without `kms` can still read unencrypted objects and encrypted-object metadata, but rejects encrypted payload reads and writes without altering their stored data. Object writes are currently buffered and limited to 128 MiB per request and completed object. Multipart upload creation, part writes/listing, completion, abort, and crash recovery are supported, including composite and full-object checksums. AWS chunked bodies are decoded and checksum trailers validated before storing object bytes; other content encodings are preserved. Multipart copies support source versions, byte ranges, ownership checks, source conditions, and destination encryption. `GetObject` and `HeadObject` accept `PartNumber`, including stored versions and encrypted multipart objects after restart.

The S3 SDK tests cover version suspension, delete markers, simultaneous lock acquisition, checksums, ranges, unusual key names, presigned URLs, and crash recovery. Floci's 29 S3 tests pass, including a 25 MiB upload and six multipart checksum tests. Additional tests check invalid multipart completion, abort, part pagination, metadata, and completing an upload after an emulator crash. Chunked-upload tests use botocore’s actual encoder and verify that malformed lengths, framing, and checksums leave an existing object unchanged.

## KMS coverage

KMS symmetric operations use AES-256-GCM with operating-system randomness. Encryption contexts are authenticated, key IDs can be resolved through aliases or ARNs, and disabled or pending-deletion keys cannot encrypt or decrypt. Key material, aliases, configuration, and ciphertext recovery persist across emulator restarts. Key material is stored in the local SQLite database; this is not a hardware-backed key store. Ciphertext is a local opaque format and cannot be exchanged with real AWS KMS.

Key policies and rotation settings round-trip through the API but do not enforce authorization or rotate material automatically. Scheduled deletion uses the requested 7–30 day waiting period; expired keys are removed during KMS requests. S3, SQS, SSM and Secrets Manager optionally use these local keys for payload encryption; encrypted EBS remains unsupported. S3 bucket-key settings select the authenticated bucket or object ARN but do not emulate AWS's data-key cache or billing. Object bodies are encrypted, but key material and metadata remain in the same local database; this does not protect against someone who can read the database.

The KMS fixture covers Terraform apply, zero-change refresh before and after switching to the KMS-only build, description updates, and destroy (which schedules deletion). The SDK tests cover tampered ciphertext, encryption-context mismatches, key states, data keys, re-encryption, account/region isolation and crash recovery. Floci's 16 non-signing KMS tests passed against both the standalone server and an external Rust application embedding the KMS router; its 23 signing tests remain outside current coverage.

## Secrets Manager coverage

Use `--no-default-features --features cli,secretsmanager` to run only Secrets Manager, or select the `secretsmanager` library feature and embed its router. It requires neither the KMS module nor any VM or Kafka runtime.

String and binary secret values, immutable versions, `AWSCURRENT`/`AWSPREVIOUS`/custom stages, metadata, tags, and resource policies persist in SQLite. Version tokens make retries idempotent; reusing a token with different content fails. Scheduled deletion blocks value reads and updates until restoration, and expired recovery windows are cleaned up during service requests. Account and region state are isolated.

Secret values without an explicit key are stored as plaintext in the local database. With `kms` enabled, `KmsKeyId` selects a local key that encrypts values and authenticates their secret ARN and version ID. Changing the key re-encrypts `AWSCURRENT`, `AWSPREVIOUS` and `AWSPENDING` versions atomically; deprecated versions keep their original keys. Removing the KMS feature preserves encrypted versions but makes their payloads unavailable until it is enabled again. As with S3, key material lives in the same local database. Resource policies round-trip but do not enforce authorization. AWS-managed keys, automatic rotation, replication, public-policy blocking and policy safety validation fail explicitly. Version garbage collection and partial-ARN lookup are not implemented.

The Terraform fixture exercises secret creation, policy attachment, version reads, value replacement, zero-change refresh before and after a crash, and destroy. SDK tests also check stage movement, binary values, idempotent retries, rejected-update rollback, recovery windows, filtering and isolation. Floci's 13 Secrets Manager tests pass against both the standalone service and an external Rust program embedding its router. The plain-secret SDK/Terraform checks also pass with only `cli,secretsmanager` enabled. Additional checks cover encrypted versions, key state and key changes, ciphertext-context mismatches, and KMS-backed Terraform secrets.

## SSM Parameter Store coverage

Use `--no-default-features --features cli,ssm` for an SSM-only server, or embed `aws_mock::ssm::router("data/parameters.sqlite")` with the `ssm` library feature. Plain parameters require no KMS, VM or broker runtime.

Standard `String` and `StringList` parameters persist within each account and region. Updates create numbered versions; labels select and move between versions, and reads accept version/label selectors and full parameter ARNs. History retains the latest 100 versions, refusing an update that would prune a labeled oldest version until its labels are moved or removed. Tags, descriptions, allowed patterns, recursive path reads, filters, and paginated results are supported. Failed writes leave the existing version intact. Allowed patterns use Rust regular expressions; unsupported syntax such as backreferences fails explicitly.

With both `ssm` and `kms`, `SecureString` uses a persistent local `alias/aws/ssm` key by default, or an explicitly supplied local KMS key. The default key reports `KeyManager = AWS`; callers cannot change its policy, tags, description or rotation settings, disable it, schedule deletion, or attach customer aliases. It is created once per account and region when first needed. Values are encrypted with the parameter ARN as authenticated context. Each version retains its resolved key so changing a parameter's key preserves older versions. Reads without `WithDecryption` return ciphertext; decrypting or writing requires a usable key. Switching to an SSM-only build preserves encrypted versions and permits ciphertext and metadata reads, but rejects their decryption and new encrypted writes. Key material remains in the same database, as with the other local KMS integrations.

Advanced tiers, parameter policies, sharing, public AMI parameters, Secrets Manager references, Run Command, Session Manager and IAM enforcement are not implemented. The default key’s policy and enabled rotation setting are metadata; policy evaluation and automatic key-material rotation are not implemented. The supported tier has a 4 KiB value limit and the `text` data type.

The Terraform fixture covers string/list parameters, tags, data sources, optional KMS-encrypted values, updates, zero-change refresh before and after a crash, and destroy. SDK tests cover historical selectors, label movement, version retention, concurrent writes, filtering, pagination binding, account/region isolation and encryption failures. Floci's 13 Parameter Store SDK tests pass against both the standalone service and an external Rust application embedding its router. The SSM-only build passes the plain SDK/Terraform checks, and a full → SSM-only → full check preserves encrypted versions without allowing encrypted writes while KMS is absent. Paginated reads decrypt only the requested page, so an inaccessible key on a later page does not block earlier results.

## IAM coverage

Use `--no-default-features --features cli,iam` for an IAM-only server. IAM state is global within each local account and AWS partition, while other services retain their regional behavior. It persists users, groups, role trust documents, instance profiles, inline policies, managed policy versions and attachments, permissions-boundary metadata, tags, and access keys. Dependencies prevent deleting attached policies, populated groups/profiles, or users with live access keys. User/group renames preserve memberships and issued-key identity.

The bundle includes 1,594 AWS-managed policies from the inspected Floci revision. Known ARNs resolve to their published default documents and version metadata; unknown policies fail, and AWS-managed policies cannot be modified. Only the bundled default versions are available for those policies. The policy data's sources and MIT license notices are in [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt). The catalog is excluded from builds without `iam`.

Policies, trust documents and permissions boundaries are stored. Lambda Function URLs evaluate caller policies and boundaries; IAM control APIs and other service endpoints do not yet enforce these policies. IAM access keys are local credentials, not AWS credentials. A selected service can use previously issued keys from the same database without including the IAM module. STS can issue sessions for these roles when its feature is enabled. EC2 instance-profile attachment remains unsupported.

The Terraform fixture creates users, groups, memberships, access keys, roles, inline and managed policies, policy attachments and instance profiles. It verifies AWS-managed policy data sources, policy-version updates, zero-change refresh after restart and destroy. Floci's 23 IAM tests pass; additional SDK tests cover dependency failures, versions, global/account/partition scope, renames, malformed requests, credential revocation and persistence. The IAM-only build passes its SDK and Terraform lifecycle checks. A separate S3-only check verifies issued keys and revocation records survive switching service builds.

## STS coverage

Use `--no-default-features --features cli,sts` for an STS-only server. Role assumption reads IAM roles already stored in the same database; enable `iam` as well to create or change those roles through the API. Session and federation tokens do not require IAM. Previously issued temporary credentials remain usable by selected services, including an S3-only build, without including either STS or IAM.

`AssumeRole` checks the role exists, matches the requested ARN, and permits the caller in its trust policy. Supported conditions include string/ARN comparisons and wildcards, `Bool`, `Null`, and `IfExists` for external IDs, session names, source identity, principal ARN/account/user ID, request tags, and assumed-role principal tags. Explicit trust denies take precedence. Unsupported evaluated conditions fail explicitly. Role sessions support source-identity preservation, case-insensitive session-tag overrides, transitive tags, configured maximum durations, and the one-hour chaining limit. Cross-account sessions select the role's account; role paths are omitted from the returned session ARN.

All three credential APIs persist `ASIA` keys, tokens, identity and expiration. Missing or incorrect tokens fail; expired sessions fail after restart as well. IAM user sessions preserve the user identity, while root sessions are capped at one hour. Federation credentials and session-token credentials without MFA cannot call IAM. Deleting a role prevents new assumptions while existing sessions can still read their caller identity until expiration.

This is not a complete IAM authorization system: identity policies, permissions boundaries, and resource policies are not enforced. MFA, inline/managed session policies, provided contexts, web identity and SAML fail explicitly. Session tags are metadata used for supported trust conditions; they do not enforce access to other services.

The Terraform fixture first applies `tests/terraform/sts/bootstrap` to create the target account's role, then applies `tests/terraform/sts` with an assumed-role provider to manage an SQS queue. This separate bootstrap ensures the role exists before Terraform configures that provider. The fixture passed apply, zero-change refresh before and after a crash, update and destroy. SDK checks cover token validation, expiration, account isolation, S3 presigned session URLs, chaining and trust-policy failures. A full → STS-only → S3-only test preserved roles, sessions and objects, including expiration checks after restart. Eight applicable Floci STS tests passed; its web-identity and authorization-message tests remain unsupported.

## EC2 workloads

Install QEMU and a checksum-pinned Debian 12 cloud image locally, without root or Docker (the installer currently supports Ubuntu 24.04 x86_64):

```sh
python3 scripts/install-ec2-runtime.py
cargo run --locked -- \
  --qemu "$PWD/.tools/qemu/run" \
  --qemu-img "$PWD/.tools/qemu/img" \
  --ec2-image "ami-00000000000000001=$PWD/.tools/images/debian-12-genericcloud-amd64.qcow2"
```

Repeat `--ec2-image AMI_ID=PATH` to map additional AMI IDs to appropriate local qcow2 cloud images. An unmapped AMI fails explicitly. These mappings do not download or reproduce the original AWS AMI. Keep backing image files at their original paths while instances or retained root volumes exist. QEMU is a separate runtime with its own [license](https://www.qemu.org/docs/master/about/license.html).

The current runtime supports `t2.micro`, `t2.small`, `t3.micro`, `t3.small`, and `t3.medium`, allocating their advertised CPU and memory sizes. It uses software emulation and does not require KVM. Cloud-init executes user data inside the guest. A persistent qcow2 overlay backs each gp2/gp3 root volume. Stop/start and emulator crash recovery keep that disk and the local access address. A root volume with `DeleteOnTermination=false` remains available until `DeleteVolume` removes it.

Public instances receive a loopback address. Explicit TCP ingress port ranges on their security groups are forwarded to the guest at launch; ranges larger than 128 ports are rejected. Returned private IPs are assigned to the guests, but each guest currently has its own userspace network: VPC routing, direct communication between guests, live security-group updates, UDP forwarding, and complete firewall enforcement are not implemented.

For guest applications to reach SQS and Kafka, bind the emulator to a host IPv4 address reachable from the guest, for example `--bind 192.168.1.20:4566`, and use `AWS_ENDPOINT_URL=http://192.168.1.20:4566` in both Terraform's local provider configuration and the guest application. Substitute your actual host address; keep it outside the guest subnet CIDR. The default advertised endpoint then uses that address. If using `--endpoint`, its hostname must resolve to this host from both environments, and the Kafka listener ports must also be reachable. Loopback endpoints work for host clients only. Binding a host interface exposes these unauthenticated local services on that interface.

Attaching IAM instance profiles to VMs, SSH key-pair injection, ARM images, multiple ENIs, additional EBS attachments, encrypted EBS, launch templates, spot instances, hibernation, and detailed monitoring remain unsupported. IMDS is disabled; an explicitly enabled metadata endpoint fails. Cloud-init vendor data adds blackhole routes for AWS metadata addresses. The guest network is not a security sandbox. CPU credit accounting and EBS performance limits are not emulated.

The instance Terraform fixture creates a Linux systemd service that answers HTTP on port 8080:

```sh
terraform -chdir=tests/terraform/instance init
terraform -chdir=tests/terraform/instance apply
terraform -chdir=tests/terraform/instance output public_ip
# GET http://<public_ip>:8080/ after the guest finishes booting.
terraform -chdir=tests/terraform/instance destroy
```

## Terraform verification

Fixtures pin Terraform 1.15.8 or newer and AWS provider 6.70.0. Use a separate local Terraform state and fake credentials. Point every provider/service used by a configuration at a local endpoint; configuring only some endpoints can leave other services pointing at AWS.

```sh
terraform -chdir=tests/terraform/core init
terraform -chdir=tests/terraform/core apply \
  -var=endpoint=http://127.0.0.1:4566
terraform -chdir=tests/terraform/core plan -detailed-exitcode \
  -var=endpoint=http://127.0.0.1:4566
terraform -chdir=tests/terraform/core destroy \
  -var=endpoint=http://127.0.0.1:4566
```

The combined fixture exercises VPCs, subnets, security-group rules, standard/dead-letter queues, and MSK configuration/cluster creation. Apply, zero-change refresh, refresh after server restart, and destroy have been exercised. Separate SQS and networking fixtures also exercise updates, including growing and shrinking an interface’s secondary IPv4 allocation, replacing route-table associations, and switching route targets. The instance fixture also passed apply, a real guest HTTP request, zero-change refresh before and after emulator restart, and destroy. The S3 fixture passed create, zero-change refresh after switching to the S3-only build, an object-content update, and destroy. A separate S3 backend test verifies Terraform state storage, lock conflicts, emulator crash recovery, and destroy without an AWS provider. The S3/KMS fixture also exercises bucket-default and explicit object encryption, updates, zero-change refresh after a crash, and destroy. The backend tests cover both unencrypted and KMS-encrypted state. Actual production Terraform has not been applied or verified.

AWS provider 6.70.0 [omits a false `bucket_key_enabled` value from object uploads](https://github.com/hashicorp/terraform-provider-aws/blob/v6.70.0/internal/service/s3/object.go#L508). With bucket keys enabled by default, explicitly setting an object to `false` therefore causes persistent Terraform drift. Use the inherited setting or a matching `true`; the S3 API itself accepts an explicit `false`.

For the Terraform S3 state backend, start the S3-only server and create the local state bucket, then use the supplied local backend configuration:

```sh
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1 \
  aws --endpoint-url http://127.0.0.1:4566 s3api create-bucket --bucket rust-terraform-state
terraform -chdir=tests/terraform/s3-backend init -backend-config=local.tfbackend
terraform -chdir=tests/terraform/s3-backend apply
terraform -chdir=tests/terraform/s3-backend destroy
```

The backend uses native S3 lock files (`use_lockfile = true`). The state bucket remains after destroying the test resource, as it would with a remote Terraform backend.

## Tests

```sh
python3 -m venv .venv
.venv/bin/pip install -r tests/requirements.txt
cargo build --locked
AWS_ENDPOINT_URL=http://127.0.0.1:4566 .venv/bin/pytest tests -q
cargo fmt --check
cargo clippy -- -D warnings
```

The server must already be running. Lifecycle tests start isolated additional processes and require Redpanda at `.tools/redpanda/run` or `AWS_MOCK_REDPANDA`. VM tests require QEMU and the installed Debian image; `AWS_MOCK_QEMU`, `AWS_MOCK_QEMU_IMG`, and `AWS_MOCK_TEST_IMAGE` can select other local installations. VM tests explicitly skip if those prerequisites are absent. Temporary test files stay under `.work/`; remove them after testing. Tests cover real Kafka traffic and recovery, SQS receipts after a crash, deletion during startup, interrupted deletion, and broker failure reporting. VM tests launch a real HTTP service, verify a first-boot random value survives stop/start and a process crash, test termination protection and retained volumes, and check that failed launches release newly allocated resources while preserving caller-owned interfaces. A combined test runs boto3 and Kafka clients inside a guest, uses the returned queue URLs and broker metadata directly, exchanges messages with host clients, and repeats after an emulator crash. Provisioning files are flushed inside the guest before the test simulates power loss; application durability still requires the usual filesystem flushes.

Lambda runtime and log-delivery tests require a reachable Linux Docker daemon and official Python 3.11/Node.js 18 runtime images. Enable them with `AWS_MOCK_TEST_LAMBDA=1`; configure `DOCKER_HOST` and `AWS_MOCK_LAMBDA_RUNTIME_HOST` when using a remote daemon. For example: `AWS_MOCK_TEST_LAMBDA=1 .venv/bin/pytest -q tests/test_lambda_runtime.py tests/test_lambda_logs.py --basetemp=.work/pytest-lambda`. The logging tests cover Terraform configuration, warm/background output, Unicode and split JSON records, failed delivery, crash recovery and function deletion.

Floci's upstream Python SQS compatibility suite also passed (17 tests) against this implementation at Floci revision `0b232e7f0605ca8702c7cf1130efc7916d370e38`. FIFO regression tests also cover group/deduplication IDs containing colons and changes in deduplication scope. Existing cache data migrates automatically while preserving receipts, original expiration times, and duplicate acknowledgements for deleted messages; a failed migration rolls back without replacing the old cache.

## Amazon's emulator

[Amazon's AWS Emulator](https://github.com/aws/aws-emulator) is already written in Rust. Revision `e8acdae86a2a6ae6965f9efbd405b2a7ce4a00e8` was inspected and a reduced service router was built for comparison. The initial 19 shared SQS, EC2, and MSK SDK tests passed against it. Expanded checks exposed gaps in that revision: `UnassignPrivateIpAddresses` returns `NotImplemented`, and deleting a subnet used by an MSK cluster succeeds. Its Smithy models helped identify wire details such as legacy SQS error codes and MSK response shapes.

The comparison does not certify either implementation against real AWS. Amazon publishes its own [known fidelity gaps](https://github.com/aws/aws-emulator/tree/main/issues) and [documentation](https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html). Its documented standalone endpoint uses HTTPS, its service state is in memory, and its EC2 shell emulation does not provide arbitrary application execution. This project does not depend on or launch Amazon's emulator.
