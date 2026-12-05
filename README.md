<div align="center">

# AWS Emulated

### Your AWS stack. On your machine.

A modular AWS emulator in Rust. Build with Terraform, use your AWS SDKs, and run the services your application depends on—locally.

**[Get started](#get-started)** · **[Explore services](#build-your-local-stack)** · **[Use Terraform](#keep-your-terraform-workflow)** · **[Service reference](docs/reference.md)**

</div>

---

## Bring your infrastructure into the development loop

Upload an object. Deliver a message. Consume a Kafka record. Query a database. Exercise the path your application takes through AWS, from your own machine.

AWS Emulated gives those interactions a persistent local environment. Restart it and pick up where you left off. Provision supported resources through Terraform, then use the same SDK clients your application already uses, pointed at a local endpoint.

- **Rust at the core.** The AWS API server and state management run in Rust. No JVM required.
- **Choose your services.** Build S3 alone, combine the services your application needs, or enable the full implemented set.
- **Invoke functions locally.** Python and Node Lambda ZIP functions run as local processes; image functions run in native VMs. Both support warm reuse and logs.
- **Run real workloads.** Kafka traffic runs through Redpanda, SQL through PostgreSQL, EC2 and image Lambda through QEMU, Kubernetes through k3s with native VM or Docker execution, and ECS through Docker or an opt-in native VM.
- **See what happened.** Lambda and ECS output, EKS runtime and pod logs, workflow and Pipes execution events, CloudFront viewer requests, Kafka, PostgreSQL and Redis logs, and EC2 consoles arrive in CloudWatch Logs automatically. Read them with `aws logs tail`, and turn matching events into metrics. Keep CloudTrail audit events alongside application logs and in S3.
- **Use HTTPS locally.** Connect SDKs and Terraform to [trusted local endpoints](docs/reference.md#local-https), including authenticated webhook URLs.
- **Keep your local state.** Objects, queues, configuration and native runtime data persist across restarts.

## Build your local stack

| Workload | Services to bring along |
| --- | --- |
| Objects and application data | S3, DynamoDB, RDS / PostgreSQL, Aurora PostgreSQL & Data API, ElastiCache / Redis, CloudFront KeyValueStore, EFS task storage |
| Queues and streams | SQS, SNS, MSK / Kafka, Kinesis, Firehose |
| Application compute | EC2, Lambda, ECS, EKS, ECR, Auto Scaling |
| APIs and event flows | CloudFront, API Gateway, EventBridge, Pipes, Scheduler, Step Functions |
| Networking and discovery | VPC resources, load balancers, Route 53 & Resolver, Cloud Map, ACM |
| Identity and operations | IAM, STS, Cognito user & identity pools, KMS, Secrets Manager, SSM, AppConfig, Service Quotas, CloudWatch Metrics & Logs, CloudTrail, X-Ray, SES |

Each service has its own supported APIs and runtime requirements. **[See current coverage →](docs/reference.md#implemented-coverage)**

## Get started

Start with S3. On Linux with a Rust toolchain installed:

```sh
git clone https://github.com/kamilio/aws-emulated.git
cd aws-emulated
cargo run --locked --no-default-features --features cli,s3 -- \
  --bind 127.0.0.1:4566 --data data/local.sqlite
```

In another terminal, use the AWS CLI:

```sh
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL=http://127.0.0.1:4566

aws s3api create-bucket --bucket local-app
printf 'Hello from local AWS\n' | aws s3 cp - s3://local-app/hello.txt
aws s3 cp s3://local-app/hello.txt -
```

Add services through Cargo features, such as `cli,s3,sqs,sts`. The default build includes the full implemented set. Kafka, databases, VMs and containers use their respective native runtimes; install those when your stack needs them.

### Node projects

The S3 CLI can be installed directly from GitHub (Node and Cargo are required):

```sh
npm install --save-dev github:kamilio/aws-emulated
npx aws-emulated --bind 127.0.0.1:4566 --data data/local.sqlite
```

The package's `prepare` script builds the Rust CLI with only `cli,s3` enabled.
With Bun, add `aws-emulated` to `trustedDependencies` to allow that build. If
install scripts are disabled, run `npm run prepare` inside the installed package.

**[Runtime setup](docs/reference.md#run-locally)** · **[Kafka](docs/reference.md#msk--kafka)** · **[EC2 guests](docs/reference.md#ec2-workloads)** · **[PostgreSQL](docs/reference.md#rds--postgresql)**

## Keep your Terraform workflow

Use the Terraform AWS provider to provision local infrastructure. Find supported resources by tag with the Resource Groups Tagging API, including across separate service processes. Configure local endpoints and a separate local state, then apply, update, import and destroy resources through the workflow you already know.

To reuse an existing HCL configuration with AWS provider 6 or later:

```sh
aws-mock terraform --source ./infra --module environments/development \
  --data-dir ./data/local-terraform --endpoint http://127.0.0.1:4566 \
  -- apply -auto-approve
```

This runs a disposable copy with local state and local AWS credentials. It maps S3 backends and remote-state references to local files, preserves relative modules, and overrides every AWS endpoint. Source configuration and production state remain untouched. Use `--account` when configuration embeds an account ID, `--terraform` for a pinned executable, `--override ./local.tf` for ordinary Terraform resource overrides, and `--ca-bundle ./ca.pem` for a trusted local HTTPS endpoint. The runner rejects non-AWS providers, provisioners, external modules, and local module paths outside the configuration tree. Start the emulator with the services and native runtimes the configuration requires before applying.

The repository's lifecycle fixtures exercise real data, restart recovery, drift repair and unchanged plans across AWS provider versions **5.100.0, 6.70.0 and 6.74.0**. They include published S3, SQS and MSK modules, alongside application configurations that combine multiple services.

**[Try the Terraform examples →](tests/terraform)** · **[Endpoint setup and compatibility →](docs/reference.md#terraform-verification)**

## Mock external dependencies

Serve HTTP, GraphQL, or SSE fixtures alongside the AWS emulator:

```sh
aws-mock mock --bind 127.0.0.1:0 --fixtures ./fixtures.json --endpoint-file ./data/mocks.json
```

The fixture file is an ordered JSON array. Each entry matches `method` and `path`, with optional `json` request-body subsets or a `body_contains` literal. `response` contains a `status`, optional `headers`, and either `json` or a UTF-8 `body` (including SSE events). For example:

```json
[{"method":"POST","path":"/graphql","body_contains":"query Example","response":{"status":200,"json":{"data":{"example":true}}}}]
```

Unmatched requests return 501; the listener never forwards to a real provider. It binds only to loopback and removes its endpoint announcement on shutdown. Keep application-specific fixtures in the consuming repository.

## Bring only what you need

Service selection happens at compile time. An S3-only build starts no Kafka broker or VM managers. Switching service selections preserves other services' saved data.

You can also embed S3 directly in a Rust application:

```toml
[dependencies]
aws-mock = { git = "https://github.com/kamilio/aws-emulated", default-features = false, features = ["s3"] }
```

**[Run separate service processes →](docs/reference.md#standalone-service-processes)** · **[Complete S3 example →](examples/s3.rs)** · **[Service features and embedding →](docs/reference.md#select-services-or-embed-a-module)**

---

Built for local development. **Full Floci compatibility is the target**, alongside independent services and native local workloads. Explore the [verified service coverage](docs/reference.md#implemented-coverage) to see what your stack can run today.

[MIT license](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.txt) · [Run the tests](docs/reference.md#tests) · [Upstream emulator research](docs/reference.md#amazons-emulator)
