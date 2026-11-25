# aws-mock

A Rust AWS emulator under development, intended to replace Floci for local development. The HTTP control plane and persistent state are implemented in Rust. MSK launches native Redpanda processes for actual Kafka traffic; no JVM is required.

**This is an early implementation, not a complete Floci replacement.** Passing the included Terraform fixtures does not establish compatibility with arbitrary production Terraform. EC2 instances and application workloads do not run yet.

## Run locally

The verified environment is Linux x86_64 with Rust 1.99, Python 3.12, and Redpanda 26.2.2. SQLite is bundled. Each Kafka broker currently uses one CPU thread and a 512 MB memory budget, plus disk storage.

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

`--endpoint` controls URLs returned by the API, such as SQS queue URLs. Kafka listeners currently advertise loopback addresses and support clients on the same host only. The equivalent environment variables are `AWS_MOCK_BIND`, `AWS_MOCK_DATA`, `AWS_MOCK_ENDPOINT`, and `AWS_MOCK_REDPANDA`.

State lives in the SQLite database, its WAL files, and the adjacent `.msk` directory. Keep these together. One process can own a database at a time. Graceful shutdown stops brokers; Linux parent-death signals also stop them if the emulator crashes. Restart preserves broker addresses, messages, and committed consumer offsets. Deleting a cluster removes its broker data.

Credentials select local state; they are not authenticated against AWS. A twelve-digit access key selects that local account ID; other access keys use `000000000000`. The signing region selects region-specific state. IAM authorization is not enforced. Bind to loopback for local use.

## Implemented coverage

| Service | Implemented and exercised | Material gaps |
| --- | --- | --- |
| SQS | Standard/FIFO queues, send/receive/delete, batches, visibility, long polling, delay, deduplication, dead letters, attributes, tags, JSON and Query/XML, restart persistence | Partial validation and policy semantics; no encryption or IAM enforcement; incomplete API coverage |
| EC2 | VPCs, subnets, security groups and rules, network interfaces with IPv4 allocation, secondary addresses and attributes, tags, filters, DNS attributes; route tables, subnet/main associations, IPv4 routes, internet gateways, and default ACL metadata | No instances, workload execution, traffic routing or firewall enforcement; most EC2 APIs absent |
| MSK | Cluster/configuration CRUD, revisions, tags, v1/v2 reads, nodes, bootstrap brokers; real Kafka topics, replication, produce/consume, consumer groups, crash recovery | PLAINTEXT/unauthenticated only; no serverless, TLS/SASL/IAM, cluster updates or scaling; incomplete pagination and configuration coverage |
| STS | `GetCallerIdentity` | Other STS operations |

MSK supports `auto.create.topics.enable` and `default.replication.factor` configuration properties. Other properties fail explicitly. `kafkaVersion` is control-plane metadata, not a selection of a different broker binary. Redpanda implements Kafka's protocol and does not reproduce every Apache Kafka behavior. A small Rust proxy translates even replication counts in `CreateTopics` into explicit assignments, which Redpanda accepts.

Other Floci services, including S3, DynamoDB, IAM, KMS, Lambda, ECS, RDS, ELB, and CloudWatch, remain unimplemented.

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

The combined fixture exercises VPCs, subnets, security-group rules, standard/dead-letter queues, and MSK configuration/cluster creation. Apply, zero-change refresh, refresh after server restart, and destroy have been exercised. Separate SQS and networking fixtures also exercise updates, including growing and shrinking an interface’s secondary IPv4 allocation, replacing route-table associations, and switching route targets. Actual production Terraform has not been applied or verified.

## Tests

```sh
python3 -m venv .venv
.venv/bin/pip install -r tests/requirements.txt
cargo build --locked
AWS_ENDPOINT_URL=http://127.0.0.1:4566 .venv/bin/pytest tests -q
cargo fmt --check
cargo clippy -- -D warnings
```

The server must already be running. Lifecycle tests start isolated additional processes and require Redpanda at `.tools/redpanda/run` or `AWS_MOCK_REDPANDA`. Temporary test files stay under `.work/`; remove them after testing. Tests cover real Kafka traffic and recovery, SQS receipts after a crash, deletion during startup, interrupted deletion, and broker failure reporting.

Floci's upstream Python SQS compatibility suite also passed (17 tests) against this implementation at Floci revision `0b232e7f0605ca8702c7cf1130efc7916d370e38`.

## Amazon's emulator

[Amazon's AWS Emulator](https://github.com/aws/aws-emulator) is already written in Rust. Revision `e8acdae86a2a6ae6965f9efbd405b2a7ce4a00e8` was inspected and a reduced service router was built for comparison. The initial 19 shared SQS, EC2, and MSK SDK tests passed against it. Expanded checks exposed gaps in that revision: `UnassignPrivateIpAddresses` returns `NotImplemented`, and deleting a subnet used by an MSK cluster succeeds. Its Smithy models helped identify wire details such as legacy SQS error codes and MSK response shapes.

The comparison does not certify either implementation against real AWS. Amazon publishes its own [known fidelity gaps](https://github.com/aws/aws-emulator/tree/main/issues) and [documentation](https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html). Its documented standalone endpoint uses HTTPS, its service state is in memory, and its EC2 shell emulation does not provide arbitrary application execution. This project does not depend on or launch Amazon's emulator.
