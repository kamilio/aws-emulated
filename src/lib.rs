//! Persistent AWS service modules. Disable default features to select services.
#[cfg(all(
    any(feature = "logs", feature = "discovery"),
    any(feature = "lambda", feature = "ecs", feature = "eks")
))]
mod container_logs;
mod context;
#[cfg(any(feature = "scheduler", feature = "logs", all(feature = "dynamodb", feature = "discovery"), feature = "sqs", feature = "sns", feature = "stepfunctions"))]
mod service_role;
pub mod request_metadata;
#[cfg(any(feature = "lambda", feature = "iam", all(feature = "discovery", feature = "sts")))]
mod lambda_url_identity;
#[cfg(any(feature = "msk", feature = "elasticache", all(feature = "discovery", any(feature = "iam", feature = "sts"))))]
pub mod msk_identity;
#[cfg(any(feature = "eks", all(feature = "discovery", any(feature = "iam", feature = "sts"))))]
mod eks_identity;
#[cfg(any(
    feature = "ecs",
    feature = "logs",
    all(
        feature = "discovery",
        any(
            feature = "cloudfront",
            feature = "eks",
            feature = "lambda",
            feature = "ec2",
            feature = "rds",
            all(feature = "kinesis", feature = "s3"),
            feature = "elasticache"
        )
    )
))]
pub mod native_logs;
#[cfg(feature = "discovery")]
pub mod discovery;
#[cfg(any(feature = "acm", feature = "iam", feature = "elbv2", feature = "cloudfront"))]
mod certificates;
#[cfg(any(feature = "ec2", feature = "route53", feature = "ecs", feature = "eks"))]
pub mod dns;
#[cfg(any(
    feature = "ecs",
    all(feature = "lambda", any(feature = "ecr", feature = "logs", feature = "discovery")),
    all(feature = "eks", any(feature = "logs", feature = "discovery"))
))]
mod docker;
#[cfg(any(feature = "sns", feature = "sqs", feature = "iam", feature = "lambda", feature = "logs", feature = "aps", feature = "elasticache", feature = "rdsdata", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
mod iam_catalog;
#[cfg(any(feature = "sns", feature = "sqs", feature = "iam", feature = "lambda", feature = "logs", feature = "aps", feature = "elasticache", feature = "rdsdata", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
mod iam_identity;
#[cfg(any(feature = "sns", feature = "sqs", feature = "iam", feature = "lambda", feature = "logs", feature = "aps", feature = "elasticache", feature = "rdsdata", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
mod iam_policy;
#[cfg(any(feature = "pipes", feature = "sqs", all(feature = "lambda", feature = "discovery")))]
mod sqs_event;
#[cfg(any(feature = "lambda", feature = "kinesis", feature = "dynamodb"))]
pub mod stream_source;
mod store;

pub use context::{Context, Error};
pub use store::Store;

#[cfg(any(feature = "cli", feature = "sqs", feature = "apigateway", feature = "ec2", feature = "sts"))]
pub mod protocol;
#[cfg(any(feature = "logs", feature = "kinesis", feature = "s3", feature = "lambda"))]
mod eventstream;

#[cfg(feature = "pipes")]
pub mod pipes;

#[cfg(feature = "appconfigdata")]
pub mod appconfigdata;

#[cfg(feature = "appconfig")]
pub mod appconfig;

#[cfg(feature = "eventbridgev2")]
pub mod eventbridgev2;

#[cfg(feature = "aps")]
pub mod aps;

#[cfg(feature = "resourcegroups")]
pub mod resourcegroups;

#[cfg(feature = "cognitoidentity")]
pub mod cognitoidentity;

#[cfg(feature = "servicequotas")]
pub mod servicequotas;

#[cfg(feature = "rum")]
pub mod rum;

#[cfg(feature = "oam")]
pub mod oam;

#[cfg(feature = "xray")]
pub mod xray;

#[cfg(feature = "ses")]
pub mod ses;

#[cfg(feature = "cognito")]
pub mod cognito;

#[cfg(any(
    feature = "cognito",
    feature = "apigatewayv2",
    feature = "apigateway",
    feature = "sts"
))]
mod cognito_catalog;

#[cfg(any(feature = "sts", feature = "eks"))]
mod eks_catalog;

#[cfg(feature = "s3")]
pub mod s3;
#[cfg(feature = "s3")]
mod parquet_rows;

#[cfg(feature = "kms")]
pub mod kms;

#[cfg(feature = "secretsmanager")]
pub mod secretsmanager;

#[cfg(feature = "iam")]
pub mod iam;

#[cfg(any(feature = "sts", feature = "ec2"))]
pub mod sts;

#[cfg(feature = "ssm")]
pub mod ssm;

#[cfg(feature = "sqs")]
pub mod sqs;

#[cfg(feature = "sns")]
pub mod sns;

#[cfg(feature = "dynamodb")]
pub mod dynamodb;

#[cfg(feature = "lambda")]
pub mod lambda;
#[cfg(any(feature = "lambda", feature = "scheduler"))]
mod lambda_scaling;

#[cfg(feature = "logs")]
pub mod logs;

#[cfg(any(feature = "logs", feature = "cloudfront"))]
const CLOUDFRONT_LOG_FIELDS: &str = "date time x-edge-location sc-bytes c-ip cs-method cs(Host) cs-uri-stem sc-status cs(Referer) cs(User-Agent) cs-uri-query cs(Cookie) x-edge-result-type x-edge-request-id x-host-header cs-protocol cs-bytes time-taken x-forwarded-for ssl-protocol ssl-cipher x-edge-response-result-type cs-protocol-version fle-status fle-encrypted-fields c-port time-to-first-byte x-edge-detailed-result-type sc-content-type sc-content-len sc-range-start sc-range-end";

#[cfg(feature = "logs")]
fn cloudfront_v2_fields() -> impl Iterator<Item = &'static str> {
    CLOUDFRONT_LOG_FIELDS.split_whitespace().chain(["c-country", "cache-behavior-path-pattern"])
}

#[cfg(any(feature = "rds", feature = "elasticache"))]
mod encrypted_storage;

#[cfg(feature = "rds")]
pub mod rds;
#[cfg(feature = "rdsdata")]
pub mod rdsdata;

#[cfg(any(feature = "rds", feature = "msk", feature = "elasticache"))]
pub mod tls;

#[cfg(any(
    feature = "msk",
    feature = "lambda",
    all(feature = "firehose", feature = "discovery")
))]
pub mod kafka_wire;
#[cfg(feature = "msk")]
pub mod msk_storage;

#[cfg(feature = "autoscaling")]
pub mod autoscaling_policy;
#[cfg(feature = "autoscaling")]
#[doc(hidden)]
pub mod autoscaling_lifecycle;

#[cfg(feature = "cloudwatch")]
pub mod cloudwatch;

#[cfg(feature = "eventbridge")]
pub mod eventbridge;

#[cfg(feature = "scheduler")]
pub mod scheduler;

#[cfg(feature = "stepfunctions")]
pub mod stepfunctions;
#[cfg(any(feature = "stepfunctions", feature = "scheduler", feature = "logs", feature = "sqs", feature = "kinesis", feature = "s3", feature = "autoscaling", feature = "lambda", feature = "route53"))]
pub mod service_metrics;

#[cfg(feature = "apigateway")]
pub mod apigateway;
#[cfg(feature = "apigatewayv2")]
pub mod apigatewayv2;
#[cfg(any(feature = "apigateway", feature = "apigatewayv2"))]
mod gateway;

#[cfg(feature = "acm")]
pub mod acm;

#[cfg(any(feature = "elbv2", feature = "route53"))]
pub mod backend_tls;
#[cfg(feature = "route53")]
pub mod route53;

#[cfg(feature = "servicediscovery")]
pub mod servicediscovery;

#[cfg(feature = "elasticache")]
pub mod elasticache;

#[cfg(feature = "kinesis")]
pub mod kinesis;

#[cfg(any(feature = "rum", feature = "pipes", feature = "eventbridge", feature = "eventbridgev2", feature = "lambda"))]
#[cfg_attr(not(any(feature = "rum", feature = "pipes", feature = "eventbridge", feature = "lambda")), allow(dead_code))]
mod event_pattern;

#[cfg(feature = "ecs")]
pub mod ecs;

#[cfg(any(feature = "ec2", feature = "eks"))]
pub mod ec2_catalog;
#[cfg(any(feature = "ec2", feature = "route53"))]
pub mod health_source_network;
#[cfg(feature = "ec2")]
mod ec2_dns;

#[cfg(feature = "ec2")]
pub mod ec2_metrics;

#[cfg(any(feature = "elbv2", feature = "ecs", feature = "route53"))]
pub mod elbv2_catalog;

#[cfg(feature = "ecr")]
pub mod ecr;

#[cfg(feature = "applicationautoscaling")]
pub mod applicationautoscaling;

#[cfg(any(
    feature = "eventbridge",
    feature = "applicationautoscaling",
    feature = "scheduler",
    feature = "logs",
    feature = "ssm"
))]
mod aws_schedule;

#[cfg(feature = "firehose")]
pub mod firehose;

#[cfg(all(any(feature = "eks", feature = "autoscaling"), feature = "discovery"))]
pub mod autoscaling_role;
#[cfg(any(feature = "eks", feature = "autoscaling"))]
pub mod eks_scaling;
#[cfg(feature = "eks")]
pub mod eks;

#[cfg(any(
    feature = "ecs",
    all(feature = "lambda", any(feature = "ecr", feature = "discovery"))
))]
mod container_image;

#[cfg(feature = "cloudfront")]
pub mod cloudfront;

#[cfg(feature = "cloudfront")]
mod websocket;

#[cfg(feature = "cloudfrontkeyvaluestore")]
pub mod cloudfrontkeyvaluestore;

#[cfg(feature = "cloudtrail")]
pub mod cloudtrail;
#[cfg(feature = "discovery")]
pub mod cloudtrail_capture;

#[cfg(feature = "discovery")]
pub mod tagging_catalog;
#[cfg(feature = "resourcegroupstaggingapi")]
pub mod resourcegroupstaggingapi;

#[cfg(feature = "route53resolver")]
pub mod route53resolver;

#[cfg(any(feature = "resourcegroupstaggingapi", feature = "route53resolver", feature = "eventbridgev2"))]
mod rpc_cbor;

#[cfg(feature = "efs")]
pub mod efs;
