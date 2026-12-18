//! Resolve separately running services from the launcher's endpoint publication.
use crate::{Context, Error};
use serde_json::Value;
use std::{path::PathBuf, time::Duration};
mod credentials;
pub use credentials::resolve as resolve_credential;
#[cfg(any(feature = "iam", feature = "sts"))]
pub use credentials::{verify_eks_token, verify_function_url_request, verify_msk_token};

#[cfg(any(
    feature = "cloudfront",
    feature = "eks",
    feature = "lambda",
    feature = "ecs",
    feature = "ec2",
    feature = "msk",
    feature = "rds",
    feature = "elasticache",
    all(feature = "kinesis", feature = "s3"),
    feature = "route53resolver"
))]
mod logs;
#[cfg(any(
    feature = "cloudfront",
    feature = "eks",
    feature = "lambda",
    feature = "ecs",
    feature = "ec2",
    feature = "msk",
    feature = "rds",
    feature = "elasticache",
    all(feature = "kinesis", feature = "s3"),
    feature = "route53resolver"
))]
pub use logs::deliver as deliver_logs;

#[cfg(any(feature = "cloudtrail", feature = "firehose", feature = "msk", feature = "lambda", feature = "route53resolver"))]
mod s3;

#[derive(Clone)]
pub struct Discovery {
    path: PathBuf,
    client: reqwest::Client,
}

impl Discovery {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, Error> {
        Ok(Self {
            path: path.into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(5))
                .build()
                .map_err(|error| Error::internal(error.to_string()))?,
        })
    }

    /// SDK-specific endpoint variables for a workload that reaches the given host.
    #[cfg(any(feature = "ecs", feature = "eks", feature = "lambda"))]
    pub(crate) fn environment(&self, endpoint: &str) -> Result<std::collections::BTreeMap<String,String>, Error> {
        let mut values = std::collections::BTreeMap::new();
        let publication = self.publication()?;
        let records = publication["services"]
            .as_object()
            .ok_or_else(|| Error::internal("Invalid service discovery publication"))?;
        let callback =
            url::Url::parse(endpoint).map_err(|error| Error::internal(error.to_string()))?;
        let host = callback
            .host_str()
            .ok_or_else(|| Error::internal("Missing workload callback host"))?;
        for (service, value) in records {
            let ids = endpoint_ids(service);
            if ids.is_empty() { continue; }
            let raw = value
                .as_str()
                .ok_or_else(|| Error::internal("Invalid discovered service endpoint"))?;
            let mut url = crate::discovery::Discovery::local_endpoint(raw)?;
            // Workloads reach the emulator host through their configured callback address.
            // Each service must listen on an interface reachable from that network.
            url.set_host(Some(host))
                .map_err(|_| Error::internal("Invalid workload callback host"))?;
            let url = sdk_endpoint(service, url)?;
            for id in ids {
                values.insert(
                    format!("AWS_ENDPOINT_URL_{id}"),
                    url.as_str().trim_end_matches('/').to_owned(),
                );
            }
        }
        Ok(values)
    }

    pub(crate) fn publication(&self) -> Result<Value, Error> {
        let bytes = std::fs::read(&self.path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::new(
                    "ServiceDisabled",
                    "Local service discovery is not available",
                )
            } else {
                Error::internal(format!("Reading service discovery: {error}"))
            }
        })?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Resolve the current validated local endpoint from the discovery publication.
    pub fn endpoint(&self, service: &str) -> Result<url::Url, Error> {
        let publication = self.publication()?;
        let endpoint = publication["services"][service]
            .as_str()
            .ok_or_else(|| Error::new("ServiceDisabled", format!("No local {service} endpoint")))?;
        Self::local_endpoint(endpoint)
    }

    pub(crate) fn local_endpoint(endpoint: &str) -> Result<url::Url, Error> {
        let endpoint = url::Url::parse(endpoint).map_err(|error| Error::internal(error.to_string()))?;
        // Discovery is local IPC. Never fall through to AWS, a proxy or a redirect.
        if endpoint.scheme() != "http"
            || !matches!(endpoint.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
                && !matches!(endpoint.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback())
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return Err(Error::internal(
                "Service discovery requires a loopback HTTP origin",
            ));
        }
        Ok(endpoint)
    }

    fn request(&self, ctx: &Context, service: &str) -> Result<reqwest::RequestBuilder, Error> {
        let endpoint = self.endpoint(service)?;
        Ok(self.client.post(endpoint).header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/{service}/aws4_request, SignedHeaders=host, Signature=local", ctx.account, ctx.region)))
    }

    pub async fn json(
        &self,
        ctx: &Context,
        service: &str,
        target: &str,
        input: &Value,
    ) -> Result<Value, Error> {
        self.json_with_headers(ctx, service, target, input, None).await
    }

    /// Forward the original caller credentials for operations performed on their behalf.
    pub(crate) async fn json_with_headers(
        &self, ctx: &Context, service: &str, target: &str, input: &Value,
        headers: Option<&axum::http::HeaderMap>,
    ) -> Result<Value, Error> {
        let mut request = self.request(ctx, service)?;
        if let Some(headers) = headers {
            // Never replace an issued identity with the account's bootstrap credentials.
            if ctx.identity.is_some() && !headers.contains_key("authorization") {
                return Err(Error::new("AccessDeniedException", "Caller authorization is required"));
            }
            let mut forwarded = axum::http::HeaderMap::new();
            for name in ["authorization", "x-amz-security-token", "x-amz-date", "user-agent"] {
                if let Some(value) = headers.get(name) { forwarded.insert(name, value.clone()); }
            }
            request = request.headers(forwarded);
        }
        let response = request
            .header("content-type", "application/x-amz-json-1.0")
            .header("x-amz-target", target)
            .json(input)
            .send()
            .await
            .map_err(|error| Error::internal(format!("Calling local {service}: {error}")))?;
        Self::json_response(service, response).await
    }

    #[cfg(all(feature = "stepfunctions", not(feature = "rdsdata")))]
    pub(crate) async fn rds_data(
        &self, ctx: &Context, operation: &str, input: &Value,
    ) -> Result<Value, Error> {
        let path = match operation {
            "ExecuteStatement" => "/Execute",
            "BatchExecuteStatement" => "/BatchExecute",
            "BeginTransaction" => "/BeginTransaction",
            "CommitTransaction" => "/CommitTransaction",
            "RollbackTransaction" => "/RollbackTransaction",
            _ => return Err(Error::new("InvalidAction", format!("Unsupported RDS Data operation: {operation}"))),
        };
        let mut request = self.request(ctx, "rds-data")?
            .header("content-type", "application/json")
            // SQL execution can take 45 seconds; leave time for the local HTTP response.
            .timeout(Duration::from_secs(60))
            .json(input)
            .build()
            .map_err(|error| Error::internal(error.to_string()))?;
        request.url_mut().set_path(path);
        let response = self.client.execute(request).await
            .map_err(|error| Error::new("ServiceUnavailableError", format!("Calling local rds-data: {error}")))?;
        Self::json_response("rds-data", response).await
    }

    async fn json_response(service: &str, response: reqwest::Response) -> Result<Value, Error> {
        let status = response.status();
        let body: Value = response.json().await.map_err(|error| {
            Error::internal(format!("Reading local {service} response: {error}"))
        })?;
        if !status.is_success() {
            let mut error = Error::new(
                body["__type"]
                    .as_str()
                    .unwrap_or("InternalError")
                    .rsplit('#')
                    .next()
                    .unwrap_or("InternalError"),
                body["message"]
                    .as_str()
                    .or_else(|| body["Message"].as_str())
                    .unwrap_or("Local service request failed"),
            );
            if let Some(limit) = body.get("maxBodyBytes") {
                error.details.insert("maxBodyBytes".into(), limit.clone());
            }
            error.status = status;
            return Err(error);
        }
        Ok(body)
    }

    /// Call an AWS Query API, retaining its XML response.
    pub async fn query(
        &self,
        ctx: &Context,
        service: &str,
        input: &[(&str, &str)],
    ) -> Result<String, Error> {
        let response = self
            .request(ctx, service)?
            .form(input)
            .send()
            .await
            .map_err(|error| Error::internal(format!("Calling local {service}: {error}")))?;
        let status = response.status();
        let body = response.text().await.map_err(|error| {
            Error::internal(format!("Reading local {service} response: {error}"))
        })?;
        let document = roxmltree::Document::parse(&body).map_err(|error| {
            Error::internal(format!("Invalid local {service} response: {error}"))
        })?;
        if !status.is_success() {
            let field = |name| {
                document
                    .descendants()
                    .find(|node| node.has_tag_name(name))
                    .and_then(|node| node.text())
            };
            let mut error = Error::new(
                field("Code").unwrap_or("InternalError"),
                field("Message").unwrap_or("Local service request failed"),
            );
            error.status = status;
            return Err(error);
        }
        Ok(body)
    }

    /// Validate a Lambda destination, or durably enqueue an asynchronous invocation.
    #[cfg(all(feature = "s3", not(feature = "lambda")))]
    pub(crate) async fn lambda(
        &self,
        ctx: &Context,
        arn: &str,
        document: Option<&str>,
    ) -> Result<(), Error> {
        let mut builder = self.request(ctx, "lambda")?;
        if let Some(document) = document {
            builder = builder
                .header("x-amz-invocation-type", "Event")
                .header("content-type", "application/json")
                .body(document.to_owned());
        }
        let mut request = builder
            .build()
            .map_err(|error| Error::internal(error.to_string()))?;
        let (operation, expected) = if document.is_some() {
            ("invocations", reqwest::StatusCode::ACCEPTED)
        } else {
            *request.method_mut() = reqwest::Method::GET;
            ("configuration", reqwest::StatusCode::OK)
        };
        request
            .url_mut()
            .path_segments_mut()
            .map_err(|_| Error::internal("Invalid Lambda endpoint"))?
            .clear()
            .extend(["2015-03-31", "functions", arn, operation]);
        self.send_lambda(request, expected).await
    }

    #[cfg(feature = "scheduler")]
    pub(crate) async fn lambda_scaling(
        &self, ctx: &Context, function: &str, version: &str, input: &Value,
    ) -> Result<(), Error> {
        let mut body = serde_json::json!({});
        if let Some(config) = input.get("FunctionScalingConfig") {
            body["FunctionScalingConfig"] = config.clone();
        }
        let mut request = self.request(ctx, "lambda")?.json(&body)
            .build().map_err(|error| Error::internal(error.to_string()))?;
        *request.method_mut() = reqwest::Method::PUT;
        request.url_mut().path_segments_mut()
            .map_err(|_| Error::internal("Invalid Lambda endpoint"))?
            .clear().extend(["2025-11-30", "functions", function, "function-scaling-config"]);
        request.url_mut().query_pairs_mut().append_pair("Qualifier", version);
        self.send_lambda(request, reqwest::StatusCode::ACCEPTED).await
    }

    #[cfg(any(feature = "scheduler", all(feature = "s3", not(feature = "lambda"))))]
    async fn send_lambda(&self, request: reqwest::Request, expected: reqwest::StatusCode) -> Result<(), Error> {
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|error| Error::internal(format!("Calling local lambda: {error}")))?;
        let status = response.status();
        if status == expected {
            return Ok(());
        }
        if status.is_success() {
            return Err(Error::internal("Unexpected Lambda response status"));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|error| Error::internal(format!("Reading local lambda response: {error}")))?;
        let mut error = Error::new(
            body["__type"]
                .as_str()
                .unwrap_or("InternalError")
                .rsplit('#')
                .next()
                .unwrap_or("InternalError"),
            body["message"]
                .as_str()
                .or_else(|| body["Message"].as_str())
                .unwrap_or("Local Lambda request failed"),
        );
        error.status = status;
        Err(error)
    }

    #[cfg(any(feature = "s3", feature = "sns", feature = "eventbridge", feature = "scheduler"))]
    pub(crate) async fn queue(&self, arn: &str) -> Result<(Context, String), Error> {
        let parts: Vec<_> = arn.split(':').collect();
        if parts.len() != 6
            || parts[0] != "arn"
            || parts[2] != "sqs"
            || parts[4].len() != 12
            || !parts[4].bytes().all(|byte| byte.is_ascii_digit())
            || parts[3].is_empty()
            || parts[5].is_empty()
        {
            return Err(Error::new("InvalidParameterValue", "Invalid SQS queue ARN"));
        }
        let ctx = Context {
            account: parts[4].into(),
            region: parts[3].into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        if parts[1] != ctx.partition() {
            return Err(Error::new("InvalidParameterValue", "Invalid SQS partition"));
        }
        let result = self
            .json(
                &ctx,
                "sqs",
                "AmazonSQS.GetQueueUrl",
                &serde_json::json!({"QueueName":parts[5],"QueueOwnerAWSAccountId":parts[4]}),
            )
            .await?;
        let url = result["QueueUrl"]
            .as_str()
            .ok_or_else(|| Error::internal("SQS did not return a queue URL"))?
            .to_owned();
        Ok((ctx, url))
    }

    #[cfg(any(feature = "s3", feature = "sns", feature = "eventbridge", feature = "scheduler"))]
    pub(crate) async fn send_queue(&self, arn: &str, input: &Value) -> Result<Value, Error> {
        let (ctx, url) = self.queue(arn).await?;
        let mut input = input.clone();
        input["QueueUrl"] = Value::String(url);
        self.json(&ctx, "sqs", "AmazonSQS.SendMessage", &input)
            .await
    }
}

/// SDK environment variables use Smithy service IDs, which can differ from signing names.
pub fn endpoint_ids(service: &str) -> &'static [&'static str] {
    match service {
        "s3" => &["S3"],
        "sqs" => &["SQS"],
        "sts" => &["STS"],
        "iam" => &["IAM"],
        "ec2" => &["EC2"],
        "eks" => &["EKS"],
        "ecs" => &["ECS"],
        "ecr" => &["ECR"],
        "autoscaling" => &["AUTO_SCALING"],
        "application-autoscaling" => &["APPLICATION_AUTO_SCALING"],
        "elasticloadbalancing" => &["ELASTIC_LOAD_BALANCING_V2"],
        "cognito-identity" => &["COGNITO_IDENTITY"],
        "cognito-idp" => &["COGNITO_IDENTITY_PROVIDER"],
        "logs" => &["CLOUDWATCH_LOGS"],
        "cloudwatch" => &["CLOUDWATCH"],
        "cloudfront" => &["CLOUDFRONT"],
        "cloudfront-keyvaluestore" => &["CLOUDFRONT_KEYVALUESTORE"],
        "events" => &["EVENTBRIDGE"],
        "eventsv2" => &["EVENTBRIDGEV2"],
        "states" => &["SFN"],
        "scheduler" => &["SCHEDULER"],
        "pipes" => &["PIPES"],
        "dynamodb" => &["DYNAMODB", "DYNAMODB_STREAMS"],
        "kinesis" => &["KINESIS"],
        "firehose" => &["FIREHOSE"],
        "lambda" => &["LAMBDA"],
        "sns" => &["SNS"],
        "ssm" => &["SSM"],
        "secretsmanager" => &["SECRETS_MANAGER"],
        "kms" => &["KMS"],
        "rds" => &["RDS"],
        "rds-data" => &["RDS_DATA"],
        "elasticache" => &["ELASTICACHE"],
        "kafka" => &["KAFKA"],
        "route53" => &["ROUTE_53"],
        "acm" => &["ACM"],
        "servicediscovery" => &["SERVICEDISCOVERY"],
        "apigateway" => &["API_GATEWAY"],
        "apigatewayv2" => &["APIGATEWAYV2"],
        "ses" => &["SES", "SESV2"],
        "aps" => &["AMP"],
        "efs" => &["EFS"],
        "servicequotas" => &["SERVICE_QUOTAS"],
        "rum" => &["RUM"],
        "oam" => &["OAM"],
        "xray" => &["XRAY"],
        "resource-groups" => &["RESOURCE_GROUPS"],
        "resourcegroupstaggingapi" => &["RESOURCE_GROUPS_TAGGING_API"],
        "route53resolver" => &["ROUTE53RESOLVER"],
        "cloudtrail" => &["CLOUDTRAIL"],
        "appconfig" => &["APPCONFIG"],
        "appconfigdata" => &["APPCONFIGDATA"],
        _ => &[],
    }
}

/// KeyValueStore SDKs prepend the account; its endpoint needs resolvable subdomains.
pub fn sdk_endpoint(service: &str, mut url: url::Url) -> Result<url::Url, Error> {
    if service == "cloudfront-keyvaluestore" && matches!(url.host_str(), Some("127.0.0.1" | "localhost")) {
        url.set_host(Some("localhost.floci.io")).map_err(|_| Error::internal("Invalid SDK endpoint host"))?;
    }
    Ok(url)
}
