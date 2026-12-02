use super::*;
use axum::{Json, Router, extract::State, routing::post};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};

#[derive(Clone)]
struct Admission {
    store: Arc<Store>,
    cluster: String,
    endpoint: String,
    #[cfg(feature = "discovery")]
    services: Option<crate::discovery::Discovery>,
}

impl Clusters {
    pub(super) async fn admission(&self, internal: &mut Value) -> Result<Value, Error> {
        let id = required(internal, "id")?.to_owned();
        let mut url =
            url::Url::parse(&self.callback).map_err(|e| Error::internal(e.to_string()))?;
        let host = url
            .host_str()
            .ok_or_else(|| Error::internal("Missing EKS callback host"))?
            .to_owned();
        let changed = internal["admission"]["host"] != host;
        if changed {
            let previous = self
                .admissions
                .lock()
                .map_err(|_| Error::internal("EKS admission listeners poisoned"))?
                .remove(&id);
            if let Some(task) = previous {
                task.abort();
                let _ = task.await;
            }
        }
        let running = self
            .admissions
            .lock()
            .map_err(|_| Error::internal("EKS admission listeners poisoned"))?
            .get(&id)
            .is_some_and(|task| !task.is_finished());
        if !running {
            let mut pod_endpoint = url.clone();
            if host == "host.docker.internal" {
                // Docker's host-gateway alias exists in the node's hosts file,
                // but Kubernetes pods do not inherit that file. Read the actual
                // daemon-selected address; the daemon may be remote.
                let raw = self
                    .command(&[
                        "cp",
                        &format!("{}:/etc/hosts", self.container(internal)),
                        "-",
                    ])
                    .await?;
                let mut archive = tar::Archive::new(raw.as_slice());
                let mut hosts = String::new();
                for file in archive
                    .entries()
                    .map_err(|e| Error::internal(e.to_string()))?
                {
                    let mut file = file.map_err(|e| Error::internal(e.to_string()))?;
                    if file
                        .path()
                        .map_err(|e| Error::internal(e.to_string()))?
                        .file_name()
                        == Some(std::ffi::OsStr::new("hosts"))
                    {
                        file.read_to_string(&mut hosts)
                            .map_err(|e| Error::internal(e.to_string()))?;
                    }
                }
                let address = hosts
                    .lines()
                    .find_map(|line| {
                        let mut fields = line.split('#').next()?.split_whitespace();
                        let address = fields.next()?.parse::<std::net::IpAddr>().ok()?;
                        fields.any(|name| name == host).then_some(address)
                    })
                    .ok_or_else(|| {
                        Error::internal("Docker node has no host.docker.internal address")
                    })?;
                pod_endpoint
                    .set_ip_host(address)
                    .map_err(|_| Error::internal("Invalid Docker host address"))?;
            }
            let port = internal["admission"]["port"].as_u64().unwrap_or(0) as u16;
            let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
                .await
                .map_err(|e| Error::internal(format!("Cannot bind EKS admission endpoint: {e}")))?;
            if changed {
                let identity = rcgen::generate_simple_self_signed(vec![host.clone()])
                    .map_err(|e| Error::internal(e.to_string()))?;
                let material = json!({"host":host,"port":listener.local_addr().map_err(|e| Error::internal(e.to_string()))?.port(),"certificate":identity.cert.pem(),"key":identity.signing_key.serialize_pem()});
                let updated = self.store.lock()?.execute("UPDATE eks_clusters SET internal=json_set(internal,'$.admission',json(?1)) WHERE json_extract(internal,'$.id')=?2 AND json_extract(document,'$.status') IN ('CREATING','ACTIVE')",params![material.to_string(),id])?;
                if updated != 1 {
                    return Err(in_use("Cluster is being deleted"));
                }
                internal["admission"] = material;
            }
            let material = &internal["admission"];
            let certificate =
                CertificateDer::from_pem_slice(required(material, "certificate")?.as_bytes())
                    .map_err(|e| Error::internal(e.to_string()))?;
            let key = PrivateKeyDer::from_pem_slice(required(material, "key")?.as_bytes())
                .map_err(|e| Error::internal(e.to_string()))?;
            let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::internal(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .map_err(|e| Error::internal(e.to_string()))?;
            let tls = TlsAcceptor::from(Arc::new(tls));
            let path = format!(
                "/_aws/eks/admission/{id}/{}",
                required(internal, "authSecret")?
            );
            let router = Router::new()
                .route(&path, post(review))
                .with_state(Admission {
                    store: self.store.clone(),
                    cluster: id.clone(),
                    endpoint: pod_endpoint.as_str().trim_end_matches('/').to_owned(),
                    #[cfg(feature = "discovery")]
                    services: self.services.clone(),
                });
            let task = tokio::spawn(async move {
                let mut connections = JoinSet::new();
                loop {
                    tokio::select! {
                        _ = connections.join_next(), if !connections.is_empty() => {},
                        accepted = listener.accept() => {
                            let Ok((stream,_)) = accepted else { break };
                            let tls=tls.clone(); let router=router.clone();
                            connections.spawn(async move {
                                let _ = tokio::time::timeout(Duration::from_secs(30),async move {
                                    let Ok(stream)=tls.accept(stream).await else { return };
                                    let _ = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new()).http1_only()
                                        .serve_connection(hyper_util::rt::TokioIo::new(stream),hyper_util::service::TowerToHyperService::new(router)).await;
                                }).await;
                            });
                        }
                    }
                }
            });
            self.admissions
                .lock()
                .map_err(|_| Error::internal("EKS admission listeners poisoned"))?
                .insert(id.clone(), task);
        }
        url.set_scheme("https")
            .map_err(|_| Error::internal("Invalid callback scheme"))?;
        url.set_port(Some(
            internal["admission"]["port"]
                .as_u64()
                .ok_or_else(|| Error::internal("Missing admission port"))? as u16,
        ))
        .map_err(|_| Error::internal("Invalid callback port"))?;
        url.set_path(&format!(
            "/_aws/eks/admission/{id}/{}",
            required(internal, "authSecret")?
        ));
        Ok(
            json!({"url":url.as_str(),"caBundle":STANDARD.encode(required(&internal["admission"],"certificate")?)}),
        )
    }
}

pub(super) async fn register(
    client: &reqwest::Client,
    endpoint: &str,
    callback: &Value,
    id: &str,
) -> Result<bool, Error> {
    let body = json!({"apiVersion":"admissionregistration.k8s.io/v1","kind":"MutatingWebhookConfiguration",
        "metadata":{"name":"aws-emulated-pod-identity","labels":{"aws-emulated.eks.id":id}},
        "webhooks":[{"name":"pod-identity.aws-emulated.local","clientConfig":callback,"admissionReviewVersions":["v1"],"sideEffects":"None","failurePolicy":"Ignore","timeoutSeconds":10,"reinvocationPolicy":"IfNeeded","matchPolicy":"Equivalent","namespaceSelector":{},"objectSelector":{"matchExpressions":[{"key":"eks.amazonaws.com/skip-pod-identity-webhook","operator":"DoesNotExist"}]},
            "rules":[{"operations":["CREATE"],"apiGroups":[""],"apiVersions":["v1"],"resources":["pods"],"scope":"Namespaced"}]}]});
    let url = format!(
        "{endpoint}/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/aws-emulated-pod-identity"
    );
    let previous = client
        .get(&url)
        .send()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    if previous.status().is_success() {
        let previous: Value = previous
            .json()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if previous["metadata"]["labels"]["aws-emulated.eks.id"] != id {
            return Err(Error::internal(
                "Pod identity webhook is owned by another controller",
            ));
        }
        if previous["webhooks"]
            .as_array()
            .is_some_and(|items| items.len() == 1)
            && body["webhooks"][0]
                .as_object()
                .expect("webhook")
                .iter()
                .all(|(key, value)| previous["webhooks"][0][key] == *value)
        {
            return Ok(true);
        }
    } else if previous.status() != reqwest::StatusCode::NOT_FOUND {
        return Err(Error::internal(format!(
            "Cannot read pod identity webhook: {}",
            previous.status()
        )));
    }
    client
        .patch(url)
        .query(&[("fieldManager", "aws-emulated-eks"), ("force", "true")])
        .header("Content-Type", "application/apply-patch+yaml")
        .json(&body)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| Error::internal(e.to_string()))?;
    Ok(false)
}

async fn review(State(state): State<Admission>, Json(input): Json<Value>) -> Json<Value> {
    let request = &input["request"];
    let mut response = json!({"uid":request["uid"],"allowed":true});
    match patch(&state, request).await {
        Ok(patch) if !patch.is_empty() => {
            response["patchType"] = json!("JSONPatch");
            response["patch"] = json!(STANDARD.encode(json!(patch).to_string()));
        }
        Ok(_) => {}
        Err(error) => {
            response["allowed"] = json!(false);
            response["status"] = json!({"code":400,"message":error.message});
        }
    }
    Json(json!({"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","response":response}))
}

async fn patch(state: &Admission, request: &Value) -> Result<Vec<Value>, Error> {
    if request["operation"] != "CREATE" || request["kind"]["kind"] != "Pod" {
        return Ok(vec![]);
    }
    let (internal, region) = {
        let db = state.store.lock()?;
        let row:Option<(String,String)>=db.query_row("SELECT internal,region FROM eks_clusters WHERE json_extract(internal,'$.id')=?1 AND json_extract(document,'$.status') IN ('CREATING','ACTIVE')",[&state.cluster],|row|Ok((row.get(0)?,row.get(1)?))).optional()?;
        let (raw, region) = row.ok_or_else(|| in_use("Cluster is not available"))?;
        (serde_json::from_str::<Value>(&raw)?, region)
    };
    let pod = &request["object"];
    let namespace = required(request, "namespace")?;
    let name = pod["spec"]["serviceAccountName"]
        .as_str()
        .filter(|name| !name.is_empty())
        .unwrap_or("default");
    for value in [namespace, name] {
        if !value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
            || !value
                .as_bytes()
                .last()
                .is_some_and(u8::is_ascii_alphanumeric)
            || !value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'.')
        {
            return Err(invalid("Invalid service account or namespace"));
        }
    }
    let config = &internal["kubeconfig"];
    let client = super::client(config)?;
    let endpoint = required(&config["clusters"][0]["cluster"], "server")?;
    let sa: Value = client
        .get(format!(
            "{endpoint}/api/v1/namespaces/{namespace}/serviceaccounts/{name}"
        ))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| Error::internal(e.to_string()))?
        .json()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    inject(
        pod,
        &sa["metadata"]["annotations"],
        &region,
        &state.endpoint,
        #[cfg(feature = "discovery")]
        state.services.as_ref(),
    )
}

fn inject(
    pod: &Value,
    annotations: &Value,
    region: &str,
    endpoint: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Vec<Value>, Error> {
    let Some(role) = annotations["eks.amazonaws.com/role-arn"]
        .as_str()
        .filter(|role| !role.is_empty())
    else {
        return Ok(vec![]);
    };
    let audience = annotations["eks.amazonaws.com/audience"]
        .as_str()
        .unwrap_or("sts.amazonaws.com");
    let mut expiration = 86400;
    for value in [
        annotations["eks.amazonaws.com/token-expiration"].as_str(),
        pod["metadata"]["annotations"]["eks.amazonaws.com/token-expiration"].as_str(),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(value) = value.parse::<i64>() {
            expiration = value.max(600);
        }
    }
    let skipped = pod["metadata"]["annotations"]["eks.amazonaws.com/skip-containers"]
        .as_str()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .collect::<Vec<_>>();
    let mut patch = vec![];
    let mut endpoint_values = None;
    let mut needs_token_volume = false;
    for field in ["initContainers", "containers"] {
        for (index, container) in pod["spec"][field]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            if skipped.contains(&container["name"].as_str().unwrap_or_default()) {
                continue;
            }
            let mut env = container["env"].as_array().cloned().unwrap_or_default();
            let mut values = vec![];
            // Explicit endpoint choices, including envFrom, belong to the workload.
            if !env.iter().any(|entry| entry["name"] == "AWS_ENDPOINT_URL")
                && !container["envFrom"]
                    .as_array()
                    .is_some_and(|sources| !sources.is_empty())
            {
                if endpoint_values.is_none() {
                    endpoint_values = Some(endpoints(
                        endpoint,
                        #[cfg(feature = "discovery")]
                        services,
                    )?);
                }
                values.push(("AWS_ENDPOINT_URL", endpoint));
                values.extend(
                    endpoint_values
                        .as_ref()
                        .expect("endpoints")
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str())),
                );
            }
            if !env
                .iter()
                .any(|entry| entry["name"] == "AWS_REGION" || entry["name"] == "AWS_DEFAULT_REGION")
            {
                values.extend([("AWS_DEFAULT_REGION", region), ("AWS_REGION", region)]);
            }
            if !env.iter().any(|entry| {
                entry["name"] == "AWS_ROLE_ARN" || entry["name"] == "AWS_WEB_IDENTITY_TOKEN_FILE"
            }) {
                values.extend([
                    ("AWS_ROLE_ARN", role),
                    (
                        "AWS_WEB_IDENTITY_TOKEN_FILE",
                        "/var/run/secrets/eks.amazonaws.com/serviceaccount/token",
                    ),
                ]);
            }
            if annotations["eks.amazonaws.com/sts-regional-endpoints"] == "true" {
                values.push(("AWS_STS_REGIONAL_ENDPOINTS", "regional"));
            }
            for (key, value) in values {
                if !env.iter().any(|e| e["name"] == key) {
                    env.push(json!({"name":key,"value":value}));
                }
            }
            if container["env"] != json!(env) {
                patch.push(
                    json!({"op":"add","path":format!("/spec/{field}/{index}/env"),"value":env}),
                );
            }
            let mut mounts = container["volumeMounts"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            needs_token_volume |= mounts.iter().any(|m| m["name"] == "aws-iam-token");
            if !mounts.iter().any(|m| {
                m["name"] == "aws-iam-token"
                    || m["mountPath"].as_str().is_some_and(|path| {
                        path.trim_end_matches('/')
                            == "/var/run/secrets/eks.amazonaws.com/serviceaccount"
                    })
            }) {
                needs_token_volume = true;
                mounts.push(json!({"name":"aws-iam-token","mountPath":"/var/run/secrets/eks.amazonaws.com/serviceaccount","readOnly":true}));
                patch.push(json!({"op":"add","path":format!("/spec/{field}/{index}/volumeMounts"),"value":mounts}));
            }
        }
    }
    let mut volumes = pod["spec"]["volumes"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if needs_token_volume && !volumes.iter().any(|v| v["name"] == "aws-iam-token") {
        volumes.push(json!({"name":"aws-iam-token","projected":{"defaultMode":420,"sources":[{"serviceAccountToken":{"audience":audience,"expirationSeconds":expiration,"path":"token"}}]}}));
        patch.push(json!({"op":"add","path":"/spec/volumes","value":volumes}));
    }
    Ok(patch)
}

fn endpoints(
    endpoint: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<BTreeMap<String, String>, Error> {
    // Some SDK credential providers construct STS before reading the global URL.
    let values = BTreeMap::from([("AWS_ENDPOINT_URL_STS".into(), endpoint.into())]);
    #[cfg(feature = "discovery")]
    if let Some(services) = services {
        let mut values = values;
        let publication = services.publication()?;
        let records = publication["services"]
            .as_object()
            .ok_or_else(|| Error::internal("Invalid service discovery publication"))?;
        let callback =
            url::Url::parse(endpoint).map_err(|error| Error::internal(error.to_string()))?;
        let host = callback
            .host_str()
            .ok_or_else(|| Error::internal("Missing EKS callback host"))?;
        for (service, value) in records {
            // SDK environment names use Smithy service IDs, not signing names.
            let ids: &[&str] = match service.as_str() {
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
                "cognito-idp" => &["COGNITO_IDENTITY_PROVIDER"],
                "logs" => &["CLOUDWATCH_LOGS"],
                "cloudwatch" => &["CLOUDWATCH"],
                "events" => &["EVENTBRIDGE"],
                "states" => &["SFN"],
                "scheduler" => &["SCHEDULER"],
                "dynamodb" => &["DYNAMODB", "DYNAMODB_STREAMS"],
                "kinesis" => &["KINESIS"],
                "firehose" => &["FIREHOSE"],
                "lambda" => &["LAMBDA"],
                "sns" => &["SNS"],
                "ssm" => &["SSM"],
                "secretsmanager" => &["SECRETS_MANAGER"],
                "kms" => &["KMS"],
                "rds" => &["RDS"],
                "elasticache" => &["ELASTICACHE"],
                "kafka" => &["KAFKA"],
                "route53" => &["ROUTE_53"],
                "acm" => &["ACM"],
                "servicediscovery" => &["SERVICEDISCOVERY"],
                "apigateway" => &["API_GATEWAY"],
                "apigatewayv2" => &["APIGATEWAYV2"],
                "ses" => &["SES", "SESV2"],
                "xray" => &["XRAY"],
                _ => continue,
            };
            let raw = value
                .as_str()
                .ok_or_else(|| Error::internal("Invalid discovered service endpoint"))?;
            let mut url = crate::discovery::Discovery::local_endpoint(raw)?;
            // Pods reach the emulator host through the existing EKS runtime address.
            // Each service must listen on an interface reachable from that network.
            url.set_host(Some(host))
                .map_err(|_| Error::internal("Invalid EKS callback host"))?;
            for id in ids {
                values.insert(
                    format!("AWS_ENDPOINT_URL_{id}"),
                    url.as_str().trim_end_matches('/').to_owned(),
                );
            }
        }
        return Ok(values);
    }
    Ok(values)
}
