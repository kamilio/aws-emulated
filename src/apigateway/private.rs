use super::*;

// An ARN's owner, type and VPC survive feature changes. Listener addresses,
// ports and certificates are always resolved against the current ELB process.
fn remote(db: &Connection, ctx: &Context, arn: &str) -> Result<Option<Value>, Error> {
    let prefix = format!(
        "arn:{}:elasticloadbalancing:{}:{}:loadbalancer/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !arn
        .strip_prefix(&prefix)
        .is_some_and(|suffix| suffix.starts_with("net/") || suffix.starts_with("app/"))
    {
        return Err(invalid(
            "Expected a load balancer in the current account and region",
        ));
    }
    Ok(db
        .query_row(
            "SELECT kind,vpc FROM rest_gateway_remote_balancers WHERE arn=?1",
            [arn],
            |r| Ok(json!({"Type":r.get::<_,String>(0)?,"VpcId":r.get::<_,String>(1)?})),
        )
        .optional()?)
}

pub(super) fn balancer(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    if let Some(lb) = remote(db, ctx, arn)? {
        return Ok(lb);
    }
    #[cfg(feature = "elbv2")]
    return crate::elbv2_catalog::load(db, ctx, "loadbalancer", arn)
        .map(|v| v.0)
        .map_err(|_| invalid("Invalid private load balancer"));
    #[cfg(not(feature = "elbv2"))]
    Err(Error::unsupported(
        "Private integration requires the owning ELBv2 service",
    ))
}

#[cfg(feature = "discovery")]
pub(super) async fn prepare(
    store: &Store,
    ctx: &Context,
    services: &crate::discovery::Discovery,
    input: &Value,
    definition: bool,
) -> Result<Vec<Value>, Error> {
    let mut targets = std::collections::BTreeSet::new();
    if definition {
        for (_, path) in input["paths"].as_object().into_iter().flatten() {
            let path = openapi::resolve(input, path)?;
            for (verb, operation) in path.as_object().into_iter().flatten() {
                if verb != "x-amazon-apigateway-any-method"
                    && validation::verb(&verb.to_ascii_uppercase()).is_err()
                {
                    continue;
                }
                let operation = openapi::resolve(input, operation)?;
                let integration =
                    openapi::resolve(input, &operation["x-amazon-apigateway-integration"])?;
                if let Some(arn) = integration["integrationTarget"].as_str() {
                    targets.insert(arn);
                }
            }
        }
    } else {
        if let Some(arn) = input["targetArns"][0]
            .as_str()
            .or_else(|| input["integrationTarget"].as_str())
        {
            targets.insert(arn);
        }
        for op in input["patchOperations"].as_array().into_iter().flatten() {
            if op["path"] == "/integrationTarget"
                && let Some(arn) = op["value"].as_str()
            {
                targets.insert(arn);
            }
        }
    }
    let mut checked = Vec::new();
    for arn in targets {
        {
            let db = store.lock()?;
            if remote(&db, ctx, arn)?.is_none() && db.table_exists(None, "elbv2_resources")? {
                continue;
            }
        }
        let data = services
            .json(
                ctx,
                "elasticloadbalancing",
                "AwsEmulatedElbv2.GetGatewayListener",
                &json!({"LoadBalancerArn":arn}),
            )
            .await
            .map_err(|e| {
                if e.code == "LoadBalancerNotFound" {
                    invalid("Invalid private load balancer")
                } else {
                    e
                }
            })?;
        if data["LoadBalancerArn"] != arn
            || !matches!(data["Type"].as_str(), Some("application" | "network"))
        {
            return Err(invalid("Unexpected discovered load balancer"));
        }
        checked.push(data);
    }
    Ok(checked)
}

// Legacy links own the NLB. V2 links own the network and the integration
// selects a load balancer within it. A stage variable is bound at invocation.
pub(super) fn target(
    db: &Connection,
    ctx: &Context,
    integration: &Value,
    stage: Option<&Value>,
) -> Result<Option<String>, Error> {
    let connection = required(integration, "connectionId")?;
    let variable = connection
        .strip_prefix("${stageVariables.")
        .and_then(|s| s.strip_suffix('}'));
    let id = if let Some(key) = variable {
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(invalid("Invalid VPC link stage variable"));
        }
        stage.map(|s| required(&s["variables"], key)).transpose()?
    } else {
        Some(connection)
    };
    if integration.get("integrationTarget").is_some() {
        #[cfg(feature = "apigatewayv2")]
        {
            let arn = required(integration, "integrationTarget")?;
            let lb = balancer(db, ctx, arn)?;
            if !matches!(lb["Type"].as_str(), Some("network" | "application")) {
                return Err(invalid("Private target must be an ALB or NLB"));
            }
            if let Some(id) = id {
                let (link, vpc) = crate::apigatewayv2::vpc_links::load(db, ctx, id)
                    .map_err(|_| invalid("Invalid VPC link V2"))?;
                if link["vpcLinkStatus"] != "AVAILABLE" || lb["VpcId"] != vpc {
                    return Err(invalid(
                        "VPC link must be available in the load balancer VPC",
                    ));
                }
            }
            return Ok(Some(arn.to_owned()));
        }
        #[cfg(not(feature = "apigatewayv2"))]
        return Err(Error::unsupported(
            "integrationTarget requires API Gateway v2 and ELBv2",
        ));
    }
    let Some(id) = id else { return Ok(None) };
    let link = vpc_links::load(db, ctx, id).map_err(|_| invalid("Invalid REST VPC link"))?;
    if link["status"] != "AVAILABLE" {
        return Err(invalid("VPC link is unavailable"));
    }
    Ok(Some(
        link["targetArns"][0]
            .as_str()
            .ok_or_else(missing)?
            .to_owned(),
    ))
}

pub(super) async fn listener(
    store: &Store,
    ctx: &Context,
    stage: &Value,
    integration: &Value,
    url: &url::Url,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let port = url.port_or_known_default().ok_or_else(missing)?;
    let (arn, owner) = {
        let db = store.lock()?;
        let arn = target(&db, ctx, integration, Some(stage))?.ok_or_else(missing)?;
        let owner = remote(&db, ctx, &arn)?;
        (arn, owner)
    };
    let input = json!({"LoadBalancerArn":arn,"Port":port,"VerifyTls":url.scheme()=="https"});
    if let Some(owner) = owner {
        #[cfg(feature = "discovery")]
        {
            let listener = services
                .ok_or_else(missing)?
                .json(
                    ctx,
                    "elasticloadbalancing",
                    "AwsEmulatedElbv2.GetGatewayListener",
                    &input,
                )
                .await?;
            if listener["LoadBalancerArn"] != arn
                || listener["Port"] != port
                || listener["VpcId"] != owner["VpcId"]
                || listener["Type"] != owner["Type"]
            {
                return Err(invalid(
                    "Discovered listener does not match the integration",
                ));
            }
            return Ok(listener);
        }
        #[cfg(not(feature = "discovery"))]
        {
            let _ = owner;
            return Err(missing());
        }
    }
    #[cfg(all(feature = "elbv2", feature = "discovery"))]
    return crate::elbv2_catalog::gateway_listener_discovered(store, ctx, &input, services).await;
    #[cfg(all(feature = "elbv2", not(feature = "discovery")))]
    return crate::elbv2_catalog::gateway_listener(store, ctx, &input);
    #[cfg(not(feature = "elbv2"))]
    {
        let _ = input;
        Err(missing())
    }
}

pub(super) fn route(
    listener: &Value,
    mut client: reqwest::ClientBuilder,
    url: &mut url::Url,
    headers: &mut HeaderMap,
) -> Result<reqwest::ClientBuilder, Error> {
    let port = url.port_or_known_default().ok_or_else(missing)?;
    match (url.scheme(), listener["Protocol"].as_str()) {
        ("http", Some("HTTP" | "TCP")) => {}
        ("https", Some("HTTPS" | "TLS" | "TCP")) => {
            if let Some(root) = listener["CertificateAuthority"].as_str() {
                client = client.add_root_certificate(
                    reqwest::Certificate::from_pem(root.as_bytes())
                        .map_err(|_| invalid("Invalid listener certificate authority"))?,
                );
            }
        }
        _ => return Err(invalid("Incompatible private listener protocol")),
    }
    let address = required(listener, "Address")?
        .parse::<std::net::IpAddr>()
        .ok()
        .filter(|ip| ip.is_loopback())
        .ok_or_else(missing)?;
    // Preserve the URI authority for Host and TLS, but only connect to the catalog listener.
    if let Some(name) = url.domain() {
        client = client.resolve(name, std::net::SocketAddr::new(address, port));
    } else {
        if url.scheme() == "https" && url.host_str() != Some(address.to_string().as_str()) {
            return Err(invalid("TLS requires a matching listener name"));
        }
        headers.insert(
            "host",
            url[url::Position::BeforeHost..url::Position::AfterPort]
                .parse()
                .map_err(|_| missing())?,
        );
        url.set_ip_host(address).map_err(|_| missing())?;
    }
    Ok(client)
}
