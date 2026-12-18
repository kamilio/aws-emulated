use super::*;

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
        #[cfg(all(feature = "apigatewayv2", feature = "elbv2"))]
        {
            let arn = required(integration, "integrationTarget")?;
            let (lb, _) = crate::elbv2_catalog::load(db, ctx, "loadbalancer", arn)
                .map_err(|_| invalid("Invalid private load balancer"))?;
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
        #[cfg(not(all(feature = "apigatewayv2", feature = "elbv2")))]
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

#[cfg(feature = "elbv2")]
pub(super) fn route(
    store: &Store,
    ctx: &Context,
    stage: &Value,
    integration: &Value,
    mut client: reqwest::ClientBuilder,
    url: &mut url::Url,
    headers: &mut HeaderMap,
) -> Result<reqwest::ClientBuilder, Error> {
    let port = url.port_or_known_default().ok_or_else(missing)?;
    let arn: String = {
        let db = store.lock()?;
        let lb = target(&db, ctx, integration, Some(stage))?.ok_or_else(missing)?;
        db.prepare_cached("SELECT arn FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='listener'
            AND json_extract(document,'$.LoadBalancerArn')=?3 AND json_extract(document,'$.Port')=?4")?.query_row(
            params![ctx.account,ctx.region,lb,port], |r|r.get(0)).optional()?.ok_or_else(missing)?
    };
    let listener = crate::elbv2_catalog::gateway_listener(store, ctx, &json!({"ListenerArn":arn}))?;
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
    let address = required(&listener, "Address")?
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
