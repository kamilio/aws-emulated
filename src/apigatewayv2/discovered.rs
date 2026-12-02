use super::*;
use crate::discovery::Discovery;

#[allow(clippy::too_many_arguments)]
pub async fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&Discovery>,
) -> Response {
    let mut ctx = ctx.clone();
    let checked = async {
        ctx.resolve_credentials(store, headers, uri)?;
        let input = input(&body)?;
        let path = control::path(uri)?;
        if *method == Method::POST
            && path.len() == 2
            && path[1] == "vpclinks"
            && let Some(value) =
                vpc_links::network::create_remote(store, &ctx, &input, services).await?
        {
            return Ok((vec![], Some(value)));
        }
        let integrations = {
            let db = store.lock()?;
            if *method == Method::PUT
                && path.get(1).is_some_and(|v| v == "apis")
                && matches!(path.len(), 2 | 3)
            {
                if let Some(id) = path.get(2) {
                    api(&db, &ctx, id)?;
                }
                openapi::integrations(uri, &input)?
            } else if path.get(1).is_some_and(|v| v == "apis")
                && path.get(3).is_some_and(|v| v == "integrations")
            {
                if path.len() == 4 && *method == Method::POST {
                    api(&db, &ctx, &path[2])?;
                    vec![input]
                } else if path.len() == 5 && *method == Method::PATCH {
                    api(&db, &ctx, &path[2])?;
                    let mut current = resource(&db, &path[2], "integrations", &path[4])?;
                    control::merge(&mut current, &input);
                    vec![current]
                } else {
                    vec![]
                }
            } else {
                vec![]
            }
        };
        Ok((zones(store, &ctx, &integrations, services).await?, None))
    }
    .await;
    match checked {
        Ok((zones, None)) => handle_checked(store, &ctx, method, uri, headers, body, &zones),
        Ok((_, Some(value))) => {
            let mut response = (StatusCode::CREATED, axum::Json(value)).into_response();
            response.headers_mut().insert(
                "x-amzn-requestid",
                uuid::Uuid::new_v4().to_string().parse().expect("UUID"),
            );
            response
        }
        Err(error) => {
            let mut response = error_response(error);
            response.headers_mut().insert(
                "x-amzn-requestid",
                uuid::Uuid::new_v4().to_string().parse().expect("UUID"),
            );
            response
        }
    }
}

pub(super) async fn zones(
    store: &Store,
    ctx: &Context,
    integrations: &[Value],
    services: Option<&Discovery>,
) -> Result<Vec<Value>, Error> {
    let mut checked = vec![];
    for integration in integrations {
        if integration["connectionType"] != "VPC_LINK" {
            continue;
        }
        if !vpc_links::cloud_map(integration) {
            let arn = vpc_links::listener_arn(ctx, integration)?;
            let remote = vpc_links::remote_listener(&*store.lock()?, arn)?;
            if remote {
                let services = services.ok_or_else(|| {
                    Error::unsupported("Private listener requires discovered ELBv2")
                })?;
                let listener = services
                    .json(
                        ctx,
                        "elasticloadbalancing",
                        "AwsEmulatedElbv2.GetGatewayListener",
                        &json!({"ListenerArn":arn,"VerifyTls":integration["tlsConfig"]["serverNameToVerify"].is_string()}),
                    )
                    .await?;
                if listener["ListenerArn"] != arn {
                    return Err(Error::internal("Invalid discovered listener ARN"));
                }
                checked.push(listener);
            } else {
                #[cfg(feature = "elbv2")]
                checked.push(crate::elbv2_catalog::gateway_listener_discovered(store,ctx,&json!({"ListenerArn":arn,"VerifyTls":integration["tlsConfig"]["serverNameToVerify"].is_string()}),services).await?);
            }
            continue;
        }
        let uri = required(integration, "integrationUri")?;
        let (arn, parameters) = vpc_links::discovery::request(ctx, integration)?;
        let (remote, request) = {
            let db = store.lock()?;
            let remote = vpc_links::discovery::remote(&db, arn)?;
            let request = if remote {
                None
            } else {
                vpc_links::discovery::zone_request(&db, ctx, integration)?
            };
            (remote, request)
        };
        if remote {
            let services = services.ok_or_else(|| {
                Error::unsupported("Cloud Map integration requires discovered Cloud Map")
            })?;
            let value = services
                .json(
                    ctx,
                    "servicediscovery",
                    "AwsEmulatedCloudMap.DiscoverGatewayInstances",
                    &json!({"ServiceArn":arn,"QueryParameters":parameters}),
                )
                .await?;
            if value["ServiceArn"] != arn
                || value["QueryParameters"] != parameters
                || value.get("VPCs").is_none()
                || !value["Instances"].is_array()
                || !(value["VPCs"].is_null() || value["VPCs"].is_array())
            {
                return Err(Error::internal("Invalid discovered Cloud Map response"));
            }
            checked.push(json!({"IntegrationUri":uri,"Discovery":value}));
        } else if let Some(request) = request {
            let services = services.ok_or_else(|| {
                Error::unsupported("Private namespace requires discovered Route 53")
            })?;
            let value = services
                .json(
                    ctx,
                    "route53",
                    "AwsEmulatedRoute53.GetCloudMapZone",
                    &request,
                )
                .await?;
            if value["NamespaceArn"] != request["NamespaceArn"]
                || value["HostedZoneId"] != request["HostedZoneId"]
                || !value["VPCs"].is_array()
            {
                return Err(Error::internal(
                    "Invalid discovered Cloud Map zone response",
                ));
            }
            checked.push(value);
        }
    }
    Ok(checked)
}
